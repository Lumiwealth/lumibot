import copy
import gzip
import html
import json
import os
import re
import sys
import threading
import time
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from datetime import time as dt_time
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

import requests

from .company_records import PREDECESSOR_CIK, SHARE_CLASS_UNITS

SEC_DATA_BASE_URL = "https://data.sec.gov"
SEC_ARCHIVES_BASE_URL = "https://www.sec.gov/Archives/edgar/data/"
SEC_COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
DEFAULT_SEC_USER_AGENT = "LumiBot open-source trading framework support@lumiwealth.com"
DEFAULT_MUTABLE_CACHE_TTL_SECONDS = 300.0
# SEC fair access allows at most 10 requests per second per client. 0.11 s between request
# starts keeps every LumiBot process just under that, including parallel preload() workers.
DEFAULT_MIN_REQUEST_INTERVAL_SECONDS = 0.11
# In a backtest, a shared cached file fetched before the backtest's end date may be missing
# filings inside the window. It is refetched, but at most once per this many seconds.
BACKTEST_STALE_REFETCH_SECONDS = 86400.0
_CACHE_META_KEY = "_lumibot_cache_meta"
_NEW_YORK = ZoneInfo("America/New_York")
_SESSION_OPEN = dt_time(9, 30)
_SESSION_CLOSE = dt_time(16, 0)
# A filing dated D becomes public no earlier than D 00:00 New York (acceptance the evening
# before is dated the next day) and, without an acceptance time, is treated as public from
# D+1 09:30. Acceptance times only matter when the requested time falls in that window
# (33.5 hours, padded for daylight saving changes).
_ACCEPTANCE_WINDOW_SECONDS = 36 * 3600.0
_DEFAULT_REMOTE_CACHE = object()


INCOME_STATEMENT_TAGS = {
    "revenue": ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"],
    "cost_of_revenue": ["CostOfRevenue", "CostOfGoodsAndServicesSold"],
    "gross_profit": ["GrossProfit"],
    "operating_income": ["OperatingIncomeLoss"],
    "net_income": ["NetIncomeLoss"],
    "eps_basic": ["EarningsPerShareBasic"],
    "eps_diluted": ["EarningsPerShareDiluted"],
}

BALANCE_SHEET_TAGS = {
    "assets": ["Assets"],
    "current_assets": ["AssetsCurrent"],
    "cash": ["CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"],
    "liabilities": ["Liabilities"],
    "current_liabilities": ["LiabilitiesCurrent"],
    "debt": ["LongTermDebtAndFinanceLeaseObligationsCurrent", "LongTermDebtCurrent", "LongTermDebt"],
    "equity": ["StockholdersEquity"],
    "shares_outstanding": ["EntityCommonStockSharesOutstanding", "CommonStocksIncludingAdditionalPaidInCapital"],
}

CASH_FLOW_TAGS = {
    "operating_cash_flow": ["NetCashProvidedByUsedInOperatingActivities"],
    "capex": ["PaymentsToAcquirePropertyPlantAndEquipment"],
    "free_cash_flow_components": ["NetCashProvidedByUsedInOperatingActivities", "PaymentsToAcquirePropertyPlantAndEquipment"],
    "investing_cash_flow": ["NetCashProvidedByUsedInInvestingActivities"],
    "financing_cash_flow": ["NetCashProvidedByUsedInFinancingActivities"],
    "dividends_paid": ["PaymentsOfDividends", "PaymentsOfDividendsCommonStock"],
    "buybacks": ["PaymentsForRepurchaseOfCommonStock"],
}

_DEFAULT_COMPANY_FACTS_LIMIT = 80
_PRIORITY_COMPANY_FACT_TAGS = tuple(
    dict.fromkeys(
        [
            *(tag for tags in INCOME_STATEMENT_TAGS.values() for tag in tags),
            *(tag for tags in BALANCE_SHEET_TAGS.values() for tag in tags),
            *(tag for tags in CASH_FLOW_TAGS.values() for tag in tags),
            "ResearchAndDevelopmentExpense",
            "SellingGeneralAndAdministrativeExpense",
            "OperatingExpenses",
            "InterestExpenseNonOperating",
            "IncomeTaxExpenseBenefit",
            "InventoryNet",
            "AccountsReceivableNetCurrent",
            "AccountsPayableCurrent",
            "LongTermDebtAndFinanceLeaseObligationsNoncurrent",
            "WeightedAverageNumberOfDilutedSharesOutstanding",
        ]
    )
)


# Inputs for the ready-made metrics (get_metrics). Lists are in priority order: the first tag a
# company reports for a period supplies its value. "dei:" names the cover-page taxonomy.
_METRIC_TAGS = {
    "revenue": [
        "RevenueFromContractWithCustomerExcludingAssessedTax",
        "Revenues",
        "SalesRevenueNet",
        "RevenueFromContractWithCustomerIncludingAssessedTax",
    ],
    "net_income": ["NetIncomeLoss"],
    "eps_diluted": ["EarningsPerShareDiluted"],
    "gross_profit": ["GrossProfit"],
    "cost_of_revenue": ["CostOfRevenue", "CostOfGoodsAndServicesSold"],
    "operating_cash_flow": ["NetCashProvidedByUsedInOperatingActivities"],
    "capex": ["PaymentsToAcquirePropertyPlantAndEquipment"],
    "assets_current": ["AssetsCurrent"],
    "liabilities_current": ["LiabilitiesCurrent"],
    # Companies with a noncontrolling interest often file only the combined equity line.
    "equity": ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"],
    # Many companies file debt only together with finance (capital) lease obligations.
    "debt_total": ["LongTermDebt", "LongTermDebtAndCapitalLeaseObligationsIncludingCurrentMaturities"],
    "debt_noncurrent": ["LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations"],
    "debt_current": ["LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent", "DebtCurrent"],
    "shares": ["dei:EntityCommonStockSharesOutstanding", "CommonStockSharesOutstanding"],
    # Companies with several share classes file no single share count (the per-class counts are
    # not in the SEC company facts). Their basic weighted average share count is used instead.
    "shares_weighted": ["WeightedAverageNumberOfSharesOutstandingBasic"],
}
_METRIC_TAG_SET = tuple(dict.fromkeys(tag for tags in _METRIC_TAGS.values() for tag in tags))
# Compact facts: per company, only the tags the statements and metrics read, saved as a small
# gzip file beside the full SEC companyfacts file (which is several MB per company). Later runs
# read the compact file first and open the full file only for a tag outside this set.
_COMPACT_FACTS_VERSION = 1
_ACCEPTANCE_TIMES_VERSION = 1
_COVER_COUNTS_VERSION = 1
_COMPACT_TAGS = tuple(sorted({*_PRIORITY_COMPANY_FACT_TAGS, *_METRIC_TAG_SET}))
_COMPACT_ROW_FIELDS = ("end", "start", "val", "accn", "form", "fy", "fp", "frame", "filed")

FUNDAMENTAL_METRICS = (
    "ttm_revenue",
    "ttm_net_income",
    "ttm_eps_diluted",
    "revenue_growth_yoy",
    "gross_margin",
    "net_margin",
    "ttm_free_cash_flow",
    "debt_to_equity",
    "current_ratio",
    "shares_outstanding",
    "book_value_per_share",
    "market_cap",
    "pe_ratio",
    "ps_ratio",
    "pb_ratio",
)
_PRICE_METRICS = frozenset({"market_cap", "pe_ratio", "ps_ratio", "pb_ratio"})
# Stock splits. Filed per-share values and share counts are on the share basis in force when the
# filing was issued, while prices are as traded on the day (or split-adjusted by the price
# source). Ratios convert every per-share input and share count to the share basis on the
# date asked for. Split dates come from the price source's split history; SEC filings
# restating the same period's EPS by a split-like factor confirm when a split happened.
_SPLIT_DETECT_TAGS = ("EarningsPerShareDiluted", "EarningsPerShareBasic")
_SPLIT_SHARES_TAG = "WeightedAverageNumberOfDilutedSharesOutstanding"
_PER_SHARE_KEYS = frozenset({"eps_diluted"})
_SHARE_COUNT_KEYS = frozenset({"shares", "shares_weighted"})
_DEFAULT_SPLIT_HISTORY = object()
_UNSET = object()
# A fact whose latest filed period ended more than this long before the date is too old to use
# as "current": the metric is None instead of carrying an old number forward.
_METRIC_STALE_DAYS = 548
# Filed share counts of one company that differ by more than this (after converting both to
# one share basis) cannot both be right: one was filed at the wrong scale. Real changes between
# filings (buybacks, offerings, mergers) are far smaller; scale errors are 1,000 or 1,000,000.
_SHARE_COUNT_MAX_DISAGREEMENT = 50.0

def _parse_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    text = str(value or "").strip()
    if not text:
        return None
    text = text.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        try:
            return datetime.strptime(text[:10], "%Y-%m-%d")
        except ValueError:
            return None


def _as_of_datetime(value: Any) -> datetime:
    parsed = _parse_dt(value)
    if parsed is not None:
        return parsed
    return datetime.now(timezone.utc)


def _same_tz(value: datetime, reference: datetime) -> datetime:
    if value.tzinfo is None and reference.tzinfo is not None:
        return value.replace(tzinfo=reference.tzinfo)
    if value.tzinfo is not None and reference.tzinfo is None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    if value.tzinfo is not None and reference.tzinfo is not None:
        return value.astimezone(reference.tzinfo)
    return value


def _strip_html(text: str) -> str:
    text = re.sub(r"(?is)<script\b.*?</script\b[^>]*>|<style\b.*?</style\b[^>]*>", " ", text)
    text = re.sub(r"(?is)<ix:hidden.*?</ix:hidden>", " ", text)
    text = re.sub(r"(?is)</?(?:p|div|br|tr|table|section|article|h[1-6])\b[^>]*>", "\n", text)
    text = re.sub(r"(?s)<[^>]+>", " ", text)
    text = html.unescape(text)
    text = re.sub(r"[ \t\r\f\v]+", " ", text)
    text = re.sub(r"\n\s+", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


_FILING_SECTION_RE = re.compile(
    r"(?im)(?:^|\n)\s*(item\s+(?:1a|1b|1|2|3|4|5|6|7a|7|8|9a|9b|9|10|11|12|13|14|15)\.?\s+[^\n]{0,180})"
)


def _filing_section_id(heading: str) -> str:
    match = re.search(r"(?i)item\s+(1a|1b|1|2|3|4|5|6|7a|7|8|9a|9b|9|10|11|12|13|14|15)", heading)
    if not match:
        return ""
    return f"item_{match.group(1).lower()}"


def _section_alias_candidates(section: str) -> list[str]:
    normalized = re.sub(r"[^a-z0-9]+", "_", str(section or "").strip().lower()).strip("_")
    aliases = {
        "risk": ["item_1a"],
        "risk_factors": ["item_1a"],
        "business": ["item_1"],
        "mda": ["item_7", "item_2"],
        "md_a": ["item_7", "item_2"],
        "management_discussion": ["item_7", "item_2"],
        "results_of_operations": ["item_7", "item_2"],
        "liquidity": ["item_7", "item_2"],
        "market_risk": ["item_7a", "item_3"],
        "financial_statements": ["item_8", "item_1"],
        "controls": ["item_9a", "item_4"],
    }
    if normalized.startswith("item_"):
        return [normalized]
    if normalized.startswith("item"):
        return [f"item_{normalized[4:]}"]
    return aliases.get(normalized, [normalized])


class SECTickerNotFoundError(ValueError):
    """The SEC ticker map has no CIK for this symbol, so EDGAR has no filings for it."""


def _timestamp(value: datetime) -> float:
    """POSIX seconds for ``value``; a naive datetime is New York market time."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=_NEW_YORK)
    return value.timestamp()


def _iso_from_timestamp(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, _NEW_YORK).isoformat()


def _next_session_open(moment: datetime) -> datetime:
    """09:30 New York on the first weekday after ``moment``'s calendar day."""
    day = moment.astimezone(_NEW_YORK).date() + timedelta(days=1)
    while day.weekday() >= 5:
        day += timedelta(days=1)
    return datetime.combine(day, _SESSION_OPEN, _NEW_YORK)


def _available_from_filed_dt(filed: Any) -> datetime | None:
    """Return the exact datetime when a date-only filing date becomes public (next day 09:30 ET)."""
    text = filed.isoformat() if isinstance(filed, date) and not isinstance(filed, datetime) else str(filed or "").strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        try:
            day = date.fromisoformat(text)
        except ValueError:
            return None
        return datetime.combine(day + timedelta(days=1), _SESSION_OPEN, _NEW_YORK)
    parsed = _parse_dt(text)
    if parsed is not None and parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _available_from_filed(filed: Any) -> float | None:
    """A filing with only a ``filed`` date is public from 09:30 New York the next day.

    ``filed`` has no time of day and filings accepted after the close carry that day's date,
    so treating it as midnight of the filing day showed after-close filings at that
    morning's open. The next day's open is never earlier than the real availability.
    """
    text = str(filed or "").strip()[:10]
    if not text:
        return None
    try:
        day = date.fromisoformat(text)
    except ValueError:
        return None
    return datetime.combine(day + timedelta(days=1), _SESSION_OPEN, _NEW_YORK).timestamp()


def _available_from_acceptance(acceptance: Any) -> float | None:
    """When an accepted filing becomes usable: at acceptance during or before a weekday
    session, otherwise at the next session's open. SEC acceptance times are UTC."""
    accepted = _parse_dt(acceptance)
    if accepted is None:
        return None
    if accepted.tzinfo is None:
        accepted = accepted.replace(tzinfo=timezone.utc)
    local = accepted.astimezone(_NEW_YORK)
    if local.weekday() >= 5 or local.time() >= _SESSION_CLOSE:
        return _next_session_open(local).timestamp()
    return local.timestamp()


def _intern(value: Any) -> Any:
    return sys.intern(value) if isinstance(value, str) else value


# Row layout inside a timeline series (tuples keep 500-company universes small in memory).
_R_FILING, _R_END, _R_START, _R_VAL, _R_ACCN, _R_FORM, _R_FY, _R_FP, _R_FRAME, _R_FILED = range(10)


class _Series:
    __slots__ = ("ts", "rows")

    def __init__(self, rows: list[tuple]):
        self.rows = rows
        self.ts: list[float] = []


class _CompanyTimeline:
    """One company's facts, indexed by the moment each value became public.

    Built once per process from the companyfacts file. A statement or history request is
    then a binary search plus a scan of the visible rows, with no file read and no JSON
    parse. Only the tags LumiBot's statements use (plus any tag asked for by name) are
    kept in memory; every filing's availability is kept for all tags.
    """

    def __init__(
        self,
        cik: str,
        payload: dict[str, Any],
        tags: Iterable[str],
        source_url: str,
        fetched_at: str,
        *,
        filings: dict[str, Any] | None = None,
        us_gaap_tags: list[str] | None = None,
    ):
        """``filings`` and ``us_gaap_tags`` come from a compact facts file, whose ``payload``
        holds only some tags: they carry the filing index and tag list of the full file."""
        self.cik = cik
        self.source_url = source_url
        self.fetched_at = fetched_at
        self.loaded_at = time.monotonic()
        self.series: dict[str, dict[str, _Series]] = {}
        self.loaded_tags: set[str] = set()
        self.filing_filed: dict[str, str] = {}
        self.filing_form: dict[str, str] = {}
        self.filing_ts: dict[str, float] = {}
        self.filing_published: dict[str, str] = {}
        self.acceptance_loaded = False
        self.memo: dict[Any, Any] = {}
        self.lock = threading.RLock()
        facts = payload.get("facts") if isinstance(payload, dict) else None
        facts = facts if isinstance(facts, dict) else {}
        us_gaap = facts.get("us-gaap") if isinstance(facts.get("us-gaap"), dict) else {}
        self.us_gaap_tags = sorted(us_gaap) if us_gaap_tags is None else list(us_gaap_tags)
        for key, entry in (filings or {}).items():
            self.filing_filed[_intern(key)] = _intern(str(entry[0]))
            self.filing_form[_intern(key)] = _intern(str(entry[1] or ""))
        for taxonomy in facts.values() if filings is None else ():
            if not isinstance(taxonomy, dict):
                continue
            for fact in taxonomy.values():
                units = fact.get("units") if isinstance(fact, dict) else None
                for rows in units.values() if isinstance(units, dict) else ():
                    for row in rows if isinstance(rows, list) else ():
                        if isinstance(row, dict) and row.get("filed"):
                            key = self.filing_key(row)
                            if key not in self.filing_filed:
                                self.filing_filed[key] = _intern(str(row["filed"]))
                                self.filing_form[key] = _intern(str(row.get("form") or ""))
        for key, filed in self.filing_filed.items():
            ts = _available_from_filed(filed)
            if ts is not None:
                self.filing_ts[key] = ts
                self.filing_published[key] = filed
        self.fallback_ts = sorted(set(self.filing_ts.values()))
        self.add_tags(facts, tags)

    @staticmethod
    def filing_key(row: dict[str, Any]) -> str:
        accn = row.get("accn")
        return _intern(str(accn)) if accn else _intern(f"filed:{row.get('filed')}")

    def add_tags(self, facts: dict[str, Any], tags: Iterable[str]) -> None:
        """Index ``tags`` from the companyfacts ``facts`` dict.

        A plain tag is us-gaap; ``"dei:EntityCommonStockSharesOutstanding"`` names another
        taxonomy.
        """
        for tag in tags:
            if tag in self.loaded_tags:
                continue
            self.loaded_tags.add(tag)
            taxonomy_name, _, name = tag.rpartition(":")
            taxonomy = facts.get(taxonomy_name or "us-gaap") if isinstance(facts, dict) else None
            fact = taxonomy.get(name) if isinstance(taxonomy, dict) else None
            units = fact.get("units") if isinstance(fact, dict) else None
            if not isinstance(units, dict):
                continue
            by_unit: dict[str, _Series] = {}
            for unit, rows in units.items():
                if not isinstance(rows, list):
                    continue
                kept = []
                for row in rows:
                    if not isinstance(row, dict) or not row.get("filed"):
                        continue
                    key = self.filing_key(row)
                    if key not in self.filing_ts:
                        continue
                    kept.append(
                        (
                            key,
                            _intern(row.get("end")),
                            _intern(row.get("start")),
                            row.get("val"),
                            _intern(row.get("accn")),
                            _intern(row.get("form")),
                            row.get("fy"),
                            _intern(row.get("fp")),
                            _intern(row.get("frame")),
                            self.filing_filed[key],
                        )
                    )
                if kept:
                    by_unit[_intern(unit)] = _Series(kept)
            if by_unit:
                self.series[tag] = by_unit
        self.reindex()

    def reindex(self) -> None:
        """Sort every series by availability and rebuild the global state index."""
        for by_unit in self.series.values():
            for series in by_unit.values():
                series.rows.sort(key=lambda row: self.filing_ts[row[_R_FILING]])
                series.ts = [self.filing_ts[row[_R_FILING]] for row in series.rows]
        ordered = sorted(self.filing_ts.items(), key=lambda item: item[1])
        self.state_ts = [ts for _key, ts in ordered]
        # Latest publication visible at each state (old semantics: the newest publication).
        published: list[str | None] = []
        best: datetime | None = None
        best_text: str | None = None
        for key, _ts in ordered:
            text = self.filing_published.get(key)
            parsed = _parse_dt(text)
            if parsed is not None:
                parsed = parsed if parsed.tzinfo else parsed.replace(tzinfo=_NEW_YORK)
                if best is None or parsed > best:
                    best, best_text = parsed, text
            published.append(best_text)
        self.state_published = published
        self.memo.clear()

    def needs_acceptance(self, as_ts: float) -> bool:
        if self.acceptance_loaded:
            return False
        index = bisect_right(self.fallback_ts, as_ts)
        return index < len(self.fallback_ts) and self.fallback_ts[index] - as_ts < _ACCEPTANCE_WINDOW_SECONDS

    def apply_acceptance(self, acceptance_by_accession: dict[str, str]) -> None:
        for key in list(self.filing_ts):
            accepted = acceptance_by_accession.get(key)
            ts = _available_from_acceptance(accepted) if accepted else None
            if ts is not None:
                self.filing_ts[key] = ts
                self.filing_published[key] = accepted
        self.acceptance_loaded = True
        self.reindex()

    def state_index(self, as_ts: float) -> int:
        return bisect_right(self.state_ts, as_ts)

    def published_at(self, as_ts: float) -> str | None:
        index = self.state_index(as_ts)
        if index <= 0:
            return None
        parsed = _parse_dt(self.state_published[index - 1])
        return parsed.isoformat() if parsed is not None else None

    def available_ts(self, row: dict[str, Any]) -> float | None:
        if not row.get("filed"):
            return None
        key = self.filing_key(row)
        ts = self.filing_ts.get(key)
        return ts if ts is not None else _available_from_filed(row.get("filed"))

    def visible_periods(self, tag: str, as_ts: float, unit: str | None = None):
        """Yield ``(unit, row, ts)`` for the latest public value of each period of ``tag``.

        Rows are in availability order, so a later restatement of the same period replaces
        the earlier value only once the restating filing is public.
        """
        for series_unit, series in self.series.get(tag, {}).items():
            if unit is not None and series_unit != unit:
                continue
            visible = bisect_right(series.ts, as_ts)
            latest: dict[tuple, int] = {}
            rows = series.rows
            for index in range(visible):
                row = rows[index]
                latest[(row[_R_START], row[_R_END])] = index
            for index in latest.values():
                yield series_unit, rows[index], series.ts[index]


_BARE_TICKER = re.compile(r"[A-Za-z]{1,6}([.\-/ ][A-Za-z]{1,2})?")  # no digits: "SP500" is an index name, not a ticker


def _as_symbol_list(symbols: Any) -> list:
    """The universe as a list. A bare string is one ticker ("AAPL", "BRK.B"); any other string
    (an index name such as "S&P 500") is an error, because LumiBot has no index membership lists
    and walking the string letter by letter returned a table of empty rows without a word."""
    if isinstance(symbols, str):
        if _BARE_TICKER.fullmatch(symbols.strip()):
            return [symbols.strip()]
        raise ValueError(
            f"A universe must be a list of tickers, for example ['AAPL', 'MSFT']; got the string {symbols!r}. "
            "LumiBot has no index membership lists: pass the tickers you want to screen."
        )
    return list(symbols)


class SECFundamentals:
    """Direct SEC EDGAR client with mandatory local caching and point-in-time helpers."""

    def __init__(
        self,
        strategy: Any | None = None,
        *,
        cache_dir: str | os.PathLike[str] | None = None,
        user_agent: str | None = None,
        min_request_interval_seconds: float = DEFAULT_MIN_REQUEST_INTERVAL_SECONDS,
        cache_mode: str = "auto",
        mutable_cache_ttl_seconds: float = DEFAULT_MUTABLE_CACHE_TTL_SECONDS,
        remote_cache: Any = _DEFAULT_REMOTE_CACHE,
        backtest_end: Any | None = None,
        split_history: Any = _DEFAULT_SPLIT_HISTORY,
    ) -> None:
        """
        Parameters
        ----------
        remote_cache:
            Shared cache for raw SEC files in backtests. Defaults to LumiBot's configured remote
            backtest cache (disabled unless one is configured). Files are stored under
            provider-style keys such as ``sec/companyfacts/CIK0000320193.json`` so every
            backtest machine reuses the same download. Pass ``None`` to keep files local only.
        backtest_end:
            Overrides the backtest end date used to decide whether a shared cached file is
            recent enough. Normally read from the strategy.
        split_history:
            ``callable(symbol) -> [(date, ratio), ...]`` giving a stock's split dates (ratio 2.0
            for a 2-for-1 split, 0.5 for a 1-for-2 reverse split). Used to date splits that
            SEC filings cannot date yet (after the company's latest filing, for example in live
            trading). In a backtest the strategy's own price data is used first. Defaults to
            Yahoo Finance's split history; pass ``None`` to rely only on SEC filings and the
            price data.
        """
        self.strategy = strategy
        self.cache_dir = Path(
            cache_dir
            or os.environ.get("LUMIBOT_SEC_CACHE_DIR")
            or Path.home() / ".lumibot" / "cache" / "sec"
        )
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.user_agent = user_agent or os.environ.get("LUMIBOT_SEC_USER_AGENT") or DEFAULT_SEC_USER_AGENT
        self.min_request_interval_seconds = max(float(min_request_interval_seconds), 0.0)
        normalized_cache_mode = str(cache_mode).strip().lower()
        if normalized_cache_mode not in {"auto", "live", "backtest"}:
            raise ValueError("cache_mode must be one of: auto, live, backtest")
        self.cache_mode = normalized_cache_mode
        self.mutable_cache_ttl_seconds = max(float(mutable_cache_ttl_seconds), 0.0)
        self._remote_cache = remote_cache
        self._backtest_end_override = backtest_end
        self._split_history = split_history
        self._rate_lock = threading.Lock()
        self._next_request_at = 0.0
        self._counter_lock = threading.Lock()
        self.request_count = 0
        self._tickers: dict[str, str] | None = None
        self._tickers_loaded_at = 0.0
        self._tickers_lock = threading.Lock()
        self._timelines: dict[str, _CompanyTimeline] = {}
        self._timeline_locks: dict[str, threading.Lock] = {}
        self._timeline_locks_guard = threading.Lock()
        self._cover_counts: dict[tuple[str, str], dict[str, Any] | None] = {}
        self._cover_counts_lock = threading.Lock()
        self._cover_count_files: dict[str, dict[str, Any]] = {}
        self._as_traded_memo: dict[str, tuple[Any, "_AsTradedPrices"]] = {}
        self._as_traded_lock = threading.Lock()

    @staticmethod
    def _cache_meta_path(cache_path: Path) -> Path:
        return cache_path.with_name(f"{cache_path.name}.meta.json")

    def _cache_meta(self, cache_path: Path) -> dict[str, Any]:
        meta_path = self._cache_meta_path(cache_path)
        if not meta_path.exists():
            return {}
        try:
            payload = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return {}
        return payload if isinstance(payload, dict) else {}

    @staticmethod
    def _response_header(headers: Any, name: str) -> str | None:
        if not headers:
            return None
        for key, value in headers.items():
            if str(key).lower() == name.lower() and value:
                return str(value)
        return None

    def _record_cache_fetch(self, cache_path: Path, response_headers: Any = None) -> str:
        fetched_at = datetime.now(timezone.utc).isoformat()
        previous = self._cache_meta(cache_path)
        etag = self._response_header(response_headers, "etag") or previous.get("etag")
        last_modified = self._response_header(response_headers, "last-modified") or previous.get("last_modified")
        metadata = {"fetched_at": fetched_at}
        if etag:
            metadata["etag"] = etag
        if last_modified:
            metadata["last_modified"] = last_modified
        meta_path = self._cache_meta_path(cache_path)
        meta_path.write_text(json.dumps(metadata, sort_keys=True), encoding="utf-8")
        return fetched_at

    def _cache_fetched_at(self, cache_path: Path) -> str:
        value = self._cache_meta(cache_path).get("fetched_at")
        if value:
            return str(value)
        timestamp = cache_path.stat().st_mtime if cache_path.exists() else time.time()
        return datetime.fromtimestamp(timestamp, timezone.utc).isoformat()

    def _revalidation_headers(self, cache_path: Path) -> dict[str, str]:
        metadata = self._cache_meta(cache_path)
        headers: dict[str, str] = {}
        if metadata.get("etag"):
            headers["If-None-Match"] = str(metadata["etag"])
        if metadata.get("last_modified"):
            headers["If-Modified-Since"] = str(metadata["last_modified"])
        return headers

    def _headers(self) -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "Accept-Encoding": "gzip, deflate",
        }

    def _archive_headers(self) -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "Accept-Encoding": "gzip, deflate",
        }

    def _cache_path(self, *parts: str) -> Path:
        safe = [re.sub(r"[^A-Za-z0-9_.=-]+", "_", str(part)).strip("_") for part in parts]
        return self.cache_dir.joinpath(*safe)

    def _resolved_cache_mode(self) -> str:
        if self.cache_mode != "auto":
            return self.cache_mode
        if self.strategy is not None and bool(getattr(self.strategy, "is_backtesting", False)):
            return "backtest"
        return "live"

    def _backtest_end(self) -> datetime | None:
        candidates = [self._backtest_end_override]
        strategy = self.strategy
        if strategy is not None:
            candidates.append(getattr(strategy, "_backtesting_end", None))
            data_source = getattr(getattr(strategy, "broker", None), "data_source", None)
            candidates.append(getattr(data_source, "datetime_end", None))
        for candidate in candidates:
            parsed = _parse_dt(candidate) if candidate is not None else None
            if parsed is not None:
                return parsed if parsed.tzinfo else parsed.replace(tzinfo=_NEW_YORK)
        return None

    def _cache_fetched_dt(self, cache_path: Path) -> datetime | None:
        fetched = _parse_dt(self._cache_meta(cache_path).get("fetched_at"))
        if fetched is None:
            return None
        return fetched if fetched.tzinfo else fetched.replace(tzinfo=timezone.utc)

    def _cache_is_usable(self, cache_path: Path, *, mutable: bool) -> bool:
        if not cache_path.exists():
            return False
        if not mutable:
            return True
        fetched = self._cache_fetched_dt(cache_path)
        if self._resolved_cache_mode() == "backtest":
            # A copy fetched after the backtest ends holds every filing the backtest can see.
            # An older copy may miss filings inside the window: refetch it, at most once a day.
            backtest_end = self._backtest_end()
            if backtest_end is None:
                return True
            if fetched is None:
                fetched = datetime.fromtimestamp(cache_path.stat().st_mtime, timezone.utc)
            if fetched >= backtest_end:
                return True
            return (datetime.now(timezone.utc) - fetched).total_seconds() < BACKTEST_STALE_REFETCH_SECONDS
        reference = cache_path.stat().st_mtime
        if fetched is not None:
            reference = min(reference, fetched.timestamp())
        age_seconds = max(time.time() - reference, 0.0)
        return age_seconds <= self.mutable_cache_ttl_seconds

    def _remote(self) -> Any | None:
        """The shared backtest cache, or None. Only used in backtest mode."""
        if self._resolved_cache_mode() != "backtest":
            return None
        remote = self._remote_cache
        if remote is _DEFAULT_REMOTE_CACHE:
            try:
                from lumibot.tools.backtest_cache import get_backtest_cache

                remote = get_backtest_cache()
            except Exception:
                remote = None
            self._remote_cache = remote
        if remote is None or not getattr(remote, "enabled", False):
            return None
        return remote

    def _pull_remote(self, cache_path: Path, remote_relative: str | None) -> bool:
        remote = self._remote() if remote_relative else None
        if remote is None:
            return False
        try:
            return bool(remote.ensure_local_file(cache_path, remote_relative=remote_relative))
        except Exception:
            # The shared cache is an accelerator; the SEC remains the source.
            return False

    def _push_remote(self, cache_path: Path, remote_relative: str | None) -> None:
        remote = self._remote() if remote_relative else None
        if remote is None:
            return
        try:
            remote.on_local_update(cache_path, remote_relative=remote_relative)
        except Exception:
            pass

    def _read_cached_json(self, cache_path: Path, *, from_remote: bool = False) -> Any:
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
        if isinstance(payload, dict) and _CACHE_META_KEY in payload:
            meta = payload.pop(_CACHE_META_KEY)
            # A file downloaded from the shared cache carries its SEC fetch time inside it.
            meta_path = self._cache_meta_path(cache_path)
            if isinstance(meta, dict) and meta.get("fetched_at") and (from_remote or not meta_path.exists()):
                self._cache_meta_path(cache_path).write_text(json.dumps(meta, sort_keys=True), encoding="utf-8")
        return payload

    def _write_json_cache(self, cache_path: Path, payload: Any) -> None:
        stored = payload
        if isinstance(payload, dict):
            stored = {**payload, _CACHE_META_KEY: self._cache_meta(cache_path)}
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = cache_path.with_name(f"{cache_path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
        tmp_path.write_text(json.dumps(stored, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp_path, cache_path)

    def _get_json(
        self,
        url: str,
        cache_path: Path,
        *,
        mutable: bool = False,
        remote_relative: str | None = None,
    ) -> Any:
        if self._cache_is_usable(cache_path, mutable=mutable):
            return self._read_cached_json(cache_path)
        if self._pull_remote(cache_path, remote_relative):
            payload = self._read_cached_json(cache_path, from_remote=True)
            if self._cache_is_usable(cache_path, mutable=mutable):
                return payload
        self._rate_limit()
        headers = self._headers()
        if mutable and cache_path.exists():
            headers.update(self._revalidation_headers(cache_path))
        response = requests.get(url, headers=headers, timeout=30)
        if getattr(response, "status_code", None) == 304 and cache_path.exists():
            payload = self._read_cached_json(cache_path)
            self._record_cache_fetch(cache_path, getattr(response, "headers", None))
            self._write_json_cache(cache_path, payload)
            self._push_remote(cache_path, remote_relative)
            return payload
        response.raise_for_status()
        payload = response.json()
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        self._record_cache_fetch(cache_path, getattr(response, "headers", None))
        self._write_json_cache(cache_path, payload)
        self._push_remote(cache_path, remote_relative)
        return payload

    def _get_text(self, url: str, cache_path: Path, *, mutable: bool = False, remote_relative: str | None = None) -> str:
        if self._cache_is_usable(cache_path, mutable=mutable):
            return cache_path.read_text(encoding="utf-8", errors="replace")
        if not mutable and self._pull_remote(cache_path, remote_relative) and cache_path.exists():
            return cache_path.read_text(encoding="utf-8", errors="replace")
        self._rate_limit()
        headers = self._archive_headers()
        if mutable and cache_path.exists():
            headers.update(self._revalidation_headers(cache_path))
        response = requests.get(url, headers=headers, timeout=30)
        if getattr(response, "status_code", None) == 304 and cache_path.exists():
            os.utime(cache_path, None)
            self._record_cache_fetch(cache_path, getattr(response, "headers", None))
            return cache_path.read_text(encoding="utf-8", errors="replace")
        response.raise_for_status()
        text = response.text
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(text, encoding="utf-8", errors="replace")
        self._record_cache_fetch(cache_path, getattr(response, "headers", None))
        if not mutable:
            self._push_remote(cache_path, remote_relative)
        return text

    def _rate_limit(self) -> None:
        """Space request starts by ``min_request_interval_seconds`` across all threads."""
        with self._rate_lock:
            now = time.monotonic()
            start = max(now, self._next_request_at)
            self._next_request_at = start + self.min_request_interval_seconds
        if start > now:
            time.sleep(start - now)
        with self._counter_lock:
            self.request_count += 1

    def _strategy_as_of(self) -> datetime:
        if self.strategy is not None and hasattr(self.strategy, "get_datetime"):
            try:
                return _as_of_datetime(self.strategy.get_datetime())
            except Exception:
                pass
        return datetime.now(timezone.utc)

    def _resolve_as_of(self, as_of: Any | None) -> datetime:
        strategy_as_of = self._strategy_as_of()
        if as_of is None:
            return strategy_as_of
        requested = _as_of_datetime(as_of)
        if self.strategy is not None and bool(getattr(self.strategy, "is_backtesting", False)):
            # A caller-supplied date must never reveal filings after the backtest clock.
            return min(_same_tz(requested, strategy_as_of), strategy_as_of)
        return requested

    def _ticker_map(self) -> dict[str, str]:
        with self._tickers_lock:
            fresh = self._tickers is not None and (
                self._resolved_cache_mode() == "backtest"
                or time.monotonic() - self._tickers_loaded_at <= self.mutable_cache_ttl_seconds
            )
            if fresh:
                return self._tickers  # type: ignore[return-value]
            payload = self._get_json(
                SEC_COMPANY_TICKERS_URL,
                self._cache_path("company_tickers.json"),
                mutable=True,
                remote_relative="sec/company_tickers.json",
            )
            mapping: dict[str, str] = {}
            for entry in payload.values() if isinstance(payload, dict) else ():
                if not isinstance(entry, dict):
                    continue
                ticker = str(entry.get("ticker", "")).upper()
                if ticker and ticker not in mapping and entry.get("cik_str") is not None:
                    mapping[ticker] = f"{int(entry['cik_str']):010d}"
            self._tickers = mapping
            self._tickers_loaded_at = time.monotonic()
            return mapping

    def ticker_to_cik(self, symbol: str) -> str:
        """SEC company id for a ticker.

        The SEC ticker file writes a share class with a dash ("AB-B"). Brokers and data
        providers also write it with a dot, a slash or a space ("AB.B", "AB/B", "AB B"), so
        those spellings are looked up as the dash form when the ticker is not found as given.
        """
        symbol_upper = str(symbol).upper().strip()
        tickers = self._ticker_map()
        cik = tickers.get(symbol_upper)
        if cik is None:
            dashed = re.sub(r"[./ ]", "-", symbol_upper)
            if dashed != symbol_upper:
                cik = tickers.get(dashed)
        if cik is None:
            raise SECTickerNotFoundError(f"No SEC CIK found for ticker {symbol!r}.")
        return cik

    def _get_submissions_payload(self, symbol: str, cik: str | None = None) -> dict[str, Any]:
        cik = cik or self.ticker_to_cik(symbol)
        url = f"{SEC_DATA_BASE_URL}/submissions/CIK{cik}.json"
        cache_path = self._cache_path("submissions", f"CIK{cik}.json")
        payload = self._get_json(
            url,
            cache_path,
            mutable=True,
            remote_relative=f"sec/submissions/CIK{cik}.json",
        )
        return {
            **payload,
            "id": f"sec-submissions-{cik}",
            "source": "sec_edgar_submissions",
            "source_url": url,
            "fetched_at": self._cache_fetched_at(cache_path),
        }

    def get_submissions(self, symbol: str, *, as_of: Any | None = None) -> dict[str, Any]:
        as_of_dt = self._resolve_as_of(as_of)
        return self._filter_submissions_as_of(self._get_submissions_payload(symbol), as_of_dt)

    # ------------------------------------------------------------------
    # Listings: companies that sold shares to the public for the first time
    # ------------------------------------------------------------------

    def _listings_table(self):
        from .listings import TABLE_RELATIVE_PATH, TABLE_REMOTE_RELATIVE, ListingsTable

        cached = getattr(self, "_listings_cache", None)
        if cached is not None:
            return cached
        path = self._cache_path(*TABLE_RELATIVE_PATH)
        if not path.exists():
            self._pull_remote(path, TABLE_REMOTE_RELATIVE)
        if not path.exists():
            raise FileNotFoundError(
                "The SEC listings table is not built yet. Build it once with "
                "self.fundamentals.build_listings_table(years) (about 20 minutes for 2019 to today, "
                "public SEC files only) or point the shared backtest cache at a copy."
            )
        self._listings_cache = ListingsTable.load(path)
        return self._listings_cache

    def get_listings(
        self,
        start: Any | None = None,
        end: Any | None = None,
        *,
        as_of: Any | None = None,
        kinds: Any = ("operating_company",),
    ):
        """Companies whose first final prospectus (SEC form 424B4 or 424B1) is dated in [start, end].

        One row per company, including companies later delisted, acquired or bankrupt:
        ``cik``, ``name``, ``ticker`` (as printed on the prospectus), ``prospectus_date``,
        ``form``, ``kind`` (``operating_company``, ``blank_check`` or ``other`` for funds and
        finance subsidiaries; ``kinds`` picks which, operating companies by default), ``sic``,
        ``delisting_filed`` (the first published delisting or deregistration notice after the prospectus;
        confirmed exchange transfers for the same security class are excluded) and
        ``prospectus_url``. Point in time: in a backtest nothing after the strategy clock is
        returned. The first trade is normally 0 to 2 business days before ``prospectus_date``;
        read it from the stock's first daily bar.
        """
        import pandas as pd

        as_of_dt = self._resolve_as_of(as_of)
        lo = start if start is not None else date(1900, 1, 1)
        hi = end if end is not None else as_of_dt
        rows = self._listings_table().between(lo, hi, as_of=as_of_dt, kinds=kinds)
        columns = ["cik", "name", "ticker", "prospectus_date", "form", "kind", "sic", "delisting_filed", "prospectus_url"]
        return pd.DataFrame(rows, columns=columns)

    def get_listing(self, symbol: str, *, as_of: Any | None = None) -> dict[str, Any] | None:
        """The listing row printed under ``symbol`` and public at ``as_of``, or None."""
        return self._listings_table().for_symbol(symbol, as_of=self._resolve_as_of(as_of))

    def build_listings_table(self, years: Iterable[int], *, progress: Any | None = None):
        """Build (or rebuild) the listings table from public SEC files and save it to the local
        cache and the shared backtest cache. Uses the normal SEC rate limit (10 requests a second);
        only the first ``PROSPECTUS_HEAD_BYTES`` of each prospectus are read."""
        from .listings import (
            PROSPECTUS_HEAD_BYTES,
            TABLE_RELATIVE_PATH,
            TABLE_REMOTE_RELATIVE,
            build_listings,
        )

        def fetch_text(url: str) -> str:
            self._rate_limit()
            response = requests.get(url, headers=self._archive_headers(), timeout=60)
            response.raise_for_status()
            return gzip.decompress(response.content).decode("latin-1") if url.endswith(".gz") else response.text

        def fetch_head(url: str) -> str:
            self._rate_limit()
            with requests.get(url, headers=self._archive_headers(), timeout=60, stream=True) as response:
                response.raise_for_status()
                chunks, size = [], 0
                for chunk in response.iter_content(65536):
                    chunks.append(chunk)
                    size += len(chunk)
                    if size >= PROSPECTUS_HEAD_BYTES:
                        break
            return b"".join(chunks).decode("utf-8", errors="replace")

        def fetch_submissions(cik: int) -> dict[str, Any]:
            identifier = f"{int(cik):010d}"
            payload = self._get_submissions_payload("", cik=identifier)
            historical = []
            for file in payload.get("filings", {}).get("files", ()):
                name = file["name"]
                if not re.fullmatch(rf"CIK{identifier}-submissions-\d+\.json", name):
                    raise ValueError("Unexpected SEC submissions archive name")
                historical.append(self._get_json(
                    f"{SEC_DATA_BASE_URL}/submissions/{name}",
                    self._cache_path("submissions", name),
                    mutable=True,
                    remote_relative=f"sec/submissions/{name}",
                ))
            return {**payload, "historical_filings": historical}

        table = build_listings(
            self,
            years,
            fetch_text=fetch_text,
            fetch_head=fetch_head,
            fetch_submissions=fetch_submissions,
            progress=progress,
        )
        path = self._cache_path(*TABLE_RELATIVE_PATH)
        table.save(path)
        self._push_remote(path, TABLE_REMOTE_RELATIVE)
        self._listings_cache = table
        return table

    # ------------------------------------------------------------------
    # Point-in-time fact table (parsed once per process per company)
    # ------------------------------------------------------------------

    def _companyfacts_location(self, cik: str) -> tuple[str, Path, str]:
        return (
            f"{SEC_DATA_BASE_URL}/api/xbrl/companyfacts/CIK{cik}.json",
            self._cache_path("companyfacts", f"CIK{cik}.json"),
            f"sec/companyfacts/CIK{cik}.json",
        )

    def _load_companyfacts_payload(self, cik: str) -> dict[str, Any]:
        url, cache_path, remote_relative = self._companyfacts_location(cik)
        payload = self._get_json(url, cache_path, mutable=True, remote_relative=remote_relative)
        return payload if isinstance(payload, dict) else {}

    def _compact_facts_location(self, cik: str) -> tuple[Path, str]:
        return (
            self._cache_path("companyfacts_compact", f"CIK{cik}.json.gz"),
            f"sec/companyfacts_compact/CIK{cik}.json.gz",
        )

    def _load_compact_facts(self, cik: str) -> dict[str, Any] | None:
        """The company's compact facts file, if a usable one is in the local or shared cache.

        It is exactly as fresh as the full file it was built from (it carries that file's SEC
        fetch time), so the same freshness rules decide whether it can be used.
        """
        cache_path, remote_relative = self._compact_facts_location(cik)
        from_remote = False
        if not self._cache_is_usable(cache_path, mutable=True):
            if not self._pull_remote(cache_path, remote_relative):
                return None
            from_remote = True
        try:
            with gzip.open(cache_path, "rt", encoding="utf-8") as handle:
                compact = json.load(handle)
        except (OSError, ValueError, EOFError):
            return None
        if not isinstance(compact, dict) or compact.get("version") != _COMPACT_FACTS_VERSION:
            return None
        if not set(_COMPACT_TAGS) <= set(compact.get("tags") or ()):
            return None
        meta_path = self._cache_meta_path(cache_path)
        if compact.get("fetched_at") and (from_remote or not meta_path.exists()):
            meta_path.write_text(json.dumps({"fetched_at": compact["fetched_at"]}), encoding="utf-8")
        if from_remote and not self._cache_is_usable(cache_path, mutable=True):
            return None
        facts: dict[str, Any] = {}
        for taxonomy, by_name in (compact.get("facts") or {}).items():
            facts[taxonomy] = {
                name: {"units": {unit: [dict(zip(_COMPACT_ROW_FIELDS, row)) for row in rows] for unit, rows in units.items()}}
                for name, units in by_name.items()
            }
        compact["facts"] = facts
        return compact

    def _store_compact_facts(self, cik: str, payload: dict[str, Any], timeline: _CompanyTimeline, fetched_at: str) -> None:
        """Save the compact facts file built from the full ``payload`` (best effort)."""
        source = payload.get("facts") if isinstance(payload.get("facts"), dict) else {}
        facts: dict[str, Any] = {}
        for tag in _COMPACT_TAGS:
            taxonomy_name, _, name = tag.rpartition(":")
            taxonomy = source.get(taxonomy_name or "us-gaap")
            fact = taxonomy.get(name) if isinstance(taxonomy, dict) else None
            units = fact.get("units") if isinstance(fact, dict) else None
            if not isinstance(units, dict):
                continue
            kept = {
                unit: [[row.get(field) for field in _COMPACT_ROW_FIELDS] for row in rows if isinstance(row, dict)]
                for unit, rows in units.items()
                if isinstance(rows, list)
            }
            facts.setdefault(taxonomy_name or "us-gaap", {})[name] = kept
        compact = {
            "version": _COMPACT_FACTS_VERSION,
            "cik": cik,
            "fetched_at": fetched_at,
            "tags": list(_COMPACT_TAGS),
            "us_gaap_tags": timeline.us_gaap_tags,
            "filings": {key: [filed, timeline.filing_form.get(key, "")] for key, filed in timeline.filing_filed.items()},
            "facts": facts,
        }
        cache_path, remote_relative = self._compact_facts_location(cik)
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = cache_path.with_name(f"{cache_path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
            with gzip.open(tmp_path, "wt", encoding="utf-8") as handle:
                json.dump(compact, handle, separators=(",", ":"))
            os.replace(tmp_path, cache_path)
            self._cache_meta_path(cache_path).write_text(json.dumps({"fetched_at": fetched_at}), encoding="utf-8")
        except OSError:
            return
        self._push_remote(cache_path, remote_relative)

    def _timeline_lock(self, cik: str) -> threading.Lock:
        with self._timeline_locks_guard:
            lock = self._timeline_locks.get(cik)
            if lock is None:
                lock = self._timeline_locks[cik] = threading.Lock()
            return lock

    def _timeline_is_fresh(self, timeline: _CompanyTimeline) -> bool:
        if self._resolved_cache_mode() == "backtest":
            return True
        return time.monotonic() - timeline.loaded_at <= self.mutable_cache_ttl_seconds

    def _timeline(self, symbol: str, extra_tags: Iterable[str] = ()) -> _CompanyTimeline:
        return self._timeline_for_cik(self.ticker_to_cik(symbol), extra_tags)

    def _timeline_for_cik(self, cik: str, extra_tags: Iterable[str] = ()) -> _CompanyTimeline:
        extra = [tag for tag in extra_tags if tag]
        timeline = self._timelines.get(cik)
        if timeline is not None and self._timeline_is_fresh(timeline) and all(t in timeline.loaded_tags for t in extra):
            return timeline
        with self._timeline_lock(cik):
            timeline = self._timelines.get(cik)
            if timeline is not None and self._timeline_is_fresh(timeline):
                missing = [tag for tag in extra if tag not in timeline.loaded_tags]
                if missing:
                    payload = self._load_companyfacts_payload(cik)
                    with timeline.lock:
                        timeline.add_tags(payload.get("facts") or {}, missing)
                return timeline
            url, cache_path, _remote_relative = self._companyfacts_location(cik)
            tags = set(_COMPACT_TAGS) | set(extra)
            if timeline is not None:
                tags |= timeline.loaded_tags
            compact = self._load_compact_facts(cik)
            if compact is not None:
                rebuilt = _CompanyTimeline(
                    cik, compact, _COMPACT_TAGS, url, str(compact.get("fetched_at") or ""),
                    filings=compact.get("filings") or {}, us_gaap_tags=compact.get("us_gaap_tags") or [],
                )
                missing = tags - rebuilt.loaded_tags
                if missing:  # a tag outside the compact set: read it from the full file
                    payload = self._load_companyfacts_payload(cik)
                    rebuilt.add_tags(payload.get("facts") or {}, missing)
            else:
                payload = self._load_companyfacts_payload(cik)
                fetched_at = self._cache_fetched_at(cache_path)
                rebuilt = _CompanyTimeline(cik, payload, tags, url, fetched_at)
                self._store_compact_facts(cik, payload, rebuilt, fetched_at)
            self._timelines[cik] = rebuilt
            return rebuilt

    def _ensure_acceptance(self, symbol: str, timeline: _CompanyTimeline, as_ts: float | None, *, force: bool = False) -> None:
        """Load acceptance times only when a filing's exact time can change the answer."""
        if timeline.acceptance_loaded:
            return
        if not force and (as_ts is None or not timeline.needs_acceptance(as_ts)):
            return
        with self._timeline_lock(timeline.cik):
            if timeline.acceptance_loaded:
                return
            try:
                acceptance = self._load_acceptance_times(symbol, timeline.cik)
            except Exception:
                # Without acceptance times every filing stays at the conservative
                # "next day" availability. Never retried within this process.
                acceptance = {}
            with timeline.lock:
                timeline.apply_acceptance(acceptance)

    def _acceptance_times_location(self, cik: str) -> tuple[Path, str]:
        name = f"CIK{cik}.v{_ACCEPTANCE_TIMES_VERSION}.json"
        return self._cache_path("submissions_acceptance", name), f"sec/submissions_acceptance/{name}"

    def _load_acceptance_times(self, symbol: str, cik: str) -> dict[str, str]:
        """Accession number -> SEC acceptance time for a company's recent filings.

        PERF: only these two columns of the company's submissions file are used, and that file
        is hundreds of kilobytes. They are kept in a small file of their own (local and shared
        cache) that carries the submissions file's SEC fetch time, so the same freshness rules
        decide whether it can be used. A missing or stale small file is rebuilt from the
        submissions file exactly as before.
        """
        cache_path, remote_relative = self._acceptance_times_location(cik)
        from_remote = False
        usable = self._cache_is_usable(cache_path, mutable=True)
        if not usable and self._pull_remote(cache_path, remote_relative):
            from_remote = True
        if usable or from_remote:
            try:
                stored = json.loads(cache_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                stored = None
            if isinstance(stored, dict) and isinstance(stored.get("acceptance"), dict):
                meta_path = self._cache_meta_path(cache_path)
                if stored.get("fetched_at") and (from_remote or not meta_path.exists()):
                    meta_path.write_text(json.dumps({"fetched_at": stored["fetched_at"]}), encoding="utf-8")
                if self._cache_is_usable(cache_path, mutable=True):
                    return {str(key): str(value) for key, value in stored["acceptance"].items()}
        payload = self._get_submissions_payload(symbol, cik)
        recent = payload.get("filings", {}).get("recent", {})
        accessions = recent.get("accessionNumber") or []
        accepted = recent.get("acceptanceDateTime") or []
        acceptance: dict[str, str] = {}
        for index, accession in enumerate(accessions):
            if index < len(accepted) and accepted[index]:
                acceptance[str(accession)] = str(accepted[index])
        fetched_at = str(payload.get("fetched_at") or "")
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = cache_path.with_name(f"{cache_path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
            tmp_path.write_text(
                json.dumps({"cik": cik, "fetched_at": fetched_at, "acceptance": acceptance}, separators=(",", ":")),
                encoding="utf-8",
            )
            os.replace(tmp_path, cache_path)
            self._cache_meta_path(cache_path).write_text(json.dumps({"fetched_at": fetched_at}), encoding="utf-8")
        except OSError:
            return acceptance
        self._push_remote(cache_path, remote_relative)
        return acceptance

    def _prefetch_acceptance_times(self, symbols: list[str], as_of: Any | None) -> None:
        """Load, in parallel, the acceptance times the companies in ``symbols`` need at ``as_of``.

        The same companies and the same files as the per-company lookup that follows; only the
        waiting is shared instead of one company after another.
        """
        try:
            as_ts = _timestamp(self._resolve_as_of(as_of))
        except Exception:
            return  # the per-company lookup reports the problem as before
        needed: list[tuple[str, _CompanyTimeline]] = []
        for symbol in symbols:
            try:
                timeline = self._timelines.get(self.ticker_to_cik(symbol))
            except Exception:
                continue
            if timeline is not None and not timeline.acceptance_loaded and timeline.needs_acceptance(as_ts):
                needed.append((symbol, timeline))
        if len(needed) < 2:
            return
        with ThreadPoolExecutor(max_workers=min(8, len(needed)), thread_name_prefix="sec-acceptance") as pool:
            list(pool.map(lambda item: self._ensure_acceptance(item[0], item[1], as_ts), needed))

    def _timeline_ready(self, symbol: str) -> bool:
        try:
            timeline = self._timelines.get(self.ticker_to_cik(symbol))
        except Exception:
            return False
        return timeline is not None and self._timeline_is_fresh(timeline)

    def _point_in_time(self, symbol: str, as_of: Any | None, extra_tags: Iterable[str] = ()):
        as_of_dt = self._resolve_as_of(as_of)
        as_ts = _timestamp(as_of_dt)
        timeline = self._timeline(symbol, extra_tags)
        # The ticker map is today's. On a date before the current registrant had filed anything,
        # use the registrant that filed for the same business then (company_records.py).
        while timeline.state_index(as_ts) == 0 and timeline.cik in PREDECESSOR_CIK:
            try:
                timeline = self._timeline_for_cik(PREDECESSOR_CIK[timeline.cik], extra_tags)
            except Exception:
                break
        self._ensure_acceptance(symbol, timeline, as_ts)
        return as_of_dt, as_ts, timeline

    def _has_filings_at(self, symbol: str, as_of: Any | None) -> bool:
        """True unless the company is known to have filed nothing by ``as_of`` (then no price is needed)."""
        try:
            _as_of_dt, as_ts, timeline = self._point_in_time(symbol, as_of)
            return self._no_history_reason(symbol, timeline, as_ts) is None
        except Exception:
            return True  # unknown: keep the old behavior and let get_metrics report it

    def _no_history_reason(self, symbol: str, timeline: _CompanyTimeline, as_ts: float) -> str | None:
        """Why a ticker has no SEC history at ``as_ts``, when its registrant had filed nothing yet.

        The SEC ticker map is today's: after a reorganization a ticker points at the new
        registrant, whose filings start at the reorganization. SEC data does not link it to
        its predecessor registrant. Known predecessors are listed in ``company_records.py``
        and used automatically; for any other ticker LumiBot does not guess one.
        """
        if timeline.state_index(as_ts) > 0:
            return None
        filed = sorted(value for value in timeline.filing_filed.values() if value)
        first = (
            f"whose first filing with financial data is dated {filed[0]}"
            if filed
            else "which has no financial data in SEC filings"
        )
        return (
            f"no SEC filings for {str(symbol).upper()} before {_iso_from_timestamp(as_ts)[:10]}: the SEC ticker map "
            f"(today's) points {str(symbol).upper()} to CIK {timeline.cik}, {first}. If the company changed "
            "registrant (for example a new holding company), its earlier history is under the predecessor's "
            "CIK, which SEC data does not link to this ticker"
        )

    def _provenance(self, timeline: _CompanyTimeline) -> dict[str, Any]:
        return {
            "id": f"sec-companyfacts-{timeline.cik}",
            "source": "sec_edgar_companyfacts",
            "source_url": timeline.source_url,
            "fetched_at": timeline.fetched_at,
        }

    @staticmethod
    def _fact_output(tag: str | None, unit: str, row: tuple, ts: float) -> dict[str, Any]:
        output = {
            "value": row[_R_VAL],
            "unit": unit,
            "filed": row[_R_FILED],
            "form": row[_R_FORM],
            "fy": row[_R_FY],
            "fp": row[_R_FP],
            "frame": row[_R_FRAME],
            "start": row[_R_START],
            "end": row[_R_END],
            "accession_number": row[_R_ACCN],
            "available_at": _iso_from_timestamp(ts),
        }
        if tag is not None:
            output = {"tag": tag, **output}
        return output

    def preload(
        self,
        symbols: Iterable[str],
        *,
        max_workers: int = 8,
        include_submissions: bool = False,
    ) -> dict[str, Any]:
        """Warm the fact table for a whole universe in one call.

        Downloads (or reads from the shared or local cache) every company's companyfacts file
        in parallel, with request starts spaced to stay under SEC's 10 requests per second,
        and builds each point-in-time table. Later statement calls for these symbols are
        in-memory lookups. Symbols the SEC does not cover are reported, not raised.

        ``include_submissions`` also loads each company's filing acceptance times up front.
        Without it they are loaded on demand, only for a company and date where an exact
        filing time can change the answer.
        """
        started = time.perf_counter()
        requests_before = self.request_count
        unique = list(dict.fromkeys(str(symbol).upper().strip() for symbol in _as_symbol_list(symbols) if str(symbol or "").strip()))
        self._ticker_map()

        def load(symbol: str) -> tuple[str, str, str | None]:
            try:
                timeline = self._timeline(symbol)
            except SECTickerNotFoundError:
                return symbol, "missing", "no_sec_cik"
            except requests.HTTPError as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status == 404:
                    return symbol, "missing", "no_companyfacts"
                return symbol, "error", f"{type(exc).__name__}: {exc}"
            except Exception as exc:
                return symbol, "error", f"{type(exc).__name__}: {exc}"
            if not timeline.series:
                return symbol, "missing", "no_us_gaap_facts"
            predecessor = PREDECESSOR_CIK.get(timeline.cik)
            while predecessor:  # earlier registrants of the same business, for dates before the change
                try:
                    self._timeline_for_cik(predecessor)
                except Exception:
                    break
                predecessor = PREDECESSOR_CIK.get(predecessor)
            if include_submissions:
                self._ensure_acceptance(symbol, timeline, None, force=True)
            return symbol, "loaded", None

        results: list[tuple[str, str, str | None]] = []
        if unique:
            workers = max(1, min(int(max_workers), len(unique)))
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="sec-preload") as pool:
                results = list(pool.map(load, unique))
        return {
            "loaded": [symbol for symbol, status, _ in results if status == "loaded"],
            "missing": [symbol for symbol, status, _ in results if status == "missing"],
            "errors": {symbol: reason for symbol, status, reason in results if status == "error"},
            "reasons": {symbol: reason for symbol, status, reason in results if status == "missing"},
            "sec_requests": self.request_count - requests_before,
            "seconds": round(time.perf_counter() - started, 3),
        }

    def get_fact_history(
        self,
        symbol: str,
        tags: str | Iterable[str],
        *,
        as_of: Any | None = None,
        unit: str | None = None,
    ) -> dict[str, Any]:
        """Every reported period of a us-gaap fact, with the value known at ``as_of``.

        Each period (start, end) appears once, with the value from the latest filing public at
        ``as_of``. A restatement filed later never shows before its filing is public, and an
        older year amended later never hides newer periods. ``tags`` may be one tag or a list
        in priority order; the first tag that reports a period supplies its value. Values are
        sorted by period end, oldest first, and include annual, quarterly and year-to-date
        periods exactly as filed (use ``start``, ``end``, ``fp`` and ``form`` to pick).
        """
        tag_list = [tags] if isinstance(tags, str) else [str(tag) for tag in tags]
        as_of_dt, as_ts, timeline = self._point_in_time(symbol, as_of, tag_list)
        chosen: dict[tuple, tuple[int, float, str, str, tuple]] = {}
        with timeline.lock:
            for priority, tag in enumerate(tag_list):
                for series_unit, row, ts in timeline.visible_periods(tag, as_ts, unit):
                    key = (row[_R_START], row[_R_END], series_unit)
                    if key not in chosen or chosen[key][0] > priority:
                        chosen[key] = (priority, ts, tag, series_unit, row)
        values = [
            self._fact_output(tag, series_unit, row, ts)
            for _priority, ts, tag, series_unit, row in chosen.values()
        ]
        values.sort(key=lambda item: (str(item.get("end") or ""), str(item.get("start") or "")))
        return {
            "symbol": str(symbol).upper(),
            "cik": timeline.cik,
            "tags": tag_list,
            "as_of": as_of_dt.isoformat(),
            **self._provenance(timeline),
            "published_at": timeline.published_at(as_ts),
            "values": values,
        }

    def get_company_facts(
        self,
        symbol: str,
        *,
        as_of: Any | None = None,
        raw: bool = False,
        max_facts: int | None = _DEFAULT_COMPANY_FACTS_LIMIT,
    ) -> dict[str, Any]:
        as_of_dt, as_ts, timeline = self._point_in_time(symbol, as_of)
        provenance = self._provenance(timeline)
        if raw:
            payload = self._load_companyfacts_payload(timeline.cik)
            filtered = self._filter_company_facts_visible(payload, timeline, as_ts)
            filtered["as_of"] = as_of_dt.isoformat()
            filtered.update(provenance)
            filtered["published_at"] = self._latest_company_fact_publication(filtered)
            return filtered
        limit = None if max_facts is None else max(int(max_facts), 1)
        memo_key = ("compact", limit, timeline.state_index(as_ts))
        with timeline.lock:
            cached = timeline.memo.get(memo_key)
        if cached is None:
            cached = self._compact_facts(timeline, as_ts, limit)
            with timeline.lock:
                timeline.memo[memo_key] = cached
        facts, truncated = cached
        return {
            "symbol": str(symbol).upper(),
            "cik": timeline.cik,
            "as_of": as_of_dt.isoformat(),
            **provenance,
            "facts": {tag: dict(value) for tag, value in facts.items()},
            "fact_count": len(facts),
            "truncated": truncated,
            "max_facts": max_facts,
            "published_at": timeline.published_at(as_ts),
        }

    def _compact_facts(self, timeline: _CompanyTimeline, as_ts: float, limit: int | None):
        available = set(timeline.us_gaap_tags)
        ordered = [tag for tag in _PRIORITY_COMPANY_FACT_TAGS if tag in available]
        seen = set(ordered)
        ordered.extend(tag for tag in timeline.us_gaap_tags if tag not in seen)
        facts: dict[str, Any] = {}
        payload_us_gaap: dict[str, Any] | None = None
        truncated = False
        for tag in ordered:
            if limit is not None and len(facts) >= limit:
                truncated = True
                break
            if tag in timeline.loaded_tags:
                latest = self._latest_visible(timeline, tag, as_ts)
            else:
                # Tags outside the statement maps are not held in memory; read them from the
                # cached file once per call (results are memoised per filing state).
                if payload_us_gaap is None:
                    payload = self._load_companyfacts_payload(timeline.cik)
                    payload_us_gaap = (payload.get("facts") or {}).get("us-gaap") or {}
                latest = self._latest_visible_from_payload(timeline, payload_us_gaap.get(tag) or {}, as_ts)
            if latest is not None:
                facts[tag] = latest
        return facts, truncated

    @staticmethod
    def _latest_key(end: Any, ts: float) -> tuple:
        # Newest period first; for the same period the most recently public value.
        return (str(end or ""), ts)

    def _latest_visible(self, timeline: _CompanyTimeline, tag: str, as_ts: float) -> dict[str, Any] | None:
        best = None
        for series_unit, row, ts in timeline.visible_periods(tag, as_ts):
            key = self._latest_key(row[_R_END], ts)
            if best is None or key > best[0]:
                best = (key, series_unit, row, ts)
        if best is None:
            return None
        return self._fact_output(None, best[1], best[2], best[3])

    def _latest_visible_from_payload(
        self, timeline: _CompanyTimeline, tag_payload: dict[str, Any], as_ts: float
    ) -> dict[str, Any] | None:
        best = None
        units = tag_payload.get("units") if isinstance(tag_payload, dict) else None
        for unit, rows in units.items() if isinstance(units, dict) else ():
            for row in rows if isinstance(rows, list) else ():
                if not isinstance(row, dict):
                    continue
                ts = timeline.available_ts(row)
                if ts is None or ts > as_ts:
                    continue
                key = self._latest_key(row.get("end"), ts)
                if best is None or key > best[0]:
                    best = (key, unit, row, ts)
        if best is None:
            return None
        _key, unit, row, ts = best
        return {
            "value": row.get("val"),
            "unit": unit,
            "filed": row.get("filed"),
            "form": row.get("form"),
            "fy": row.get("fy"),
            "fp": row.get("fp"),
            "frame": row.get("frame"),
            "start": row.get("start"),
            "end": row.get("end"),
            "accession_number": row.get("accn"),
            "available_at": _iso_from_timestamp(ts),
        }

    def _filter_company_facts_visible(
        self, payload: dict[str, Any], timeline: _CompanyTimeline, as_ts: float
    ) -> dict[str, Any]:
        """Raw companyfacts with only the rows public at ``as_ts`` (no deep copy)."""
        filtered = {key: value for key, value in payload.items() if key != "facts"}
        facts_out: dict[str, Any] = {}
        facts = payload.get("facts")
        for taxonomy_name, taxonomy in facts.items() if isinstance(facts, dict) else ():
            if not isinstance(taxonomy, dict):
                facts_out[taxonomy_name] = taxonomy
                continue
            taxonomy_out: dict[str, Any] = {}
            for tag, fact in taxonomy.items():
                if not isinstance(fact, dict):
                    taxonomy_out[tag] = fact
                    continue
                units = fact.get("units")
                fact_out = {key: value for key, value in fact.items() if key != "units"}
                units_out: dict[str, Any] = {}
                for unit, rows in units.items() if isinstance(units, dict) else ():
                    if not isinstance(rows, list):
                        units_out[unit] = rows
                        continue
                    visible = []
                    for row in rows:
                        if not isinstance(row, dict):
                            continue
                        ts = timeline.available_ts(row)
                        if ts is None or ts <= as_ts:
                            visible.append(row)
                    units_out[unit] = visible
                fact_out["units"] = units_out
                taxonomy_out[tag] = fact_out
            facts_out[taxonomy_name] = taxonomy_out
        filtered["facts"] = facts_out
        return filtered

    @staticmethod
    def _latest_company_fact_publication(payload: dict[str, Any]) -> str | None:
        latest: datetime | None = None
        facts = payload.get("facts") or {}
        for taxonomy in facts.values() if isinstance(facts, dict) else ():
            for fact in taxonomy.values() if isinstance(taxonomy, dict) else ():
                units = fact.get("units") if isinstance(fact, dict) else None
                for rows in units.values() if isinstance(units, dict) else ():
                    for row in rows if isinstance(rows, list) else ():
                        published = _parse_dt(row.get("acceptanceDateTime") or row.get("filed")) if isinstance(row, dict) else None
                        if published is not None and (latest is None or _same_tz(published, latest) > latest):
                            latest = published
        return latest.isoformat() if latest is not None else None

    def _filter_company_facts_as_of(self, payload: dict[str, Any], as_of: datetime) -> dict[str, Any]:
        filtered = copy.deepcopy(payload)
        facts = filtered.get("facts", {})
        if isinstance(facts, dict):
            for taxonomy in facts.values():
                if not isinstance(taxonomy, dict):
                    continue
                for fact in taxonomy.values():
                    units = fact.get("units") if isinstance(fact, dict) else None
                    if not isinstance(units, dict):
                        continue
                    for unit, rows in list(units.items()):
                        if not isinstance(rows, list):
                            continue
                        visible_rows = []
                        for row in rows:
                            if not isinstance(row, dict):
                                continue
                            published = _available_from_filed_dt(row.get("filed") or row.get("acceptanceDateTime"))
                            if published is None or _timestamp(published) <= _timestamp(as_of):
                                visible_rows.append(row)
                        units[unit] = visible_rows
        filtered["as_of"] = as_of.isoformat()
        return filtered

    def _filter_submissions_as_of(self, payload: dict[str, Any], as_of: datetime) -> dict[str, Any]:
        filtered = copy.deepcopy(payload)
        recent = filtered.get("filings", {}).get("recent", {})
        if not isinstance(recent, dict):
            filtered["as_of"] = as_of.isoformat()
            filtered["published_at"] = None
            return filtered
        forms = recent.get("form")
        if not isinstance(forms, list):
            filtered["as_of"] = as_of.isoformat()
            filtered["published_at"] = None
            return filtered
        acceptances = recent.get("acceptanceDateTime", [])
        filing_dates = recent.get("filingDate", [])
        keep_indexes = []
        for index in range(len(forms)):
            raw = acceptances[index] if index < len(acceptances) and acceptances[index] else None
            if not raw and index < len(filing_dates):
                raw = filing_dates[index]
            published = _available_from_filed_dt(raw)
            if published is not None and _timestamp(published) <= _timestamp(as_of):
                keep_indexes.append(index)
        for key, values in list(recent.items()):
            if isinstance(values, list):
                recent[key] = [values[index] for index in keep_indexes if index < len(values)]
        filtered["as_of"] = as_of.isoformat()
        recent_acceptances = recent.get("acceptanceDateTime", [])
        recent_filing_dates = recent.get("filingDate", [])
        published_values = [value for value in recent_acceptances if value] or [
            value for value in recent_filing_dates if value
        ]
        filtered["published_at"] = max(published_values, default=None)
        return filtered

    def get_income_statement(self, symbol: str, *, as_of: Any | None = None, raw: bool = False) -> dict[str, Any]:
        return self._normalized_statement(
            symbol, INCOME_STATEMENT_TAGS, as_of=as_of, raw=raw, statement="income_statement"
        )

    def get_balance_sheet(self, symbol: str, *, as_of: Any | None = None, raw: bool = False) -> dict[str, Any]:
        return self._normalized_statement(symbol, BALANCE_SHEET_TAGS, as_of=as_of, raw=raw, statement="balance_sheet")

    def get_cash_flow(self, symbol: str, *, as_of: Any | None = None, raw: bool = False) -> dict[str, Any]:
        statement = self._normalized_statement(symbol, CASH_FLOW_TAGS, as_of=as_of, raw=raw, statement="cash_flow")
        rows = statement.get("values", {})
        ocf = (
            rows.get("operating_cash_flow", {}).get("value")
            if isinstance(rows.get("operating_cash_flow"), dict)
            else None
        )
        capex = rows.get("capex", {}).get("value") if isinstance(rows.get("capex"), dict) else None
        if ocf is not None and capex is not None:
            try:
                rows["free_cash_flow"] = {"value": float(ocf) - abs(float(capex)), "derived": True}
            except Exception:
                pass
        return statement

    def _normalized_statement(
        self,
        symbol: str,
        tag_map: dict[str, list[str]],
        *,
        as_of: Any | None,
        raw: bool,
        statement: str,
    ) -> dict[str, Any]:
        if raw:
            return self.get_company_facts(symbol, as_of=as_of, raw=True)
        as_of_dt, as_ts, timeline = self._point_in_time(symbol, as_of)
        # The answer only changes when a new filing becomes public, so it is computed once per
        # filing state and then reused for every date until the next filing.
        memo_key = (statement, timeline.state_index(as_ts))
        with timeline.lock:
            cached = timeline.memo.get(memo_key)
        if cached is None:
            with timeline.lock:
                cached = self._compute_statement(timeline, tag_map, as_ts)
                timeline.memo[memo_key] = cached
        values, anchor, warnings = cached
        no_history = self._no_history_reason(symbol, timeline, as_ts)
        if no_history:
            warnings = [*warnings, {"field": None, "message": no_history}]
        return {
            "symbol": str(symbol).upper(),
            "cik": timeline.cik,
            "statement": statement,
            "as_of": as_of_dt.isoformat(),
            **self._provenance(timeline),
            "published_at": timeline.published_at(as_ts),
            "values": {field: dict(value) for field, value in values.items()},
            "anchor": dict(anchor) if anchor else None,
            "warnings": copy.deepcopy(warnings),
        }

    def _compute_statement(self, timeline: _CompanyTimeline, tag_map: dict[str, list[str]], as_ts: float):
        field_candidates: dict[str, list[dict[str, Any]]] = {}
        for field, tags in tag_map.items():
            candidates = []
            for tag in tags:
                for series_unit, row, ts in timeline.visible_periods(tag, as_ts):
                    candidate = self._fact_output(tag, series_unit, row, ts)
                    candidate["_ts"] = ts
                    candidates.append(candidate)
            if candidates:
                candidates.sort(key=lambda row, tags=tags: self._statement_candidate_sort_key(row, tags), reverse=True)
                field_candidates[field] = candidates

        anchor = self._statement_anchor(field_candidates)
        values: dict[str, Any] = {}
        warnings: list[dict[str, Any]] = []
        keys = ("tag", "filed", "form", "fy", "fp", "start", "end", "accession_number")
        for field, candidates in field_candidates.items():
            chosen = self._best_matching_statement_fact(candidates, anchor)
            if chosen is not None:
                values[field] = {key: value for key, value in chosen.items() if key != "_ts"}
                continue
            latest = candidates[0]
            warnings.append(
                {
                    "field": field,
                    "message": (
                        "Latest fact did not match the statement period anchor and was omitted "
                        "to avoid mixing facts from different SEC filings or periods."
                    ),
                    "latest_candidate": {key: latest.get(key) for key in keys},
                    "anchor": {key: anchor.get(key) if anchor else None for key in keys},
                }
            )
        anchor_out = {key: anchor.get(key) for key in keys} if anchor else None
        return values, anchor_out, warnings

    def _statement_candidate_sort_key(self, row: dict[str, Any], tags: list[str] | None = None) -> tuple[Any, ...]:
        # Newest period first. Sorting by filing date first let a later amendment of an older
        # year (or a comparative restated in a newer filing) become the "current" statement.
        # For the same period, the most recently public value wins (restatements apply only
        # once their filing is public; see visible_periods).
        form_priority = {
            "10-K": 5,
            "20-F": 5,
            "40-F": 5,
            "10-Q": 4,
            "8-K": 2,
        }.get(str(row.get("form") or "").upper(), 1)
        tag_priority = 0
        if tags:
            try:
                tag_priority = len(tags) - tags.index(str(row.get("tag") or ""))
            except ValueError:
                tag_priority = 0
        return (
            str(row.get("end") or ""),
            float(row.get("_ts") or 0.0),
            str(row.get("start") or ""),
            form_priority,
            tag_priority,
        )

    def _statement_anchor(self, field_candidates: dict[str, list[dict[str, Any]]]) -> dict[str, Any] | None:
        candidates: list[dict[str, Any]] = []
        for rows in field_candidates.values():
            candidates.extend(rows)
        if not candidates:
            return None
        return sorted(candidates, key=lambda row: self._statement_candidate_sort_key(row), reverse=True)[0]

    def _best_matching_statement_fact(
        self,
        candidates: list[dict[str, Any]],
        anchor: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        if not candidates:
            return None
        if anchor is None:
            return candidates[0]
        for candidate in candidates:
            if self._same_statement_period(candidate, anchor):
                return candidate
        return None

    def _same_statement_period(self, candidate: dict[str, Any], anchor: dict[str, Any]) -> bool:
        candidate_end = str(candidate.get("end") or "").strip()
        anchor_end = str(anchor.get("end") or "").strip()
        if candidate_end and anchor_end and candidate_end != anchor_end:
            # A comparative from the same filing is a different period, never this statement.
            return False
        candidate_accn = str(candidate.get("accession_number") or "").strip()
        anchor_accn = str(anchor.get("accession_number") or "").strip()
        if candidate_accn and anchor_accn and candidate_accn == anchor_accn:
            return True
        if not candidate_end or not anchor_end:
            return False
        for key in ("start", "fy", "fp", "form"):
            candidate_value = str(candidate.get(key) or "").strip()
            anchor_value = str(anchor.get(key) or "").strip()
            if candidate_value and anchor_value and candidate_value != anchor_value:
                return False
        return True

    # ------------------------------------------------------------------
    # Ready-made point-in-time metrics
    # ------------------------------------------------------------------

    def get_metric(
        self,
        symbol: str,
        name: str,
        *,
        as_of: Any | None = None,
        price: float | None = None,
    ) -> float | None:
        """One fundamental metric as of the backtest date, or None when it cannot be computed.

        ``name`` is one of ``FUNDAMENTAL_METRICS``. Use ``get_metrics`` to see why a value is
        None and which filing each value came from.
        """
        if name not in FUNDAMENTAL_METRICS:
            raise ValueError(f"Unknown fundamental metric {name!r}. Choose from: {', '.join(FUNDAMENTAL_METRICS)}.")
        return self.get_metrics(symbol, [name], as_of=as_of, price=price)["values"][name]

    def get_metrics(
        self,
        symbol: str,
        metrics: Iterable[str] | None = None,
        *,
        as_of: Any | None = None,
        price: float | None = None,
    ) -> dict[str, Any]:
        """Point-in-time fundamentals and ratios for one company.

        Every value uses only filings public at ``as_of`` (the strategy's current time in a
        backtest). Trailing-twelve-month (TTM) values are built from the latest annual report
        plus the latest year-to-date quarter minus the same quarter a year earlier, exactly as
        filed. Balance sheet values are the latest filed. Nothing is estimated, carried past
        what was filed, or treated as zero when missing: a metric that cannot be computed is
        None and ``reasons`` says why.

        Price-based metrics (``market_cap``, ``pe_ratio``, ``ps_ratio``, ``pb_ratio``) use
        ``price`` when given, otherwise the strategy's last price at the current bar. ``price``
        is the price as traded on ``as_of``.

        Market cap rule: shares outstanding on the ``as_of`` share basis x the price a share
        traded at on ``as_of``. A backtest price adjusted for later splits or dividends is
        first turned back into the price traded that day (from the data source's as-traded
        closes when it has them, otherwise from the splits its price data lists). When that
        is not possible the value is None with a reason: an adjusted price is never
        multiplied by a share count as if it had traded.

        Share counts: a filed count that is more than 50 times away from the company's other
        filed share counts (a filing at the wrong scale) is not used; see
        ``_filed_share_count``.

        Stock splits: diluted EPS, shares outstanding and book value per share are converted to
        the share basis in force at ``as_of`` (a filing made before a 10-for-1 split reports
        EPS ten times higher than the shares that trade after it). When a split cannot be dated
        reliably the value is None with a reason, never a number on the wrong basis.

        Returns ``{"symbol", "as_of", "values", "reasons", "periods", "price"}``. ``periods``
        names the period end, accession number and availability time behind each value.
        """
        requested = list(FUNDAMENTAL_METRICS) if metrics is None else [str(name) for name in metrics]
        unknown = [name for name in requested if name not in FUNDAMENTAL_METRICS]
        if unknown:
            raise ValueError(f"Unknown fundamental metric(s) {unknown}. Choose from: {', '.join(FUNDAMENTAL_METRICS)}.")
        as_of_dt, as_ts, timeline = self._point_in_time(symbol, as_of)
        context = _MetricContext(self, timeline, as_of_dt, as_ts)
        context.symbol = str(symbol).upper().strip()
        sec_events = _sec_split_events(timeline)
        price_loader = self._price_source_splits(symbol, sec_events)
        context.basis = _SplitBasis(
            sec_events,
            _sec_horizon(timeline),
            price_loader=price_loader,
            fallback_loader=lambda: self._external_split_history(symbol),
        )
        no_history = self._no_history_reason(symbol, timeline, as_ts)
        # PERF: a company with no filing yet has no price metric either way; loading its price
        # would only download history (one request per company in a many-company screen).
        if not no_history and any(name in _PRICE_METRICS for name in requested):
            context.price, context.price_reason = self._metric_price(symbol, price, context, price_loader)
        values: dict[str, Any] = {}
        reasons: dict[str, str] = {}
        periods: dict[str, Any] = {}
        with timeline.lock:
            for name in requested:
                if no_history:
                    values[name], reasons[name] = None, no_history
                    continue
                value, reason, period = context.metric(name)
                values[name] = value
                if value is None:
                    reasons[name] = reason or "not available"
                if period:
                    periods[name] = period
        return {
            "symbol": str(symbol).upper(),
            "cik": timeline.cik,
            "as_of": as_of_dt.isoformat(),
            "price": context.price,
            "values": values,
            "reasons": reasons,
            "periods": periods,
            **self._provenance(timeline),
        }

    def get_metrics_table(
        self,
        symbols: Iterable[str],
        metrics: Iterable[str] | None = None,
        *,
        as_of: Any | None = None,
        prices: dict[str, float] | None = None,
        preload: bool = True,
    ):
        """``get_metrics`` for a whole universe, as a pandas DataFrame (one row per symbol).

        Columns are the metrics, ``cik`` (the SEC company id the values came from: two tickers
        of one company, such as two share classes, share it) and ``reasons`` (a dict of why
        each missing value is None).
        Symbols the SEC does not cover get a row of None. ``prices`` maps symbol to price;
        symbols without one use the strategy's last price.
        """
        import pandas as pd

        requested = list(FUNDAMENTAL_METRICS) if metrics is None else [str(name) for name in metrics]
        symbols = _as_symbol_list(symbols)
        unknown = [name for name in requested if name not in FUNDAMENTAL_METRICS]
        if unknown:  # a misspelt name blanked every value with the reason buried in a dict column
            raise ValueError(f"Unknown fundamental metric(s) {unknown}. Choose from: {', '.join(FUNDAMENTAL_METRICS)}.")
        symbol_list = list(dict.fromkeys(str(symbol).upper().strip() for symbol in symbols if str(symbol or "").strip()))
        given_prices = {str(key).upper() for key, value in (prices or {}).items() if value is not None}
        stored = self._stored_metric_rows([s for s in symbol_list if s not in given_prices], requested, as_of)
        if stored:
            # PERF: rows built ahead of time (metrics_history.py) need no SEC load and no price
            # history here. Each row is get_metrics at an earlier session close, so no look-ahead.
            all_symbols, symbol_list = symbol_list, [s for s in symbol_list if s not in stored]
            if not symbol_list:
                frame = pd.DataFrame.from_dict(
                    {s: stored[s] for s in all_symbols}, orient="index", columns=[*requested, "cik", "reasons"], dtype=object
                )
                frame.index.name = "symbol"
                return frame
            # The stored rows cover this date, so they are the screen's source: a symbol they leave
            # out (no filing data or no reliable close that day) gets no value. Pricing it live would
            # download its history (one request per left-out company, hundreds in an S&P 500 screen).
            # Symbols with a given price are computed from that price as before.
            given = [s for s in symbol_list if s in given_prices]
            rest = self.get_metrics_table(given, requested, as_of=as_of, prices=prices, preload=preload) if given else None
            reason = "not in the stored daily fundamentals table for this date (no filing data or no reliable close)"
            missing = {**{name: None for name in requested}, "cik": None, "reasons": {name: reason for name in requested}}
            rows = {
                s: stored[s] if s in stored else (rest.loc[s].to_dict() if rest is not None and s in given else dict(missing))
                for s in all_symbols
            }
            frame = pd.DataFrame.from_dict(rows, orient="index", columns=[*requested, "cik", "reasons"], dtype=object)
            frame.index.name = "symbol"
            return frame
        if preload:
            # Companies already loaded and fresh need no second pass (one thread task each).
            pending = [symbol for symbol in symbol_list if not self._timeline_ready(symbol)]
            if pending:
                self.preload(pending)
        self._prefetch_acceptance_times(symbol_list, as_of)
        price_map = {str(key).upper(): value for key, value in (prices or {}).items()}
        if any(name in _PRICE_METRICS for name in requested):
            self._prefetch_as_traded_prices(
                [s for s in symbol_list if price_map.get(s) is None and self._has_filings_at(s, as_of)]
            )
        rows: dict[str, dict[str, Any]] = {}
        for symbol in symbol_list:
            try:
                result = self.get_metrics(symbol, requested, as_of=as_of, price=price_map.get(symbol))
                row = dict(result["values"])
                row["cik"] = result["cik"]
                row["reasons"] = result["reasons"]
            except SECTickerNotFoundError:
                row = {name: None for name in requested}
                row["reasons"] = {name: "no SEC data for this symbol (not in the SEC ticker map)" for name in requested}
            except Exception as exc:
                row = {name: None for name in requested}
                row["reasons"] = {name: f"SEC data unavailable: {type(exc).__name__}: {exc}" for name in requested}
            rows[symbol] = row
        frame = pd.DataFrame.from_dict(rows, orient="index", columns=[*requested, "cik", "reasons"], dtype=object)
        frame.index.name = "symbol"
        return frame

    def _stored_metric_rows(self, symbols: list[str], metrics: list[str], as_of: Any | None) -> dict[str, dict[str, Any]]:
        """Stored daily rows usable at ``as_of`` (backtests only); {} when none apply."""
        from . import metrics_history

        if not symbols or self._resolved_cache_mode() != "backtest" or not metrics_history.reading_enabled():
            return {}
        try:
            history = self.__dict__.get("_metrics_history")
            if history is None:
                history = self.__dict__["_metrics_history"] = metrics_history.MetricsHistory(self)
            return history.lookup(symbols, metrics, self._resolve_as_of(as_of))
        except Exception:
            return {}  # stored rows are only a shortcut: compute as before

    def _cover_share_counts(self, timeline: _CompanyTimeline, as_ts: float) -> dict[str, Any] | None:
        """Per-class share counts from the cover page of the latest 10-K or 10-Q public at ``as_ts``.

        The SEC company facts file leaves out values filed per share class, so a company with
        several classes has no share count there. The filing's own XBRL data has them. Two small
        SEC requests per filing (its file list and its XBRL data), cached like filing documents;
        only made for a company with no usable share count. Returns None when nothing is found.
        """
        best: tuple[str, float] | None = None
        with timeline.lock:
            for key, ts in timeline.filing_ts.items():
                if ts > as_ts or key.startswith("filed:"):
                    continue
                if not timeline.filing_form.get(key, "").startswith(("10-K", "10-Q")):
                    continue
                if best is None or ts > best[1]:
                    best = (key, ts)
        if best is None:
            return None
        accession, ts = best
        memo_key = (timeline.cik, accession)
        with self._cover_counts_lock:
            if memo_key in self._cover_counts:
                return self._cover_counts[memo_key]
        try:
            counts = self._load_cover_share_counts(timeline.cik, accession)
        except Exception:
            counts = None  # not retried in this process; the caller reports the share count as missing
        result = None
        if counts and counts.get("classes"):
            result = {
                **counts,
                "accession_number": accession,
                "form": timeline.filing_form.get(accession),
                "filed": timeline.filing_filed.get(accession),
                "available_at": _iso_from_timestamp(ts),
            }
        with self._cover_counts_lock:
            self._cover_counts[memo_key] = result
        return result

    def _cover_counts_location(self, cik: str) -> tuple[Path, str]:
        name = f"CIK{cik}.v{_COVER_COUNTS_VERSION}.json"
        return self._cache_path("cover_share_counts", name), f"sec/cover_share_counts/{name}"

    def _company_cover_counts(self, cik: str) -> dict[str, Any]:
        """Accession number -> cover-page share counts already read for this company.

        PERF: reading one filing's counts needs its file list and its XBRL data (megabytes).
        The result is a few numbers and a filing never changes, so results are kept per
        company in one small file (local and shared cache) and each filing is read once.
        """
        with self._cover_counts_lock:
            known = self._cover_count_files.get(cik)
        if known is not None:
            return known
        cache_path, remote_relative = self._cover_counts_location(cik)
        if not cache_path.exists():
            self._pull_remote(cache_path, remote_relative)
        try:
            stored = json.loads(cache_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            stored = None
        counts = stored.get("filings") if isinstance(stored, dict) else None
        with self._cover_counts_lock:
            return self._cover_count_files.setdefault(cik, counts if isinstance(counts, dict) else {})

    def _load_cover_share_counts(self, cik: str, accession: str) -> dict[str, Any] | None:
        known = self._company_cover_counts(cik)
        with self._cover_counts_lock:
            if accession in known:
                return known[accession]
        counts = self._read_cover_share_counts(cik, accession)
        cache_path, remote_relative = self._cover_counts_location(cik)
        with self._cover_counts_lock:
            known[accession] = counts
            body = json.dumps({"cik": cik, "filings": known}, separators=(",", ":"))
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = cache_path.with_name(f"{cache_path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
            tmp_path.write_text(body, encoding="utf-8")
            os.replace(tmp_path, cache_path)
        except OSError:
            return counts
        self._push_remote(cache_path, remote_relative)
        return counts

    def _read_cover_share_counts(self, cik: str, accession: str) -> dict[str, Any] | None:
        derived = self._cache_path("filings", cik, accession, "cover_share_counts.json")
        if derived.exists():
            return json.loads(derived.read_text(encoding="utf-8"))
        safe_accession = re.sub(r"[^A-Za-z0-9_.=-]+", "_", str(accession)).strip("_")

        def fetch(name: str) -> str:
            safe_name = re.sub(r"[^A-Za-z0-9_.=-]+", "_", name).strip("_")
            return self._get_text(
                self._filing_url(cik, accession, name),
                self._cache_path("filings", cik, accession, name),
                remote_relative=f"sec/filings/{cik}/{safe_accession}/{safe_name}",
            )

        listing = json.loads(fetch("index.json"))
        names = [str(item.get("name") or "") for item in (listing.get("directory") or {}).get("item") or []]
        instance = [name for name in names if name.endswith("_htm.xml")] or [
            name
            for name in names
            if name.endswith(".xml")
            and not re.search(r"(_cal|_def|_lab|_pre)\.xml$", name)
            and name != "FilingSummary.xml"
            and not re.match(r"R\d+\.xml$", name)
        ]
        if not instance:
            return None
        counts = _cover_share_counts_from_xbrl(fetch(instance[0]))
        derived.parent.mkdir(parents=True, exist_ok=True)
        derived.write_text(json.dumps(counts), encoding="utf-8")
        return counts

    def _backtest_data_source(self):
        strategy = self.strategy
        if strategy is None or not bool(getattr(strategy, "is_backtesting", False)):
            return None
        return getattr(getattr(strategy, "broker", None), "data_source", None)

    def _as_traded_prices(self, symbol: str) -> "_AsTradedPrices | None":
        """The backtest price source's as-traded daily closes for ``symbol``, or None.

        A price source whose backtest prices are adjusted (for splits, and often dividends)
        can implement ``get_backtest_as_traded_daily_closes(asset)`` returning a daily frame
        with ``close`` (the close its backtest prices use) and ``as_traded_close`` (the close
        actually traded that day). Their ratio on a day turns any of that day's backtest
        prices into the price traded, and a jump in the ratio dates a stock split exactly.
        """
        data_source = self._backtest_data_source()
        getter = getattr(data_source, "get_backtest_as_traded_daily_closes", None)
        if not callable(getter):
            return None
        key = str(symbol).upper().strip()
        try:
            from lumibot.entities import Asset

            frame = getter(Asset(key, asset_type="stock"))
        except Exception:
            frame = None
        if frame is None or getattr(frame, "empty", True):
            return None
        with self._as_traded_lock:
            known = self._as_traded_memo.get(key)
            if known is not None and known[0] is frame:
                return known[1]
        prices = _AsTradedPrices.from_frame(frame)
        with self._as_traded_lock:
            self._as_traded_memo[key] = (frame, prices)
        return prices

    def _prefetch_as_traded_prices(self, symbols: list[str]) -> None:
        """Let the price source load as-traded closes for a whole universe in grouped requests."""
        data_source = self._backtest_data_source()
        prefetch = getattr(data_source, "prefetch_backtest_as_traded_daily_closes", None)
        if not callable(prefetch) or not symbols:
            return
        try:
            from lumibot.entities import Asset

            prefetch([Asset(symbol, asset_type="stock") for symbol in symbols])
        except Exception:
            # Only a shortcut: each symbol is loaded (and its failure reported) when it is read.
            pass

    def _price_source_splits(self, symbol: str, sec_events=()):
        """Loader for the backtest price data's split history.

        Returns ``(events, start, end, label, frame, data_source)`` or None. The split history
        is the price data's own ``stock_splits`` column when it has one, otherwise the splits
        its as-traded closes show (see ``_as_traded_prices``).
        """
        cached: dict[str, Any] = {}

        def load():
            if "value" in cached:
                return cached["value"]
            cached["value"] = None
            data_source = self._backtest_data_source()
            if data_source is None:
                return None
            traded = self._as_traded_prices(symbol)
            if traded is not None and traded.days:
                cached["value"] = (
                    traded.split_events(sec_events), traded.days[0], traded.days[-1],
                    "the backtest price data", None, data_source,
                )
                return cached["value"]
            getter = getattr(data_source, "_get_backtest_daily_corporate_action_frame", None)
            frame = None
            if callable(getter):
                try:
                    from lumibot.entities import Asset

                    frame = getter(Asset(str(symbol).upper(), asset_type="stock"))
                except Exception:
                    frame = None
            if frame is None or getattr(frame, "empty", True) or "stock_splits" not in frame.columns:
                return None
            start, end = _frame_dates(frame)
            if start is None:
                return None
            cached["value"] = (_split_events_from_frame(frame), start, end, "the backtest price data", frame, data_source)
            return cached["value"]

        return load

    def _external_split_history(self, symbol: str):
        """``(events, start, end, label, None, None)`` from ``split_history`` (Yahoo by default), or None."""
        provider = self._split_history
        if provider is None:
            return None
        try:
            if provider is _DEFAULT_SPLIT_HISTORY:
                from lumibot.tools.yahoo_helper import YahooHelper

                series = YahooHelper.get_symbol_splits(str(symbol).upper())
                raw = list(series.items()) if series is not None else []
                label = "Yahoo Finance split history"
            else:
                raw = list(provider(str(symbol).upper()) or [])
                label = "the split history"
        except Exception:
            return None
        events = []
        for when, ratio in raw:
            day = when.date() if isinstance(when, datetime) or hasattr(when, "to_pydatetime") else _to_date(when)
            try:
                ratio = float(ratio)
            except (TypeError, ValueError):
                continue
            if day is None or ratio <= 0 or abs(ratio - 1.0) < 1e-9:
                continue
            events.append((day, ratio))
        return (sorted(events), date.min, datetime.now(_NEW_YORK).date(), label, None, None)

    def _metric_price(self, symbol: str, price: Any, context: "_MetricContext", price_loader) -> tuple[float | None, str | None]:
        """(price as traded on as_of, reason when None)."""
        if price is not None:
            try:
                value = float(price)
            except (TypeError, ValueError):
                return None, "price= is not a number"
            return (value, None) if value > 0 else (None, "price= is not positive")
        strategy = self.strategy
        if strategy is None or not hasattr(strategy, "get_last_price"):
            return None, None
        try:
            value = float(strategy.get_last_price(str(symbol).upper()))
        except Exception:
            return None, None
        if not value > 0:
            return None, None
        if not bool(getattr(strategy, "is_backtesting", False)):
            return value, None
        traded = self._as_traded_prices(symbol)
        if traded is not None:
            ratio, reason = traded.ratio_on(context.as_of_date)
            if ratio is None:
                return None, reason
            return value * ratio, None
        return self._as_traded_backtest_price(symbol, value, context, price_loader)

    def _as_traded_backtest_price(self, symbol, value, context: "_MetricContext", price_loader):
        """Undo split adjustment of a backtest price so it is the price traded on as_of."""
        as_of_date = context.as_of_date
        later_sec = [ev for ev in context.basis.sec_events if ev[1] > as_of_date]
        loaded = price_loader()
        if loaded is None:
            if not later_sec:
                return value, None
            lo, hi, ratio = later_sec[0]
            return None, (
                f"SEC filings show a {_ratio_text(ratio)} stock split between {lo.isoformat()} and "
                f"{hi.isoformat()}, after {as_of_date.isoformat()}, and the backtest price data has no split "
                "history to tell whether its prices are already adjusted for it"
            )
        events, _start, frame_end, _label, frame, data_source = loaded
        evidence = _adjustment_evidence(frame)
        # SEC splits after as_of that may fall after the price data ends and that the price
        # data does not list: its prices may or may not already be adjusted for them.
        unexplained = [
            (lo, hi, ratio)
            for lo, hi, ratio in later_sec
            if hi > frame_end and not any(lo < day <= hi and abs(value / ratio - 1) <= 0.03 for day, value in events)
        ]
        if evidence is None:
            try:
                from lumibot.entities import Asset

                asset = Asset(str(symbol).upper(), asset_type="stock")
                adjusted = not bool(data_source.should_apply_stock_splits_to_positions(asset))
            except Exception:
                adjusted = None
            # Without a split inside the price data there is no proof of how it is adjusted, so a
            # split after the data's last day could already be folded into its prices or not.
            if adjusted is None or unexplained:
                lo, hi, ratio = (unexplained or later_sec or [(as_of_date, as_of_date, 1.0)])[0]
                return None, (
                    f"cannot tell whether the backtest prices are already adjusted for the {_ratio_text(ratio)} "
                    f"stock split between {lo.isoformat()} and {hi.isoformat()}"
                )
        else:
            adjusted = evidence
        if not adjusted:
            return value, None
        if unexplained:
            lo, hi, ratio = unexplained[0]
            return None, (
                f"the backtest prices are split-adjusted and SEC filings show a {_ratio_text(ratio)} stock split "
                f"between {lo.isoformat()} and {hi.isoformat()}, after the price data ends, so the price traded "
                f"on {as_of_date.isoformat()} cannot be recovered"
            )
        later = _SplitBasis(context.basis.sec_events, context.basis.sec_horizon, lambda: loaded)
        factor, reason = later.factor(as_of_date, frame_end)
        if factor is None:
            return None, reason
        return value * factor, None

    def get_filings(
        self,
        symbol: str,
        *,
        form: str | None = None,
        as_of: Any | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        as_of_dt = self._resolve_as_of(as_of)
        try:
            submissions = self.get_submissions(symbol, as_of=as_of_dt)
        except SECTickerNotFoundError:
            # No CIK means EDGAR lists no filings for this symbol (ETFs, foreign
            # listings, crypto, private or fictional names). Report the absence
            # explicitly instead of raising: an agent tool error here blocked a
            # whole research decision that other evidence had already answered.
            return {
                "symbol": str(symbol).upper(),
                "as_of": as_of_dt.isoformat(),
                "source": "sec_edgar_submissions",
                "available": False,
                "reason": "no_sec_cik",
                "message": (
                    f"The SEC ticker map has no CIK for {str(symbol).upper()}, so EDGAR lists no filings for it. "
                    "Nothing was invented; use another point-in-time source or report the evidence as missing."
                ),
                "filings": [],
            }
        recent = submissions.get("filings", {}).get("recent", {})
        rows = []
        forms = recent.get("form", [])
        accession_numbers = recent.get("accessionNumber", [])
        filing_dates = recent.get("filingDate", [])
        report_dates = recent.get("reportDate", [])
        acceptances = recent.get("acceptanceDateTime", [])
        primary_docs = recent.get("primaryDocument", [])
        descriptions = recent.get("primaryDocDescription", [])
        for idx, filing_form in enumerate(forms):
            if form and str(filing_form).upper() != str(form).upper():
                continue
            filed_raw = acceptances[idx] if idx < len(acceptances) and acceptances[idx] else filing_dates[idx]
            filed_dt = _available_from_filed_dt(filed_raw)
            if filed_dt is None:
                continue
            if _timestamp(filed_dt) > _timestamp(as_of_dt):
                continue
            accession = accession_numbers[idx]
            primary_document = primary_docs[idx] if idx < len(primary_docs) else ""
            rows.append(
                {
                    "symbol": symbol.upper(),
                    "id": accession,
                    "source": "sec_edgar_submissions",
                    "source_url": submissions.get("source_url"),
                    "published_at": acceptances[idx] if idx < len(acceptances) and acceptances[idx] else filing_dates[idx],
                    "fetched_at": submissions.get("fetched_at"),
                    "cik": submissions.get("cik"),
                    "form": filing_form,
                    "accession_number": accession,
                    "filing_date": filing_dates[idx] if idx < len(filing_dates) else None,
                    "report_date": report_dates[idx] if idx < len(report_dates) else None,
                    "acceptance_datetime": acceptances[idx] if idx < len(acceptances) else None,
                    "primary_document": primary_document,
                    "description": descriptions[idx] if idx < len(descriptions) else None,
                    "document_url": self._filing_url(submissions.get("cik"), accession, primary_document),
                }
            )
            if len(rows) >= max(int(limit), 1):
                break
        return {
            "symbol": symbol.upper(),
            "as_of": as_of_dt.isoformat(),
            "id": submissions.get("id"),
            "source": submissions.get("source"),
            "source_url": submissions.get("source_url"),
            "published_at": max((row["published_at"] for row in rows), default=None),
            "fetched_at": submissions.get("fetched_at"),
            "filings": rows,
        }

    def search_filing(
        self,
        symbol: str,
        *,
        accession_number: str,
        query: str,
        primary_document: str | None = None,
        max_results: int = 5,
        context_chars: int = 600,
        as_of: Any | None = None,
    ) -> dict[str, Any]:
        text_result = self.get_filing_document(
            symbol,
            accession_number=accession_number,
            primary_document=primary_document,
            as_text=True,
            as_of=as_of,
        )
        text = text_result["text"]
        terms = [term for term in re.split(r"\s+", query.strip()) if term]
        matches: list[dict[str, Any]] = []
        lowered = text.lower()
        for term in terms:
            for match in re.finditer(re.escape(term.lower()), lowered):
                start = max(match.start() - context_chars, 0)
                end = min(match.end() + context_chars, len(text))
                matches.append({"term": term, "start": start, "end": end, "context": text[start:end].strip()})
                if len(matches) >= max_results:
                    break
            if len(matches) >= max_results:
                break
        return {
            "symbol": symbol.upper(),
            "accession_number": accession_number,
            "id": text_result["id"],
            "source": text_result["source"],
            "source_url": text_result["source_url"],
            "published_at": text_result["published_at"],
            "fetched_at": text_result["fetched_at"],
            "query": query,
            "match_count": len(matches),
            "matches": matches,
            "document_url": text_result["document_url"],
        }

    def get_filing_document(
        self,
        symbol: str,
        *,
        accession_number: str,
        primary_document: str | None = None,
        as_text: bool = True,
        max_chars: int | None = 20000,
        as_of: Any | None = None,
        verify_availability: bool = True,
    ) -> dict[str, Any]:
        cik = self.ticker_to_cik(symbol)
        as_of_dt = self._resolve_as_of(as_of)
        published_raw = None
        if verify_availability:
            submissions = self._get_submissions_payload(symbol)
            recent = submissions.get("filings", {}).get("recent", {})
            accessions = recent.get("accessionNumber", []) if isinstance(recent, dict) else []
            if accession_number in accessions:
                index = accessions.index(accession_number)
                acceptances = recent.get("acceptanceDateTime", [])
                filing_dates = recent.get("filingDate", [])
                published_raw = acceptances[index] if index < len(acceptances) and acceptances[index] else None
                if not published_raw and index < len(filing_dates):
                    published_raw = filing_dates[index]
                published = _available_from_filed_dt(published_raw)
                if published is not None and _timestamp(published) > _timestamp(as_of_dt):
                    raise ValueError(
                        f"SEC accession {accession_number} was not public as of {as_of_dt.isoformat()}."
                    )
        if not primary_document:
            filings = self.get_filings(symbol, as_of=as_of_dt, limit=1000)
            for filing in filings["filings"]:
                if filing["accession_number"] == accession_number:
                    primary_document = filing.get("primary_document")
                    published_raw = filing.get("published_at")
                    break
        if not primary_document:
            raise ValueError("primary_document is required when accession_number is not in recent submissions.")
        url = self._filing_url(cik, accession_number, primary_document)
        cache_path = self._cache_path("filings", cik, accession_number, primary_document)
        safe_document = re.sub(r"[^A-Za-z0-9_.=-]+", "_", str(primary_document)).strip("_")
        safe_accession = re.sub(r"[^A-Za-z0-9_.=-]+", "_", str(accession_number)).strip("_")
        raw = self._get_text(url, cache_path, remote_relative=f"sec/filings/{cik}/{safe_accession}/{safe_document}")
        text = _strip_html(raw) if as_text else raw
        original_length = len(text)
        truncated = False
        if max_chars is not None and original_length > int(max_chars):
            text = text[: int(max_chars)]
            truncated = True
        return {
            "symbol": symbol.upper(),
            "id": accession_number,
            "source": "sec_edgar_filing_document",
            "source_url": url,
            "published_at": published_raw,
            "fetched_at": self._cache_fetched_at(cache_path),
            "cik": cik,
            "accession_number": accession_number,
            "primary_document": primary_document,
            "document_url": url,
            "as_text": as_text,
            "text": text,
            "original_length": original_length,
            "truncated": truncated,
            "max_chars": max_chars,
        }

    def list_filing_sections(
        self,
        symbol: str,
        *,
        accession_number: str,
        primary_document: str | None = None,
        as_of: Any | None = None,
    ) -> dict[str, Any]:
        text_result = self.get_filing_document(
            symbol,
            accession_number=accession_number,
            primary_document=primary_document,
            as_text=True,
            max_chars=None,
            as_of=as_of,
        )
        text = text_result["text"]
        sections = self._detect_filing_sections(text)
        return {
            "symbol": symbol.upper(),
            "accession_number": accession_number,
            "id": text_result["id"],
            "source": text_result["source"],
            "source_url": text_result["source_url"],
            "published_at": text_result["published_at"],
            "fetched_at": text_result["fetched_at"],
            "document_url": text_result["document_url"],
            "section_count": len(sections),
            "sections": [
                {
                    "section_id": section["section_id"],
                    "heading": section["heading"],
                    "start": section["start"],
                    "end": section["end"],
                    "char_count": max(int(section["end"]) - int(section["start"]), 0),
                }
                for section in sections
            ],
        }

    def get_filing_section(
        self,
        symbol: str,
        *,
        accession_number: str,
        section: str,
        primary_document: str | None = None,
        max_chars: int | None = 12000,
        as_of: Any | None = None,
    ) -> dict[str, Any]:
        text_result = self.get_filing_document(
            symbol,
            accession_number=accession_number,
            primary_document=primary_document,
            as_text=True,
            max_chars=None,
            as_of=as_of,
        )
        text = text_result["text"]
        sections = self._detect_filing_sections(text)
        candidate_ids = _section_alias_candidates(section)
        matching_sections = [entry for entry in sections if entry["section_id"] in candidate_ids]
        selected = max(
            matching_sections,
            key=lambda entry: max(int(entry["end"]) - int(entry["start"]), 0),
            default=None,
        )
        if selected is None:
            return {
                "ok": False,
                "symbol": symbol.upper(),
                "accession_number": accession_number,
                "id": text_result["id"],
                "source": text_result["source"],
                "source_url": text_result["source_url"],
                "published_at": text_result["published_at"],
                "fetched_at": text_result["fetched_at"],
                "requested_section": section,
                "available_sections": [
                    {"section_id": entry["section_id"], "heading": entry["heading"]} for entry in sections
                ],
                "document_url": text_result["document_url"],
                "error": {
                    "type": "SectionNotFound",
                    "message": f"Could not find section {section!r} in filing.",
                },
            }
        section_text = text[int(selected["start"]) : int(selected["end"])].strip()
        original_length = len(section_text)
        truncated = False
        if max_chars is not None and original_length > int(max_chars):
            section_text = section_text[: int(max_chars)]
            truncated = True
        return {
            "ok": True,
            "symbol": symbol.upper(),
            "accession_number": accession_number,
            "id": text_result["id"],
            "source": text_result["source"],
            "source_url": text_result["source_url"],
            "published_at": text_result["published_at"],
            "fetched_at": text_result["fetched_at"],
            "requested_section": section,
            "section_id": selected["section_id"],
            "heading": selected["heading"],
            "document_url": text_result["document_url"],
            "text": section_text,
            "original_length": original_length,
            "truncated": truncated,
            "max_chars": max_chars,
        }

    def _detect_filing_sections(self, text: str) -> list[dict[str, Any]]:
        matches: list[dict[str, Any]] = []
        seen: set[tuple[str, int]] = set()
        for match in _FILING_SECTION_RE.finditer(text):
            heading = re.sub(r"\s+", " ", match.group(1)).strip()
            section_id = _filing_section_id(heading)
            if not section_id:
                continue
            key = (section_id, match.start(1))
            if key in seen:
                continue
            seen.add(key)
            matches.append(
                {
                    "section_id": section_id,
                    "heading": heading,
                    "start": match.start(1),
                    "end": len(text),
                }
            )
        for index, section in enumerate(matches):
            if index + 1 < len(matches):
                section["end"] = matches[index + 1]["start"]
        return matches

    def _filing_url(self, cik: Any, accession_number: str, primary_document: str) -> str:
        cik_int = str(int(str(cik).lstrip("0") or "0"))
        accession_clean = str(accession_number).replace("-", "")
        return urljoin(SEC_ARCHIVES_BASE_URL, f"{cik_int}/{accession_clean}/{primary_document}")


class _MetricContext:
    """Computes the ready-made metrics for one company at one moment."""

    def __init__(self, owner: "SECFundamentals", timeline: _CompanyTimeline, as_of_dt: datetime, as_ts: float):
        self.owner = owner
        self.timeline = timeline
        self.as_of_date = datetime.fromtimestamp(as_ts, _NEW_YORK).date()
        self.as_ts = as_ts
        self.symbol = ""
        self.price: float | None = None
        self.price_reason: str | None = None
        self.basis: _SplitBasis = _SplitBasis((), date.max)
        self._cache: dict[str, Any] = {}

    # -- inputs -------------------------------------------------------------------------

    def _periods(self, key: str) -> list[dict[str, Any]]:
        """Visible periods of an input, one per (start, end), first listed tag wins."""
        if key in self._cache:
            return self._cache[key]
        chosen: dict[tuple, tuple[int, dict[str, Any]]] = {}
        for priority, tag in enumerate(_METRIC_TAGS[key]):
            for unit, row, ts in self.timeline.visible_periods(tag, self.as_ts):
                end = _to_date(row[_R_END])
                if end is None or row[_R_VAL] is None:
                    continue
                start = _to_date(row[_R_START])
                period_key = (start, end)
                if period_key in chosen and chosen[period_key][0] <= priority:
                    continue
                chosen[period_key] = (
                    priority,
                    {
                        "start": start,
                        "end": end,
                        "days": (end - start).days if start else None,
                        "value": float(row[_R_VAL]),
                        "tag": tag,
                        "unit": unit,
                        "accession_number": row[_R_ACCN],
                        "form": row[_R_FORM],
                        "filed": row[_R_FILED],
                        "available_at": _iso_from_timestamp(ts),
                    },
                )
        periods = [item for _priority, item in chosen.values()]
        self._cache[key] = periods
        return periods

    def _durations(self, key: str) -> list[dict[str, Any]]:
        return [row for row in self._periods(key) if row["days"] is not None and row["days"] >= 80]

    def _stale(self, end: date) -> bool:
        return (self.as_of_date - end).days > _METRIC_STALE_DAYS

    @staticmethod
    def _period_info(*rows: dict[str, Any]) -> dict[str, Any]:
        rows = [row for row in rows if row]
        latest = max(rows, key=lambda row: (row["end"], row["available_at"] or ""))
        return {
            "end": latest["end"].isoformat(),
            "accession_number": latest["accession_number"],
            "form": latest["form"],
            "filed": latest["filed"],
            "available_at": latest["available_at"],
            "inputs": [
                {key: (value.isoformat() if isinstance(value, date) else value) for key, value in row.items() if key != "days"}
                for row in rows
            ],
        }

    def _ttm_at(self, durations: list[dict[str, Any]], end: date):
        """(value, rows) for the twelve months ending ``end``, or (None, None)."""
        same_end = [row for row in durations if row["end"] == end]
        annual = [row for row in same_end if 350 <= row["days"] <= 380]
        if annual:
            return annual[0]["value"], [annual[0]]
        partial = [row for row in same_end if 80 <= row["days"] < 350]
        if not partial:
            return None, None
        ytd = max(partial, key=lambda row: row["days"])
        fiscal_year_end = ytd["start"] - timedelta(days=1)
        prior_year = [
            row for row in durations
            if 350 <= row["days"] <= 380 and abs((row["end"] - fiscal_year_end).days) <= 7
        ]
        target = ytd["end"] - timedelta(days=364)
        prior_ytd = [
            row for row in durations
            if abs(row["days"] - ytd["days"]) <= 7 and abs((row["end"] - target).days) <= 10
        ]
        if not prior_year or not prior_ytd:
            return None, None
        return prior_year[0]["value"] + ytd["value"] - prior_ytd[0]["value"], [prior_year[0], ytd, prior_ytd[0]]

    def _ttm(self, key: str, label: str, end: date | None = None):
        """(value, reason, period_info, end) for a TTM flow, at its latest period or ``end``."""
        durations = self._durations(key)
        if not durations:
            return None, f"no {label} filed as of {self.as_of_date.isoformat()}", None, None
        if end is None:
            end = max(row["end"] for row in durations)
            if self._stale(end):
                return None, (
                    f"latest filed {label} period ends {end.isoformat()}, more than 18 months before "
                    f"{self.as_of_date.isoformat()}"
                ), None, end
        value, rows = self._ttm_at(durations, end)
        if value is None:
            return None, (
                f"{label} for the twelve months ending {end.isoformat()} needs the annual report and the "
                "same year-to-date period a year earlier, and they are not all filed"
            ), None, end
        if key in _PER_SHARE_KEYS:
            rows, reason = self._on_as_of_basis(key, rows)
            if rows is None:
                return None, reason, None, end
            value = rows[0]["value"] if len(rows) == 1 else rows[0]["value"] + rows[1]["value"] - rows[2]["value"]
        return value, None, self._period_info(*rows), end

    @staticmethod
    def _basis_date(row: dict[str, Any]) -> date | None:
        """The day a value's share basis was fixed.

        A financial statement is restated for every split before the filing is issued, so its
        basis is the filing date. The cover-page share count is dated a few days before the
        filing and is treated the same way (a split between those two days is not detected).
        """
        return _to_date(row.get("filed")) or row["end"]

    def _on_as_of_basis(self, key: str, rows: list[dict[str, Any]]):
        """Copies of ``rows`` on the share basis at as_of, or (None, reason)."""
        converted = []
        for row in rows:
            start = self._basis_date(row)
            factor, reason = self.basis.factor(start, self.as_of_date)
            if factor is None:
                return None, reason
            row = dict(row)
            if abs(factor - 1.0) > 1e-12:
                row["split_factor"] = factor
                row["value"] = row["value"] / factor if key in _PER_SHARE_KEYS else row["value"] * factor
            converted.append(row)
        return converted, None

    def _instant(self, key: str, end: date | None = None):
        rows = [row for row in self._periods(key) if row["days"] is None]
        if end is not None:
            rows = [row for row in rows if row["end"] == end]
        if not rows:
            return None
        return max(rows, key=lambda row: (row["end"], row["available_at"] or ""))

    # -- metrics ------------------------------------------------------------------------

    def metric(self, name: str):
        if name in self._cache.get("_metrics", {}):
            return self._cache["_metrics"][name]
        result = getattr(self, f"_m_{name}")()
        self._cache.setdefault("_metrics", {})[name] = result
        return result

    def _m_ttm_revenue(self):
        value, reason, period, _end = self._ttm("revenue", "revenue")
        return value, reason, period

    def _m_ttm_net_income(self):
        value, reason, period, _end = self._ttm("net_income", "net income")
        return value, reason, period

    def _m_ttm_eps_diluted(self):
        value, reason, period, _end = self._ttm("eps_diluted", "diluted EPS")
        return value, reason, period

    def _revenue_end(self):
        value, reason, period, end = self._ttm("revenue", "revenue")
        return value, reason, period, end

    def _m_revenue_growth_yoy(self):
        revenue, reason, period, end = self._revenue_end()
        if revenue is None:
            return None, reason, None
        target = end - timedelta(days=364)
        earlier_ends = sorted(
            {row["end"] for row in self._durations("revenue") if abs((row["end"] - target).days) <= 10}
        )
        if not earlier_ends:
            return None, f"no TTM revenue for the period a year earlier (around {target.isoformat()})", period
        before, _r, before_period, _e = self._ttm("revenue", "revenue", end=earlier_ends[-1])
        if before is None:
            return None, f"no TTM revenue for the period a year earlier (ending {earlier_ends[-1].isoformat()})", period
        if before <= 0:
            return None, "revenue a year earlier is not positive", period
        return revenue / before - 1, None, period

    def _m_gross_margin(self):
        revenue, reason, period, end = self._revenue_end()
        if revenue is None:
            return None, reason, None
        if revenue <= 0:
            return None, "TTM revenue is not positive", period
        gross, _reason, gross_period, _e = self._ttm("gross_profit", "gross profit", end=end)
        if gross is None:
            cost, _reason, cost_period, _e = self._ttm("cost_of_revenue", "cost of revenue", end=end)
            if cost is None:
                return None, f"no gross profit or cost of revenue filed for the twelve months ending {end.isoformat()}", period
            gross, gross_period = revenue - cost, cost_period
        return gross / revenue, None, gross_period

    def _m_net_margin(self):
        revenue, reason, period, end = self._revenue_end()
        if revenue is None:
            return None, reason, None
        if revenue <= 0:
            return None, "TTM revenue is not positive", period
        income, _reason, income_period, _e = self._ttm("net_income", "net income", end=end)
        if income is None:
            return None, f"net income not filed for the twelve months ending {end.isoformat()}", period
        return income / revenue, None, income_period

    def _m_ttm_free_cash_flow(self):
        cash, reason, period, end = self._ttm("operating_cash_flow", "operating cash flow")
        if cash is None:
            return None, reason, None
        capex, _reason, capex_period, _e = self._ttm("capex", "capital expenditures", end=end)
        if capex is None:
            return None, f"capital expenditures not filed for the twelve months ending {end.isoformat()}", period
        return cash - abs(capex), None, period

    def _balance(self, key: str, label: str):
        row = self._instant(key)
        if row is None:
            return None, f"no {label} filed as of {self.as_of_date.isoformat()}"
        if self._stale(row["end"]):
            return None, (
                f"latest filed {label} is dated {row['end'].isoformat()}, more than 18 months before "
                f"{self.as_of_date.isoformat()}"
            )
        if key in _SHARE_COUNT_KEYS:
            rows, reason = self._on_as_of_basis(key, [row])
            if rows is None:
                return None, reason
            row = rows[0]
        return row, None

    def _m_current_ratio(self):
        liabilities, reason = self._balance("liabilities_current", "current liabilities")
        if liabilities is None:
            return None, reason, None
        assets = self._instant("assets_current", liabilities["end"])
        if assets is None:
            return None, f"current assets not filed for the balance sheet dated {liabilities['end'].isoformat()}", None
        if liabilities["value"] <= 0:
            return None, "current liabilities are not positive", None
        return assets["value"] / liabilities["value"], None, self._period_info(assets, liabilities)

    def _debt_at(self, end: date):
        """(long-term debt including the current portion when filed, source rows) for one balance sheet date."""
        total = self._instant("debt_total", end)
        if total is not None:
            return total["value"], [total]
        noncurrent = self._instant("debt_noncurrent", end)
        if noncurrent is None:
            return None, []
        current = self._instant("debt_current", end)
        return noncurrent["value"] + (current["value"] if current is not None else 0.0), [
            row for row in (noncurrent, current) if row is not None
        ]

    def _m_debt_to_equity(self):
        equity, reason = self._balance("equity", "stockholders' equity")
        if equity is None:
            return None, reason, None
        end = equity["end"]
        debt, parts = self._debt_at(end)
        if debt is None:
            # Debt totals are often filed only in the annual report. Use the latest balance sheet
            # date that has both debt and equity (never a debt figure against another date's equity).
            earlier = sorted(
                {row["end"] for row in self._periods("equity") if row["days"] is None and row["end"] < end},
                reverse=True,
            )
            for candidate in earlier:
                if self._stale(candidate):
                    break
                debt, parts = self._debt_at(candidate)
                if debt is not None:
                    equity = self._instant("equity", candidate)
                    break
        if debt is None:
            return None, (
                f"no long-term debt filed for the balance sheet dated {end.isoformat()} "
                "(missing debt is not treated as zero)"
            ), None
        if equity["value"] <= 0:
            return None, "stockholders' equity is not positive", None
        return debt / equity["value"], None, self._period_info(equity, *parts)

    def _shares(self):
        """(share count row on the as_of share basis, reason when None).

        The cover-page (or balance sheet) count when one is filed and current. Otherwise the
        basic weighted average share count of the latest filed period (shortest period ending
        last): companies with several share classes file no single total.
        """
        shares, reason, final = self._filed_share_count()
        if shares is not None:
            return shares, None
        if final:
            return None, reason
        weighted = [row for row in self._periods("shares_weighted") if row["days"] is not None and row["value"] > 0]
        record = SHARE_CLASS_UNITS.get(self.timeline.cik)
        if record is not None or not weighted:
            # No single count and no usable average (or the classes are not one for one, so an
            # average counted in one class's units cannot be used): add up the per-class counts
            # from the cover page of the latest report.
            row, class_reason = self._shares_from_classes(record)
            if row is not None:
                rows, split_reason = self._on_as_of_basis("shares", [row])
                return (rows[0], None) if rows is not None else (None, split_reason)
            if record is not None or class_reason:
                return None, class_reason or reason
        if not weighted:
            return None, reason
        row = min(weighted, key=lambda item: (-item["end"].toordinal(), item["days"]))
        if self._stale(row["end"]):
            return None, reason
        rows, split_reason = self._on_as_of_basis("shares_weighted", [row])
        if rows is None:
            return None, split_reason
        return rows[0], None

    def _filed_share_count(self):
        """(latest usable filed share count on the as_of share basis, reason when None, final).

        Filers sometimes report the cover-page count at the wrong scale (a thousand or a
        million times too large or too small). A count is used only when it is within
        ``_SHARE_COUNT_MAX_DISAGREEMENT`` times of another share count the company filed: the
        typical value of the same fact in its earlier filings, or the weighted average of the
        latest period. A count that disagrees with all of them is skipped and the next latest
        filed count is tried. ``final`` is True when counts were filed but none could be
        confirmed: the caller must not fall back to another source, because nothing says which
        number is the wrong one.
        """
        label = "shares outstanding"
        candidates = sorted(
            (row for row in self._periods("shares") if row["days"] is None),
            key=lambda row: (row["end"], row["available_at"] or ""),
            reverse=True,
        )
        if not candidates:
            return None, f"no {label} filed as of {self.as_of_date.isoformat()}", False
        doubt = None
        for index, row in enumerate(candidates[:8]):
            if self._stale(row["end"]):
                if index == 0:
                    return None, (
                        f"latest filed {label} is dated {row['end'].isoformat()}, more than 18 months before "
                        f"{self.as_of_date.isoformat()}"
                    ), False
                break
            rows, reason = self._on_as_of_basis("shares", [row])
            if rows is None:
                if index == 0:
                    return None, reason, False
                break
            times = self._share_count_disagreement(rows[0], candidates[index + 1:])
            if times is None:
                return rows[0], None, False
            doubt = doubt or (row, times)
        row, times = doubt
        return None, (
            f"the share count filed for {row['end'].isoformat()} ({row['value']:,.0f}, {row['form']} filed "
            f"{row['filed']}) is about {times:,.0f} times away from the company's other filed share counts, so "
            "it looks filed at the wrong scale, and no other current filed count confirms a number"
        ), True

    def _share_count_disagreement(self, row: dict[str, Any], earlier: list[dict[str, Any]]) -> float | None:
        """None when another filed share count confirms ``row``; otherwise how many times it is off.

        ``row`` is already on the as_of share basis; every count it is compared with is
        converted to the same basis first (so a real split between two filings is not read
        as a disagreement). With nothing to compare against, the count is accepted.
        """
        witnesses: list[float] = []
        # The typical value of the same fact in the company's earlier filings (about three
        # years of them, so a run of two or three wrong filings does not outvote the rest).
        priors: list[float] = []
        for other in earlier:
            if len(priors) >= 12:
                break
            if other["tag"] != row["tag"]:
                continue
            rows, _reason = self._on_as_of_basis("shares", [other])
            if rows is not None and rows[0]["value"] > 0:
                priors.append(rows[0]["value"])
        if priors:
            priors.sort()
            witnesses.append(priors[(len(priors) - 1) // 2])
        if SHARE_CLASS_UNITS.get(self.timeline.cik) is None:
            weighted = [
                item for item in self._periods("shares_weighted") if item["days"] is not None and item["value"] > 0
            ]
            if weighted:
                latest = min(weighted, key=lambda item: (-item["end"].toordinal(), item["days"]))
                rows, _reason = self._on_as_of_basis("shares_weighted", [latest])
                if rows is not None and not self._stale(latest["end"]):
                    witnesses.append(rows[0]["value"])
        value = row["value"]
        if not witnesses or not value > 0:
            return None
        off = [max(value / witness, witness / value) for witness in witnesses]
        if min(off) < _SHARE_COUNT_MAX_DISAGREEMENT:
            return None
        return min(off)

    def _shares_from_classes(self, record: dict[str, Any] | None):
        """(whole-company share count row in the asked ticker's class, reason when None)."""
        counts = self.owner._cover_share_counts(self.timeline, self.as_ts)
        if counts is None:
            return None, None
        end = _to_date(counts.get("instant")) or _to_date(counts.get("filed"))
        if end is None or self._stale(end):
            return None, None
        classes = {name: float(value) for name, value in counts["classes"].items() if float(value) > 0}
        members = {name: value for name, value in classes.items() if name}
        if not members:
            total = classes.get("")
        else:
            units = (record or {}).get("units") or {}
            asked_unit = 1.0
            if record is not None:
                valid_from = _to_date(record.get("valid_from"))
                asked = (record.get("tickers") or {}).get(self.symbol)
                if asked is None or asked not in units or (valid_from and self.as_of_date < valid_from):
                    return None, (
                        f"{self.symbol or 'this ticker'} is one of several share classes that are not one for one, "
                        "and its class is not in LumiBot's share class records for this date"
                    )
                asked_unit = float(units[asked])
            total = sum(value * float(units.get(name, 1.0)) for name, value in members.items()) / asked_unit
        if not total:
            return None, None
        return {
            "start": None,
            "end": end,
            "days": None,
            "value": float(total),
            "tag": "dei:EntityCommonStockSharesOutstanding (per share class, from the filing)",
            "unit": "shares",
            "accession_number": counts.get("accession_number"),
            "form": counts.get("form"),
            "filed": counts.get("filed"),
            "available_at": counts.get("available_at"),
            "share_classes": classes,
        }, None

    def _m_shares_outstanding(self):
        shares, reason = self._shares()
        if shares is None:
            return None, reason, None
        return shares["value"], None, self._period_info(shares)

    def _m_book_value_per_share(self):
        equity, reason = self._balance("equity", "stockholders' equity")
        if equity is None:
            return None, reason, None
        shares, reason = self._shares()
        if shares is None:
            return None, reason, None
        if shares["value"] <= 0:
            return None, "shares outstanding is not positive", None
        return equity["value"] / shares["value"], None, self._period_info(equity, shares)

    def _price_reason(self):
        return self.price_reason or "no price: pass price= or call from a strategy with a price at the current bar"

    def _m_market_cap(self):
        if self.price is None:
            return None, self._price_reason(), None
        shares, reason, period = self.metric("shares_outstanding")
        if shares is None:
            return None, reason, None
        return self.price * shares, None, period

    def _m_pe_ratio(self):
        if self.price is None:
            return None, self._price_reason(), None
        eps, reason, period = self.metric("ttm_eps_diluted")
        if eps is None:
            return None, reason, None
        if eps <= 0:
            return None, "TTM diluted EPS is not positive, so P/E is not meaningful", period
        return self.price / eps, None, period

    def _m_ps_ratio(self):
        market_cap, reason, _period = self.metric("market_cap")
        if market_cap is None:
            return None, reason, None
        revenue, reason, period = self.metric("ttm_revenue")
        if revenue is None:
            return None, reason, None
        if revenue <= 0:
            return None, "TTM revenue is not positive", period
        return market_cap / revenue, None, period

    def _m_pb_ratio(self):
        market_cap, reason, _period = self.metric("market_cap")
        if market_cap is None:
            return None, reason, None
        equity, reason = self._balance("equity", "stockholders' equity")
        if equity is None:
            return None, reason, None
        if equity["value"] <= 0:
            return None, "stockholders' equity is not positive", None
        return market_cap / equity["value"], None, self._period_info(equity)


def _cover_share_counts_from_xbrl(text: str) -> dict[str, Any]:
    """``{"instant": date, "classes": {class member name: shares}}`` from a filing's XBRL data.

    Reads only the cover-page fact ``EntityCommonStockSharesOutstanding`` and the share class
    each value is filed under ("" when it is filed without a class). The latest dated value
    per class wins.
    """
    import xml.etree.ElementTree as ElementTree

    def local(name: str) -> str:
        return name.rsplit("}", 1)[-1]

    root = ElementTree.fromstring(text.encode("utf-8"))
    contexts: dict[str, tuple[str, str]] = {}
    facts: list[tuple[str, str]] = []
    for element in root:
        name = local(element.tag)
        if name == "context":
            members = [(m.text or "").strip() for m in element.iter() if local(m.tag) == "explicitMember"]
            instant = next(((d.text or "").strip() for d in element.iter() if local(d.tag) == "instant"), "")
            member = members[0].rsplit(":", 1)[-1] if len(members) == 1 else ("" if not members else None)
            if member is not None:
                contexts[str(element.get("id"))] = (instant, member)
        elif name == "EntityCommonStockSharesOutstanding" and (element.text or "").strip():
            facts.append((str(element.get("contextRef")), element.text.strip()))
    best: dict[str, tuple[str, float]] = {}
    for context_id, value in facts:
        if context_id not in contexts:
            continue
        instant, member = contexts[context_id]
        try:
            number = float(value.replace(",", ""))
        except ValueError:
            continue
        if member not in best or instant > best[member][0]:
            best[member] = (instant, number)
    return {
        "instant": max((instant for instant, _ in best.values()), default=None),
        "classes": {member: number for member, (_instant, number) in best.items()},
    }


def _ratio_text(ratio: float) -> str:
    """'10-for-1' or '1-for-10'."""
    if ratio >= 1:
        value = ratio
        text = f"{value:g}-for-1"
    else:
        value = 1.0 / ratio
        text = f"1-for-{value:g}"
    return text


def _split_like_ratio(old: Any, new: Any) -> float | None:
    """old/new when two filings' values of one period differ by a clean split ratio, else None.

    Split ratios are p/q with q in 1..4 (2, 3, 3/2, 5/4, 10, 1/10...). Values under 5 cents
    are ignored: rounding to the cent alone can move them by a split-like factor.
    """
    try:
        old_value = float(old)
        new_value = float(new)
    except (TypeError, ValueError):
        return None
    if old_value == 0 or new_value == 0 or (old_value > 0) != (new_value > 0):
        return None
    small = min(abs(old_value), abs(new_value))
    if small < 0.05:
        return None
    ratio = old_value / new_value
    magnitude = ratio if ratio >= 1 else 1.0 / ratio
    if magnitude < 1.2:
        return None
    tolerance = min(max(0.03, 0.006 / small), 0.08)
    for denominator in (1, 2, 3, 4):
        numerator = round(magnitude * denominator)
        if numerator <= denominator:
            continue
        target = numerator / denominator
        if abs(magnitude / target - 1) <= tolerance:
            return target if ratio >= 1 else 1.0 / target
    return None


def _sec_split_events(timeline: "_CompanyTimeline") -> list[tuple[date, date, float]]:
    """Stock splits seen in SEC data: ``(after, by, ratio)``, each split effective in (after, by].

    When a company splits, its next filings restate earlier periods' EPS on the new share
    basis, so one period's EPS in an earlier and a later filing differs by the split ratio
    (and its weighted share count by the inverse). Every such pair dates the split between
    the two filings; pairs of the same split narrow the window. Uses the whole companyfacts
    file, including filings after the date asked for: the windows only decide when a value's
    share basis can be trusted, never a value itself.
    """
    if "split_events" in timeline.memo:
        return timeline.memo["split_events"]
    shares_by_filing: dict[tuple, float] = {}
    for series in timeline.series.get(_SPLIT_SHARES_TAG, {}).values():
        for row in series.rows:
            shares_by_filing[(row[_R_START], row[_R_END], row[_R_ACCN])] = row[_R_VAL]
    pairs: list[tuple[date, date, float, bool, float]] = []
    pair_filings: list[tuple[Any, Any]] = []
    refuted: list[tuple[date, date, float]] = []
    for tag in _SPLIT_DETECT_TAGS:
        for series in timeline.series.get(tag, {}).values():
            by_period: dict[tuple, list[tuple]] = {}
            for row in series.rows:
                by_period.setdefault((row[_R_START], row[_R_END]), []).append(row)
            for (start, end), rows in by_period.items():
                for earlier, later in zip(rows, rows[1:]):
                    ratio = _split_like_ratio(earlier[_R_VAL], later[_R_VAL])
                    if ratio is None:
                        continue
                    after, by = _to_date(earlier[_R_FILED]), _to_date(later[_R_FILED])
                    if after is None or by is None or by <= after:
                        continue
                    old_shares = shares_by_filing.get((start, end, earlier[_R_ACCN]))
                    new_shares = shares_by_filing.get((start, end, later[_R_ACCN]))
                    confirmed = False
                    if old_shares and new_shares:
                        try:
                            share_ratio = float(new_shares) / float(old_shares)
                        except (TypeError, ValueError, ZeroDivisionError):
                            share_ratio = 0.0
                        if abs(share_ratio / ratio - 1) > 0.05:
                            # EPS moved but the share count did not: a restatement, not a split.
                            refuted.append((after, by, ratio))
                            continue
                        confirmed = True
                    size = max(abs(float(earlier[_R_VAL])), abs(float(later[_R_VAL])))
                    pairs.append((after, by, ratio, confirmed, size))
                    pair_filings.append((earlier[_R_ACCN], later[_R_ACCN]))
    # One filing at the wrong scale (EPS a thousand times too large, shares a thousand times
    # too small) differs from the filing before it by a factor and from the filing after it by
    # the inverse. That is one bad filing, not a split followed by its exact reversal.
    into = {(later, round(ratio, 6)) for (_earlier, later), (_a, _b, ratio, _c, _s) in zip(pair_filings, pairs)}
    outliers = {
        earlier
        for (earlier, _later), (_a, _b, ratio, _c, _s) in zip(pair_filings, pairs)
        if any(filing == earlier and abs(before * ratio - 1) <= 0.03 for filing, before in into)
    }
    if outliers:
        pairs = [
            pair for pair, (earlier, later) in zip(pairs, pair_filings)
            if earlier not in outliers and later not in outliers
        ]
    merged: list[list] = []
    for after, by, ratio, confirmed, size in sorted(pairs):
        for event in merged:
            if abs(event[2] / ratio - 1) <= 0.03 and after < event[1] and event[0] < by:
                event[0], event[1] = max(event[0], after), min(event[1], by)
                event[3] = event[3] or confirmed
                event[4] += 1
                event[5] = max(event[5], size)
                break
        else:
            merged.append([after, by, ratio, confirmed, 1, size])
    def restated(after: date, by: date, ratio: float) -> bool:
        # A restatement (for example a new accounting rule) moves the EPS of several periods by
        # the same factor in the same filings. When the share count filed with one of those
        # periods did not move, the others are the same restatement, not a split, even where
        # no share count was filed to compare.
        return any(
            abs(other / ratio - 1) <= 0.03 and after < other_by and other_after < by
            for other_after, other_by, other in refuted
        )

    events = [
        (after, by, ratio)
        for after, by, ratio, confirmed, count, size in merged
        if confirmed or (((count >= 2 and size >= 0.25) or size >= 1.0) and not restated(after, by, ratio))
    ]
    timeline.memo["split_events"] = events
    return events


def _sec_horizon(timeline: "_CompanyTimeline") -> date:
    """The latest filing date in the companyfacts file: SEC data cannot show a split after it."""
    if "split_horizon" not in timeline.memo:
        dates = [_to_date(value) for value in timeline.filing_filed.values()]
        dates = [value for value in dates if value is not None]
        timeline.memo["split_horizon"] = max(dates) if dates else date.min
    return timeline.memo["split_horizon"]


def _frame_dates(frame) -> tuple[date | None, date | None]:
    try:
        first, last = frame.index.min(), frame.index.max()
        return first.date(), last.date()
    except Exception:
        return None, None


def _split_events_from_frame(frame) -> list[tuple[date, float]]:
    events = []
    try:
        column = frame["stock_splits"]
    except Exception:
        return events
    for index, value in column.items():
        try:
            ratio = float(value)
        except (TypeError, ValueError):
            continue
        if not ratio > 0 or abs(ratio - 1.0) < 1e-9 or ratio != ratio:
            continue
        day = index.date() if hasattr(index, "date") else _to_date(index)
        if day is not None:
            events.append((day, ratio))
    return sorted(events)


def _adjustment_evidence(frame) -> bool | None:
    """True when the price data is split-adjusted, False when it is as traded, None when unknown.

    A ``_split_adjusted`` marker says adjusted. Otherwise a split inside the data decides it:
    as-traded closes jump by the split ratio on the split day, adjusted closes do not.
    """
    if frame is None:
        return None
    try:
        if "_split_adjusted" in frame.columns and bool(frame["_split_adjusted"].fillna(False).astype(bool).any()):
            return True
        if "close" not in frame.columns:
            return None
        closes = frame["close"].dropna()
    except Exception:
        return None
    for day, ratio in _split_events_from_frame(frame):
        try:
            before = closes[closes.index.map(lambda ts: ts.date() < day)]
            after = closes[closes.index.map(lambda ts: ts.date() >= day)]
        except Exception:
            return None
        if before.empty or after.empty or not float(after.iloc[0]) > 0:
            continue
        jump = float(before.iloc[-1]) / float(after.iloc[0])
        if abs(jump / ratio - 1) < 0.25:
            return False
        if abs(jump - 1) < 0.25:
            return True
    return None


class _SplitBasis:
    """Product of stock splits effective in a date range, or a reason it cannot be known.

    ``price_loader`` gives the backtest price data's split history (cheap, always consulted);
    ``fallback_loader`` (for example Yahoo) is only called when SEC data cannot settle it.
    Each returns ``(events, covered_from, covered_to, label, ...)`` or None.
    """

    def __init__(self, sec_events, sec_horizon: date, price_loader=None, fallback_loader=None):
        self.sec_events = list(sec_events)
        self.sec_horizon = sec_horizon
        self._loaders = {"price": price_loader, "fallback": fallback_loader}
        self._loaded: dict[str, Any] = {}

    def _load(self, name: str):
        if name not in self._loaded:
            loader = self._loaders.get(name)
            try:
                self._loaded[name] = loader() if loader is not None else None
            except Exception:
                self._loaded[name] = None
        return self._loaded[name]

    def _in_sec_window(self, day: date, value: float) -> bool:
        return any(after < day <= by and abs(value / ratio - 1) <= 0.03 for after, by, ratio in self.sec_events)

    def factor(self, start: date, end: date) -> tuple[float | None, str | None]:
        """Splits effective after ``start`` and on or before ``end``, multiplied together."""
        if end <= start:
            return 1.0, None
        factor = 1.0
        ambiguous = []
        for after, by, ratio in self.sec_events:
            if by <= start or after >= end:
                continue
            if after >= start and by <= end:
                factor *= ratio
            else:
                ambiguous.append((after, by, ratio))
        beyond_sec = end > self.sec_horizon
        known = self._load("price")
        if known is None and (ambiguous or beyond_sec):
            known = self._load("fallback")
        if known is None:
            if ambiguous:
                after, by, ratio = ambiguous[0]
                return None, (
                    f"SEC filings show a {_ratio_text(ratio)} stock split between {after.isoformat()} and "
                    f"{by.isoformat()} and no split history dates it relative to {end.isoformat()}"
                )
            if beyond_sec:
                return None, (
                    f"cannot confirm stock splits after the company's latest SEC filing "
                    f"({self.sec_horizon.isoformat()}): no split history is available"
                )
            return factor, None
        events, covered_from, covered_to, label = known[0], known[1], known[2], known[3]
        for after, by, ratio in ambiguous:
            matches = [day for day, value in events if after < day <= by and abs(value / ratio - 1) <= 0.03]
            if not matches:
                return None, (
                    f"SEC filings show a {_ratio_text(ratio)} stock split between {after.isoformat()} and "
                    f"{by.isoformat()} that {label} does not date"
                )
            if start < matches[0] <= end:
                factor *= ratio
        # Splits the price history lists that SEC data did not show (no restated EPS to compare).
        sec_end = min(end, self.sec_horizon)
        for day, value in events:
            if start < day <= sec_end and covered_from <= day <= covered_to and not self._in_sec_window(day, value):
                factor *= value
        if beyond_sec:
            unchecked_from = max(start, self.sec_horizon)
            if covered_from > unchecked_from or covered_to < end:
                return None, (
                    f"cannot confirm stock splits between {unchecked_from.isoformat()} and {end.isoformat()}: "
                    f"the latest SEC filing is {self.sec_horizon.isoformat()} and {label} does not cover that range"
                )
            for day, value in events:
                if unchecked_from < day <= end:
                    factor *= value
        return factor, None


class _AsTradedPrices:
    """Per day, how a price source's backtest prices relate to the prices actually traded.

    ``ratios[i]`` is ``as_traded_close / close`` on ``days[i]``. Multiplying any backtest
    price of that day by it gives the price traded that day, whatever the source adjusted for
    (splits, dividends or both). The ratio only changes on the day a later corporate action
    takes effect, so it says nothing about where the price goes next.
    """

    # A day's ratio is used for at most this many calendar days after it (weekends, holidays,
    # a halt). Beyond that the price is treated as unknown rather than carried forward.
    MAX_GAP_DAYS = 10

    def __init__(self, days: list[date], ratios: list[float]):
        self.days = days
        self.ratios = ratios
        self._jumps: list[tuple[date, float]] | None = None

    @classmethod
    def from_frame(cls, frame) -> "_AsTradedPrices":
        days: list[date] = []
        ratios: list[float] = []
        try:
            index = frame.index
            if getattr(index, "tz", None) is not None:
                index = index.tz_convert(_NEW_YORK)
            closes = frame["close"].tolist()
            traded = frame["as_traded_close"].tolist()
            stamps = list(index)
        except Exception:
            return cls(days, ratios)
        for stamp, close, as_traded in zip(stamps, closes, traded):
            try:
                close, as_traded = float(close), float(as_traded)
            except (TypeError, ValueError):
                continue
            if not close > 0 or not as_traded > 0:  # also drops NaN
                continue
            day = stamp.date() if hasattr(stamp, "date") else _to_date(stamp)
            if day is None or (days and day <= days[-1]):
                continue
            days.append(day)
            ratios.append(as_traded / close)
        return cls(days, ratios)

    def ratio_on(self, day: date) -> tuple[float | None, str | None]:
        position = bisect_right(self.days, day) - 1
        if position < 0 or (day - self.days[position]).days > self.MAX_GAP_DAYS:
            return None, (
                f"the backtest price data has no as-traded close on or shortly before {day.isoformat()}, so its "
                "adjusted price cannot be turned into the price traded that day"
            )
        return self.ratios[position], None

    def split_events(self, sec_events=()) -> list[tuple[date, float]]:
        """``(day, ratio)`` for each day the ratio jumps by a split-like factor (4.0 = 4-for-1).

        A dividend moves the ratio by the dividend yield, far below any split. Small split
        ratios (under 3-for-2) are only counted when SEC filings show a split of that ratio
        around that day, so an unusually large special dividend is not read as a split.
        """
        if self._jumps is None:
            jumps: list[tuple[date, float]] = []
            for position in range(1, len(self.days)):
                jump = self.ratios[position - 1] / self.ratios[position]
                if 0.84 < jump < 1.19:
                    continue
                ratio = _split_like_ratio(jump * 1000.0, 1000.0)
                if ratio is not None:
                    jumps.append((self.days[position], ratio))
            self._jumps = jumps
        return [
            (day, ratio)
            for day, ratio in self._jumps
            if max(ratio, 1.0 / ratio) >= 1.45
            or any(after < day <= by and abs(ratio / other - 1) <= 0.03 for after, by, other in sec_events)
        ]


def _to_date(value: Any) -> date | None:
    text = str(value or "").strip()[:10]
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None
