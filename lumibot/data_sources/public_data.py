"""Public.com Trading API market-data source for LumiBot."""

from __future__ import annotations

import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from threading import Lock
from typing import Any

import pandas as pd
from zoneinfo import ZoneInfo

from lumibot.data_sources.data_source import DataSource
from lumibot.entities import Asset, AssetsMapping, Bars, Chains, Quote
from lumibot.tools.public_helpers import (
    DEFAULT_TOKEN_VALIDITY_MINUTES,
    PUBLIC_API_BASE_URL,
    PublicClient,
    asset_to_public_instrument,
    optional_finite_float,
    parse_iso_timestamp,
    parse_osi_option_symbol,
    require_decimal,
)

logger = logging.getLogger(__name__)
_NY_TZ = ZoneInfo("America/New_York")

_TIMESTEP_MAP: dict[str, tuple[str, pd.Timedelta]] = {
    "": ("ONE_MINUTE", pd.Timedelta(minutes=1)),
    "minute": ("ONE_MINUTE", pd.Timedelta(minutes=1)),
    "1 minute": ("ONE_MINUTE", pd.Timedelta(minutes=1)),
    "1m": ("ONE_MINUTE", pd.Timedelta(minutes=1)),
    "5 minutes": ("FIVE_MINUTES", pd.Timedelta(minutes=5)),
    "5m": ("FIVE_MINUTES", pd.Timedelta(minutes=5)),
    "10 minutes": ("TEN_MINUTES", pd.Timedelta(minutes=10)),
    "10m": ("TEN_MINUTES", pd.Timedelta(minutes=10)),
    "15 minutes": ("FIFTEEN_MINUTES", pd.Timedelta(minutes=15)),
    "15m": ("FIFTEEN_MINUTES", pd.Timedelta(minutes=15)),
    "30 minutes": ("THIRTY_MINUTES", pd.Timedelta(minutes=30)),
    "30m": ("THIRTY_MINUTES", pd.Timedelta(minutes=30)),
    "hour": ("ONE_HOUR", pd.Timedelta(hours=1)),
    "1 hour": ("ONE_HOUR", pd.Timedelta(hours=1)),
    "1h": ("ONE_HOUR", pd.Timedelta(hours=1)),
    "day": ("ONE_DAY", pd.Timedelta(days=1)),
    "1 day": ("ONE_DAY", pd.Timedelta(days=1)),
    "1d": ("ONE_DAY", pd.Timedelta(days=1)),
}


def _select_bars_period(length: int, bar_delta: pd.Timedelta) -> str:
    """Choose the smallest Public.com chart period that covers ``length`` completed bars."""
    if bar_delta >= pd.Timedelta(days=1):
        # Account for weekends & market holidays (~252 trading days / year).
        calendar_days = int(math.ceil(length * 1.6)) + 5
        if calendar_days <= 7:
            return "WEEK"
        if calendar_days <= 31:
            return "MONTH"
        if calendar_days <= 92:
            return "QUARTER"
        if calendar_days <= 185:
            return "HALF_YEAR"
        if calendar_days <= 366:
            return "YEAR"
        if calendar_days <= 1826:
            return "FIVE_YEARS"
        return "TEN_YEARS"

    total_minutes = (length + 2) * (bar_delta.total_seconds() / 60.0)
    # Regular US trading day is 390 minutes; extended is ~960 minutes.
    if total_minutes <= 390:
        return "DAY"
    if total_minutes <= 390 * 5:
        return "WEEK"
    if total_minutes <= 390 * 21:
        return "MONTH"
    if total_minutes <= 390 * 63:
        return "QUARTER"
    return "YEAR"


def _extract_session_bars(payload: dict[str, Any], *, include_after_hours: bool) -> list[dict[str, Any]]:
    """Collect raw bar dicts from Public's bars payload, strictly excluding ``leadingFill``."""
    collected: list[dict[str, Any]] = []

    def _pull_list(container: Any) -> list[dict[str, Any]]:
        if isinstance(container, list):
            return [row for row in container if isinstance(row, dict)]
        if isinstance(container, dict):
            nested = container.get("bars") or container.get("data") or container.get("candles")
            if isinstance(nested, list):
                return [row for row in nested if isinstance(row, dict)]
        return []

    session_keys = (
        ("preMarketOvernight", "preMarket", "regularMarket", "postMarket", "postMarketOvernight", "overnight")
        if include_after_hours
        else ("regularMarket",)
    )
    found_session_structure = False
    for key in session_keys:
        if key in payload and payload[key] is not None:
            found_session_structure = True
            collected.extend(_pull_list(payload[key]))

    if not found_session_structure:
        for fallback_key in ("bars", "candles", "data"):
            if fallback_key in payload and payload[fallback_key] is not None:
                collected.extend(_pull_list(payload[fallback_key]))
                break

    filtered: list[dict[str, Any]] = []
    for row in collected:
        if (
            row.get("leadingFill") is True
            or row.get("isLeadingFill") is True
            or row.get("synthetic") is True
            or row.get("isSynthetic") is True
            or row.get("isIncomplete") is True
            or row.get("incomplete") is True
            or row.get("complete") is False
            or str(row.get("barType") or "").upper() == "LEADING_FILL"
        ):
            continue
        filtered.append(row)
    return filtered


class PublicData(DataSource):
    """Market-data adapter backed by Public.com's official REST API."""

    SOURCE = "PUBLIC"

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        *,
        client: PublicClient | None = None,
        account_id: str | None = None,
        **kwargs: Any,
    ):
        self._config = dict(config or {})
        self._client = client
        self._client_lock = Lock()
        configured_account = (
            account_id
            or self._config.get("ACCOUNT_ID")
            or self._config.get("PUBLIC_ACCOUNT_ID")
            or ""
        )
        self._account_id: str | None = str(configured_account).strip() or None
        super().__init__(**kwargs)
        self.name = "public"
        self._chains_lock = Lock()
        self._chains_cache: dict[tuple[Any, ...], tuple[float, Chains]] = {}

    @property
    def client(self) -> PublicClient:
        with self._client_lock:
            if self._client is None:
                api_secret = self._config.get("API_SECRET") or self._config.get("PUBLIC_API_SECRET")
                access_token = self._config.get("ACCESS_TOKEN") or self._config.get("PUBLIC_ACCESS_TOKEN")
                base_url = self._config.get("BASE_URL") or self._config.get("PUBLIC_BASE_URL") or PUBLIC_API_BASE_URL
                validity = int(
                    self._config.get("VALIDITY_MINUTES")
                    or self._config.get("PUBLIC_VALIDITY_MINUTES")
                    or DEFAULT_TOKEN_VALIDITY_MINUTES
                )
                self._client = PublicClient(
                    api_secret=api_secret,
                    access_token=access_token,
                    base_url=base_url,
                    validity_minutes=validity,
                )
            return self._client

    def _resolve_account_id(self) -> str:
        with self._client_lock:
            if self._account_id:
                return self._account_id
        accounts = self.client.get_accounts()
        ids = [
            str(row.get("accountId") or "").strip()
            for row in accounts
            if isinstance(row, dict) and str(row.get("accountId") or "").strip()
        ]
        if len(ids) == 1:
            with self._client_lock:
                self._account_id = ids[0]
            return ids[0]
        if not ids:
            raise ValueError("No Public.com trading account was returned for these credentials")
        raise ValueError("Multiple Public.com accounts found; specify PUBLIC_ACCOUNT_ID")

    @staticmethod
    def _env_float(name: str, default: float) -> float:
        raw = os.environ.get(name)
        if raw is None or not str(raw).strip():
            return default
        try:
            value = float(str(raw).strip())
            return value if math.isfinite(value) else default
        except (TypeError, ValueError):
            return default

    def _cache_clock(self) -> float:
        return time.monotonic()

    def _new_york_now(self) -> datetime:
        clock = getattr(self, "_new_york_clock", None)
        if callable(clock):
            now = clock()
            return now.astimezone(_NY_TZ) if now.tzinfo is not None else now.replace(tzinfo=_NY_TZ)
        return datetime.now(_NY_TZ)

    def get_yesterday_dividends(self, assets, quote=None):
        """Public.com has no dividend history endpoint; avoid live historical bar storms."""
        return AssetsMapping({})

    def shutdown(self) -> None:
        client = getattr(self, "_client", None)
        if client is not None and hasattr(client, "close"):
            client.close()
        super().shutdown()

    # ------------------------------------------------------------------
    # Quotes & last price (NaN/Inf sanitized + SMART_LIMIT compatible)
    # ------------------------------------------------------------------

    @staticmethod
    def _quote_from_payload(asset: Asset, row: dict[str, Any]) -> Quote:
        if not isinstance(row, dict):
            raise ValueError("Public.com did not return a quote object for the requested symbol")
        outcome = str(row.get("outcome") or "").upper()
        if outcome and outcome not in ("SUCCESS", "OK", "DELAYED"):
            raise ValueError(f"Public.com quote lookup did not succeed (outcome={outcome})")

        price = optional_finite_float(row.get("last") if "last" in row else row.get("price"))
        bid = optional_finite_float(row.get("bid"))
        ask = optional_finite_float(row.get("ask"))
        bid_size = optional_finite_float(row.get("bidSize") if "bidSize" in row else row.get("bid_size"))
        ask_size = optional_finite_float(row.get("askSize") if "askSize" in row else row.get("ask_size"))
        volume = optional_finite_float(row.get("volume"))

        # Guard against negative/inverted or zero quote artifacts on bid/ask.
        if bid is not None and bid < 0:
            bid = None
        if ask is not None and ask < 0:
            ask = None
        if price is not None and price < 0:
            price = None

        mid_price: float | None = None
        if bid is not None and ask is not None and bid > 0 and ask > 0 and bid <= ask:
            mid_price = (bid + ask) / 2.0

        last_ts = parse_iso_timestamp(row.get("lastTimestamp") or row.get("last_trade_time"))
        bid_ts = parse_iso_timestamp(row.get("bidTimestamp"))
        ask_ts = parse_iso_timestamp(row.get("askTimestamp"))
        quote_ts = parse_iso_timestamp(row.get("timestamp") or row.get("quoteTimestamp")) or bid_ts or ask_ts
        timestamp = last_ts or quote_ts or datetime.now(timezone.utc)

        return Quote(
            asset,
            price=price,
            bid=bid,
            ask=ask,
            mid_price=mid_price,
            bid_size=bid_size,
            ask_size=ask_size,
            volume=volume,
            timestamp=timestamp,
            quote_time=quote_ts,
            bid_time=bid_ts,
            ask_time=ask_ts,
            raw_data=dict(row),
        )

    def get_quote(self, asset, quote=None, exchange=None) -> Quote:
        if isinstance(asset, str):
            asset = Asset(asset)
        instrument = asset_to_public_instrument(asset, quote=quote)
        rows = self.client.get_quotes(self._resolve_account_id(), [instrument])
        expected_symbol = instrument["symbol"].upper()
        matched = None
        for row in rows:
            if not isinstance(row, dict):
                continue
            row_inst = row.get("instrument") if isinstance(row.get("instrument"), dict) else {}
            row_symbol = str(row_inst.get("symbol") or row.get("symbol") or "").strip().upper()
            if row_symbol == expected_symbol:
                matched = row
                break
        if matched is None:
            raise ValueError(f"Public.com did not return a quote for {expected_symbol}")
        return self._quote_from_payload(asset, matched)

    def get_last_price(self, asset, quote=None, exchange=None) -> float | None:
        snapshot = self.get_quote(asset, quote=quote, exchange=exchange)
        if snapshot.price is not None and math.isfinite(snapshot.price):
            return snapshot.price
        mid = snapshot.mid_price
        if mid is not None and math.isfinite(mid):
            return mid
        return None

    # ------------------------------------------------------------------
    # Option chains (cached, valid multiplier, sorted strikes, falsy empty)
    # ------------------------------------------------------------------

    def _copy_chains(self, chains: Chains) -> Chains:
        if not chains:
            return Chains({})
        today = self._new_york_now().date().isoformat()
        raw_chains = chains.get("Chains") or {}
        copied: dict[str, dict[str, list[float]]] = {"CALL": {}, "PUT": {}}
        has_any = False
        for right in ("CALL", "PUT"):
            terms = raw_chains.get(right) or {}
            for expiry, strikes in terms.items():
                if str(expiry) < today:
                    continue
                if strikes:
                    copied[right][str(expiry)] = list(strikes)
                    has_any = True
        if not has_any:
            return Chains({})
        return Chains(
            {
                "Multiplier": chains.get("Multiplier"),
                "Chains": copied,
                "Exchange": chains.get("Exchange", "SMART"),
                "UnderlyingSymbol": chains.get("UnderlyingSymbol"),
            }
        )

    @staticmethod
    def _extract_chain_entries(
        chain_payload: dict[str, Any],
        default_expiration: str,
    ) -> list[tuple[str, str, float, Decimal]]:
        entries: list[tuple[str, str, float, Decimal]] = []

        def _parse_contract(item: dict[str, Any], forced_right: str | None = None) -> None:
            inst = item.get("instrument") if isinstance(item.get("instrument"), dict) else {}
            osi = str(inst.get("symbol") or item.get("symbol") or "").strip()
            right = forced_right
            expiry = str(item.get("expirationDate") or item.get("expiration") or default_expiration).strip()[:10]
            strike_val = optional_finite_float(item.get("strike") or item.get("strikePrice"))

            if osi:
                try:
                    _, osi_exp, osi_right, osi_strike = parse_osi_option_symbol(osi)
                    expiry = osi_exp.isoformat()
                    right = right or osi_right
                    if strike_val is None:
                        strike_val = osi_strike
                except ValueError:
                    pass

            if right is None:
                raw_right = str(item.get("optionType") or item.get("right") or "").strip().upper()
                if raw_right in ("C", "CALL"):
                    right = "CALL"
                elif raw_right in ("P", "PUT"):
                    right = "PUT"

            if right not in ("CALL", "PUT") or not expiry or strike_val is None or strike_val <= 0:
                return

            raw_mult = item.get("multiplier") or item.get("contractMultiplier") or 100
            try:
                mult_dec = require_decimal(raw_mult, "option multiplier")
            except ValueError:
                return
            if mult_dec <= 0:
                return
            entries.append((right, expiry, float(strike_val), mult_dec))

        calls = chain_payload.get("calls")
        puts = chain_payload.get("puts")
        if isinstance(calls, list) or isinstance(puts, list):
            for item in calls if isinstance(calls, list) else ():
                if isinstance(item, dict):
                    _parse_contract(item, forced_right="CALL")
            for item in puts if isinstance(puts, list) else ():
                if isinstance(item, dict):
                    _parse_contract(item, forced_right="PUT")
            return entries

        for key in ("options", "contracts", "quotes"):
            items = chain_payload.get(key)
            if isinstance(items, list):
                for item in items:
                    if isinstance(item, dict):
                        _parse_contract(item)
                break
        return entries

    def get_chains(
        self,
        asset: Asset | str,
        quote: Asset | None = None,
        *,
        expiration_date: str | None = None,
        max_expirations: int | None = None,
    ) -> Chains:
        if isinstance(asset, str):
            asset = Asset(asset)
        instrument = asset_to_public_instrument(asset, quote=quote)
        if instrument["type"] not in ("EQUITY", "INDEX"):
            raise ValueError("Public.com option chains require an equity or index underlying")

        ttl = self._env_float("LUMIBOT_CHAINS_CACHE_SECONDS", 60.0)
        cache_key = (instrument["symbol"], str(expiration_date or ""), max_expirations)
        if ttl > 0:
            now = self._cache_clock()
            with self._chains_lock:
                hit = self._chains_cache.get(cache_key)
            if hit is not None and 0.0 <= now - hit[0] < ttl:
                return self._copy_chains(hit[1])

        account_id = self._resolve_account_id()
        if expiration_date is not None:
            expirations = [str(expiration_date).strip()[:10]]
        else:
            expirations = self.client.get_option_expirations(account_id, instrument)

        today = self._new_york_now().date().isoformat()
        expirations = sorted({exp[:10] for exp in expirations if exp and exp[:10] >= today})
        if max_expirations is not None and max_expirations > 0:
            expirations = expirations[:max_expirations]
        if not expirations:
            return Chains({})

        parsed_rows: list[tuple[str, str, float, Decimal]] = []
        multipliers: set[Decimal] = set()
        for exp in expirations:
            payload = self.client.get_option_chain(account_id, instrument, exp)
            for entry in self._extract_chain_entries(payload, exp):
                parsed_rows.append(entry)
                multipliers.add(entry[3])

        if not parsed_rows:
            return Chains({})

        if len(multipliers) == 1:
            selected_multiplier = next(iter(multipliers))
        elif Decimal("100") in multipliers:
            selected_multiplier = Decimal("100")
            logger.warning(
                "Public.com option chain for %s included adjusted contract multipliers (%s); "
                "keeping standard 100-multiplier contracts.",
                instrument["symbol"],
                sorted(str(m) for m in multipliers),
            )
            parsed_rows = [row for row in parsed_rows if row[3] == selected_multiplier]
        else:
            raise ValueError("Public.com returned mixed option contract multipliers for the selected root")

        chains_map: dict[str, dict[str, set[float]]] = {"CALL": {}, "PUT": {}}
        for right, expiry, strike, _ in parsed_rows:
            chains_map[right].setdefault(expiry, set()).add(strike)

        sorted_chains = {
            right: {expiry: sorted(strikes) for expiry, strikes in sorted(terms.items()) if strikes}
            for right, terms in chains_map.items()
        }
        if not sorted_chains["CALL"] and not sorted_chains["PUT"]:
            return Chains({})

        mult_value: int | float = (
            int(selected_multiplier)
            if selected_multiplier == selected_multiplier.to_integral_value()
            else float(selected_multiplier)
        )
        result = Chains(
            {
                "Multiplier": mult_value,
                "Chains": sorted_chains,
                "Exchange": "SMART",
                "UnderlyingSymbol": instrument["symbol"],
            }
        )
        if ttl > 0 and result:
            with self._chains_lock:
                self._chains_cache[cache_key] = (self._cache_clock(), result)
                while len(self._chains_cache) > 128:
                    self._chains_cache.pop(next(iter(self._chains_cache)))
        return self._copy_chains(result)

    # ------------------------------------------------------------------
    # Historical bars (leadingFill & incomplete-bar filtering -> zero look-ahead)
    # ------------------------------------------------------------------

    def get_historical_prices(
        self,
        asset,
        length: int,
        timestep: str = "",
        timeshift: timedelta | None = None,
        quote=None,
        exchange=None,
        include_after_hours: bool = True,
        **kwargs: Any,
    ) -> Bars | None:
        if isinstance(asset, str):
            asset = Asset(asset)
        if not isinstance(length, int) or length <= 0:
            raise ValueError("Public.com historical prices require a positive integer length")

        step_key = str(timestep or "").strip().lower()
        if step_key not in _TIMESTEP_MAP:
            raise ValueError(
                f"Public.com unsupported timestep {timestep!r}; "
                "use minute, 5 minutes, 15 minutes, 30 minutes, hour, or day"
            )
        aggregation, bar_delta = _TIMESTEP_MAP[step_key]
        instrument = asset_to_public_instrument(asset, quote=quote)
        period = str(kwargs.get("period") or _select_bars_period(length, bar_delta)).upper()

        now_ts = pd.Timestamp(self.get_datetime())
        if now_ts.tzinfo is None:
            now_ts = now_ts.tz_localize(timezone.utc)
        else:
            now_ts = now_ts.tz_convert(timezone.utc)
        end_cutoff = now_ts - (timeshift or timedelta(0))

        params: dict[str, Any] = {}
        if instrument["type"] == "EQUITY":
            params["tradingSessionToggle"] = (
                "ALL_SESSIONS" if include_after_hours else "REGULAR_HOURS"
            )
        if kwargs.get("ipo_date"):
            params["ipoDate"] = str(kwargs["ipo_date"])

        payload = self.client.get_bars(
            instrument["type"],
            instrument["symbol"],
            period,
            aggregation,
            **params,
        )
        raw_bars = _extract_session_bars(payload, include_after_hours=include_after_hours)
        if not raw_bars:
            return None

        records: list[dict[str, Any]] = []
        for row in raw_bars:
            ts = parse_iso_timestamp(
                row.get("timestamp") or row.get("time") or row.get("date") or row.get("startTime")
            )
            if ts is None:
                continue
            bar_ts = pd.Timestamp(ts).tz_convert(timezone.utc)
            # Zero look-ahead guard: exclude any bar whose window has not completed by end_cutoff.
            bar_end_raw = parse_iso_timestamp(row.get("endTime"))
            bar_end = (
                pd.Timestamp(bar_end_raw).tz_convert(timezone.utc)
                if bar_end_raw is not None
                else (bar_ts + bar_delta)
            )
            if bar_end > end_cutoff:
                continue

            open_v = optional_finite_float(row.get("open"))
            high_v = optional_finite_float(row.get("high"))
            low_v = optional_finite_float(row.get("low"))
            close_v = optional_finite_float(row.get("close"))
            vol_v = optional_finite_float(row.get("volume"))
            if None in (open_v, high_v, low_v, close_v):
                continue
            records.append(
                {
                    "datetime": bar_ts,
                    "open": open_v,
                    "high": high_v,
                    "low": low_v,
                    "close": close_v,
                    "volume": 0.0 if vol_v is None else vol_v,
                }
            )

        if not records:
            return None

        frame = pd.DataFrame(records).set_index("datetime")
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        frame = frame.tail(length)
        if frame.empty:
            return None
        return Bars(frame, self.SOURCE, asset, quote=quote)
