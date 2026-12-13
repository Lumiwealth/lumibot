"""tastytrade option chains, DXLink quote snapshots, and historical candle bars."""

from __future__ import annotations

import json
import math
import os
from datetime import datetime, timedelta, timezone
from threading import Lock
from time import monotonic
from typing import Any
from urllib.parse import quote as url_quote
from urllib.parse import urlsplit

import pandas as pd

from lumibot.data_sources.data_source import DataSource
from lumibot.entities import Asset, Bars, Chains, Quote
from lumibot.tools.index_option_roots import index_weekly_root
from lumibot.tools.tastytrade_helpers import (
    TastytradeClient,
    TastytradeError,
    normalize_future_symbol,
    parse_timestamp,
)

_TIMESTEP_MAP: dict[str, tuple[str, timedelta]] = {
    "minute": ("m", timedelta(minutes=1)),
    "1 minute": ("m", timedelta(minutes=1)),
    "1m": ("m", timedelta(minutes=1)),
    "5 minutes": ("5m", timedelta(minutes=5)),
    "5m": ("5m", timedelta(minutes=5)),
    "15 minutes": ("15m", timedelta(minutes=15)),
    "15m": ("15m", timedelta(minutes=15)),
    "30 minutes": ("30m", timedelta(minutes=30)),
    "30m": ("30m", timedelta(minutes=30)),
    "hour": ("h", timedelta(hours=1)),
    "1 hour": ("h", timedelta(hours=1)),
    "1h": ("h", timedelta(hours=1)),
    "day": ("d", timedelta(days=1)),
    "1 day": ("d", timedelta(days=1)),
    "1d": ("d", timedelta(days=1)),
}


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _non_negative_finite(value: Any) -> float | None:
    n = _finite(value)
    if n is None or n < 0:
        return None
    return n


def _positive_finite(value: Any) -> float | None:
    n = _finite(value)
    if n is None or n <= 0:
        return None
    return n


def _chains_cache_ttl() -> float:
    raw = os.environ.get("LUMIBOT_CHAINS_CACHE_SECONDS", "900").strip()
    try:
        ttl = float(raw)
    except ValueError:
        return 900.0
    return max(0.0, ttl)


def _snapshot(
    credentials: dict[str, Any],
    subscriptions: list[dict[str, Any]],
    *,
    timeout_seconds: float = 15.0,
) -> list[dict[str, Any]]:
    """Fetch a bounded one-shot snapshot over dxFeed's DXLink WebSocket protocol."""
    from websockets.sync.client import connect

    url = credentials.get("dxlink-url") or ""
    target = urlsplit(url)
    if target.scheme != "wss" or not (target.hostname or "").endswith(".dxfeed.com"):
        raise ValueError("Unexpected tastytrade quote feed host")

    end = monotonic() + timeout_seconds
    pending = {s["type"] for s in subscriptions}
    is_quote_pair = pending == {"Trade", "Quote"}
    grace_deadline: float | None = None
    result: list[dict[str, Any]] = []

    with connect(url, open_timeout=6, close_timeout=1) as ws:
        def send(action: str, channel: int = 0, **params: Any) -> None:
            ws.send(json.dumps({"type": action, "channel": channel, **params}))

        send("SETUP", version="0.1-DXF-JS/0.3.0", keepaliveTimeout=60, acceptKeepaliveTimeout=60)
        authenticated = False

        while pending:
            now = monotonic()
            effective_end = min(end, grace_deadline) if grace_deadline is not None else end
            remaining = effective_end - now
            if remaining <= 0:
                if is_quote_pair and result:
                    break
                raise TastytradeError(0, "dxlink-snapshot-timeout", uncertain=True)

            try:
                raw_msg = ws.recv(timeout=remaining)
            except TimeoutError:
                if is_quote_pair and result:
                    break
                raise TastytradeError(0, "dxlink-snapshot-timeout", uncertain=True) from None

            message = json.loads(raw_msg)
            kind = message.get("type")
            if kind == "ERROR":
                raise TastytradeError(0, "dxlink-snapshot-failed")
            if kind == "KEEPALIVE":
                send("KEEPALIVE")
                continue
            if kind == "AUTH_STATE":
                if message.get("state") == "AUTHORIZED":
                    send("CHANNEL_REQUEST", 1, service="FEED", parameters={"contract": "AUTO"})
                elif not authenticated:
                    send("AUTH", token=credentials["token"])
                    authenticated = True
                else:
                    raise TastytradeError(401, "dxlink-auth-failed")
            elif kind == "CHANNEL_OPENED":
                send("FEED_SETUP", 1, acceptDataFormat="FULL", acceptAggregationPeriod=0.1)
                send("FEED_SUBSCRIPTION", 1, add=subscriptions)
            elif kind == "FEED_DATA":
                for item in message.get("data") or ():
                    if not isinstance(item, dict):
                        continue
                    event = item.get("eventType")
                    if event not in pending:
                        continue
                    result.append(item)
                    if event != "Candle":
                        pending.discard(event)
                        if is_quote_pair and pending and grace_deadline is None:
                            # If Quote arrives on an illiquid option with no Trade today, wait briefly then return.
                            grace_deadline = monotonic() + 2.0
                    elif item.get("eventFlags", 0) & (8 | 16):
                        pending.discard(event)
    return result


class TastytradeData(DataSource):
    """Market data adapter backed by tastytrade's REST instrument chains and DXLink feed."""

    SOURCE = "TASTYTRADE"

    def __init__(self, config: dict[str, Any], *, data_client: Any = None, **kwargs: Any):
        super().__init__(**kwargs)
        self.name = "tastytrade"
        self._owns_client = data_client is None
        self.client = data_client if data_client is not None else TastytradeClient(config)
        self._lock = Lock()
        self._contracts: dict[tuple[Any, ...], tuple[str, str]] = {}
        self._futures_option_contracts: dict[tuple[Any, ...], tuple[str, str]] = {}
        self._futures_contracts: dict[str, list[dict[str, Any]]] = {}
        self._chains_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        self._feed: tuple[float, dict[str, Any]] | None = None

    def shutdown(self) -> None:
        with self._lock:
            self._feed = None
        if self._owns_client and hasattr(self.client, "close"):
            self.client.close()

    def _copy_chains(self, cached: dict[str, Any]) -> Chains:
        copied_chains = {
            right: {exp: list(strikes) for exp, strikes in dates.items()}
            for right, dates in cached.get("Chains", {}).items()
        }
        return Chains({
            "Multiplier": cached.get("Multiplier"),
            "Exchange": cached.get("Exchange", "SMART"),
            "Chains": copied_chains,
        })

    def get_chains(self, asset: Asset, quote: Asset | None = None, *, force_refresh: bool = False) -> Chains:
        is_future = asset.asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE)
        cache_key = ("future" if is_future else "equity", asset.symbol.upper())
        ttl = _chains_cache_ttl()
        now = monotonic()

        if not force_refresh and ttl > 0:
            with self._lock:
                cached = self._chains_cache.get(cache_key)
                if cached is not None and cached[0] > now:
                    return self._copy_chains(cached[1])

        if is_future:
            return self._get_futures_option_chains(asset, cache_key, ttl)

        root_upper = asset.symbol.upper()
        weekly_root = index_weekly_root(root_upper)
        accepted_roots = {root_upper} | ({weekly_root} if weekly_root else set())

        rows = self.client.request("GET", "/option-chains/" + url_quote(root_upper, safe="") + "/nested")
        items = rows.get("items") if isinstance(rows, dict) else None
        if not isinstance(items, list):
            items = []

        chains: dict[str, dict[str, list[float]]] = {"CALL": {}, "PUT": {}}
        multipliers: set[int] = set()
        new_contracts: dict[tuple[Any, ...], tuple[str, str]] = {}

        for item in items:
            item_root = str(item.get("root-symbol") or "").upper()
            if item_root not in accepted_roots:
                continue
            spc = item.get("shares-per-contract")
            if spc is not None:
                multipliers.add(int(spc))
            for expiry in item.get("expirations") or ():
                day = expiry.get("expiration-date")
                if not day:
                    continue
                for row in expiry.get("strikes") or ():
                    strike = _finite(row.get("strike-price"))
                    if strike is None:
                        continue
                    for right, series in chains.items():
                        wire_sym = row.get(right.lower())
                        if wire_sym:
                            streamer_sym = row.get(right.lower() + "-streamer-symbol") or wire_sym
                            series.setdefault(day, []).append(strike)
                            new_contracts[(root_upper, day, strike, right)] = (wire_sym, streamer_sym)
                            if item_root != root_upper:
                                new_contracts[(item_root, day, strike, right)] = (wire_sym, streamer_sym)

        if len(multipliers) > 1:
            raise ValueError("Mixed option deliverables for this root")

        normalized = {
            "Multiplier": next(iter(multipliers), None),
            "Exchange": "SMART",
            "Chains": {r: {d: sorted(set(s)) for d, s in dates.items()} for r, dates in chains.items()},
        }
        has_contracts = bool(normalized["Chains"]["CALL"] or normalized["Chains"]["PUT"])
        with self._lock:
            self._contracts.update(new_contracts)
            if has_contracts and ttl > 0:
                self._chains_cache[cache_key] = (monotonic() + ttl, normalized)
        return self._copy_chains(normalized)

    def _get_futures_option_chains(self, asset: Asset, cache_key: tuple[str, str], ttl: float) -> Chains:
        root_upper = asset.symbol.lstrip("/").upper()
        rows = self.client.request("GET", "/futures-option-chains/" + url_quote(root_upper, safe="") + "/nested")
        option_chains = rows.get("option-chains") if isinstance(rows, dict) else None
        if not isinstance(option_chains, list):
            option_chains = rows.get("items") if isinstance(rows, dict) else []

        chains: dict[str, dict[str, list[float]]] = {"CALL": {}, "PUT": {}}
        new_fut_contracts: dict[tuple[Any, ...], tuple[str, str]] = {}
        multipliers: set[int] = set()

        for chain in option_chains or ():
            for expiry in chain.get("expirations") or ():
                day = expiry.get("expiration-date")
                under_sym = str(expiry.get("underlying-symbol") or "").upper()
                under_exp = str(expiry.get("underlying-expiration-date") or "")
                if not day:
                    continue
                if asset.expiration is not None and under_exp and under_exp != asset.expiration.isoformat():
                    continue
                for row in expiry.get("strikes") or ():
                    strike = _finite(row.get("strike-price"))
                    if strike is None:
                        continue
                    for right, series in chains.items():
                        wire_sym = row.get(right.lower())
                        if wire_sym:
                            streamer_sym = row.get(right.lower() + "-streamer-symbol") or wire_sym
                            series.setdefault(day, []).append(strike)
                            if under_exp:
                                new_fut_contracts[(root_upper, day, strike, right, under_exp)] = (
                                    wire_sym,
                                    streamer_sym,
                                )
                            if under_sym:
                                new_fut_contracts[(root_upper, day, strike, right, under_sym)] = (
                                    wire_sym,
                                    streamer_sym,
                                )

        normalized = {
            "Multiplier": next(iter(multipliers), None),
            "Exchange": "CME",
            "Chains": {r: {d: sorted(set(s)) for d, s in dates.items()} for r, dates in chains.items()},
        }
        has_contracts = bool(normalized["Chains"]["CALL"] or normalized["Chains"]["PUT"])
        with self._lock:
            self._futures_option_contracts.update(new_fut_contracts)
            if has_contracts and ttl > 0:
                self._chains_cache[cache_key] = (monotonic() + ttl, normalized)
        return self._copy_chains(normalized)

    def _resolve_future_symbol(self, asset: Asset, *, for_feed: bool = False) -> str:
        spec_sym = getattr(getattr(asset, "contract_spec", None), "symbol", None)
        raw_sym = str(spec_sym or asset.symbol or "").strip().upper()
        clean = raw_sym.lstrip("/")
        if asset.asset_type == Asset.AssetType.FUTURE and any(ch.isdigit() for ch in clean):
            wire = normalize_future_symbol(clean)
            return wire

        product_code = clean
        with self._lock:
            cached_rows = self._futures_contracts.get(product_code)
        if cached_rows is None:
            try:
                resp = self.client.request("GET", "/instruments/futures", params={"product-code[]": product_code})
                cached_rows = resp.get("items") if isinstance(resp, dict) else []
            except Exception:
                cached_rows = []
            if cached_rows:
                with self._lock:
                    self._futures_contracts[product_code] = cached_rows

        if cached_rows:
            if asset.asset_type == Asset.AssetType.FUTURE and asset.expiration is not None:
                target_iso = asset.expiration.isoformat()
                for row in cached_rows:
                    exp = str(row.get("expiration-date") or row.get("expires-at") or "")[:10]
                    if exp == target_iso:
                        return str(row.get("streamer-symbol") or row["symbol"]) if for_feed else str(row["symbol"])
            active = next((row for row in cached_rows if row.get("is-tradeable") and row.get("active-month")), None)
            if active is None:
                active = next((row for row in cached_rows if row.get("is-tradeable")), cached_rows[0])
            if active and active.get("symbol"):
                return str(active.get("streamer-symbol") or active["symbol"]) if for_feed else str(active["symbol"])

        if asset.asset_type == Asset.AssetType.CONT_FUTURE:
            resolved = asset.resolve_continuous_futures_contract(year_digits=1)
            return normalize_future_symbol(resolved)
        raise ValueError(f"Unable to resolve dated tastytrade futures symbol for {asset}")

    def symbol(self, asset: Asset, *, for_feed: bool = False) -> str:
        if asset.asset_type in (Asset.AssetType.STOCK, Asset.AssetType.INDEX):
            return asset.symbol

        if asset.asset_type in (Asset.AssetType.FUTURE, Asset.AssetType.CONT_FUTURE):
            return self._resolve_future_symbol(asset, for_feed=for_feed)

        if asset.asset_type != Asset.AssetType.OPTION:
            raise ValueError(f"Expected an equity, index, future, or listed option; got {asset.asset_type}")

        if asset.expiration is None or asset.right is None or asset.strike is None:
            raise ValueError("Option asset requires expiration, strike, and right")

        exp_iso = asset.expiration.isoformat()
        strike_f = float(asset.strike)
        right_u = str(asset.right).upper()

        # Futures option path: preserve underlying futures expiration separation.
        underlier = getattr(asset, "underlying_asset", None)
        if underlier is not None and underlier.asset_type in (
            Asset.AssetType.FUTURE,
            Asset.AssetType.CONT_FUTURE,
            Asset.AssetType.CRYPTO_FUTURE,
        ):
            root_u = underlier.symbol.lstrip("/").upper()
            under_key = (
                underlier.expiration.isoformat()
                if underlier.expiration is not None
                else normalize_future_symbol(underlier.symbol)
            )
            fkey = (root_u, exp_iso, strike_f, right_u, under_key)
            with self._lock:
                found = self._futures_option_contracts.get(fkey)
            if found is None:
                self.get_chains(underlier, force_refresh=True)
                with self._lock:
                    found = self._futures_option_contracts.get(fkey)
            if found is None:
                raise ValueError("Futures option series missing from tastytrade chain")
            return found[int(for_feed)]

        root_u = asset.symbol.upper()
        key = (root_u, exp_iso, strike_f, right_u)
        with self._lock:
            found = self._contracts.get(key)
        if found is None:
            self.get_chains(Asset(root_u))
            with self._lock:
                found = self._contracts.get(key)
        if found is None:
            raise ValueError("Option series missing from tastytrade chain")
        return found[int(for_feed)]

    def _events(self, subscriptions: list[dict[str, Any]]) -> list[dict[str, Any]]:
        with self._lock:
            feed_entry = self._feed
            if feed_entry is None or feed_entry[0] <= monotonic():
                feed = self.client.request("GET", "/api-quote-tokens")
                expires_raw = feed.get("expires-at")
                expires = parse_timestamp(expires_raw) if expires_raw else None
                ttl = (expires - datetime.now(timezone.utc)).total_seconds() - 60.0 if expires else 840.0
                feed_entry = (monotonic() + max(5.0, ttl), feed)
                self._feed = feed_entry
            creds = feed_entry[1]
        try:
            return _snapshot(creds, subscriptions)
        except Exception:
            with self._lock:
                self._feed = None
            raise

    def get_quote(self, asset: Asset, quote: Asset | None = None, exchange: str | None = None) -> Quote:
        feed_symbol = self.symbol(asset, for_feed=True)
        rows = self._events([{"type": typ, "symbol": feed_symbol} for typ in ("Trade", "Quote")])
        events = {item["eventType"]: item for item in rows if isinstance(item, dict) and "eventType" in item}
        trade = events.get("Trade") or {}
        book = events.get("Quote") or {}

        bid = _finite(book.get("bidPrice"))
        ask = _finite(book.get("askPrice"))
        price = _finite(trade.get("price"))
        if price is None and bid is not None and ask is not None and 0 < bid <= ask:
            price = (bid + ask) / 2.0

        trade_time = parse_timestamp(trade.get("time"))
        bid_time = parse_timestamp(book.get("bidTime"))
        ask_time = parse_timestamp(book.get("askTime"))
        quote_times = [t for t in (bid_time, ask_time) if t is not None]
        quote_time = max(quote_times) if quote_times else trade_time

        with self._lock:
            level = self._feed[1].get("level") if self._feed else None

        return Quote(
            asset,
            price=price,
            bid=bid,
            ask=ask,
            volume=_non_negative_finite(trade.get("dayVolume") or trade.get("size")),
            timestamp=trade_time,
            quote_time=quote_time,
            bid_time=bid_time,
            ask_time=ask_time,
            bid_size=_non_negative_finite(book.get("bidSize")),
            ask_size=_non_negative_finite(book.get("askSize")),
            raw_data={"level": level, "streamer_symbol": feed_symbol},
        )

    def get_last_price(self, asset: Asset, quote: Asset | None = None, exchange: str | None = None) -> float | None:
        q = self.get_quote(asset, quote=quote, exchange=exchange)
        if q is None:
            return None
        if q.price is not None and math.isfinite(q.price) and q.price > 0:
            return float(q.price)
        if (
            q.bid is not None
            and q.ask is not None
            and math.isfinite(q.bid)
            and math.isfinite(q.ask)
            and 0 < q.bid <= q.ask
        ):
            return float((q.bid + q.ask) / 2.0)
        return None

    def get_historical_prices(
        self,
        asset: Asset,
        length: int,
        timestep: str = "minute",
        timeshift: timedelta | None = None,
        quote: Asset | None = None,
        exchange: str | None = None,
        include_after_hours: bool = True,
        **kwargs: Any,
    ) -> Bars | None:
        ts_key = str(timestep or "").strip().lower()
        if ts_key not in _TIMESTEP_MAP or length < 1:
            raise ValueError("Expected positive length and supported timestep (minute, 5m, 15m, 30m, hour, day)")

        period, span = _TIMESTEP_MAP[ts_key]
        daily = period == "d"
        end = self.get_datetime()
        if end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        else:
            end = end.astimezone(timezone.utc)
        if timeshift is not None:
            end = end - timeshift

        lookback_mult = 2 if daily else 6
        start = end - max(span * length * lookback_mult, timedelta(days=7 if not daily else 14))
        suffix = "" if include_after_hours or daily else ",tho=true"
        candle_symbol = f"{self.symbol(asset, for_feed=True)}{{={period}{suffix}}}"

        rows = self._events([{"type": "Candle", "symbol": candle_symbol, "fromTime": int(start.timestamp() * 1000)}])
        values: dict[datetime, dict[str, float]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            if row.get("eventFlags", 0) & 2:
                # REMOVE_EVENT: drop deleted/retracted bars.
                continue
            moment = parse_timestamp(row.get("time"))
            if moment is None:
                continue
            # Strictly completed bars only: ZERO look-ahead!
            if moment < start or moment + span > end:
                continue
            o = _positive_finite(row.get("open"))
            h = _positive_finite(row.get("high"))
            l_val = _positive_finite(row.get("low"))
            c = _positive_finite(row.get("close"))
            v = _non_negative_finite(row.get("volume"))
            if o is None or h is None or l_val is None or c is None:
                continue
            values[moment] = {
                "open": o,
                "high": h,
                "low": l_val,
                "close": c,
                "volume": 0.0 if v is None else v,
            }

        if not values:
            return None

        frame = pd.DataFrame.from_dict(values, orient="index").sort_index().tail(length)
        frame.index = pd.DatetimeIndex(frame.index, name="datetime").tz_convert(self.DEFAULT_TIMEZONE)
        return Bars(frame, self.SOURCE, asset, quote=quote)

    def get_yesterday_dividends(self, assets: list[Asset], quote: Asset | None = None) -> dict[Asset, float]:
        return {}
