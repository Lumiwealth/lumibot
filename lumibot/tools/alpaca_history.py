"""Alpaca bars through the shared, broker-agnostic bar cache and option bundles.

Live analysis (charts), live trading bots, and AlpacaBacktesting read the same series files
through :mod:`lumibot.tools.shared_bar_cache` (stocks, crypto, non-OCC symbols) and
:mod:`lumibot.tools.option_bar_bundle` (all valid OCC option contracts, both expired and active).
This module maps an Alpaca SDK bars request to those caches and back to the SDK ``BarSet.df``
shape while keeping unsettled/live windows strictly separated from cached settled bars.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pandas as pd

from lumibot.data_sources.exceptions import InvalidBars
from lumibot.tools import option_bar_bundle, shared_bar_cache

logger = logging.getLogger(__name__)


def _value(value):
    return getattr(value, "value", value)


def _to_utc_ts(value) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _frame(value, symbols):
    frame = value.df.copy()
    if frame.empty:
        return frame
    if not isinstance(frame.index, pd.MultiIndex):
        if len(symbols) != 1:
            raise InvalidBars("Alpaca multi-symbol bars require a symbol/timestamp index")
        frame = pd.concat([frame], keys=symbols, names=["symbol", "timestamp"])
    return frame


def _timestep(timeframe) -> str:
    unit = str(_value(getattr(timeframe, "unit", "Day"))).lower()
    return shared_bar_cache.normalize_timestep(getattr(timeframe, "amount", 1), unit)


def _empty():
    return pd.DataFrame(
        columns=["open", "high", "low", "close", "volume"],
        index=pd.MultiIndex.from_arrays([[], []], names=["symbol", "timestamp"]),
    )


def _empty_single():
    return pd.DataFrame(
        columns=["open", "high", "low", "close", "volume"],
        index=pd.DatetimeIndex([], tz="UTC", name="timestamp"),
    )


def _request_asset_class(request) -> str | None:
    name = type(request).__name__.lower()
    for word in ("option", "crypto", "stock"):
        if word in name:
            return word
    return None


def _cache_identity(client) -> str | None:
    """Stable account identity attached to an SDK data client, or None when unknown.

    ``client._lumibot_cache_identity`` is either a string or a zero-argument callable that
    returns one (resolved lazily, at most once, by the code that created the client).
    """
    resolver = getattr(client, "_lumibot_cache_identity", None)
    try:
        value = resolver() if callable(resolver) else resolver
    except Exception:  # pragma: no cover - a resolver must never break a history read
        return None
    return value if isinstance(value, str) and value else None


def _legacy_scopes(client) -> tuple:
    """Per-connection scopes this connection's bars were cached under before the cache was shared.

    Read-only fallback: a bar missing from the shared cache is taken from here instead of being
    downloaded again.
    """
    api_key = getattr(client, "_api_key", None)
    oauth_token = getattr(client, "_oauth_token", None)
    if isinstance(oauth_token, str) and oauth_token:
        identity = _cache_identity(client)
        return (shared_bar_cache.credential_scope("alpaca", identity),) if identity else ()
    if isinstance(api_key, str) and api_key:
        return (shared_bar_cache.credential_scope("alpaca", api_key),)
    return ()


def _should_publish_remote() -> bool:
    remote = option_bar_bundle._get_remote_cache()
    return bool(
        remote is not None
        and str(getattr(getattr(remote, "mode", None), "value", getattr(remote, "mode", ""))).endswith("readwrite")
    )


def _can_record_confirmed_empty(
    sym: str,
    expiry: date,
    settled_end: pd.Timestamp,
    clock: pd.Timestamp,
    empty_ok,
) -> bool:
    """Guard confirmed_empty so active contracts inside EMPTY_SETTLE (24h) are never hidden."""
    if empty_ok is None or not empty_ok(sym):
        return False
    if expiry < clock.date():
        return True
    return settled_end <= (clock - shared_bar_cache.EMPTY_SETTLE)


def _fetch_live_validated(
    request,
    method,
    target_symbols: list[str],
    start_ts: pd.Timestamp,
    end_ts: pd.Timestamp,
    *,
    use_original_request: bool = False,
) -> dict[str, pd.DataFrame]:
    """Fetch bars directly from Alpaca and strictly validate OHLCV without touching any cache."""
    if use_original_request:
        params = request
    else:
        params = request.model_copy(
            update={
                "symbol_or_symbols": target_symbols,
                "start": start_ts.to_pydatetime(),
                "end": end_ts.to_pydatetime(),
            }
        )
    frame = _frame(method(params), target_symbols)
    try:
        from lumibot.tools import backtest_telemetry

        backtest_telemetry.record_provider_rows(len(frame))
    except Exception:
        pass

    out: dict[str, pd.DataFrame] = {}
    has_rows = not frame.empty
    sym_level = frame.index.get_level_values(0) if has_rows else None
    for sym in target_symbols:
        if has_rows and sym in sym_level:
            sub = shared_bar_cache._normalize(frame.xs(sym, level=0))
        else:
            sub = _empty_single()
        if not shared_bar_cache.validate_rows(sub):
            raise InvalidBars("Alpaca returned invalid OHLCV bars; shared cache was not written")
        if not sub.empty:
            sub = sub[(sub.index >= start_ts) & (sub.index <= end_ts)]
        out[sym] = sub
    return out


def _read_via_shared_cache(
    client,
    request,
    method,
    target_symbols: list[str],
    ts_str: str,
    start,
    end,
    *,
    now,
    refresh: bool,
    empty_ok,
    persist: bool,
) -> tuple[dict[str, pd.DataFrame], dict]:
    """Read ``target_symbols`` through ``shared_bar_cache.read_bars_many``."""
    adjustment = _value(getattr(request, "adjustment", None))
    legacy_scopes = _legacy_scopes(client)
    series = {
        symbol: shared_bar_cache.BarSeries.make(
            "alpaca",
            symbol,
            ts_str,
            # One Alpaca cache for every connection. What changes the numbers is in the
            # contract below (feed, adjustment, bar size...), never who asked. Plans differ only
            # in access to the latest 15 minutes, and the cache never stores unsettled bars.
            scope=shared_bar_cache.shared_scope("alpaca"),
            legacy_scopes=legacy_scopes,
            adjusted=adjustment not in (None, "raw"),
            requestType=type(request).__name__,
            timeframe=str(request.timeframe),
            feed=_value(getattr(request, "feed", None)),
            adjustment=adjustment,
            asof=getattr(request, "asof", None),
            currency=_value(getattr(request, "currency", None)),
        )
        for symbol in target_symbols
    }
    by_series = {item: symbol for symbol, item in series.items()}

    def fetch(members, gap_start, gap_stop):
        wanted = [by_series[item] for item in members]
        params = request.model_copy(
            update={"symbol_or_symbols": wanted, "start": gap_start.to_pydatetime(), "end": gap_stop.to_pydatetime()}
        )
        frame = _frame(method(params), wanted)
        try:
            from lumibot.tools import backtest_telemetry

            backtest_telemetry.record_provider_rows(len(frame))
        except Exception:
            pass
        out = {}
        for item in members:
            symbol = by_series[item]
            if not frame.empty and symbol in frame.index.get_level_values(0):
                out[item] = frame.xs(symbol, level=0)
            else:
                out[item] = None
        return out

    try:
        raw_results = shared_bar_cache.read_bars_many(
            list(series.values()),
            start,
            end,
            fetch,
            now=now,
            refresh=refresh,
            strict_ohlcv=True,  # Alpaca's existing contract: invalid provider OHLCV is an explicit error
            confirmed_empty=(lambda item: bool(empty_ok(by_series[item]))) if empty_ok is not None else None,
            persist=persist,
        )
    except InvalidBars as exc:
        raise InvalidBars("Alpaca returned invalid OHLCV bars; shared cache was not written") from exc

    stats = next(iter(raw_results.values())).attrs.get("historyCache", {}) if raw_results else {}
    by_sym = {symbol: raw_results[item] for symbol, item in series.items()}
    return by_sym, dict(stats)


def _read_occ_bundles(
    occ_symbols: list[str],
    ts_str: str,
    start_ts: pd.Timestamp,
    end_ts: pd.Timestamp,
) -> dict[str, pd.DataFrame]:
    """Read settled OCC option bars from bundled ``(root, YYYY-MM, timestep)`` Parquet files."""
    groups: dict[tuple[str, str], list[str]] = {}
    for sym in occ_symbols:
        parsed = option_bar_bundle.parse_occ_key(sym)
        if parsed is not None:
            groups.setdefault((parsed[0], parsed[2]), []).append(sym)
    bundle_results: dict[str, pd.DataFrame] = {}
    for (root, expiry_month), grp_syms in groups.items():
        loaded, confirmed_empty = option_bar_bundle.read_bundle_symbols(
            root=root,
            expiry_month=expiry_month,
            timestep=ts_str,
            symbols=grp_syms,
            start=start_ts,
            end=end_ts,
            use_remote_cache=True,
        )
        for sym, frame in loaded.items():
            bundle_results[sym] = frame
        for sym in confirmed_empty:
            if sym not in bundle_results:
                bundle_results[sym] = _empty_single()
        if loaded or confirmed_empty:
            try:
                from lumibot.tools import backtest_telemetry

                backtest_telemetry.record_cache(
                    "hit",
                    layer="option_bar_bundle",
                    source="alpaca",
                    asset_class="option",
                )
            except Exception:
                pass
    return bundle_results


def _pack_occ_settled(
    frames_by_sym: dict[str, pd.DataFrame],
    target_symbols: list[str],
    *,
    cov_start: pd.Timestamp,
    cov_end: pd.Timestamp,
    clock: pd.Timestamp,
    ts_str: str,
    empty_ok,
) -> None:
    """Pack settled OCC option frames (strictly ``<= cov_end``) into ``option_bar_bundle``."""
    try:
        by_group: dict[tuple[str, str], tuple[dict[str, pd.DataFrame], list[str]]] = {}
        for sym in target_symbols:
            parsed = option_bar_bundle.parse_occ_key(sym)
            if parsed is None:
                continue
            root, expiry, expiry_month = parsed
            frame = frames_by_sym.get(sym)
            if frame is not None and not frame.empty:
                if isinstance(frame.index, pd.DatetimeIndex):
                    idx = frame.index.tz_localize("UTC") if frame.index.tz is None else frame.index.tz_convert("UTC")
                    settled_frame = frame[idx <= cov_end]
                else:
                    settled_frame = frame
            else:
                settled_frame = _empty_single()
            if not settled_frame.empty:
                grp_frames, _ = by_group.setdefault((root, expiry_month), ({}, []))
                grp_frames[sym] = settled_frame
            elif _can_record_confirmed_empty(sym, expiry, cov_end, clock, empty_ok):
                _, grp_empty = by_group.setdefault((root, expiry_month), ({}, []))
                grp_empty.append(sym)
        if not by_group:
            return
        publish_remote = _should_publish_remote()
        for (root, expiry_month), (grp_frames, grp_empty) in by_group.items():
            if grp_frames or grp_empty:
                option_bar_bundle.write_bundle(
                    root=root,
                    expiry_month=expiry_month,
                    timestep=ts_str,
                    frames=grp_frames,
                    confirmed_empty=grp_empty,
                    coverage_start=cov_start,
                    coverage_end=cov_end,
                    publish_remote=publish_remote,
                    defer_remote=publish_remote,
                )
    except Exception as exc:
        logger.debug("Option bar bundle write skipped (%s)", type(exc).__name__)


def _merge_settled_and_live(
    settled: pd.DataFrame,
    live: pd.DataFrame,
    req_start: pd.Timestamp,
    req_end: pd.Timestamp,
) -> pd.DataFrame:
    pieces = [p for p in (settled, live) if p is not None and not p.empty]
    if not pieces:
        return _empty_single()
    combined = pieces[0] if len(pieces) == 1 else pd.concat(pieces)
    if not isinstance(combined.index, pd.DatetimeIndex):
        combined.index = pd.to_datetime(combined.index, utc=True)
    elif combined.index.tz is None:
        combined.index = combined.index.tz_localize("UTC")
    else:
        combined.index = combined.index.tz_convert("UTC")
    combined = combined[~combined.index.duplicated(keep="last")].sort_index()
    combined = combined[(combined.index >= req_start) & (combined.index <= req_end)]
    combined.index = pd.DatetimeIndex(combined.index, freq=None, name="timestamp")
    return combined


def fetch_alpaca_bars(client, request, method, *, now=None, refresh=False, empty_ok=None):
    """Run an Alpaca SDK bars read through the shared bar cache (see ``_fetch_alpaca_bars``)."""
    from lumibot.tools import backtest_telemetry

    with backtest_telemetry.provider_scope("alpaca", _request_asset_class(request)):
        return _fetch_alpaca_bars(client, request, method, now=now, refresh=refresh, empty_ok=empty_ok)


def _fetch_alpaca_bars(client, request, method, *, now=None, refresh=False, empty_ok=None):
    """Run an Alpaca SDK bars read through the shared bar cache / option bar bundle.

    Returns an object with the ``BarSet.df`` contract LumiBot adapters consume.
    Provider exceptions propagate; invalid provider bars raise ``InvalidBars``.
    Explicit limits and sort orders bypass reuse because they cannot establish complete
    coverage. Bars are shared by every Alpaca connection (see ``scope`` below).

    All valid OCC option symbols (both expired and active) route through ``option_bar_bundle``
    for settled history (with read-only legacy ``shared_bar_cache`` fallback) while keeping
    unsettled/live tails strictly live and never cached.

    ``empty_ok(symbol)`` True lets a zero-row answer for that symbol be remembered as
    confirmed empty (see ``shared_bar_cache``). Pass it only for symbols Alpaca itself
    listed: ``method`` raises on HTTP errors and rate limits and the SDK follows every page
    token, so an answer without the symbol is a complete "no bars" for a real contract.
    """
    raw_symbols = request.symbol_or_symbols
    symbols = [raw_symbols] if isinstance(raw_symbols, str) else list(raw_symbols)
    credentials = (getattr(client, "_api_key", None), getattr(client, "_oauth_token", None))
    if (
        # Only a real authenticated SDK client is read through the cache. The credential is
        # never part of the cache key (see ``scope`` below).
        not any(isinstance(value, str) and value for value in credentials)
        or not symbols
        or request.start is None
        or request.end is None
        or getattr(request, "limit", None) is not None
        or getattr(request, "sort", None) is not None
    ):
        return method(request)

    req_start = _to_utc_ts(request.start)
    req_end = _to_utc_ts(request.end)
    if req_end < req_start:
        return method(request)

    asset_class = _request_asset_class(request)
    ts_str = _timestep(request.timeframe)
    clock = _to_utc_ts(now) if now is not None else pd.Timestamp(datetime.now(timezone.utc))
    settled_cutoff = clock - shared_bar_cache.bar_duration(ts_str) - shared_bar_cache.settle_margin()

    if asset_class == "option":
        occ_symbols = [sym for sym in symbols if option_bar_bundle.parse_occ_key(sym) is not None]
        non_occ_symbols = [sym for sym in symbols if option_bar_bundle.parse_occ_key(sym) is None]
    else:
        occ_symbols = []
        non_occ_symbols = list(symbols)

    final_by_sym: dict[str, pd.DataFrame] = {}
    stats: dict = {}
    bundle_hit_count = 0

    if occ_symbols:
        if refresh:
            # Explicit refresh: bypass bundle read, fetch live & validate, update settled slice only.
            live_frames = _fetch_live_validated(
                request,
                method,
                occ_symbols,
                req_start,
                req_end,
                use_original_request=(not non_occ_symbols),
            )
            if req_start <= settled_cutoff:
                settled_end = min(req_end, settled_cutoff)
                _pack_occ_settled(
                    live_frames,
                    occ_symbols,
                    cov_start=req_start,
                    cov_end=settled_end,
                    clock=clock,
                    ts_str=ts_str,
                    empty_ok=empty_ok,
                )
            final_by_sym.update(live_frames)
        elif req_start >= settled_cutoff:
            # Pure live/unsettled read: bypass option_bar_bundle and shared_bar_cache completely.
            live_frames = _fetch_live_validated(
                request,
                method,
                occ_symbols,
                req_start,
                req_end,
                use_original_request=(not non_occ_symbols),
            )
            final_by_sym.update(live_frames)
            stats["liveBypass"] = True
        elif req_end <= settled_cutoff:
            # Pure settled read (backtests & warmer): bundle first, read-only legacy fallback, pack all.
            bundle_results = _read_occ_bundles(occ_symbols, ts_str, req_start, req_end)
            bundle_hit_count += len(bundle_results)
            final_by_sym.update(bundle_results)
            missing_occ = [sym for sym in occ_symbols if sym not in bundle_results]
            if missing_occ:
                miss_frames, miss_stats = _read_via_shared_cache(
                    client,
                    request,
                    method,
                    missing_occ,
                    ts_str,
                    req_start,
                    req_end,
                    now=clock,
                    refresh=False,
                    empty_ok=empty_ok,
                    persist=False,
                )
                stats.update(miss_stats)
                _pack_occ_settled(
                    miss_frames,
                    missing_occ,
                    cov_start=req_start,
                    cov_end=req_end,
                    clock=clock,
                    ts_str=ts_str,
                    empty_ok=empty_ok,
                )
                final_by_sym.update(miss_frames)
        else:
            # Mixed live read (req_start < settled_cutoff < req_end):
            # Resolve settled prefix [req_start, settled_cutoff] via bundle + read-only fallback,
            # always fetch unsettled tail [settled_cutoff, req_end] fresh, validate both before writing,
            # and never cache unsettled bars > settled_cutoff.
            settled_bundle = _read_occ_bundles(occ_symbols, ts_str, req_start, settled_cutoff)
            bundle_hit_count += len(settled_bundle)
            settled_frames: dict[str, pd.DataFrame] = dict(settled_bundle)
            missing_settled = [sym for sym in occ_symbols if sym not in settled_bundle]
            miss_settled_frames: dict[str, pd.DataFrame] = {}
            if missing_settled:
                miss_settled_frames, miss_stats = _read_via_shared_cache(
                    client,
                    request,
                    method,
                    missing_settled,
                    ts_str,
                    req_start,
                    settled_cutoff,
                    now=clock,
                    refresh=False,
                    empty_ok=empty_ok,
                    persist=False,
                )
                stats.update(miss_stats)
                settled_frames.update(miss_settled_frames)

            tail_frames = _fetch_live_validated(
                request,
                method,
                occ_symbols,
                settled_cutoff,
                req_end,
                use_original_request=False,
            )
            if missing_settled:
                _pack_occ_settled(
                    miss_settled_frames,
                    missing_settled,
                    cov_start=req_start,
                    cov_end=settled_cutoff,
                    clock=clock,
                    ts_str=ts_str,
                    empty_ok=empty_ok,
                )
            for sym in occ_symbols:
                final_by_sym[sym] = _merge_settled_and_live(
                    settled_frames.get(sym, _empty_single()),
                    tail_frames.get(sym, _empty_single()),
                    req_start,
                    req_end,
                )

    if non_occ_symbols:
        non_occ_frames, non_occ_stats = _read_via_shared_cache(
            client,
            request,
            method,
            non_occ_symbols,
            ts_str,
            request.start,
            request.end,
            now=now,
            refresh=refresh,
            empty_ok=empty_ok,
            persist=True,
        )
        stats.update(non_occ_stats)
        final_by_sym.update(non_occ_frames)

    pieces = []
    for symbol in symbols:
        frame = final_by_sym.get(symbol)
        if frame is not None and not frame.empty:
            pieces.append(pd.concat([frame], keys=[symbol], names=["symbol", "timestamp"]))
    result = pd.concat(pieces).sort_index() if pieces else _empty()
    if bundle_hit_count:
        stats = dict(stats)
        stats["optionBundleHits"] = bundle_hit_count
    result.attrs["historyCache"] = dict(stats)
    return SimpleNamespace(df=result)
