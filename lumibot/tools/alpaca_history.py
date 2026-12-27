"""Alpaca bars through the shared, broker-agnostic bar cache.

Live analysis (charts) and AlpacaBacktesting read the same series files through
:mod:`lumibot.tools.shared_bar_cache`. This module only maps an Alpaca SDK bars
request to cache series and back to the SDK ``BarSet.df`` shape.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pandas as pd

from lumibot.data_sources.exceptions import InvalidBars
from lumibot.tools import option_bar_bundle, shared_bar_cache


def _value(value):
    return getattr(value, "value", value)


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

    Read-only fallback: a bar missing from the shared cache is taken from here (and then written
    to the shared cache) instead of being downloaded again.
    """
    api_key = getattr(client, "_api_key", None)
    oauth_token = getattr(client, "_oauth_token", None)
    if isinstance(oauth_token, str) and oauth_token:
        identity = _cache_identity(client)
        return (shared_bar_cache.credential_scope("alpaca", identity),) if identity else ()
    if isinstance(api_key, str) and api_key:
        return (shared_bar_cache.credential_scope("alpaca", api_key),)
    return ()


def fetch_alpaca_bars(client, request, method, *, now=None, refresh=False, empty_ok=None):
    """Run an Alpaca SDK bars read through the shared bar cache (see ``_fetch_alpaca_bars``)."""
    from lumibot.tools import backtest_telemetry

    with backtest_telemetry.provider_scope("alpaca", _request_asset_class(request)):
        return _fetch_alpaca_bars(client, request, method, now=now, refresh=refresh, empty_ok=empty_ok)


def _fetch_alpaca_bars(client, request, method, *, now=None, refresh=False, empty_ok=None):
    """Run an Alpaca SDK bars read through the shared bar cache.

    Returns an object with the ``BarSet.df`` contract LumiBot adapters consume.
    Provider exceptions propagate; invalid provider bars raise ``InvalidBars``.
    Explicit limits and sort orders bypass reuse because they cannot establish complete
    coverage. Bars are shared by every Alpaca connection (see ``scope`` below).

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
        or request.start is None
        or request.end is None
        or getattr(request, "limit", None) is not None
        or getattr(request, "sort", None) is not None
    ):
        return method(request)

    asset_class = _request_asset_class(request)
    ts_str = _timestep(request.timeframe)
    bundle_results: dict[str, pd.DataFrame] = {}
    remaining_symbols = list(symbols)

    # Expired OCC option bars are packed into one bundled Parquet per (root, YYYY-MM, timestep)
    # to cut S3 GET/PUT counts by ~100x-200x. Check bundles first and fall back seamlessly to
    # per-contract shared_bar_cache for active or unbundled contracts.
    if asset_class == "option" and not refresh:
        today = pd.Timestamp(now).date() if now is not None else datetime.now(timezone.utc).date()
        groups: dict[tuple[str, str], list[str]] = {}
        for sym in symbols:
            parsed = option_bar_bundle.parse_occ_key(sym)
            if parsed is not None and parsed[1] < today:
                groups.setdefault((parsed[0], parsed[2]), []).append(sym)
        if groups:
            for (root, expiry_month), grp_syms in groups.items():
                loaded, confirmed_empty = option_bar_bundle.read_bundle_symbols(
                    root=root,
                    expiry_month=expiry_month,
                    timestep=ts_str,
                    symbols=grp_syms,
                    start=request.start,
                    end=request.end,
                    use_remote_cache=True,
                )
                for sym, frame in loaded.items():
                    bundle_results[sym] = frame
                for sym in confirmed_empty:
                    if sym not in bundle_results:
                        bundle_results[sym] = pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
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
            remaining_symbols = [sym for sym in symbols if sym not in bundle_results]

    results = {}
    series = {}
    if remaining_symbols:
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
            for symbol in remaining_symbols
        }
        by_series = {item: symbol for symbol, item in series.items()}

        def fetch(members, start, stop):
            wanted = [by_series[item] for item in members]
            params = request.model_copy(
                update={"symbol_or_symbols": wanted, "start": start.to_pydatetime(), "end": stop.to_pydatetime()}
            )
            frame = _frame(method(params), wanted)
            from lumibot.tools import backtest_telemetry

            backtest_telemetry.record_provider_rows(len(frame))
            out = {}
            for item in members:
                symbol = by_series[item]
                if not frame.empty and symbol in frame.index.get_level_values(0):
                    out[item] = frame.xs(symbol, level=0)
                else:
                    out[item] = None
            return out

        try:
            results = shared_bar_cache.read_bars_many(
                list(series.values()), request.start, request.end, fetch, now=now, refresh=refresh,
                strict_ohlcv=True,  # Alpaca's existing contract: invalid provider OHLCV is an explicit error
                confirmed_empty=(lambda item: bool(empty_ok(by_series[item]))) if empty_ok is not None else None,
            )
        except InvalidBars as exc:
            raise InvalidBars("Alpaca returned invalid OHLCV bars; shared cache was not written") from exc

        # Opportunistically pack expired multi-contract option batches into one bundled Parquet
        # per (root, YYYY-MM, timestep) so repeat backtests and later strike probes hit 1 S3 GET
        # instead of hundreds of per-contract Parquet files. Threshold of 2 captures vertical
        # spreads and 4-leg Iron Condors while avoiding single-contract churn.
        if asset_class == "option" and not refresh and len(remaining_symbols) >= 2:
            try:
                today = pd.Timestamp(now).date() if now is not None else datetime.now(timezone.utc).date()
                by_group: dict[tuple[str, str], tuple[dict[str, pd.DataFrame], list[str]]] = {}
                for sym in remaining_symbols:
                    parsed = option_bar_bundle.parse_occ_key(sym)
                    if parsed is None or parsed[1] >= today:
                        continue
                    grp_frames, grp_empty = by_group.setdefault((parsed[0], parsed[2]), ({}, []))
                    frame = results.get(series[sym])
                    if frame is not None and not frame.empty:
                        grp_frames[sym] = frame
                    elif empty_ok is not None and empty_ok(sym):
                        grp_empty.append(sym)
                if by_group:
                    remote = option_bar_bundle._get_remote_cache()
                    publish_remote = bool(
                        remote is not None
                        and str(getattr(getattr(remote, "mode", None), "value", getattr(remote, "mode", ""))).endswith("readwrite")
                    )
                    for (root, expiry_month), (grp_frames, grp_empty) in by_group.items():
                        if len(grp_frames) + len(grp_empty) >= 2:
                            option_bar_bundle.write_bundle(
                                root=root,
                                expiry_month=expiry_month,
                                timestep=ts_str,
                                frames=grp_frames,
                                confirmed_empty=grp_empty,
                                coverage_start=request.start,
                                coverage_end=request.end,
                                publish_remote=publish_remote,
                                async_publish=publish_remote,
                            )
            except Exception:
                pass

    pieces = []
    for symbol in symbols:
        frame = bundle_results[symbol] if symbol in bundle_results else results[series[symbol]]
        if not frame.empty:
            pieces.append(pd.concat([frame], keys=[symbol], names=["symbol", "timestamp"]))
    result = pd.concat(pieces).sort_index() if pieces else _empty()
    stats = next(iter(results.values())).attrs.get("historyCache", {}) if results else {}
    if bundle_results:
        stats = dict(stats)
        stats["optionBundleHits"] = len(bundle_results)
    result.attrs["historyCache"] = dict(stats)
    return SimpleNamespace(df=result)
