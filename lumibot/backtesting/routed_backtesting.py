from __future__ import annotations

import bisect
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, Optional

import pandas as pd

from lumibot import credentials as _credentials
from lumibot.backtesting.thetadata_backtesting_pandas import ThetaDataBacktestingPandas
from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.credentials import ALPACA_CONFIG, COINBASE_CONFIG, KRAKEN_CONFIG, POLYGON_API_KEY

_INITIAL_ALPACA_CONFIG = ALPACA_CONFIG
from lumibot.data_sources.data_source_backtesting import DataSourceBacktesting
from lumibot.data_sources.pandas_data import PandasData
from lumibot.entities import Asset, AssetsMapping, Data
from lumibot._lazy_imports import LazyModule
from lumibot.tools import ibkr_helper
from lumibot.tools.helpers import parse_timestep_qty_and_unit, safe_tz_floor, safe_tz_localize
from lumibot.tools.ibkr_equity_basis import EquityBasisSnapshot, assert_same_basis, equity_basis_from_frame
from lumibot.tools.frame_metadata import share_frame_attrs

# Loaded only when a Polygon route is read; every other routed backtest skips the Polygon
# client package (massive) at startup.
polygon_helper = LazyModule("lumibot.tools.polygon_helper")

logger = logging.getLogger(__name__)

_DEFAULT_QUOTE_ASSET = Asset("USD", "forex")


class RoutingProviderError(ValueError):
    pass


# Stable reason codes for PerpetualDataUnavailable. Callers (people, agents, services)
# switch data source on these; do not rename them.
PERPETUAL_DATA_REASONS = (
    "source_unreachable",         # HTTP error / blocked location / no answer
    "source_error",               # the source answered with an error code
    "no_data_for_window",         # reachable, but no perpetual candles for the window
    "contract_not_listed",        # the source does not list this contract
    "coin_margined_unsupported",  # inverse contract; payoff cannot be modeled from this source
    "ambiguous_symbol",           # the asset does not name one contract
    "asset_class_not_served",     # the source does not serve this asset type
)

# Routing values that serve crypto_future, with what each provides. Spot-proxy routes are
# listed honestly: they load prices but cannot fill perpetual orders.
CRYPTO_FUTURE_ROUTE_ALTERNATIVES = (
    {"routing": "bitunix", "kind": "perpetual",
     "provides": "Bitunix perpetual candles, contract terms and funding (public, no key)"},
    {"routing": "binance", "kind": "perpetual",
     "provides": "Binance USD-M and COIN-M (coin-margined) perpetual candles, mark prices and funding from public bulk files (no key)"},
    {"routing": "coinbase", "kind": "spot_proxy",
     "provides": "spot candles only; perpetual orders cannot fill (no contract terms or funding)"},
    {"routing": "ibkr", "kind": "spot_proxy",
     "provides": "spot candles only; perpetual orders cannot fill (no contract terms or funding)"},
)


class PerpetualDataUnavailable(RoutingProviderError):
    """A perpetual data source cannot serve this backtest; raised before any simulated trade.

    The message is plain words for a person, followed by one machine-readable line:
    ``PERPETUAL_DATA_UNAVAILABLE {"reason": ..., "source": ..., "asset_class": "crypto_future",
    "symbol": ..., "alternatives": [...]}``. The same values are attributes.
    """

    MARKER = "PERPETUAL_DATA_UNAVAILABLE"

    def __init__(self, message: str, *, reason: str, source: str, symbol: str | None = None,
                 observed_request_tail: dict[str, Any] | None = None):
        import json

        self.reason = reason if reason in PERPETUAL_DATA_REASONS else "source_error"
        self.source = source
        self.symbol = symbol
        self.asset_class = "crypto_future"
        self.observed_request_tail = observed_request_tail
        self.alternatives = [dict(item) for item in CRYPTO_FUTURE_ROUTE_ALTERNATIVES if item["routing"] != source]
        payload = {"reason": self.reason, "source": source, "asset_class": self.asset_class,
                   "symbol": symbol, "alternatives": self.alternatives}
        if observed_request_tail is not None:
            payload["observed_request_tail"] = observed_request_tail
        others = ", ".join(f"{item['routing']} ({item['kind']})" for item in self.alternatives)
        super().__init__(
            f"{message} Data source: {source}. Other crypto_future data sources: {others}. "
            "Native CCXT history may be available where the venue lists the exact contract and supplies the required data. "
            "With automatic public routing, exchange_id selects the venue; explicit crypto_future provider routes take precedence. "
            "Preserve contract and settlement currency.\n"
            f"{self.MARKER} {json.dumps(payload, sort_keys=True)}"
        )


@dataclass(frozen=True)
class ProviderSpec:
    provider: str
    ccxt_exchange_id: str | None = None
    raw: str | None = None


def _normalize_token(value: str) -> str:
    return re.sub(r"[\s_\-]+", "", (value or "").strip().lower())


def _normalize_asset_type(value: Any) -> str:
    raw = str(value or "").strip().lower()
    if "." in raw:
        raw = raw.split(".")[-1]
    return raw


def _resolve_crypto_future_spot_proxy(asset: Asset, quote_asset: Asset) -> tuple[Asset, Asset, str | None]:
    """Resolve crypto futures/perps to spot crypto history for backtesting."""
    if _normalize_asset_type(getattr(asset, "asset_type", "")) != "crypto_future":
        return asset, quote_asset, None

    symbol = str(getattr(asset, "symbol", "") or "").strip().upper()
    explicit_quote = str(getattr(quote_asset, "symbol", "") or "").strip().upper()
    base_symbol = symbol
    quote_symbol = explicit_quote or "USD"

    pair_parts = [part for part in re.split(r"[/:\-]", symbol) if part]
    if len(pair_parts) >= 2:
        base_symbol = pair_parts[0]
        quote_symbol = pair_parts[1]
    else:
        for suffix in ("USDT", "USD"):
            if symbol.endswith(suffix) and len(symbol) > len(suffix):
                base_symbol = symbol[: -len(suffix)]
                quote_symbol = suffix
                break

    proxy_quote_symbol = quote_symbol
    proxy_quote_type = Asset.AssetType.FOREX if proxy_quote_symbol == "USD" else Asset.AssetType.CRYPTO
    proxy_asset = Asset(base_symbol, asset_type=Asset.AssetType.CRYPTO)
    proxy_quote = Asset(proxy_quote_symbol, asset_type=proxy_quote_type)

    proxy_label = (
        f"Using {proxy_asset.symbol}/{proxy_quote.symbol} spot proxy for "
        f"{asset.symbol} crypto-futures backtest"
    )
    proxy_label += "."
    return proxy_asset, proxy_quote, proxy_label


def _ibkr_include_after_hours(asset_type: str, timestep_unit: str) -> bool:
    """Return IBKR outsideRth policy for routed backtests.

    For stock/index daily bars we explicitly use regular-session bars (outsideRth=false)
    to match ThetaData/Yahoo daily close semantics and avoid after-hours-driven signal drift.
    """
    return not (asset_type in {"stock", "index"} and timestep_unit == "day")


def _ccxt_exchange_id_from_token(token: str) -> str | None:
    """Resolve a user token to a CCXT exchange id (case/sep-insensitive).

    This is intentionally lazy (imports ccxt only when needed) and does not perform any network I/O.
    """
    token_norm = _normalize_token(token)
    if not token_norm:
        return None
    try:
        import ccxt  # type: ignore
    except Exception:
        return None

    exchange_by_norm = {_normalize_token(e): e for e in getattr(ccxt, "exchanges", []) or []}
    return exchange_by_norm.get(token_norm)


def _infer_default_ccxt_exchange_id() -> str:
    """Infer a CCXT exchange id from existing environment/credentials.

    This avoids introducing a new env var just for routing. When nothing is configured,
    use Coinbase's public market-data API as the default crypto backtesting source.
    """
    env_hint = (os.environ.get("DATA_SOURCE") or os.environ.get("TRADING_BROKER") or "").strip()
    if env_hint:
        resolved = _ccxt_exchange_id_from_token(env_hint)
        if resolved:
            return resolved

    if (COINBASE_CONFIG.get("apiKey") or "").strip():
        return "coinbase"
    if (KRAKEN_CONFIG.get("apiKey") or "").strip():
        return "kraken"
    return "coinbase"


def _align_timestamp_to_index_tz(ts_value: datetime, ref_index_ts: pd.Timestamp) -> pd.Timestamp:
    """Return a comparable timestamp aligned to the timezone mode of `ref_index_ts`."""
    ts = pd.Timestamp(ts_value)
    ref = pd.Timestamp(ref_index_ts)
    if ref.tzinfo is not None:
        ts = safe_tz_localize(ts, ref.tzinfo)
    elif ts.tzinfo is not None:
        ts = ts.tz_localize(None)
    return ts


def _is_day_like_timestep(value: str) -> bool:
    """Return True when a timestep string represents daily cadence.

    Accepts aliases like `day`, `1d`, `1day`, and normalized quantities returned by
    `parse_timestep_qty_and_unit`.
    """
    raw = str(value or "").strip().lower()
    if not raw:
        return False
    try:
        _qty, unit = parse_timestep_qty_and_unit(raw)
        return str(unit).strip().lower() == "day"
    except Exception:
        return raw in {"day", "1d", "1day", "d"}


class _RoutingAdapter:
    provider_key: str

    def __init__(self, router: "RoutedBacktestingPandas"):
        self._router = router

    def _sync_futures_contract_metadata(
        self, asset: Any, source_asset: Any = None, *, quote: Any = None, exchange: Any = None
    ) -> None:
        sync_fn = getattr(self._router, "_sync_futures_contract_metadata", None)
        if callable(sync_fn):
            try:
                sync_fn(asset, source_asset, quote=quote, exchange=exchange)
            except TypeError:
                sync_fn(asset, source_asset)

    def _has_explicit_futures_multiplier(self, asset: Any) -> bool:
        check_fn = getattr(self._router, "_has_explicit_futures_multiplier", None)
        if callable(check_fn):
            return bool(check_fn(asset))
        return PandasData._has_explicit_futures_multiplier(asset)

    def _has_explicit_futures_min_tick(self, asset: Any) -> bool:
        check_fn = getattr(self._router, "_has_explicit_futures_min_tick", None)
        if callable(check_fn):
            return bool(check_fn(asset))
        return PandasData._has_explicit_futures_min_tick(asset)

    def _resolve_authoritative_futures_storage_asset(
        self,
        asset: Any,
        *,
        existing_asset: Any = None,
        frame: pd.DataFrame | None = None,
        caller_had_explicit_mult: bool = False,
        caller_had_explicit_tick: bool = False,
        quote: Any = None,
        exchange: Any = None,
    ) -> Any:
        resolve_fn = getattr(self._router, "_resolve_authoritative_futures_storage_asset", None)
        if callable(resolve_fn):
            try:
                return resolve_fn(
                    asset,
                    existing_asset=existing_asset,
                    frame=frame,
                    caller_had_explicit_mult=caller_had_explicit_mult,
                    caller_had_explicit_tick=caller_had_explicit_tick,
                    quote=quote,
                    exchange=exchange,
                )
            except TypeError:
                return resolve_fn(
                    asset,
                    existing_asset=existing_asset,
                    frame=frame,
                    caller_had_explicit_mult=caller_had_explicit_mult,
                    caller_had_explicit_tick=caller_had_explicit_tick,
                )
        return asset

    def update_pandas_data(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        length: int,
        timestep: str,
        start_dt: datetime | None,
        require_quote_data: bool,
        require_ohlc_data: bool,
        snapshot_only: bool,
        provider_spec: ProviderSpec,
    ):
        raise NotImplementedError


class _ThetaDataRoutingAdapter(_RoutingAdapter):
    provider_key = "thetadata"

    def update_pandas_data(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        length: int,
        timestep: str,
        start_dt: datetime | None,
        require_quote_data: bool,
        require_ohlc_data: bool,
        snapshot_only: bool,
        provider_spec: ProviderSpec,
    ):
        if snapshot_only:
            return None
        return ThetaDataBacktestingPandas._update_pandas_data(
            self._router,
            asset,
            quote_asset,
            length,
            timestep,
            start_dt=start_dt,
            require_quote_data=require_quote_data,
            require_ohlc_data=require_ohlc_data,
            snapshot_only=snapshot_only,
        )


class _DataFrameRoutingAdapter(_RoutingAdapter):
    """Base adapter for providers that return a pandas DataFrame and share the router data store."""

    _default_start_buffer = timedelta(days=5)
    # Crypto futures read spot history unless the provider serves real perpetual candles.
    uses_spot_proxy = True

    def __init__(self, router: "RoutedBacktestingPandas"):
        super().__init__(router)
        self._fully_loaded_series: set[Any] = set()
        # Verified disjoint [start, end] intervals already prefetched per canonical series key
        # so sparse series (whose first/last trade sits inside a prefetched window) do not
        # re-trigger full-window provider/cache downloads on quiet gaps, while disjoint
        # intervals never merge across an unrequested intervening gap.
        self._prefetch_window_by_series: dict[Any, tuple[tuple[pd.Timestamp, pd.Timestamp], ...]] = {}
        # Canonical keys whose full-window prefetch returned empty. Without this, strategies that
        # request a timestep the cache has no data for (e.g., TQQQ minute when only daily is
        # available) re-call get_price_data on every iteration — burning tens of thousands of
        # redundant parquet reads. See `update_pandas_data` early-exit below.
        self._empty_prefetch_series: set[Any] = set()

    def _record_prefetch_window(
        self, canonical_key: Any, start_dt: datetime, end_dt: datetime
    ) -> tuple[tuple[pd.Timestamp, pd.Timestamp], ...] | None:
        try:
            start_ts = pd.Timestamp(start_dt)
            end_ts = pd.Timestamp(end_dt)
            if pd.isna(start_ts) or pd.isna(end_ts):
                return None
            if start_ts.tzinfo is None:
                start_ts = LUMIBOT_DEFAULT_PYTZ.localize(start_ts.to_pydatetime())
                start_ts = pd.Timestamp(start_ts)
            else:
                start_ts = start_ts.tz_convert(LUMIBOT_DEFAULT_PYTZ)
            if end_ts.tzinfo is None:
                end_ts = LUMIBOT_DEFAULT_PYTZ.localize(end_ts.to_pydatetime())
                end_ts = pd.Timestamp(end_ts)
            else:
                end_ts = end_ts.tz_convert(LUMIBOT_DEFAULT_PYTZ)
            if start_ts > end_ts:
                return None
            existing = list(self._prefetch_window_by_series.get(canonical_key) or ())
            existing.append((start_ts, end_ts))
            existing.sort(key=lambda iv: (iv[0], iv[1]))
            merged: list[tuple[pd.Timestamp, pd.Timestamp]] = []
            for iv_start, iv_end in existing:
                if merged and iv_start <= merged[-1][1]:
                    merged[-1] = (merged[-1][0], max(merged[-1][1], iv_end))
                else:
                    merged.append((iv_start, iv_end))
            windows = tuple(merged)
            self._prefetch_window_by_series[canonical_key] = windows
            return windows
        except Exception:
            return None

    def _prefetch_window_covers(self, canonical_key: Any, start_dt: datetime, end_dt: datetime) -> bool:
        windows = self._prefetch_window_by_series.get(canonical_key)
        if not windows:
            return False
        for pf_start, pf_end in windows:
            try:
                start_cmp = _align_timestamp_to_index_tz(start_dt, pf_start)
                end_cmp = _align_timestamp_to_index_tz(end_dt, pf_end)
                if start_cmp >= pf_start and end_cmp <= pf_end:
                    return True
            except Exception:
                continue
        return False

    def _start_buffer(self, asset: Asset, provider_spec: ProviderSpec) -> timedelta:
        return self._default_start_buffer

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        raise NotImplementedError

    def _normalize_fetched_index(self, df: pd.DataFrame, timestep: str | None = None) -> pd.DataFrame:
        if isinstance(df.index, pd.DatetimeIndex):
            if df.index.tz is None:
                df.index = df.index.tz_localize("UTC")
            # Data records a midnight daily index's source calendar before
            # converting its storage timezone. Preserve that input provenance;
            # otherwise UTC session labels become the prior evening locally.
            daily_labels = timestep == "day" and (df.index == df.index.normalize()).all()
            if not daily_labels:
                df.index = df.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
            df = df.sort_index()
        return df

    @staticmethod
    def _merge_fetched_frame(existing_df: pd.DataFrame | None, df: pd.DataFrame) -> pd.DataFrame:
        if not isinstance(existing_df, pd.DataFrame) or existing_df.empty:
            return df
        # Stored bars use the default timezone. Restore the fetched index's
        # timezone before merging so daily calendar labels survive refresh
        # and concatenation keeps a DatetimeIndex instead of mixed objects.
        previous = existing_df
        if isinstance(previous.index, pd.DatetimeIndex) and isinstance(df.index, pd.DatetimeIndex):
            previous = previous.copy()
            previous.index = previous.index.tz_convert(df.index.tz)
        merged = pd.concat([previous, df], axis=0).sort_index()
        return merged[~merged.index.duplicated(keep="last")]

    def update_pandas_data(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        length: int,
        timestep: str,
        start_dt: datetime | None,
        require_quote_data: bool,
        require_ohlc_data: bool,
        snapshot_only: bool,
        provider_spec: ProviderSpec,
    ):
        if snapshot_only:
            return None

        original_asset = asset
        original_quote_asset = quote_asset
        if self.uses_spot_proxy:
            fetch_asset, fetch_quote_asset, proxy_label = _resolve_crypto_future_spot_proxy(asset, quote_asset)
            if proxy_label:
                logger.info(proxy_label)
        else:
            fetch_asset, fetch_quote_asset = asset, quote_asset

        end_dt = start_dt if isinstance(start_dt, datetime) else self._router.get_datetime()
        ts = timestep or self._router.get_timestep()

        start_datetime, ts_unit = self._router.get_start_datetime_and_ts_unit(
            length,
            ts,
            start_dt=end_dt,
            start_buffer=self._start_buffer(fetch_asset, provider_spec),
        )

        if ts_unit == "day":
            try:
                self._router._effective_day_mode = True
            except Exception:
                pass

        canonical_key, legacy_key = self._router._build_dataset_keys(original_asset, original_quote_asset, ts_unit)
        if canonical_key in self._empty_prefetch_series:
            self._sync_futures_contract_metadata(original_asset, quote=original_quote_asset)
            return None

        existing = self._router._data_store.get(canonical_key)
        existing_df = getattr(existing, "df", None) if existing is not None else None
        caller_had_explicit_mult = self._has_explicit_futures_multiplier(original_asset)
        caller_had_explicit_tick = self._has_explicit_futures_min_tick(original_asset)

        if existing_df is not None and isinstance(existing_df, pd.DataFrame) and not existing_df.empty:
            try:
                existing_start = existing_df.index.min()
                existing_end = existing_df.index.max()
                if existing_start is not None and existing_end is not None:
                    start_cmp = _align_timestamp_to_index_tz(start_datetime, existing_start)
                    end_cmp = _align_timestamp_to_index_tz(end_dt, existing_end)
                    if start_cmp >= existing_start and end_cmp <= existing_end:
                        self._sync_futures_contract_metadata(
                            original_asset, getattr(existing, "asset", None), quote=original_quote_asset
                        )
                        return None
            except Exception:
                pass
            if canonical_key in self._fully_loaded_series and self._prefetch_window_covers(
                canonical_key, start_datetime, end_dt
            ):
                self._sync_futures_contract_metadata(
                    original_asset, getattr(existing, "asset", None), quote=original_quote_asset
                )
                return None

        if canonical_key in self._fully_loaded_series and canonical_key in self._router._data_store:
            logger.debug(
                "Routed data for %s/%s timestep=%s was marked loaded but does not cover %s -> %s; refreshing.",
                getattr(original_asset, "symbol", original_asset),
                getattr(original_quote_asset, "symbol", original_quote_asset),
                ts,
                start_datetime,
                end_dt,
            )

        df = self._fetch_df(
            asset=fetch_asset,
            quote_asset=fetch_quote_asset,
            ts_unit=ts_unit,
            start_datetime=start_datetime,
            end_dt=end_dt,
            length=length,
            canonical_key=canonical_key,
            provider_spec=provider_spec,
            require_quote_data=require_quote_data,
            require_ohlc_data=require_ohlc_data,
        )

        if df is None or df.empty:
            return None

        df = self._normalize_fetched_index(df, ts_unit)

        merged = self._merge_fetched_frame(existing_df, df)

        # pandas deep-copies attrs on every slice; share the metadata instead.
        share_frame_attrs(merged)
        storage_asset = self._resolve_authoritative_futures_storage_asset(
            original_asset,
            existing_asset=getattr(existing, "asset", None) if existing is not None else None,
            frame=df,
            caller_had_explicit_mult=caller_had_explicit_mult,
            caller_had_explicit_tick=caller_had_explicit_tick,
            quote=original_quote_asset,
        )
        data = Data(storage_asset, merged, timestep=ts_unit, quote=original_quote_asset)
        data.strict_end_check = ts_unit != "day"
        if isinstance(self, _CcxtRoutingAdapter):
            data._native_timestep_quantity = 1  # type: ignore[attr-defined]
            data._native_timestep_unit = ts_unit  # type: ignore[attr-defined]
            pf_window = self._prefetch_window_by_series.get(canonical_key)
            if canonical_key in self._fully_loaded_series and pf_window is not None:
                data._verified_prefetch_window = pf_window  # type: ignore[attr-defined]
        store_canonical_key, store_legacy_key = self._router._build_dataset_keys(
            storage_asset, original_quote_asset, ts_unit
        )
        if store_canonical_key != canonical_key and canonical_key in self._prefetch_window_by_series:
            self._prefetch_window_by_series[store_canonical_key] = self._prefetch_window_by_series[canonical_key]
        self._router._data_store.pop(store_canonical_key, None)
        self._router._data_store[store_canonical_key] = data
        legacy_data = self._router._data_store.get(store_legacy_key)
        if legacy_data is None or legacy_data is existing or getattr(legacy_data, "timestep", None) == ts_unit:
            self._router._data_store.pop(store_legacy_key, None)
            self._router._data_store[store_legacy_key] = data
        self._router._data_store_revision = getattr(self._router, "_data_store_revision", 0) + 1
        try:
            self._router._find_asset_in_data_store_cache.clear()
        except Exception:
            pass
        return None


class _IbkrRoutingAdapter(_DataFrameRoutingAdapter):
    provider_key = "ibkr"
    _default_start_buffer = timedelta(0)

    def __init__(self, router):
        super().__init__(router)
        # A backtest has one data availability snapshot. Letting wall time move
        # this boundary turns every simulated minute into a fresh tail download.
        self._history_as_of = ibkr_helper._ibkr_history_now_utc()
        self._prefetch_start_by_series: dict[Any, datetime] = {}
        self._verified_fast_cover: dict[Any, tuple[int, datetime, Optional[datetime]]] = {}
        self._equity_basis_snapshots: dict[str, EquityBasisSnapshot] = {}
        self._delayed_tail_clamp_logged: bool = False

    def _end_at_feed_cutoff(self, asset=None, timestep=None):
        """Stop the run where the delayed feed ends, instead of failing its last decisions.

        Intraday IBKR history for stocks, indexes and futures is 20 minutes delayed and frozen
        at ``_history_as_of``. A backtest whose window ends at (or near) the current minute
        would otherwise make its final decisions after the feed cutoff, and each would be
        recorded as required history unavailable ("asked for 1, got 0"), failing a run whose
        data was complete up to the cutoff. Daily bars, forex and crypto have no such delay,
        so a fetch for them never moves the end.
        """
        if not ibkr_helper.history_feed_is_delayed(getattr(asset, "asset_type", ""), timestep):
            return
        router = self._router
        if getattr(router, "feed_cutoff_end", None) is not None:
            return
        end = getattr(router, "datetime_end", None)
        if end is None:
            return
        cutoff = ibkr_helper._to_utc(self._history_as_of) - ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY
        if ibkr_helper._to_utc(end) <= cutoff:
            return
        # Align the run end to a completed minute boundary strictly before the forming
        # cutoff minute so final-tick lookups never carry sub-minute residue into an
        # unpublished bar.
        safe_end = cutoff.replace(second=0, microsecond=0) - timedelta(minutes=1)
        router.feed_cutoff_end = cutoff
        router._feed_safe_end = safe_end
        start = getattr(router, "datetime_start", None)
        if start is not None and safe_end <= ibkr_helper._to_utc(start):
            router.datetime_end = start
            if asset is not None:
                from lumibot.tools.ibkr_history_health import record_required_data_issue

                record_required_data_issue(
                    asset=asset,
                    timestep=str(timestep or "minute"),
                    when=start,
                    reason="delayed_history_window_unavailable",
                    recovery_cause="data_not_yet_available",
                    retryable=True,
                )
            logger.warning(
                "Backtest window %s to %s falls inside IBKR's %s delayed feed cutoff (%s); "
                "stopping at start instead of inverting bounds.",
                start,
                end,
                ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY,
                safe_end,
            )
            return
        router.datetime_end = safe_end.astimezone(end.tzinfo) if end.tzinfo else safe_end
        logger.warning(
            "Backtest end moved from %s to %s: the IBKR data feed is %s delayed, so later bars "
            "do not exist yet.", end, router.datetime_end, ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY,
        )

    @staticmethod
    def _min_utc_datetime(first: datetime | None, second: datetime | None) -> datetime | None:
        if first is None:
            return second
        if second is None:
            return first
        try:
            return first if ibkr_helper._to_utc(first) <= ibkr_helper._to_utc(second) else second
        except Exception:
            return first

    def _delayed_prefetch_base_end(
        self,
        asset: Asset | None,
        dataset_key: str,
        fallback_end: datetime | None,
    ) -> datetime | None:
        """Return the fixed delayed-feed safe endpoint for eligible intraday prefetches."""
        if fallback_end is None:
            return None
        router = self._router
        if getattr(router, "feed_cutoff_end", None) is None:
            return fallback_end
        fixed_safe = getattr(router, "_feed_safe_end", None)
        if fixed_safe is None:
            return fallback_end
        if asset is not None and not ibkr_helper.history_feed_is_delayed(
            getattr(asset, "asset_type", ""), dataset_key
        ):
            return fallback_end
        try:
            _, seconds, component = ibkr_helper._timestep_to_ibkr_bar(str(dataset_key or "minute"))
        except Exception:
            return fallback_end
        if str(component).endswith("day") or seconds >= 86400:
            return fallback_end
        try:
            fixed_utc = ibkr_helper._to_utc(fixed_safe)
            start = getattr(router, "datetime_start", None)
            if start is not None and fixed_utc <= ibkr_helper._to_utc(start):
                return fallback_end
        except Exception:
            return fallback_end
        return fixed_utc.astimezone(fallback_end.tzinfo) if fallback_end.tzinfo else fixed_utc

    def _clamp_end_to_delayed_tail(
        self,
        df: pd.DataFrame | None,
        dataset_key: str,
        *,
        asset: Asset | None = None,
        requested_end: datetime | None = None,
        contract_bound: datetime | None = None,
    ) -> bool:
        """Clamp ``router.datetime_end`` to the latest published bar at the live delayed-feed edge.

        Only applies when ``feed_cutoff_end`` is set and the fetched frame ends within a narrow
        tail tolerance (``max(10 min, 2 * bar_step)``) of the fixed feed safe endpoint. Larger gaps
        are left untouched so genuine historical outages still fail loudly.
        """
        router = self._router
        if getattr(router, "feed_cutoff_end", None) is None:
            return False
        if df is None or df.empty:
            return False
        if asset is not None and not ibkr_helper.history_feed_is_delayed(
            getattr(asset, "asset_type", ""), dataset_key
        ):
            return False
        end = getattr(router, "datetime_end", None)
        if end is None:
            return False
        try:
            _, seconds, component = ibkr_helper._timestep_to_ibkr_bar(str(dataset_key or "minute"))
        except Exception:
            return False
        if str(component).endswith("day") or seconds >= 86400:
            return False
        bar_step = timedelta(seconds=max(int(seconds), 60))
        fixed_ref = getattr(router, "_feed_safe_end", None)
        if fixed_ref is None:
            fixed_ref = ibkr_helper._to_utc(router.feed_cutoff_end)
        else:
            fixed_ref = ibkr_helper._to_utc(fixed_ref)
        if contract_bound is not None:
            try:
                if ibkr_helper._to_utc(contract_bound) < fixed_ref:
                    # Expiry- or roll-bounded contracts intentionally end before the fixed feed endpoint.
                    return False
            except Exception:
                pass
        elif requested_end is not None:
            try:
                if ibkr_helper._to_utc(requested_end) < ibkr_helper._to_utc(end):
                    # Expiry- or roll-bounded prefetches intentionally end before router.datetime_end.
                    return False
            except Exception:
                pass
        try:
            raw_max = df.index.max()
            if pd.isna(raw_max):
                return False
            last_bar_utc = ibkr_helper._to_utc(pd.Timestamp(raw_max).to_pydatetime())
            end_utc = ibkr_helper._to_utc(end)
        except Exception:
            return False
        if last_bar_utc >= end_utc:
            return False
        tolerance = max(timedelta(minutes=10), bar_step * 2)
        if (fixed_ref - last_bar_utc) > tolerance:
            return False
        start = getattr(router, "datetime_start", None)
        if start is not None:
            try:
                if last_bar_utc < ibkr_helper._to_utc(start):
                    return False
            except Exception:
                pass
        new_end = last_bar_utc.astimezone(end.tzinfo) if end.tzinfo else last_bar_utc
        router.datetime_end = new_end
        if not self._delayed_tail_clamp_logged:
            self._delayed_tail_clamp_logged = True
            logger.warning(
                "Backtest end clamped from %s to %s to match the latest published delayed IBKR %s bar.",
                end,
                new_end,
                dataset_key,
            )
        else:
            logger.debug(
                "Backtest end further clamped from %s to %s to match delayed IBKR %s bar.",
                end,
                new_end,
                dataset_key,
            )
        return True

    def _get_price_data(self, **kwargs):
        self._end_at_feed_cutoff(kwargs.get("asset"), kwargs.get("timestep"))
        asset = kwargs["asset"]
        stock_symbol = (str(asset.symbol).strip().upper()
                        if _normalize_asset_type(asset.asset_type) == "stock" else None)
        frozen_basis = self._equity_basis_snapshots.get(stock_symbol) if stock_symbol else None
        basis_kwargs = {"equity_basis": frozen_basis} if frozen_basis is not None else {}
        df = ibkr_helper.get_price_data(history_as_of=self._history_as_of, **basis_kwargs, **kwargs)
        if stock_symbol and df is not None and not df.empty:
            # Validate every returned ledger, including later cadences. A frozen
            # price basis must not disguise a corrupt provider ledger.
            returned_basis = equity_basis_from_frame(df)
            frozen_basis = frozen_basis or returned_basis
            if frozen_basis is not None:
                expected = pd.DataFrame({"_ibkr_split_basis": [frozen_basis.split_fingerprint]})
                assert_same_basis(expected, df)
                self._equity_basis_snapshots[stock_symbol] = frozen_basis
        return df

    @staticmethod
    def _normalize_timestep_key(timestep: str) -> str:
        """Normalize a user-facing timestep into a stable IBKR series key.

        Mirrors InteractiveBrokersRESTBacktesting normalization so router and IBKR-only backtests
        share cache keys and can leverage native multi-minute datasets (e.g., "60m" -> "60minute").
        """
        qty, unit = parse_timestep_qty_and_unit(timestep)
        qty = int(qty)
        unit = str(unit)
        return unit if qty == 1 else f"{qty}{unit}"

    def update_pandas_data(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        length: int,
        timestep: str,
        start_dt: datetime | None,
        require_quote_data: bool,
        require_ohlc_data: bool,
        snapshot_only: bool,
        provider_spec: ProviderSpec,
        exchange: str | None = None,
    ):
        """IBKR routing adapter with native multi-minute support.

        Key differences vs the generic DataFrame adapter:
        - Preserve the full timestep multiplier in the dataset key ("60m" -> "60minute") so it
          doesn't collide with "minute".
        - Pass the normalized key through to `self._get_price_data()` so IBKR can return
          native bars at that cadence (avoids per-iteration resampling).
        - Store `Data` under the normalized key and annotate `_native_timestep_*` so `Data.get_bars()`
          can fast-path slices without resampling.
        """
        if snapshot_only:
            return None

        original_asset = asset
        original_quote_asset = quote_asset
        eff_exchange = str(exchange).strip().upper() if exchange else None
        fetch_asset, fetch_quote_asset, proxy_label = _resolve_crypto_future_spot_proxy(asset, quote_asset)
        if proxy_label:
            logger.info(proxy_label)

        end_dt = start_dt if isinstance(start_dt, datetime) else self._router.get_datetime()
        ts = timestep or self._router.get_timestep()

        dataset_key = self._normalize_timestep_key(ts)
        if eff_exchange is not None:
            try:
                canonical_key, legacy_key = self._router._build_dataset_keys(
                    original_asset, original_quote_asset, dataset_key, exchange=eff_exchange
                )
            except TypeError:
                canonical_key, legacy_key = self._router._build_dataset_keys(
                    original_asset, original_quote_asset, dataset_key
                )
        else:
            canonical_key, legacy_key = self._router._build_dataset_keys(
                original_asset, original_quote_asset, dataset_key
            )
        # PERF: intraday futures/stock strategies call update_pandas_data() multiple times per bar.
        # Once a series is verified for `(length, verified_start_end, covered_end)`, any subsequent bar
        # with `length <= verified_len` and `verified_start <= end_dt <= covered_end` is mathematically
        # covered without re-running futures/equity session calendar walks (9.15s -> 0.02s on 2w MES).
        fast_cover = self._verified_fast_cover.get(canonical_key)
        if fast_cover is not None and canonical_key in self._router._data_store:
            verified_len, verified_start, covered_end = fast_cover
            if int(length) <= verified_len and end_dt >= verified_start and (
                covered_end is None or end_dt <= covered_end
            ):
                cached_data = self._router._data_store.get(canonical_key)
                self._sync_futures_contract_metadata(
                    original_asset,
                    getattr(cached_data, "asset", None) if cached_data is not None else None,
                    quote=original_quote_asset,
                    exchange=eff_exchange,
                )
                return None

        start_datetime, ts_unit = self._router.get_start_datetime_and_ts_unit(
            length,
            ts,
            start_dt=end_dt,
            start_buffer=self._start_buffer(fetch_asset, provider_spec),
        )

        if ts_unit == "day":
            try:
                self._router._effective_day_mode = True
            except Exception:
                pass

        qty, unit = parse_timestep_qty_and_unit(dataset_key)
        qty = int(qty)
        unit = str(unit)

        # Move the run end to the delayed feed cutoff before any prefetch reads it, so the
        # first full-window request does not ask past the cutoff either.
        self._end_at_feed_cutoff(fetch_asset, dataset_key)

        asset_type = _normalize_asset_type(getattr(fetch_asset, "asset_type", ""))
        include_after_hours = _ibkr_include_after_hours(asset_type, unit)
        futures_counted_start = None
        if asset_type in {"stock", "index"} and unit in {"day", "minute", "hour"}:
            session_start = ibkr_helper._equity_history_start_for_bars(
                end_dt, length, dataset_key, include_after_hours=include_after_hours and asset_type == "stock",
            )
            session_start = session_start.astimezone(start_datetime.tzinfo)
            # Daily session counting is exact. Keeping the generic calendar-day
            # padding makes complete SMA history look incomplete and reload it.
            start_datetime = session_start if unit == "day" else min(start_datetime, session_start)
        elif asset_type in {"future", "cont_future"} and unit == "day":
            start_datetime -= timedelta(days=5)
        elif asset_type in {"future", "cont_future"} and unit in {"minute", "hour"}:
            # Count trading bars back through maintenance hours, weekends and
            # holidays; a wall-clock window comes back short across any of them.
            session_start = ibkr_helper._futures_history_start_for_bars(end_dt, length, dataset_key)
            futures_counted_start = min(start_datetime, ibkr_helper._futures_history_start_for_bars(
                end_dt, length, dataset_key, holiday_sessions=False).astimezone(start_datetime.tzinfo))
            start_datetime = min(start_datetime, session_start.astimezone(start_datetime.tzinfo))

        if canonical_key in self._fully_loaded_series and canonical_key in self._router._data_store:
            loaded_start = self._prefetch_start_by_series.get(canonical_key)
            if loaded_start is not None:
                try:
                    req_ts = pd.Timestamp(start_datetime)
                    loaded_ts = pd.Timestamp(loaded_start)
                    if req_ts.tzinfo is not None and loaded_ts.tzinfo is not None:
                        req_ts = req_ts.tz_convert("UTC")
                        loaded_ts = loaded_ts.tz_convert("UTC")
                    covered_by_prefetch = req_ts >= loaded_ts
                except Exception:
                    covered_by_prefetch = False
                if covered_by_prefetch:
                    cached_data = self._router._data_store.get(canonical_key)
                    self._sync_futures_contract_metadata(
                        original_asset,
                        getattr(cached_data, "asset", None) if cached_data is not None else None,
                        quote=original_quote_asset,
                        exchange=eff_exchange,
                    )
                    prev = self._verified_fast_cover.get(canonical_key)
                    if prev is None or int(length) > prev[0]:
                        self._verified_fast_cover[canonical_key] = (int(length), end_dt, None)
                    elif end_dt < prev[1]:
                        self._verified_fast_cover[canonical_key] = (prev[0], end_dt, None)
                    return None
            # Complete simulation coverage is not complete coverage of a later,
            # longer indicator lookback. Extend once, then reuse that window.
            self._fully_loaded_series.discard(canonical_key)
            self._verified_fast_cover.pop(canonical_key, None)
        if canonical_key in self._empty_prefetch_series:
            self._sync_futures_contract_metadata(
                original_asset, quote=original_quote_asset, exchange=eff_exchange
            )
            return None
        existing = self._router._data_store.get(canonical_key)
        existing_df = getattr(existing, "df", None) if existing is not None else None
        caller_had_explicit_mult = self._has_explicit_futures_multiplier(original_asset)
        caller_had_explicit_tick = self._has_explicit_futures_min_tick(original_asset)

        if existing_df is not None and isinstance(existing_df, pd.DataFrame) and not existing_df.empty:
            try:
                existing_start = existing_df.index.min()
                existing_end = existing_df.index.max()
                if existing_start is not None and existing_end is not None:
                    start_cmp = _align_timestamp_to_index_tz(start_datetime, existing_start)
                    end_cmp = _align_timestamp_to_index_tz(end_dt, existing_end)
                    if start_cmp >= existing_start and end_cmp <= existing_end:
                        self._sync_futures_contract_metadata(
                            original_asset,
                            getattr(existing, "asset", None),
                            quote=original_quote_asset,
                            exchange=eff_exchange,
                        )
                        # Record fast-cover bounded by existing_end (aligned to end_dt tz) so
                        # subsequent bars within the already-loaded DataFrame skip calendar walks.
                        try:
                            covered_end_dt = existing_end.to_pydatetime()
                            if end_dt.tzinfo is not None and covered_end_dt.tzinfo is not None:
                                covered_end_dt = covered_end_dt.astimezone(end_dt.tzinfo)
                            elif end_dt.tzinfo is None and covered_end_dt.tzinfo is not None:
                                covered_end_dt = covered_end_dt.replace(tzinfo=None)
                            prev = self._verified_fast_cover.get(canonical_key)
                            if prev is None or int(length) > prev[0]:
                                self._verified_fast_cover[canonical_key] = (int(length), end_dt, covered_end_dt)
                            elif end_dt < prev[1]:
                                self._verified_fast_cover[canonical_key] = (prev[0], end_dt, covered_end_dt)
                        except Exception:
                            pass
                        return None
            except Exception:
                pass

        asset_type = _normalize_asset_type(getattr(fetch_asset, "asset_type", ""))
        include_after_hours = _ibkr_include_after_hours(asset_type, unit)
        df = None

        # PERF: warm-cache minute strategies can call `get_historical_prices()` tens of thousands of
        # times. In the router data source, IBKR history fetches must be amortized by prefetching
        # the full backtest window once, then slicing in-memory thereafter (same principle as the
        # IBKR-only backtesting data source).
        if asset_type in {"stock", "index"} and unit in {"minute", "hour"} and canonical_key not in self._fully_loaded_series:
            # Perf: routed minute/index strategies (for example SPX intraday options) can call
            # `get_historical_prices()` every loop iteration. Prefetch the full window once, then
            # serve slices from in-memory Data to avoid one downloader roundtrip per minute.
            try:
                # Same five-day buffer as the IBKR-only source: completed bars from earlier
                # sessions across weekends and holidays. The lookback start counts one bar per
                # minute, so a short lookback at the first session open landed in that
                # morning's pre-market, and a thinly traded stock had too few bars there
                # (production: 20 requested, 16 returned at 09:31 on day one).
                prefetch_start = min(start_datetime, self._router.datetime_start) - timedelta(days=5)
            except Exception:
                prefetch_start = start_datetime
            prefetch_end = self._delayed_prefetch_base_end(
                fetch_asset, dataset_key, self._router.datetime_end or end_dt
            )
            df = self._get_price_data(
                asset=fetch_asset,
                quote=fetch_quote_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=eff_exchange,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                self._empty_prefetch_series.add(canonical_key)
                return None
            self._clamp_end_to_delayed_tail(
                df, dataset_key, asset=fetch_asset
            )
            coverage_end = self._min_utc_datetime(prefetch_end, self._router.datetime_end)
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=fetch_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=coverage_end,
            ):
                self._fully_loaded_series.add(canonical_key)
        elif asset_type in {"future", "cont_future"} and unit in {"minute", "hour", "day"} and canonical_key not in self._fully_loaded_series:
            # PERF: IBKR frequently returns empty 1-minute history for CONT_FUTURE requests with
            # source=Trades (across-contract stitching is lossy). The empty fetch still takes ~7s
            # per chunk (the downloader makes multiple IBKR API roundtrips before concluding that
            # no bars exist). For strategies that have already prefetched a coarser non-day cadence
            # (e.g., 15-minute), we can safely skip the minute/hour fetch — `get_quote()` order-fill
            # lookups are the only consumer, and they tolerate a missing frame here (falling back
            # to OHLC-based fills on the already-loaded coarser data).
            if qty == 1 and unit == "minute":
                def _is_coarser_intraday_cadence_key(raw_ts) -> bool:
                    if not isinstance(raw_ts, str):
                        return False
                    ts_norm = raw_ts.strip().lower()
                    if not ts_norm or ts_norm in {"day", "minute", "min", "1minute", "1min", "1m", "second", "sec"}:
                        return False
                    # Only accept genuine intraday cadence keys (never an exchange name like "EUREX").
                    looks_like_cadence = bool(
                        re.fullmatch(
                            r"(?:hour|hours|hr|hrs|\d+\s*(?:m|min|mins|minute|minutes|h|hr|hrs))",
                            ts_norm,
                        )
                    )
                    if not looks_like_cadence:
                        return False
                    try:
                        c_qty, c_unit = parse_timestep_qty_and_unit(ts_norm)
                    except Exception:
                        return False
                    if c_unit == "hour" and int(c_qty) >= 1:
                        return True
                    if c_unit == "minute" and int(c_qty) > 1:
                        return True
                    return False

                def _key_matches_venue_coarser(k) -> bool:
                    if not isinstance(k, tuple) or len(k) < 3:
                        return False
                    if k[0] != original_asset or k[1] != original_quote_asset:
                        return False
                    if not _is_coarser_intraday_cadence_key(k[2]):
                        return False
                    if eff_exchange is not None:
                        return len(k) >= 4 and str(k[3] or "").strip().upper() == eff_exchange
                    if len(k) == 3:
                        return True
                    return len(k) >= 4 and str(k[3] or "").strip().upper() in {"", "AUTO"}

                has_coarser_loaded = any(
                    _key_matches_venue_coarser(key) for key in self._fully_loaded_series
                ) or any(
                    _key_matches_venue_coarser(key) for key in self._router._data_store
                )
                if has_coarser_loaded:
                    self._empty_prefetch_series.add(canonical_key)
                    self._sync_futures_contract_metadata(
                        original_asset, quote=original_quote_asset, exchange=eff_exchange
                    )
                    return None

            from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting

            # Prefetch from the run start, except for a dated contract first used well after
            # it (typically the new contract after a roll): that one starts a week before now.
            # Its earlier bars are never read by this request, and a later, longer lookback
            # misses the fast path above and fetches its own window.
            anchor = self._router.datetime_start
            try:
                if asset_type == "future" and getattr(fetch_asset, "expiration", None) is not None:
                    anchor = max(anchor, end_dt - timedelta(days=7))
            except Exception:
                anchor = self._router.datetime_start
            try:
                prev_open = InteractiveBrokersRESTBacktesting._previous_us_futures_session_open(anchor)
            except Exception:
                prev_open = None

            try:
                if prev_open is not None:
                    prefetch_start = min(start_datetime, prev_open)
                else:
                    prefetch_start = min(start_datetime, anchor - timedelta(days=1))
            except Exception:
                prefetch_start = start_datetime
            # Coverage is judged without the holiday padding: a padded start
            # that lands on a closed holiday has no bars to return.
            coverage_start = prefetch_start
            if unit in {"minute", "hour"} and futures_counted_start is not None:
                try:
                    coverage_start = min(futures_counted_start,
                                         prev_open or (anchor - timedelta(days=1)))
                except Exception:
                    coverage_start = prefetch_start

            # History pages backward from the requested end. A dated contract has no bars
            # after its expiration, so a request ending at the run end loaded nothing and
            # orders on that contract stayed pending. End at the contract's last trading day.
            base_end = self._delayed_prefetch_base_end(
                fetch_asset, dataset_key, self._router.datetime_end or end_dt
            )
            contract_bound = InteractiveBrokersRESTBacktesting._explicit_future_contract_bound(
                fetch_asset,
                base_end.tzinfo if base_end is not None else None,
            )
            prefetch_end = InteractiveBrokersRESTBacktesting._explicit_future_history_end(
                fetch_asset, base_end
            )
            if base_end is not None and prefetch_end is not None:
                try:
                    if ibkr_helper._to_utc(prefetch_end) < ibkr_helper._to_utc(base_end):
                        if contract_bound is None or ibkr_helper._to_utc(prefetch_end) < ibkr_helper._to_utc(contract_bound):
                            contract_bound = prefetch_end
                except Exception:
                    pass
            df = self._get_price_data(
                asset=fetch_asset,
                quote=fetch_quote_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=eff_exchange,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                self._empty_prefetch_series.add(canonical_key)
                return None
            self._clamp_end_to_delayed_tail(
                df, dataset_key, asset=fetch_asset, contract_bound=contract_bound
            )
            coverage_end = self._min_utc_datetime(prefetch_end, self._router.datetime_end)
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=fetch_asset,
                timestep=dataset_key,
                start_dt=coverage_start,
                end_dt=coverage_end,
            ):
                self._fully_loaded_series.add(canonical_key)
        elif (
            asset_type in {"crypto", "forex"}
            and unit in {"minute", "hour"}
            and canonical_key not in self._fully_loaded_series
        ):
            # PERF: If a coarser non-day cadence (e.g., hour or 15minute) is already loaded for
            # this forex pair, skip pulling 43,000+ 1-minute IBKR bars just for fill/quote
            # valuation — `BacktestingBroker` falls back cleanly to the already-loaded coarser bars
            # (cuts 1H Forex backtests from ~68 minutes of IBKR 1-minute paging down to seconds).
            if asset_type == "forex" and qty == 1 and unit == "minute":
                has_coarser_forex_loaded = any(
                    isinstance(key, tuple)
                    and len(key) >= 3
                    and key[0] == original_asset
                    and key[1] == original_quote_asset
                    and isinstance(key[2], str)
                    and key[2] not in {"day", "minute"}
                    for key in self._fully_loaded_series
                ) or any(
                    isinstance(key, tuple)
                    and len(key) >= 3
                    and key[0] == original_asset
                    and key[1] == original_quote_asset
                    and isinstance(key[2], str)
                    and key[2] not in {"day", "minute"}
                    for key in self._router._data_store
                )
                if has_coarser_forex_loaded:
                    self._empty_prefetch_series.add(canonical_key)
                    return None

            # Forex and spot metals trade nearly around the clock like crypto. Without this
            # prefetch they fell through to the per-call fetch below, which ends at the current
            # simulated time, so every iteration asked the downloader for one more bar.
            try:
                prefetch_start = min(start_datetime, self._router.datetime_start)
            except Exception:
                prefetch_start = start_datetime
            prefetch_end = self._router.datetime_end or end_dt
            df = self._get_price_data(
                asset=fetch_asset,
                quote=fetch_quote_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=eff_exchange,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                self._empty_prefetch_series.add(canonical_key)
                return None
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=fetch_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
            ):
                self._fully_loaded_series.add(canonical_key)
        elif asset_type in {"stock", "index"} and unit == "day" and canonical_key not in self._fully_loaded_series:
            # Daily lookback requests are in trading bars, so rely on the provider-agnostic
            # `start_datetime` computed by `get_start_datetime_and_ts_unit()`.
            # Capping prefetch to a short calendar window from backtest start can underfill warmup
            # bars and shift first signals by weeks/months.
            prefetch_start = start_datetime
            prefetch_end = self._router.datetime_end or end_dt
            df = self._get_price_data(
                asset=fetch_asset,
                quote=fetch_quote_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=eff_exchange,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                self._empty_prefetch_series.add(canonical_key)
                return None
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=fetch_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
            ):
                self._fully_loaded_series.add(canonical_key)
        elif asset_type == "crypto" and unit == "day" and canonical_key not in self._fully_loaded_series:
            try:
                lookback_days = max(7, int(length) + 5)
            except Exception:
                lookback_days = 7
            prefetch_start = min(start_datetime, self._router.datetime_start - timedelta(days=lookback_days))
            prefetch_end = self._router.datetime_end or end_dt
            df = self._get_price_data(
                asset=fetch_asset,
                quote=fetch_quote_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=eff_exchange,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                self._empty_prefetch_series.add(canonical_key)
                return None
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=fetch_asset,
                timestep=dataset_key,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
            ):
                self._fully_loaded_series.add(canonical_key)
        else:
            df = self._get_price_data(
                asset=fetch_asset,
                quote=fetch_quote_asset,
                timestep=dataset_key,
                start_dt=start_datetime,
                end_dt=end_dt,
                exchange=eff_exchange,
                include_after_hours=include_after_hours,
            )

        if df is None or df.empty:
            return None

        df = self._normalize_fetched_index(df, unit)

        if existing_df is not None and isinstance(existing_df, pd.DataFrame) and not existing_df.empty:
            assert_same_basis(existing_df, df)
        merged = self._merge_fetched_frame(existing_df, df)

        # `Data` supports base units, but IBKR can return multi-minute datasets. Store them under
        # a separate key (e.g., "60minute") and annotate the instance so `Data.get_bars()` can
        # slice directly without resampling each iteration.
        data_timestep = unit if unit in {"minute", "hour", "day"} else "minute"
        # pandas deep-copies attrs on every slice, so every price lookup would rebuild the
        # action ledger. Share the metadata before Data derives its working frames.
        share_frame_attrs(merged)
        storage_asset = self._resolve_authoritative_futures_storage_asset(
            original_asset,
            existing_asset=getattr(existing, "asset", None) if existing is not None else None,
            frame=df,
            caller_had_explicit_mult=caller_had_explicit_mult,
            caller_had_explicit_tick=caller_had_explicit_tick,
            quote=original_quote_asset,
            exchange=eff_exchange,
        )
        data = Data(storage_asset, merged, timestep=data_timestep, quote=original_quote_asset)
        data.strict_end_check = data_timestep != "day"
        data._native_timestep_quantity = int(qty)  # type: ignore[attr-defined]
        data._native_timestep_unit = unit  # type: ignore[attr-defined]
        try:
            if isinstance(merged.index, pd.DatetimeIndex) and len(merged.index) > 0:
                data.repair_times_and_fill(data.df.index)
        except Exception:
            pass

        earliest_resolvable_start = (
            (getattr(df, "attrs", None) or {}).get("ibkr_cont_future_earliest_resolvable_start")
            or (getattr(existing_df, "attrs", None) or {}).get("ibkr_cont_future_earliest_resolvable_start")
        )
        # Repair may recreate the DataFrame. Check rows outside its fallback,
        # then restore the verified ledger metadata before publishing memory.
        assert_same_basis(merged, data.df)
        if asset_type == "stock":
            frozen_basis = self._equity_basis_snapshots.get(str(fetch_asset.symbol).strip().upper())
            if frozen_basis is not None:
                data.df.attrs["ibkr_equity_basis"] = frozen_basis.to_dict()
        if earliest_resolvable_start:
            data.df.attrs["ibkr_cont_future_earliest_resolvable_start"] = earliest_resolvable_start
        share_frame_attrs(data.df)
        if eff_exchange is not None:
            try:
                store_canonical_key, store_legacy_key = self._router._build_dataset_keys(
                    storage_asset, original_quote_asset, dataset_key, exchange=eff_exchange
                )
            except TypeError:
                store_canonical_key, store_legacy_key = self._router._build_dataset_keys(
                    storage_asset, original_quote_asset, dataset_key
                )
        else:
            store_canonical_key, store_legacy_key = self._router._build_dataset_keys(
                storage_asset, original_quote_asset, dataset_key
            )
        self._router._data_store.pop(store_canonical_key, None)
        self._router._data_store[store_canonical_key] = data
        if store_canonical_key in self._fully_loaded_series:
            self._prefetch_start_by_series[store_canonical_key] = prefetch_start
        # Only expose the (asset, quote) legacy key for true minute data to avoid collisions with
        # multi-minute datasets (which would otherwise satisfy minute requests incorrectly).
        if dataset_key == "minute":
            existing_legacy = self._router._data_store.get(store_legacy_key)
            if existing_legacy is None or existing_legacy is existing:
                self._router._data_store.pop(store_legacy_key, None)
                self._router._data_store[store_legacy_key] = data
        self._router._data_store_revision = getattr(self._router, "_data_store_revision", 0) + 1
        return None

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        asset_type = _normalize_asset_type(getattr(asset, "asset_type", ""))
        include_after_hours = _ibkr_include_after_hours(asset_type, ts_unit)

        # PERF: warm-cache minute strategies can call `get_historical_prices()` tens of thousands of
        # times. In the router data source, IBKR history fetches must be amortized by prefetching
        # the full backtest window once, then slicing in-memory thereafter (same principle as the
        # IBKR-only backtesting data source).

        if (
            asset_type in {"future", "cont_future"}
            and ts_unit in {"minute", "hour", "day"}
            and canonical_key not in self._fully_loaded_series
        ):
            from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting

            try:
                prev_open = InteractiveBrokersRESTBacktesting._previous_us_futures_session_open(self._router.datetime_start)
            except Exception:
                prev_open = None

            try:
                if prev_open is not None:
                    prefetch_start = min(start_datetime, prev_open)
                else:
                    prefetch_start = min(start_datetime, self._router.datetime_start - timedelta(days=1))
            except Exception:
                prefetch_start = start_datetime

            base_end = self._delayed_prefetch_base_end(
                asset, ts_unit, self._router.datetime_end or end_dt
            )
            contract_bound = InteractiveBrokersRESTBacktesting._explicit_future_contract_bound(
                asset,
                base_end.tzinfo if base_end is not None else None,
            )
            prefetch_end = InteractiveBrokersRESTBacktesting._explicit_future_history_end(
                asset, base_end
            )
            if base_end is not None and prefetch_end is not None:
                try:
                    if ibkr_helper._to_utc(prefetch_end) < ibkr_helper._to_utc(base_end):
                        if contract_bound is None or ibkr_helper._to_utc(prefetch_end) < ibkr_helper._to_utc(contract_bound):
                            contract_bound = prefetch_end
                except Exception:
                    pass

            df = self._get_price_data(
                asset=asset,
                quote=quote_asset,
                timestep=ts_unit,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=None,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                return None
            self._clamp_end_to_delayed_tail(
                df, ts_unit, asset=asset, contract_bound=contract_bound
            )
            coverage_end = self._min_utc_datetime(prefetch_end, self._router.datetime_end)
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=asset,
                timestep=ts_unit,
                start_dt=prefetch_start,
                end_dt=coverage_end,
            ):
                self._fully_loaded_series.add(canonical_key)
            return df

        if asset_type == "crypto" and ts_unit in {"minute", "hour"} and canonical_key not in self._fully_loaded_series:
            try:
                prefetch_start = min(start_datetime, self._router.datetime_start)
            except Exception:
                prefetch_start = start_datetime
            prefetch_end = self._router.datetime_end or end_dt

            df = self._get_price_data(
                asset=asset,
                quote=quote_asset,
                timestep=ts_unit,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=None,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                return None
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=asset,
                timestep=ts_unit,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
            ):
                self._fully_loaded_series.add(canonical_key)
            return df

        if asset_type == "crypto" and ts_unit == "day" and canonical_key not in self._fully_loaded_series:
            try:
                lookback_days = max(7, int(length) + 5)
            except Exception:
                lookback_days = 7
            prefetch_start = min(start_datetime, self._router.datetime_start - timedelta(days=lookback_days))
            prefetch_end = self._router.datetime_end or end_dt

            df = self._get_price_data(
                asset=asset,
                quote=quote_asset,
                timestep=ts_unit,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
                exchange=None,
                include_after_hours=include_after_hours,
            )
            if df is None or df.empty:
                return None
            if ibkr_helper.frame_covers_requested_window(
                df,
                asset=asset,
                timestep=ts_unit,
                start_dt=prefetch_start,
                end_dt=prefetch_end,
            ):
                self._fully_loaded_series.add(canonical_key)
            return df

        return self._get_price_data(
            asset=asset,
            quote=quote_asset,
            timestep=ts_unit,
            start_dt=start_datetime,
            end_dt=end_dt,
            exchange=None,
            include_after_hours=include_after_hours,
        )


class _PolygonRoutingAdapter(_DataFrameRoutingAdapter):
    provider_key = "polygon"

    def get_chains(self, asset: Asset, quote: Asset = None, exchange: str = None):
        """Option chain for ``asset`` from Polygon as of the router's simulated date."""
        polygon_key = (os.environ.get("POLYGON_API_KEY") or POLYGON_API_KEY or "").strip()
        if not polygon_key:
            raise RoutingProviderError("Routing selected Polygon for options but POLYGON_API_KEY is not configured.")
        return polygon_helper.get_chains_cached(
            api_key=polygon_key,
            asset=asset,
            quote=quote,
            exchange=exchange,
            current_date=self._router.get_datetime().date(),
        )

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        polygon_key = (os.environ.get("POLYGON_API_KEY") or POLYGON_API_KEY or "").strip()
        if not polygon_key:
            raise RoutingProviderError("Routing selected Polygon but POLYGON_API_KEY is not configured.")

        ts_lower = str(ts_unit or "").lower()
        if ts_lower.endswith("day"):
            timespan = "day"
        elif ts_lower.endswith("hour"):
            timespan = "hour"
        else:
            timespan = "minute"

        asset_type = _normalize_asset_type(getattr(asset, "asset_type", ""))
        if asset_type == "crypto" and ts_unit == "day" and canonical_key not in self._fully_loaded_series:
            try:
                lookback_days = max(7, int(length) + 5)
            except Exception:
                lookback_days = 7
            prefetch_start = min(start_datetime, self._router.datetime_start - timedelta(days=lookback_days))
            prefetch_end = self._router.datetime_end
            df = polygon_helper.get_price_data_from_polygon(
                api_key=polygon_key,
                asset=asset,
                quote_asset=quote_asset,
                start=prefetch_start,
                end=prefetch_end,
                timespan=timespan,
                force_cache_update=False,
                max_workers=4,
            )
            self._fully_loaded_series.add(canonical_key)
        else:
            df = polygon_helper.get_price_data_from_polygon(
                api_key=polygon_key,
                asset=asset,
                quote_asset=quote_asset,
                start=start_datetime,
                end=end_dt,
                timespan=timespan,
                force_cache_update=False,
                max_workers=4,
            )

        if df is None or df.empty:
            return None

        if "close" in df.columns:
            if "bid" not in df.columns:
                df["bid"] = pd.to_numeric(df["close"], errors="coerce")
            if "ask" not in df.columns:
                df["ask"] = pd.to_numeric(df["close"], errors="coerce")

        return df


class _AlpacaRoutingAdapter(_DataFrameRoutingAdapter):
    provider_key = "alpaca"

    def __init__(self, router: "RoutedBacktestingPandas"):
        super().__init__(router)
        self._source = None

    def get_chains(self, asset: Asset, quote: Asset = None, exchange: str = None):
        """Option chain for ``asset`` from Alpaca as of the router's simulated time.

        The Alpaca source builds chains from its own clock and chain constraints, so both are
        synced from the router before each lookup.
        """
        source = self._ensure_source()
        source._datetime = self._router.get_datetime()
        source._chain_constraints = getattr(self._router, "_chain_constraints", None)
        return source.get_chains(asset, quote=quote)

    @staticmethod
    def _resolve_alpaca_config():
        alpaca_config = ALPACA_CONFIG
        if alpaca_config is _INITIAL_ALPACA_CONFIG and _credentials.ALPACA_CONFIG is not _INITIAL_ALPACA_CONFIG:
            alpaca_config = _credentials.ALPACA_CONFIG
        return alpaca_config

    @staticmethod
    def _has_alpaca_auth_or_clients(alpaca_config) -> bool:
        if not alpaca_config:
            return False
        getter = (
            alpaca_config.get
            if isinstance(alpaca_config, dict)
            else (lambda key, default=None: getattr(alpaca_config, key, default))
        )
        return bool(
            getter("OAUTH_TOKEN")
            or (getter("API_KEY") and getter("API_SECRET"))
            or getter("STOCK_CLIENT")
            or getter("CRYPTO_CLIENT")
            or getter("OPTION_CLIENT")
            or getter("TRADING_CLIENT")
        )

    def _ensure_source(self):
        if self._source is None:
            alpaca_config = self._resolve_alpaca_config()
            if not self._has_alpaca_auth_or_clients(alpaca_config):
                raise RoutingProviderError(
                    "Routing selected Alpaca but Alpaca credentials are not configured. "
                    "Set ALPACA_API_KEY/ALPACA_API_SECRET or ALPACA_OAUTH_TOKEN."
                )
            from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting

            self._source = AlpacaBacktesting(
                datetime_start=self._router.datetime_start,
                datetime_end=self._router.datetime_end,
                config=alpaca_config,
                show_progress_bar=False,
            )
        return self._source

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        self._ensure_source()
        df = self._source.get_historical_prices_between_dates(
            base_asset=asset,
            quote_asset=quote_asset,
            timestep=ts_unit,
            data_datetime_start=start_datetime,
            data_datetime_end=end_dt,
        )
        if df is None or df.empty:
            return None

        if isinstance(df.index, pd.DatetimeIndex):
            return df[(df.index >= start_datetime) & (df.index <= end_dt)]
        return df


class _CcxtRoutingAdapter(_DataFrameRoutingAdapter):
    provider_key = "ccxt"
    uses_spot_proxy = False
    _default_start_buffer = timedelta(0)

    def __init__(self, router: "RoutedBacktestingPandas"):
        super().__init__(router)
        self._cache_by_exchange: dict[str, Any] = {}

    def _cache_for(self, asset, provider_spec=None):
        base = asset[0] if isinstance(asset, tuple) else asset
        spec = provider_spec or self._router._provider_spec_for_asset(base)
        exchange_id = spec.ccxt_exchange_id or _infer_default_ccxt_exchange_id()
        if exchange_id not in self._cache_by_exchange:
            from lumibot.tools.ccxt_data_store import CcxtCacheDB

            self._cache_by_exchange[exchange_id] = CcxtCacheDB(exchange_id)
        return self._cache_by_exchange[exchange_id]

    def contract_spec(self, asset, quote_asset=None):
        cache = self._cache_for(asset)
        try:
            return cache.get_contract_spec(asset, quote_asset)
        except ValueError as exc:
            raise ValueError(
                f"Derivative contract terms are unavailable from CCXT {cache.exchange_id}: {exc}. "
                "Supply Asset.contract_spec or matching provider metadata."
            ) from exc

    def funding_events(self, asset, start, end):
        # Prefetch the run window once through the shared owner, then bisect in-memory on
        # every simulated bar instead of calling get_funding_events / iterrows() every minute.
        cache = self._cache_for(asset)
        getter = cache.__dict__.get("get_funding_events")
        win_start, win_end = self._router.datetime_start, self._router.datetime_end
        memo_key = (id(cache), getter, asset, win_start, win_end)
        memo = self.__dict__.setdefault("_funding_sorted", {})
        if memo_key not in memo:
            rows = cache.get_funding_events(asset, win_start, win_end)
            if rows is None:
                memo[memo_key] = None
            else:
                sorted_rows = sorted(rows, key=lambda r: r["timestamp"])
                memo[memo_key] = (sorted_rows, [row["timestamp"] for row in sorted_rows])
        hit = memo[memo_key]
        if hit is None:
            return None
        sorted_rows, stamps = hit
        lo = bisect.bisect_left(stamps, pd.Timestamp(start)) if stamps else 0
        out = []
        for row in sorted_rows[lo:]:
            if not row["timestamp"] <= end:
                break
            if start <= row["timestamp"]:
                out.append(dict(row))
        return out

    def funding_coverage(self, asset):
        return self._cache_for(asset).get_funding_coverage(asset)

    def mark_at(self, asset, at):
        cache = self._cache_for(asset)
        if getattr(cache, "_mark_prefetch_window", None) is None and self._router.datetime_start and self._router.datetime_end:
            cache._mark_prefetch_window = (self._router.datetime_start, self._router.datetime_end)
        return cache.get_perpetual_mark(asset, at)

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        cache_db = self._cache_for(asset, provider_spec)

        if ts_unit == "minute":
            timeframe = "1m"
        elif ts_unit == "hour":
            timeframe = "1h"
        elif ts_unit == "day":
            timeframe = "1d"
        else:
            raise RoutingProviderError(f"CCXT routing only supports minute/hour/day timesteps, got {ts_unit!r}.")

        # Native contract metadata preserves settlement and resolves exchange ids;
        # the reporting wallet is not necessarily the instrument's price quote.
        symbol = cache_db.get_market(asset, quote_asset)["symbol"]
        if ts_unit in {"minute", "hour"}:
            if canonical_key in self._fully_loaded_series and self._prefetch_window_covers(
                canonical_key, start_datetime, end_dt
            ):
                return None
            try:
                router_start = self._router.datetime_start
                if router_start is not None:
                    start_cmp = _align_timestamp_to_index_tz(start_datetime, pd.Timestamp(router_start))
                    router_start_ts = pd.Timestamp(router_start)
                    prefetch_start = start_datetime if start_cmp <= router_start_ts else router_start
                else:
                    prefetch_start = start_datetime
            except Exception:
                prefetch_start = start_datetime
            try:
                router_end = self._router.datetime_end
                if router_end is not None:
                    end_cmp = _align_timestamp_to_index_tz(end_dt, pd.Timestamp(router_end))
                    router_end_ts = pd.Timestamp(router_end)
                    prefetch_end = end_dt if end_cmp >= router_end_ts else router_end
                else:
                    prefetch_end = end_dt
            except Exception:
                prefetch_end = self._router.datetime_end or end_dt
            prior_window = self._prefetch_window_by_series.get(canonical_key)
            df = cache_db.download_ohlcv(symbol, timeframe, prefetch_start, prefetch_end)
            if canonical_key in self._fully_loaded_series and prior_window is not None:
                self._record_prefetch_window(canonical_key, prefetch_start, prefetch_end)
                if df is None or df.empty:
                    existing_data = self._router._data_store.get(canonical_key)
                    if existing_data is not None and canonical_key in self._prefetch_window_by_series:
                        existing_data._verified_prefetch_window = self._prefetch_window_by_series[canonical_key]  # type: ignore[attr-defined]
                    return None
            else:
                if df is None or df.empty:
                    self._empty_prefetch_series.add(canonical_key)
                    return None
                # The data store may contain the full run window; Data.get_bars(dt) still slices by
                # simulation time, so future rows are not visible to strategy logic at earlier steps.
                self._fully_loaded_series.add(canonical_key)
                self._record_prefetch_window(canonical_key, prefetch_start, prefetch_end)
        elif ts_unit == "day" and canonical_key not in self._fully_loaded_series:
            try:
                lookback_days = max(7, int(length) + 5)
            except Exception:
                lookback_days = 7
            try:
                router_start = self._router.datetime_start
                candidate_start = router_start - timedelta(days=lookback_days) if router_start is not None else start_datetime
                start_cmp = _align_timestamp_to_index_tz(start_datetime, pd.Timestamp(candidate_start))
                prefetch_start = start_datetime if start_cmp <= pd.Timestamp(candidate_start) else candidate_start
            except Exception:
                prefetch_start = start_datetime
            prefetch_end = self._router.datetime_end or end_dt
            df = cache_db.download_ohlcv(symbol, timeframe, prefetch_start, prefetch_end)
            if df is None or df.empty:
                self._empty_prefetch_series.add(canonical_key)
                return None
            self._fully_loaded_series.add(canonical_key)
            self._record_prefetch_window(canonical_key, prefetch_start, prefetch_end)
        else:
            if canonical_key in self._fully_loaded_series and self._prefetch_window_covers(
                canonical_key, start_datetime, end_dt
            ):
                return None
            prior_window = self._prefetch_window_by_series.get(canonical_key)
            df = cache_db.download_ohlcv(symbol, timeframe, start_datetime, end_dt)
            if canonical_key in self._fully_loaded_series and prior_window is not None:
                self._record_prefetch_window(canonical_key, start_datetime, end_dt)
                if df is None or df.empty:
                    existing_data = self._router._data_store.get(canonical_key)
                    if existing_data is not None and canonical_key in self._prefetch_window_by_series:
                        existing_data._verified_prefetch_window = self._prefetch_window_by_series[canonical_key]  # type: ignore[attr-defined]
                    return None
        if df is None or df.empty:
            return None

        if isinstance(df.index, pd.DatetimeIndex):
            if df.index.tz is None:
                df.index = df.index.tz_localize("UTC")
            df.index = df.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
        return df.sort_index()


class _BitunixPerpetualRoutingAdapter(_DataFrameRoutingAdapter):
    """Real Bitunix perpetual candles, contract terms and funding (public data, no key).

    Opt-in only: selected when routing maps ``crypto_future`` to ``bitunix``. It
    never reads spot history for a perpetual and never serves other asset types.
    """

    provider_key = "bitunix"
    _default_start_buffer = timedelta(0)
    uses_spot_proxy = False

    def __init__(self, router: "RoutedBacktestingPandas"):
        super().__init__(router)
        self._client = None

    @property
    def client(self):
        if self._client is None:
            from lumibot.tools.bitunix_market_data import BitunixMarketData

            self._client = BitunixMarketData()
        return self._client

    def _unavailable(self, exc, symbol=None):
        return PerpetualDataUnavailable(str(exc), reason=getattr(exc, "reason", "source_error"),
                                        source="bitunix", symbol=symbol)

    def symbol_for(self, asset: Asset, quote_asset: Asset | None = None) -> str:
        from lumibot.tools.bitunix_market_data import BitunixMarketDataError, resolve_symbol

        if _normalize_asset_type(getattr(asset, "asset_type", "")) != "crypto_future":
            raise PerpetualDataUnavailable(
                f"Bitunix routing serves crypto perpetuals only; {asset!r} is not a crypto_future asset.",
                reason="asset_class_not_served", source="bitunix", symbol=getattr(asset, "symbol", None),
            )
        try:
            return resolve_symbol(asset, quote_asset)
        except BitunixMarketDataError as exc:
            raise self._unavailable(exc, getattr(asset, "symbol", None)) from exc

    def contract_spec(self, asset: Asset, quote_asset: Asset | None = None):
        from lumibot.tools.bitunix_market_data import BitunixMarketDataError

        symbol = self.symbol_for(asset, quote_asset)
        try:
            return self.client.contract_spec(symbol)
        except BitunixMarketDataError as exc:
            raise self._unavailable(exc, symbol) from exc

    def _funding_rows(self, symbol: str):
        from lumibot.tools.bitunix_market_data import BitunixMarketDataError

        try:
            # One download per run window (cached by the client); later calls slice it.
            return self.client.funding_history(symbol, self._router.datetime_start, self._router.datetime_end)
        except BitunixMarketDataError as exc:
            raise self._unavailable(exc, symbol) from exc

    def funding_events(self, asset: Asset, start, end):
        symbol = self.symbol_for(asset)
        fetcher = self.__dict__.get("_funding_rows")
        cache = self.__dict__.setdefault("_funding_sorted", {})
        hit = cache.get(symbol)
        if hit is None or hit[0] is not fetcher:
            rows = self._funding_rows(symbol)
            normalized = DataSourceBacktesting._perpetual_rows(rows)
            hit = (fetcher, normalized, [row["timestamp"] for row in normalized])
            cache[symbol] = hit
        _, normalized, stamps = hit
        lo = bisect.bisect_left(stamps, pd.Timestamp(start)) if stamps else 0
        out = []
        for row in normalized[lo:]:
            if not row["timestamp"] <= end:
                break
            if start <= row["timestamp"]:
                out.append(dict(row))
        return out

    def funding_coverage(self, asset: Asset) -> dict:
        """First and last settlement Bitunix publishes in the run window, and the usual spacing.

        Bitunix funding history starts on 2024-03-04, so a window before that has no rows.
        """
        rows = DataSourceBacktesting._perpetual_rows(self._funding_rows(self.symbol_for(asset))) or []
        times = sorted(row["timestamp"] for row in rows)
        steps = sorted(later - earlier for earlier, later in zip(times, times[1:]) if later > earlier)
        return {
            "source": "bitunix",
            "first": times[0] if times else None,
            "last": times[-1] if times else None,
            "interval": steps[len(steps) // 2] if steps else None,
        }

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        from lumibot.tools.bitunix_market_data import BitunixMarketDataError, cached_candles

        if ts_unit not in {"minute", "hour", "day"}:
            raise RoutingProviderError(f"Bitunix routing supports minute/hour/day bars, got {ts_unit!r}.")
        symbol = self.symbol_for(asset, quote_asset)
        # Fail before any simulated order when the contract cannot be modeled (for example a
        # coin-margined contract) or funding cannot be read; never a silent zero-trade run.
        self.contract_spec(asset, quote_asset)
        self._funding_rows(symbol)
        lookback = timedelta(0)
        if ts_unit == "day":
            try:
                lookback = timedelta(days=max(7, int(length) + 5))
            except Exception:
                lookback = timedelta(days=7)
        try:
            fetch_start = min(start_datetime, self._router.datetime_start - lookback)
        except Exception:
            fetch_start = start_datetime
        fetch_end = (self._router.datetime_end or end_dt) + timedelta(days=1)
        try:
            df = cached_candles(self.client, symbol, ts_unit, fetch_start, fetch_end)
        except BitunixMarketDataError as exc:
            raise self._unavailable(exc, symbol) from exc
        if df is None or df.empty:
            raise PerpetualDataUnavailable(
                f"Bitunix has no {symbol} perpetual candles between {fetch_start} and {fetch_end}; "
                "spot prices are not substituted.",
                reason="no_data_for_window", source="bitunix", symbol=symbol,
            )
        self._fully_loaded_series.add(canonical_key)
        df = df.copy()
        df.index = df.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
        return df.sort_index()


class _BinanceBulkRoutingAdapter(_DataFrameRoutingAdapter):
    """Binance public bulk files (data.binance.vision): USD-M and COIN-M perpetuals and spot.

    Opt-in only, selected by routing ``crypto_future`` and/or ``crypto`` to ``binance``.
    Bulk files only (the live Binance API refuses some cloud regions). Daily files are
    published about a day late and funding only monthly: a window past the published
    candles fails up front, and unpublished funding is recorded as a notice, never invented.
    """

    provider_key = "binance"
    _default_start_buffer = timedelta(0)
    uses_spot_proxy = False
    _SOURCES = {"um": "binance_usdm_bulk", "cm": "binance_coinm_bulk", "spot": "binance_spot_bulk"}

    def __init__(self, router: "RoutedBacktestingPandas"):
        super().__init__(router)
        self._client = None
        self._funding: dict[str, list] = {}
        self._marks: dict[str, pd.DataFrame] = {}
        self.notices: list[dict] = []

    @property
    def client(self):
        if self._client is None:
            from lumibot.tools.binance_bulk_data import BinanceBulkData

            self._client = BinanceBulkData()
        return self._client

    @staticmethod
    def _market(asset: Asset) -> str:
        asset_type = _normalize_asset_type(getattr(asset, "asset_type", ""))
        if asset_type == "crypto_future":
            from lumibot.tools.binance_bulk_data import is_coin_margined

            return "cm" if is_coin_margined(asset) else "um"
        if asset_type == "crypto":
            return "spot"
        raise RoutingProviderError(
            f"Binance routing serves crypto (spot) and crypto_future (USD-M and COIN-M perpetuals) only; "
            f"{asset!r} is a {asset_type or 'unknown'} asset."
        )

    def _unavailable(self, exc, symbol=None, market="um", *, observed_request_tail=None):
        if market in ("um", "cm"):
            return PerpetualDataUnavailable(str(exc), reason=getattr(exc, "reason", "source_error"),
                                            source="binance", symbol=symbol,
                                            observed_request_tail=observed_request_tail)
        return RoutingProviderError(f"{exc} Data source: binance (spot bulk files).")

    def resolve(self, asset: Asset, quote_asset: Asset | None = None) -> tuple[str, str, None]:
        """(market, Binance symbol, None). The quote is served exactly; USD is refused."""
        from lumibot.tools.binance_bulk_data import (
            BinanceBulkDataError,
            coin_margined_symbol,
            perpetual_symbol,
            spot_symbol,
        )

        market = self._market(asset)
        try:
            if market == "cm":
                return market, coin_margined_symbol(asset, quote_asset), None
            if market == "um":
                return market, perpetual_symbol(asset, quote_asset), None
            return market, spot_symbol(asset, quote_asset), None
        except BinanceBulkDataError as exc:
            raise self._unavailable(exc, getattr(asset, "symbol", None), market) from exc

    def route_details(self, asset: Asset, quote_asset: Asset | None = None) -> dict:
        try:
            market, symbol, _ = self.resolve(asset, quote_asset)
        except RoutingProviderError:
            return {}
        details = {"priceSource": self._SOURCES[market], "servedSymbol": symbol}
        if market in ("um", "cm"):
            details["fundingSource"] = self._SOURCES[market]
            details["markSource"] = self._SOURCES[market]
        return details

    def contract_spec(self, asset: Asset, quote_asset: Asset | None = None):
        from lumibot.entities import ContractSpec

        market, symbol, _ = self.resolve(asset, quote_asset)
        if market == "cm":
            from lumibot.tools.binance_bulk_data import COIN_M_CONTRACT_USD, COIN_M_DEFAULT_CONTRACT_USD

            base = symbol[: -len("USD_PERP")]
            # COIN-M inverse perpetual: quantity in contracts worth a fixed USD amount, settled in the coin.
            return ContractSpec(base, "USD", base, COIN_M_CONTRACT_USD.get(base, COIN_M_DEFAULT_CONTRACT_USD),
                                inverse=True)
        if market != "um":
            raise ValueError("Derivative contract terms are unavailable; supply Asset.contract_spec or provider metadata")
        quote = "USDT" if symbol.endswith("USDT") else "USDC"
        # USD-M linear perpetual: quantity in the base coin (1000PEPE for 1000PEPEUSDT), settled in the quote.
        return ContractSpec(symbol[: -len(quote)], quote, quote, quantity_unit="base")

    def _funding_rows(self, symbol: str, market: str = "um") -> list:
        from lumibot.tools.binance_bulk_data import BinanceBulkDataError

        if symbol not in self._funding:
            start, end = self._router.datetime_start, self._router.datetime_end
            try:
                rows, covered = self.client.funding_history(symbol, start, end, market)
            except BinanceBulkDataError as exc:
                raise self._unavailable(exc, symbol) from exc
            end_ts = pd.Timestamp(end).tz_convert("UTC") if pd.Timestamp(end).tzinfo else pd.Timestamp(end, tz="UTC")
            if covered is None or covered < end_ts:
                through = None if covered is None else covered.isoformat()
                notice = {"kind": "funding_not_published", "source": self._SOURCES[market], "symbol": symbol,
                          "through": through,
                          "message": (f"Binance publishes funding history monthly; {symbol} funding after "
                                      f"{through or 'the start of the window'} is not published yet and was not "
                                      "charged. Prices are unaffected.")}
                self.notices.append(notice)
                logger.warning("%s %s", PerpetualDataUnavailable.MARKER, notice["message"])
            self._funding[symbol] = rows
        return self._funding[symbol]

    def funding_events(self, asset: Asset, start, end):
        market, symbol, _ = self.resolve(asset)
        rows = self._funding_rows(symbol, market)
        # PERF: the perpetual account asks for funding on every simulated bar. Normalizing and
        # scanning the whole window's rows each time was about 10% of a BTC 5-minute run. The
        # normalized rows are kept once per loaded list and the bar's slice is found by bisection;
        # callers still get fresh dicts in the same order (tests/test_perpetual_funding_mark_lookup.py).
        cache = self.__dict__.setdefault("_funding_sorted", {})
        hit = cache.get(symbol)
        if hit is None or hit[0] is not rows:
            normalized = DataSourceBacktesting._perpetual_rows(rows)
            hit = (rows, normalized, [row["timestamp"] for row in normalized])
            cache[symbol] = hit
        _, normalized, stamps = hit
        lo = bisect.bisect_left(stamps, pd.Timestamp(start)) if stamps else 0
        out = []
        for row in normalized[lo:]:
            if not row["timestamp"] <= end:
                break
            if start <= row["timestamp"]:
                out.append(dict(row))
        return out

    def mark_at(self, asset: Asset, at):
        """Binance mark price from hourly mark-price klines: the open of the hour at or before ``at``.

        Returns (mark, exact). ``exact`` is True only when ``at`` is the hour boundary itself.
        """
        from lumibot.tools.binance_bulk_data import BinanceBulkDataError, cached_candles

        market, symbol, _ = self.resolve(asset)
        if symbol not in self._marks:
            try:
                self._marks[symbol] = cached_candles(
                    self.client, market, symbol, "hour", safe_tz_floor(pd.Timestamp(self._router.datetime_start), "h"),
                    pd.Timestamp(self._router.datetime_end) + timedelta(hours=1), kind="markPriceKlines")
            except BinanceBulkDataError as exc:
                raise self._unavailable(exc, symbol) from exc
        marks = self._marks[symbol]
        at_ts = pd.Timestamp(at)
        at_ts = at_ts.tz_localize("UTC") if at_ts.tzinfo is None else at_ts.tz_convert("UTC")
        if isinstance(marks.index, pd.DatetimeIndex) and marks.index.is_monotonic_increasing:
            # PERF: same row as the mask below, found by bisection instead of a full mask per bar.
            position = int(marks.index.searchsorted(at_ts, side="right")) - 1
            if position < 0:
                return None, False
            return Decimal(str(marks.iloc[position]["open"])), marks.index[position] == at_ts
        visible = marks[marks.index <= at_ts]
        if visible.empty:
            return None, False
        stamp = visible.index[-1]
        return Decimal(str(visible.iloc[-1]["open"])), stamp == at_ts

    def _fetch_df(
        self,
        *,
        asset: Asset,
        quote_asset: Asset,
        ts_unit: str,
        start_datetime: datetime,
        end_dt: datetime,
        length: int,
        canonical_key: Any,
        provider_spec: ProviderSpec,
        require_quote_data: bool,
        require_ohlc_data: bool,
    ) -> pd.DataFrame | None:
        from lumibot.tools.binance_bulk_data import BinanceBulkDataError, cached_candles

        if ts_unit not in {"minute", "hour", "day"}:
            raise RoutingProviderError(f"Binance routing supports minute/hour/day bars, got {ts_unit!r}.")
        market, symbol, _ = self.resolve(asset, quote_asset)
        if market in ("um", "cm"):
            # Fail before any simulated order when the contract cannot be modeled.
            self.contract_spec(asset, quote_asset)
        step = {"minute": timedelta(minutes=1), "hour": timedelta(hours=1), "day": timedelta(days=1)}[ts_unit]
        lookback = timedelta(0)
        if ts_unit == "day":
            try:
                lookback = timedelta(days=max(7, int(length) + 5))
            except Exception:
                lookback = timedelta(days=7)
        try:
            fetch_start = min(start_datetime, self._router.datetime_start - lookback)
        except Exception:
            fetch_start = start_datetime
        window_end = self._router.datetime_end or end_dt
        try:
            df = cached_candles(self.client, market, symbol, ts_unit, fetch_start, window_end + step)
        except BinanceBulkDataError as exc:
            raise self._unavailable(exc, symbol, market) from exc
        if df is None or df.empty:
            hint = "" if symbol[:1].isdigit() else (
                f" Binance lists some low-priced coins per 1000 units (for example 1000{symbol}); "
                "check the contract name, and note delisted or renamed contracts have no newer files.")
            exc = BinanceBulkDataError(
                f"Binance publishes no {({'um': 'USD-M perpetual', 'cm': 'COIN-M perpetual'}).get(market, 'spot')} {symbol} files between "
                f"{fetch_start} and {window_end}; spot prices are not substituted.{hint}",
                reason="contract_not_listed")
            raise self._unavailable(exc, symbol, market)
        last_open = df.index[-1]
        window_end_ts = pd.Timestamp(window_end)
        window_end_ts = window_end_ts.tz_localize("UTC") if window_end_ts.tzinfo is None else window_end_ts
        if last_open + 2 * step < window_end_ts:
            def utc_iso(value):
                stamp = pd.Timestamp(value)
                stamp = stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")
                return stamp.isoformat()

            observed_end = last_open + step
            start_ts = pd.Timestamp(self._router.datetime_start)
            start_ts = start_ts.tz_localize("UTC") if start_ts.tzinfo is None else start_ts
            if observed_end <= start_ts:
                # Nothing at all inside the requested window: there is no run to shorten.
                # These are observed bars for this one fetch, including its lookback.
                # They are not global archive bounds or proof of an interior gap-free window.
                observed_request_tail = {
                    "scope": "returned_request",
                    "requested_start": utc_iso(self._router.datetime_start),
                    "requested_end": utc_iso(window_end_ts),
                    "requested_timezone": str(pd.Timestamp(window_end).tzinfo or "UTC"),
                    "fetch_start": utc_iso(fetch_start),
                    "first_bar_open": utc_iso(df.index[0]),
                    "last_bar_open": utc_iso(last_open),
                    "bar_duration_seconds": int(step.total_seconds()),
                    "observed_end_exclusive": utc_iso(observed_end),
                }
                exc = BinanceBulkDataError(
                    f"Binance bulk files for {symbol} end at {last_open:%Y-%m-%d %H:%M} UTC, before the backtest "
                    f"start {start_ts.tz_convert('UTC'):%Y-%m-%d %H:%M} UTC. Binance publishes each day's file about "
                    "one day later. Nothing is filled in.",
                    reason="no_data_for_window")
                raise self._unavailable(exc, symbol, market, observed_request_tail=observed_request_tail)
            # The published files end before the requested end. Run to the last published bar and say so;
            # never fill, repeat or invent bars after it.
            clamped = observed_end.tz_convert(window_end_ts.tzinfo) if window_end_ts.tzinfo else observed_end
            if pd.Timestamp(self._router.datetime_end) > clamped:
                self._router.datetime_end = clamped.to_pydatetime()
            if not any(n.get("kind") == "data_ends_before_requested_end" and n.get("symbol") == symbol
                       for n in self.notices):
                notice = {
                    "kind": "data_ends_before_requested_end", "source": self._SOURCES[market], "symbol": symbol,
                    "through": utc_iso(observed_end), "requested_end": utc_iso(window_end_ts),
                    "message": (f"Data for {symbol} ends on {last_open:%Y-%m-%d %H:%M} UTC (Binance publishes each "
                                f"day's file about one day later), so the backtest ran to that point instead of the "
                                f"requested end {window_end_ts.tz_convert('UTC'):%Y-%m-%d %H:%M} UTC. "
                                "Nothing was filled in after it."),
                }
                self.notices.append(notice)
                logger.warning("%s %s", PerpetualDataUnavailable.MARKER, notice["message"])
        if market in ("um", "cm"):
            self._funding_rows(symbol, market)
        self._fully_loaded_series.add(canonical_key)
        df = df.copy()
        df.index = df.index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
        return df.sort_index()


class _PublicCryptoRoutingAdapter(_RoutingAdapter):
    """Keyless public crypto data, chosen by the quote the strategy asked for.

    Route value ``public``. Fiat pairs (BTC/USD) read Coinbase public candles; stablecoin
    and coin-quoted pairs (BTC/USDT, BTC/USDC, BTC/FDUSD) read Binance bulk spot files;
    perpetuals read Binance USD-M or COIN-M bulk files. No API key and no broker account. A USD
    request is never served from a USDT pair.
    """

    provider_key = "public"
    _COINBASE = ProviderSpec(provider="ccxt", ccxt_exchange_id="coinbase", raw="public")

    def __init__(self, router: "RoutedBacktestingPandas", registry: "_ProviderRegistry"):
        super().__init__(router)
        self._registry = registry

    @property
    def _binance(self) -> "_BinanceBulkRoutingAdapter":
        return self._registry._adapters["binance"]

    @staticmethod
    def _quote_symbol(asset, quote_asset) -> str:
        raw = str(getattr(asset, "symbol", "") or "")
        if "/" in raw:
            return raw.split("/", 1)[1].split(":")[0].upper()
        return str(getattr(quote_asset, "symbol", quote_asset) or "USD").upper()

    def _uses_coinbase(self, asset, quote_asset) -> bool:
        from lumibot.tools.binance_bulk_data import FIAT_QUOTES

        if _normalize_asset_type(getattr(asset, "asset_type", "")) != "crypto":
            return False
        return self._quote_symbol(asset, quote_asset) in FIAT_QUOTES

    def update_pandas_data(self, *, asset, quote_asset, provider_spec, **kwargs):
        if self._uses_coinbase(asset, quote_asset):
            return self._registry._adapters["ccxt"].update_pandas_data(
                asset=asset, quote_asset=quote_asset, provider_spec=self._COINBASE, **kwargs)
        return self._binance.update_pandas_data(asset=asset, quote_asset=quote_asset,
                                                provider_spec=provider_spec, **kwargs)

    def route_details(self, asset, quote_asset=None) -> dict:
        if self._uses_coinbase(asset, quote_asset):
            base = str(getattr(asset, "symbol", "")).split("/")[0].upper()
            return {"priceSource": "coinbase_public", "exchange": "coinbase",
                    "servedSymbol": f"{base}/{self._quote_symbol(asset, quote_asset)}"}
        return self._binance.route_details(asset, quote_asset)

    def contract_spec(self, asset, quote_asset=None):
        return self._binance.contract_spec(asset, quote_asset)

    def funding_events(self, asset, start, end):
        return self._binance.funding_events(asset, start, end)

    def mark_at(self, asset, at):
        return self._binance.mark_at(asset, at)


class _ProviderRegistry:
    def __init__(self, router: "RoutedBacktestingPandas"):
        self._router = router
        self._adapters: dict[str, _RoutingAdapter] = {
            "thetadata": _ThetaDataRoutingAdapter(router),
            "ibkr": _IbkrRoutingAdapter(router),
            "polygon": _PolygonRoutingAdapter(router),
            "alpaca": _AlpacaRoutingAdapter(router),
            "ccxt": _CcxtRoutingAdapter(router),
            "bitunix": _BitunixPerpetualRoutingAdapter(router),
            "binance": _BinanceBulkRoutingAdapter(router),
        }
        self._adapters["public"] = _PublicCryptoRoutingAdapter(router, self)

    def resolve_provider_spec(self, provider: Any) -> ProviderSpec:
        raw = "" if provider is None else str(provider).strip()
        token = _normalize_token(raw)
        if not token:
            return ProviderSpec(provider="thetadata", raw=raw)

        aliases: dict[str, str] = {
            "theta": "thetadata",
            "thetadata": "thetadata",
            "interactivebrokers": "ibkr",
            "interactivebrokersrest": "ibkr",
            "interactivebrokersclientportal": "ibkr",
            "interactivebrokersclientportalrest": "ibkr",
            "interactivebrokersrestbacktesting": "ibkr",
            "ib": "ibkr",
            "ibkr": "ibkr",
            "poly": "polygon",
            "polygon": "polygon",
            "alpaca": "alpaca",
            "ccxt": "ccxt",
            # Native adapter (perpetual candles + funding), resolved before any CCXT id.
            "bitunix": "bitunix",
            # Native Binance bulk-file adapter (spot and USD-M perpetuals), resolved before CCXT:
            # the live Binance API that CCXT calls refuses some cloud regions.
            "binance": "binance",
            "binanceusdm": "binance",
            # Keyless public crypto split by quote: fiat pairs Coinbase, stablecoin pairs and
            # USD-M perpetuals Binance bulk files.
            "public": "public",
        }
        if token in aliases:
            if aliases[token] == "ccxt":
                return ProviderSpec(provider="ccxt", ccxt_exchange_id=_infer_default_ccxt_exchange_id(), raw=raw)
            return ProviderSpec(provider=aliases[token], raw=raw)

        exchange_id = _ccxt_exchange_id_from_token(raw)
        if exchange_id:
            return ProviderSpec(provider="ccxt", ccxt_exchange_id=exchange_id, raw=raw)

        raise RoutingProviderError(
            f"Unknown backtesting routing provider {provider!r}. "
            "Expected one of: thetadata, ibkr, polygon, alpaca, ccxt, bitunix, binance, public, "
            "or a CCXT exchange id (e.g., binance, kraken)."
        )

    def adapter_for_spec(self, spec: ProviderSpec) -> _RoutingAdapter:
        if spec.provider not in self._adapters:
            raise RoutingProviderError(f"No routing adapter registered for provider={spec.provider!r}.")
        return self._adapters[spec.provider]

    def validate_routing(self, routing: Dict[str, str]) -> None:
        for _, provider in routing.items():
            self.resolve_provider_spec(provider)


class RoutedBacktestingPandas(ThetaDataBacktestingPandas):
    """Backtesting data source that routes requests to multiple providers by asset type.

    Supported providers (routing values are case/whitespace/_/- insensitive):
    - ThetaData (default): stocks/options/indexes (and anything not explicitly routed)
    - IBKR Client Portal (REST) via the shared Data Downloader: futures + spot crypto
    - Polygon: optional crypto parity checks (API key required)
    - Alpaca: optional stocks/crypto (API key/token required)
    - CCXT: optional crypto via ccxt:
        - use "ccxt" to auto-select exchange from existing env/credentials
        - or specify an exchange id directly (e.g., "coinbase", "kraken", "binance", "kucoin")

    Routing is configured via `config["backtesting_data_routing"]` (a dict mapping asset_type -> provider).
    """

    _CONFIG_KEY = "backtesting_data_routing"
    # Routed stock/index day requests can be backed by IBKR. Keep those requests pinned to
    # native daily bars so a warmed minute frame cannot satisfy a daily lookup at the wrong date.
    PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = True

    def __init__(self, *args, exchange_id=None, **kwargs):
        # The same optional exchange_id accepted by CcxtBacktestingData is
        # retained when a public asset-class map selects this routed source.
        self._ccxt_exchange_id_hint = exchange_id
        # Set when an IBKR route moved the end to its delayed-feed cutoff (see _end_at_feed_cutoff).
        self.feed_cutoff_end = None
        self._feed_safe_end = None
        super().__init__(*args, **kwargs)
        self._registry = _ProviderRegistry(self)
        self._routing = self._normalize_routing(self._extract_routing_config(getattr(self, "_config", None)))
        self._registry.validate_routing(self._routing)
        self._observed_data_routes: Dict[tuple, Dict[str, str]] = {}
        self._strategy_supplied_keys = self._register_strategy_supplied_data()

    # ------------------------------------------------------------------
    # Data the strategy supplied itself (pandas_data)
    # ------------------------------------------------------------------
    STRATEGY_DATA_VENDOR = "your_own_data"

    def _register_strategy_supplied_data(self) -> set:
        """Remember the series the strategy passed in pandas_data and index them like routed series.

        WHY (2026-11-27): a hosted runner sets BACKTESTING_DATA_SOURCE to a routing map, which
        swaps the strategy's PandasDataBacktesting for this class but keeps its pandas_data. Lookups
        for those assets still went to the routed provider, so a strategy that loaded its own CSV
        bars got provider prices (or None, then a failed run, for symbols the provider does not
        know). Data the strategy supplies is the strategy's decision: it wins for those assets, and
        every other asset keeps its route.
        """
        supplied = set()
        store = getattr(self, "pandas_data", None)
        if not isinstance(store, dict):
            return supplied
        for key, data in list(store.items()):
            if not (isinstance(key, tuple) and len(key) == 2):
                continue
            asset, quote = key
            supplied.add((asset, quote))
            timestep = str(getattr(data, "timestep", "") or "").strip().lower()
            if timestep:
                canonical_key = (asset, quote, timestep)
                if canonical_key not in store:
                    store[canonical_key] = data
        if supplied:
            cache = getattr(self, "_find_asset_in_data_store_cache", None)
            if isinstance(cache, dict):
                cache.clear()
        return supplied

    def _is_strategy_supplied(self, asset, quote=None) -> bool:
        supplied = getattr(self, "_strategy_supplied_keys", None)
        if not supplied:
            return False
        if isinstance(asset, tuple) and asset:
            asset, quote = asset[0], (asset[1] if len(asset) > 1 else quote)
        quote_asset = quote if quote is not None else _DEFAULT_QUOTE_ASSET
        return (asset, quote_asset) in supplied

    def _record_strategy_data_route(self, asset, quote_asset, timestep) -> None:
        asset_type = _normalize_asset_type(getattr(asset, "asset_type", "")) or "unknown"
        symbol = str(getattr(asset, "symbol", "") or "").strip()
        route = {
            "assetClass": asset_type,
            "symbol": symbol,
            "adapter": "StrategySuppliedData",
            "vendor": self.STRATEGY_DATA_VENDOR,
            "feedType": "ohlc",
        }
        if timestep:
            route["resolution"] = str(timestep)
        key = (asset_type, symbol, self.STRATEGY_DATA_VENDOR, None, "ohlc", str(timestep or ""))
        if not isinstance(getattr(self, "_observed_data_routes", None), dict):
            self._observed_data_routes = {}
        self._observed_data_routes[key] = route

    # ------------------------------------------------------------------
    # 5, 10, 15 and 30-minute stock bars from the loaded 1-minute series
    # ------------------------------------------------------------------
    MINUTE_REBUILD_BAR_MINUTES = (5, 10, 15, 30)
    _REGULAR_SESSION_OPEN_MINUTE = 9 * 60 + 30
    _REGULAR_SESSION_CLOSE_MINUTE = 16 * 60

    def _intraday_bars_from_minutes_enabled(self) -> bool:
        configured = self.__dict__.get("_intraday_bars_from_minutes")
        if configured is not None:
            return bool(configured)
        value = os.environ.get("BACKTESTING_INTRADAY_BARS_FROM_MINUTES", "true")
        return str(value).strip().lower() not in ("0", "false", "no", "off")

    def _build_dataset_keys(
        self,
        asset: Asset,
        quote: Optional[Asset],
        ts_unit: str,
        exchange: Optional[str] = None,
    ) -> tuple[tuple, tuple]:
        eff_exch = exchange if exchange is not None else getattr(self, "_active_request_exchange", None)
        exch_key = str(eff_exch or "").strip().upper()
        if exch_key:
            base_asset = asset[0] if isinstance(asset, tuple) and asset else asset
            try:
                if self._provider_spec_for_asset(base_asset).provider == "ibkr":
                    quote_asset = quote if quote is not None else _DEFAULT_QUOTE_ASSET
                    return (asset, quote_asset, ts_unit, exch_key), (asset, quote_asset, exch_key)
            except Exception:
                pass
        return super()._build_dataset_keys(asset, quote, ts_unit)

    def find_asset_in_data_store(self, asset, quote=None, timestep=None, exchange=None):
        eff_exch = exchange if exchange is not None else getattr(self, "_active_request_exchange", None)
        exch_key = str(eff_exch or "").strip().upper()
        if exch_key:
            asset_lookup = asset[0] if isinstance(asset, tuple) and asset else asset
            quote_lookup = quote
            if isinstance(asset, tuple) and len(asset) >= 2 and quote_lookup is None:
                if isinstance(asset[1], Asset):
                    quote_lookup = asset[1]
            try:
                is_ibkr = self._provider_spec_for_asset(asset_lookup).provider == "ibkr"
            except Exception:
                is_ibkr = False
            if is_ibkr:
                q_obj = quote_lookup if quote_lookup is not None else _DEFAULT_QUOTE_ASSET
                normalized_key = None
                requested_unit = None
                if timestep is not None:
                    try:
                        qty, requested_unit = parse_timestep_qty_and_unit(str(timestep))
                        qty = int(qty)
                    except Exception:
                        qty, requested_unit = 1, str(timestep)
                    requested_unit = (requested_unit or "").strip().lower()
                    if requested_unit in {"m", "min", "mins", "minutes"}:
                        requested_unit = "minute"
                    elif requested_unit in {"h", "hr", "hrs", "hours"}:
                        requested_unit = "hour"
                    elif requested_unit in {"d", "days"}:
                        requested_unit = "day"
                    normalized_key = (
                        (requested_unit if qty == 1 else f"{qty}{requested_unit}")
                        if requested_unit in {"minute", "hour", "day"}
                        else str(timestep)
                    )
                cands = []
                if timestep is not None:
                    cands.append((asset_lookup, q_obj, timestep, exch_key))
                    if normalized_key is not None and str(normalized_key) != str(timestep):
                        cands.append((asset_lookup, q_obj, normalized_key, exch_key))
                cands.append((asset_lookup, q_obj, exch_key))
                for key in cands:
                    data_obj = self._data_store.get(key)
                    if data_obj is None:
                        continue
                    data_ts = str(getattr(data_obj, "timestep", "") or "").strip().lower()
                    if requested_unit == "minute" and data_ts != "minute":
                        continue
                    if requested_unit == "hour" and data_ts not in {"hour", "minute"}:
                        continue
                    if requested_unit == "day" and data_ts not in {"day", "minute"}:
                        continue
                    self._sync_futures_contract_metadata(
                        asset,
                        getattr(data_obj, "asset", None),
                        quote=getattr(data_obj, "quote", None) or q_obj,
                        exchange=exch_key,
                    )
                    return key
                return None
        return super().find_asset_in_data_store(asset, quote=quote, timestep=timestep)

    def _fast_path_start_buffer(self, asset, timestep):
        try:
            provider_spec = self._provider_spec_for_asset(asset)
            adapter = self._registry.adapter_for_spec(provider_spec)
            if isinstance(adapter, _CcxtRoutingAdapter):
                return adapter._start_buffer(asset, provider_spec)
        except Exception:
            pass
        return super()._fast_path_start_buffer(asset, timestep)

    def get_historical_prices(self, asset, length, timestep="minute", timeshift=None, quote=None,
                              exchange=None, include_after_hours=True, return_polars=False):
        if isinstance(timestep, str) and timestep.strip() and timestep != "day":
            try:
                from lumibot.tools.helpers import parse_timestep_qty_and_unit

                parsed_qty, parsed_unit = parse_timestep_qty_and_unit(timestep)
                if int(parsed_qty) == 1 and str(parsed_unit or "").strip().lower() == "day":
                    timestep = "day"
            except Exception:
                pass
        if not return_polars and not timeshift and not exchange:
            try:
                rebuilt = self._bars_from_loaded_minutes(asset, length, timestep, quote)
            except Exception:
                logger.debug("bars from loaded minutes skipped", exc_info=True)
                rebuilt = None
            if rebuilt is not None:
                return rebuilt
        prev_exch = getattr(self, "_active_request_exchange", None)
        self._active_request_exchange = exchange
        try:
            return super().get_historical_prices(
                asset, length, timestep=timestep, timeshift=timeshift, quote=quote, exchange=exchange,
                include_after_hours=include_after_hours, return_polars=return_polars,
            )
        finally:
            self._active_request_exchange = prev_exch

    def _bars_from_loaded_minutes(self, asset, length, timestep, quote):
        """Answer a 5, 10, 15 or 30-minute stock request from the loaded 1-minute series.

        Only for the house (IBKR) route, and only when the answer equals the provider's own
        series: every requested bar, and the bar before the oldest one, is a finished bar of
        today's regular session (09:30 to 16:00 New York) and every minute of those bars is a
        real traded minute in the loaded series. Outside the regular session the provider's bars are not equal to a rebuild
        (see docs/investigations/2026-11-14_INTRADAY_BARS_FROM_MINUTE_BARS.md), so any other
        request returns None and the provider series is loaded as before. Once that series is
        loaded it is always used.
        """
        if isinstance(asset, tuple) or not timestep or not self._intraday_bars_from_minutes_enabled():
            return None
        quantity, unit = parse_timestep_qty_and_unit(timestep)
        quantity = int(quantity)
        if str(unit) != "minute" or quantity not in self.MINUTE_REBUILD_BAR_MINUTES:
            return None
        asset_obj = Asset(symbol=asset) if isinstance(asset, str) else asset
        if _normalize_asset_type(getattr(asset_obj, "asset_type", "")) != "stock":
            return None
        provider_spec = self._provider_spec_for_asset(asset_obj)
        if not isinstance(self._registry.adapter_for_spec(provider_spec), _IbkrRoutingAdapter):
            return None
        quote_asset = quote if quote is not None else _DEFAULT_QUOTE_ASSET

        store = self._data_store
        native_key, _ = self._build_dataset_keys(asset_obj, quote_asset, f"{quantity}minute")
        if native_key in store:
            return None
        minute_key, _ = self._build_dataset_keys(asset_obj, quote_asset, "minute")
        minute_data = store.get(minute_key)
        minute_df = getattr(minute_data, "df", None)
        if minute_df is None or minute_df.empty:
            return None

        now = pd.Timestamp(self.get_datetime())
        if now.tzinfo is None:
            return None
        now = now.tz_convert("America/New_York")
        delta = pd.Timedelta(minutes=quantity)
        newest = safe_tz_floor(now, f"{quantity}min") - delta  # the newest finished bar
        oldest = newest - delta * (int(length) - 1)
        if int(length) < 1 or oldest.date() != now.date():
            return None
        if oldest.hour * 60 + oldest.minute < self._REGULAR_SESSION_OPEN_MINUTE \
                or newest.hour * 60 + newest.minute + quantity > self._REGULAR_SESSION_CLOSE_MINUTE:
            return None

        cache = self.__dict__.setdefault("_minute_rebuilt_series", {})
        known = cache.get((minute_key, quantity))
        if known is None or known[0] is not minute_data:
            known = (minute_data, self._build_minute_rebuilt_series(asset_obj, quote_asset, minute_df, quantity))
            cache[(minute_key, quantity)] = known
        rebuilt_data = known[1]
        if rebuilt_data is None:
            return None

        # Each bar's return uses the close of the bar before it. Before the session's first bar
        # that is a pre-market bar only the provider series has, so the bar before the oldest
        # requested one must itself be a rebuilt bar of today's session.
        before_oldest = (oldest - delta).tz_convert(rebuilt_data.df.index.tz)
        if before_oldest.tz_convert("America/New_York").date() != now.date() \
                or before_oldest not in rebuilt_data.df.index:
            return None

        response = rebuilt_data.get_bars(self.get_datetime(), length=length, timestep=timestep, timeshift=0)
        if response is None or len(response) != int(length):
            return None
        labels = pd.DatetimeIndex(response.index).tz_convert("America/New_York")
        if labels[0] != oldest or labels[-1] != newest or (len(labels) > 1 and (labels[1:] - labels[:-1] != delta).any()):
            return None  # a bar is missing (no trades, or minutes not loaded): let the provider answer

        bars = self._parse_source_symbol_bars(response, asset_obj, quote=quote, length=length, return_polars=False)
        if bars is None:
            return None
        self._record_observed_route(asset_obj, provider_spec, timestep=timestep, feed_type="ohlc",
                                    quote_asset=quote_asset)
        from lumibot.tools import backtest_telemetry

        backtest_telemetry.record_cache("hit", layer="ibkr_bars_from_minutes", source="ibkr", asset_class="stock")
        return bars

    def _build_minute_rebuilt_series(self, asset, quote_asset, minute_df, quantity):
        """Regular-session bars of ``quantity`` minutes from complete, traded minutes only."""
        local = pd.DatetimeIndex(minute_df.index).tz_convert("America/New_York")
        minute_of_day = local.hour * 60 + local.minute
        in_session = (minute_of_day >= self._REGULAR_SESSION_OPEN_MINUTE) & \
                     (minute_of_day < self._REGULAR_SESSION_CLOSE_MINUTE)
        session = minute_df[in_session]
        if session.empty or not {"open", "high", "low", "close", "volume"}.issubset(session.columns):
            return None
        how = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        for column in ("bid", "ask"):
            if column in session.columns:
                how[column] = "last"
        ordered = {column: how[column] for column in session.columns if column in how}
        grouped = session.groupby(safe_tz_floor(pd.DatetimeIndex(session.index), f"{quantity}min"))
        frame = grouped.agg(ordered)
        # A bar is kept only when every one of its minutes is loaded and traded. Anything else
        # (a placeholder row, a minute that is not loaded) is left to the provider series.
        complete = grouped["volume"].agg(lambda values: len(values) == quantity and bool((values > 0).all()))
        if "missing" in session.columns:
            complete &= ~grouped["missing"].agg(lambda values: bool(values.astype(bool).any()))
        frame = frame[complete.to_numpy()]
        if frame.empty:
            return None
        if "missing" in session.columns:
            frame["missing"] = False
            frame = frame[[column for column in session.columns if column in frame.columns]]
        frame.index.name = minute_df.index.name
        frame.attrs = dict(getattr(minute_df, "attrs", {}) or {})
        share_frame_attrs(frame)
        data = Data(asset, frame, timestep="minute", quote=quote_asset)
        data.strict_end_check = True
        data._native_timestep_quantity = int(quantity)  # type: ignore[attr-defined]
        data._native_timestep_unit = "minute"  # type: ignore[attr-defined]
        return data

    def _record_observed_route(
        self,
        asset: Asset,
        provider_spec: ProviderSpec,
        *,
        timestep: Optional[str] = None,
        feed_type: Optional[str] = None,
        quote_asset: Optional[Asset] = None,
    ) -> None:
        asset_type = _normalize_asset_type(getattr(asset, "asset_type", "")) or "unknown"
        symbol = str(getattr(asset, "symbol", "") or "").strip()
        adapter = type(self._registry.adapter_for_spec(provider_spec)).__name__
        route = {
            "assetClass": asset_type,
            "symbol": symbol,
            "adapter": adapter,
            "vendor": provider_spec.provider,
        }
        if provider_spec.ccxt_exchange_id:
            route["exchange"] = provider_spec.ccxt_exchange_id
        details = getattr(self._registry.adapter_for_spec(provider_spec), "route_details", None)
        if details is not None:
            route.update(details(asset, quote_asset))
        if feed_type:
            route["feedType"] = feed_type
        if timestep:
            route["resolution"] = str(timestep)
        key = (asset_type, symbol, provider_spec.provider, provider_spec.ccxt_exchange_id, feed_type, str(timestep or ""))
        if not isinstance(getattr(self, "_observed_data_routes", None), dict):
            self._observed_data_routes = {}
        self._observed_data_routes[key] = route

    def _finalize_day_frame(self, pandas_df, current_dt, requested_length, timeshift, asset=None):
        base = asset[0] if isinstance(asset, tuple) else asset
        if base is not None and self._provider_spec_for_asset(base).provider == "ibkr":
            # IBKR native daily rows are already timestamped at completed session
            # closes and sliced by Data. Theta's midnight/calendar-day reshaping
            # drops a completed futures row at 18:00 and can substitute yesterday's
            # equity open during the broker's current-session fill lookup.
            return pandas_df
        if self._day_bars_are_open_labeled(base, timeshift):
            return self._finished_open_labeled_day_bars(pandas_df, current_dt, requested_length, timeshift)
        return super()._finalize_day_frame(pandas_df, current_dt, requested_length, timeshift, asset=asset)

    def _day_bars_are_open_labeled(self, asset, timeshift=None) -> bool:
        # 24/7 daily rows from the routed crypto sources are labeled at their UTC open, so the
        # newest row at or before now is the day still forming; strategy reads drop it via
        # _finished_open_labeled_day_bars. IBKR rows are close-stamped and kept as is. Order
        # fill reads (zero or negative timeshift) keep the pre-4.6.107 path: an order fills at
        # the next bar's open after the order time, never at a price from before it.
        if self._is_order_execution_read(timeshift):
            return False
        base = asset[0] if isinstance(asset, tuple) else asset
        if base is None or _normalize_asset_type(getattr(base, "asset_type", "")) not in {"crypto", "crypto_future"}:
            return False
        return self._provider_spec_for_asset(base).provider != "ibkr"

    @staticmethod
    def _finished_open_labeled_day_bars(pandas_df, current_dt, requested_length, timeshift):
        """Daily bars of a 24/7 market, keyed by the time each day opened (00:00 UTC for the
        public crypto files), returned only once that day has ended.

        Theta's calendar reshape keeps every row whose New York date is before today. A UTC
        day opens at 19:00 or 20:00 New York time the evening before, so that rule handed the
        strategy the still-forming UTC day, with its full-day high, low and close, from
        midnight to the evening of every New York day (look-ahead), and labeled each bar one
        day early. Here a bar is visible from its open plus one day, never before. Labels are
        left as the open time the source published; nothing is filled in (RULE #1).
        """
        if pandas_df is None or pandas_df.empty:
            return pandas_df
        frame = pandas_df.copy()
        if "datetime" in frame.columns:
            frame = frame.set_index("datetime")
        index = pd.DatetimeIndex(pd.to_datetime(frame.index))
        if index.tz is None:
            index = index.tz_localize("UTC")
        frame.index = index
        now = pd.Timestamp(current_dt)
        now = now.tz_localize("UTC") if now.tzinfo is None else now
        if timeshift and not isinstance(timeshift, int):
            now = now - pd.Timedelta(timeshift)
        frame = frame.loc[index + pd.Timedelta(days=1) <= now].sort_index()
        if timeshift and isinstance(timeshift, int) and timeshift > 0:
            frame = frame.iloc[:-timeshift] if len(frame) > timeshift else frame.iloc[0:0]
        if "missing" in frame.columns:
            frame = frame.loc[~frame["missing"].fillna(False).astype(bool)]
        else:
            frame["missing"] = False
        try:
            length = int(requested_length)
        except (TypeError, ValueError):
            length = 0
        if length > 0:
            frame = frame.tail(length)
        frame.index.name = "datetime"
        return frame

    def get_data_provenance(self) -> Dict[str, Any]:
        observed = getattr(self, "_observed_data_routes", {})
        provenance = {"observedRoutes": list(observed.values()) if isinstance(observed, dict) else []}
        registry = getattr(self, "_registry", None)
        notices = [notice for adapter in getattr(registry, "_adapters", {}).values()
                   for notice in getattr(adapter, "notices", []) or []]
        if notices:
            provenance["notices"] = notices
        return provenance

    def record_history_requirement(self, *, asset, timestep, requested_bars, bars, timeshift=None):
        RoutedBacktestingPandas._record_consumed_history(self, asset=asset, timestep=timestep,
            requested_bars=requested_bars, frame=bars.pandas_df.tail(requested_bars) if bars is not None else None,
            timeshift=timeshift)

    def record_indicator_input(self, *, asset, timestep, frame):
        """Validate the actual observed indicator inputs, not optional cache size."""
        RoutedBacktestingPandas._record_consumed_history(self, asset=asset, timestep=timestep,
            requested_bars=max(1, len(frame)) if frame is not None else 1, frame=frame, timeshift=None)

    def _record_consumed_history(self, *, asset, timestep, requested_bars, frame, timeshift):
        base = asset[0] if isinstance(asset, tuple) else asset
        if self._provider_spec_for_asset(base).provider != "ibkr":
            return
        from lumibot.tools.ibkr_history_health import record_required_history

        if not timeshift:
            from lumibot.tools.ibkr_history_health import record_backtest_availability_requirement

            record_backtest_availability_requirement(asset=asset, timestep=timestep, when=self.get_datetime(),
                                                     history_as_of=getattr(
                                                         getattr(getattr(self, "_registry", None), "_adapters", {}).get("ibkr"),
                                                         "_history_as_of", None))
        record_required_history(asset=asset, timestep=timestep, requested_bars=requested_bars,
                                frame=frame, when=self.get_datetime())

    def resolve_order_asset(self, order, positions):
        order_asset = getattr(order, "asset", None)
        order_quote = getattr(order, "quote", None)
        order_exchange = getattr(order, "exchange", None)
        self._sync_futures_contract_metadata(order_asset, quote=order_quote, exchange=order_exchange)
        spec = self._provider_spec_for_asset(order.asset)
        if spec.provider != "ibkr":
            return order.asset
        order_type = _normalize_asset_type(getattr(order_asset, "asset_type", ""))
        if order_type == "cont_future" or (
            order_type == "future"
            and getattr(order_asset, "expiration", None) is None
            and getattr(order_asset, "auto_expiry", None)
        ):
            try:
                adapter = self._registry.adapter_for_spec(spec)
                marker = getattr(adapter, "mark_continuous_future_root", None)
                if callable(marker):
                    marker(getattr(order_asset, "symbol", ""))
            except Exception:
                pass
        from lumibot.tools.ibkr_order_contract import resolve_order_contract

        order_q_key = self._normalize_futures_quote_key(order_quote)
        order_e_key = self._normalize_futures_exchange_key(order_exchange, getattr(self, "exchange", None))
        scoped_positions = [
            pos
            for pos in (positions or [])
            if self._normalize_futures_quote_key(getattr(pos, "quote", None)) == order_q_key
            and self._normalize_futures_exchange_key(getattr(pos, "exchange", None), getattr(self, "exchange", None))
            == order_e_key
        ]
        resolved = resolve_order_contract(
            asset=order.asset, side=order.side, quantity=order.quantity, positions=scoped_positions, when=self.get_datetime()
        )
        self._sync_futures_contract_metadata(resolved, quote=order_quote, exchange=order_exchange)
        return resolved

    def _perpetual_adapter(self, asset):
        """The adapter serving real perpetual data for ``asset``, or None (spot proxy routes)."""
        base = asset[0] if isinstance(asset, tuple) else asset
        if _normalize_asset_type(getattr(base, "asset_type", "")) != "crypto_future":
            return None
        adapter = self._registry.adapter_for_spec(self._provider_spec_for_asset(base))
        return adapter if hasattr(adapter, "contract_spec") else None

    def get_contract_spec(self, asset, quote=None):
        """Contract terms from a routed perpetual provider.

        Routes that read spot history for perpetuals have no contract terms; they keep
        the broker's existing "terms unavailable" error unchanged.
        """
        adapter = self._perpetual_adapter(asset)
        if adapter is None:
            raise ValueError(
                "Derivative contract terms are unavailable; supply Asset.contract_spec or provider metadata"
            )
        return adapter.contract_spec(asset, quote)

    def get_perpetual_mark(self, asset, at):
        """Historical mark from a routed perpetual provider that publishes marks, else the base rule."""
        adapter = self._perpetual_adapter(asset)
        if adapter is not None and hasattr(adapter, "mark_at"):
            mark, exact = adapter.mark_at(asset[0] if isinstance(asset, tuple) else asset, at)
            if mark is not None:
                return mark, exact
        return super().get_perpetual_mark(asset, at)

    def get_funding_events(self, asset, start, end):
        supplied = super().get_funding_events(asset, start, end)
        if supplied is not None:
            return supplied
        adapter = self._perpetual_adapter(asset)
        return None if adapter is None else adapter.funding_events(asset, start, end)

    def get_funding_coverage(self, asset):
        """Funding coverage from the routed perpetual provider, or None when it does not report one."""
        adapter = self._perpetual_adapter(asset)
        getter = getattr(adapter, "funding_coverage", None)
        return getter(asset) if callable(getter) else None

    def provider_for(self, asset) -> str:
        """The provider this router uses for ``asset`` (for data-health reports)."""
        base = asset[0] if isinstance(asset, tuple) else asset
        return str(self._provider_spec_for_asset(base).provider)

    def symbol_not_found(self, asset) -> bool:
        """True when the provider routed for ``asset`` says it has no such symbol."""
        if self.provider_for(asset) != "ibkr":
            return False
        from lumibot.tools.ibkr_helper import symbol_not_found

        return symbol_not_found(asset)

    def record_missing_valuation(self, asset):
        base = asset[0] if isinstance(asset, tuple) else asset
        if self._provider_spec_for_asset(base).provider != "ibkr":
            return
        from lumibot.tools.ibkr_history_health import record_required_history

        record_required_history(asset=asset, timestep="valuation", requested_bars=1, frame=None,
                                when=self.get_datetime(), requirement="valuation")

    @staticmethod
    def _extract_routing_config(config: Any) -> Optional[Dict[str, str]]:
        if config is None:
            return None
        if isinstance(config, dict):
            raw = config.get(RoutedBacktestingPandas._CONFIG_KEY)
            return raw if isinstance(raw, dict) else None
        raw = getattr(config, RoutedBacktestingPandas._CONFIG_KEY, None)
        return raw if isinstance(raw, dict) else None

    @staticmethod
    def _normalize_routing(routing: Optional[Dict[str, str]]) -> Dict[str, str]:
        if not routing:
            return {
                "default": "thetadata",
                "future": "ibkr",
                "cont_future": "ibkr",
                "crypto": "ibkr",
                "crypto_future": "ibkr",
            }

        normalized: Dict[str, str] = {}
        for key, value in routing.items():
            if key is None:
                continue
            asset_type = str(key).strip().lower()
            normalized[asset_type] = "" if value is None else str(value).strip()

        # Convenience aliases for common user typos/plurals.
        # Keep the canonical keys in singular form: "future", "cont_future".
        if "futures" in normalized and "future" not in normalized:
            normalized["future"] = normalized["futures"]
        if "cont_futures" in normalized and "cont_future" not in normalized:
            normalized["cont_future"] = normalized["cont_futures"]

        # If a futures provider is configured but continuous futures is not, route cont_future to the
        # same provider. This matches user expectations that "futures" covers both FUTURE and CONT_FUTURE.
        future_provider = normalized.get("future")
        if future_provider and "cont_future" not in normalized:
            normalized["cont_future"] = future_provider

        crypto_provider = normalized.get("crypto")
        if crypto_provider and "crypto_future" not in normalized:
            normalized["crypto_future"] = crypto_provider

        normalized.setdefault("default", "thetadata")
        return normalized

    def _provider_spec_for_asset(self, asset: Asset) -> ProviderSpec:
        if getattr(self, "_registry", None) is None:
            # Defensive: some unit tests construct the router via __new__ without running __init__.
            self._registry = _ProviderRegistry(self)
        asset_type = _normalize_asset_type(getattr(asset, "asset_type", ""))
        if asset_type == "crypto_future":
            raw = self._routing.get("crypto_future") or self._routing.get("crypto") or self._routing.get("default") or "thetadata"
        else:
            raw = self._routing.get(asset_type) or self._routing.get("default") or "thetadata"
        spec = self._registry.resolve_provider_spec(raw)
        exchange_hint = getattr(self, "_ccxt_exchange_id_hint", None)
        if spec.provider == "public" and exchange_hint and asset_type in {"crypto", "crypto_future"}:
            exchange_id = _ccxt_exchange_id_from_token(str(exchange_hint))
            if exchange_id is None:
                raise RoutingProviderError(f"Unknown CCXT exchange_id {exchange_hint!r} for public crypto routing.")
            return ProviderSpec(provider="ccxt", ccxt_exchange_id=exchange_id, raw=raw)
        return spec

    @staticmethod
    def _frame_last_date(frame):
        if frame is None or not len(getattr(frame, "index", [])):
            return None
        index = pd.DatetimeIndex(frame.index)
        if index.tz is not None:
            index = index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
        return index.max().date()

    def unverified_dividend_symbols(self, current_date) -> set[str]:
        """Return stock symbols whose dividend lookup failed verification on ``current_date``."""
        record = getattr(self, "_routed_dividend_unverified_by_date", None)
        if record is not None and record[0] == current_date:
            return set(record[1])
        return set()

    def _mark_dividend_verification(self, current_date, asset, *, verified: bool) -> None:
        sym = getattr(asset, "symbol", str(asset))
        record = getattr(self, "_routed_dividend_unverified_by_date", None)
        if record is None or record[0] != current_date:
            record = (current_date, set())
            self._routed_dividend_unverified_by_date = record
        if verified:
            record[1].discard(sym)
        else:
            record[1].add(sym)

    def get_yesterday_dividends(self, assets, quote=None):
        """Return each asset's dividend for the current backtest date from the provider of its bars.

        WHY (2026-09-25): this class inherited ThetaData's override, which asks the ThetaData
        corporate-actions API for every stock, including stocks whose bars come from IBKR.
        ThetaData is switched off (2026-09-23), every lookup failed quietly, and every BotSpot
        Auto stock backtest got zero dividends: a 400 TLT + 50 SPY hold from June to August
        2026 kept its cash flat. IBKR daily bars already carry the dividend on its ex-date
        (`ibkr_helper._append_equity_corporate_actions_daily`), so only assets routed to
        ThetaData still ask ThetaData.

        Alpaca-routed stocks correctly get no cash dividend: the routed Alpaca source keeps
        AlpacaBacktesting's default auto_adjust=True, which requests adjustment="all" bars, so
        dividends are already in the price series. Crediting cash on top would count them twice.
        Polygon bars are split-adjusted only and carry no dividend column, so Polygon-routed stocks
        read dividends from corporate actions. Assets other than stocks pay none and are not looked up.
        """
        theta_assets = []
        routed_assets = []
        corporate_action_assets = []
        result = {}
        for asset in assets:
            # Only stocks (and ETFs) pay dividends. Looking up anything else made the router
            # download daily bars nobody asked for (futures daily bars come from hourly downloads).
            if _normalize_asset_type(getattr(asset, "asset_type", "")) != "stock":
                result[asset] = 0.0
                continue
            try:
                provider = self._provider_spec_for_asset(asset).provider
            except Exception:
                provider = "thetadata"
            if provider == "thetadata":
                theta_assets.append(asset)
            elif provider == "alpaca":
                result[asset] = 0.0  # adjustment="all": dividends are already in the prices
            elif provider == "polygon":
                corporate_action_assets.append(asset)  # split-adjusted only, no dividend column
            else:
                routed_assets.append(asset)

        if theta_assets:
            result.update(dict(super().get_yesterday_dividends(theta_assets, quote=quote).items()))
        if corporate_action_assets:
            result.update(self._corporate_action_dividends(corporate_action_assets))
        if not routed_assets:
            return AssetsMapping(result)

        current_date = self._datetime.date() if hasattr(self._datetime, "date") else self._datetime
        cache = getattr(self, "_routed_dividend_cache", None)
        if cache is None:
            cache = self._routed_dividend_cache = {}
        for asset in routed_assets:
            cached = cache.get(asset)
            # Rebuild when nothing is cached, or when the cached daily frame ended before today
            # and it has not been refreshed today yet. Checking once per simulated day matters:
            # an intraday strategy asks on every iteration, and a frame that stays short (IBKR has
            # no newer daily bar yet) was rescanned in full on every call (CodeRabbit, PR #1180).
            stale = cached is not None and (cached["last_date"] is None or current_date > cached["last_date"])
            if cached is None or (stale and cached["checked_date"] != current_date):
                frame = self._get_backtest_daily_corporate_action_frame(asset, quote=quote)
                frame_last = self._frame_last_date(frame)
                if frame is None or "dividend" not in frame.columns or frame_last is None or frame_last < current_date:
                    try:
                        # Loads or extends the native daily series; routed IBKR prefetches the
                        # whole window, so this is a cheap no-op once the series is fully loaded.
                        self.get_bars(
                            [asset], self._backtest_daily_corporate_action_length(), timestep="day", quote=quote
                        )
                    except Exception:
                        # This daily load enriches dividend accounting, not the
                        # strategy's requested minute-price series. Preserve the
                        # warning and retry later; do not invent a verified zero.
                        from lumibot.tools.ibkr_history_health import record_optional_corporate_action_issue
                        record_optional_corporate_action_issue(
                            symbol=asset.symbol, when=ibkr_helper._ibkr_history_now_utc())
                        logger.warning("Optional dividend history unavailable for %s; cash dividends "
                                       "remain unverified.", asset.symbol)
                        self._mark_dividend_verification(current_date, asset, verified=False)
                        result[asset] = 0.0
                        continue
                    frame = self._get_backtest_daily_corporate_action_frame(asset, quote=quote)
                if frame is not None and frame.attrs.get("actions_verified") is False:
                    # Data repair may fill action NaNs numerically; its frame
                    # marker still means unknown, never a verified zero ledger.
                    # Try optional enrichment at most once per simulated day.
                    attempts = getattr(self, "_routed_unverified_action_dates", None)
                    if attempts is None:
                        attempts = self._routed_unverified_action_dates = {}
                    if attempts.get(asset) == current_date:
                        result[asset] = 0.0
                        continue
                    attempts[asset] = current_date
                    try:
                        actions = ibkr_helper._get_cached_equity_actions(
                            asset.symbol, last_needed_datetime=getattr(self, "datetime_end", self._datetime))
                        frame, _ = ibkr_helper._append_equity_corporate_actions_daily(
                            frame, asset, actions=actions)
                        if frame.attrs.get("actions_verified") is False:
                            raise ValueError("Optional action coverage remains unverified")
                    except Exception:
                        from lumibot.tools.ibkr_history_health import record_optional_corporate_action_issue
                        record_optional_corporate_action_issue(
                            symbol=asset.symbol, when=ibkr_helper._ibkr_history_now_utc())
                        result[asset] = 0.0
                        continue
                by_date = {}
                if frame is not None and "dividend" in frame.columns and len(frame.index):
                    index = pd.DatetimeIndex(frame.index)
                    if index.tz is not None:
                        index = index.tz_convert(LUMIBOT_DEFAULT_PYTZ)
                    amounts = pd.to_numeric(frame["dividend"], errors="coerce").fillna(0.0).to_numpy()
                    for ts, amount in zip(index, amounts):
                        if amount > 0:
                            by_date[ts.date()] = float(amount)
                cached = {
                    "by_date": by_date,
                    "last_date": self._frame_last_date(frame),
                    "checked_date": current_date,
                }
                cache[asset] = cached
            self._mark_dividend_verification(current_date, asset, verified=True)
            dividend = cached["by_date"].get(current_date, 0.0)
            if dividend:
                logger.info(
                    "[ROUTED][DIVIDENDS] %s dividend on %s = %.6f",
                    getattr(asset, "symbol", asset),
                    current_date,
                    dividend,
                )
            result[asset] = dividend
        return AssetsMapping(result)

    def _corporate_action_dividends(self, assets) -> dict:
        """Dividends for assets whose bars carry none (Polygon: split-adjusted prices only).

        Uses the same free corporate-actions source that enriches IBKR daily stock bars
        (`ibkr_helper._get_cached_equity_actions`, split-adjusted cash amounts by ex-date).
        Only the current date's amount is read, so the full table is no lookahead.
        """
        current_date = self._datetime.date() if hasattr(self._datetime, "date") else self._datetime
        cache = getattr(self, "_corporate_action_dividend_cache", None)
        if cache is None:
            cache = self._corporate_action_dividend_cache = {}
        out = {}
        for asset in assets:
            symbol = str(getattr(asset, "symbol", "") or "").upper()
            by_date = cache.get(symbol)
            if by_date is None:
                by_date = {}
                try:
                    end = getattr(self, "datetime_end", None)
                    actions = ibkr_helper._get_cached_equity_actions(symbol, last_needed_datetime=end)
                    if actions is not None and not actions.empty and "Dividends" in actions.columns:
                        index = pd.DatetimeIndex(actions.index)
                        index = safe_tz_localize(index, LUMIBOT_DEFAULT_PYTZ)
                        amounts = pd.to_numeric(actions["Dividends"], errors="coerce").fillna(0.0).to_numpy()
                        for ts, amount in zip(index, amounts):
                            if amount > 0:
                                by_date[ts.date()] = by_date.get(ts.date(), 0.0) + float(amount)
                except Exception as exc:
                    raise RuntimeError(f"corporate_actions_unavailable: {symbol}") from exc
                cache[symbol] = by_date
            out[asset] = by_date.get(current_date, 0.0)
        return out

    def _update_pandas_data(
        self,
        asset,
        quote,
        length,
        timestep,
        start_dt=None,
        require_quote_data: bool = False,
        require_ohlc_data: bool = True,
        snapshot_only: bool = False,
        exchange: Optional[str] = None,
    ):
        asset_separated = asset
        quote_asset = quote if quote is not None else _DEFAULT_QUOTE_ASSET
        if isinstance(asset_separated, tuple):
            asset_separated, quote_asset = asset_separated

        eff_exch = exchange if exchange is not None else getattr(self, "_active_request_exchange", None)

        if self._is_strategy_supplied(asset_separated, quote_asset):
            # The strategy supplied this series itself: never ask a provider for it.
            self._record_strategy_data_route(asset_separated, quote_asset, timestep)
            return None

        provider_spec = self._provider_spec_for_asset(asset_separated)
        adapter = self._registry.adapter_for_spec(provider_spec)
        self._record_observed_route(
            asset_separated,
            provider_spec,
            timestep=timestep,
            feed_type="quote" if require_quote_data and not require_ohlc_data else "ohlc",
            quote_asset=quote_asset,
        )
        if isinstance(adapter, _IbkrRoutingAdapter):
            return adapter.update_pandas_data(
                asset=asset_separated,
                quote_asset=quote_asset,
                length=length,
                timestep=timestep,
                start_dt=start_dt,
                require_quote_data=require_quote_data,
                require_ohlc_data=require_ohlc_data,
                snapshot_only=snapshot_only,
                provider_spec=provider_spec,
                exchange=eff_exch,
            )
        return adapter.update_pandas_data(
            asset=asset_separated,
            quote_asset=quote_asset,
            length=length,
            timestep=timestep,
            start_dt=start_dt,
            require_quote_data=require_quote_data,
            require_ohlc_data=require_ohlc_data,
            snapshot_only=snapshot_only,
            provider_spec=provider_spec,
        )

    def _ibkr_futures_valuation_price(self, asset, quote=None, exchange=None):
        base = asset[0] if isinstance(asset, tuple) else asset
        quote_asset = asset[1] if isinstance(asset, tuple) else (quote or _DEFAULT_QUOTE_ASSET)
        eff_exch = exchange if exchange is not None else getattr(self, "_active_request_exchange", None)
        now = self.get_datetime()
        when = min(now, self.datetime_end) if self.datetime_end is not None else now
        # A daily candle describes the prior completed session, not the current
        # futures opening price. Reuse one native minute prefetch for exact marks.
        self._update_pandas_data(base, quote_asset, 2, "minute", start_dt=when, exchange=eff_exch)
        if self.datetime_end is not None:
            when = min(when, self.datetime_end)
        if eff_exch is not None:
            try:
                key, _ = self._build_dataset_keys(base, quote_asset, "minute", exchange=eff_exch)
            except TypeError:
                key, _ = self._build_dataset_keys(base, quote_asset, "minute")
        else:
            key, _ = self._build_dataset_keys(base, quote_asset, "minute")
        data = self._data_store.get(key)
        if data is None:
            self._sync_futures_contract_metadata(base, quote=quote_asset, exchange=eff_exch)
            return None
        self._sync_futures_contract_metadata(base, getattr(data, "asset", None), quote=quote_asset, exchange=eff_exch)
        lookup_when = when
        if not data.df.empty:
            max_ts = pd.Timestamp(data.df.index.max())
            when_ts = _align_timestamp_to_index_tz(when, max_ts)
            if max_ts < when_ts < max_ts + pd.Timedelta(minutes=1):
                # Sub-minute residue inside the latest minute bar [max_ts, max_ts + 1m):
                # evaluate at max_ts (bar open, zero look-ahead) instead of failing strict_end_check.
                lookup_when = max_ts.to_pydatetime()
            elif when_ts >= max_ts + pd.Timedelta(minutes=1):
                closed_mark = ibkr_helper.closed_futures_mark(
                    data.df, timestep="minute", when=when, symbol=getattr(base, "symbol", None),
                    reopen_grace=ibkr_helper.QUIET_REOPEN_GRACE)
                if closed_mark is not None:
                    return closed_mark
                feed_cutoff_end = getattr(self, "feed_cutoff_end", None)
                if feed_cutoff_end is not None:
                    cutoff_ts = _align_timestamp_to_index_tz(feed_cutoff_end, max_ts)
                    if (
                        cutoff_ts - pd.Timedelta(minutes=10) <= when_ts <= cutoff_ts + pd.Timedelta(minutes=1)
                        and (when_ts - max_ts) <= pd.Timedelta(minutes=10)
                    ):
                        lookup_when = max_ts.to_pydatetime()
                    else:
                        return None
                else:
                    return None
        try:
            price = data.get_last_price(lookup_when)
        except ValueError:
            price = None
        if price is not None:
            return price
        return ibkr_helper.closed_futures_mark(
                data.df, timestep="minute", when=when, symbol=getattr(base, "symbol", None),
                reopen_grace=ibkr_helper.QUIET_REOPEN_GRACE)

    def get_price_snapshot(self, asset, quote=None, timestep="minute", **kwargs):
        base = asset[0] if isinstance(asset, tuple) else asset
        req_exch = kwargs.get("exchange")
        if (self._provider_spec_for_asset(base).provider == "ibkr"
                and _normalize_asset_type(getattr(base, "asset_type", "")) in {"future", "cont_future"}):
            price = self._ibkr_futures_valuation_price(asset, quote=quote, exchange=req_exch)
            return None if price is None else {"price": price, "last_trade_price": price}
        if (self._provider_spec_for_asset(base).provider == "ibkr"
                and _normalize_asset_type(getattr(base, "asset_type", "")) in {"stock", "equity", "index"}
                and getattr(self, "_timestep", None) != "day"
                and self._has_loaded_intraday_series(base, quote)):
            # IBKR Trades snapshots carry a forming candle's final OHLC. The
            # point-in-time last-price reader uses its open until it completes.
            price = self.get_last_price(asset, timestep=timestep, quote=quote, exchange=req_exch)
            return None if price is None else {"close": price, "price": price, "last_trade_price": price}
        prev_exch = getattr(self, "_active_request_exchange", None)
        self._active_request_exchange = req_exch
        try:
            return super().get_price_snapshot(asset, timestep=timestep, quote=quote, **kwargs)
        finally:
            self._active_request_exchange = prev_exch

    def get_last_price(self, asset, timestep="minute", quote=None, exchange=None, **kwargs):
        """Align routed daily backtests away from minute bars for performance.

        ThetaDataBacktestingPandas already aligns get_last_price() to day bars when the data source
        is running in daily cadence. For non-Theta routed providers, infer "safe to align" using the
        same guardrail: only when we have not observed intraday cadence.
        """
        try:
            dt = self.get_datetime()
            self._update_cadence_from_dt(dt)
        except Exception:
            pass

        try:
            spec = self._provider_spec_for_asset(asset if not isinstance(asset, tuple) else asset[0])
        except Exception:
            spec = ProviderSpec(provider="thetadata")

        base = asset[0] if isinstance(asset, tuple) else asset
        if (spec.provider == "ibkr"
                and _normalize_asset_type(getattr(base, "asset_type", "")) in {"future", "cont_future"}):
            return self._ibkr_futures_valuation_price(asset, quote=quote, exchange=exchange)

        if spec.provider != "thetadata" and timestep == "minute":
            asset_obj = asset if not isinstance(asset, tuple) else asset[0]
            asset_type = str(getattr(asset_obj, "asset_type", "") or "").strip().lower()
            if "." in asset_type:
                asset_type = asset_type.split(".")[-1]
            prefer_native_day = bool(getattr(self, "PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX", False))
            source_timestep = str(getattr(self, "_timestep", "") or "").strip().lower()
            if asset_type not in {"crypto", "crypto_future"} and not self._has_loaded_intraday_series(asset_obj, quote):
                if prefer_native_day and asset_type in {"stock", "equity", "index"}:
                    if not self._stock_index_runs_intraday(source_timestep):
                        timestep = "day"
                elif _is_day_like_timestep(source_timestep):
                    timestep = "day"
                elif not bool(getattr(self, "_observed_intraday_cadence", False)) and bool(
                    getattr(self, "_effective_day_mode", False)
                ):
                    timestep = "day"

        price = super().get_last_price(asset, timestep=timestep, quote=quote, exchange=exchange, **kwargs)
        if (price is None and timestep == "minute" and not self._is_strategy_supplied(asset, quote)
                and self._is_routed_stock_index_minute_lookup(spec, base)):
            # The provider returned no intraday bars for this stock/index. Use the completed
            # daily close rather than nothing, and say so once: decisions then see the previous
            # session's close all day, not a moving price.
            self._warn_stock_index_minute_unavailable(base)
            price = super().get_last_price(asset, timestep="day", quote=quote, exchange=exchange, **kwargs)
        return price

    def _stock_index_runs_intraday(self, source_timestep: str) -> bool:
        """True when this run steps intraday, so stock/index prices must move intraday.

        Before 4.6.86 routed (non-Theta) stock and index point-in-time lookups were always
        pinned to daily bars. In an intraday run the price read at 10:00 and at 15:45 was then
        the same previous-session close all day (an index 0DTE strategy picked strikes off the
        prior close). Daily runs, and runs that have not shown intraday cadence, keep daily bars.
        """
        if _is_day_like_timestep(source_timestep):
            return False
        return bool(getattr(self, "_observed_intraday_cadence", False))

    def _is_routed_stock_index_minute_lookup(self, spec, base) -> bool:
        if spec is None or spec.provider == "thetadata":
            return False
        if _normalize_asset_type(getattr(base, "asset_type", "")) not in {"stock", "equity", "index"}:
            return False
        if not bool(getattr(self, "PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX", False)):
            return False
        return self._stock_index_runs_intraday(str(getattr(self, "_timestep", "") or "").strip().lower())

    def _warn_stock_index_minute_unavailable(self, base) -> None:
        warned = self.__dict__.setdefault("_stock_index_minute_unavailable_warned", set())
        key = (getattr(base, "symbol", None), str(getattr(base, "asset_type", "")))
        if key in warned:
            return
        warned.add(key)
        logger.warning(
            "[ROUTED][INTRADAY_UNAVAILABLE] No intraday bars for %s; using the last completed "
            "daily close, so this price does not move during the session.",
            getattr(base, "symbol", base),
        )

    def get_quote(self, asset, quote=None, exchange=None, timestep="minute", **kwargs):
        """Align routed quote lookups away from minute bars in daily non-Theta runs.

        In daily stock/index backtests routed to IBKR, market-order fills can call get_quote()
        and trigger expensive minute history downloads. When we have day-cadence evidence and
        no intraday cadence observed, align quote requests to day bars for non-Theta providers.
        """
        try:
            dt = self.get_datetime()
            self._update_cadence_from_dt(dt)
        except Exception:
            pass

        try:
            spec = self._provider_spec_for_asset(asset if not isinstance(asset, tuple) else asset[0])
        except Exception:
            spec = ProviderSpec(provider="thetadata")

        if spec.provider != "thetadata" and timestep == "minute":
            asset_obj = asset if not isinstance(asset, tuple) else asset[0]
            asset_type = str(getattr(asset_obj, "asset_type", "") or "").strip().lower()
            if "." in asset_type:
                asset_type = asset_type.split(".")[-1]
            prefer_native_day = bool(getattr(self, "PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX", False))
            source_timestep = str(getattr(self, "_timestep", "") or "").strip().lower()
            if asset_type not in {"crypto", "crypto_future"} and not self._has_loaded_intraday_series(asset_obj, quote):
                if prefer_native_day and asset_type in {"stock", "equity", "index"}:
                    if not self._stock_index_runs_intraday(source_timestep):
                        timestep = "day"
                elif _is_day_like_timestep(source_timestep):
                    timestep = "day"
                elif not bool(getattr(self, "_observed_intraday_cadence", False)) and bool(
                    getattr(self, "_effective_day_mode", False)
                ):
                    timestep = "day"

        # The snapshot fast path inherited from the ThetaData source asks ThetaData directly.
        # Intraday quotes for assets routed elsewhere use the normal routed quote path instead.
        # (Day-aligned snapshot requests never reach ThetaData; the parent falls back itself.)
        if spec.provider != "thetadata" and not _is_day_like_timestep(str(timestep or "")):
            kwargs.pop("snapshot_only", None)

        self._sync_futures_contract_metadata(asset, quote=quote, exchange=exchange)
        prev_exch = getattr(self, "_active_request_exchange", None)
        self._active_request_exchange = exchange
        try:
            result = super().get_quote(asset, quote=quote, exchange=exchange, timestep=timestep, **kwargs)
        finally:
            self._active_request_exchange = prev_exch
        self._sync_futures_contract_metadata(asset, quote=quote, exchange=exchange)
        base_asset = asset[0] if isinstance(asset, tuple) and asset else asset
        result_asset = getattr(result, "asset", None)
        if result is not None and result_asset is not None and result_asset is not base_asset:
            # Underlying quote caches may reuse a Quote object whose .asset carried an earlier
            # caller's explicit override (e.g. 77x). Clone the Quote shell bound to this caller's
            # synced asset without mutating the cached Quote or leaking overrides across callers.
            try:
                import copy as _copy

                cloned = _copy.copy(result)
                cloned.asset = base_asset
                return cloned
            except Exception:
                self._sync_futures_contract_metadata(result_asset, quote=quote, exchange=exchange)
        return result

    def _option_provider_spec(self) -> ProviderSpec:
        if getattr(self, "_registry", None) is None:
            self._registry = _ProviderRegistry(self)
        raw = self._routing.get("option") or self._routing.get("default") or "thetadata"
        return self._registry.resolve_provider_spec(raw)

    def get_chains(self, asset, quote=None, exchange=None):
        """Return option chains from the provider the routing map assigns to options.

        WHY (2026-11-17): this class inherited ThetaData's get_chains(), so a map routing
        "option" to another provider still asked ThetaData for chains. Chains now follow the
        option route. A provider that cannot supply chains raises a clear error; there is no
        silent fallback to another provider.
        """
        from lumibot.entities import Chains

        spec = self._option_provider_spec()
        if spec.provider == "thetadata":
            return super().get_chains(asset)
        adapter = self._registry.adapter_for_spec(spec)
        chain_fn = getattr(adapter, "get_chains", None)
        if chain_fn is None:
            raise RoutingProviderError(
                f"Options are routed to provider {spec.provider!r}, which cannot supply option chains "
                "in backtests. Route options to a provider that supports option chains."
            )
        chains = chain_fn(asset, quote=quote, exchange=exchange)
        if chains is None or isinstance(chains, Chains):
            return chains
        return Chains(chains)
