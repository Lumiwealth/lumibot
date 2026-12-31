import re
import threading
import weakref
from collections import OrderedDict, defaultdict
from datetime import timedelta
from decimal import Decimal
from typing import Union

import pandas as pd

from lumibot.data_sources import DataSourceBacktesting
from lumibot.entities import Asset, Bars, Data, Quote
from lumibot.tools.helpers import parse_timestep_qty_and_unit
from lumibot.tools.lumibot_logger import get_logger

_EVIDENCE_HANDOFF_LOCAL = threading.local()


def _clear_last_bars_evidence_slice() -> None:
    _EVIDENCE_HANDOFF_LOCAL.slice_handoff = None


def _pop_last_bars_evidence_slice(ds):
    handoff = getattr(_EVIDENCE_HANDOFF_LOCAL, "slice_handoff", None)
    _EVIDENCE_HANDOFF_LOCAL.slice_handoff = None
    if handoff is None:
        return None
    if handoff[0]() is not ds:
        return None
    return handoff[1:]

logger = get_logger(__name__)

# PERF: `find_asset_in_data_store()` is called in tight loops (often 200K+ times per backtest). It
# constructs `Asset("USD", "forex")` as the default quote on every call, which shows up as ~3s of
# pure `Asset.__init__` overhead in yappi profiles. Cache a module-level singleton so repeated
# lookups reuse the same object (Asset is effectively value-typed for USD/forex).
_USD_FOREX = Asset("USD", "forex")
_USD_CRYPTO = Asset("USD", "crypto")
_FUTURES_ASSET_TYPES = frozenset({
    Asset.AssetType.FUTURE,
    Asset.AssetType.CONT_FUTURE,
    "future",
    "cont_future",
})


class PandasData(DataSourceBacktesting):
    """
    PandasData is a Backtesting-only DataSource that uses a Pandas DataFrame (read from CSV) as the source of
    data for a backtest run. It is not possible to use this class to run a live trading strategy.
    """

    SOURCE = "PANDAS"
    # Provider-specific day-bar policy:
    #
    # Some providers (IBKR stock/index) require native day bars for correctness because provider-
    # specific day normalization/repairs are applied before storage. Others (e.g., Polygon) rely on
    # minute->day resampling and should continue to allow minute datasets to satisfy day requests.
    PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = False
    TIMESTEP_MAPPING = [
        {"timestep": "day", "representations": ["1D", "day"]},
        {"timestep": "minute", "representations": ["1M", "minute"]},
    ]

    def __init__(self, *args, pandas_data=None, auto_adjust=True, allow_option_quote_fallback: bool = False, **kwargs):
        super().__init__(*args, **kwargs)
        self.option_quote_fallback_allowed = allow_option_quote_fallback
        self.name = "pandas"
        self.pandas_data = self._set_pandas_data_keys(pandas_data)
        # Supplied Data objects already specify their bar frequency. A daily
        # strategy must not relabel their minute index as daily observations.
        # Routed providers can still declare their own cadence policy.
        if not hasattr(self, "_timestep_explicit"):
            self._timestep_explicit = bool(self.pandas_data)
        self.auto_adjust = auto_adjust
        self._data_store = self.pandas_data
        self._date_index = None
        self._date_supply = None
        self._timestep = "minute"
        # PERF: `find_asset_in_data_store()` is called in tight loops (quotes + history). Cache the
        # resolved key for repeated `(asset, quote, timestep)` lookups within a backtest run.
        self._find_asset_in_data_store_cache = {}
        # PERF: When a lookup misses, the missing-asset warning fires once per iteration. On a 1-min
        # futures backtest that's ~65K warnings and ~4s of LumibotLogger overhead. Gate the warning
        # to first-encounter per (asset, timestep) so it still surfaces the problem once.
        self._missing_asset_warned = set()
        # Remember resolved futures contract metadata (multiplier, min_tick) so recreating
        # Asset("MGC", CONT_FUTURE) across cache hits or order submissions never resets back to 1x.
        self._futures_contract_metadata = {}
        self._futures_root_metadata = {}
        self._futures_metadata_revision = 0
        for _data in self._data_store.values():
            if _data is not None and hasattr(_data, "asset"):
                self._record_futures_contract_metadata(_data.asset, quote=getattr(_data, "quote", None))

    @staticmethod
    def _normalize_futures_quote_key(quote=None, asset=None) -> str:
        """Normalize quote currency into an uppercase futures metadata scope key (default USD)."""
        q = quote
        if q is None and isinstance(asset, tuple) and len(asset) >= 2:
            q = asset[1]
        if q is None:
            return "USD"
        if isinstance(q, str):
            sym = q.strip().upper()
            return sym or "USD"
        sym = str(getattr(q, "symbol", "") or "").strip().upper()
        return sym or "USD"

    @staticmethod
    def _normalize_futures_exchange_key(exchange=None, fallback_exchange=None) -> str:
        """Normalize exchange/venue into an uppercase futures metadata scope key (default AUTO)."""
        raw = exchange if exchange is not None else fallback_exchange
        if raw is None:
            return "AUTO"
        exch = str(raw).strip().upper()
        return exch or "AUTO"

    @classmethod
    def _store_entry_futures_scope(cls, store_key, data_obj, fallback_exchange=None) -> tuple[str, str]:
        """Extract ``(quote_key, exchange_key)`` for an entry in ``_data_store``."""
        s_quote = getattr(data_obj, "quote", None) if data_obj is not None else None
        if s_quote is None and isinstance(store_key, tuple) and len(store_key) >= 2 and isinstance(store_key[1], Asset):
            s_quote = store_key[1]
        quote_key = cls._normalize_futures_quote_key(s_quote)
        s_exch = None
        if isinstance(store_key, tuple):
            if len(store_key) >= 4 and isinstance(store_key[3], str):
                s_exch = store_key[3]
            elif len(store_key) == 3 and isinstance(store_key[2], str):
                k2 = store_key[2].strip().lower()
                is_cadence = bool(
                    k2
                    and re.fullmatch(
                        r"(?:second|seconds|sec|secs|minute|minutes|min|mins|hour|hours|hr|hrs|day|days|"
                        r"\d+\s*(?:s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days))",
                        k2,
                    )
                )
                if k2 and not is_cadence:
                    s_exch = store_key[2]
        exchange_key = cls._normalize_futures_exchange_key(s_exch, fallback_exchange)
        return quote_key, exchange_key

    @staticmethod
    def _futures_asset_type(asset) -> str:
        raw = str(getattr(asset, "asset_type", "") or "").strip().lower()
        if "." in raw:
            raw = raw.split(".")[-1]
        return raw

    @staticmethod
    def _valid_futures_multiplier(value):
        if value is None or isinstance(value, bool):
            return None
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        if not (numeric > 0 and numeric != 1.0):
            return None
        return int(numeric) if numeric.is_integer() else numeric

    @staticmethod
    def _valid_futures_min_tick(value):
        if value is None or isinstance(value, bool):
            return None
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        if not (numeric > 0):
            return None
        return numeric

    @classmethod
    def _has_explicit_futures_multiplier(cls, asset) -> bool:
        raw_mult = getattr(asset, "multiplier", None)
        if getattr(asset, "_explicit_multiplier", False):
            if raw_mult is not None and not isinstance(raw_mult, bool):
                try:
                    if float(raw_mult) > 0:
                        return getattr(asset, "_lumibot_auto_synced_multiplier", None) != raw_mult
                except (TypeError, ValueError):
                    pass
        val = cls._valid_futures_multiplier(raw_mult)
        if val is None:
            return False
        return getattr(asset, "_lumibot_auto_synced_multiplier", None) != val

    @classmethod
    def _has_explicit_futures_min_tick(cls, asset) -> bool:
        val = cls._valid_futures_min_tick(getattr(asset, "min_tick", None))
        if val is None:
            return False
        return getattr(asset, "_lumibot_auto_synced_min_tick", None) != val

    def _record_futures_metadata_values(
        self,
        asset,
        *,
        multiplier=None,
        min_tick=None,
        overwrite_mult: bool = False,
        overwrite_tick: bool = False,
        quote=None,
        exchange=None,
    ) -> None:
        """Record authoritative non-default futures multiplier and min_tick values scoped by quote and venue."""
        base = asset[0] if isinstance(asset, tuple) and asset else asset
        if not isinstance(base, Asset):
            return
        asset_type = self._futures_asset_type(base)
        if asset_type not in {"future", "cont_future"}:
            return
        symbol = str(getattr(base, "symbol", "") or "").strip().upper()
        if not symbol:
            return
        mult = self._valid_futures_multiplier(multiplier)
        tick = self._valid_futures_min_tick(min_tick)
        if mult is None and tick is None:
            return
        quote_key = self._normalize_futures_quote_key(quote, asset)
        default_exch = self.__dict__.get("exchange")
        exchange_key = self._normalize_futures_exchange_key(exchange, default_exch)
        exact_store = self.__dict__.setdefault("_futures_contract_metadata", {})
        root_store = self.__dict__.setdefault("_futures_root_metadata", {})
        base_exp = getattr(base, "expiration", None)
        exact_key = (symbol, asset_type, base_exp, quote_key, exchange_key)
        root_key = (symbol, quote_key, exchange_key)
        prev_mult, prev_tick = exact_store.get(exact_key, (None, None))
        new_exact = (
            mult if (overwrite_mult and mult is not None) else (prev_mult if prev_mult is not None else mult),
            tick if (overwrite_tick and tick is not None) else (prev_tick if prev_tick is not None else tick),
        )
        changed = new_exact != (prev_mult, prev_tick)
        if changed:
            exact_store[exact_key] = new_exact

        # Determine distinct dated expiries recorded for this (symbol, quote, venue) scope so
        # multi-expiry contracts (e.g. March vs June) never overwrite each other's terms.
        dated_exps = {
            key_item[2]
            for key_item in exact_store
            if (
                isinstance(key_item, tuple)
                and len(key_item) == 5
                and key_item[0] == symbol
                and key_item[3] == quote_key
                and key_item[4] == exchange_key
                and key_item[2] is not None
            )
        }
        single_dated_scope = len(dated_exps) <= 1

        if (overwrite_mult and mult is not None) or (overwrite_tick and tick is not None):
            for key_item, (k_mult, k_tick) in list(exact_store.items()):
                if not (
                    isinstance(key_item, tuple)
                    and len(key_item) == 5
                    and key_item[0] == symbol
                    and key_item[3] == quote_key
                    and key_item[4] == exchange_key
                ):
                    continue
                k_exp = key_item[2]
                # Never overwrite a DIFFERENT dated expiry's contract terms. Propagate between a
                # dated contract and continuous (expiration=None) only when at most one expiry
                # exists in this (symbol, quote, venue) scope.
                if k_exp != base_exp:
                    if base_exp is not None and k_exp is not None:
                        continue
                    if not single_dated_scope:
                        continue
                updated_item = (
                    mult if (overwrite_mult and mult is not None) else k_mult,
                    tick if (overwrite_tick and tick is not None) else k_tick,
                )
                if updated_item != (k_mult, k_tick):
                    exact_store[key_item] = updated_item
                    changed = True
            store = getattr(self, "_data_store", None)
            if isinstance(store, dict):
                for s_key, data_obj in list(store.items()):
                    s_quote_key, s_exchange_key = self._store_entry_futures_scope(
                        s_key, data_obj, fallback_exchange=default_exch
                    )
                    if s_quote_key != quote_key or s_exchange_key != exchange_key:
                        continue
                    for cand in (
                        getattr(data_obj, "asset", None) if data_obj is not None else None,
                        s_key[0] if isinstance(s_key, tuple) and s_key else s_key,
                    ):
                        c_base = cand[0] if isinstance(cand, tuple) and cand else cand
                        if not (
                            isinstance(c_base, Asset)
                            and self._futures_asset_type(c_base) in {"future", "cont_future"}
                            and str(getattr(c_base, "symbol", "") or "").strip().upper() == symbol
                        ):
                            continue
                        c_exp = getattr(c_base, "expiration", None)
                        if c_exp != base_exp:
                            if base_exp is not None and c_exp is not None:
                                continue
                            if not single_dated_scope:
                                continue
                        if overwrite_mult and mult is not None:
                            try:
                                if c_base.multiplier != mult:
                                    c_base.multiplier = mult
                                    changed = True
                            except Exception:
                                pass
                        if overwrite_tick and tick is not None:
                            try:
                                if getattr(c_base, "min_tick", None) != tick:
                                    setattr(c_base, "min_tick", tick)
                                    changed = True
                            except Exception:
                                pass

        # Maintain root_store strictly as an unambiguous default for (symbol, quote, venue):
        # if multiple expiries in this scope carry distinct terms, clear the ambiguous root entry.
        distinct_mults = set()
        distinct_ticks = set()
        for key_item, (k_mult, k_tick) in exact_store.items():
            if (
                isinstance(key_item, tuple)
                and len(key_item) == 5
                and key_item[0] == symbol
                and key_item[3] == quote_key
                and key_item[4] == exchange_key
            ):
                if k_mult is not None:
                    distinct_mults.add(k_mult)
                if k_tick is not None:
                    distinct_ticks.add(k_tick)
        prev_root = root_store.get(root_key)
        new_root_mult = next(iter(distinct_mults)) if len(distinct_mults) == 1 else None
        new_root_tick = next(iter(distinct_ticks)) if len(distinct_ticks) == 1 else None
        new_root = (new_root_mult, new_root_tick) if (new_root_mult is not None or new_root_tick is not None) else None
        if new_root != prev_root:
            if new_root is None:
                root_store.pop(root_key, None)
            else:
                root_store[root_key] = new_root
            changed = True

        if changed:
            self._futures_metadata_revision = self.__dict__.get("_futures_metadata_revision", 0) + 1

    def _record_futures_contract_metadata(self, asset, *, quote=None, exchange=None) -> None:
        """Record non-default futures multiplier and min_tick from an authoritative stored Asset."""
        base = asset[0] if isinstance(asset, tuple) and asset else asset
        if not isinstance(base, Asset):
            return
        self._record_futures_metadata_values(
            base,
            multiplier=getattr(base, "multiplier", None),
            min_tick=getattr(base, "min_tick", None),
            quote=quote if quote is not None else (asset[1] if isinstance(asset, tuple) and len(asset) >= 2 else None),
            exchange=exchange,
        )

    def _lookup_scoped_futures_metadata(
        self,
        *,
        symbol: str,
        asset_type: str,
        expiration,
        quote_key: str,
        exchange_key: str,
    ) -> tuple[object, object]:
        """Look up ``(multiplier, min_tick)`` strictly within *quote_key* and compatible venue."""
        exact_store = self.__dict__.setdefault("_futures_contract_metadata", {})
        root_store = self.__dict__.setdefault("_futures_root_metadata", {})
        mult, tick = exact_store.get((symbol, asset_type, expiration, quote_key, exchange_key), (None, None))
        if mult is None or tick is None:
            r_mult, r_tick = root_store.get((symbol, quote_key, exchange_key), (None, None))
            if mult is None:
                mult = r_mult
            if tick is None:
                tick = r_tick
        if (mult is None or tick is None) and exchange_key != "AUTO":
            # A specific venue may fall back to an AUTO-scoped entry for the exact same currency,
            # never to a different named venue or a different currency.
            a_mult, a_tick = exact_store.get((symbol, asset_type, expiration, quote_key, "AUTO"), (None, None))
            if mult is None:
                mult = a_mult
            if tick is None:
                tick = a_tick
            if mult is None or tick is None:
                ar_mult, ar_tick = root_store.get((symbol, quote_key, "AUTO"), (None, None))
                if mult is None:
                    mult = ar_mult
                if tick is None:
                    tick = ar_tick
        if (mult is None or tick is None) and exchange_key == "AUTO":
            # An unspecified venue may inherit from same-currency entries when unambiguous across venues.
            cand_mults = set()
            cand_ticks = set()
            for key_item, (k_mult, k_tick) in exact_store.items():
                if (
                    isinstance(key_item, tuple)
                    and len(key_item) == 5
                    and key_item[0] == symbol
                    and key_item[1] == asset_type
                    and key_item[2] == expiration
                    and key_item[3] == quote_key
                ):
                    if k_mult is not None:
                        cand_mults.add(k_mult)
                    if k_tick is not None:
                        cand_ticks.add(k_tick)
            if mult is None and len(cand_mults) == 1:
                mult = next(iter(cand_mults))
            if tick is None and len(cand_ticks) == 1:
                tick = next(iter(cand_ticks))
            if mult is None or tick is None:
                root_mults = set()
                root_ticks = set()
                for key_item, (k_mult, k_tick) in root_store.items():
                    if (
                        isinstance(key_item, tuple)
                        and len(key_item) == 3
                        and key_item[0] == symbol
                        and key_item[1] == quote_key
                    ):
                        if k_mult is not None:
                            root_mults.add(k_mult)
                        if k_tick is not None:
                            root_ticks.add(k_tick)
                if mult is None and len(root_mults) == 1:
                    mult = next(iter(root_mults))
                if tick is None and len(root_ticks) == 1:
                    tick = next(iter(root_ticks))
        return mult, tick

    def _resolve_authoritative_futures_storage_asset(
        self,
        asset,
        *,
        existing_asset=None,
        frame=None,
        caller_had_explicit_mult: bool = False,
        caller_had_explicit_tick: bool = False,
        quote=None,
        exchange=None,
    ):
        """Return a canonical Asset for ``_data_store`` that never leaks caller overrides.

        Priority for authoritative contract metadata:
        1. Provider-populated ``frame.attrs`` (``ibkr_contract_multiplier`` / ``ibkr_contract_min_tick``)
        2. Existing stored ``Data.asset`` or previously recorded authoritative metadata for the same
           ``(symbol, quote, exchange)`` scope
        3. Values populated onto ``asset`` by the provider fetch (only when the caller did NOT
           already supply an explicit non-default override before the fetch).

        The caller's own ``asset`` keeps any explicit override intact; missing defaults on
        ``asset`` are still synced from the authoritative metadata.
        """
        if not isinstance(asset, Asset):
            return asset
        asset_type = self._futures_asset_type(asset)
        if asset_type not in {"future", "cont_future"}:
            return asset

        quote_key = self._normalize_futures_quote_key(quote, asset)
        exchange_key = self._normalize_futures_exchange_key(exchange, self.__dict__.get("exchange"))

        attrs = getattr(frame, "attrs", None) if frame is not None else None
        auth_mult = self._valid_futures_multiplier(attrs.get("ibkr_contract_multiplier")) if isinstance(attrs, dict) else None
        auth_tick = self._valid_futures_min_tick(attrs.get("ibkr_contract_min_tick")) if isinstance(attrs, dict) else None
        has_attr_mult = auth_mult is not None
        has_attr_tick = auth_tick is not None

        if existing_asset is not None:
            self._record_futures_contract_metadata(existing_asset, quote=quote_key, exchange=exchange_key)
            if auth_mult is None:
                auth_mult = self._valid_futures_multiplier(getattr(existing_asset, "multiplier", None))
            if auth_tick is None:
                auth_tick = self._valid_futures_min_tick(getattr(existing_asset, "min_tick", None))

        symbol = str(getattr(asset, "symbol", "") or "").strip().upper()
        if symbol and (auth_mult is None or auth_tick is None):
            c_mult, c_tick = self._lookup_scoped_futures_metadata(
                symbol=symbol,
                asset_type=asset_type,
                expiration=getattr(asset, "expiration", None),
                quote_key=quote_key,
                exchange_key=exchange_key,
            )
            if auth_mult is None:
                auth_mult = c_mult
            if auth_tick is None:
                auth_tick = c_tick

        if auth_mult is None and not caller_had_explicit_mult:
            auth_mult = self._valid_futures_multiplier(getattr(asset, "multiplier", None))
        if auth_tick is None and not caller_had_explicit_tick:
            auth_tick = self._valid_futures_min_tick(getattr(asset, "min_tick", None))

        if auth_mult is not None or auth_tick is not None:
            self._record_futures_metadata_values(
                asset,
                multiplier=auth_mult,
                min_tick=auth_tick,
                overwrite_mult=has_attr_mult,
                overwrite_tick=has_attr_tick,
                quote=quote_key,
                exchange=exchange_key,
            )

        # Populate default or previously auto-synced fields on the caller's asset without
        # overwriting explicit caller-supplied overrides.
        if not caller_had_explicit_mult and auth_mult is not None and (
            has_attr_mult
            or getattr(asset, "multiplier", None) in (None, 0, 1)
            or not self._has_explicit_futures_multiplier(asset)
        ):
            try:
                asset.multiplier = auth_mult
                setattr(asset, "_lumibot_auto_synced_multiplier", auth_mult)
            except Exception:
                pass
        if not caller_had_explicit_tick and auth_tick is not None and (
            has_attr_tick
            or getattr(asset, "min_tick", None) in (None, 0)
            or not self._has_explicit_futures_min_tick(asset)
        ):
            try:
                setattr(asset, "min_tick", auth_tick)
                setattr(asset, "_lumibot_auto_synced_min_tick", auth_tick)
            except Exception:
                pass

        # Always store a detached canonical Asset copy for futures/cont_future so caller-side
        # overrides or post-fetch in-place mutations on the caller's Asset can never alias or
        # poison _data_store metadata for subsequent lookups or fills.
        storage_asset = Asset(
            asset.symbol,
            asset_type=asset.asset_type,
            expiration=getattr(asset, "expiration", None),
            multiplier=auth_mult,
            leverage=getattr(asset, "leverage", 1),
            auto_expiry=getattr(asset, "auto_expiry", None),
        )
        try:
            setattr(storage_asset, "_explicit_multiplier", False)
            if auth_mult is not None:
                setattr(storage_asset, "_lumibot_auto_synced_multiplier", auth_mult)
        except Exception:
            pass
        if auth_tick is not None:
            try:
                setattr(storage_asset, "min_tick", auth_tick)
                setattr(storage_asset, "_lumibot_auto_synced_min_tick", auth_tick)
            except Exception:
                pass
        return storage_asset

    def _sync_futures_contract_metadata(self, asset, source_asset=None, *, quote=None, exchange=None) -> None:
        """Propagate known futures multiplier/min_tick onto recreated Asset instances.

        Strictly scoped by ``(quote, exchange)`` so distinct currencies or venues sharing a root
        symbol never overwrite or cross-contaminate one another. Never overwrites an explicit
        caller-supplied non-default multiplier or positive min_tick, and never records a caller's
        override into shared provider metadata.
        """
        base = asset[0] if type(asset) is tuple and asset else asset
        if type(base) is not Asset and not isinstance(base, Asset):
            return
        raw_at = base.asset_type
        if raw_at is Asset.AssetType.CONT_FUTURE:
            asset_type = "cont_future"
        elif raw_at is Asset.AssetType.FUTURE:
            asset_type = "future"
        elif type(raw_at) is Asset.AssetType:
            return
        elif raw_at in _FUTURES_ASSET_TYPES:
            asset_type = "cont_future" if raw_at == "cont_future" else "future"
        else:
            asset_type = self._futures_asset_type(base)
            if asset_type not in {"future", "cont_future"}:
                return

        self_dict = self.__dict__
        if quote is None:
            if type(asset) is tuple and len(asset) >= 2 and asset[1] is not None:
                quote_key = self._normalize_futures_quote_key(asset[1])
            else:
                quote_key = "USD"
        else:
            quote_key = self._normalize_futures_quote_key(quote)
        raw_exch = exchange if exchange is not None else self_dict.get("exchange")
        exchange_key = "AUTO" if not raw_exch else (str(raw_exch).strip().upper() or "AUTO")

        rev = self_dict.get("_futures_metadata_revision", 0)
        store_rev = self_dict.get("_data_store_revision", 0)
        src_base = source_asset[0] if type(source_asset) is tuple and source_asset else source_asset
        src_id = id(src_base) if src_base is not None else 0
        if src_base is not None and src_base is not base:
            sd = src_base.__dict__
            src_mult = sd.get("multiplier")
            src_tick = sd.get("min_tick")
            src_ident = (
                src_id,
                sd.get("symbol"),
                sd.get("asset_type"),
                sd.get("expiration"),
                sd.get("strike"),
                sd.get("right"),
                sd.get("underlying_asset"),
                src_mult,
                src_tick,
            )
        else:
            src_mult = None
            src_tick = None
            src_ident = None
        base_dict = base.__dict__
        base_mult = base_dict.get("multiplier")
        base_tick = base_dict.get("min_tick")
        base_explicit = base_dict.get("_explicit_multiplier", False)
        base_contract_ident = (
            base_dict.get("symbol"),
            raw_at,
            base_dict.get("expiration"),
            base_dict.get("strike"),
            base_dict.get("right"),
            base_dict.get("underlying_asset"),
        )
        state_token = (
            id(self),
            rev,
            store_rev,
            quote_key,
            exchange_key,
            src_ident,
            base_contract_ident,
            base_mult,
            base_tick,
            base_explicit,
        )
        if base_dict.get("_lumibot_synced_meta_state") == state_token:
            return

        symbol = str(getattr(base, "symbol", "") or "").strip().upper()
        if not symbol:
            return

        if src_base is not None and src_base is not base:
            rec_token = (id(self), rev, store_rev, quote_key, exchange_key, src_ident)
            if getattr(src_base, "_lumibot_recorded_meta_state", None) != rec_token:
                self._record_futures_contract_metadata(src_base, quote=quote_key, exchange=exchange_key)
                rev = self_dict.get("_futures_metadata_revision", 0)
                try:
                    setattr(
                        src_base,
                        "_lumibot_recorded_meta_state",
                        (id(self), rev, store_rev, quote_key, exchange_key, src_ident),
                    )
                except Exception:
                    pass

        explicit_mult = self._has_explicit_futures_multiplier(base)
        explicit_tick = self._has_explicit_futures_min_tick(base)
        if explicit_mult and explicit_tick:
            base_dict["_lumibot_synced_meta_state"] = (
                id(self),
                rev,
                self_dict.get("_data_store_revision", 0),
                quote_key,
                exchange_key,
                src_ident,
                base_contract_ident,
                base_dict.get("multiplier"),
                base_dict.get("min_tick"),
                base_dict.get("_explicit_multiplier", False),
            )
            return

        mult, tick = self._lookup_scoped_futures_metadata(
            symbol=symbol,
            asset_type=asset_type,
            expiration=getattr(base, "expiration", None),
            quote_key=quote_key,
            exchange_key=exchange_key,
        )

        if (mult is None or tick is None) and isinstance(src_base, Asset) and str(getattr(src_base, "symbol", "") or "").strip().upper() == symbol:
            if mult is None:
                mult = self._valid_futures_multiplier(src_mult)
            if tick is None:
                tick = self._valid_futures_min_tick(src_tick)

        if mult is None or tick is None:
            store = getattr(self, "_data_store", None)
            default_exch = self_dict.get("exchange")
            base_exp = getattr(base, "expiration", None)
            if isinstance(store, dict):
                fallback_mults = set()
                fallback_ticks = set()
                for s_key, data_obj in store.items():
                    candidate = getattr(data_obj, "asset", None)
                    cand_base = candidate[0] if isinstance(candidate, tuple) and candidate else candidate
                    if not isinstance(cand_base, Asset):
                        continue
                    if (
                        str(getattr(cand_base, "symbol", "") or "").strip().upper() == symbol
                        and self._futures_asset_type(cand_base) in {"future", "cont_future"}
                    ):
                        s_quote_key, s_exchange_key = self._store_entry_futures_scope(
                            s_key, data_obj, fallback_exchange=default_exch
                        )
                        if s_quote_key != quote_key:
                            continue
                        if exchange_key != "AUTO" and s_exchange_key != "AUTO" and s_exchange_key != exchange_key:
                            continue
                        cand_exp = getattr(cand_base, "expiration", None)
                        self._record_futures_contract_metadata(
                            cand_base, quote=s_quote_key, exchange=s_exchange_key
                        )
                        c_m = self._valid_futures_multiplier(getattr(cand_base, "multiplier", None))
                        c_t = self._valid_futures_min_tick(getattr(cand_base, "min_tick", None))
                        if base_exp is not None and cand_exp is not None:
                            if cand_exp != base_exp:
                                continue
                            if mult is None and c_m is not None:
                                mult = c_m
                            if tick is None and c_t is not None:
                                tick = c_t
                            if mult is not None and tick is not None:
                                break
                        else:
                            if c_m is not None:
                                fallback_mults.add(c_m)
                            if c_t is not None:
                                fallback_ticks.add(c_t)
                if mult is None and len(fallback_mults) == 1:
                    mult = next(iter(fallback_mults))
                if tick is None and len(fallback_ticks) == 1:
                    tick = next(iter(fallback_ticks))

        if not explicit_mult and mult is not None:
            try:
                base.multiplier = mult
                setattr(base, "_lumibot_auto_synced_multiplier", mult)
            except Exception:
                pass
        if not explicit_tick and tick is not None:
            try:
                setattr(base, "min_tick", tick)
                setattr(base, "_lumibot_auto_synced_min_tick", tick)
            except Exception:
                pass
        rev = self_dict.get("_futures_metadata_revision", 0)
        base_dict["_lumibot_synced_meta_state"] = (
            id(self),
            rev,
            self_dict.get("_data_store_revision", 0),
            quote_key,
            exchange_key,
            src_ident,
            base_contract_ident,
            base_dict.get("multiplier"),
            base_dict.get("min_tick"),
            base_dict.get("_explicit_multiplier", False),
        )

    @staticmethod
    def _set_pandas_data_keys(pandas_data):
        # OrderedDict tracks the LRU dataframes for when it comes time to do evictions.
        new_pandas_data = OrderedDict()

        def _get_new_pandas_data_key(data):
            # Always save the asset as a tuple of Asset and quote
            if isinstance(data.asset, tuple):
                return data.asset
            elif isinstance(data.asset, Asset):
                # If quote is not specified, use USD as the quote
                if data.quote is None:
                    # Warn that USD is being used as the quote
                    logger.warning(f"No quote specified for {data.asset}. Using USD as the quote.")
                    return data.asset, Asset(symbol="USD", asset_type="forex")
                return data.asset, data.quote
            else:
                raise ValueError("Asset must be an Asset or a tuple of Asset and quote")

        # Check if pandas_data is a dictionary
        if isinstance(pandas_data, dict):
            for k, data in pandas_data.items():
                key = _get_new_pandas_data_key(data)
                new_pandas_data[key] = data

        # Check if pandas_data is a list
        elif isinstance(pandas_data, list):
            for data in pandas_data:
                key = _get_new_pandas_data_key(data)
                new_pandas_data[key] = data

        return new_pandas_data

    def load_data(self):
        self._data_store = self.pandas_data
        self._date_index = self.update_date_index()
        # Invalidate lookup caches and stale futures metadata whenever we reload/replace _data_store.
        self._find_asset_in_data_store_cache.clear()
        self._data_store_revision = getattr(self, "_data_store_revision", 0) + 1
        self.__dict__.get("_futures_contract_metadata", {}).clear()
        self.__dict__.get("_futures_root_metadata", {}).clear()
        self._futures_metadata_revision = self.__dict__.get("_futures_metadata_revision", 0) + 1
        for _data in self._data_store.values():
            if _data is not None and hasattr(_data, "asset"):
                self._record_futures_contract_metadata(_data.asset, quote=getattr(_data, "quote", None))

        if len(self._data_store.values()) > 0:
            self._timestep = list(self._data_store.values())[0].timestep

        pcal = self.get_trading_days_pandas()
        self._date_index = self.clean_trading_times(self._date_index, pcal)
        for _, data in self._data_store.items():
            data.repair_times_and_fill(self._date_index)
        return pcal

    def clean_trading_times(self, dt_index, pcal):
        """Fill gaps within trading days using the supplied market calendar.

        Parameters
        ----------
        dt_index : pandas.DatetimeIndex
            Original datetime index.
        pcal : pandas.DataFrame
            Calendar with ``market_open`` and ``market_close`` columns indexed by date.

        Returns
        -------
        pandas.DatetimeIndex
            Cleaned index with one-minute frequency during market hours.
        """
        # Ensure the datetime index is in datetime format and drop duplicate timestamps
        dt_index = pd.to_datetime(dt_index).drop_duplicates()

        # Create a DataFrame with dt_index as the index and sort it
        df = pd.DataFrame(range(len(dt_index)), index=dt_index)
        df = df.sort_index()

        # Create a column for the date portion only (normalize to date, keeping as datetime64 type)
        df["dates"] = df.index.normalize()

        # Merge with the trading calendar on the 'dates' column to get market open/close times.
        # Use a left join to keep all rows from the original index.
        df = df.merge(
            pcal[["market_open", "market_close"]],
            left_on="dates",
            right_index=True,
            how="left"
        )

        if self._timestep == "minute":
            # Resample to a 1-minute frequency, using pad to fill missing times.
            # At this point, the index is unique so asfreq will work correctly.
            df = df.asfreq("1min", method="pad")

            # Filter to include only the rows that fall within market open and close times.
            result_index = df.loc[
                (df.index >= df["market_open"]) & (df.index <= df["market_close"])
            ].index
        else:
            result_index = df.index

        # Backtests should never iterate beyond the requested end bound. Keep any pre-start buffer
        # (needed for lookbacks), but drop dates strictly after `datetime_end` so daily pandas
        # backtests stop at the correct last trading day (see tests/test_momentum.py).
        if self.datetime_end is not None:
            result_index = result_index[result_index <= self.datetime_end]

        return result_index

    def get_trading_days_pandas(self):
        pcal = pd.DataFrame(self._date_index)

        if pcal.empty:
            # Create a dummy dataframe that spans the entire date range with market_open and market_close
            # set to 00:00:00 and 23:59:59 respectively.
            result = pd.DataFrame(
                index=pd.date_range(start=self.datetime_start, end=self.datetime_end, freq="D"),
                columns=["market_open", "market_close"],
            )
            result["market_open"] = result.index.floor("D")
            result["market_close"] = result.index.ceil("D") - pd.Timedelta("1s")
            return result

        else:
            pcal.columns = ["datetime"]
            # Normalize to date but keep as datetime64 type (not date objects)
            pcal["date"] = pcal["datetime"].dt.normalize()
            result = pcal.groupby("date").agg(
                market_open=(
                    "datetime",
                    "first",
                ),
                market_close=(
                    "datetime",
                    "last",
                ),
            )
            return result

    def get_assets(self):
        return list(self._data_store.keys())

    def get_asset_by_name(self, name):
        return [asset for asset in self.get_assets() if asset.name == name]

    def get_asset_by_symbol(self, symbol, asset_type=None):
        """Finds the assets that match the symbol. If type is specified
        finds the assets matching symbol and type.

        Parameters
        ----------
        symbol : str
            The symbol of the asset.
        asset_type : str
            Asset type. One of:
            - stock
            - future
            - option
            - forex

        Returns
        -------
        list of Asset
        """
        store_assets = self.get_assets()
        if asset_type is None:
            return [asset for asset in store_assets if asset.symbol == symbol]
        else:
            return [asset for asset in store_assets if (asset.symbol == symbol and asset.asset_type == asset_type)]

    def update_date_index(self):
        dt_index = None
        for asset, data in self._data_store.items():
            if dt_index is None:
                df = data.df
                dt_index = df.index
            else:
                dt_index = dt_index.join(data.df.index, how="outer")

        if dt_index is None:
            # Build a dummy index
            freq = "1min" if self._timestep == "minute" else "1D"
            dt_index = pd.date_range(start=self.datetime_start, end=self.datetime_end, freq=freq)

        else:
            if self.datetime_end < dt_index[0]:
                raise ValueError(
                    f"The ending date for the backtest was set for {self.datetime_end}. "
                    f"The earliest data entered is {dt_index[0]}. \nNo backtest can "
                    f"be run since there is no data before the backtest end date."
                )
            elif self.datetime_start > dt_index[-1]:
                raise ValueError(
                    f"The starting date for the backtest was set for {self.datetime_start}. "
                    f"The latest data entered is {dt_index[-1]}. \nNo backtest can "
                    f"be run since there is no data after the backtest start date."
                )

        return dt_index

    def get_last_price(self, asset, quote=None, exchange=None) -> Union[float, Decimal, None]:
        # Takes an asset and returns the last known price
        tuple_to_find = self.find_asset_in_data_store(asset, quote)

        data = self._data_store.get(tuple_to_find) if tuple_to_find is not None else None

        # If the asset is not yet cached, try a quick fetch using the current timestep
        # so daily-cadence strategies do not trigger minute downloads by default.
        if data is None:
            try:
                target_ts = self._timestep or self.MIN_TIMESTEP
                # Fetch a single bar to seed the cache
                self.get_historical_prices(asset, length=1, timestep=target_ts, quote=quote, exchange=exchange)
            except Exception:
                pass
            tuple_to_find = self.find_asset_in_data_store(asset, quote)
            data = self._data_store.get(tuple_to_find) if tuple_to_find is not None else None

        if data is not None:
            try:
                dt = self.get_datetime()
                price = data.get_last_price(dt)
                price = self._adjust_stale_daily_price_for_stock_split(data, price, dt)

                # Check if price is NaN
                if pd.isna(price):
                    # Provide more specific error message for index assets
                    if hasattr(asset, 'asset_type') and asset.asset_type == Asset.AssetType.INDEX:
                        logger.warning(
                            "Index asset `%s` returned a NaN price. This data source did not provide usable "
                            "index data for the requested window. Verify that index coverage and any required "
                            "subscriptions are enabled for the active provider.",
                            asset.symbol,
                        )
                    else:
                        logger.info(f"Error getting last price for {tuple_to_find}: price is NaN")
                    return None

                if price is None:
                    return None

                # Treat non-numeric or non-positive prices as missing data.
                try:
                    numeric_price = float(price)
                except (TypeError, ValueError):
                    logger.warning(
                        "Ignoring non-numeric price %r for %s; treating as missing data.",
                        price,
                        tuple_to_find,
                    )
                    return None

                if numeric_price <= 0:
                    logger.warning(
                        "Ignoring non-positive price %.4f for %s; treating as missing data.",
                        numeric_price,
                        tuple_to_find,
                    )
                    return None

                return price
            except Exception as e:
                logger.info(f"Error getting last price for {tuple_to_find}: {e}")
                return None
        else:
            # Provide more specific error message when asset not found in data store
            if hasattr(asset, 'asset_type') and asset.asset_type == Asset.AssetType.INDEX:
                logger.warning(
                    "The index asset `%s` does not exist or has no data in this data source. Verify that the "
                    "active provider supports index data for this symbol and that any required subscriptions "
                    "are enabled.",
                    asset.symbol,
                )
            return None

    def get_quote(self, asset, quote=None, exchange=None) -> Quote:
        """
        Get the latest quote for an asset.
        Returns a Quote object with bid, ask, last, and other fields if available.

        Parameters
        ----------
        asset : Asset object
            The asset for which the quote is needed.
        quote : Asset object, optional
            The quote asset for cryptocurrency pairs.
        exchange : str, optional
            The exchange to get the quote from.

        Returns
        -------
        Quote
            A Quote object with the quote information.
        """
        from lumibot.entities import Quote
        from lumibot.entities.quote import _source_timestamp

        # Takes an asset and returns the last known price
        tuple_to_find = self.find_asset_in_data_store(asset, quote)

        if tuple_to_find in self._data_store:
            data = self._data_store[tuple_to_find]
            dt = self.get_datetime()
            ohlcv_bid_ask_dict = data.get_quote(dt)
            if isinstance(ohlcv_bid_ask_dict, dict):
                for price_key in ("open", "high", "low", "close", "bid", "ask"):
                    if price_key in ohlcv_bid_ask_dict:
                        ohlcv_bid_ask_dict[price_key] = self._adjust_stale_daily_price_for_stock_split(
                            data,
                            ohlcv_bid_ask_dict.get(price_key),
                            dt,
                        )

            # Check if ohlcv_bid_ask_dict is NaN
            if pd.isna(ohlcv_bid_ask_dict):
                logger.info(f"Error getting ohlcv_bid_ask for {tuple_to_find}: ohlcv_bid_ask_dict is NaN")
                return Quote(asset=asset)

            for side_key in ("bid", "ask"):
                value = ohlcv_bid_ask_dict.get(side_key)
                if value is not None:
                    try:
                        numeric_value = float(value)
                    except (TypeError, ValueError):
                        numeric_value = value
                    if isinstance(numeric_value, (int, float)) and numeric_value <= 0:
                        ohlcv_bid_ask_dict[side_key] = None

            # Convert dictionary to Quote object
            return Quote(
                asset=asset,
                price=ohlcv_bid_ask_dict.get('close'),
                bid=ohlcv_bid_ask_dict.get('bid'),
                ask=ohlcv_bid_ask_dict.get('ask'),
                volume=ohlcv_bid_ask_dict.get('volume'),
                timestamp=dt,
                bid_size=ohlcv_bid_ask_dict.get('bid_size'),
                ask_size=ohlcv_bid_ask_dict.get('ask_size'),
                bid_time=_source_timestamp(ohlcv_bid_ask_dict.get('last_bid_time')),
                ask_time=_source_timestamp(ohlcv_bid_ask_dict.get('last_ask_time')),
                raw_data=ohlcv_bid_ask_dict
            )
        else:
            return Quote(asset=asset)

    def get_last_prices(self, assets, quote=None, exchange=None, **kwargs):
        result = {}
        for asset in assets:
            result[asset] = self.get_last_price(asset, quote=quote, exchange=exchange)
        return result

    @staticmethod
    def _fast_asset_cache_key(obj):
        if obj is None:
            return None
        if type(obj) is Asset:
            od = obj.__dict__
            if od.get("underlying_asset") is not None and od.get("_futures_underlier_key") is None:
                return None
            at = obj.asset_type
            right = obj.right
            return (
                "__A__",
                obj.symbol,
                at._value_ if type(at) is Asset.AssetType else at,
                obj.expiration,
                obj.strike,
                right._value_ if type(right) is Asset.OptionRight else right,
                obj.auto_expiry,
                obj.outcome,
                obj.chain_id,
                obj.token_address,
                od.get("_futures_underlier_key"),
            )
        if type(obj) is tuple and len(obj) == 2 and type(obj[0]) is Asset and (obj[1] is None or type(obj[1]) is Asset):
            k0 = PandasData._fast_asset_cache_key(obj[0])
            k1 = PandasData._fast_asset_cache_key(obj[1]) if obj[1] is not None else None
            if k0 is not None and (obj[1] is None or k1 is not None):
                return ("__T__", k0, k1)
        return None

    def find_asset_in_data_store(self, asset, quote=None, timestep=None):
        # PERF: Avoid rebuilding candidate lists and repeatedly probing `_data_store` when the same
        # `(asset, quote, timestep)` is requested every iteration (common in backtests).
        #
        # IMPORTANT: Do not treat a cached `None` as authoritative.
        #
        # Some backtesting data sources (notably ThetaDataBacktestingPandas) *mutate* `_data_store`
        # during the run by fetching/warming new datasets on-demand. If we cache "misses" (None),
        # a lookup performed *before* the dataset is fetched will poison all future lookups for that
        # `(asset, quote, timestep)` and make the freshly loaded data unreachable.
        cache_key = None
        try:
            cache_dict = self._find_asset_in_data_store_cache
            fast_a = self._fast_asset_cache_key(asset)
            fast_q = self._fast_asset_cache_key(quote) if quote is not None else None
            if fast_a is not None and (quote is None or fast_q is not None):
                cache_key = (fast_a, fast_q, timestep)
                cached = cache_dict.get(cache_key)
                if cached is None and cache_dict:
                    cached = cache_dict.get((asset, quote, timestep))
            else:
                cache_key = (asset, quote, timestep)
                cached = cache_dict.get(cache_key)
            if cached is not None:
                data_obj = self._data_store.get(cached)
                if data_obj is not None:
                    self._sync_futures_contract_metadata(
                        asset,
                        getattr(data_obj, "asset", None),
                        quote=getattr(data_obj, "quote", None) or quote,
                    )
                return cached
        except Exception:
            cache_key = None

        requested_unit = None
        normalized_key = None
        asset_for_type = asset[0] if isinstance(asset, tuple) else asset
        asset_lookup = asset_for_type
        quote_lookup = quote
        if isinstance(asset, tuple) and len(asset) >= 2 and quote_lookup is None:
            tuple_quote = asset[1]
            if isinstance(tuple_quote, Asset):
                quote_lookup = tuple_quote
        requested_asset_type = str(getattr(asset_for_type, "asset_type", "") or "").strip().lower()
        if "." in requested_asset_type:
            requested_asset_type = requested_asset_type.split(".")[-1]
        if timestep is not None:
            try:
                qty, requested_unit = parse_timestep_qty_and_unit(str(timestep))
            except Exception:
                qty, requested_unit = 1, str(timestep)
                requested_unit = str(timestep)
            requested_unit = (requested_unit or "").strip().lower()
            if requested_unit in {"m", "min", "mins"}:
                requested_unit = "minute"
            elif requested_unit in {"minutes"}:
                requested_unit = "minute"
            elif requested_unit in {"h", "hr", "hrs", "hour", "hours"}:
                requested_unit = "hour"
            elif requested_unit in {"d", "day", "days"}:
                requested_unit = "day"

            # Normalize timestep key so "15min" can match cached datasets stored as "15minute".
            try:
                qty = int(qty)
            except Exception:
                qty = 1
            if requested_unit and requested_unit in {"minute", "hour", "day"}:
                normalized_key = requested_unit if qty == 1 else f"{qty}{requested_unit}"
            else:
                normalized_key = str(timestep)

        def _accepts_timestep(data_obj) -> bool:
            if requested_unit is None:
                return True
            data_ts = str(getattr(data_obj, "timestep", "") or "").strip().lower()
            if requested_unit == "minute":
                return data_ts == "minute"
            if requested_unit == "hour":
                # Hour requests can be satisfied by either hour data or minute data (resample).
                return data_ts in {"hour", "minute"}
            if requested_unit == "day":
                # IMPORTANT:
                # Keep day requests pinned to native day datasets only for providers that opt into
                # this behavior (IBKR stock/index correctness path).
                if (
                    requested_asset_type in {"stock", "index"}
                    and bool(getattr(self, "PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX", False))
                ):
                    return data_ts == "day"
                return data_ts in {"day", "minute"}
            # Fallback: require exact match for other timesteps.
            return data_ts == requested_unit

        candidates = []

        # Instrument prices retain their own quote currency even when a
        # perpetual settles or the strategy reports in a different currency.
        spec = getattr(asset_lookup, "contract_spec", None)
        if requested_asset_type == "crypto_future" and spec is not None:
            instrument_quote = Asset(spec.quote, "crypto")
            if timestep is not None:
                candidates.append((asset_lookup, instrument_quote, timestep))
                candidates.append((asset_lookup, instrument_quote, normalized_key))
            candidates.append((asset_lookup, instrument_quote))

        def _is_plain_usd_quote(q) -> bool:
            return (
                q is not None
                and getattr(q, "symbol", None) == "USD"
                and getattr(q, "asset_type", None)
                in {Asset.AssetType.FOREX, Asset.AssetType.CRYPTO, "forex", "crypto"}
                and getattr(q, "chain_id", None) is None
                and not getattr(q, "token_address", None)
                and not getattr(q, "outcome", None)
            )

        is_usd_crypto_or_forex = _is_plain_usd_quote(quote_lookup)
        alt_usd_quote = None
        if is_usd_crypto_or_forex:
            alt_usd_quote = (
                _USD_FOREX
                if getattr(quote_lookup, "asset_type", None) in {Asset.AssetType.CRYPTO, "crypto"}
                else _USD_CRYPTO
            )
        quote_is_special_identity = quote_lookup is not None and (
            getattr(quote_lookup, "chain_id", None) is not None
            or bool(getattr(quote_lookup, "token_address", None))
            or bool(getattr(quote_lookup, "outcome", None))
        )
        explicit_non_usd_futures_quote = (
            quote_lookup is not None
            and requested_asset_type in {"future", "cont_future"}
            and str(getattr(quote_lookup, "symbol", "") or "").strip().upper() not in {"", "USD"}
        )
        is_usd_denominated_asset = (
            not quote_is_special_identity
            and not explicit_non_usd_futures_quote
            and isinstance(asset_lookup, Asset)
            and asset_lookup.asset_type in ["option", "future", "cont_future", "stock", "index"]
        )

        if timestep is not None:
            base_quote = quote_lookup if quote_lookup is not None else _USD_FOREX
            candidates.append((asset_lookup, base_quote, timestep))
            if normalized_key is not None and str(normalized_key) != str(timestep):
                candidates.append((asset_lookup, base_quote, normalized_key))
            if quote_lookup is not None and is_usd_denominated_asset:
                candidates.append((asset_lookup, _USD_FOREX, timestep))
                if normalized_key is not None and str(normalized_key) != str(timestep):
                    candidates.append((asset_lookup, _USD_FOREX, normalized_key))
            if alt_usd_quote is not None:
                candidates.append((asset_lookup, alt_usd_quote, timestep))
                if normalized_key is not None and str(normalized_key) != str(timestep):
                    candidates.append((asset_lookup, alt_usd_quote, normalized_key))

        if quote_lookup is not None:
            candidates.append((asset_lookup, quote_lookup))

        if alt_usd_quote is not None:
            candidates.append((asset_lookup, alt_usd_quote))

        if is_usd_denominated_asset:
            candidates.append((asset_lookup, _USD_FOREX))

        if not quote_is_special_identity:
            candidates.append(asset_lookup)
            if asset_lookup is not asset:
                candidates.append(asset)

        for key in candidates:
            if key in self._data_store:
                data_obj = self._data_store.get(key)
                if data_obj is None:
                    continue
                if quote_lookup is not None and (
                    requested_asset_type in {"forex", "crypto"} or quote_is_special_identity
                ):
                    stored_quote = getattr(data_obj, "quote", None)
                    if quote_is_special_identity and stored_quote is None:
                        continue
                    if stored_quote is not None and stored_quote != quote_lookup:
                        if not (_is_plain_usd_quote(stored_quote) and _is_plain_usd_quote(quote_lookup)):
                            continue
                if _accepts_timestep(data_obj):
                    self._sync_futures_contract_metadata(
                        asset,
                        getattr(data_obj, "asset", None),
                        quote=getattr(data_obj, "quote", None) or quote_lookup,
                    )
                    if cache_key is not None:
                        self._find_asset_in_data_store_cache[cache_key] = key
                    return key
        return None

    def _pull_source_symbol_bars(
        self,
        asset,
        length,
        timestep="",
        timeshift=0,
        quote=None,
        exchange=None,
        include_after_hours=True,
    ):
        timestep = timestep if timestep else self.MIN_TIMESTEP
        if exchange is not None:
            logger.warning(
                f"the exchange parameter is not implemented for PandasData, but {exchange} was passed as the exchange"
            )

        if not timeshift:
            timeshift = 0

        asset_to_find = self.find_asset_in_data_store(asset, quote, timestep)

        data = self._data_store.get(asset_to_find) if asset_to_find is not None else None
        if data is None:
            # PERF: Gate to first-encounter per (asset, timestep). In 1-min backtests this warning
            # fired ~65K times/run with no new info, costing ~4s of logger overhead.
            warn_key = (asset, str(timestep))
            if warn_key not in self._missing_asset_warned:
                self._missing_asset_warned.add(warn_key)
                if hasattr(asset, 'asset_type') and asset.asset_type == Asset.AssetType.INDEX:
                    logger.warning(
                        "The index asset `%s` does not exist or has no data in this data source. Verify that the "
                        "active provider supports index data for this symbol and that any required subscriptions "
                        "are enabled.",
                        asset.symbol,
                    )
                else:
                    logger.warning(f"The asset: `{asset}` does not exist or does not have data.")
            return

        self._last_pulled_bars_slice_meta = None
        now = self.get_datetime()
        try:
            res = data.get_bars(now, length=length, timestep=timestep, timeshift=timeshift)
        # Return None if data.get_bars returns a ValueError
        except ValueError as e:
            logger.info(f"Error getting bars for {asset}: {e}")
            self._last_pulled_bars_slice_meta = None
            return None

        meta = getattr(data, "_last_bars_slice_meta", None)
        if meta is not None:
            data._last_bars_slice_meta = None
        if getattr(data, "_get_bars_slice_cache_df", None) is res:
            # Release slice cache reference so caller mutations on returned Bars.df cannot
            # corrupt subsequent get_historical_prices calls on the same bar.
            data._get_bars_slice_cache_key = None
            data._get_bars_slice_cache_df = None
        if (
            meta is not None
            and meta[0] is res
            and type(data).get_bars is Data.get_bars
            and "get_bars" not in getattr(data, "__dict__", ())
        ):
            self._last_pulled_bars_slice_meta = meta
        else:
            self._last_pulled_bars_slice_meta = None
        return res

    def _pull_source_symbol_bars_between_dates(
        self,
        asset,
        timestep="",
        quote=None,
        exchange=None,
        include_after_hours=True,
        start_date=None,
        end_date=None,
    ):
        """Pull all bars for an asset"""
        timestep = timestep if timestep else self.MIN_TIMESTEP
        asset_to_find = self.find_asset_in_data_store(asset, quote, timestep)

        if asset_to_find in self._data_store:
            data = self._data_store[asset_to_find]
        else:
            # PERF: Gate to first-encounter per (asset, timestep). See _pull_source_symbol_bars.
            warn_key = (asset, str(timestep))
            if warn_key not in self._missing_asset_warned:
                self._missing_asset_warned.add(warn_key)
                if hasattr(asset, 'asset_type') and asset.asset_type == Asset.AssetType.INDEX:
                    logger.warning(
                        "The index asset `%s` does not exist or has no data in this data source. Verify that the "
                        "active provider supports index data for this symbol and that any required subscriptions "
                        "are enabled.",
                        asset.symbol,
                    )
                else:
                    logger.warning(f"The asset: `{asset}` does not exist or does not have data.")
            return

        try:
            res = data.get_bars_between_dates(start_date=start_date, end_date=end_date, timestep=timestep)
        # Return None if data.get_bars returns a ValueError
        except ValueError as e:
            logger.info(f"Error getting bars for {asset}: {e}")
            res = None
        return res

    def _pull_source_bars(
        self,
        assets,
        length,
        timestep="",
        timeshift=None,
        quote=None,
        include_after_hours=True,
    ):
        """pull broker bars for a list assets"""
        timestep = timestep if timestep else self.MIN_TIMESTEP
        self._parse_source_timestep(timestep, reverse=True)

        result = {}
        for asset in assets:
            result[asset] = self._pull_source_symbol_bars(
                asset, length, timestep=timestep, timeshift=timeshift, quote=quote
            )
            # remove assets that have no data from the result
            if result[asset] is None:
                result.pop(asset)

        return result

    def _parse_source_symbol_bars(self, response, asset, quote=None, length=None, return_polars: bool = False):
        """parse broker response for a single asset

        CRITICAL: return_polars defaults to False for backwards compatibility.
        PandasData always returns pandas-backed Bars for consistency.
        """
        asset1 = asset
        asset2 = quote
        if isinstance(asset, tuple):
            asset1, asset2 = asset
        bars = Bars(response, self.SOURCE, asset1, quote=asset2, raw=response, return_polars=return_polars)
        return bars

    def get_yesterday_dividend(self, asset, quote=None):
        return super().get_yesterday_dividend(asset, quote=quote)

    def get_yesterday_dividends(self, assets, quote=None):
        return super().get_yesterday_dividends(assets, quote=quote)

    # =======Options methods.=================
    def get_chains(self, asset: Asset, quote: Asset = None, exchange: str = None):
        """Returns option chains.

        Obtains option chain information for the asset (stock) from each
        of the exchanges the options trade on and returns a dictionary
        for each exchange.

        Parameters
        ----------
        asset : Asset object
            The stock whose option chain is being fetched. Represented
            as an asset object.
        quote : Asset object, optional
            The quote asset. Default is None.
        exchange : str, optional
            The exchange to fetch the option chains from. For PandasData, will only use "SMART".

        Returns
        -------
        dict
            Mapping with keys such as ``Multiplier`` (e.g. ``"100"``) and ``Chains``.
            ``Chains`` is a nested dictionary where expiration dates map to strike lists,
            e.g. ``chains['Chains']['CALL']['2023-07-31'] = [strike1, strike2, ...]``.
        """
        chains = dict(
            Multiplier=100,
            Exchange="SMART",
            Chains={"CALL": defaultdict(list), "PUT": defaultdict(list)},
        )

        for store_item, data in self._data_store.items():
            store_asset = store_item[0]
            if store_asset.asset_type != "option":
                continue
            if store_asset.symbol != asset.symbol:
                continue
            chains["Chains"][store_asset.right][store_asset.expiration].append(store_asset.strike)

        return chains

    def get_start_datetime_and_ts_unit(self, length, timestep, start_dt=None, start_buffer=timedelta(days=5)):
        """
        Get the start datetime for the data.

        Parameters
        ----------
        length : int
            The number of data points to get.
        timestep : str
            The timestep to use. For example, "1minute" or "1hour" or "1day".


        Returns
        -------
        datetime
            The start datetime.
        str
            The timestep unit.
        """
        # Convert timestep string to timedelta and get start datetime
        td, ts_unit = self.convert_timestep_str_to_timedelta(timestep)

        if ts_unit == "day":
            weeks_requested = length // 5  # Full trading week is 5 days
            extra_padding_days = weeks_requested * 3  # to account for 3day weekends
            td = timedelta(days=length + extra_padding_days)
        else:
            td *= length

        if start_dt is not None:
            start_datetime = start_dt - td
        else:
            start_datetime = self.datetime_start - td

        # Subtract an extra 5 days to the start datetime to make sure we have enough
        # data when it's a sparsely traded asset, especially over weekends
        start_datetime = start_datetime - start_buffer

        return start_datetime, ts_unit

    def get_historical_prices(
        self,
        asset: Asset,
        length: int,
        timestep: str = None,
        timeshift: int = None,
        quote: Asset = None,
        exchange: str = None,
        include_after_hours: bool = True,
        # Accept `return_polars` for API compatibility with other data sources.
        # PandasData always returns pandas-backed Bars, so this flag is ignored.
        return_polars: bool = False,
    ):
        """Get bars for a given asset"""
        if isinstance(asset, str):
            asset = Asset(symbol=asset)

        if not timestep:
            timestep = self.get_timestep()
        self._last_pulled_bars_slice_meta = None
        _clear_last_bars_evidence_slice()
        response = self._pull_source_symbol_bars(
            asset,
            length,
            timestep=timestep,
            timeshift=timeshift,
            quote=quote,
            exchange=exchange,
            include_after_hours=include_after_hours,
        )
        if isinstance(response, float):
            return response
        elif response is None:
            return None

        bars = self._parse_source_symbol_bars(response, asset, quote=quote, length=length, return_polars=return_polars)
        meta = getattr(self, "_last_pulled_bars_slice_meta", None)
        self._last_pulled_bars_slice_meta = None
        if (
            meta is not None
            and meta[0] is response
            and type(self)._pull_source_symbol_bars is PandasData._pull_source_symbol_bars
            and "_pull_source_symbol_bars" not in self.__dict__
            and type(self)._parse_source_symbol_bars is PandasData._parse_source_symbol_bars
            and "_parse_source_symbol_bars" not in self.__dict__
            and bars is not None
            and isinstance(getattr(bars, "_df", None), pd.DataFrame)
            and len(bars._df) == (meta[3] - meta[2])
        ):
            # Keep backing-store slice handoff strictly in thread-local weakrefs (NEVER on `bars`
            # or `self.__dict__`), so returned `Bars` objects hold zero references to future rows
            # and both `Bars` and `PandasData` remain free of weakref instance attributes.
            _EVIDENCE_HANDOFF_LOCAL.slice_handoff = (
                weakref.ref(self),
                weakref.ref(bars),
                weakref.ref(bars._df),
                weakref.ref(meta[1]),
                meta[2],
                meta[3],
            )
        return bars
