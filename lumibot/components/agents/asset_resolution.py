from datetime import date, datetime
from typing import Any

from lumibot.entities import Asset


_ASSET_TYPE_ALIASES = {
    "us_equity": Asset.AssetType.STOCK,
}


def _normalize_asset_type(value: Any) -> Any:
    if value is None or isinstance(value, Asset.AssetType):
        return value
    normalized = str(value).strip().lower()
    if normalized in _ASSET_TYPE_ALIASES:
        return _ASSET_TYPE_ALIASES[normalized]
    try:
        return Asset.AssetType(normalized)
    except Exception:
        return value


def _normalize_right(value: Any) -> Any:
    if isinstance(value, str) and value.strip():
        return value.strip().upper()
    return value


def _normalize_expiration(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.date()
    return value


def _normalized_strike(asset_type: Any, strike: Any) -> Any:
    if strike is not None:
        return strike
    normalized_type = _normalize_asset_type(asset_type)
    if normalized_type in {
        Asset.AssetType.STOCK,
        Asset.AssetType.FOREX,
        Asset.AssetType.CRYPTO,
        Asset.AssetType.INDEX,
        Asset.AssetType.FUTURE,
        Asset.AssetType.CONT_FUTURE,
        Asset.AssetType.CRYPTO_FUTURE,
        Asset.AssetType.PREDICTION_CONTRACT,
    }:
        return 0.0
    return strike


def _assets_match(
    asset: Any,
    *,
    symbol: str,
    asset_type: Any,
    expiration: Any = None,
    strike: Any = None,
    right: Any = None,
) -> bool:
    if not isinstance(asset, Asset):
        return False
    if asset.symbol != symbol.upper():
        return False
    if _normalize_asset_type(asset.asset_type) != _normalize_asset_type(asset_type):
        return False
    if _normalize_expiration(getattr(asset, "expiration", None)) != _normalize_expiration(expiration):
        return False
    if _normalized_strike(asset.asset_type, getattr(asset, "strike", None)) != _normalized_strike(asset_type, strike):
        return False
    if _normalize_right(getattr(asset, "right", None)) != _normalize_right(right):
        return False
    # resolve_asset_and_quote accepts only plain symbol/type/expiry/strike/right;
    # never silently bind a plain request to a chain-specific EVM token, outcome-tagged
    # contract, auto-expiry roll wrapper, or futures-option underlier.
    if getattr(asset, "chain_id", None) is not None or getattr(asset, "token_address", None):
        return False
    if getattr(asset, "outcome", None):
        return False
    if getattr(asset, "auto_expiry", None) is not None and _normalize_expiration(expiration) is None:
        return False
    if getattr(asset, "_futures_underlier_key", None) is not None:
        return False
    return True


def _iter_data_store_assets(strategy: Any):
    data_source = (
        getattr(strategy, "_data_source", None)
        or getattr(strategy, "data_source", None)
        or getattr(getattr(strategy, "broker", None), "data_source", None)
    )
    data_store = getattr(data_source, "_data_store", None)
    if not isinstance(data_store, dict):
        return
    for _ in range(5):
        try:
            items_snapshot = list(data_store.items())
            break
        except RuntimeError:
            continue
    else:
        return
    for key, data_obj in items_snapshot:
        stored_asset = getattr(data_obj, "asset", None) if data_obj is not None else None
        stored_quote = getattr(data_obj, "quote", None) if data_obj is not None else None
        if isinstance(key, tuple) and len(key) >= 2:
            asset = stored_asset if isinstance(stored_asset, Asset) else key[0]
            quote = (
                key[1]
                if isinstance(key[1], Asset)
                else (stored_quote if isinstance(stored_quote, Asset) else None)
            )
            yield asset, quote
        else:
            asset = stored_asset if isinstance(stored_asset, Asset) else key
            yield asset, stored_quote if isinstance(stored_quote, Asset) else None


def _detach_resolved_asset(asset: Any) -> Any:
    if not isinstance(asset, Asset):
        return asset
    if _normalize_asset_type(asset.asset_type) not in {
        Asset.AssetType.FUTURE,
        Asset.AssetType.CONT_FUTURE,
    }:
        return asset
    src_mult = getattr(asset, "multiplier", None)
    detached = Asset(
        asset.symbol,
        asset_type=asset.asset_type,
        expiration=getattr(asset, "expiration", None),
        multiplier=src_mult if src_mult not in (None, 0, 1) else None,
        leverage=getattr(asset, "leverage", 1),
        auto_expiry=getattr(asset, "auto_expiry", None),
    )
    try:
        setattr(detached, "_explicit_multiplier", False)
    except Exception:
        pass
    min_tick = getattr(asset, "min_tick", None)
    if getattr(detached, "multiplier", None) not in (None, 0, 1):
        try:
            setattr(detached, "_lumibot_auto_synced_multiplier", detached.multiplier)
        except Exception:
            pass
    if min_tick is not None:
        try:
            setattr(detached, "min_tick", min_tick)
            setattr(detached, "_lumibot_auto_synced_min_tick", min_tick)
        except Exception:
            pass
    return detached


def _build_asset(
    *,
    symbol: str,
    asset_type: Any,
    expiration: Any = None,
    strike: Any = None,
    right: Any = None,
) -> Asset:
    return Asset(
        symbol=symbol,
        asset_type=_normalize_asset_type(asset_type) or Asset.AssetType.STOCK,
        expiration=_normalize_expiration(expiration),
        strike=_normalized_strike(asset_type, strike),
        right=_normalize_right(right),
    )


def asset_identity_key(asset: Any) -> tuple[Any, ...]:
    """Canonical identity tuple for an Asset, covering EVM chain/token and prediction outcome."""
    if asset is None:
        return ()
    if not hasattr(asset, "symbol"):
        return (repr(asset),)
    asset_type = _normalize_asset_type(getattr(asset, "asset_type", None))
    chain_id = getattr(asset, "chain_id", None)
    token_address = str(getattr(asset, "token_address", "") or "").strip().lower()
    outcome = str(getattr(asset, "outcome", "") or "").strip().lower()
    if chain_id is not None or token_address:
        return ("evm", str(asset_type or ""), chain_id, token_address, outcome)
    expiration = getattr(asset, "expiration", None)
    auto_expiry = getattr(asset, "auto_expiry", None) if expiration is None else None
    underlier = getattr(asset, "underlying_asset", None)
    underlier_key = asset_identity_key(underlier) if underlier is not None else ()
    return (
        str(getattr(asset, "symbol", "") or "").strip().upper(),
        str(asset_type or ""),
        str(expiration or ""),
        getattr(asset, "strike", None),
        str(getattr(asset, "right", "") or "").strip().upper(),
        str(auto_expiry or ""),
        outcome,
        underlier_key,
    )


def resolve_asset_and_quote(
    strategy: Any,
    *,
    symbol: str,
    asset_type: Any = Asset.AssetType.STOCK,
    expiration: date | datetime | None = None,
    strike: float | None = None,
    right: str | None = None,
    quote_symbol: str | None = None,
) -> tuple[Asset, Asset | None]:
    normalized_asset_type = _normalize_asset_type(asset_type) or Asset.AssetType.STOCK
    normalized_expiration = _normalize_expiration(expiration)
    normalized_right = _normalize_right(right)
    normalized_strike_value = _normalized_strike(normalized_asset_type, strike)
    normalized_quote_symbol = quote_symbol.upper() if isinstance(quote_symbol, str) and quote_symbol.strip() else None
    strategy_quote = getattr(strategy, "quote_asset", None)

    matches: list[tuple[Asset, Asset | None]] = []
    quote_matches: list[tuple[Asset, Asset | None]] = []
    for store_asset, store_quote in _iter_data_store_assets(strategy) or []:
        if not _assets_match(
            store_asset,
            symbol=symbol,
            asset_type=normalized_asset_type,
            expiration=normalized_expiration,
            strike=normalized_strike_value,
            right=normalized_right,
        ):
            continue
        if normalized_quote_symbol is not None:
            if isinstance(store_quote, Asset) and store_quote.symbol == normalized_quote_symbol:
                quote_matches.append((store_asset, store_quote))
            continue
        matches.append((store_asset, store_quote))

    if normalized_quote_symbol is not None and quote_matches:
        if (
            isinstance(strategy_quote, Asset)
            and str(getattr(strategy_quote, "symbol", "") or "").strip().upper() == normalized_quote_symbol
        ):
            for store_asset, store_quote in quote_matches:
                if store_quote == strategy_quote:
                    return _detach_resolved_asset(store_asset), store_quote
            return _detach_resolved_asset(quote_matches[0][0]), strategy_quote
        for store_asset, store_quote in quote_matches:
            if (
                getattr(store_quote, "chain_id", None) is None
                and not getattr(store_quote, "token_address", None)
                and not getattr(store_quote, "outcome", None)
            ):
                return _detach_resolved_asset(store_asset), store_quote
        # Do not silently bind a plain quote_symbol (e.g. "USD") to a chain-specific or
        # outcome-specific quote that does not match strategy.quote_asset.
        quote_asset_type = Asset.AssetType.CRYPTO if normalized_asset_type == Asset.AssetType.CRYPTO else Asset.AssetType.FOREX
        return _detach_resolved_asset(quote_matches[0][0]), _build_asset(
            symbol=normalized_quote_symbol,
            asset_type=quote_asset_type,
        )

    if normalized_quote_symbol is None and matches:
        if isinstance(strategy_quote, Asset):
            for store_asset, store_quote in matches:
                if store_quote == strategy_quote:
                    return _detach_resolved_asset(store_asset), store_quote
            strategy_quote_symbol = str(getattr(strategy_quote, "symbol", "") or "").strip().upper()
            strat_is_plain = (
                getattr(strategy_quote, "chain_id", None) is None
                and not getattr(strategy_quote, "token_address", None)
                and not getattr(strategy_quote, "outcome", None)
            )
            if strategy_quote_symbol and strat_is_plain:
                for store_asset, store_quote in matches:
                    if (
                        isinstance(store_quote, Asset)
                        and getattr(store_quote, "chain_id", None) is None
                        and not getattr(store_quote, "token_address", None)
                        and not getattr(store_quote, "outcome", None)
                        and str(getattr(store_quote, "symbol", "") or "").strip().upper() == strategy_quote_symbol
                    ):
                        return _detach_resolved_asset(store_asset), store_quote
            for store_asset, store_quote in matches:
                if store_quote is None:
                    return _detach_resolved_asset(store_asset), None
        distinct_quotes = {
            asset_identity_key(q)
            for _, q in matches
            if isinstance(q, Asset)
        }
        allow_single_quote_fallback = False
        if len(distinct_quotes) == 1:
            if not isinstance(strategy_quote, Asset):
                allow_single_quote_fallback = True
            elif normalized_asset_type in {Asset.AssetType.CRYPTO, Asset.AssetType.CRYPTO_FUTURE}:
                single_q = next((q for _, q in matches if isinstance(q, Asset)), None)
                strat_is_plain_usd = (
                    str(getattr(strategy_quote, "symbol", "") or "").strip().upper() == "USD"
                    and getattr(strategy_quote, "chain_id", None) is None
                    and not getattr(strategy_quote, "token_address", None)
                    and not getattr(strategy_quote, "outcome", None)
                )
                single_is_plain_usd_stable = (
                    single_q is not None
                    and str(getattr(single_q, "symbol", "") or "").strip().upper()
                    in {"USDT", "USDC", "BUSD", "TUSD", "USDP", "DAI", "FDUSD"}
                    and getattr(single_q, "chain_id", None) is None
                    and not getattr(single_q, "token_address", None)
                    and not getattr(single_q, "outcome", None)
                )
                allow_single_quote_fallback = strat_is_plain_usd and single_is_plain_usd_stable
        if allow_single_quote_fallback:
            return _detach_resolved_asset(matches[0][0]), matches[0][1]
        if isinstance(strategy_quote, Asset):
            return _detach_resolved_asset(matches[0][0]), strategy_quote
        return _detach_resolved_asset(matches[0][0]), None

    asset = _build_asset(
        symbol=symbol,
        asset_type=normalized_asset_type,
        expiration=normalized_expiration,
        strike=normalized_strike_value,
        right=normalized_right,
    )
    quote = None
    if normalized_quote_symbol:
        quote_asset_type = Asset.AssetType.CRYPTO if normalized_asset_type == Asset.AssetType.CRYPTO else Asset.AssetType.FOREX
        quote = _build_asset(symbol=normalized_quote_symbol, asset_type=quote_asset_type)
    return asset, quote
