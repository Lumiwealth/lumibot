"""Targeted offline coverage tests for RoutedBacktestingPandas and AlpacaBacktesting gaps."""

from __future__ import annotations

import builtins
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest
import pytz
from alpaca.data.requests import CryptoBarsRequest
from alpaca.data.timeframe import TimeFrameUnit

import lumibot.backtesting.alpaca_backtesting as alpaca_mod
import lumibot.backtesting.routed_backtesting as routed_mod
from lumibot.backtesting.alpaca_backtesting import (
    AlpacaBacktesting,
    AlpacaOptionHistoryUnavailable,
    AlpacaOptionsDataPlanError,
    AlpacaSymbolHistoryUnavailable,
    _VersionedDataStore,
)
from lumibot.backtesting.routed_backtesting import (
    PerpetualDataUnavailable,
    ProviderSpec,
    RoutedBacktestingPandas,
    RoutingProviderError,
    _AlpacaRoutingAdapter,
    _BinanceBulkRoutingAdapter,
    _BitunixPerpetualRoutingAdapter,
    _CcxtRoutingAdapter,
    _DataFrameRoutingAdapter,
    _IbkrRoutingAdapter,
    _PolygonRoutingAdapter,
    _PublicCryptoRoutingAdapter,
    _ThetaDataRoutingAdapter,
    _align_timestamp_to_index_tz,
    _ccxt_exchange_id_from_token,
    _infer_default_ccxt_exchange_id,
    _is_day_like_timestep,
    _normalize_asset_type,
    _resolve_crypto_future_spot_proxy,
)
from lumibot.entities import Asset, Bars, Chains, Data, Order
from lumibot.tools import ibkr_helper
from lumibot.tools.binance_bulk_data import BinanceBulkDataError
from lumibot.tools.bitunix_market_data import BitunixMarketDataError


# ===========================================================================
# PART A: RoutedBacktestingPandas & Adapters
# ===========================================================================


def _make_ohlcv(timestamps, price=100.0, volume=1000.0, tz="UTC", include_bid_ask=False, extra_cols=None):
    idx = pd.DatetimeIndex(timestamps, tz=tz) if tz is not None else pd.DatetimeIndex(timestamps)
    data = {
        "open": [price] * len(idx),
        "high": [price + 1.0] * len(idx),
        "low": [price - 1.0] * len(idx),
        "close": [price] * len(idx),
        "volume": [volume] * len(idx),
    }
    if include_bid_ask:
        data["bid"] = [price - 0.1] * len(idx)
        data["ask"] = [price + 0.1] * len(idx)
    if extra_cols:
        data.update(extra_cols)
    return pd.DataFrame(data, index=idx)


def _make_router(routing=None, start=None, end=None, exchange_id=None, pandas_data=None):
    start = start or datetime(2026, 5, 1, 9, 30, tzinfo=timezone.utc)
    end = end or datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
    cfg = {"backtesting_data_routing": routing} if routing is not None else None
    router = RoutedBacktestingPandas(
        datetime_start=start,
        datetime_end=end,
        config=cfg,
        exchange_id=exchange_id,
        pandas_data=pandas_data,
        show_progress_bar=False,
    )
    router._datetime = start + timedelta(hours=1)
    return router


def test_routed_module_helpers_and_registry_edges(monkeypatch):
    # _normalize_asset_type with dotted enum representation
    assert _normalize_asset_type("AssetType.STOCK") == "stock"

    # _resolve_crypto_future_spot_proxy suffix parsing without separator (lines 131-132)
    cf_usdt = Asset("BTCUSDT", asset_type=Asset.AssetType.CRYPTO_FUTURE)
    p_asset, p_quote, label = _resolve_crypto_future_spot_proxy(cf_usdt, Asset("USD", "forex"))
    assert p_asset.symbol == "BTC"
    assert p_quote.symbol == "USDT"
    assert "spot proxy" in label

    # _ccxt_exchange_id_from_token empty token (169) and ImportError (172-173)
    assert _ccxt_exchange_id_from_token("   ") is None
    real_import = builtins.__import__

    def _fail_ccxt(name, *args, **kwargs):
        if name == "ccxt":
            raise ImportError("no ccxt")
        return real_import(name, *args, **kwargs)

    with patch("builtins.__import__", side_effect=_fail_ccxt):
        assert _ccxt_exchange_id_from_token("kraken") is None

    # _infer_default_ccxt_exchange_id env hint, COINBASE_CONFIG, KRAKEN_CONFIG, default (187-194)
    monkeypatch.setenv("DATA_SOURCE", "kraken")
    with patch.object(routed_mod, "_ccxt_exchange_id_from_token", return_value="kraken"):
        assert _infer_default_ccxt_exchange_id() == "kraken"
    monkeypatch.delenv("DATA_SOURCE", raising=False)
    monkeypatch.delenv("TRADING_BROKER", raising=False)

    with patch.dict(routed_mod.COINBASE_CONFIG, {"apiKey": "cb-key"}), patch.dict(routed_mod.KRAKEN_CONFIG, {"apiKey": ""}):
        assert _infer_default_ccxt_exchange_id() == "coinbase"
    with patch.dict(routed_mod.COINBASE_CONFIG, {"apiKey": ""}), patch.dict(routed_mod.KRAKEN_CONFIG, {"apiKey": "kr-key"}):
        assert _infer_default_ccxt_exchange_id() == "kraken"
    with patch.dict(routed_mod.COINBASE_CONFIG, {"apiKey": ""}), patch.dict(routed_mod.KRAKEN_CONFIG, {"apiKey": ""}):
        assert _infer_default_ccxt_exchange_id() == "coinbase"

    # _align_timestamp_to_index_tz tz-aware ts aligned to tz-naive ref (204-205)
    aligned = _align_timestamp_to_index_tz(datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc), pd.Timestamp("2026-05-01"))
    assert aligned.tzinfo is None

    # _is_day_like_timestep empty and unparseable fallback (221-222)
    assert _is_day_like_timestep("") is False
    with patch.object(routed_mod, "parse_timestep_qty_and_unit", side_effect=ValueError("bad")):
        assert _is_day_like_timestep("1d") is True
        assert _is_day_like_timestep("5m") is False

    # _ProviderRegistry.adapter_for_spec unknown provider (1870)
    router = _make_router()
    with pytest.raises(RoutingProviderError, match="No routing adapter"):
        router._registry.adapter_for_spec(ProviderSpec(provider="nonexistent"))


def test_routed_base_theta_and_dataframe_adapter_edges():
    router = _make_router()
    stock = Asset("AAPL", "stock")
    usd = Asset("USD", "forex")
    spec = ProviderSpec(provider="thetadata")

    # _ThetaDataRoutingAdapter snapshot_only returns None (263-265)
    theta_adapter = _ThetaDataRoutingAdapter(router)
    assert (
        theta_adapter.update_pandas_data(
            asset=stock,
            quote_asset=usd,
            length=5,
            timestep="day",
            start_dt=None,
            require_quote_data=False,
            require_ohlc_data=True,
            snapshot_only=True,
            provider_spec=spec,
        )
        is None
    )

    # _DataFrameRoutingAdapter subclass to exercise all edge lines (354, 361, 378-379, 397-398, 436->438)
    class _DummyDFAdapter(_DataFrameRoutingAdapter):
        provider_key = "dummy"

        def __init__(self, r, df_to_return):
            super().__init__(r)
            self._df = df_to_return

        def _fetch_df(self, **kwargs):
            return self._df

    naive_df = _make_ohlcv([datetime(2026, 5, 1, 10, 0), datetime(2026, 5, 1, 10, 1)], tz=None)
    dummy = _DummyDFAdapter(router, naive_df)
    assert (
        dummy.update_pandas_data(
            asset=stock,
            quote_asset=usd,
            length=2,
            timestep="minute",
            start_dt=None,
            require_quote_data=False,
            require_ohlc_data=True,
            snapshot_only=True,
            provider_spec=spec,
        )
        is None
    )

    # Normal update with tz-naive index (354) + cache clear failure (436->438)
    router._find_asset_in_data_store_cache = MagicMock()
    router._find_asset_in_data_store_cache.clear.side_effect = RuntimeError("clear err")
    dummy.update_pandas_data(
        asset=stock,
        quote_asset=usd,
        length=2,
        timestep="day",
        start_dt=None,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )

    # Re-run with already-loaded canonical_key that doesn't cover wider window -> debug refresh path (397-398)
    canonical_key, _ = router._build_dataset_keys(stock, usd, "day")
    dummy._fully_loaded_series.add(canonical_key)
    with patch.object(routed_mod, "_align_timestamp_to_index_tz", side_effect=RuntimeError("cmp err")):
        dummy.update_pandas_data(
            asset=stock,
            quote_asset=usd,
            length=5,
            timestep="day",
            start_dt=datetime(2026, 5, 4, 10, 0, tzinfo=timezone.utc),
            require_quote_data=False,
            require_ohlc_data=True,
            snapshot_only=False,
            provider_spec=spec,
        )


def test_routed_ibkr_adapter_fetch_df_and_update_edges():
    start = datetime(2026, 5, 1, 9, 30, tzinfo=timezone.utc)
    end = datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
    router = _make_router({"default": "ibkr"}, start=start, end=end)
    adapter: _IbkrRoutingAdapter = router._registry._adapters["ibkr"]
    spec = ProviderSpec(provider="ibkr")

    fut = Asset("MES", "future", expiration=date(2026, 6, 19))
    crypto = Asset("BTC", "crypto")
    stock = Asset("AAPL", "stock")
    fx = Asset("EUR", "forex")
    usd = Asset("USD", "forex")
    ts = [datetime(2026, 5, 1, 14, 0, tzinfo=timezone.utc), datetime(2026, 5, 2, 14, 0, tzinfo=timezone.utc)]
    sample_df = _make_ohlcv(ts, price=150.0)

    # 1) _end_at_feed_cutoff with delayed feed & future datetime_end (476)
    adapter._history_as_of = datetime(2026, 5, 4, 12, 0, tzinfo=timezone.utc)
    with patch.object(ibkr_helper, "history_feed_is_delayed", return_value=True):
        adapter._end_at_feed_cutoff(stock, "minute")
        assert router.feed_cutoff_end is not None
        # Second call returns immediately (already cut off)
        adapter._end_at_feed_cutoff(stock, "minute")
    router.feed_cutoff_end = None
    router.datetime_end = None
    with patch.object(ibkr_helper, "history_feed_is_delayed", return_value=True):
        adapter._end_at_feed_cutoff(stock, "minute")
    router.datetime_end = end

    # 2) Direct _fetch_df coverage across all branches (lines 983-1091!)
    with (
        patch.object(adapter, "_get_price_data", return_value=sample_df),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=True),
        patch(
            "lumibot.backtesting.interactive_brokers_rest_backtesting.InteractiveBrokersRESTBacktesting._previous_us_futures_session_open",
            return_value=start - timedelta(hours=6),
        ),
    ):
        # future with prev_open present -> covered
        res = adapter._fetch_df(
            asset=fut, quote_asset=usd, ts_unit="minute", start_datetime=start, end_dt=end,
            length=5, canonical_key=("f1",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        )
        assert res is not None and ("f1",) in adapter._fully_loaded_series

        # crypto minute -> covered
        res = adapter._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="minute", start_datetime=start, end_dt=end,
            length=5, canonical_key=("c1",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        )
        assert res is not None and ("c1",) in adapter._fully_loaded_series

        # crypto day with non-int length -> covered
        res = adapter._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length="bad", canonical_key=("c2",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        )
        assert res is not None and ("c2",) in adapter._fully_loaded_series

        # stock fallback branch (line 1091)
        res = adapter._fetch_df(
            asset=stock, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=5, canonical_key=("s1",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        )
        assert res is not None

    # _fetch_df error/empty/uncovered paths: prev_open raises, naive start_datetime min() error, empty df
    with (
        patch.object(adapter, "_get_price_data", return_value=pd.DataFrame()),
        patch(
            "lumibot.backtesting.interactive_brokers_rest_backtesting.InteractiveBrokersRESTBacktesting._previous_us_futures_session_open",
            side_effect=RuntimeError("cal err"),
        ),
    ):
        assert (
            adapter._fetch_df(
                asset=fut, quote_asset=usd, ts_unit="minute", start_datetime=datetime(2026, 5, 1), end_dt=end,
                length=5, canonical_key=("f2",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
            )
            is None
        )
        assert (
            adapter._fetch_df(
                asset=crypto, quote_asset=usd, ts_unit="minute", start_datetime=datetime(2026, 5, 1), end_dt=end,
                length=5, canonical_key=("c3",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
            )
            is None
        )
        assert (
            adapter._fetch_df(
                asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
                length=5, canonical_key=("c4",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
            )
            is None
        )

    # _fetch_df frame_covers_requested_window False branches
    with (
        patch.object(adapter, "_get_price_data", return_value=sample_df),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False),
        patch(
            "lumibot.backtesting.interactive_brokers_rest_backtesting.InteractiveBrokersRESTBacktesting._previous_us_futures_session_open",
            return_value=None,
        ),
    ):
        assert adapter._fetch_df(
            asset=fut, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=5, canonical_key=("f3",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        ) is not None
        assert adapter._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="hour", start_datetime=start, end_dt=end,
            length=5, canonical_key=("c5",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        ) is not None
        assert adapter._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=5, canonical_key=("c6",), provider_spec=spec, require_quote_data=False, require_ohlc_data=True,
        ) is not None

    # 3) _IbkrRoutingAdapter.update_pandas_data remaining edge branches:
    # - snapshot_only=True (542)
    assert adapter.update_pandas_data(
        asset=stock, quote_asset=usd, length=2, timestep="minute", start_dt=None,
        require_quote_data=False, require_ohlc_data=True, snapshot_only=True, provider_spec=spec,
    ) is None

    # - covered_by_prefetch exception (619-620) & prev fast cover update when end_dt < prev[1] (625-626)
    ck_s, _ = router._build_dataset_keys(stock, usd, "day")
    router._data_store[ck_s] = Data(stock, sample_df, timestep="day", quote=usd)
    adapter._fully_loaded_series.add(ck_s)
    adapter._prefetch_start_by_series[ck_s] = start - timedelta(days=30)
    adapter._verified_fast_cover[ck_s] = (10, start + timedelta(days=3), None)
    adapter.update_pandas_data(
        asset=stock, quote_asset=usd, length=2, timestep="day", start_dt=start + timedelta(days=1),
        require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=spec,
    )
    assert adapter._verified_fast_cover[ck_s][1] == start + timedelta(days=1)

    adapter._verified_fast_cover.pop(ck_s, None)
    adapter._prefetch_start_by_series[ck_s] = "not-a-date"  # raises inside pd.Timestamp -> 619-620
    with patch.object(adapter, "_get_price_data", return_value=sample_df), patch.object(
        ibkr_helper, "frame_covers_requested_window", return_value=False
    ):
        adapter.update_pandas_data(
            asset=stock, quote_asset=usd, length=2, timestep="day", start_dt=start + timedelta(days=1),
            require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=spec,
        )

    # - existing_df fast-cover with naive end_dt (651-652), end_dt < prev[1] (658-659)
    ck_fx, _ = router._build_dataset_keys(fx, usd, "day")
    wide_df = _make_ohlcv([datetime(2026, 4, 20, tzinfo=timezone.utc), datetime(2026, 5, 10, tzinfo=timezone.utc)])
    router._data_store[ck_fx] = Data(fx, wide_df, timestep="day", quote=usd)
    adapter._verified_fast_cover[ck_fx] = (10, datetime(2026, 5, 4), datetime(2026, 5, 10))
    adapter.update_pandas_data(
        asset=fx, quote_asset=usd, length=2, timestep="day", start_dt=datetime(2026, 5, 2),
        require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=spec,
    )

    # - else branch (forex day not in data store, line 909) returning empty (920) & returning df with repair error (942-943)
    router._data_store.pop(ck_fx, None)
    adapter._verified_fast_cover.pop(ck_fx, None)
    with patch.object(adapter, "_get_price_data", return_value=pd.DataFrame()):
        adapter.update_pandas_data(
            asset=fx, quote_asset=usd, length=2, timestep="day", start_dt=start + timedelta(days=1),
            require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=spec,
        )
    with (
        patch.object(adapter, "_get_price_data", return_value=sample_df),
        patch.object(Data, "repair_times_and_fill", side_effect=RuntimeError("repair err")),
    ):
        adapter.update_pandas_data(
            asset=fx, quote_asset=usd, length=2, timestep="day", start_dt=start + timedelta(days=1),
            require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=spec,
        )

    # - stock/crypto/future prefetch exception fallbacks (683-684, 746-768, 831-832, 884-885)
    router.datetime_start = datetime(2026, 5, 1, 9, 30)  # naive triggers tz comparison TypeError in min/max
    with (
        patch.object(adapter, "_get_price_data", return_value=sample_df),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False),
        patch(
            "lumibot.backtesting.interactive_brokers_rest_backtesting.InteractiveBrokersRESTBacktesting._previous_us_futures_session_open",
            side_effect=RuntimeError("mcal err"),
        ),
    ):
        adapter.update_pandas_data(
            asset=Asset("MSFT", "stock"), quote_asset=usd, length=5, timestep="minute",
            start_dt=start + timedelta(hours=2), require_quote_data=False, require_ohlc_data=True,
            snapshot_only=False, provider_spec=spec,
        )
        adapter.update_pandas_data(
            asset=fut, quote_asset=usd, length=5, timestep="minute",
            start_dt=start + timedelta(hours=2), require_quote_data=False, require_ohlc_data=True,
            snapshot_only=False, provider_spec=spec,
        )
        adapter.update_pandas_data(
            asset=crypto, quote_asset=usd, length=5, timestep="minute",
            start_dt=start + timedelta(hours=2), require_quote_data=False, require_ohlc_data=True,
            snapshot_only=False, provider_spec=spec,
        )
    router.datetime_start = start
    with (
        patch.object(router, "get_start_datetime_and_ts_unit", return_value=(start, "day")),
        patch.object(adapter, "_get_price_data", return_value=sample_df),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False),
    ):
        adapter.update_pandas_data(
            asset=Asset("ETH", "crypto"), quote_asset=usd, length="bad", timestep="day",
            start_dt=start + timedelta(days=1), require_quote_data=False, require_ohlc_data=True,
            snapshot_only=False, provider_spec=spec,
        )


def test_routed_polygon_alpaca_ccxt_bitunix_binance_public_adapters(monkeypatch):
    start = datetime(2026, 5, 1, 9, 30, tzinfo=timezone.utc)
    end = datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
    router = _make_router({"default": "thetadata"}, start=start, end=end)
    usd = Asset("USD", "forex")
    stock = Asset("AAPL", "stock")
    crypto = Asset("BTC", "crypto")
    perp = Asset("BTC/USDT:USDT", "crypto_future")
    ts = [datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc), datetime(2026, 5, 2, 10, 0, tzinfo=timezone.utc)]
    sample_df = _make_ohlcv(ts, price=100.0)

    # --- 1. Polygon adapter (1109, 1132-1184) ---
    poly: _PolygonRoutingAdapter = router._registry._adapters["polygon"]
    monkeypatch.delenv("POLYGON_API_KEY", raising=False)
    with patch.object(routed_mod, "POLYGON_API_KEY", ""):
        with pytest.raises(RoutingProviderError, match="POLYGON_API_KEY"):
            poly.get_chains(stock)
        with pytest.raises(RoutingProviderError, match="POLYGON_API_KEY"):
            poly._fetch_df(
                asset=stock, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
                length=5, canonical_key=("p1",), provider_spec=ProviderSpec("polygon"),
                require_quote_data=False, require_ohlc_data=True,
            )

    monkeypatch.setenv("POLYGON_API_KEY", "test-poly-key")
    with patch.object(routed_mod.polygon_helper, "get_price_data_from_polygon", return_value=sample_df.copy()):
        # crypto day with non-int length (lines 1144-1162) + bid/ask synthesis (1178-1184)
        df_c = poly._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length="bad", canonical_key=("pc1",), provider_spec=ProviderSpec("polygon"),
            require_quote_data=False, require_ohlc_data=True,
        )
        assert "bid" in df_c.columns and "ask" in df_c.columns
        # hour & minute timespans (1137-1140)
        assert poly._fetch_df(
            asset=stock, quote_asset=usd, ts_unit="hour", start_datetime=start, end_dt=end,
            length=5, canonical_key=("ph",), provider_spec=ProviderSpec("polygon"),
            require_quote_data=False, require_ohlc_data=True,
        ) is not None
        assert poly._fetch_df(
            asset=stock, quote_asset=usd, ts_unit="minute", start_datetime=start, end_dt=end,
            length=5, canonical_key=("pm",), provider_spec=ProviderSpec("polygon"),
            require_quote_data=False, require_ohlc_data=True,
        ) is not None
    with patch.object(routed_mod.polygon_helper, "get_price_data_from_polygon", return_value=pd.DataFrame()):
        assert poly._fetch_df(
            asset=stock, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=5, canonical_key=("pe",), provider_spec=ProviderSpec("polygon"),
            require_quote_data=False, require_ohlc_data=True,
        ) is None

    # --- 2. Alpaca adapter (1215, 1271, 1275) ---
    alp: _AlpacaRoutingAdapter = router._registry._adapters["alpaca"]
    custom_cfg = {"API_KEY": "k", "API_SECRET": "s", "PAPER": True}
    with patch.object(routed_mod._credentials, "ALPACA_CONFIG", custom_cfg):
        assert alp._resolve_alpaca_config() is custom_cfg
    fake_source = MagicMock()
    alp._source = fake_source
    fake_source.get_historical_prices_between_dates.return_value = pd.DataFrame()
    assert alp._fetch_df(
        asset=stock, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
        length=2, canonical_key=("a1",), provider_spec=ProviderSpec("alpaca"),
        require_quote_data=False, require_ohlc_data=True,
    ) is None
    non_dt_df = pd.DataFrame({"close": [1.0]}, index=[0])
    fake_source.get_historical_prices_between_dates.return_value = non_dt_df
    assert alp._fetch_df(
        asset=stock, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
        length=2, canonical_key=("a2",), provider_spec=ProviderSpec("alpaca"),
        require_quote_data=False, require_ohlc_data=True,
    ) is non_dt_df

    # --- 3. CCXT adapter (1345, 1353-1387) ---
    ccxt_ad: _CcxtRoutingAdapter = router._registry._adapters["ccxt"]
    fake_cache = MagicMock()
    fake_cache.exchange_id = "kraken"
    fake_cache.get_contract_spec.side_effect = ValueError("no spec")
    fake_cache.get_funding_events.return_value = None
    fake_cache.get_market.return_value = {"symbol": "BTC/USDT"}
    ccxt_ad._cache_by_exchange["kraken"] = fake_cache
    kr_spec = ProviderSpec("ccxt", ccxt_exchange_id="kraken")

    with patch.object(ccxt_ad, "_cache_for", return_value=fake_cache):
        with pytest.raises(ValueError, match="Derivative contract terms are unavailable"):
            ccxt_ad.contract_spec(perp)
        assert ccxt_ad.funding_events(perp, start, end) is None

        # Unsupported timestep (1345)
        with pytest.raises(RoutingProviderError, match="minute/hour/day"):
            ccxt_ad._fetch_df(
                asset=crypto, quote_asset=usd, ts_unit="week", start_datetime=start, end_dt=end,
                length=2, canonical_key=("x0",), provider_spec=kr_spec,
                require_quote_data=False, require_ohlc_data=True,
            )

        # minute/hour prefetch with min() exception + empty df (1353-1359)
        fake_cache.download_ohlcv.return_value = pd.DataFrame()
        assert ccxt_ad._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="hour", start_datetime=datetime(2026, 5, 1), end_dt=end,
            length=2, canonical_key=("xh",), provider_spec=kr_spec,
            require_quote_data=False, require_ohlc_data=True,
        ) is None

        # day prefetch with non-int length & min() exception + empty df (1366-1376)
        assert ccxt_ad._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=datetime(2026, 5, 1), end_dt=end,
            length="bad", canonical_key=("xd",), provider_spec=kr_spec,
            require_quote_data=False, require_ohlc_data=True,
        ) is None

        # day already in _fully_loaded_series -> else branch (1379) returning empty (1381) then naive df (1383->1387)
        ccxt_ad._fully_loaded_series.add(("xd2",))
        assert ccxt_ad._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=2, canonical_key=("xd2",), provider_spec=kr_spec,
            require_quote_data=False, require_ohlc_data=True,
        ) is None
        fake_cache.download_ohlcv.return_value = _make_ohlcv([datetime(2026, 5, 1), datetime(2026, 5, 2)], tz=None)
        res = ccxt_ad._fetch_df(
            asset=crypto, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=2, canonical_key=("xd2",), provider_spec=kr_spec,
            require_quote_data=False, require_ohlc_data=True,
        )
        assert res is not None and res.index.tz is not None

    # --- 4. Bitunix adapter (1408-1410, 1427-1428, 1445-1446, 1484, 1492-1506) ---
    bitunix: _BitunixPerpetualRoutingAdapter = router._registry._adapters["bitunix"]
    with patch("lumibot.tools.bitunix_market_data.BitunixMarketData", return_value=MagicMock()) as mock_bm:
        assert bitunix.client is mock_bm.return_value
    with patch("lumibot.tools.bitunix_market_data.resolve_symbol", side_effect=BitunixMarketDataError("bad sym", reason="ambiguous_symbol")):
        with pytest.raises(PerpetualDataUnavailable):
            bitunix.symbol_for(perp)
    bitunix._client.funding_history.side_effect = BitunixMarketDataError("fund err", reason="source_error")
    with pytest.raises(PerpetualDataUnavailable):
        bitunix._funding_rows("BTCUSDT")
    bitunix._client.funding_history.side_effect = None
    bitunix._client.funding_history.return_value = []
    bitunix._client.contract_spec.return_value = MagicMock()

    with pytest.raises(RoutingProviderError, match="minute/hour/day"):
        bitunix._fetch_df(
            asset=perp, quote_asset=usd, ts_unit="week", start_datetime=start, end_dt=end,
            length=2, canonical_key=("b0",), provider_spec=ProviderSpec("bitunix"),
            require_quote_data=False, require_ohlc_data=True,
        )
    with patch("lumibot.tools.bitunix_market_data.cached_candles", side_effect=BitunixMarketDataError("dl err", reason="source_unreachable")):
        with pytest.raises(PerpetualDataUnavailable):
            bitunix._fetch_df(
                asset=perp, quote_asset=usd, ts_unit="day", start_datetime=datetime(2026, 5, 1), end_dt=end,
                length="bad", canonical_key=("b1",), provider_spec=ProviderSpec("bitunix"),
                require_quote_data=False, require_ohlc_data=True,
            )
    with patch("lumibot.tools.bitunix_market_data.cached_candles", return_value=pd.DataFrame()):
        with pytest.raises(PerpetualDataUnavailable, match="no BTCUSDT"):
            bitunix._fetch_df(
                asset=perp, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
                length=2, canonical_key=("b2",), provider_spec=ProviderSpec("bitunix"),
                require_quote_data=False, require_ohlc_data=True,
            )

    # --- 5. Binance bulk adapter (1541-1543, 1609, 1621-1622, 1655->1652, 1672-1673, 1683-1687, 1706, 1716-1726, 1752-1774) ---
    binance: _BinanceBulkRoutingAdapter = router._registry._adapters["binance"]
    with patch("lumibot.tools.binance_bulk_data.BinanceBulkData", return_value=MagicMock()) as mock_bb:
        assert binance.client is mock_bb.return_value
    assert binance.route_details(stock) == {}  # RoutingProviderError -> {} (1609)
    with pytest.raises(ValueError, match="Derivative contract terms"):
        binance.contract_spec(Asset("BTC/USDT", "crypto"))  # spot -> line 1621-1622

    # funding_events bisection bounds (1655->1652)
    binance._funding["BTCUSDT"] = [
        {"timestamp": start + timedelta(hours=1), "fundingRate": "0.0001"},
        {"timestamp": start + timedelta(hours=8), "fundingRate": "0.0002"},
    ]
    evs = binance.funding_events(perp, start, start + timedelta(hours=2))
    assert len(evs) == 1

    # mark_at: BinanceBulkDataError (1672-1673) + non-monotonic index (1683-1687)
    with patch("lumibot.tools.binance_bulk_data.cached_candles", side_effect=BinanceBulkDataError("mark err", reason="source_error")):
        with pytest.raises(PerpetualDataUnavailable):
            binance.mark_at(perp, start)
    unsorted_marks = pd.DataFrame(
        {"open": [50100.0, 50000.0]},
        index=pd.DatetimeIndex([start + timedelta(hours=2), start + timedelta(hours=1)], tz="UTC"),
    )
    binance._marks["BTCUSDT"] = unsorted_marks
    assert binance.mark_at(perp, start) == (None, False)
    m_val, exact = binance.mark_at(perp, start + timedelta(hours=1))
    assert m_val == Decimal("50000.0") and exact is True

    # _fetch_df errors & tail clamping (1706, 1716-1726, 1752-1774)
    with pytest.raises(RoutingProviderError, match="minute/hour/day"):
        binance._fetch_df(
            asset=perp, quote_asset=usd, ts_unit="week", start_datetime=start, end_dt=end,
            length=2, canonical_key=("bn0",), provider_spec=ProviderSpec("binance"),
            require_quote_data=False, require_ohlc_data=True,
        )
    with patch("lumibot.tools.binance_bulk_data.cached_candles", side_effect=BinanceBulkDataError("err", reason="source_error")):
        with pytest.raises(PerpetualDataUnavailable):
            binance._fetch_df(
                asset=perp, quote_asset=usd, ts_unit="day", start_datetime=datetime(2026, 5, 1), end_dt=end,
                length="bad", canonical_key=("bn1",), provider_spec=ProviderSpec("binance"),
                require_quote_data=False, require_ohlc_data=True,
            )

    # observed_end <= start_ts raises PerpetualDataUnavailable with observed_request_tail (1752-1768)
    old_df = _make_ohlcv([datetime(2026, 4, 25, tzinfo=timezone.utc), datetime(2026, 4, 26, tzinfo=timezone.utc)])
    with patch("lumibot.tools.binance_bulk_data.cached_candles", return_value=old_df):
        with pytest.raises(PerpetualDataUnavailable) as exc_info:
            binance._fetch_df(
                asset=perp, quote_asset=usd, ts_unit="day", start_datetime=datetime(2026, 4, 20, tzinfo=timezone.utc), end_dt=end,
                length=2, canonical_key=("bn2",), provider_spec=ProviderSpec("binance"),
                require_quote_data=False, require_ohlc_data=True,
            )
        assert exc_info.value.observed_request_tail is not None

    # observed_end inside window clamps datetime_end & deduplicates notice on 2nd call (1772-1774)
    short_df = _make_ohlcv([datetime(2026, 5, 1, tzinfo=timezone.utc), datetime(2026, 5, 2, tzinfo=timezone.utc)])
    with patch("lumibot.tools.binance_bulk_data.cached_candles", return_value=short_df):
        binance._fetch_df(
            asset=perp, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=2, canonical_key=("bn3",), provider_spec=ProviderSpec("binance"),
            require_quote_data=False, require_ohlc_data=True,
        )
        # Re-run with already-clamped datetime_end and existing notice
        router.datetime_end = datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
        binance._fetch_df(
            asset=perp, quote_asset=usd, ts_unit="day", start_datetime=start, end_dt=end,
            length=2, canonical_key=("bn4",), provider_spec=ProviderSpec("binance"),
            require_quote_data=False, require_ohlc_data=True,
        )
    assert len([n for n in binance.notices if n["kind"] == "data_ends_before_requested_end"]) == 1

    # --- 6. Public adapter _quote_symbol with slash (1818) ---
    pub: _PublicCryptoRoutingAdapter = router._registry._adapters["public"]
    assert pub._quote_symbol(Asset("BTC/USDT:USDT", "crypto_future"), usd) == "USDT"


def test_routed_minute_rebuild_day_bars_provenance_and_routing_edges():
    ny = pytz.timezone("America/New_York")
    start = ny.localize(datetime(2026, 5, 4, 9, 30))
    end = ny.localize(datetime(2026, 5, 6, 16, 0))
    stock = Asset("AAPL", "stock")
    usd = Asset("USD", "forex")

    # Strategy-supplied data registration with non-2-tuple key & tuple asset check (1913, 1972-1994)
    router = _make_router({"default": "ibkr"}, start=start, end=end)
    router.pandas_data = {"not-a-tuple": MagicMock(), (stock, usd): Data(stock, _make_ohlcv([start]), timestep="day", quote=usd)}
    router._strategy_supplied_keys = router._register_strategy_supplied_data()
    assert router._is_strategy_supplied((stock, usd)) is True
    router._observed_data_routes = None
    router._record_strategy_data_route(stock, usd, "day")
    assert len(router._observed_data_routes) == 1

    # _bars_from_loaded_minutes all guard branches (2012, 2034-2036, 2066, 2081, 2099, 2111, 2118, 2134-2153)
    router2 = _make_router({"default": "ibkr"}, start=start, end=end)
    router2._datetime = ny.localize(datetime(2026, 5, 4, 10, 0))
    with patch.object(router2, "_bars_from_loaded_minutes", side_effect=RuntimeError("skip")), patch.object(
        RoutedBacktestingPandas.__mro__[1], "get_historical_prices", return_value=None
    ):
        assert router2.get_historical_prices(stock, 2, timestep="5min") is None

    # Non-stock returns None (2066), non-IBKR returns None (2081), native_key already loaded returns None (2099)
    assert router2._bars_from_loaded_minutes(Asset("BTC", "crypto"), 2, "5min", None) is None
    theta_router = _make_router({"default": "thetadata"}, start=start, end=end)
    assert theta_router._bars_from_loaded_minutes(stock, 2, "5min", None) is None

    native_k, _ = router2._build_dataset_keys(stock, usd, "5minute")
    router2._data_store[native_k] = MagicMock()
    assert router2._bars_from_loaded_minutes(stock, 2, "5min", None) is None
    router2._data_store.pop(native_k)

    # Empty minute_df -> None; naive _datetime -> None (2099/2111); length < 1 -> None (2111)
    min_k, _ = router2._build_dataset_keys(stock, usd, "minute")
    mins = pd.date_range("2026-05-04 09:30", periods=30, freq="min", tz="America/New_York")
    min_df = _make_ohlcv(mins, price=150.0, tz=None, include_bid_ask=True, extra_cols={"missing": [False] * 30})
    min_df.index = mins
    router2._data_store[min_k] = Data(stock, min_df, timestep="minute", quote=usd)

    router2._datetime = datetime(2026, 5, 4, 10, 0)  # naive
    assert router2._bars_from_loaded_minutes(stock, 2, "5min", None) is None

    router2._datetime = ny.localize(datetime(2026, 5, 4, 10, 0))
    assert router2._bars_from_loaded_minutes(stock, 0, "5min", None) is None

    # Build with missing/non-session rows -> empty returns None (2134-2153)
    premarket_mins = pd.date_range("2026-05-04 08:00", periods=10, freq="min", tz="America/New_York")
    pm_df = _make_ohlcv(premarket_mins, price=150.0, tz=None)
    pm_df.index = premarket_mins
    assert router2._build_minute_rebuilt_series(stock, usd, pm_df, 5) is None

    zero_vol_df = min_df.copy()
    zero_vol_df["volume"] = 0.0
    assert router2._build_minute_rebuilt_series(stock, usd, zero_vol_df, 5) is None

    # Valid rebuild with bid/ask + missing column + _parse_source_symbol_bars returning None (2118)
    with patch.object(router2, "_parse_source_symbol_bars", return_value=None):
        assert router2._bars_from_loaded_minutes(stock, 2, "5min", None) is None

    # Missing bar before oldest -> returns None (2111)
    assert router2._bars_from_loaded_minutes(stock, 6, "5min", None) is None

    # _finished_open_labeled_day_bars all branches (2232-2257)
    assert router2._finished_open_labeled_day_bars(pd.DataFrame(), start, 5, None).empty
    df_with_dt = pd.DataFrame(
        {
            "datetime": [datetime(2026, 5, 1), datetime(2026, 5, 2), datetime(2026, 5, 3)],
            "close": [10.0, 11.0, 12.0],
            "missing": [False, True, False],
        }
    )
    out_td = router2._finished_open_labeled_day_bars(
        df_with_dt, datetime(2026, 5, 5), "bad_len", timedelta(days=1)
    )
    assert len(out_td) == 2
    out_int = router2._finished_open_labeled_day_bars(df_with_dt, datetime(2026, 5, 5), 1, 1)
    assert len(out_int) == 1

    # _record_consumed_history with timeshift (2286->2293), resolve_order_asset non-ibkr (2308),
    # _perpetual_adapter non-crypto_future (2320), get_contract_spec without adapter (2337),
    # get_perpetual_mark, get_funding_events, get_funding_coverage, symbol_not_found, record_missing_valuation (2354-2402)
    with patch("lumibot.tools.ibkr_history_health.record_required_history") as mock_req:
        router2.record_history_requirement(asset=stock, timestep="day", requested_bars=2, bars=None, timeshift=timedelta(days=1))
        mock_req.assert_called_once()
    assert theta_router.resolve_order_asset(Order("s", stock, 1, "buy"), []) is stock
    assert router2._perpetual_adapter(stock) is None
    with pytest.raises(ValueError, match="Derivative contract terms"):
        router2.get_contract_spec(stock)
    with patch.object(RoutedBacktestingPandas.__mro__[1], "get_perpetual_mark", return_value=(None, False)):
        assert router2.get_perpetual_mark(stock, start) == (None, False)
    with patch.object(RoutedBacktestingPandas.__mro__[1], "get_funding_events", return_value=[{"x": 1}]):
        assert router2.get_funding_events(stock, start, end) == [{"x": 1}]
    assert router2.get_funding_coverage(stock) is None
    assert theta_router.symbol_not_found(stock) is False
    with patch("lumibot.tools.ibkr_helper.symbol_not_found", return_value=True):
        assert router2.symbol_not_found(stock) is True
    theta_router.record_missing_valuation(stock)
    with patch("lumibot.tools.ibkr_history_health.record_required_history") as mock_val:
        router2.record_missing_valuation(stock)
        mock_val.assert_called_once()

    # _extract_routing_config object attr (2431), _normalize_routing None key & aliases (2440->2442, 2473-2474)
    assert RoutedBacktestingPandas._extract_routing_config(SimpleNamespace(backtesting_data_routing={"stock": "ibkr"})) == {"stock": "ibkr"}
    norm = RoutedBacktestingPandas._normalize_routing({None: "x", "futures": "ibkr", "cont_futures": "ibkr", "crypto": "binance"})
    assert norm["future"] == "ibkr" and norm["cont_future"] == "ibkr" and norm["crypto_future"] == "binance"

    # _provider_spec_for_asset defensive _registry=None & unknown exchange_id
    router2._registry = None
    router2._routing = {"default": "public"}
    router2._ccxt_exchange_id_hint = "not_a_real_exchange_xyz"
    with pytest.raises(RoutingProviderError, match="Unknown CCXT exchange_id"):
        router2._provider_spec_for_asset(Asset("BTC", "crypto"))


def test_routed_dividends_valuation_quotes_and_chains_edges():
    start = datetime(2026, 5, 1, 9, 30, tzinfo=timezone.utc)
    end = datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
    stock_alp = Asset("ALP", "stock")
    stock_poly = Asset("POLY", "stock")
    stock_ibkr = Asset("IBK", "stock")
    fut = Asset("MES", "future", expiration=date(2026, 6, 19))
    usd = Asset("USD", "forex")

    # 1) get_yesterday_dividends: alpaca (0.0), polygon (_corporate_action_dividends + error),
    #    _provider_spec_for_asset exception fallback, ibkr unverified actions repeat skip (2541, 2551->2553, 2594-2603, 2659)
    router = _make_router({"default": "ibkr"}, start=start, end=end)
    router._datetime = datetime(2026, 5, 4, 14, 0, tzinfo=timezone.utc)

    # Polygon corporate action dividends (both normal and exception raising RuntimeError)
    actions_df = pd.DataFrame({"Dividends": [0.5, 0.0]}, index=pd.DatetimeIndex(["2026-05-04", "2026-05-05"]))
    with patch.object(ibkr_helper, "_get_cached_equity_actions", return_value=actions_df):
        divs = router._corporate_action_dividends([stock_poly])
        assert divs[stock_poly] == 0.5
        # Cached on 2nd call
        assert router._corporate_action_dividends([stock_poly])[stock_poly] == 0.5

    with patch.object(ibkr_helper, "_get_cached_equity_actions", side_effect=RuntimeError("no actions")):
        with pytest.raises(RuntimeError, match="corporate_actions_unavailable"):
            router._corporate_action_dividends([Asset("ERRDIV", "stock")])

    # Alpaca routed returns 0.0; provider lookup error falls back to thetadata
    with (
        patch.object(router, "_provider_spec_for_asset", side_effect=[ProviderSpec("alpaca"), RuntimeError("bad spec")]),
        patch.object(RoutedBacktestingPandas.__mro__[1], "get_yesterday_dividends", return_value={stock_ibkr: 0.25}),
    ):
        res = router.get_yesterday_dividends([stock_alp, stock_ibkr])
        assert res[stock_alp] == 0.0 and res[stock_ibkr] == 0.25

    # Unverified actions retry skipped on 2nd call same day
    unverified_frame = _make_ohlcv([datetime(2026, 5, 4, tzinfo=timezone.utc)], extra_cols={"dividend": [0.0]})
    unverified_frame.attrs["actions_verified"] = False
    with (
        patch.object(router, "_get_backtest_daily_corporate_action_frame", return_value=unverified_frame),
        patch.object(ibkr_helper, "_get_cached_equity_actions", return_value=pd.DataFrame()),
        patch.object(ibkr_helper, "_append_equity_corporate_actions_daily", return_value=(unverified_frame, None)),
        patch("lumibot.tools.ibkr_history_health.record_optional_corporate_action_issue"),
    ):
        assert router.get_yesterday_dividends([stock_ibkr])[stock_ibkr] == 0.0
        assert router.get_yesterday_dividends([stock_ibkr])[stock_ibkr] == 0.0  # hits attempts[asset] == current_date

    # 2) _ibkr_futures_valuation_price & get_price_snapshot (2700-2729)
    with patch.object(router, "_update_pandas_data", return_value=None):
        assert router._ibkr_futures_valuation_price((fut, usd)) is None
        assert router.get_price_snapshot((fut, usd)) is None

    fut_key, _ = router._build_dataset_keys(fut, usd, "minute")
    fut_df = _make_ohlcv([datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)], price=5100.0)
    fut_data = Data(fut, fut_df, timestep="minute", quote=usd)
    router._data_store[fut_key] = fut_data
    with (
        patch.object(router, "_update_pandas_data", return_value=None),
        patch.object(ibkr_helper, "closed_futures_mark", return_value=5100.0),
    ):
        assert router.get_price_snapshot(fut) == {"price": 5100.0, "last_trade_price": 5100.0}

    # get_last_price raising ValueError -> closed_futures_mark fallback (2705-2706)
    router._datetime = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
    bad_fut_data = MagicMock()
    bad_fut_data.df = fut_df
    bad_fut_data.get_last_price.side_effect = ValueError("oob")
    router._data_store[fut_key] = bad_fut_data
    with (
        patch.object(router, "_update_pandas_data", return_value=None),
        patch.object(ibkr_helper, "closed_futures_mark", return_value=5050.0),
    ):
        assert router._ibkr_futures_valuation_price(fut) == 5050.0

    # get_price_snapshot for intraday IBKR stock with loaded intraday series (2717-2729)
    with (
        patch.object(router, "_has_loaded_intraday_series", return_value=True),
        patch.object(router, "get_last_price", return_value=199.5),
    ):
        snap = router.get_price_snapshot(stock_ibkr)
        assert snap == {"close": 199.5, "price": 199.5, "last_trade_price": 199.5}

    # 3) get_last_price & get_quote exception/day-alignment edges (2755, 2759, 2784-2796, 2808, 2820)
    router._timestep = "day"
    router._observed_intraday_cadence = False
    router._effective_day_mode = True
    with (
        patch.object(router, "_update_cadence_from_dt", side_effect=RuntimeError("cad err")),
        patch.object(router, "_provider_spec_for_asset", side_effect=RuntimeError("spec err")),
        patch.object(RoutedBacktestingPandas.__mro__[1], "get_last_price", return_value=123.0),
        patch.object(RoutedBacktestingPandas.__mro__[1], "get_quote", return_value=MagicMock()),
    ):
        assert router.get_last_price(stock_ibkr) == 123.0
        assert router.get_quote(stock_ibkr) is not None

    # _is_routed_stock_index_minute_lookup False branches & _warn_stock_index_minute_unavailable dedup (2755, 2759)
    assert router._is_routed_stock_index_minute_lookup(None, stock_ibkr) is False
    assert router._is_routed_stock_index_minute_lookup(ProviderSpec("ibkr"), Asset("EUR", "forex")) is False
    router.PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = False
    assert router._is_routed_stock_index_minute_lookup(ProviderSpec("ibkr"), stock_ibkr) is False
    router.PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = True
    router._warn_stock_index_minute_unavailable(stock_ibkr)
    router._warn_stock_index_minute_unavailable(stock_ibkr)  # dedup hit

    # get_quote day alignment for non-stock (forex) with _effective_day_mode (2796)
    router._timestep = "minute"
    with patch.object(RoutedBacktestingPandas.__mro__[1], "get_quote", return_value="q") as mock_q:
        router.get_quote(Asset("EUR", "forex"))
        assert mock_q.call_args.kwargs["timestep"] == "day"

    # _option_provider_spec with _registry=None (2808) & get_chains wrapping raw dict in Chains (2820)
    router._registry = None
    router._routing = {"option": "polygon", "default": "ibkr"}
    assert router._option_provider_spec().provider == "polygon"
    raw_chain = {"Multiplier": 100, "Exchange": "SMART", "UnderlyingSymbol": "AAPL", "Chains": {"CALL": {}, "PUT": {}}}
    with patch.object(router._registry._adapters["polygon"], "get_chains", return_value=raw_chain):
        chains = router.get_chains(stock_ibkr)
        assert isinstance(chains, Chains)


# ===========================================================================
# PART B: AlpacaBacktesting & _VersionedDataStore
# ===========================================================================


def _make_alpaca_bt(tmp_path, monkeypatch, *, timestep="minute", full_window=True, history_before_start=False, config=None, **kwargs):
    monkeypatch.setattr(alpaca_mod, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    ny = pytz.timezone("America/New_York")
    start = kwargs.pop("datetime_start", ny.localize(datetime(2026, 5, 4, 9, 30)))
    end = kwargs.pop("datetime_end", ny.localize(datetime(2026, 5, 8, 16, 0)))
    if config is None:
        config = {"API_KEY": "test-key", "API_SECRET": "test-secret", "PAPER": True}
    bt = AlpacaBacktesting(
        datetime_start=start,
        datetime_end=end,
        config=config,
        timestep=timestep,
        full_window=full_window,
        history_before_start=history_before_start,
        show_progress_bar=False,
        **kwargs,
    )
    bt._datetime = ny.localize(datetime(2026, 5, 5, 10, 30))
    return bt


def _option_asset(symbol="SPY", exp=date(2026, 5, 15), strike=500.0, right="CALL"):
    return Asset(symbol, asset_type=Asset.AssetType.OPTION, expiration=exp, strike=strike, right=right)


def test_alpaca_versioned_data_store_and_init_variants(tmp_path, monkeypatch):
    # _VersionedDataStore all mutator methods (lines 105-129)
    ds = _VersionedDataStore()
    ds["a"] = 1
    assert ds.revision == 1
    assert ds.setdefault("a", 2) == 1
    assert ds.revision == 1
    assert ds.setdefault("b", 2) == 2
    assert ds.revision == 2
    ds.update({"c": 3})
    assert ds.revision == 3
    assert ds.pop("c") == 3
    assert ds.revision == 4
    k, v = ds.popitem()
    assert (k, v) == ("b", 2) and ds.revision == 5
    del ds["a"]
    assert ds.revision == 6
    ds.clear()
    assert ds.revision == 7

    # __init__ edge paths:
    # - object config with routing attribute (334, 345)
    # - PAPER=False raises ValueError (395)
    # - invalid timestep raises ValueError (524)
    # - tzinfo mismatch raises ValueError (480)
    # - trading_client-only injection sets _alpaca_data=None (476)
    # - warm_up_trading_days > 0 (508-516)
    monkeypatch.setattr(alpaca_mod, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    ny = pytz.timezone("America/New_York")
    start = ny.localize(datetime(2026, 5, 4, 9, 30))
    end = ny.localize(datetime(2026, 5, 8, 16, 0))

    obj_cfg = SimpleNamespace(
        API_KEY="k", API_SECRET="s", PAPER=True, MARKET="NYSE", backtesting_data_routing={"index": "ibkr"}
    )
    bt_obj = AlpacaBacktesting(datetime_start=start, datetime_end=end, config=obj_cfg, warm_up_trading_days=2, show_progress_bar=False)
    assert bt_obj._other_source_routes == {"index": "ibkr"}
    assert bt_obj._data_datetime_start < bt_obj.datetime_start

    with pytest.raises(ValueError, match="paper accounts"):
        AlpacaBacktesting(datetime_start=start, datetime_end=end, config={"API_KEY": "k", "API_SECRET": "s", "PAPER": False})

    with pytest.raises(ValueError, match="same tzinfo"):
        AlpacaBacktesting(
            datetime_start=start,
            datetime_end=datetime(2026, 5, 8, 16, 0, tzinfo=timezone.utc),
            config={"API_KEY": "k", "API_SECRET": "s", "PAPER": True},
        )

    with pytest.raises(ValueError, match="Invalid timestep"):
        AlpacaBacktesting(
            datetime_start=start,
            datetime_end=end,
            config={"API_KEY": "k", "API_SECRET": "s", "PAPER": True},
            timestep="week",
        )

    bt_tc_only = AlpacaBacktesting(
        datetime_start=start, datetime_end=end, config={"PAPER": True}, trading_client=MagicMock(), show_progress_bar=False
    )
    assert bt_tc_only._alpaca_data is None

    # _current_datetime_ns naive/None (556) & _sanitize_base_and_quote_asset cache clear & string input (583)
    bt_obj._datetime = None
    assert bt_obj._current_datetime_ns() is None
    bt_obj._sanitized_asset_cache = {i: None for i in range(16385)}
    a_s, q_s = bt_obj._sanitize_base_and_quote_asset(Asset("AAPL", "stock"), None)
    assert a_s.symbol == "AAPL" and len(bt_obj._sanitized_asset_cache) == 1
    a_str, _ = bt_obj._sanitize_base_and_quote_asset("AAPL", None)
    assert a_str.symbol == "AAPL"


def test_alpaca_last_price_daily_marks_historical_and_cached_minutes(tmp_path, monkeypatch):
    bt = _make_alpaca_bt(tmp_path, monkeypatch, timestep="minute")
    ny = pytz.timezone("America/New_York")
    stock = Asset("AAPL", "stock")
    usd = bt.LUMIBOT_DEFAULT_QUOTE_ASSET

    # 1) get_last_price edges (632, 640, 646, 649, 652-683)
    # AlpacaSymbolHistoryUnavailable -> None (632) & generic Exception -> RuntimeError (633-634)
    with patch.object(bt, "get_historical_prices_between_dates", side_effect=AlpacaSymbolHistoryUnavailable("gone")):
        assert bt.get_last_price(stock) is None
    with patch.object(bt, "get_historical_prices_between_dates", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError, match="Unable to fetch"):
            bt.get_last_price(stock)

    # Empty df -> None; minute tiny price -> quantize path (649); position < 0 -> ValueError (640, 646)
    with patch.object(bt, "get_historical_prices_between_dates", return_value=pd.DataFrame()):
        assert bt.get_last_price(stock) is None

    tiny_ts = [ny.localize(datetime(2026, 5, 5, 10, 30))]
    tiny_df = _make_ohlcv(tiny_ts, price=0.00001, tz=None)
    tiny_df.index = pd.DatetimeIndex(tiny_ts)
    with patch.object(bt, "get_historical_prices_between_dates", return_value=tiny_df):
        assert bt.get_last_price(stock) is not None

    bt._datetime = ny.localize(datetime(2026, 5, 4, 9, 0))
    with patch.object(bt, "get_historical_prices_between_dates", return_value=tiny_df):
        with pytest.raises(ValueError, match="not found"):
            bt.get_last_price(stock)

    # Fallback when _option_mark_arrays returns None (644-653)
    bt._datetime = ny.localize(datetime(2026, 5, 5, 10, 30))
    with (
        patch.object(bt, "get_historical_prices_between_dates", return_value=tiny_df),
        patch.object(bt, "_option_mark_arrays", return_value=None),
    ):
        assert bt.get_last_price(stock) is not None
    bt._datetime = ny.localize(datetime(2026, 5, 4, 9, 0))
    with (
        patch.object(bt, "get_historical_prices_between_dates", return_value=tiny_df),
        patch.object(bt, "_option_mark_arrays", return_value=None),
    ):
        with pytest.raises(ValueError, match="not found"):
            bt.get_last_price(stock)

    # Resampled timestep path in get_last_price (655-683): empty, day, pandas intraday, polars-like intraday
    bt._datetime = ny.localize(datetime(2026, 5, 5, 10, 30))
    bt._timestep = "90min"  # forces resample_rule="90min"
    with patch.object(bt, "get_historical_prices", return_value=None):
        assert bt.get_last_price(stock) is None
    with patch.object(bt, "get_historical_prices", return_value=Bars(tiny_df, "ALPACA", stock, quote=usd)):
        assert bt.get_last_price(stock) is not None
    class _PolarsLikeDF:
        empty = False

        def __getitem__(self, _k):
            return [123.45]

    polars_like = SimpleNamespace(df=_PolarsLikeDF())
    with patch.object(bt, "get_historical_prices", return_value=polars_like):
        assert bt.get_last_price(stock) == pytest.approx(123.45)

    # 2) get_last_prices edges (698, 701, 703-704, 714)
    bt._timestep = "minute"
    opt1 = _option_asset("SPY", date(2026, 5, 15), 500.0, "CALL")
    opt2 = _option_asset("SPY", date(2026, 5, 15), 505.0, "CALL")
    with (
        patch.object(bt, "_other_source_for", side_effect=[MagicMock(), None, None]),
        patch.object(bt, "prefetch_option_bars", side_effect=RuntimeError("batch fail")),
        patch.object(AlpacaBacktesting.__mro__[1], "get_last_prices", return_value={}),
    ):
        bt.get_last_prices([None, stock, opt1, opt2])

    with (
        patch.object(bt, "_sanitize_base_and_quote_asset", side_effect=ValueError("bad asset")),
        patch.object(AlpacaBacktesting.__mro__[1], "get_last_prices", return_value={}),
    ):
        bt.get_last_prices([stock])

    with patch.object(bt, "prefetch_option_bars", side_effect=AlpacaOptionsDataPlanError("no plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt.get_last_prices([opt1, opt2])

    # 3) _previous_daily_bar & _daily_bar_mark_at edges (765, 775-776, 822, 834)
    assert bt._previous_daily_bar(opt1, usd, timedelta(hours=1)) is None
    with patch.object(bt, "_normalize_timestep_for_source", return_value=("day", "2D")):
        assert bt._previous_daily_bar(stock, usd, timedelta(hours=1)) is None
    with patch.object(bt, "get_historical_prices_between_dates", side_effect=RuntimeError("err")):
        assert bt._previous_daily_bar(stock, usd, timedelta(hours=1)) is None

    # _daily_bar_mark_at when previous_frame.index >= stamp.normalize() (822) & NaN price (834)
    bt._datetime = ny.localize(datetime(2026, 5, 5, 8, 0))  # pre-open
    day_df = _make_ohlcv([ny.localize(datetime(2026, 5, 5, 0, 0))], price=100.0, tz=None)
    day_df.index = pd.DatetimeIndex([ny.localize(datetime(2026, 5, 5, 0, 0))])
    with patch.object(bt, "_previous_daily_bar", return_value=(day_df, 0)):
        assert bt._daily_bar_mark_at(day_df, 0, stock, usd) is None

    bt._datetime = ny.localize(datetime(2026, 5, 5, 11, 0))  # during session
    nan_df = day_df.copy()
    nan_df["open"] = np.nan
    assert bt._daily_bar_mark_at(nan_df, 0, stock, usd) is None

    # 4) get_historical_prices edges (890, 949, 951, 1001)
    with pytest.raises(ValueError, match="Length must be positive"):
        bt.get_historical_prices(stock, 0)
    with patch.object(bt, "get_historical_prices_between_dates", side_effect=AlpacaSymbolHistoryUnavailable("no")):
        assert bt.get_historical_prices(stock, 2) is None
    with patch.object(bt, "get_historical_prices_between_dates", side_effect=RuntimeError("fail")):
        with pytest.raises(RuntimeError, match="Unable to fetch"):
            bt.get_historical_prices(stock, 2)
    with (
        patch.object(bt, "get_historical_prices_between_dates", return_value=tiny_df),
        patch.object(bt, "_newest_bar_position", return_value=99),
    ):
        with pytest.raises(ValueError, match="exceeds the dataset range"):
            bt.get_historical_prices(stock, 1)

    # 5) _bars_from_cached_minutes edge guards (1046-1047, 1051, 1069, 1071, 1099)
    assert bt._bars_from_cached_minutes(stock, usd, "badminute", "5min", bt._datetime, 2, True) is None
    bt._refresh_cache = True
    assert bt._bars_from_cached_minutes(stock, usd, "5minute", "5min", bt._datetime, 2, True) is None
    bt._refresh_cache = False

    # Load from disk cache when not in store + empty minutes + outside session (1069, 1071, 1099)
    min_key = bt._get_asset_key(base_asset=stock, quote_asset=usd, timestep="minute")
    cache_dir = Path(tmp_path) / "alpaca"
    cache_dir.mkdir(parents=True, exist_ok=True)
    # Empty CSV triggers 1071
    pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume"]).to_csv(cache_dir / f"{min_key}.csv", index=False)
    assert bt._bars_from_cached_minutes(stock, usd, "5minute", "5min", bt._datetime, 2, True) is None

    # After-hours bar fails session check (1099)
    ah_ts = pd.date_range("2026-05-05 16:00", periods=10, freq="min", tz="America/New_York")
    ah_df = _make_ohlcv(ah_ts, price=150.0, tz=None)
    ah_df.index = ah_ts
    bt._data_store[min_key] = ah_df
    assert bt._bars_from_cached_minutes(stock, usd, "5minute", "5min", ny.localize(datetime(2026, 5, 5, 16, 15)), 2, True) is None

    # 6) _normalize_timestep_for_source, _get_alpaca_timeframe, _get_trading_times_for_timestep, _resample_ohlcv_dataframe (1125, 1173-1211)
    assert bt._normalize_timestep_for_source("90min") == ("minute", "90min")
    with pytest.raises(ValueError, match="native 1Day"):
        bt._get_alpaca_timeframe("2day")
    tf_2h = bt._get_alpaca_timeframe("120min")
    assert tf_2h.amount == 2 and tf_2h.unit == TimeFrameUnit.Hour
    tf_15m = bt._get_alpaca_timeframe("15min")
    assert tf_15m.amount == 15 and tf_15m.unit == TimeFrameUnit.Minute

    pcal = pd.DataFrame(
        {
            "market_open": [ny.localize(datetime(2026, 5, 5, 9, 30))],
            "market_close": [ny.localize(datetime(2026, 5, 5, 10, 0))],
        }
    )
    assert len(bt._get_trading_times_for_timestep(pcal, "2day")) >= 1
    assert len(bt._get_trading_times_for_timestep(pcal, "15min")) == 2
    assert bt._resample_ohlcv_dataframe(pd.DataFrame(), "5min").empty


def test_alpaca_companion_client_throttle_rate_limit_and_opra_clamp(tmp_path, monkeypatch):
    bt = _make_alpaca_bt(tmp_path, monkeypatch, config={"API_KEY": "k", "API_SECRET": "s", "PAPER": True, "backtesting_data_routing": {"index": "ibkr"}})
    vix = Asset("VIX", "index")
    stock = Asset("AAPL", "stock")

    # _other_source_for (1262-1278): cached_asset_type_key miss + lazy companion creation
    stock._cached_asset_type_key = "stock"
    assert bt._other_source_for(stock) is None
    with patch("lumibot.backtesting.routed_backtesting.RoutedBacktestingPandas") as mock_rbp:
        comp = MagicMock()
        mock_rbp.return_value = comp
        assert bt._other_source_for(vix) is comp
        assert comp._datetime == bt._datetime

    # _get_trading_client (1379-1390): injected, oauth, missing credentials
    bt._trading_client = None
    bt._injected_trading_client = MagicMock()
    assert bt._get_trading_client() is bt._injected_trading_client

    bt._trading_client = None
    bt._injected_trading_client = None
    bt._alpaca_credentials = {"oauth_token": "tok", "paper": True}
    with patch("alpaca.trading.client.TradingClient", return_value=MagicMock()) as mock_tc:
        assert bt._get_trading_client() is mock_tc.return_value

    bt._trading_client = None
    bt._alpaca_credentials = {"paper": True}
    with pytest.raises(ValueError, match="API key/secret or an OAuth token"):
        bt._get_trading_client()

    # _throttle_alpaca_requests (1404, 1415): prune old timestamps & wait when at limit
    now_m = time.monotonic()
    bt._alpaca_request_times = deque([now_m - 120.0] + [now_m - 1.0] * bt.ALPACA_MAX_REQUESTS_PER_MINUTE)
    slept = []
    bt._sleep = lambda s: slept.append(s)
    bt._throttle_alpaca_requests()
    assert len(slept) == 1

    # _rate_limit_wait_seconds (1435-1443): Retry-After, invalid Retry-After + X-RateLimit-Reset, fallback backoff
    e_ra = SimpleNamespace(response=SimpleNamespace(headers={"Retry-After": "12"}))
    assert bt._rate_limit_wait_seconds(e_ra, 1) == 12.0
    e_reset = SimpleNamespace(response=SimpleNamespace(headers={"Retry-After": "bad", "X-RateLimit-Reset": str(time.time() + 15)}))
    assert 1.0 <= bt._rate_limit_wait_seconds(e_reset, 1) <= 60.0
    e_bad = SimpleNamespace(response=SimpleNamespace(headers={"X-RateLimit-Reset": "bad"}))
    assert bt._rate_limit_wait_seconds(e_bad, 2) == 10.0

    # _clamp_recent_opra_request (1508, 1512): missing model_copy + end=None
    assert bt._clamp_recent_opra_request(SimpleNamespace()) == (None, False)
    req = SimpleNamespace(start=None, end=None, model_copy=lambda update: SimpleNamespace(**update))
    clamped, empty = bt._clamp_recent_opra_request(req)
    assert clamped is not None and empty is False


def test_alpaca_option_chains_first_dates_probe_and_contracts(tmp_path, monkeypatch):
    bt = _make_alpaca_bt(tmp_path, monkeypatch)
    # Disable real S3 remote cache everywhere
    monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: None)

    # _as_date (1622-1628) & _option_client_has_credentials (1661)
    assert bt._as_date(datetime(2026, 5, 1, 10, 0)) == date(2026, 5, 1)
    assert bt._as_date("2026-05-02") == date(2026, 5, 2)
    assert bt._as_date("not-a-date") is None
    assert bt._option_client_has_credentials(None) is False

    # _get_underlying_price_for_chain_probe (1676-1693)
    bt._data_store = {
        123: pd.DataFrame(),
        "SPY-option_USD": _make_ohlcv([datetime(2026, 5, 1, tzinfo=timezone.utc)], price=5.0),
        "SPY-empty": pd.DataFrame(),
        "SPY-bad": pd.DataFrame({"close": ["bad"]}, index=pd.DatetimeIndex([datetime(2026, 5, 1, tzinfo=timezone.utc)])),
        "SPY-stock_USD": _make_ohlcv([datetime(2026, 5, 10, tzinfo=timezone.utc)], price=520.0),
    }
    assert bt._get_underlying_price_for_chain_probe("SPY", date(2026, 5, 1)) == 520.0
    bt._data_store = {"OTHER-stock": _make_ohlcv([datetime(2026, 5, 1, tzinfo=timezone.utc)], price=100.0)}
    assert bt._get_underlying_price_for_chain_probe("SPY", date(2026, 5, 1)) is None

    # _expiration_active_on_date (1962-1991)
    assert bt._expiration_active_on_date(date(2026, 5, 15), date(2026, 5, 1), {"has_any_bars": True, "first_dates": {"2026-05-15": "bad"}}) is True
    assert bt._expiration_active_on_date(
        date(2026, 5, 15), date(2026, 4, 1),
        {"has_any_bars": True, "probe_start": "bad", "first_dates": {"2026-05-15": "2026-05-01"}},
    ) is False
    assert bt._expiration_active_on_date(
        date(2026, 5, 20), date(2026, 5, 1),
        {"has_any_bars": True, "probe_end": "bad", "first_dates": {f"2026-05-0{i}": "2026-04-01" for i in range(1, 7)}},
    ) is False
    assert bt._expiration_active_on_date(
        date(2026, 5, 22), date(2026, 5, 1),  # Friday (weekday == 4) -> returns True (1991)
        {"has_any_bars": True, "probe_end": "2026-05-31", "first_dates": {"2026-05-01": "2026-04-01"}},
    ) is True

    # _get_option_month_first_dates (1723-1948):
    # Setup 6+ expiries in a month (including non-Friday) so probe executes!
    month = date(2026, 5, 1)
    exps = [date(2026, 5, 4), date(2026, 5, 6), date(2026, 5, 8), date(2026, 5, 11), date(2026, 5, 13), date(2026, 5, 15)]
    bt._option_contract_months = {
        ("SPY", month): [(e, r, k, "SPY") for e in exps for r in ("PUT", "CALL") for k in (490.0, 500.0, 510.0)]
    }
    # Add underlying price variation so use_far_probe=True (1837)
    bt._data_store = {
        "SPY-stock_USD": pd.DataFrame(
            {"close": [400.0, 500.0]},
            index=pd.DatetimeIndex([datetime(2025, 11, 1, tzinfo=timezone.utc), datetime(2026, 5, 1, tzinfo=timezone.utc)]),
        )
    }

    # (a) Pre-existing unreadable disk file + remote cache error (1723-1724, 1762-1773)
    fd_path = Path(bt._option_month_first_dates_file("SPY", month))
    fd_path.parent.mkdir(parents=True, exist_ok=True)
    fd_path.write_text("{corrupt", encoding="utf-8")

    # (b) Single-symbol chunk response (1891) & MultiIndex + empty response + persist error (1947-1948)
    bt._enable_option_chain_first_dates_probe = True
    bt._option_client = MagicMock()
    bt._option_client.get_option_bars = MagicMock()

    # Plan error path (1918-1920)
    with patch.object(bt, "_alpaca_request", side_effect=AlpacaOptionsDataPlanError("no opt plan")):
        res_plan = bt._get_option_month_first_dates("SPY", [month])
        assert res_plan[month]["probed"] is False

    # Cached retry_after hit (_meta_is_fresh lines 1741-1744)
    res_retry = bt._get_option_month_first_dates("SPY", [month])
    assert res_retry[month]["probed"] is False

    # Generic exception path (1927-1929)
    bt._option_month_first_dates.clear()
    with patch.object(bt, "_alpaca_request", side_effect=RuntimeError("net err")):
        res_err = bt._get_option_month_first_dates("SPY", [month])
        assert res_err[month]["probed"] is False

    # Future month where probe_end_dt <= probe_start_dt (1814-1816)
    far_month = date(2030, 5, 1)
    bt._option_contract_months[("SPY", far_month)] = [(date(2030, 5, d), "CALL", 500.0, "SPY") for d in (1, 2, 3, 6, 7, 8)]
    res_far = bt._get_option_month_first_dates("SPY", [far_month])
    assert res_far[far_month]["probed"] is False

    # Successful probe with chunk_size=1 hitting non-MultiIndex df branch (1896-1902) + write failure (1947-1948)
    bt._option_month_first_dates.clear()
    single_df = _make_ohlcv([datetime(2026, 4, 20, tzinfo=timezone.utc)], price=5.0)
    with (
        patch.object(bt, "ALPACA_OPTION_SYMBOLS_PER_REQUEST", 1),
        patch.object(bt, "_alpaca_request", return_value=SimpleNamespace(df=single_df)),
        patch("builtins.open", side_effect=OSError("disk full")),
    ):
        res_ok = bt._get_option_month_first_dates("SPY", [month])
        assert res_ok[month]["probed"] is True and res_ok[month]["has_any_bars"] is True

    # _load_option_months & _write_option_month error branches (2035-2078, 2100-2103)
    fake_rc = MagicMock()
    fake_rc.enabled = True
    fake_rc.ensure_local_file.side_effect = RuntimeError("s3 down")
    fake_rc.on_local_update.side_effect = RuntimeError("s3 upload fail")
    m_path = Path(bt._option_month_file("AAPL", date(2026, 5, 1)))
    m_path.parent.mkdir(parents=True, exist_ok=True)
    m_path.write_text("{bad json", encoding="utf-8")
    with (
        patch("lumibot.tools.backtest_cache.get_backtest_cache", return_value=fake_rc),
        patch.object(bt, "_fetch_option_contracts", return_value=[(date(2026, 5, 15), "CALL", 200.0, "AAPL")]),
    ):
        bt._load_option_months("AAPL", [date(2026, 5, 1), date(2026, 7, 1)])  # non-consecutive months -> line 2078
    with patch("builtins.open", side_effect=OSError("readonly")):
        bt._write_option_month("AAPL", date(2026, 5, 1), [(date(2026, 5, 15), "CALL", 200.0, "AAPL")], None)

    # _alpaca_option_root (2179, 2183-2184), _parse_option_contract (2195-2211), get_chains (2247, 2260), _listed_occ_symbols (2320-2321)
    spx_no_exp = Asset("SPX", asset_type=Asset.AssetType.OPTION, strike=5000.0, right="CALL")
    assert bt._alpaca_option_root(spx_no_exp) == "SPX"
    spx_bad_strike = SimpleNamespace(symbol="SPX", expiration=date(2026, 5, 15), right="CALL", strike="bad")
    assert bt._alpaca_option_root(spx_bad_strike) in ("SPX", "SPXW")

    assert bt._parse_option_contract(SimpleNamespace(size="bad"), "SPY") is None
    assert bt._parse_option_contract(SimpleNamespace(size=50), "SPY") is None
    assert bt._parse_option_contract(SimpleNamespace(size=100, root_symbol="OTHER"), "SPY") is None
    assert bt._parse_option_contract(SimpleNamespace(size=100, root_symbol="SPY", expiration_date=date(2026, 5, 15), type="CALL", strike_price="bad"), "SPY") is None

    bt._chain_constraints = {"min_expiration_date": date(2026, 5, 20), "max_expiration_date": date(2026, 5, 10)}
    assert bt.get_chains("SPY")["Chains"] == {"CALL": {}, "PUT": {}}  # string asset (2247) & max < min (2260)
    bt._chain_constraints = None

    assert bt._listed_occ_symbols([SimpleNamespace(expiration=date(2026, 5, 15), right="CALL", symbol="SPY", strike="bad")]) == set()


def test_alpaca_option_prefetch_extend_backfill_marks_and_history_edges(tmp_path, monkeypatch):
    bt = _make_alpaca_bt(tmp_path, monkeypatch, timestep="minute")
    ny = pytz.timezone("America/New_York")
    usd = bt.LUMIBOT_DEFAULT_QUOTE_ASSET
    opt1 = _option_asset("SPY", date(2026, 5, 15), 500.0, "CALL")
    opt2 = _option_asset("SPY", date(2026, 5, 15), 505.0, "CALL")
    opt3 = _option_asset("SPY", date(2026, 5, 15), 510.0, "CALL")
    ts1 = ny.localize(datetime(2026, 5, 5, 10, 0))
    ts2 = ny.localize(datetime(2026, 5, 5, 10, 1))
    occ1 = bt._occ_symbol(opt1)
    occ2 = bt._occ_symbol(opt2)

    mi_df = pd.DataFrame(
        {"open": [2.0, 2.5], "high": [2.2, 2.6], "low": [1.9, 2.4], "close": [2.1, 2.55], "volume": [10, 20]},
        index=pd.MultiIndex.from_tuples([(occ1, ts1), (occ2, ts2)], names=["symbol", "timestamp"]),
    )

    # 1) prefetch_option_bars: _refresh_cache + speculative + CSV hit + error wrapping + group eviction (2367-2465)
    bt._refresh_cache = True
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("no")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt.prefetch_option_bars([opt1], speculative=True)
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError, match="Failed to fetch data"):
            bt.prefetch_option_bars([opt1], speculative=True)

    bt._option_prefetch_groups = {f"k{i}": [] for i in range(8193)}
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", return_value=SimpleNamespace(df=mi_df)):
        n = bt.prefetch_option_bars([opt1, opt2], until=ts1, speculative=True)
        assert n == 2
    bt._refresh_cache = False

    # Load from CSV hit with speculative=True (2382)
    k3 = bt._get_asset_key(base_asset=opt3, quote_asset=usd, timestep="minute")
    with patch.object(bt, "_load_ohlcv_into_data_store", return_value=True):
        bt.prefetch_option_bars([opt3], speculative=True)
        assert k3 in bt._option_speculative_keys

    # 2) _extend_option_frames & _extend_option_frame errors (2514-2534, 2757-2761)
    k1 = bt._get_asset_key(base_asset=opt1, quote_asset=usd, timestep="minute")
    bt._option_covered_until[k1] = pd.Timestamp(ts1)
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._extend_option_frames({k1: (opt1, usd)}, "minute")
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("ext fail")):
        with pytest.raises(RuntimeError, match="Failed to fetch data"):
            bt._extend_option_frames({k1: (opt1, usd)}, "minute")
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._extend_option_frame(k1, opt1, usd, "minute")
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("ext1 fail")):
        with pytest.raises(RuntimeError, match="Failed to fetch data"):
            bt._extend_option_frame(k1, opt1, usd, "minute")

    # 3) _fast_option_store_key eviction (2603) & _listed_sibling_options edges (2612, 2627, 2640)
    bt._fast_option_key_cache = {i: None for i in range(8193)}
    bt._fast_option_store_key(opt1, usd, "minute")
    assert len(bt._fast_option_key_cache) == 1

    assert bt._listed_sibling_options(Asset("SPY", "option"), usd, "minute") == []
    bt._option_contract_months = {
        ("SPY", date(2026, 5, 1)): [
            (date(2026, 5, 15), "CALL", 500.0, "SPY"),
            (date(2026, 5, 15), "CALL", 500.0, "SPY"),  # duplicate strike (2627)
            (date(2026, 5, 15), "PUT", 500.0, "SPY"),
        ]
    }
    sibs = bt._listed_sibling_options(_option_asset("SPY", date(2026, 5, 15), 520.0, "CALL"), usd, "minute")
    assert any(s.strike == 520.0 for s in sibs)  # line 2640

    # 4) _get_option_bars_frame & _first_load_from_lookup_month (2656, 2681, 2703-2711, 2735)
    bt._datetime = None
    assert bt._first_load_from_lookup_month(opt1) is False
    bt._datetime = ny.localize(datetime(2026, 5, 5, 10, 30))

    bt._data_store.clear()
    bt._option_scan_misses = {i: 1 for i in range(4097)}
    with (
        patch.object(bt, "_first_load_from_lookup_month", return_value=False),
        patch.object(bt, "get_historical_prices_between_dates", side_effect=AlpacaOptionHistoryUnavailable("none")),
    ):
        empty_f = bt._get_option_bars_frame(opt1, usd, "minute")
        assert empty_f.empty

    # _batched_backfill_candidates (2795, 2801), _backfill_option_frames (2841-2860), _backfill_option_frame (2887-2904)
    k2 = bt._get_asset_key(base_asset=opt2, quote_asset=usd, timestep="minute")
    bt._option_prefetch_groups = {k1: [(k1, opt1, usd), (k2, opt2, usd)]}
    assert bt._batched_backfill_candidates(k1, opt1, usd, {}, bt._data_store) == {}  # 2795
    lf_ts = pd.Timestamp(ny.localize(datetime(2026, 5, 5, 0, 0)))
    bt._option_loaded_from = {k1: lf_ts, k2: lf_ts + pd.Timedelta(days=1)}
    assert list(bt._batched_backfill_candidates(k1, opt1, usd, bt._option_loaded_from, bt._data_store).keys()) == [k1]  # 2801

    bt._option_loaded_from = {k1: lf_ts, k2: lf_ts}
    bt._data_store[k1] = pd.DataFrame(columns=["open", "high", "low", "close", "volume"], index=pd.DatetimeIndex([], tz=bt.tzinfo))
    bt._data_store[k2] = bt._data_store[k1].copy()
    bt._option_covered_until[k1] = pd.Timestamp(ts2)
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._backfill_option_frames({k1: (opt1, usd), k2: (opt2, usd)}, "minute")
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("bf fail")):
        with pytest.raises(RuntimeError, match="Failed to fetch data"):
            bt._backfill_option_frames({k1: (opt1, usd), k2: (opt2, usd)}, "minute")
    empty_mi = pd.DataFrame(columns=["open", "high", "low", "close", "volume"], index=pd.MultiIndex.from_arrays([[], []], names=["symbol", "timestamp"]))
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", return_value=SimpleNamespace(df=empty_mi)):
        bt._backfill_option_frames({k1: (opt1, usd), k2: (opt2, usd)}, "minute")

    bt._option_loaded_from[k1] = lf_ts
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._backfill_option_frame(k1, opt1, usd, "minute")
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("bf1 fail")):
        with pytest.raises(RuntimeError, match="Failed to fetch data"):
            bt._backfill_option_frame(k1, opt1, usd, "minute")
    bt._option_covered_until.pop(k1, None)
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", return_value=SimpleNamespace(df=empty_mi)):
        bt._backfill_option_frame(k1, opt1, usd, "minute")  # line 2904

    # 5) _get_option_historical_prices resampled empty (2975-2977)
    with (
        patch.object(bt, "_get_option_bars_frame", return_value=_make_ohlcv([ts1], price=2.0)),
        patch.object(bt, "_resample_ohlcv_dataframe", return_value=pd.DataFrame()),
    ):
        assert bt._get_option_historical_prices(
            opt1, 1, timestep="90min", source_timestep="minute", resample_rule="90min",
            timeshift=None, quote=usd, return_polars=False, remove_incomplete_current_bar=True,
        ) is None

    # 6) _search_stamps_cursor (3034), _option_mark_arrays (3063-3090), recent_bar_arrays (3106-3148), _get_option_last_price (3176-3242)
    assert bt._search_stamps_cursor(np.array([], dtype=np.int64), 100, [-1]) == -1
    assert bt._option_mark_arrays(pd.DataFrame(), "day") is None
    bt._option_mark_cache = {i: None for i in range(8193)}
    assert bt._option_mark_arrays(pd.DataFrame(), "minute") == ()
    assert bt._option_mark_arrays(pd.DataFrame({"open": [1.0]}, index=pd.DatetimeIndex([datetime(2026, 5, 5)])), "minute") is None
    assert bt._option_mark_arrays(pd.DataFrame({"only_open": [1.0]}, index=pd.DatetimeIndex([ts1])), "minute") is None

    # as_unit exception fallback in _option_mark_arrays (3084-3087)
    good_opt_df = _make_ohlcv([ts1, ts2], price=2.0, tz=None)
    good_opt_df.index = pd.DatetimeIndex([ts1, ts2])
    bt._option_mark_cache = {i: None for i in range(8193)}
    assert bt._option_mark_arrays(good_opt_df, "minute") is not None

    # recent_bar_arrays guard branches (3106-3148)
    assert bt.recent_bar_arrays(Asset("AAPL", "stock"), 2) is None  # 3106
    with patch.object(bt, "_other_source_for", return_value=MagicMock()):
        assert bt.recent_bar_arrays(opt1, 2) is None  # 3110
    bt._timestep = "day"
    assert bt.recent_bar_arrays(opt1, 2) is None  # 3113
    bt._timestep = "minute"
    bt._datetime = None
    assert bt.recent_bar_arrays(opt1, 2) is None  # 3116
    bt._datetime = ny.localize(datetime(2026, 5, 5, 10, 5))
    with patch.object(bt, "_get_option_bars_frame", return_value=None):
        assert bt.recent_bar_arrays(opt1, 2) is None  # 3129
    with patch.object(bt, "_get_option_bars_frame", return_value=good_opt_df), patch.object(bt, "_current_datetime_ns", return_value=None):
        arrs = bt.recent_bar_arrays(opt1, 2)
        assert arrs is not None and len(arrs[0]) == 2
    bt._history_before_start = True
    with patch.object(bt, "_get_option_bars_frame", return_value=good_opt_df):
        assert bt.recent_bar_arrays(opt1, 10) is None  # 3148
    bt._history_before_start = False

    # _get_option_last_price edges: marks=None fallback, NaN, tiny price, _option_loaded_from short-circuit (3176-3242)
    nan_opt_df = good_opt_df.copy()
    nan_opt_df["close"] = np.nan
    nan_opt_df["open"] = np.nan
    with patch.object(bt, "_get_option_bars_frame", return_value=nan_opt_df):
        assert bt._get_option_last_price(opt1, usd) is None  # 3187

    tiny_opt_df = good_opt_df.copy()
    tiny_opt_df["close"] = 0.00001
    with patch.object(bt, "_get_option_bars_frame", return_value=tiny_opt_df):
        assert bt._get_option_last_price(opt1, usd) is not None  # 3193

    with (
        patch.object(bt, "_get_option_bars_frame", return_value=good_opt_df),
        patch.object(bt, "_option_mark_arrays", return_value=None),
    ):
        assert bt._get_option_last_price(opt1, usd) == pytest.approx(2.0)  # 3176, 3199

    bt._timestep = "day"
    with patch.object(bt, "_get_option_historical_prices", return_value=Bars(nan_opt_df, "ALPACA", opt1, quote=usd)):
        with patch.object(bt, "_daily_bar_mark", return_value=None):
            assert bt._get_option_last_price(opt1, usd) is None
    bt._timestep = "minute"
    with patch.object(bt, "_get_option_bars_frame", return_value=None), patch.object(
        bt, "_get_option_historical_prices", return_value=Bars(nan_opt_df, "ALPACA", opt1, quote=usd)
    ):
        assert bt._get_option_last_price(opt1, usd) is None  # 3242


def test_alpaca_keys_download_as_traded_prefetch_reach_back_and_reindex(tmp_path, monkeypatch):
    bt = _make_alpaca_bt(tmp_path, monkeypatch, timestep="minute", history_before_start=True)
    ny = pytz.timezone("America/New_York")
    stock1 = Asset("AAPL", "stock")
    stock2 = Asset("MSFT", "stock")
    usd = bt.LUMIBOT_DEFAULT_QUOTE_ASSET
    opt1 = _option_asset("SPY", date(2026, 5, 15), 500.0, "CALL")
    opt2 = _option_asset("SPY", date(2026, 5, 15), 505.0, "CALL")

    # 1) _get_asset_key / _build_asset_key / loaded_option_minute_frames / _occ_symbol / _option_request_end / _history_request
    with pytest.raises(ValueError, match="Base asset"):
        bt._get_asset_key(base_asset=None, quote_asset=usd)
    with pytest.raises(ValueError, match="Base asset"):
        bt._build_asset_key(base_asset=None, quote_asset=usd)
    assert bt._build_asset_key(base_asset=stock1, quote_asset=None)  # 3337
    assert bt._build_asset_key(base_asset=stock1, quote_asset=usd, timestep=None)  # 3355

    # Cache evictions in _get_asset_key (3312, 3321, 3327)
    bt._asset_key_id_cache = {i: None for i in range(65537)}
    bt._asset_key_memo = {i: "x" for i in range(100_001)}
    bt._get_asset_key(base_asset=stock1, quote_asset=usd, timestep="day")
    assert len(bt._asset_key_memo) == 1

    assert bt.loaded_option_minute_frames(Asset("SPY", "stock")) == []  # 3398
    str_exp_opt = SimpleNamespace(symbol="SPY", strike=500.0, expiration="2026-05-15", right="CALL")
    assert bt._occ_symbol(str_exp_opt) == "SPY260515C00500000"  # 3418

    # _option_request_end edges (3434-3455)
    dt_exp_opt = SimpleNamespace(expiration=datetime(2026, 5, 15, 16, 0))
    no_exp_opt = SimpleNamespace(expiration=None)
    assert bt._option_request_end([no_exp_opt], None, datetime(2026, 6, 1)) == datetime(2026, 6, 1)  # 3436
    assert bt._option_request_end([], None, datetime(2026, 6, 1)) == datetime(2026, 6, 1)  # 3439
    # naive end & clamped < floor (3453, 3455)
    res_end = bt._option_request_end([dt_exp_opt], datetime(2026, 5, 20), datetime(2026, 6, 1))
    assert res_end.tzinfo is None

    # _history_request crypto & recent end clamp (3491, 3497)
    future_end = datetime.now(pytz.UTC) + timedelta(days=2)
    _, creq = bt._history_request(
        base_asset=Asset("BTC", "crypto"), quote_asset=usd, timestep="minute",
        data_datetime_start=bt._data_datetime_start, data_datetime_end=future_end, auto_adjust=True,
    )
    assert isinstance(creq, CryptoBarsRequest)

    # 2) _download_and_cache_ohlcv_data validation errors & error paths (3528-3600)
    base_kw = dict(
        base_asset=stock1, quote_asset=usd, timestep="day", market="NYSE", tzinfo=ny,
        data_datetime_start=bt._data_datetime_start, data_datetime_end=bt._data_datetime_end, auto_adjust=True,
    )
    for bad_field in base_kw:
        kw = dict(base_kw)
        kw[bad_field] = None
        with pytest.raises(ValueError, match=bad_field):
            bt._download_and_cache_ohlcv_data(**kw)

    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._download_and_cache_ohlcv_data(**base_kw)
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("dl boom")):
        with pytest.raises(RuntimeError, match="Failed to fetch data"):
            bt._download_and_cache_ohlcv_data(**base_kw)
    # CryptoBarsRequest branch (3581)
    c_kw = dict(base_kw, base_asset=Asset("BTC", "crypto"))
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", return_value=SimpleNamespace(df=pd.DataFrame())):
        with pytest.raises(AlpacaSymbolHistoryUnavailable):
            bt._download_and_cache_ohlcv_data(**c_kw)

    # 3) prefetch_backtest_as_traded_daily_closes & get_backtest_as_traded_daily_closes (3710-3776)
    bt.prefetch_backtest_as_traded_daily_closes(["AAPL"])  # < 2 stocks -> return (3716)
    with (
        patch.object(bt, "_prefetch_stock_history", side_effect=RuntimeError("skip")),
        patch.object(bt, "_stock_bars_in_groups", return_value={}),
    ):
        bt.prefetch_backtest_as_traded_daily_closes(["AAPL", "MSFT", "AAPL", Asset("BTC", "crypto")])
        # Second call: all already in _as_traded_daily_closes -> return (3724)
        bt.prefetch_backtest_as_traded_daily_closes(["AAPL", "MSFT"])

    assert bt.get_backtest_as_traded_daily_closes(Asset("BTC", "crypto")) is None  # 3744
    with patch.object(bt, "_stock_bars_in_groups", side_effect=RuntimeError("no raw")):
        assert bt.get_backtest_as_traded_daily_closes("NVDA") is None  # 3758-3760

    raw_s = pd.Series([100.0], index=pd.DatetimeIndex([date(2026, 5, 5)]))
    bt._as_traded_daily_closes["GOOG"] = raw_s
    with patch.object(bt, "get_historical_prices_between_dates", side_effect=RuntimeError("no adj")):
        assert bt.get_backtest_as_traded_daily_closes("GOOG") is None  # 3769-3771

    bt._as_traded_frames.pop("GOOG", None)
    disjoint_adj = pd.DataFrame({"close": [100.0]}, index=pd.DatetimeIndex([datetime(2026, 5, 7, 15, 0, tzinfo=timezone.utc)]))
    with patch.object(bt, "get_historical_prices_between_dates", return_value=disjoint_adj):
        assert bt.get_backtest_as_traded_daily_closes("GOOG") is None  # empty after dropna (3776)

    # 4) _prefetch_stock_history edges (3822-3899)
    bt._prefetch_stock_history([stock1], 5, "day", None, None)  # < 2 -> 3822
    bt._prefetch_stock_history([opt1, Asset("BTC", "crypto")], 5, None, None, None)  # < 2 stocks -> 3831, 3833, 3838

    # Prefetch window + history_before_start segment branches
    k_s1 = bt._get_asset_key(base_asset=stock1, quote_asset=usd, timestep="day")
    k_s2 = bt._get_asset_key(base_asset=stock2, quote_asset=usd, timestep="day")
    d_ts = [ny.localize(datetime(2026, 5, 4, 0, 0)), ny.localize(datetime(2026, 5, 5, 0, 0))]
    day_rows = pd.DataFrame({"timestamp": d_ts, "open": [100.0, 101.0], "high": [102.0, 103.0], "low": [99.0, 100.0], "close": [101.0, 102.0], "volume": [1000, 1000]})
    bt._refresh_cache = True
    with patch.object(bt, "_stock_bars_in_groups", return_value={"AAPL": day_rows, "MSFT": day_rows}):
        bt._prefetch_stock_history([stock1, stock2], 20, "day", None, None)
    bt._refresh_cache = False
    # Second call with keys in tried & attempts/existing segment
    bt._history_reach_attempts.add((k_s1, 20, "day", bt._datetime.date()))
    bt._prefetch_stock_history([stock1, stock2], 20, "day", None, None)

    # 5) _load_ohlcv_into_data_store errors (3977-3978, 3999-4001)
    bad_csv = Path(tmp_path) / "alpaca" / "BAD_KEY.csv"
    bad_csv.parent.mkdir(parents=True, exist_ok=True)
    bad_csv.write_text("not_timestamp,open\n1,2\n", encoding="utf-8")
    with patch("os.path.getsize", side_effect=OSError("stat err")):
        assert bt._load_ohlcv_into_data_store("BAD_KEY") is False

    # 6) _reach_back_for_history, _reach_back_option_frames, _history_segment, _finish_history_segment (4076-4285)
    k_o1 = bt._get_asset_key(base_asset=opt1, quote_asset=usd, timestep="minute")
    k_o2 = bt._get_asset_key(base_asset=opt2, quote_asset=usd, timestep="minute")
    k_o3 = bt._get_asset_key(base_asset=_option_asset("SPY", date(2026, 5, 15), 510.0, "CALL"), quote_asset=usd, timestep="minute")
    empty_opt = pd.DataFrame(columns=["open", "high", "low", "close", "volume"], index=pd.DatetimeIndex([], tz=bt.tzinfo))
    bt._data_store[k_o1] = empty_opt
    bt._data_store[k_o2] = empty_opt
    bt._data_store[k_o3] = empty_opt
    bt._option_prefetch_groups = {
        k_o1: [
            (k_o1, opt1, usd),
            (k_o2, opt2, usd),
            (k_o3, _option_asset("SPY", date(2026, 5, 15), 510.0, "CALL"), usd),
        ]
    }
    needed_s = ny.localize(datetime(2026, 4, 20, 0, 0))
    loaded_s = bt._data_datetime_start
    bt._history_reach_attempts.add((k_o3, 5, "minute", bt._datetime.date()))  # hits 4121
    bt._history_loaded_from[k_o2] = loaded_s  # matches; also test mismatch on another member

    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("plan")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._reach_back_option_frames(
                key=k_o1, asset=opt1, quote=usd, source_timestep="minute",
                needed_start=needed_s, loaded_start=loaded_s, length=5, timestep="minute", search_datetime=bt._datetime,
            )
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("rb fail")):
        with pytest.raises(RuntimeError, match="Failed to fetch option history batch"):
            bt._reach_back_option_frames(
                key=k_o1, asset=opt1, quote=usd, source_timestep="minute",
                needed_start=needed_s, loaded_start=loaded_s, length=5, timestep="minute", search_datetime=bt._datetime,
            )

    prev_ts = ny.localize(datetime(2026, 5, 1, 10, 0))
    rb_mi = pd.DataFrame(
        {"open": [1.5], "high": [1.6], "low": [1.4], "close": [1.55], "volume": [5]},
        index=pd.MultiIndex.from_tuples([(bt._occ_symbol(opt1), prev_ts)], names=["symbol", "timestamp"]),
    )
    bt._refresh_cache = True
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", return_value=SimpleNamespace(df=rb_mi)):
        merged = bt._reach_back_for_history(
            asset=opt1, quote=usd, source_timestep="minute", frame=empty_opt,
            search_datetime=bt._datetime, length=5, timestep="minute",
        )
        assert merged is not None and len(merged) == 1  # hits 4076, 4190, 4204
    bt._refresh_cache = False

    # _history_segment for CryptoBarsRequest + errors (4245, 4255-4258, 4285)
    btc = Asset("BTC", "crypto")
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=AlpacaOptionsDataPlanError("p")):
        with pytest.raises(AlpacaOptionsDataPlanError):
            bt._history_segment(btc, usd, "day", needed_s, loaded_s)
    with patch("lumibot.backtesting.alpaca_backtesting.fetch_alpaca_bars", side_effect=RuntimeError("seg err")):
        with pytest.raises(RuntimeError, match="Failed to fetch history"):
            bt._history_segment(btc, usd, "day", needed_s, loaded_s)

    bt._finish_history_segment("SEG_REF", pd.DataFrame({"timestamp": pd.DatetimeIndex([], tz=bt.tzinfo), "open": [], "high": [], "low": [], "close": [], "volume": []}), btc, "day", needed_s, loaded_s, refresh=True)
    assert bt._refreshed_keys["SEG_REF"] is True  # line 4285

    # 7) get_historical_prices_between_dates & _reindex_and_fill (4314, 4322, 4352-4362, 4386, 4392)
    with pytest.raises(ValueError, match="Base asset"):
        bt.get_historical_prices_between_dates(base_asset=None)
    bt._refresh_cache = True
    bt._refreshed_keys.clear()
    with patch.object(bt, "_download_and_cache_ohlcv_data", side_effect=lambda **kw: bt._data_store.__setitem__(
        bt._get_asset_key(base_asset=kw["base_asset"], quote_asset=kw["quote_asset"], timestep=kw["timestep"],
                          market=kw["market"], tzinfo=kw["tzinfo"], data_datetime_start=kw["data_datetime_start"],
                          data_datetime_end=kw["data_datetime_end"], auto_adjust=kw["auto_adjust"]),
        pd.DataFrame(),
    )):
        bt.get_historical_prices_between_dates(base_asset=stock1)  # hits 4322, 4352-4362
    bt._refresh_cache = False

    # _reindex_and_fill: timestamp index reset (4386) & missing required columns error (4392)
    idx_df = _make_ohlcv([ny.localize(datetime(2026, 5, 5, 0, 0))], price=100.0, tz=None)
    idx_df.index = pd.DatetimeIndex([ny.localize(datetime(2026, 5, 5, 0, 0))], name="timestamp")
    out_re = bt._reindex_and_fill(idx_df, pd.DatetimeIndex([ny.localize(datetime(2026, 5, 5, 0, 0))]), "day")
    assert len(out_re) == 1
    with pytest.raises(ValueError, match="missing the following required columns"):
        bt._reindex_and_fill(pd.DataFrame({"timestamp": [ny.localize(datetime(2026, 5, 5, 0, 0))]}), pd.DatetimeIndex([]), "day")
