from datetime import date, datetime, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
from lumibot.backtesting.routed_backtesting import (
    ProviderSpec,
    RoutedBacktestingPandas,
    _DataFrameRoutingAdapter,
    _IbkrRoutingAdapter,
)
from lumibot.data_sources.pandas_data import PandasData
from lumibot.entities import Asset, Data, Order


def _make_minute_df(start="2026-09-08 00:00:00+00:00", periods=10, freq="16h", price=2500.0):
    idx = pd.date_range(start=start, periods=periods, freq=freq, tz="UTC")
    return pd.DataFrame(
        {
            "open": [price] * periods,
            "high": [price + 1.0] * periods,
            "low": [price - 1.0] * periods,
            "close": [price + 0.5] * periods,
            "volume": [100] * periods,
        },
        index=idx,
    )


def _new_routed_with_ibkr_cache(symbol="MGC", multiplier=10, min_tick=0.1, timestep="5minute"):
    router = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
    router._data_store = {}
    router._find_asset_in_data_store_cache = {}
    router._missing_asset_warned = set()
    router._timestep = "minute"
    router._effective_day_mode = False
    router._data_store_revision = 0
    router.datetime_start = datetime(2026, 9, 8, 0, 0, tzinfo=timezone.utc)
    router.datetime_end = datetime(2026, 9, 14, 16, 0, tzinfo=timezone.utc)
    now = datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)
    router.get_datetime = lambda: now
    router.get_timestep = lambda: "minute"

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    seed_asset = Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE, multiplier=multiplier)
    seed_asset.min_tick = min_tick
    # Include both the lookback start (2026-09-08) and bars through 2026-09-14 14:15 UTC
    idx = pd.DatetimeIndex(
        [
            pd.Timestamp("2026-09-08 00:00:00+00:00"),
            pd.Timestamp("2026-09-14 14:00:00+00:00"),
            pd.Timestamp("2026-09-14 14:05:00+00:00"),
            pd.Timestamp("2026-09-14 14:10:00+00:00"),
            pd.Timestamp("2026-09-14 14:15:00+00:00"),
        ]
    )
    df = pd.DataFrame(
        {"open": 2500.0, "high": 2501.0, "low": 2499.0, "close": 2500.5, "volume": 100},
        index=idx,
    )
    data = Data(seed_asset, df, timestep="minute", quote=quote)
    canonical_key, _ = router._build_dataset_keys(seed_asset, quote, timestep)
    router._data_store[canonical_key] = data

    adapter = _IbkrRoutingAdapter(router)
    adapter._history_as_of = datetime(2026, 12, 1, tzinfo=timezone.utc)
    adapter._get_price_data = lambda **kwargs: pytest.fail("Cache hit must not call _get_price_data")
    return router, adapter, quote, canonical_key, data, now


def test_routed_ibkr_adapter_preserves_multiplier_across_all_cache_hit_paths():
    router, adapter, quote, canonical_key, data, now = _new_routed_with_ibkr_cache(
        symbol="MGC", multiplier=10, min_tick=0.1, timestep="5minute"
    )
    spec = ProviderSpec(provider="ibkr")

    # 1. Existing DataFrame range hit
    fresh_existing = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert fresh_existing.multiplier == 1
    adapter.update_pandas_data(
        asset=fresh_existing,
        quote_asset=quote,
        length=2,
        timestep="5minute",
        start_dt=now,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    assert fresh_existing.multiplier == 10
    assert getattr(fresh_existing, "min_tick", None) == pytest.approx(0.1)

    # 2. Fast-cover cache hit (populated by call #1)
    assert canonical_key in adapter._verified_fast_cover
    fresh_fast = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert fresh_fast.multiplier == 1
    adapter.update_pandas_data(
        asset=fresh_fast,
        quote_asset=quote,
        length=2,
        timestep="5minute",
        start_dt=now,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    assert fresh_fast.multiplier == 10
    assert getattr(fresh_fast, "min_tick", None) == pytest.approx(0.1)

    # 3. _fully_loaded_series hit (clear fast_cover first)
    adapter._verified_fast_cover.clear()
    adapter._fully_loaded_series.add(canonical_key)
    adapter._prefetch_start_by_series[canonical_key] = datetime(2026, 9, 10, 0, 0, tzinfo=timezone.utc)
    fresh_full = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert fresh_full.multiplier == 1
    adapter.update_pandas_data(
        asset=fresh_full,
        quote_asset=quote,
        length=2,
        timestep="5minute",
        start_dt=now,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    assert fresh_full.multiplier == 10
    assert getattr(fresh_full, "min_tick", None) == pytest.approx(0.1)


def test_routed_dataframe_adapter_preserves_multiplier_on_cache_hit():
    router, _, quote, _, _, now = _new_routed_with_ibkr_cache(
        symbol="MES", multiplier=5, min_tick=0.25, timestep="minute"
    )
    adapter = _DataFrameRoutingAdapter(router)
    adapter._fetch_df = lambda **kwargs: pytest.fail("Cache hit must not call _fetch_df")
    spec = ProviderSpec(provider="databento")
    fresh = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert fresh.multiplier == 1

    adapter.update_pandas_data(
        asset=fresh,
        quote_asset=quote,
        length=2,
        timestep="minute",
        start_dt=now,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    assert fresh.multiplier == 5
    assert getattr(fresh, "min_tick", None) == pytest.approx(0.25)


def test_ibkr_backtesting_pull_bars_fast_path_preserves_multiplier_and_min_tick():
    source = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    source._data_store = {}
    source._find_asset_in_data_store_cache = {}
    source._missing_asset_warned = set()
    source._fully_loaded_series = set()
    source._prefetch_start_by_series = {}
    source._prefetch_end_by_series = {}
    source._empty_prefetch_series = set()
    source._cont_future_roots = set()
    source.exchange = None
    source._timestep = "minute"
    now = datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)
    source.datetime_start = datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc)
    source.datetime_end = datetime(2026, 9, 14, 16, 0, tzinfo=timezone.utc)
    source.get_datetime = lambda: now
    source.get_timestep = lambda: "minute"

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    seed_asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    seed_asset.min_tick = 0.25
    df = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=10, freq="1min", price=5800.0)
    data = Data(seed_asset, df, timestep="minute", quote=quote)
    data.repair_times_and_fill(df.index)
    canonical_key, legacy_key = source._build_dataset_keys(seed_asset, quote, "minute", None)
    source._data_store[canonical_key] = data
    source._data_store[legacy_key] = data
    fully_loaded_key = (seed_asset, quote, "minute", source._normalize_exchange_key(None))
    source._fully_loaded_series.add(fully_loaded_key)
    source._prefetch_start_by_series[fully_loaded_key] = datetime(2026, 9, 10, 0, 0, tzinfo=timezone.utc)

    recreated = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated.multiplier == 1
    bars = source._pull_source_symbol_bars(recreated, length=2, timestep="minute")
    assert bars is not None
    assert recreated.multiplier == 5
    assert getattr(recreated, "min_tick", None) == pytest.approx(0.25)


def test_pandas_data_preserves_multiplier_across_cold_and_warm_find_asset_cache():
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    seed = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=2)
    seed.min_tick = 0.25
    df = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=10, freq="1min", price=20000.0)
    data = Data(seed, df, timestep="minute", quote=quote)
    data.repair_times_and_fill(df.index)

    ds = PandasData(
        datetime_start=datetime(2026, 9, 14, 12, 0, tzinfo=timezone.utc),
        datetime_end=datetime(2026, 9, 14, 14, 15, tzinfo=timezone.utc),
        pandas_data={(seed, quote): data},
    )
    ds._datetime = datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)

    first_recreated = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    assert first_recreated.multiplier == 1
    assert ds.get_last_price(first_recreated) is not None
    assert first_recreated.multiplier == 2
    assert getattr(first_recreated, "min_tick", None) == pytest.approx(0.25)

    # Warm _find_asset_in_data_store_cache hit with a second brand-new instance
    second_recreated = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    assert second_recreated.multiplier == 1
    assert ds.find_asset_in_data_store(second_recreated, quote) is not None
    assert second_recreated.multiplier == 2
    assert getattr(second_recreated, "min_tick", None) == pytest.approx(0.25)


def test_routed_resolve_order_asset_and_broker_fill_preserve_cached_multiplier():
    router, _, quote, _, _, now = _new_routed_with_ibkr_cache(
        symbol="MGC", multiplier=10, min_tick=0.1, timestep="5minute"
    )
    router._provider_spec_for_asset = lambda asset: ProviderSpec(provider="ibkr")
    router._registry = SimpleNamespace(adapter_for_spec=lambda spec: SimpleNamespace())

    broker = BacktestingBroker.__new__(BacktestingBroker)
    broker.data_source = router
    broker.get_tracked_positions = lambda strategy: []
    broker._validate_data_source_order = lambda order: None
    broker._audit_enabled = lambda: False
    broker.stream = SimpleNamespace(dispatch=lambda *a, **kw: None)
    broker._futures_lot_ledgers = {}
    from collections import defaultdict
    broker._futures_lot_ledgers = defaultdict(list)

    # Recreated Asset with default multiplier=1 passed directly into Order without history lookup
    recreated_for_order = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated_for_order.multiplier == 1
    order = Order(
        strategy="test",
        asset=recreated_for_order,
        quantity=1,
        side=Order.OrderSide.BUY,
        order_class=Order.OrderClass.BRACKET,
        secondary_limit_price=2520.0,
        secondary_stop_price=2480.0,
    )
    broker._submit_order(order)
    assert order.asset.asset_type == Asset.AssetType.FUTURE
    assert order.asset.expiration == date(2026, 10, 28)
    assert order.asset.multiplier == 10
    assert getattr(order.asset, "min_tick", None) == pytest.approx(0.1)
    assert all(child.asset.multiplier == 10 for child in order.child_orders)

    # Verify realized P&L uses multiplier=10 (+$100 for +10 pt move), NOT 1x (+$10)
    strategy = SimpleNamespace(name="test", _name="test", cash=50_000.0)
    strategy._set_cash_position = lambda new_cash: setattr(strategy, "cash", new_cash)
    broker._process_futures_fill(strategy, order, 2500.0, 1.0)
    close_order = Order(
        strategy="test",
        asset=Asset("MGC", asset_type=Asset.AssetType.FUTURE, expiration=order.asset.expiration),
        quantity=1,
        side=Order.OrderSide.SELL,
    )
    assert close_order.asset.multiplier == 1  # Freshly constructed without multiplier
    broker._process_futures_fill(strategy, close_order, 2510.0, 1.0)
    assert strategy.cash == pytest.approx(50_100.0)


def test_sync_never_overwrites_explicit_caller_multiplier():
    router, adapter, quote, _, _, now = _new_routed_with_ibkr_cache(
        symbol="MES", multiplier=5, min_tick=0.25, timestep="5minute"
    )
    spec = ProviderSpec(provider="ibkr")
    custom = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    custom.min_tick = 0.5
    adapter.update_pandas_data(
        asset=custom,
        quote_asset=quote,
        length=2,
        timestep="5minute",
        start_dt=now,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    assert custom.multiplier == 50
    assert custom.min_tick == pytest.approx(0.5)

    # Caller override (50x) must NEVER poison shared metadata for subsequent recreated assets (must stay 5x!)
    subsequent = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert subsequent.multiplier == 1
    adapter.update_pandas_data(
        asset=subsequent,
        quote_asset=quote,
        length=2,
        timestep="5minute",
        start_dt=now,
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    assert subsequent.multiplier == 5
    assert getattr(subsequent, "min_tick", None) == pytest.approx(0.25)


def test_ibkr_contract_metadata_helper_never_overwrites_explicit_caller_multiplier(monkeypatch):
    from lumibot.tools import ibkr_helper

    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda **kwargs: 999999)
    monkeypatch.setitem(ibkr_helper._CONTRACT_INFO_MEMO, 999999, {"multiplier": "5", "minTick": 0.25})
    explicit = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
    explicit.min_tick = 0.5
    ibkr_helper._maybe_apply_future_contract_metadata(asset=explicit, exchange=None)
    assert explicit.multiplier == 77
    assert explicit.min_tick == pytest.approx(0.5)

    default_asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    ibkr_helper._maybe_apply_future_contract_metadata(asset=default_asset, exchange=None)
    assert default_asset.multiplier == 5
    assert getattr(default_asset, "min_tick", None) == pytest.approx(0.25)


def test_strategy_last_price_cache_ibkr_get_quote_and_expiry_settlement_preserve_multiplier():
    from collections import defaultdict
    from lumibot.strategies.strategy import Strategy

    # 1. IBKR get_quote preserves multiplier & min_tick on recreated CONT_FUTURE
    source = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    source._data_store = {}
    source._find_asset_in_data_store_cache = {}
    source._missing_asset_warned = set()
    source._fully_loaded_series = set()
    source._prefetch_start_by_series = {}
    source._prefetch_end_by_series = {}
    source._empty_prefetch_series = set()
    source._cont_future_roots = set()
    source.exchange = None
    source._timestep = "minute"
    now = datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)
    source.datetime_start = datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc)
    source.datetime_end = datetime(2026, 9, 14, 16, 0, tzinfo=timezone.utc)
    source.get_datetime = lambda: now
    source.get_timestep = lambda: "minute"

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    seed = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=10)
    seed.min_tick = 0.1
    df = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=10, freq="1min", price=2500.0)
    data = Data(seed, df, timestep="minute", quote=quote)
    data.repair_times_and_fill(df.index)
    minute_key = (seed, quote, "minute", source._normalize_exchange_key(None))
    source._data_store[minute_key] = data
    source._fully_loaded_series.add(minute_key)

    recreated_quote_asset = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    q = source.get_quote(recreated_quote_asset)
    assert q.price is not None
    assert recreated_quote_asset.multiplier == 10
    assert getattr(recreated_quote_asset, "min_tick", None) == pytest.approx(0.1)

    # 2. Strategy._last_price_request_cache hit syncs recreated CONT_FUTURE
    strat_stub = Strategy.__new__(Strategy)
    strat_stub.is_backtesting = True
    strat_stub.broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, datetime=now, data_source=source, quote_assets=set())
    strat_stub.quote_asset = quote
    strat_stub._last_price_request_cache = {(seed, quote, None): 2500.5}
    strat_stub._last_price_request_cache_datetime = now
    strat_stub._sanitize_user_asset = lambda a: a
    recreated_strat_asset = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated_strat_asset.multiplier == 1
    assert Strategy.get_last_price(strat_stub, recreated_strat_asset) == pytest.approx(2500.5)
    assert recreated_strat_asset.multiplier == 10
    assert getattr(recreated_strat_asset, "min_tick", None) == pytest.approx(0.1)

    # 3. BacktestingBroker.settle_expired_futures_contract syncs multiplier on recreated FUTURE position
    broker = BacktestingBroker.__new__(BacktestingBroker)
    broker.data_source = source
    broker._futures_lot_ledgers = defaultdict(list)
    broker._get_futures_settlement_price = lambda asset, pos, s: 2510.0
    broker._cancel_open_orders_for_asset = lambda *a, **kw: None
    broker.get_tracked_position = lambda *a, **kw: None
    broker.stream = SimpleNamespace(dispatch=lambda *a, **kw: None)
    broker.CASH_SETTLED = "cash_settled"

    expired_asset = Asset("MGC", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 10, 28))
    assert expired_asset.multiplier == 1
    pos = SimpleNamespace(asset=expired_asset, quantity=1, avg_fill_price=2500.0)
    settle_strat = SimpleNamespace(
        name="settle_test",
        _name="settle_test",
        cash=50_000.0,
        get_cash=lambda: settle_strat.cash,
        _set_cash_position=lambda c: setattr(settle_strat, "cash", c),
        create_order=lambda a, q, s: Order(strategy="settle_test", asset=a, quantity=q, side=s),
    )
    assert broker.settle_expired_futures_contract(pos, settle_strat) is True
    assert expired_asset.multiplier == 10
    assert settle_strat.cash == pytest.approx(50_100.0)


def test_cold_caller_override_never_poisons_ibkr_cache_for_subsequent_recreated_assets(monkeypatch):
    source = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    source._data_store = {}
    source._find_asset_in_data_store_cache = {}
    source._missing_asset_warned = set()
    source._equity_basis_snapshots = {}
    source._history_as_of = datetime(2026, 12, 1, tzinfo=timezone.utc)
    source.history_source = None
    source.exchange = None
    source._data_store_revision = 0

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

    def fake_get_price_data(**kwargs):
        df = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=10, freq="1min", price=5800.0)
        # Authoritative IBKR contract metadata says MES=5x, min_tick=0.25
        df.attrs["ibkr_contract_multiplier"] = 5
        df.attrs["ibkr_contract_min_tick"] = 0.25
        return df

    monkeypatch.setattr("lumibot.tools.ibkr_helper.get_price_data", fake_get_price_data)

    # Cold fetch with explicit caller override 77x
    override_asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
    override_asset.min_tick = 0.5
    source._update_pandas_data(
        override_asset,
        quote,
        "minute",
        start_dt=datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc),
        end_dt=datetime(2026, 9, 14, 14, 10, tzinfo=timezone.utc),
        exchange=None,
        include_after_hours=True,
    )
    # Caller's own object retains explicit 77x override
    assert override_asset.multiplier == 77
    assert override_asset.min_tick == pytest.approx(0.5)

    # Stored Data.asset and subsequent recreated default Asset MUST use authoritative 5x / 0.25, NOT 77x!
    canonical_key, _ = source._build_dataset_keys(override_asset, quote, "minute", None)
    assert source._data_store[canonical_key].asset.multiplier == 5
    recreated = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    source._sync_futures_contract_metadata(recreated)
    assert recreated.multiplier == 5
    assert getattr(recreated, "min_tick", None) == pytest.approx(0.25)

    # Default caller mutated AFTER fetch must NOT alias or poison stored Data.asset
    source2 = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    source2._data_store = {}
    source2._find_asset_in_data_store_cache = {}
    source2._missing_asset_warned = set()
    source2._equity_basis_snapshots = {}
    source2._history_as_of = datetime(2026, 12, 1, tzinfo=timezone.utc)
    source2.history_source = None
    source2.exchange = None
    source2._data_store_revision = 0
    default_caller = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    source2._update_pandas_data(
        default_caller,
        quote,
        "minute",
        start_dt=datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc),
        end_dt=datetime(2026, 9, 14, 14, 10, tzinfo=timezone.utc),
        exchange=None,
        include_after_hours=True,
    )
    assert default_caller.multiplier == 5
    default_caller.multiplier = 77  # Post-fetch caller mutation
    canonical_key2, _ = source2._build_dataset_keys(default_caller, quote, "minute", None)
    assert source2._data_store[canonical_key2].asset is not default_caller
    assert source2._data_store[canonical_key2].asset.multiplier == 5
    next_caller = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    source2._sync_futures_contract_metadata(next_caller)
    assert next_caller.multiplier == 5


def test_routed_get_quote_preserves_multiplier_and_isolates_cached_override_quote():
    from lumibot.entities import Quote

    router, _, quote, _, _, now = _new_routed_with_ibkr_cache(
        symbol="MNQ", multiplier=2, min_tick=0.25, timestep="minute"
    )
    router._provider_spec_for_asset = lambda asset: ProviderSpec(provider="ibkr")
    router._update_cadence_from_dt = lambda dt: None
    router._has_loaded_intraday_series = lambda a, q: True

    # Simulate an underlying quote cache returning the first caller's 77x Quote object on repeat calls
    from lumibot.backtesting import routed_backtesting as rb_mod

    orig_super = rb_mod.ThetaDataBacktestingPandas.get_quote
    cached_quote_holder = {}

    def caching_super_get_quote(self, asset, **kw):
        if "q" not in cached_quote_holder:
            cached_quote_holder["q"] = Quote(asset=asset, price=20000.0)
        return cached_quote_holder["q"]

    try:
        rb_mod.ThetaDataBacktestingPandas.get_quote = caching_super_get_quote
        override_asset = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
        q_override = router.get_quote(override_asset, quote=quote)
        assert override_asset.multiplier == 77
        assert q_override.asset.multiplier == 77

        # Subsequent default caller MUST get authoritative 2x on BOTH caller asset and returned Quote.asset!
        recreated1 = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
        q1 = router.get_quote(recreated1, quote=quote)
        assert recreated1.multiplier == 2
        assert q1.asset.multiplier == 2
        assert q1.asset is recreated1
        # Original override quote remained unmutated at 77x
        assert q_override.asset.multiplier == 77
    finally:
        rb_mod.ThetaDataBacktestingPandas.get_quote = orig_super


def test_ibkr_update_pandas_data_preserves_existing_multiplier_on_lookback_extension(monkeypatch):
    source = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    source._data_store = {}
    source._find_asset_in_data_store_cache = {}
    source._missing_asset_warned = set()
    source._equity_basis_snapshots = {}
    source._history_as_of = datetime(2026, 12, 1, tzinfo=timezone.utc)
    source.history_source = None
    source.exchange = None
    source._data_store_revision = 0

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    seed = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=10)
    seed.min_tick = 0.1
    df_existing = _make_minute_df(start="2026-09-14 14:05:00+00:00", periods=5, freq="1min")
    existing_data = Data(seed, df_existing, timestep="minute", quote=quote)
    canonical_key, _ = source._build_dataset_keys(seed, quote, "minute", None)
    source._data_store[canonical_key] = existing_data

    # Simulate a lookback extension fetch that returns cached bars without mutating the recreated asset
    df_earlier = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=5, freq="1min")
    monkeypatch.setattr("lumibot.tools.ibkr_helper.get_price_data", lambda **kwargs: df_earlier)

    recreated = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated.multiplier == 1
    source._update_pandas_data(
        recreated,
        quote,
        "minute",
        start_dt=datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc),
        end_dt=datetime(2026, 9, 14, 14, 5, tzinfo=timezone.utc),
        exchange=None,
        include_after_hours=True,
    )
    assert recreated.multiplier == 10
    assert getattr(recreated, "min_tick", None) == pytest.approx(0.1)
    assert source._data_store[canonical_key].asset.multiplier == 10


def test_ibkr_get_last_price_and_resolve_order_asset_preserve_cached_multiplier():
    source = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    source._data_store = {}
    source._find_asset_in_data_store_cache = {}
    source._missing_asset_warned = set()
    source._fully_loaded_series = set()
    source._prefetch_start_by_series = {}
    source._prefetch_end_by_series = {}
    source._empty_prefetch_series = set()
    source._cont_future_roots = set()
    source.exchange = None
    source._timestep = "minute"
    now = datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)
    source.datetime_start = datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc)
    source.datetime_end = datetime(2026, 9, 14, 16, 0, tzinfo=timezone.utc)
    source.get_datetime = lambda: now
    source.get_timestep = lambda: "minute"

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    seed = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    seed.min_tick = 0.25
    df = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=10, freq="1min", price=5800.0)
    data = Data(seed, df, timestep="minute", quote=quote)
    data.repair_times_and_fill(df.index)
    minute_key = (seed, quote, "minute", source._normalize_exchange_key(None))
    source._data_store[minute_key] = data
    source._fully_loaded_series.add(minute_key)

    recreated_price = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated_price.multiplier == 1
    assert source.get_last_price(recreated_price) is not None
    assert recreated_price.multiplier == 50
    assert getattr(recreated_price, "min_tick", None) == pytest.approx(0.25)

    recreated_order_asset = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
    order = Order(strategy="test", asset=recreated_order_asset, quantity=1, side=Order.OrderSide.BUY)
    resolved = source.resolve_order_asset(order, [])
    assert resolved.asset_type == Asset.AssetType.FUTURE
    assert resolved.multiplier == 50
    assert getattr(resolved, "min_tick", None) == pytest.approx(0.25)


def test_routed_ibkr_futures_valuation_price_preserves_cached_multiplier():
    router, _, quote, _, _, now = _new_routed_with_ibkr_cache(
        symbol="MNQ", multiplier=2, min_tick=0.25, timestep="minute"
    )
    router._update_pandas_data = lambda *a, **kw: None
    recreated = Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated.multiplier == 1
    price = router._ibkr_futures_valuation_price(recreated, quote=quote)
    assert price is not None
    assert recreated.multiplier == 2
    assert getattr(recreated, "min_tick", None) == pytest.approx(0.25)


def test_routed_adapters_store_detached_keys_and_agent_resolution_books_authoritative_pnl(monkeypatch):
    """Data-store keys in routed/IBKR adapters must hold detached canonical assets so 77x overrides or
    post-fetch caller mutations never leak through resolve_asset_and_quote into agent orders."""
    from types import SimpleNamespace
    from lumibot.backtesting.routed_backtesting import ProviderSpec, _DataFrameRoutingAdapter, _IbkrRoutingAdapter
    from lumibot.components.agents.asset_resolution import resolve_asset_and_quote

    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    df_bars = _make_minute_df(start="2026-09-14 14:00:00+00:00", periods=10, freq="1min", price=5800.0)
    df_bars.attrs["ibkr_contract_multiplier"] = 5
    df_bars.attrs["ibkr_contract_min_tick"] = 0.25
    spec = ProviderSpec(provider="ibkr")

    # 1. _DataFrameRoutingAdapter with 77x caller override + post-fetch mutation
    router_df = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
    router_df._data_store = {}
    router_df._find_asset_in_data_store_cache = {}
    router_df._data_store_revision = 0
    router_df.datetime_start = datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc)
    router_df.datetime_end = datetime(2026, 9, 14, 16, 0, tzinfo=timezone.utc)
    router_df.get_datetime = lambda: datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)
    router_df.get_timestep = lambda: "minute"
    router_df.get_start_datetime_and_ts_unit = lambda length, ts, start_dt=None, start_buffer=None: (
        datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc),
        "minute",
    )
    adapter_df = _DataFrameRoutingAdapter(router_df)
    adapter_df._fetch_df = lambda **kw: df_bars.copy()
    override_caller = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
    adapter_df.update_pandas_data(
        asset=override_caller,
        quote_asset=quote,
        length=10,
        timestep="minute",
        start_dt=datetime(2026, 9, 14, 14, 10, tzinfo=timezone.utc),
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    override_caller.multiplier = 99
    for key, val in router_df._data_store.items():
        key_asset = key[0] if isinstance(key, tuple) else key
        assert key_asset is not override_caller
        assert key_asset.multiplier == 5
        assert val.asset.multiplier == 5
    strat_df = SimpleNamespace(broker=SimpleNamespace(data_source=router_df))
    resolved_df, _ = resolve_asset_and_quote(strat_df, symbol="MES", asset_type="cont_future")
    assert resolved_df.multiplier == 5
    # Verify 10-point MES fill books $50, not $770 or $990
    assert 10.0 * resolved_df.multiplier == pytest.approx(50.0)
    # Mutating resolved asset must NOT contaminate _data_store for subsequent calls
    resolved_df.multiplier = 88
    resolved_df_2, _ = resolve_asset_and_quote(strat_df, symbol="MES", asset_type="cont_future")
    assert resolved_df_2.multiplier == 5

    # 2. _IbkrRoutingAdapter with 77x caller override + post-fetch mutation
    router_ib = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
    router_ib._data_store = {}
    router_ib._find_asset_in_data_store_cache = {}
    router_ib._data_store_revision = 0
    router_ib.datetime_start = datetime(2026, 9, 14, 14, 0, tzinfo=timezone.utc)
    router_ib.datetime_end = datetime(2026, 9, 14, 16, 0, tzinfo=timezone.utc)
    router_ib.get_datetime = lambda: datetime(2026, 9, 14, 14, 8, tzinfo=timezone.utc)
    router_ib.get_timestep = lambda: "minute"
    adapter_ib = _IbkrRoutingAdapter(router_ib)
    monkeypatch.setattr("lumibot.tools.ibkr_helper.get_price_data", lambda **kw: df_bars.copy())
    override_caller_ib = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
    adapter_ib.update_pandas_data(
        asset=override_caller_ib,
        quote_asset=quote,
        length=10,
        timestep="minute",
        start_dt=datetime(2026, 9, 14, 14, 10, tzinfo=timezone.utc),
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=spec,
    )
    override_caller_ib.multiplier = 99
    for key, val in router_ib._data_store.items():
        key_asset = key[0] if isinstance(key, tuple) else key
        assert key_asset is not override_caller_ib
        assert key_asset.multiplier == 5
        assert val.asset.multiplier == 5
    strat_ib = SimpleNamespace(broker=SimpleNamespace(data_source=router_ib))
    resolved_ib, _ = resolve_asset_and_quote(strat_ib, symbol="MES", asset_type="cont_future")
    assert resolved_ib.multiplier == 5
    assert 10.0 * resolved_ib.multiplier == pytest.approx(50.0)
    assert getattr(resolved_ib, "min_tick", None) == pytest.approx(0.25)


def test_direct_indicator_store_lookup_restores_recreated_mgc_multiplier_without_overwriting_overrides():
    """Direct Indicators._read_store_entry lookups (cold + _store_df_cache hit) must sync
    recreated MGC CONT_FUTURE assets to 10x/0.1 while leaving explicit overrides (77x) untouched."""
    from lumibot.entities import Data
    from lumibot.indicators.indicators import Indicators

    idx = pd.date_range("2026-09-14 14:00:00+00:00", periods=10, freq="1min", tz="UTC")
    df_bars = pd.DataFrame(
        {
            "open": [2600.0 + i for i in range(10)],
            "high": [2601.0 + i for i in range(10)],
            "low": [2599.0 + i for i in range(10)],
            "close": [2600.5 + i for i in range(10)],
            "volume": [50.0] * 10,
        },
        index=idx,
    )
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    stored_mgc = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=10)
    setattr(stored_mgc, "min_tick", 0.1)
    d_mgc = Data(stored_mgc, df_bars, timestep="minute", quote=quote)
    d_mgc.repair_times_and_fill(idx)

    ds = InteractiveBrokersRESTBacktesting.__new__(InteractiveBrokersRESTBacktesting)
    ds._data_store = {(stored_mgc, quote, "minute", "AUTO"): d_mgc}
    ds._find_asset_in_data_store_cache = {}
    ds._data_store_revision = 0
    ds._datetime = idx[-1].to_pydatetime()

    strat = SimpleNamespace(
        broker=SimpleNamespace(data_source=ds, market="24/7"),
        is_backtesting=True,
        quote_asset=quote,
        get_datetime=lambda: idx[-1].to_pydatetime(),
    )
    inds = Indicators(strat)

    # First lookup (cold _store_df_cache)
    recreated_1 = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated_1.multiplier == 1
    val1 = inds.calculate(recreated_1, "sma", timestep="minute", parameters={"length": 3}, quote=quote)
    assert val1 is not None
    assert recreated_1.multiplier == 10
    assert getattr(recreated_1, "min_tick", None) == pytest.approx(0.1)

    # Second lookup on same bar (hits _store_df_cache)
    recreated_2 = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated_2.multiplier == 1
    val2 = inds.calculate(recreated_2, "sma", timestep="minute", parameters={"length": 3}, quote=quote)
    assert val2 == pytest.approx(val1)
    assert recreated_2.multiplier == 10
    assert getattr(recreated_2, "min_tick", None) == pytest.approx(0.1)

    # Explicit override (77x) must remain 77x and never contaminate subsequent default lookups
    override_mgc = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
    inds.calculate(override_mgc, "sma", timestep="minute", parameters={"length": 3}, quote=quote)
    assert override_mgc.multiplier == 77
    recreated_3 = Asset("MGC", asset_type=Asset.AssetType.CONT_FUTURE)
    inds.calculate(recreated_3, "sma", timestep="minute", parameters={"length": 3}, quote=quote)
    assert recreated_3.multiplier == 10


def test_load_data_reload_clears_stale_futures_multiplier_for_new_orders():
    """Reloading MES from 50x to 5x via PandasData.load_data() must clear stale cached futures
    metadata so newly submitted orders sync to 5x and book $50 (not $500) on a 10-point move."""
    from lumibot.backtesting.backtesting_broker import BacktestingBroker
    from lumibot.data_sources.pandas_data import PandasData
    from lumibot.entities import Data, Order

    idx = pd.date_range("2026-09-14 14:00:00+00:00", periods=5, freq="1min", tz="UTC")
    df_bars = pd.DataFrame(
        {
            "open": [5800.0, 5810.0, 5810.0, 5810.0, 5810.0],
            "high": [5801.0, 5811.0, 5811.0, 5811.0, 5811.0],
            "low": [5799.0, 5809.0, 5809.0, 5809.0, 5809.0],
            "close": [5800.0, 5810.0, 5810.0, 5810.0, 5810.0],
            "volume": [100.0] * 5,
        },
        index=idx,
    )
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    mes_50 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    ds = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(mes_50, quote): Data(mes_50, df_bars.copy(), timestep="minute", quote=quote)},
    )
    ds.load_data()
    ds._datetime = idx[0].to_pydatetime()

    # Reload MES at 5x via load_data()
    mes_5 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ds.pandas_data = {(mes_5, quote): Data(mes_5, df_bars.copy(), timestep="minute", quote=quote)}
    ds.load_data()
    ds._datetime = idx[0].to_pydatetime()

    recreated = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert recreated.multiplier == 1
    ds._sync_futures_contract_metadata(recreated)
    assert recreated.multiplier == 5

    broker = BacktestingBroker(data_source=ds)
    order = Order(strategy="test", asset=Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE), quantity=1, side="buy")
    broker._sync_futures_order_asset_metadata(order)
    assert order.asset.multiplier == 5
    assert 10.0 * order.asset.multiplier == pytest.approx(50.0)

    # Round 23 & 24 Regression: Simulated IBKR refresh (50x -> 5x via frame.attrs) must overwrite
    # stale 50x metadata across exact/root caches AND previously cached stored sibling Data.asset
    # entries so reading cached history or resolving the other contract first also produces 5x ($50).
    from datetime import date
    from lumibot.components.agents.asset_resolution import resolve_asset_and_quote

    for refresh_dated_first in (False, True):
        ds_ib_ref = PandasData(
            datetime_start=idx[0].to_pydatetime(),
            datetime_end=idx[-1].to_pydatetime(),
            pandas_data={},
        )
        df_50 = df_bars.copy()
        df_50.attrs["ibkr_contract_multiplier"] = 50
        df_50.attrs["ibkr_contract_min_tick"] = 0.25
        dated_mes = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18))
        cont_mes = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        s_50_d = ds_ib_ref._resolve_authoritative_futures_storage_asset(dated_mes, frame=df_50)
        s_50_c = ds_ib_ref._resolve_authoritative_futures_storage_asset(cont_mes, frame=df_50)
        assert s_50_d.multiplier == 50 and s_50_c.multiplier == 50
        ds_ib_ref._data_store[(s_50_d, quote)] = Data(s_50_d, df_bars.copy(), timestep="minute", quote=quote)
        ds_ib_ref._data_store[(s_50_c, quote)] = Data(s_50_c, df_bars.copy(), timestep="minute", quote=quote)

        df_5 = df_bars.copy()
        df_5.attrs["ibkr_contract_multiplier"] = 5
        df_5.attrs["ibkr_contract_min_tick"] = 0.25
        if refresh_dated_first:
            s_5 = ds_ib_ref._resolve_authoritative_futures_storage_asset(
                Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18)),
                existing_asset=s_50_d,
                frame=df_5,
            )
            ds_ib_ref._data_store[(s_5, quote)] = Data(s_5, df_bars.copy(), timestep="minute", quote=quote)
        else:
            s_5 = ds_ib_ref._resolve_authoritative_futures_storage_asset(
                Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE),
                existing_asset=s_50_c,
                frame=df_5,
            )
            ds_ib_ref._data_store[(s_5, quote)] = Data(s_5, df_bars.copy(), timestep="minute", quote=quote)
        assert s_5.multiplier == 5

        # Resolving the OTHER cached contract via resolve_asset_and_quote OR syncing cached history must see 5x
        strat_ref = SimpleNamespace(broker=SimpleNamespace(data_source=ds_ib_ref), quote_asset=quote)
        res_other_c, _ = resolve_asset_and_quote(strat_ref, symbol="MES", asset_type="cont_future")
        res_other_d, _ = resolve_asset_and_quote(
            strat_ref, symbol="MES", asset_type="future", expiration=date(2026, 12, 18)
        )
        assert res_other_c.multiplier == 5
        assert res_other_d.multiplier == 5

        broker_ref = BacktestingBroker(data_source=ds_ib_ref)
        # Reusing previously auto-populated dated_mes & cont_mes (50x -> 5x) must ALSO update to 5x ($50)
        for asset_obj in (
            dated_mes,
            cont_mes,
            Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE),
            Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18)),
        ):
            ds_ib_ref._sync_futures_contract_metadata(asset_obj, source_asset=s_50_d)
            assert asset_obj.multiplier == 5
            ord_obj = Order(strategy="test", asset=asset_obj, quantity=1, side="buy")
            broker_ref._sync_futures_order_asset_metadata(ord_obj)
            assert ord_obj.asset.multiplier == 5
            assert 10.0 * ord_obj.asset.multiplier == pytest.approx(50.0)
        # Explicit caller override (77x) must STILL remain 77x
        explicit_77 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=77)
        ds_ib_ref._sync_futures_contract_metadata(explicit_77)
        assert explicit_77.multiplier == 77

    # Round 26 Regression: resolve_order_contract must preserve _lumibot_auto_synced_multiplier
    # onto the dated contract so a 50x -> 5x refresh after order submission still updates to 5x ($50).
    from lumibot.tools.ibkr_order_contract import resolve_order_contract

    ds_r26 = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
    )
    df_r26_50 = df_bars.copy()
    df_r26_50.attrs["ibkr_contract_multiplier"] = 50
    df_r26_50.attrs["ibkr_contract_min_tick"] = 0.25
    cont_r26 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    s_r26_50 = ds_r26._resolve_authoritative_futures_storage_asset(cont_r26, frame=df_r26_50)
    ds_r26._data_store[(s_r26_50, quote)] = Data(s_r26_50, df_bars.copy(), timestep="minute", quote=quote)
    assert cont_r26.multiplier == 50
    resolved_dated = resolve_order_contract(
        asset=cont_r26,
        side=Order.OrderSide.BUY,
        quantity=1,
        positions=[],
        when=idx[0].to_pydatetime(),
    )
    assert resolved_dated.asset_type == Asset.AssetType.FUTURE
    assert resolved_dated.multiplier == 50
    assert getattr(resolved_dated, "_lumibot_auto_synced_multiplier", None) == 50
    ord_r26 = Order(strategy="test", asset=resolved_dated, quantity=1, side="buy")
    pos_r26 = ord_r26.to_position(1)
    # Now IBKR corrects MES from 50x to 5x AFTER order submission
    df_r26_5 = df_bars.copy()
    df_r26_5.attrs["ibkr_contract_multiplier"] = 5
    df_r26_5.attrs["ibkr_contract_min_tick"] = 0.25
    ds_r26._resolve_authoritative_futures_storage_asset(
        Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE),
        existing_asset=s_r26_50,
        frame=df_r26_5,
    )
    broker_r26 = BacktestingBroker(data_source=ds_r26)
    broker_r26._sync_futures_order_asset_metadata(ord_r26)
    assert ord_r26.asset.multiplier == 5
    assert pos_r26.asset.multiplier == 5
    assert 10.0 * ord_r26.asset.multiplier == pytest.approx(50.0)


def test_explicit_multiplier_one_is_preserved_across_cache_hits_and_sync():
    """Explicit Asset(..., multiplier=1) must stay 1x while omitted multiplier still syncs to cached 5x."""
    from lumibot.strategies.strategy import Strategy

    idx = pd.date_range("2026-06-01 14:30:00+00:00", periods=3, freq="1min")
    df_bars = pd.DataFrame(
        {"open": [5500.0] * 3, "high": [5501.0] * 3, "low": [5499.0] * 3, "close": [5500.5] * 3, "volume": [10.0] * 3},
        index=idx,
    )
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    mes_5 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ds = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(mes_5, quote): Data(mes_5, df_bars.copy(), timestep="minute", quote=quote)},
    )
    ds.load_data()
    ds._datetime = idx[0].to_pydatetime()

    explicit_one = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=1)
    assert explicit_one._explicit_multiplier is True
    assert explicit_one.multiplier == 1

    omitted = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert omitted._explicit_multiplier is False
    assert omitted.multiplier == 1

    ds._sync_futures_contract_metadata(explicit_one)
    ds._sync_futures_contract_metadata(omitted)
    assert explicit_one.multiplier == 1
    assert omitted.multiplier == 5

    # Strategy._last_price_request_cache hit branch must preserve explicit multiplier=1 while syncing omitted defaults
    strat = Strategy.__new__(Strategy)
    strat.broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=ds, quote_assets=set())
    strat.quote_asset = quote
    strat._last_price_request_cache_dt = idx[0].to_pydatetime()
    strat._last_price_request_cache = {(explicit_one, quote, None): 5500.5}
    strat.get_datetime = lambda: idx[0].to_pydatetime()

    explicit_one_2 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=1)
    omitted_2 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert strat.get_last_price(explicit_one_2, quote=quote) == pytest.approx(5500.5)
    assert explicit_one_2.multiplier == 1
    assert strat.get_last_price(omitted_2, quote=quote) == pytest.approx(5500.5)
    assert omitted_2.multiplier == 5

    # Round-trip Asset.to_dict / Asset.from_dict preserves explicit multiplier=1 vs default syncable vs auto-synced
    rt_default = Asset.from_dict(Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE).to_dict())
    assert rt_default._explicit_multiplier is False
    ds._sync_futures_contract_metadata(rt_default)
    assert rt_default.multiplier == 5

    rt_explicit_one = Asset.from_dict(Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=1).to_dict())
    assert rt_explicit_one._explicit_multiplier is True
    ds._sync_futures_contract_metadata(rt_explicit_one)
    assert rt_explicit_one.multiplier == 1

    # Legacy serialized payload without explicit_multiplier flag restores default futures multiplier=1 as syncable
    legacy_payload = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE).to_dict()
    legacy_payload.pop("explicit_multiplier", None)
    rt_legacy = Asset.from_dict(legacy_payload)
    ds._sync_futures_contract_metadata(rt_legacy)
    assert rt_legacy.multiplier == 5

    # Auto-synced 50x asset round-tripped through to_dict/from_dict still re-syncs to 5x
    auto_50 = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    auto_50.multiplier = 50
    setattr(auto_50, "_lumibot_auto_synced_multiplier", 50)
    rt_auto = Asset.from_dict(auto_50.to_dict())
    ds._sync_futures_contract_metadata(rt_auto)
    assert rt_auto.multiplier == 5


def test_ibkr_roll_wrapper_refreshes_auto_synced_metadata_and_preserves_explicit_one(monkeypatch):
    """Roll-wrapper fetch must refresh auto-synced (50, 0.5) -> (5, 0.25) and keep explicit multiplier=1."""
    from datetime import date, datetime, timezone
    from lumibot.tools import ibkr_helper

    seg_asset = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 6, 19))
    start_dt = datetime(2026, 6, 1, 14, 30, tzinfo=timezone.utc)
    end_dt = datetime(2026, 6, 1, 15, 0, tzinfo=timezone.utc)
    idx = pd.date_range("2026-06-01 14:30:00+00:00", periods=2, freq="1min")
    df_seg = pd.DataFrame(
        {"open": [5500.0, 5501.0], "high": [5501.0, 5502.0], "low": [5499.0, 5500.0], "close": [5500.5, 5501.5], "volume": [10.0, 10.0]},
        index=idx,
    )

    orig_get_price_data = ibkr_helper.get_price_data

    def _wrapped_get_price_data(**kw):
        if getattr(kw.get("asset"), "asset_type", None) == Asset.AssetType.FUTURE:
            return df_seg.copy()
        return orig_get_price_data(**kw)

    monkeypatch.setattr(ibkr_helper, "_resolve_cont_future_segments", lambda **kw: [(seg_asset, start_dt, end_dt)])
    monkeypatch.setattr(ibkr_helper, "_maybe_apply_future_contract_metadata", lambda **kw: (5, 0.25))
    monkeypatch.setattr(ibkr_helper, "get_price_data", _wrapped_get_price_data)

    # 1. Reused wrapper with stale auto-synced (50, 0.5) refreshes to (5, 0.25) and stamps markers
    reused = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    reused.multiplier = 50
    setattr(reused, "_lumibot_auto_synced_multiplier", 50)
    setattr(reused, "min_tick", 0.5)
    setattr(reused, "_lumibot_auto_synced_min_tick", 0.5)
    out_reused = ibkr_helper.get_price_data(
        asset=reused, quote=None, timestep="minute", start_dt=start_dt, end_dt=end_dt, exchange="CME"
    )
    assert out_reused is not None and not out_reused.empty
    assert reused.multiplier == 5
    assert getattr(reused, "_lumibot_auto_synced_multiplier", None) == 5
    assert getattr(reused, "min_tick", None) == pytest.approx(0.25)
    assert getattr(reused, "_lumibot_auto_synced_min_tick", None) == pytest.approx(0.25)

    # 2. Explicit multiplier=1 wrapper keeps multiplier=1 while still syncing missing min_tick
    explicit_one = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=1)
    out_one = ibkr_helper.get_price_data(
        asset=explicit_one, quote=None, timestep="minute", start_dt=start_dt, end_dt=end_dt, exchange="CME"
    )
    assert out_one is not None and not out_one.empty
    assert explicit_one.multiplier == 1
    assert getattr(explicit_one, "min_tick", None) == pytest.approx(0.25)
    assert getattr(explicit_one, "_lumibot_auto_synced_min_tick", None) == pytest.approx(0.25)
