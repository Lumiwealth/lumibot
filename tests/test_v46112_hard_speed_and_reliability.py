from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting, AlpacaSymbolHistoryUnavailable
from lumibot.backtesting.routed_backtesting import _IbkrRoutingAdapter
from lumibot.entities import Asset
from lumibot.tools import alpaca_history, ibkr_helper


def test_frame_covers_requested_window_futures_weekend_and_maintenance_break():
    # US futures close Friday 17:00 ET -> Sunday 18:00 ET and 17:00-18:00 ET daily.
    # A window starting on Saturday and ending during a weekday maintenance break
    # should still be considered covered when bars span Sunday 18:00 ET .. Thursday 17:00 ET.
    idx = pd.date_range("2026-09-06 22:00", "2026-09-10 21:00", freq="5min", tz="UTC")
    df = pd.DataFrame({"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 10.0}, index=idx)
    asset = Asset("MES", Asset.AssetType.CONT_FUTURE)

    # Start Saturday 2026-09-05 12:00 UTC (closed), end Thursday 2026-09-10 21:30 UTC (17:30 EDT break)
    covered = ibkr_helper.frame_covers_requested_window(
        df,
        asset=asset,
        timestep="5minute",
        start_dt=datetime(2026, 9, 5, 12, 0, tzinfo=timezone.utc),
        end_dt=datetime(2026, 9, 10, 21, 30, tzinfo=timezone.utc),
    )
    assert covered is True


def test_frame_covers_requested_window_spot_gold_60m_daily_break():
    # XAU/USD closes 17:00-18:00 ET (60 minutes), not 15 minutes.
    idx = pd.date_range("2026-09-06 22:00", "2026-09-10 21:00", freq="1h", tz="UTC")
    df = pd.DataFrame({"open": 2500.0, "high": 2505.0, "low": 2495.0, "close": 2502.0, "volume": 100.0}, index=idx)
    asset = Asset("XAU", Asset.AssetType.FOREX)

    # 17:45 EDT = 21:45 UTC (inside XAU's 60-minute break, outside regular FX 15-minute break)
    covered = ibkr_helper.frame_covers_requested_window(
        df,
        asset=asset,
        timestep="hour",
        start_dt=datetime(2026, 9, 6, 21, 30, tzinfo=timezone.utc),  # Sunday 17:30 EDT (before 18:00 reopen)
        end_dt=datetime(2026, 9, 10, 21, 45, tzinfo=timezone.utc),  # Thursday 17:45 EDT
    )
    assert covered is True


def test_ibkr_routing_adapter_skips_1m_for_forex_and_futures_with_equal_asset_instance():
    # Regression test: BacktestingBroker can pass a distinct Asset instance equal to the loaded one,
    # and the loaded coarser series may sit in _data_store even if not in _fully_loaded_series.
    router = SimpleNamespace(
        _data_store={},
        datetime_start=datetime(2026, 9, 1, 0, 0, tzinfo=timezone.utc),
        datetime_end=datetime(2026, 9, 15, 0, 0, tzinfo=timezone.utc),
        get_datetime=lambda: datetime(2026, 9, 7, 15, 0, tzinfo=timezone.utc),
        get_timestep=lambda: "minute",
        _build_dataset_keys=lambda a, q, ts: ((a, q, ts), (a, q, ts)),
        get_start_datetime_and_ts_unit=lambda length, ts, start_dt=None, start_buffer=None: (
            datetime(2026, 9, 7, 14, 0, tzinfo=timezone.utc),
            "minute",
        ),
    )
    adapter = _IbkrRoutingAdapter(router)
    adapter._end_at_feed_cutoff = lambda *a, **kw: None
    fetch_calls = []
    adapter._get_price_data = lambda **kw: fetch_calls.append(kw)

    # 1. Continuous future NQ: distinct Asset instance already in _data_store at 5minute
    nq_loaded = Asset("NQ", Asset.AssetType.CONT_FUTURE)
    usd_loaded = Asset("USD", Asset.AssetType.FOREX)
    router._data_store[(nq_loaded, usd_loaded, "5minute")] = SimpleNamespace(df=pd.DataFrame({"close": [1.0]}))

    nq_fresh = Asset("NQ", Asset.AssetType.CONT_FUTURE)
    usd_fresh = Asset("USD", Asset.AssetType.FOREX)
    assert nq_fresh is not nq_loaded and nq_fresh == nq_loaded

    adapter.update_pandas_data(
        asset=nq_fresh,
        quote_asset=usd_fresh,
        length=1,
        timestep="minute",
        start_dt=datetime(2026, 9, 7, 15, 0, tzinfo=timezone.utc),
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=SimpleNamespace(),
    )
    assert fetch_calls == [], "Must skip 1-minute CONT_FUTURE fetch when coarser 5minute series is in _data_store"

    # 2. Forex EUR/USD: distinct Asset instance already in _data_store at hour
    eur_loaded = Asset("EUR", Asset.AssetType.FOREX)
    router._data_store[(eur_loaded, usd_loaded, "hour")] = SimpleNamespace(df=pd.DataFrame({"close": [1.1]}))
    eur_fresh = Asset("EUR", Asset.AssetType.FOREX)

    adapter.update_pandas_data(
        asset=eur_fresh,
        quote_asset=usd_fresh,
        length=1,
        timestep="minute",
        start_dt=datetime(2026, 9, 7, 15, 0, tzinfo=timezone.utc),
        require_quote_data=False,
        require_ohlc_data=True,
        snapshot_only=False,
        provider_spec=SimpleNamespace(),
    )
    assert fetch_calls == [], "Must skip 1-minute FOREX fetch when coarser hour series is in _data_store"


def test_ibkr_routing_adapter_fast_cover_from_existing_df_skips_repeat_calendar_walks(monkeypatch):
    idx = pd.date_range("2026-08-30 22:00", "2026-09-15 21:00", freq="5min", tz="UTC")
    df = pd.DataFrame({"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 10.0}, index=idx)
    mes = Asset("MES", Asset.AssetType.CONT_FUTURE)
    usd = Asset("USD", Asset.AssetType.FOREX)

    router = SimpleNamespace(
        _data_store={(mes, usd, "5minute"): SimpleNamespace(df=df)},
        datetime_start=datetime(2026, 9, 1, 0, 0, tzinfo=timezone.utc),
        datetime_end=datetime(2026, 9, 15, 0, 0, tzinfo=timezone.utc),
        get_datetime=lambda: datetime(2026, 9, 2, 15, 0, tzinfo=timezone.utc),
        get_timestep=lambda: "5minute",
        _build_dataset_keys=lambda a, q, ts: ((a, q, ts), (a, q, ts)),
        get_start_datetime_and_ts_unit=lambda length, ts, start_dt=None, start_buffer=None: (
            datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
            "minute",
        ),
    )
    adapter = _IbkrRoutingAdapter(router)
    adapter._end_at_feed_cutoff = lambda *a, **kw: None
    cal_calls = []
    real_fn = ibkr_helper._futures_history_start_for_bars

    def counting_fn(*a, **kw):
        cal_calls.append(1)
        return real_fn(*a, **kw)

    monkeypatch.setattr(ibkr_helper, "_futures_history_start_for_bars", counting_fn)

    # First bar warms _verified_fast_cover from existing_df
    adapter.update_pandas_data(
        asset=mes, quote_asset=usd, length=40, timestep="5minute",
        start_dt=datetime(2026, 9, 2, 15, 0, tzinfo=timezone.utc),
        require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=SimpleNamespace(),
    )
    first_count = len(cal_calls)
    assert first_count > 0

    # Subsequent bars within existing_df must hit fast_cover with ZERO calendar walks!
    for day in range(3, 14):
        adapter.update_pandas_data(
            asset=mes, quote_asset=usd, length=40, timestep="5minute",
            start_dt=datetime(2026, 9, day, 15, 0, tzinfo=timezone.utc),
            require_quote_data=False, require_ohlc_data=True, snapshot_only=False, provider_spec=SimpleNamespace(),
        )
    assert len(cal_calls) == first_count


def test_alpaca_missing_symbol_returns_none_and_caches_negative_lookup():
    ds = object.__new__(AlpacaBacktesting)
    ds._timestep = "day"
    ds._datetime = datetime(2024, 2, 15, 16, 0, tzinfo=timezone.utc)
    ds._data_datetime_start = datetime(2024, 2, 1, 0, 0, tzinfo=timezone.utc)
    ds._data_datetime_end = datetime(2024, 3, 30, 0, 0, tzinfo=timezone.utc)
    ds._auto_adjust = True
    ds._other_source_for = lambda asset: None
    ds._sanitize_base_and_quote_asset = lambda a, q: (a, q or Asset("USD", Asset.AssetType.FOREX))
    ds._is_option = lambda a: False
    ds._normalize_timestep_for_source = lambda ts: (ts, None)
    ds._bars_from_cached_minutes = lambda *a, **kw: None
    ds._history_before_start = False
    ds._remove_incomplete_current_bar = True

    calls = []

    def fake_fetch(**kw):
        calls.append(kw["base_asset"].symbol)
        raise AlpacaSymbolHistoryUnavailable("No data fetched for DRAM")

    ds.get_historical_prices_between_dates = fake_fetch

    dram = Asset("DRAM", Asset.AssetType.STOCK)
    assert ds.get_last_price(dram) is None
    assert ds.get_historical_prices(dram, 10, "day") is None
    assert calls == ["DRAM", "DRAM"]


def test_alpaca_option_bundle_packs_for_two_or_more_expired_contracts(monkeypatch):
    # Verify lowered packing threshold (>=2) triggers write_bundle for 4-leg Iron Condors
    written = []
    idx = pd.date_range("2025-01-10 14:30", periods=3, freq="1min", tz="UTC")
    sample_df = pd.DataFrame({"open": 1.0, "high": 1.1, "low": 0.9, "close": 1.05, "volume": 5.0}, index=idx)

    monkeypatch.setattr(alpaca_history.option_bar_bundle, "read_bundle_symbols", lambda **kw: ({}, set()))
    monkeypatch.setattr(alpaca_history.option_bar_bundle, "_get_remote_cache", lambda: None)
    monkeypatch.setattr(alpaca_history.option_bar_bundle, "write_bundle", lambda **kw: written.append(kw))
    monkeypatch.setattr(
        alpaca_history.shared_bar_cache,
        "read_bars_many",
        lambda items, *a, **kw: {item: sample_df.copy() for item in items},
    )

    class OptionBarsRequest:
        symbol_or_symbols = [
            "SPY250221P00560000",
            "SPY250221P00575000",
            "SPY250221C00615000",
            "SPY250221C00630000",
        ]
        timeframe = SimpleNamespace(amount=1, unit=SimpleNamespace(value="Day"))
        start = datetime(2025, 1, 6, tzinfo=timezone.utc)
        end = datetime(2025, 2, 22, tzinfo=timezone.utc)

    fake_client = SimpleNamespace(_api_key="test-key", _oauth_token=None)
    res = alpaca_history.fetch_alpaca_bars(
        fake_client,
        OptionBarsRequest(),
        lambda q: None,
        now=datetime(2026, 11, 30, tzinfo=timezone.utc),
    )
    assert len(written) == 1
    assert len(written[0]["frames"]) == 4


def test_shared_bar_cache_save_encodes_once_on_remote_miss_and_merges_on_remote_hit(monkeypatch, tmp_path):
    """Uploading a brand-new partition must not re-decode local disk or encode Parquet twice."""
    from lumibot.tools import shared_bar_cache as sbc

    encode_calls = 0
    decode_calls = 0
    put_payloads = []
    real_encode = sbc._encode_partition
    real_decode = sbc._decode_partition

    def counting_encode(part):
        nonlocal encode_calls
        encode_calls += 1
        return real_encode(part)

    def counting_decode(part, data):
        nonlocal decode_calls
        decode_calls += 1
        return real_decode(part, data)

    monkeypatch.setattr(sbc, "_encode_partition", counting_encode)
    monkeypatch.setattr(sbc, "_decode_partition", counting_decode)
    monkeypatch.setattr(sbc, "_remote_get", lambda client, manager, path: None)
    monkeypatch.setattr(sbc, "_remote_put", lambda client, manager, path, body: put_payloads.append(body))

    series = sbc.BarSeries(
        provider="alpaca",
        symbol="SPY250221P00560000",
        timestep="1d",
        contract=(("asset_type", "option"),),
        adjusted=False,
    )
    idx = pd.DatetimeIndex([pd.Timestamp("2025-01-06 14:30:00", tz="UTC")])
    df = pd.DataFrame(
        {"open": [1.0], "high": [1.2], "low": [0.9], "close": [1.1], "volume": [10.0]},
        index=idx,
    )
    part_path = tmp_path / "2025-01.parquet"
    part = sbc._Partition(
        series=series,
        start=pd.Timestamp("2025-01-01", tz="UTC"),
        stop=pd.Timestamp("2025-02-01", tz="UTC"),
        path=part_path,
        rows=df,
        coverage=[(pd.Timestamp("2025-01-01", tz="UTC"), pd.Timestamp("2025-02-01", tz="UTC"))],
    )

    store = sbc._Store()
    store.client = object()
    store.manager = object()
    store.writable = True
    submitted = []
    monkeypatch.setattr(sbc._UPLOADER, "submit", lambda key, fn: submitted.append(fn))
    store.save(part)
    assert len(submitted) == 1
    submitted[0](True)

    # Local write encoded once; remote miss reused those exact bytes with 0 extra encodes/decodes.
    assert encode_calls == 1
    assert decode_calls == 0
    assert len(put_payloads) == 1
    assert put_payloads[0] == part_path.read_bytes()

    # When remote already has another row, write_and_upload merges and uploads the combined frame.
    remote_idx = pd.DatetimeIndex([pd.Timestamp("2025-01-07 14:30:00", tz="UTC")])
    remote_part = sbc._Partition(
        series=series,
        start=part.start,
        stop=part.stop,
        path=part_path,
        rows=pd.DataFrame(
            {"open": [1.5], "high": [1.6], "low": [1.4], "close": [1.55], "volume": [20.0]},
            index=remote_idx,
        ),
        coverage=[(pd.Timestamp("2025-01-07", tz="UTC"), pd.Timestamp("2025-01-08", tz="UTC"))],
    )
    remote_bytes = real_encode(remote_part)
    monkeypatch.setattr(sbc, "_remote_get", lambda client, manager, path: remote_bytes)
    submitted.clear()
    put_payloads.clear()
    store.save(part)
    submitted[0](True)
    merged_remote = real_decode(
        sbc._Partition(series, part.start, part.stop, part_path), put_payloads[0]
    )
    assert len(merged_remote.rows) == 2
