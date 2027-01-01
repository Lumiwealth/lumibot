from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest
import pytz

from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas, _CcxtRoutingAdapter
from lumibot.entities import Asset, Data
from lumibot.strategies.strategy import Strategy
from lumibot.tools import CcxtCacheDB
from lumibot.backtesting.thetadata_backtesting_pandas import ThetaDataBacktestingPandas
import lumibot.tools.thetadata_helper as theta


def _make_sparse_coinbase_api(step_minutes: int = 15, window_end_gap_minutes: int = 35):
    """Fake Coinbase exchange matching real CCXT coinbase.fetch_ohlcv bounded 300-bar windows."""

    class SparseCoinbaseApi:
        id = "coinbase"
        has = {"fetchOHLCV": True}
        enableRateLimit = True
        markets = {
            "MINA/USD": {"symbol": "MINA/USD", "base": "MINA", "quote": "USD", "spot": True, "type": "spot"},
            "BTC/USD": {"symbol": "BTC/USD", "base": "BTC", "quote": "USD", "spot": True, "type": "spot"},
        }
        features = {"spot": {"fetchOHLCV": {"limit": 300}}}

        def __init__(self):
            self.calls: list[tuple[str, str, int, int]] = []

        @staticmethod
        def parse8601(text: str) -> int:
            return int(pd.Timestamp(text, tz="UTC").timestamp() * 1000)

        def fetch_ohlcv(self, symbol, timeframe="1m", since=None, limit=300, params=None):
            eff_limit = min(int(limit or 300), 300)
            self.calls.append((symbol, timeframe, int(since), eff_limit))
            step_ms = 60_000 if timeframe == "1m" else 86_400_000
            if symbol == "BTC/USD":
                return [[since + i * step_ms, 50000.0, 50010.0, 49990.0, 50005.0, 1.0] for i in range(eff_limit)]
            # Sparse altcoin like Coinbase MINA/USD: trades every `step_minutes` inside
            # [since, since + eff_limit * step_ms), with no trades in the final `window_end_gap_minutes`.
            last_offset = max(1, eff_limit - window_end_gap_minutes)
            rows = []
            for offset in range(10, last_offset + 1, step_minutes):
                ts = since + offset * step_ms
                rows.append([ts, 0.40, 0.41, 0.39, 0.405, 100.0])
            return rows

    return SparseCoinbaseApi()


def test_coinbase_sparse_minute_pagination_completes_50000_minute_chunk_without_max_pages_crash(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setenv("LUMIBOT_CACHE_MODE", "readwrite")
    monkeypatch.setenv("LUMIBOT_CACHE_BACKEND", "local")

    api = _make_sparse_coinbase_api(step_minutes=15, window_end_gap_minutes=35)
    cache = CcxtCacheDB.__new__(CcxtCacheDB)
    cache.logger = logging.getLogger("test-sparse-coinbase")
    cache.exchange_id = "coinbase"
    cache.api = api
    cache.max_download_limit = 50_000
    cache._current_utc_naive = lambda: datetime(2026, 12, 31, 22, 0)

    start = datetime(2025, 12, 30, 0, 0)
    end = datetime(2026, 2, 5, 0, 0)  # 37 days = 53,280 minutes (exceeds 172 pages if tail gaps shrink step)

    df = cache._get_barset_from_api("MINA/USD", "1m", limit=50_000, start=start, end=end)
    assert df is not None and not df.empty
    # Every 5-hour window (300 minutes) advances by 300m, so 37 days (178 windows) finishes cleanly.
    assert len(api.calls) <= 180
    assert df["datetime"].max() >= pd.Timestamp("2026-02-04 20:00:00")
    assert df["datetime"].is_monotonic_increasing
    assert not df["datetime"].duplicated().any()


def test_coinbase_dense_minute_pagination_keeps_every_single_bar():
    api = _make_sparse_coinbase_api()
    cache = CcxtCacheDB.__new__(CcxtCacheDB)
    cache.logger = logging.getLogger("test-dense-coinbase")
    cache.exchange_id = "coinbase"
    cache.api = api
    cache.max_download_limit = 50_000
    cache._current_utc_naive = lambda: datetime(2026, 12, 31, 22, 0)

    start = datetime(2026, 1, 1, 0, 0)
    end = datetime(2026, 1, 2, 0, 0)  # 1,441 inclusive minutes
    df = cache._get_barset_from_api("BTC/USD", "1m", limit=50_000, start=start, end=end)
    assert len(df) == 1441
    assert df["datetime"].min() == pd.Timestamp("2026-01-01 00:00:00")
    assert df["datetime"].max() == pd.Timestamp("2026-01-02 00:00:00")


def test_routed_ccxt_sparse_crypto_prefetches_once_across_leading_interior_and_trailing_gaps(monkeypatch):
    monkeypatch.setattr(ThetaDataBacktestingPandas, "kill_processes_by_name", lambda *_a, **_k: None)
    monkeypatch.setattr(theta, "reset_theta_terminal_tracking", lambda *_a, **_k: None)

    tz = pytz.timezone("America/New_York")
    start_dt = tz.localize(datetime(2025, 12, 30, 0, 0))
    end_dt = tz.localize(datetime(2026, 1, 6, 0, 0))

    day_times = pd.date_range("2025-11-01", "2026-01-10", freq="1D", tz="UTC").tz_localize(None)
    day_df = pd.DataFrame(
        {"open": 0.40, "high": 0.41, "low": 0.39, "close": 0.405, "volume": 1000.0},
        index=day_times,
    )
    day_df.index.name = "datetime"

    # Sparse minute series: first bar at +18m, recurring 25m quiet gaps, last bar at -35m before end_dt.
    min_times = pd.date_range(
        (start_dt + timedelta(minutes=18)).astimezone(timezone.utc).replace(tzinfo=None),
        (end_dt - timedelta(minutes=35)).astimezone(timezone.utc).replace(tzinfo=None),
        freq="25min",
    )
    min_df = pd.DataFrame(
        {"open": 0.40, "high": 0.41, "low": 0.39, "close": 0.405, "volume": 100.0},
        index=min_times,
    )
    min_df.index.name = "datetime"

    class RecordingCache:
        exchange_id = "coinbase"

        def __init__(self):
            self.calls: list[tuple[str, str, datetime, datetime]] = []

        def get_market(self, asset, quote_asset=None):
            return {"symbol": "MINA/USD", "base": "MINA", "quote": "USD", "spot": True}

        def download_ohlcv(self, symbol, timeframe, start, end):
            self.calls.append((symbol, timeframe, start, end))
            df = day_df if timeframe == "1d" else min_df
            s2 = pd.Timestamp(start)
            e2 = pd.Timestamp(end)
            s2 = s2.tz_convert("UTC").tz_localize(None) if s2.tzinfo else s2
            e2 = e2.tz_convert("UTC").tz_localize(None) if e2.tzinfo else e2
            return df[(df.index >= s2) & (df.index <= e2)].copy()

    router = RoutedBacktestingPandas(
        datetime_start=start_dt,
        datetime_end=end_dt,
        config={"backtesting_data_routing": {"crypto": "public", "default": "public"}},
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    rec = RecordingCache()
    router._registry._adapters["ccxt"]._cache_by_exchange["coinbase"] = rec

    mina = Asset("MINA", asset_type=Asset.AssetType.CRYPTO)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

    # 1) Leading gap (00:00..00:17): strictly NO future price returned, and only 1 download per timeframe.
    for m in range(18):
        router._datetime = start_dt + timedelta(minutes=m)
        assert router.get_last_price(mina, quote=usd) is None
        assert router.get_historical_prices(mina, 2, "minute", quote=usd) is None
        bd = router.get_historical_prices(mina, 31, "day", quote=usd)
        assert bd is not None and not bd.df.empty

    # 2) Rest of Day 1 (including 19-hour UTC-midnight boundary offset on 1d) + interior 25-min quiet gaps.
    for m in range(18, 240):
        router._datetime = start_dt + timedelta(minutes=m)
        bd = router.get_historical_prices(mina, 31, "day", quote=usd)
        assert bd is not None and not bd.df.empty
        lp = router.get_last_price(mina, quote=usd)
        assert lp == pytest.approx(0.405) or lp == pytest.approx(0.40)

    # 3) Interior 20-minute quiet gap on Day 6: get_quote and get_last_price MUST work (no stale refresh error).
    quiet_ts = tz.localize(datetime(2026, 1, 5, 0, 15))
    # Find a timestamp that is >15 minutes after the preceding 25-min bar
    prev_bar = min_times[min_times <= pd.Timestamp(quiet_ts).tz_convert("UTC").tz_localize(None)].max()
    gap_dt = (pd.Timestamp(prev_bar, tz="UTC") + pd.Timedelta(minutes=20)).tz_convert(tz).to_pydatetime()
    router._datetime = gap_dt
    quote = router.get_quote(mina, quote=usd)
    assert quote is not None and quote.price == pytest.approx(0.405)
    assert router.get_last_price(mina, quote=usd) == pytest.approx(0.405)

    # 4) Trailing 35-minute quiet gap before end_dt: last closed bar remains usable without re-downloading.
    for m in range(1, 30):
        router._datetime = end_dt - timedelta(minutes=30 - m)
        assert router.get_last_price(mina, quote=usd) == pytest.approx(0.405)
        bm = router.get_historical_prices(mina, 2, "minute", quote=usd)
        assert bm is not None and not bm.df.empty

    calls_1m = [c for c in rec.calls if c[1] == "1m"]
    calls_1d = [c for c in rec.calls if c[1] == "1d"]
    assert len(calls_1m) == 1, f"Expected exactly 1 minute prefetch, got {len(calls_1m)}"
    assert len(calls_1d) == 1, f"Expected exactly 1 daily prefetch, got {len(calls_1d)}"

    # 5) Requesting a strictly wider historical lookback before datetime_start expands once and caches again.
    router._datetime = start_dt + timedelta(minutes=30)
    router.get_historical_prices(mina, 500, "minute", quote=usd)
    router.get_historical_prices(mina, 500, "minute", quote=usd)
    calls_1m_after = [c for c in rec.calls if c[1] == "1m"]
    assert len(calls_1m_after) == 2


def test_sparse_crypto_market_order_during_quiet_gap_fills_at_next_bar_open_not_past_price(monkeypatch):
    """Order submitted at 00:30 during a 00:10..00:35 quiet gap MUST fill at 00:35 open (never 00:10)."""
    monkeypatch.setattr(ThetaDataBacktestingPandas, "kill_processes_by_name", lambda *_a, **_k: None)
    monkeypatch.setattr(theta, "reset_theta_terminal_tracking", lambda *_a, **_k: None)

    tz = pytz.timezone("America/New_York")
    start_dt = tz.localize(datetime(2026, 1, 2, 0, 0))
    end_dt = tz.localize(datetime(2026, 1, 2, 1, 0))

    bar_rows = [
        (start_dt + timedelta(minutes=10), 0.40, 0.41, 0.39, 0.405, 100.0),
        (start_dt + timedelta(minutes=35), 0.50, 0.52, 0.49, 0.51, 100.0),
        (start_dt + timedelta(minutes=50), 0.55, 0.56, 0.54, 0.555, 100.0),
    ]
    min_df = pd.DataFrame(
        [{"open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume": r[5]} for r in bar_rows],
        index=pd.DatetimeIndex([r[0] for r in bar_rows]).tz_convert("UTC").tz_localize(None),
    )
    min_df.index.name = "datetime"

    class FixedSparseCache:
        exchange_id = "coinbase"

        def get_market(self, asset, quote_asset=None):
            return {"symbol": "MINA/USD", "base": "MINA", "quote": "USD", "spot": True}

        def download_ohlcv(self, symbol, timeframe, start, end):
            return min_df.copy()

    monkeypatch.setattr(_CcxtRoutingAdapter, "_cache_for", lambda self, asset, provider_spec=None: FixedSparseCache())

    fills: list[tuple[datetime, float]] = []

    class QuietGapBuyer(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.set_market("24/7")
            self.submitted = False
            self.mina = Asset("MINA", asset_type=Asset.AssetType.CRYPTO)
            self.usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

        def on_trading_iteration(self):
            now = self.get_datetime()
            if not self.submitted and now >= start_dt + timedelta(minutes=30):
                # 00:30 is 20 minutes after the 00:10 bar and 5 minutes before the 00:35 bar.
                lp = self.get_last_price(self.mina, quote=self.usd)
                assert lp == pytest.approx(0.405)
                order = self.create_order(self.mina, 10.0, "buy", quote=self.usd)
                self.submit_order(order)
                self.submitted = True

        def on_filled_order(self, position, order, price, quantity, multiplier):
            fills.append((self.get_datetime(), float(price)))

    monkeypatch.delenv("BACKTESTING_DATA_SOURCE", raising=False)
    monkeypatch.delenv("BACKTESTING_DATA_SOURCES", raising=False)
    QuietGapBuyer.backtest(
        RoutedBacktestingPandas,
        start_dt,
        end_dt,
        config={"backtesting_data_routing": {"crypto": "public", "default": "public"}},
        show_plot=False,
        show_tearsheet=False,
        show_indicators=False,
        save_tearsheet=False,
        save_logfile=False,
        save_stats_file=False,
        show_progress_bar=False,
        quiet_logs=True,
        benchmark_asset=None,
    )

    assert len(fills) == 1
    fill_dt, fill_price = fills[0]
    assert fill_dt >= start_dt + timedelta(minutes=35)
    assert fill_price == pytest.approx(0.50)


def test_unverified_strict_data_still_rejects_stale_intraday_and_tail_gaps():
    """Without _verified_prefetch_window, strict_end_check keeps rejecting partial/stale caches."""
    tz = pytz.timezone("America/New_York")
    t0 = tz.localize(datetime(2026, 4, 15, 0, 0))
    t1 = tz.localize(datetime(2026, 4, 15, 1, 0))
    df = pd.DataFrame(
        {"open": [100.0, 101.0], "high": [101.0, 102.0], "low": [99.0, 100.0], "close": [100.5, 101.5], "volume": [1.0, 1.0]},
        index=pd.DatetimeIndex([t0, t1]),
    )
    data = Data(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), df, timestep="minute", quote=Asset("USD", asset_type=Asset.AssetType.FOREX))
    data.strict_end_check = True

    with pytest.raises(ValueError, match="resolved to stale .*data refresh required"):
        data.get_last_price(t0 + timedelta(minutes=30))
    with pytest.raises(ValueError, match="after the available data's end"):
        data.get_last_price(t1 + timedelta(minutes=30))


def test_unlisted_ccxt_symbol_does_not_repeat_multichunk_downloads_or_poison_shared_cache(monkeypatch, tmp_path):
    """An unlisted symbol over a 1-year 1m window must not split into 11 chunks or loop per bar, and must never poison shared_bar_cache."""
    from lumibot import constants
    from lumibot.tools import backtest_cache

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "shared_cache"))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "shared_cache"))
    monkeypatch.setenv("LUMIBOT_CACHE_BACKEND", "local")
    monkeypatch.setenv("LUMIBOT_SHARED_BARS", "1")

    api_calls: list[tuple[datetime, datetime]] = []

    class FakeApi:
        id = "coinbase"
        markets = {"BTC/USD": {"symbol": "BTC/USD", "type": "spot"}}
        has = {"fetchOHLCV": True}

    store = CcxtCacheDB.__new__(CcxtCacheDB)
    store.exchange_id = "coinbase"
    store.api = FakeApi()
    store.max_download_limit = 50000
    store.logger = logging.getLogger("test_unlisted_ccxt")

    def fake_get_barset(symbol, timeframe, limit=None, start=None, end=None, *, price=None):
        api_calls.append((start, end))
        return store._empty_ohlcv_frame()

    monkeypatch.setattr(store, "_get_barset_from_api", fake_get_barset)
    monkeypatch.setattr(store, "_current_utc_naive", lambda: datetime(2027, 1, 2, 0, 0))

    start = datetime(2025, 12, 30, 0, 0)
    end = datetime(2026, 12, 31, 0, 0)

    first_df = store._download_ohlcv_shared("MINA/USD", "1m", start, end, start, end, 50000)
    second_df = store._download_ohlcv_shared("MINA/USD", "1m", start, end, start, end, 50000)
    third_df = store._download_ohlcv_shared("MINA/USD", "1m", start + timedelta(minutes=1), end, start + timedelta(minutes=1), end, 50000)

    assert first_df.empty
    assert second_df.empty
    assert third_df.empty
    # Must NOT split into 11 chunks or repeat across consecutive bars!
    assert len(api_calls) <= 1

    # Fresh store where the pair IS now listed must NOT see a poisoned shared cache!
    store2 = CcxtCacheDB.__new__(CcxtCacheDB)
    store2.exchange_id = "coinbase"
    store2.api = SimpleNamespace(id="coinbase", markets={"MINA/USD": {"symbol": "MINA/USD", "type": "spot"}}, has={"fetchOHLCV": True})
    store2.max_download_limit = 50000
    store2.logger = logging.getLogger("test_unlisted_ccxt_fresh")
    fresh_calls = 0

    def fake_listed_barset(symbol, timeframe, limit=None, start=None, end=None, *, price=None):
        nonlocal fresh_calls
        fresh_calls += 1
        req_bar = datetime(2025, 12, 30, 0, 0)
        if start <= req_bar <= end:
            return pd.DataFrame(
                {
                    "datetime": [req_bar],
                    "open": [0.5],
                    "high": [0.6],
                    "low": [0.4],
                    "close": [0.55],
                    "volume": [10.0],
                }
            )
        return store2._empty_ohlcv_frame()

    monkeypatch.setattr(store2, "_get_barset_from_api", fake_listed_barset)
    monkeypatch.setattr(store2, "_current_utc_naive", lambda: datetime(2027, 1, 2, 0, 0))
    recovered = store2._download_ohlcv_shared("MINA/USD", "1m", start, start + timedelta(minutes=5), start, start + timedelta(minutes=5), 50000)
    assert fresh_calls >= 1
    assert len(recovered) == 1


def test_real_ccxt_resolver_rejects_unlisted_symbol_before_fetching_candles(monkeypatch, tmp_path):
    """Through the real _get_barset_from_api resolver, an unlisted pair fails before any transport fetch and leaves the memo untouched."""
    from lumibot import constants
    from lumibot.tools import backtest_cache

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "shared_cache"))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "shared_cache"))
    monkeypatch.setenv("LUMIBOT_CACHE_BACKEND", "local")
    monkeypatch.setenv("LUMIBOT_SHARED_BARS", "1")

    transport_calls = 0

    class TransportMockApi:
        id = "coinbase"
        markets = {"BTC/USD": {"symbol": "BTC/USD", "type": "spot"}}
        has = {"fetchOHLCV": True}

        def fetch_ohlcv(self, *_args, **_kwargs):
            nonlocal transport_calls
            transport_calls += 1
            return []

    store = CcxtCacheDB.__new__(CcxtCacheDB)
    store.exchange_id = "coinbase"
    store.api = TransportMockApi()
    store.max_download_limit = 50000
    store.logger = logging.getLogger("test_real_resolver_unlisted")
    monkeypatch.setattr(store, "_current_utc_naive", lambda: datetime(2027, 1, 2, 0, 0))

    start = datetime(2025, 12, 30, 0, 0)
    end = datetime(2026, 12, 31, 0, 0)
    with pytest.raises(ValueError, match="CCXT market not found"):
        store._download_ohlcv_shared("MINA/USD", "1m", start, end, start, end, 50000)

    assert transport_calls == 0
    assert not store.__dict__.get("_unlisted_empty_series")


def test_disjoint_prefetch_windows_never_bridge_unrequested_gap():
    """Recording disjoint prefetched windows (e.g. Dec then Sept) must NOT treat an intervening Oct gap as covered."""
    tz = pytz.timezone("America/New_York")
    router = SimpleNamespace(
        datetime_start=tz.localize(datetime(2026, 12, 1)),
        datetime_end=tz.localize(datetime(2026, 12, 31)),
        _data_store={},
    )
    adapter = _CcxtRoutingAdapter(router)
    key = ("MINA", "USD", "day")

    adapter._record_prefetch_window(key, tz.localize(datetime(2026, 12, 1)), tz.localize(datetime(2026, 12, 31)))
    adapter._record_prefetch_window(key, tz.localize(datetime(2026, 9, 1)), tz.localize(datetime(2026, 9, 30)))

    assert adapter._prefetch_window_covers(key, tz.localize(datetime(2026, 12, 5)), tz.localize(datetime(2026, 12, 20))) is True
    assert adapter._prefetch_window_covers(key, tz.localize(datetime(2026, 9, 5)), tz.localize(datetime(2026, 9, 20))) is True
    # Intervening October gap was NEVER prefetched and must NOT be falsely covered!
    assert adapter._prefetch_window_covers(key, tz.localize(datetime(2026, 10, 5)), tz.localize(datetime(2026, 10, 20))) is False
    assert adapter._prefetch_window_covers(key, tz.localize(datetime(2026, 9, 25)), tz.localize(datetime(2026, 12, 5))) is False

    # Data._verified_prefetch_covers must also respect disjoint intervals without bridging October.
    dec_df = pd.DataFrame(
        {"open": [1.0], "high": [1.1], "low": [0.9], "close": [1.05], "volume": [10.0]},
        index=pd.DatetimeIndex([tz.localize(datetime(2026, 12, 15))]),
    )
    data = Data(Asset("MINA", asset_type=Asset.AssetType.CRYPTO), dec_df, timestep="day", quote=Asset("USD", asset_type=Asset.AssetType.FOREX))
    data._verified_prefetch_window = adapter._prefetch_window_by_series[key]
    assert data._verified_prefetch_covers(tz.localize(datetime(2026, 12, 20))) is True
    assert data._verified_prefetch_covers(tz.localize(datetime(2026, 9, 15))) is True
    assert data._verified_prefetch_covers(tz.localize(datetime(2026, 10, 15))) is False

    # Mixed naive start + tz-aware end must normalize before ordering check (no TypeError).
    mixed_key = ("MINA", "USD", "minute")
    windows = adapter._record_prefetch_window(mixed_key, datetime(2026, 12, 1), tz.localize(datetime(2026, 12, 31)))
    assert windows is not None
    assert adapter._prefetch_window_covers(mixed_key, datetime(2026, 12, 5), tz.localize(datetime(2026, 12, 20))) is True
    assert adapter._record_prefetch_window(("REV", "USD", "minute"), datetime(2026, 12, 31), tz.localize(datetime(2026, 12, 1))) is None


