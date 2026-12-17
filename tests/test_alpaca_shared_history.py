"""Chart/backtest history must share provider bars, never filled simulation rows."""

from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from alpaca.data.enums import Adjustment, DataFeed
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame

from lumibot.data_sources.alpaca_data import AlpacaData
from lumibot.entities import Asset
from lumibot.tools.alpaca_history import fetch_alpaca_bars
from lumibot.tools.shared_bar_cache import flush_shared_bar_writes


@pytest.fixture(autouse=True)
def no_real_remote_cache(monkeypatch):
    """Never read or write a developer's real S3 cache from unit tests."""
    from lumibot.tools import parquet_series_cache
    from lumibot.tools.backtest_cache import BacktestCacheManager

    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: BacktestCacheManager(None))
    monkeypatch.delenv("LUMIBOT_SHARED_BARS", raising=False)
    from lumibot.tools import shared_bar_cache

    shared_bar_cache._reset_process_memory()


def provider_frame(start="2025-01-01", end="2025-04-01", symbols=("TSLA",)):
    index = pd.date_range(start, end, inclusive="left", freq="D", tz="UTC")
    frames = []
    for symbol in symbols:
        frames.append(
            pd.DataFrame({"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1000.0}, index=index)
        )
    return pd.concat(frames, keys=symbols, names=["symbol", "timestamp"])


def test_real_alpaca_data_repeated_closed_history_uses_shared_provider_cache(tmp_path, monkeypatch):
    from lumibot import constants

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    source = AlpacaData(
        {"API_KEY": "synthetic-key", "API_SECRET": "synthetic-secret"},
        auto_adjust=True,
        remove_incomplete_current_bar=False,
    )
    client = Mock()
    client._api_key = "synthetic-key"
    client._oauth_token = None
    client.get_stock_bars.return_value = SimpleNamespace(df=provider_frame())
    monkeypatch.setattr(source, "_get_stock_client", lambda: client)
    monkeypatch.setattr(
        "lumibot.data_sources.alpaca_data._date_n_trading_days_from_date", lambda **kwargs: datetime(2025, 1, 1).date()
    )
    shift = datetime.now(timezone.utc) - datetime(2025, 3, 31, tzinfo=timezone.utc)
    first = source._get_dataframe_from_api(Asset("TSLA"), 60, "day", timeshift=shift)
    second = source._get_dataframe_from_api(Asset("TSLA"), 60, "day", timeshift=shift)
    pd.testing.assert_frame_equal(first, second)
    assert client.get_stock_bars.call_count == 1
    assert list(tmp_path.rglob("*.parquet")), "Cache must use backtest Parquet format"


@pytest.mark.parametrize("bulk", [False, True])
@pytest.mark.parametrize("kind", ["stock", "option", "crypto"])
def test_real_alpaca_reader_does_not_hide_invalid_provider_bars(tmp_path, monkeypatch, bulk, kind):
    from lumibot import constants

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    source = AlpacaData(
        {"API_KEY": "synthetic-key", "API_SECRET": "synthetic-secret"},
        auto_adjust=True,
        remove_incomplete_current_bar=False,
    )
    asset = Asset("TSLA")
    symbol = "TSLA"
    if kind == "option":
        asset = Asset("TSLA", asset_type="option", expiration=datetime(2025, 4, 18).date(), strike=100, right="CALL")
        symbol = "TSLA250418C00100000"
    elif kind == "crypto":
        asset = Asset("BTC", asset_type="crypto")
        symbol = "BTC/USD"
    frame = provider_frame(symbols=[symbol])
    frame.iloc[0, frame.columns.get_loc("low")] = 500.0
    client = Mock()
    client._api_key = "synthetic-key"
    client._oauth_token = None
    client.get_stock_bars.return_value = SimpleNamespace(df=frame)
    client.get_option_bars.return_value = SimpleNamespace(df=frame)
    client.get_crypto_bars.return_value = SimpleNamespace(df=frame)
    monkeypatch.setattr(source, "_get_stock_client", lambda: client)
    monkeypatch.setattr(source, "_get_option_client", lambda: client)
    monkeypatch.setattr(source, "_get_crypto_client", lambda: client)
    monkeypatch.setattr(
        "lumibot.data_sources.alpaca_data._date_n_trading_days_from_date", lambda **kwargs: datetime(2025, 1, 1).date()
    )
    shift = datetime.now(timezone.utc) - datetime(2025, 3, 31, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="invalid OHLCV"):
        if bulk:
            source.get_bars([asset], 60, "day", timeshift=shift)
        else:
            source.get_historical_prices(asset, 60, "day", timeshift=shift)
    assert not list(tmp_path.rglob("*.parquet"))


@pytest.fixture
def history(tmp_path, monkeypatch):
    from lumibot import constants

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    calls = []
    client = SimpleNamespace(_api_key="synthetic-key", _oauth_token=None)

    def read(request):
        calls.append(request)
        frame = provider_frame("2025-01-01", "2025-06-01", request.symbol_or_symbols)
        times = frame.index.get_level_values(1)
        return SimpleNamespace(
            df=frame[
                (times >= pd.to_datetime(request.start, utc=True)) & (times <= pd.to_datetime(request.end, utc=True))
            ]
        )

    def fetch(start="2025-01-15", end="2025-03-20", symbols=("TSLA",), **kwargs):
        request = StockBarsRequest(
            symbol_or_symbols=list(symbols),
            start=start,
            end=end,
            timeframe=kwargs.pop("timeframe", TimeFrame.Day),
            adjustment=kwargs.pop("adjustment", Adjustment.ALL),
            feed=kwargs.pop("feed", None),
            limit=kwargs.pop("limit", None),
            currency=kwargs.pop("currency", None),
            asof=kwargs.pop("asof", None),
            sort=kwargs.pop("sort", None),
        )
        return fetch_alpaca_bars(client, request, read, now=kwargs.pop("now", "2025-06-10"), **kwargs).df

    return fetch, calls, client, tmp_path


def test_overlap_downloads_only_the_uncovered_range(history):
    fetch, calls, _, _ = history
    first = fetch()
    overlap = fetch("2025-02-10", "2025-04-25")
    assert len(calls) == 2
    # Only the part after the first read (plus three re-checked adjusted bars).
    assert datetime(2025, 3, 17, tzinfo=timezone.utc) <= calls[1].start <= datetime(2025, 3, 21, tzinfo=timezone.utc)
    assert calls[1].end >= datetime(2025, 4, 25, tzinfo=timezone.utc)
    pd.testing.assert_frame_equal(
        first.loc[(slice(None), slice("2025-02-10", "2025-03-20")), :],
        overlap.loc[(slice(None), slice("2025-02-10", "2025-03-20")), :],
    )
    assert overlap.index.get_level_values(1).min() == pd.Timestamp("2025-02-10", tz="UTC")
    assert overlap.index.get_level_values(1).max() == pd.Timestamp("2025-04-25", tz="UTC")


def test_partial_month_first_read_does_not_clip_later_read(history):
    fetch, calls, _, _ = history
    assert len(fetch("2025-02-15", "2025-02-16")) == 2
    assert len(fetch("2025-02-01", "2025-02-28")) == 28
    reads = len(calls)
    assert len(fetch("2025-02-01", "2025-02-28")) == 28
    assert len(calls) == reads


def test_add_symbol_downloads_only_new_symbol_and_preserves_existing(history):
    fetch, calls, _, _ = history
    original = fetch()
    combined = fetch(symbols=("TSLA", "QQQ"))
    assert calls[1].symbol_or_symbols == ["QQQ"]
    pd.testing.assert_frame_equal(original.xs("TSLA"), combined.xs("TSLA"))
    assert set(combined.index.get_level_values(0)) == {"TSLA", "QQQ"}
    assert len(calls) == 2


@pytest.mark.parametrize(
    "change",
    [
        {"timeframe": TimeFrame.Minute},
        {"adjustment": Adjustment.RAW},
        {"feed": DataFeed.IEX},
        {"feed": DataFeed.SIP},
        {"currency": "USD"},
        {"asof": "2025-01-01"},
    ],
)
def test_data_contracts_cannot_share_bars(history, change):
    fetch, calls, _, _ = history
    fetch()
    fetch(**change)
    assert len(calls) == 2


def test_different_connections_share_one_alpaca_cache(history):
    """One Alpaca cache for every connection (2026-11-13).

    Regression: bars were keyed by API key or OAuth account, so a second customer asking for
    the same bars downloaded them again. What changes the numbers stays in the key (feed,
    adjustment, bar size: see ``test_data_contracts_cannot_share_bars``); who asked never does.
    """
    fetch, calls, client, _ = history
    fetch()
    client._api_key = "different-synthetic-key"
    fetch()
    client._api_key = None
    client._oauth_token = "synthetic-access-token-1"
    client._lumibot_cache_identity = lambda: "account:synthetic-account-2"
    fetch()
    client._lumibot_cache_identity = lambda: None
    client._oauth_token = "synthetic-access-token-2"
    fetch()
    assert len(calls) == 1


def test_feeds_still_never_share_across_connections(history):
    fetch, calls, client, _ = history
    fetch(feed=DataFeed.IEX)
    client._api_key = "different-synthetic-key"
    fetch(feed=DataFeed.SIP)
    fetch(feed=DataFeed.IEX)
    assert len(calls) == 2


def test_bars_cached_under_the_old_per_connection_key_are_reused_not_downloaded(history, monkeypatch):
    """Bars written per connection before the cache was shared are read, then written shared."""
    from lumibot.tools import shared_bar_cache

    fetch, calls, client, root = history
    shared = shared_bar_cache.shared_scope
    # The old writer: the same contract keyed by this connection's API key.
    monkeypatch.setattr(
        shared_bar_cache, "shared_scope",
        lambda provider, *tier: shared_bar_cache.credential_scope(provider, "synthetic-key"),
    )
    first = fetch()
    monkeypatch.setattr(shared_bar_cache, "shared_scope", shared)
    shared_bar_cache._reset_process_memory()
    before = set(root.rglob("*.parquet"))
    again = fetch()
    assert len(calls) == 1, "bars under the old key must be reused"
    pd.testing.assert_frame_equal(first, again)
    assert set(root.rglob("*.parquet")) - before, "reused bars are written under the shared key"
    # Another connection now finds them under the shared key.
    client._api_key = "different-synthetic-key"
    shared_bar_cache._reset_process_memory()
    fetch()
    assert len(calls) == 1


def test_refreshed_oauth_token_for_the_same_account_reuses_bars(history):
    """A refreshed OAuth access token is the same connection: cached bars must stay usable.

    Regression (2026-11-13): the cache scope was a hash of the OAuth access token itself, so
    every token refresh moved the whole connection to a new, empty cache and the next
    backtest downloaded and re-uploaded everything (27,833 hits one day, 951 the next).
    """
    fetch, calls, client, _ = history
    client._api_key = None
    client._oauth_token = "synthetic-access-token-1"
    client._lumibot_cache_identity = lambda: "account:synthetic-account-1"
    fetch()
    client._oauth_token = "synthetic-access-token-2"
    fetch()
    assert len(calls) == 1


@pytest.mark.parametrize("kwargs", [{"refresh": True}, {"limit": 5}])
def test_explicit_refresh_and_limits_fetch_provider(history, kwargs):
    fetch, calls, _, _ = history
    fetch()
    fetch(**kwargs)
    assert len(calls) == 2


def test_settled_history_never_expires(history):
    fetch, calls, _, _ = history
    fetch(adjustment=Adjustment.RAW)
    fetch(adjustment=Adjustment.RAW, now="2026-06-12")
    assert len(calls) == 1


def test_current_month_completed_bars_are_cached_and_only_open_tail_is_read(history):
    fetch, calls, _, _ = history
    first = fetch("2025-05-01", "2025-05-19T15:00:00Z", now="2025-05-19T15:00:00Z", adjustment=Adjustment.RAW)
    second = fetch("2025-05-01", "2025-05-19T15:00:00Z", now="2025-05-19T15:00:00Z", adjustment=Adjustment.RAW)
    assert len(calls) == 2
    # The repeat reads only the still-open tail: bars after the last settled day.
    assert calls[1].start >= datetime(2025, 5, 17, tzinfo=timezone.utc)
    pd.testing.assert_frame_equal(first, second)


def test_minute_overlap_preserves_utc_sessions_through_daylight_saving(tmp_path, monkeypatch):
    from lumibot import constants

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    # These are actual session-shaped observations. The UTC open changes when
    # New York enters DST; gaps overnight/weekends must stay gaps.
    sessions = pd.bdate_range("2025-01-02", "2025-04-30")
    timestamps = (
        pd.DatetimeIndex(
            [
                stamp
                for day in sessions
                for stamp in pd.date_range(day + pd.Timedelta(hours=9, minutes=30), periods=390, freq="min")
            ]
        )
        .tz_localize("America/New_York")
        .tz_convert("UTC")
    )
    values = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 500.0}, index=timestamps
    )
    bars = pd.concat([values], keys=["TSLA"], names=["symbol", "timestamp"])
    client = SimpleNamespace(_api_key="synthetic-minute-key", _oauth_token=None)
    calls = []

    def provider(request):
        calls.append(request)
        times = bars.index.get_level_values("timestamp")
        return SimpleNamespace(
            df=bars[
                (times >= pd.to_datetime(request.start, utc=True)) & (times <= pd.to_datetime(request.end, utc=True))
            ]
        )

    def fetch(start, end):
        request = StockBarsRequest(symbol_or_symbols=["TSLA"], start=start, end=end, timeframe=TimeFrame.Minute)
        return fetch_alpaca_bars(client, request, provider, now="2025-06-10").df

    original = fetch("2025-01-01", "2025-03-31T23:59:59Z")
    overlapping = fetch("2025-02-01", "2025-04-30T23:59:59Z")
    repeated = fetch("2025-02-01", "2025-04-30T23:59:59Z")
    assert len(calls) == 2
    assert datetime(2025, 3, 31, 23, 59, tzinfo=timezone.utc) <= calls[1].start <= datetime(2025, 4, 1, tzinfo=timezone.utc)
    pd.testing.assert_frame_equal(overlapping, repeated)
    common = original.index.intersection(overlapping.index)
    pd.testing.assert_frame_equal(original.loc[common], overlapping.loc[common])
    assert len(common) > 15000
    assert pd.Timestamp("2025-03-07T14:30:00Z") in overlapping.index.get_level_values("timestamp")
    assert pd.Timestamp("2025-03-10T13:30:00Z") in overlapping.index.get_level_values("timestamp")
    assert not overlapping.index.has_duplicates
    assert len(overlapping) == len(values.loc["2025-02-01":"2025-04-30"])


def test_corrupt_partition_is_fetched_again(history):
    fetch, calls, _, root = history
    original = fetch()
    next(root.rglob("*.parquet")).write_bytes(b"broken")
    actual = fetch()
    pd.testing.assert_frame_equal(original, actual)
    assert len(calls) == 2


def test_wrong_partition_metadata_is_rejected(history):
    fetch, calls, _, root = history
    fetch()
    path = next(root.rglob("*.parquet"))
    rows = pd.read_parquet(path)
    rows.attrs["sharedBars"]["series"] = "0" * 64
    rows.to_parquet(path)
    fetch()
    assert len(calls) == 2


def test_provider_errors_are_visible_and_not_cached(history):
    _, _, client, root = history
    request = StockBarsRequest(symbol_or_symbols="TSLA", start="2025-01-01", end="2025-01-31", timeframe=TimeFrame.Day)

    def fail(request):
        raise RuntimeError("provider unavailable")

    with pytest.raises(RuntimeError, match="provider unavailable"):
        fetch_alpaca_bars(client, request, fail, now="2025-06-01")
    assert not list(root.rglob("*.parquet"))


def test_cache_contains_only_real_sparse_observations(history):
    _, _, client, root = history
    rows = provider_frame("2025-01-02", "2025-01-03")
    request = StockBarsRequest(symbol_or_symbols="TSLA", start="2025-01-01", end="2025-01-31", timeframe=TimeFrame.Day)
    actual = fetch_alpaca_bars(client, request, lambda _: SimpleNamespace(df=rows), now="2025-06-01").df
    pd.testing.assert_frame_equal(rows, actual)
    cached = pd.read_parquet(next(root.rglob("*.parquet")))
    assert len(cached) == 1
    assert "missing" not in cached


def test_invalid_cached_prices_are_not_used(history):
    fetch, calls, _, root = history
    original = fetch()
    path = next(root.rglob("*.parquet"))
    rows = pd.read_parquet(path)
    rows.iloc[0, rows.columns.get_loc("close")] = float("nan")
    rows.to_parquet(path)
    pd.testing.assert_frame_equal(original, fetch())
    assert len(calls) == 2


@pytest.mark.parametrize("first_reader", ["chart", "backtest"])
def test_chart_and_backtest_share_actual_s3_parquet_in_both_directions(tmp_path, monkeypatch, first_reader):
    import io
    from pathlib import Path

    import pytz

    from lumibot import constants
    from lumibot.backtesting import AlpacaBacktesting
    from lumibot.tools import backtest_cache, parquet_series_cache
    from lumibot.tools.backtest_cache import BacktestCacheManager, BacktestCacheSettings, CacheMode

    objects = {}

    class Remote:
        def download_file(self, bucket, key, path):
            if key not in objects:
                raise FileNotFoundError(key)
            Path(path).write_bytes(objects[key])

        def upload_file(self, path, bucket, key):
            objects[key] = Path(path).read_bytes()

    client = Mock(_api_key="synthetic-key", _oauth_token=None)
    client.get_stock_bars.return_value = SimpleNamespace(df=provider_frame())
    monkeypatch.setattr(
        "lumibot.data_sources.alpaca_data._date_n_trading_days_from_date", lambda **kwargs: datetime(2025, 1, 1).date()
    )

    def run(reader, root):
        monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(root))
        monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(root))
        monkeypatch.setattr("lumibot.backtesting.alpaca_backtesting.LUMIBOT_CACHE_FOLDER", str(root))
        manager = BacktestCacheManager(
            BacktestCacheSettings(
                backend="s3",
                mode=CacheMode.S3_READWRITE,
                bucket="synthetic-cache",
                prefix="sandbox/cache",
                region="us-east-1",
                version="v44",
            ),
            client_factory=lambda _: Remote(),
        )
        monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: manager)
        if reader == "chart":
            source = AlpacaData(
                {"API_KEY": "synthetic-key", "API_SECRET": "synthetic-secret"},
                auto_adjust=True,
                remove_incomplete_current_bar=False,
            )
            monkeypatch.setattr(source, "_get_stock_client", lambda: client)
            shift = datetime.now(timezone.utc) - datetime(2025, 3, 31, tzinfo=timezone.utc)
            return source._get_dataframe_from_api(Asset("TSLA"), 90, "day", timeshift=shift).tz_convert("UTC")
        source = AlpacaBacktesting.__new__(AlpacaBacktesting)
        source._auto_adjust = True
        source._refresh_cache = False
        source._data_store = {}
        source._refreshed_keys = {}
        source._stock_client = client
        source.tzinfo = pytz.UTC
        source.market = "NYSE"
        monkeypatch.setattr(source, "_load_ohlcv_into_data_store", lambda _: False)
        monkeypatch.setattr(source, "_alpaca_request", lambda method, query, **_: method(query))
        return source._history_segment(
            asset=Asset("TSLA"),
            quote=Asset("USD", asset_type="forex"),
            source_timestep="day",
            segment_start=datetime(2025, 1, 1, tzinfo=timezone.utc),
            segment_end=datetime(2025, 4, 1, tzinfo=timezone.utc),
        )

    first = run(first_reader, tmp_path / "first-process")
    # Uploads run in the background so the caller never waits on S3.
    assert flush_shared_bar_writes(10)["flushed"]
    calls_before = client.get_stock_bars.call_count
    second = run("backtest" if first_reader == "chart" else "chart", tmp_path / "second-process")
    # The second reader re-downloads nothing the first one stored. The chart asks
    # through Mar 31 and the backtest through Apr 1, so at most that edge is read.
    later = client.get_stock_bars.call_args_list[calls_before:]
    assert len(later) <= 1
    assert all(call.args[0].start >= datetime(2025, 3, 27, tzinfo=timezone.utc) for call in later)
    assert objects and all(key.startswith("sandbox/cache/v44/bars/v2/alpaca/") for key in objects)
    for key, body in objects.items():
        if not key.endswith(".parquet"):
            continue
        shared = pd.read_parquet(io.BytesIO(body))
        assert shared.index.tz is not None
        assert set(shared.columns) == {"open", "high", "low", "close", "volume"}
        assert not any(key in body for key in (b"synthetic-key", b"synthetic-secret"))
    common = first.index.intersection(second.index)
    assert len(common) > 50
    pd.testing.assert_frame_equal(
        first.loc[common, ["open", "high", "low", "close", "volume"]],
        second.loc[common, ["open", "high", "low", "close", "volume"]],
        check_freq=False,
    )


def test_cache_measurements_distinguish_fetch_time_from_lookup_time(history):
    fetch, calls, _, _ = history
    cold = fetch().attrs["historyCache"]
    warm = fetch().attrs["historyCache"]
    assert cold["providerReads"] == 1 and warm["providerReads"] == 0
    assert cold["providerMs"] >= 0 and warm["providerMs"] == 0
    assert cold["lookupMs"] >= 0 and warm["lookupMs"] >= 0
    assert cold["writeMs"] >= 0 and warm["writeMs"] == 0
    assert warm["hit"] and not cold["hit"]


def test_interrupted_partition_write_does_not_destroy_valid_cache(tmp_path, monkeypatch):
    from lumibot.tools.parquet_series_cache import ParquetSeriesCache

    path = tmp_path / "partition.parquet"
    cache = ParquetSeriesCache(path, tz="UTC")
    original = provider_frame().xs("TSLA")
    cache.write(original)
    previous = path.read_bytes()

    def fail(frame, target, *args, **kwargs):
        from pathlib import Path

        Path(target).write_bytes(b"partial-write")
        raise OSError("interrupted")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
    with pytest.raises(OSError, match="interrupted"):
        cache.write(original.iloc[:1])
    assert path.read_bytes() == previous
    assert len(list(tmp_path.iterdir())) == 1


def test_concurrent_overlap_writers_publish_complete_months(history):
    from concurrent.futures import ThreadPoolExecutor

    fetch, _, _, root = history
    windows = [("2025-02-01", "2025-02-09"), ("2025-02-20", "2025-02-28"), ("2025-02-10", "2025-02-15")]
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(lambda bounds: fetch(*bounds), windows))
    assert [len(frame) for frame in results] == [9, 9, 6]
    assert len(fetch("2025-02-01", "2025-02-28")) == 28
    for path in root.rglob("*.parquet"):
        stored = pd.read_parquet(path).loc["2025-02-01":"2025-02-28"]
        assert len(stored) == 28 and not stored.index.has_duplicates


@pytest.mark.parametrize("field,value", [("close", float("nan")), ("high", 50.0), ("volume", -1.0)])
def test_invalid_provider_bars_fail_visibly_without_writing_cache(history, field, value):
    _, _, client, root = history
    rows = provider_frame("2025-02-01", "2025-02-28")
    rows.iloc[0, rows.columns.get_loc(field)] = value
    request = StockBarsRequest(symbol_or_symbols="TSLA", start="2025-02-01", end="2025-02-28", timeframe=TimeFrame.Day)
    with pytest.raises(ValueError, match="invalid OHLCV bars"):
        fetch_alpaca_bars(client, request, lambda _: SimpleNamespace(df=rows), now="2025-06-01")
    assert not list(root.rglob("*.parquet"))


def test_empty_month_is_not_falsely_recorded_as_successful_coverage(history):
    _, _, client, root = history
    read = Mock(return_value=SimpleNamespace(df=provider_frame("2025-02-01", "2025-03-01").iloc[:0]))
    request = StockBarsRequest(symbol_or_symbols="TSLA", start="2025-02-01", end="2025-02-28", timeframe=TimeFrame.Day)
    for _ in range(2):
        assert fetch_alpaca_bars(client, request, read, now="2025-06-01").df.empty
    assert read.call_count == 2
    assert not list(root.rglob("*.parquet"))


@pytest.mark.parametrize(
    "request_class,symbol", [("OptionBarsRequest", "TSLA260116C00200000"), ("CryptoBarsRequest", "BTC/USD")]
)
def test_option_contract_and_crypto_quote_have_distinct_cache_paths(history, request_class, symbol):
    from alpaca.data import requests

    _, _, client, root = history
    cls = getattr(requests, request_class)
    request = cls(symbol_or_symbols=symbol, start="2025-02-01", end="2025-02-28", timeframe=TimeFrame.Day)
    read = Mock(return_value=SimpleNamespace(df=provider_frame("2025-02-01", "2025-03-01", (symbol,))))
    expected = fetch_alpaca_bars(client, request, read, now="2025-06-01").df
    actual = fetch_alpaca_bars(client, request, read, now="2025-06-01").df
    pd.testing.assert_frame_equal(expected, actual)
    assert read.call_count == 1
    assert len(list(root.rglob("*.parquet"))) == 1


def _oauth_backtesting():
    import pytz

    from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting

    tz = pytz.timezone("America/New_York")
    return AlpacaBacktesting(
        datetime_start=tz.localize(datetime(2025, 1, 2)),
        datetime_end=tz.localize(datetime(2025, 1, 31)),
        config={"OAUTH_TOKEN": "synthetic-access-token", "PAPER": True},
        timestep="day",
    )


def test_oauth_backtest_scopes_cache_by_account_and_looks_it_up_once(monkeypatch):
    import alpaca.trading.client as trading

    lookups = []

    class FakeTradingClient:
        def __init__(self, oauth_token=None, paper=True, **kwargs):
            self.paper = paper

        def get_account(self):
            lookups.append(self.paper)
            if not self.paper:
                raise AssertionError("paper endpoint answered; live must not be tried")
            return SimpleNamespace(id="synthetic-account-id")

    monkeypatch.setattr(trading, "TradingClient", FakeTradingClient)
    source = _oauth_backtesting()
    from lumibot.tools.alpaca_history import _cache_identity

    for client in (source._stock_client, source._option_client, source._crypto_client):
        assert _cache_identity(client) == "account:synthetic-account-id"
    assert lookups == [True]


def test_oauth_backtest_tries_the_other_endpoint_then_falls_back_to_token_scope(monkeypatch):
    import alpaca.trading.client as trading

    lookups = []

    class RejectingTradingClient:
        def __init__(self, oauth_token=None, paper=True, **kwargs):
            self.paper = paper

        def get_account(self):
            lookups.append(self.paper)
            raise RuntimeError("401 unauthorized")

    monkeypatch.setattr(trading, "TradingClient", RejectingTradingClient)
    source = _oauth_backtesting()
    from lumibot.tools.alpaca_history import _cache_identity

    assert _cache_identity(source._stock_client) is None
    assert _cache_identity(source._option_client) is None
    assert lookups == [True, False]


def test_api_key_backtest_keeps_its_key_scope(monkeypatch):
    import pytz

    from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting

    tz = pytz.timezone("America/New_York")
    source = AlpacaBacktesting(
        datetime_start=tz.localize(datetime(2025, 1, 2)),
        datetime_end=tz.localize(datetime(2025, 1, 31)),
        config={"API_KEY": "synthetic-key", "API_SECRET": "synthetic-secret", "PAPER": True},
        timestep="day",
    )
    assert getattr(source._stock_client, "_lumibot_cache_identity", None) is None


def _shared_remote(monkeypatch, root, objects):
    """A real BacktestCacheManager over an in-memory S3 bucket, with ``root`` as the local folder."""
    from pathlib import Path

    from lumibot import constants
    from lumibot.tools import backtest_cache, parquet_series_cache
    from lumibot.tools.backtest_cache import BacktestCacheManager, BacktestCacheSettings, CacheMode

    class Remote:
        def download_file(self, bucket, key, path):
            if key not in objects:
                raise FileNotFoundError(key)
            Path(path).write_bytes(objects[key])

        def upload_file(self, path, bucket, key):
            objects[key] = Path(path).read_bytes()

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(root))
    monkeypatch.setattr(backtest_cache, "LUMIBOT_CACHE_FOLDER", str(root))
    monkeypatch.setattr("lumibot.backtesting.alpaca_backtesting.LUMIBOT_CACHE_FOLDER", str(root))
    manager = BacktestCacheManager(
        BacktestCacheSettings(backend="s3", mode=CacheMode.S3_READWRITE, bucket="synthetic-cache",
                              prefix="sandbox/cache", region="us-east-1", version="v44"),
        client_factory=lambda _: Remote(),
    )
    monkeypatch.setattr(parquet_series_cache, "get_backtest_cache", lambda: manager)
    monkeypatch.setattr(backtest_cache, "get_backtest_cache", lambda: manager)
    from lumibot.tools import shared_bar_cache

    shared_bar_cache._reset_process_memory()
    return manager


@pytest.mark.parametrize("second", [{"_api_key": "customer-b-key"}, {"_api_key": None, "_oauth_token": "b-token"}])
def test_second_customer_option_bars_come_from_the_first_customers_download(tmp_path, monkeypatch, second):
    """Two connections, two containers, one S3 cache: the second makes zero provider requests."""
    from alpaca.data.requests import OptionBarsRequest

    objects = {}
    symbol = "SPY250321C00580000"
    calls = []

    def read(request):
        calls.append(request)
        frame = provider_frame("2025-01-01", "2025-04-01", request.symbol_or_symbols)
        times = frame.index.get_level_values(1)
        return SimpleNamespace(df=frame[(times >= pd.to_datetime(request.start, utc=True))
                                        & (times <= pd.to_datetime(request.end, utc=True))])

    def fetch(client):
        request = OptionBarsRequest(symbol_or_symbols=[symbol], timeframe=TimeFrame.Day,
                                    start=datetime(2025, 1, 6, tzinfo=timezone.utc),
                                    end=datetime(2025, 3, 20, tzinfo=timezone.utc))
        return fetch_alpaca_bars(client, request, read, now="2025-06-10").df

    _shared_remote(monkeypatch, tmp_path / "container-a", objects)
    first = fetch(SimpleNamespace(_api_key="customer-a-key", _oauth_token=None))
    assert flush_shared_bar_writes(10)["flushed"]
    assert len(calls) == 1 and objects

    _shared_remote(monkeypatch, tmp_path / "container-b", objects)
    other = SimpleNamespace(_api_key=None, _oauth_token=None, _lumibot_cache_identity=lambda: "account:b")
    for name, value in second.items():
        setattr(other, name, value)
    again = fetch(other)
    assert len(calls) == 1, "the second customer must not ask Alpaca again"
    pd.testing.assert_frame_equal(first, again)
    for body in objects.values():
        assert b"customer-a-key" not in body and b"b-token" not in body


def _chain_source(monkeypatch, listed):
    import pytz

    from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting

    source = AlpacaBacktesting.__new__(AlpacaBacktesting)
    source.tzinfo = pytz.timezone("America/New_York")
    monkeypatch.setattr(source, "get_datetime", lambda: source.tzinfo.localize(datetime(2025, 3, 3, 10)))

    def list_contracts(symbol, first_expiration, last_expiration):
        listed.append(symbol)
        return [(date(2025, 3, 21), "CALL", 580.0), (date(2025, 3, 21), "PUT", 570.0)]

    # The raw Alpaca listing (one call per gap of missing expiration months).
    monkeypatch.setattr(source, "_fetch_option_contracts", list_contracts)
    return source


def test_expired_option_chain_is_shared_with_other_containers(tmp_path, monkeypatch):
    objects, listed = {}, []
    _shared_remote(monkeypatch, tmp_path / "container-a", objects)
    first = _chain_source(monkeypatch, listed).get_chains(Asset("SPY"))
    assert any("/alpaca/option_chains/" in key for key in objects)
    _shared_remote(monkeypatch, tmp_path / "container-b", objects)
    second = _chain_source(monkeypatch, listed).get_chains(Asset("SPY"))
    assert listed == ["SPY"], "the second container must read the shared chain, not list contracts"
    assert dict(second) == dict(first)


def test_chain_that_can_still_change_is_not_shared(tmp_path, monkeypatch):
    import pytz

    objects, listed = {}, []
    _shared_remote(monkeypatch, tmp_path / "container-a", objects)
    source = _chain_source(monkeypatch, listed)
    today = datetime.now(pytz.UTC)
    monkeypatch.setattr(source, "get_datetime", lambda: today)
    source.get_chains(Asset("SPY"))
    assert not any("/alpaca/option_chains/" in key for key in objects)


# 2026-11-17: a 2-year Alpaca options backtest fetched the option chain again for every
# simulated day, and a day's chain was only shared once every expiration in its 90-day window
# had passed, so recent windows never hit the shared cache (0 of 7 hits in a 48-day run, about
# 500 lookups in a 2-year run). The contract list for one expiration month is the same answer
# for every simulated day and every Alpaca connection, so it is cached and shared per month.
def _two_year_contracts(today):
    from alpaca.trading.enums import AssetStatus

    from tests.test_alpaca_backtesting_multitimeframe_unit import _contract

    rows = {"inactive": [], "active": []}
    friday = today - pd.Timedelta(days=760).to_pytimedelta()
    while friday.weekday() != 4:
        friday += pd.Timedelta(days=1).to_pytimedelta()
    while friday <= today + pd.Timedelta(days=200).to_pytimedelta():
        status = "inactive" if friday < today else "active"
        for strike in (500, 505, 510):
            for right in ("C", "P"):
                occ = f"SPY{friday:%y%m%d}{right}{strike * 1000:08d}"
                rows[status].append(_contract(occ, friday, right, strike,
                                              status=AssetStatus.INACTIVE if status == "inactive" else AssetStatus.ACTIVE))
        friday += pd.Timedelta(days=7).to_pytimedelta()
    return {status: [contracts] for status, contracts in rows.items()}, rows


def _run_two_years_of_chains(monkeypatch, root, objects, pages):
    import pytz

    from tests.test_alpaca_backtesting_multitimeframe_unit import _alpaca_source, _FakeTradingClient

    today = datetime.now(pytz.UTC).date()
    start = today - pd.Timedelta(days=730).to_pytimedelta()
    source = _alpaca_source(monkeypatch, root, start=datetime(start.year, start.month, start.day),
                            end=datetime(today.year, today.month, today.day))
    _shared_remote(monkeypatch, root, objects)
    source._trading_client = _FakeTradingClient(pages)
    ny = pytz.timezone("America/New_York")
    chains = {}
    for day in pd.bdate_range(start, today):
        source._datetime = ny.localize(datetime(day.year, day.month, day.day, 10, 0))
        chains[day.date()] = dict(source.get_chains(Asset("SPY"))["Chains"])
    return source._trading_client.requests, chains


def test_two_years_of_option_chains_list_and_share_each_expiration_month_once(tmp_path, monkeypatch):
    import pytz

    today = datetime.now(pytz.UTC).date()
    pages, rows = _two_year_contracts(today)
    objects = {}
    requests_a, chains_a = _run_two_years_of_chains(monkeypatch, tmp_path / "container-a", objects, pages)

    # Every day's chain is exactly the listed contracts expiring in [day, day + 90 days].
    every = [c for status in rows.values() for c in status]
    for day, chain in chains_a.items():
        horizon = day + pd.Timedelta(days=90).to_pytimedelta()
        expected = {}
        for c in every:
            if day <= c.expiration_date <= horizon:
                side = "CALL" if c.type.value.upper() == "CALL" else "PUT"
                expected.setdefault(side, {}).setdefault(c.expiration_date.isoformat(), set()).add(c.strike_price)
        for side in ("CALL", "PUT"):
            got = {e: set(k) for e, k in chain[side].items()}
            assert got == expected.get(side, {}), (day, side)

    # About 520 simulated days: a handful of listings, not one per window, and shared files are
    # one per expiration month, not one per simulated day.
    assert len(requests_a) <= 30, len(requests_a)
    chain_objects = [key for key in objects if "/alpaca/option_chains/" in key]
    assert 0 < len(chain_objects) <= 30, len(chain_objects)

    # A second container (another customer) reuses every finished month and lists only the
    # months that can still change.
    requests_b, chains_b = _run_two_years_of_chains(monkeypatch, tmp_path / "container-b", objects, pages)
    assert chains_b == chains_a
    # _option_month_is_final requires month_end < today - 1 day, so on the 1st of a month
    # the prior month is still open and must be listed fresh (adding 2 active/inactive requests).
    earliest_open_month = (today - pd.Timedelta(days=1).to_pytimedelta()).replace(day=1)
    assert requests_b, "open months are listed fresh"
    assert all(r.expiration_date_gte >= earliest_open_month - pd.Timedelta(days=1).to_pytimedelta() for r in requests_b)
    assert len(requests_b) <= (6 if today.day == 1 else 4), len(requests_b)
