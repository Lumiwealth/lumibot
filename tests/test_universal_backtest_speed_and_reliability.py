"""TDD regression tests for universal backtest speed and reliability optimizations.

Each test asserts both exact functional/accounting/evidence parity and the
structural performance invariant (request count, scan count, or copy count).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd
import pytest
import pytz

from lumibot.backtesting import (
    AlpacaBacktesting,
    BacktestingBroker,
    InteractiveBrokersRESTBacktesting,
    PandasDataBacktesting,
)
from lumibot.backtesting.market_input_evidence import MarketInputEvidence
from lumibot.backtesting.routed_backtesting import (
    _BitunixPerpetualRoutingAdapter,
    _CcxtRoutingAdapter,
)
from lumibot.data_sources.ccxt_backtesting_data import CcxtBacktestingData
from lumibot.data_sources.data_source_backtesting import DataSourceBacktesting
from lumibot.entities import Asset, Position
from lumibot.strategies.strategy import Strategy
from lumibot.tools import futures_roll
from lumibot.tools.ccxt_data_store import CcxtCacheDB
from lumibot.tools.indicators import plot_indicators, plot_returns


def _minute_df(start: datetime, end: datetime, *, tz_name: str = "America/New_York") -> pd.DataFrame:
    idx = pd.date_range(start=start, end=end, freq="1min", tz=tz_name, inclusive="left")
    df = pd.DataFrame(index=idx)
    df["open"] = 20000.0
    df["high"] = 20010.0
    df["low"] = 19990.0
    df["close"] = 20005.0
    df["volume"] = 10
    df["missing"] = False
    return df


# ---------------------------------------------------------------------------
# 1. IBKR dated futures prefetch: never fetch post-roll tail unless crossed
# ---------------------------------------------------------------------------


def test_futures_roll_contract_roll_date_resolves_standard_and_holiday_expiries():
    nq_roll = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert nq_roll is not None
    assert date(2025, 3, 1) <= nq_roll.date() < date(2025, 3, 21)

    # Holiday-adjusted Juneteenth expiry (2026-06-18 instead of 2026-06-19)
    nq_jun_roll = futures_roll.contract_roll_date("NQ", date(2026, 6, 18))
    assert nq_jun_roll is not None
    assert date(2026, 6, 1) <= nq_jun_roll.date() < date(2026, 6, 18)

    # Metal with first-notice roll (~30-40 days before delivery-month last trade)
    gc_roll = futures_roll.contract_roll_date("GC", date(2025, 4, 28))
    assert gc_roll is not None
    assert gc_roll.date() < date(2025, 4, 1)

    # Monthly crude oil expires in the prior calendar month (CLH25 expires Feb 20, 2025)
    cl_roll = futures_roll.contract_roll_date("CL", date(2025, 2, 20))
    assert cl_roll is not None
    assert date(2025, 2, 1) <= cl_roll.date() < date(2025, 2, 20)


def test_ibkr_dated_future_prefetch_stops_at_roll_date_until_crossed():
    tz = pytz.timezone("America/New_York")
    start = tz.localize(datetime(2025, 1, 2, 9, 30))
    end = tz.localize(datetime(2025, 4, 1, 16, 0))

    ds = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, exchange="CME")
    asset = Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
    roll_dt = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert roll_dt is not None

    requested_ends: list[datetime] = []

    def fake_get_price_data(*, start_dt, end_dt, **_kwargs):
        requested_ends.append(end_dt)
        return _minute_df(
            pd.Timestamp(start_dt).tz_convert("America/New_York").to_pydatetime(),
            pd.Timestamp(end_dt).tz_convert("America/New_York").to_pydatetime() + timedelta(minutes=1),
        )

    # Before roll date: must stop at roll_dt (NOT expiration + 1 day = 2025-03-22)
    ds._update_datetime(tz.localize(datetime(2025, 2, 10, 10, 0)))
    with patch("lumibot.tools.ibkr_helper.get_price_data", side_effect=fake_get_price_data) as mocked:
        bars_1 = ds.get_historical_prices(asset, 5, "minute")
        assert bars_1 is not None and len(bars_1.df) == 5
        assert len(requested_ends) == 1
        assert pd.Timestamp(requested_ends[0]).tz_convert("UTC") <= pd.Timestamp(roll_dt).tz_convert("UTC")

        # Subsequent call still before roll date hits _fully_loaded_series with zero extra fetches
        ds._update_datetime(tz.localize(datetime(2025, 2, 12, 11, 0)))
        bars_2 = ds.get_historical_prices(asset, 5, "minute")
        assert bars_2 is not None and len(bars_2.df) == 5
        assert mocked.call_count == 1

        # Explicitly advancing past roll date expands prefetch up to expiration + 1 day seamlessly
        post_roll_now = (pd.Timestamp(roll_dt).tz_convert("America/New_York") + timedelta(days=2)).to_pydatetime()
        ds._update_datetime(post_roll_now)
        bars_3 = ds.get_historical_prices(asset, 5, "minute")
        assert bars_3 is not None and len(bars_3.df) == 5
        assert mocked.call_count == 2
        assert pd.Timestamp(requested_ends[1]).tz_convert("America/New_York").date() == date(2025, 3, 22)


def test_ibkr_refresh_window_clamps_dated_future_before_roll_date():
    tz = pytz.timezone("America/New_York")
    start = tz.localize(datetime(2025, 1, 2, 9, 30))
    end = tz.localize(datetime(2025, 4, 1, 16, 0))
    ds = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, exchange="CME")
    asset = Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
    roll_dt = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert roll_dt is not None

    near_roll = (pd.Timestamp(roll_dt).tz_convert("America/New_York") - timedelta(hours=2)).to_pydatetime()
    captured = {}

    def fake_update(asset, quote, dataset_key, *, start_dt, end_dt, exchange, include_after_hours):
        captured["end_dt"] = end_dt

    with patch.object(ds, "_update_pandas_data", side_effect=fake_update):
        ds._refresh_window_around_datetime(
            asset=asset,
            quote=None,
            dataset_key="minute",
            dt=near_roll,
            exchange="CME",
            include_after_hours=True,
        )

    assert pd.Timestamp(captured["end_dt"]).tz_convert("UTC") <= pd.Timestamp(roll_dt).tz_convert("UTC")


# ---------------------------------------------------------------------------
# 2. CCXT backtesting data O(log N) bar slicing & O(1) scalar get_last_price
# ---------------------------------------------------------------------------


def test_ccxt_backtesting_data_slice_and_last_price_parity_without_bars_churn():
    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2026-01-01 00:00", periods=5_000, freq="1min", tz=tz)
    rng = np.random.default_rng(13)
    close = 50_000.0 + np.cumsum(rng.normal(0, 5.0, len(idx)))
    df = pd.DataFrame(
        {
            "open": close - 1.0,
            "high": close + 2.0,
            "low": close - 2.0,
            "close": close,
            "volume": np.arange(1, len(idx) + 1, dtype=np.float64),
        },
        index=idx,
    )

    source = CcxtBacktestingData.__new__(CcxtBacktestingData)
    source._timestep = "minute"
    source._tzinfo = tz
    source.SOURCE = "CCXT"
    source._data_store = {"BTC/USDT_1m": df}
    source._history_symbol = lambda asset, quote=None: "BTC/USDT"
    asset = Asset("BTC", Asset.AssetType.CRYPTO)
    quote = Asset("USDT", Asset.AssetType.CRYPTO)

    bar_duration = timedelta(minutes=1)
    test_times = [
        idx[0].to_pydatetime(),  # before first completed candle closes
        (idx[0] + timedelta(seconds=30)).to_pydatetime(),
        (idx[0] + timedelta(minutes=1)).to_pydatetime(),  # exact first completed candle
        (idx[500] + timedelta(seconds=45)).to_pydatetime(),
        (idx[2500] + timedelta(minutes=1)).to_pydatetime(),
        (idx[-1] + timedelta(minutes=5)).to_pydatetime(),  # past end
    ]

    for now in test_times:
        source._datetime = now
        for length in (1, 20, None):
            for timeshift in (None, timedelta(minutes=5)):
                end_ref = now - timeshift if timeshift else now
                expected = df[df.index + bar_duration <= end_ref]
                if length is not None:
                    expected = expected.tail(length)
                actual = source._pull_source_symbol_bars(
                    asset, length=length, timestep="minute", timeshift=timeshift, quote=quote
                )
                pd.testing.assert_frame_equal(actual, expected)

    # get_last_price must match exact last completed close without constructing a Bars wrapper
    source._datetime = (idx[1234] + timedelta(minutes=1)).to_pydatetime()
    with patch.object(
        source,
        "_parse_source_symbol_bars",
        side_effect=AssertionError("Bars wrapper should not be constructed"),
    ):
        price = source.get_last_price(asset, timestep="minute", quote=quote)
    assert price == pytest.approx(float(df["close"].iloc[1234]))

    # Before any bar closes returns None cleanly
    source._datetime = idx[0].to_pydatetime()
    assert source.get_last_price(asset, timestep="minute", quote=quote) is None


# ---------------------------------------------------------------------------
# 3. CCXT & Bitunix funding bisection, mark-window cache, & O(N) CCXT paging
# ---------------------------------------------------------------------------


def test_ccxt_and_bitunix_funding_bisect_once_per_run_and_match_full_scan(monkeypatch):
    start = pd.Timestamp("2026-08-01 00:00", tz="UTC")
    end = pd.Timestamp("2026-09-01 00:00", tz="UTC")
    raw_rows = [
        {"timestamp": start + pd.Timedelta(hours=8 * i), "fundingRate": f"{0.0001 * ((i % 4) - 1):.6f}"}
        for i in range(93)
    ]

    # CCXT routing adapter
    ccxt_adapter = _CcxtRoutingAdapter.__new__(_CcxtRoutingAdapter)
    ccxt_adapter._router = SimpleNamespace(datetime_start=start, datetime_end=end)
    fake_cache = SimpleNamespace(get_funding_events=Mock(return_value=raw_rows))
    ccxt_adapter._cache_for = lambda asset, provider_spec=None: fake_cache
    asset = Asset("BTC/USDT:USDT", Asset.AssetType.CRYPTO_FUTURE)

    for day in range(1, 25):
        s = start + pd.Timedelta(days=day)
        e = s + pd.Timedelta(hours=12)
        expected = [row for row in raw_rows if s <= row["timestamp"] <= e]
        got = ccxt_adapter.funding_events(asset, s, e)
        assert got == expected
        if got:
            got[0]["fundingRate"] = "999"  # caller mutation must not poison cache
    assert fake_cache.get_funding_events.call_count == 1

    # Bitunix routing adapter
    bitunix_adapter = _BitunixPerpetualRoutingAdapter.__new__(_BitunixPerpetualRoutingAdapter)
    bitunix_adapter._router = SimpleNamespace(datetime_start=start, datetime_end=end)
    bitunix_adapter.symbol_for = lambda asset, quote_asset=None: "BTCUSDT"
    bitunix_rows = [
        {"timestamp": int((start + pd.Timedelta(hours=8 * i)).timestamp() * 1000), "fundingRate": 0.0001}
        for i in range(93)
    ]
    bitunix_adapter._funding_rows = Mock(return_value=bitunix_rows)

    norm_calls = {"n": 0}
    orig_norm = DataSourceBacktesting._perpetual_rows

    def counting_norm(records):
        norm_calls["n"] += 1
        return orig_norm(records)

    monkeypatch.setattr(DataSourceBacktesting, "_perpetual_rows", staticmethod(counting_norm))
    for day in range(1, 25):
        s = start + pd.Timedelta(days=day)
        e = s + pd.Timedelta(hours=12)
        expected = [row for row in orig_norm(bitunix_rows) if s <= row["timestamp"] <= e]
        got = bitunix_adapter.funding_events(asset, s, e)
        assert got == expected
    assert bitunix_adapter._funding_rows.call_count == 1
    assert norm_calls["n"] == 1


def test_ccxt_perpetual_mark_prefetches_window_once_and_preserves_exact_semantics():
    start = pd.Timestamp("2026-11-13 00:00", tz="UTC")
    end = pd.Timestamp("2026-11-13 04:00", tz="UTC")
    idx = pd.date_range(start, periods=241, freq="1min", tz="UTC")
    marks = pd.DataFrame({"open": [70000.0 + i for i in range(len(idx))], "close": [99999.0] * len(idx)}, index=idx)

    cache = CcxtCacheDB.__new__(CcxtCacheDB)
    cache.exchange_id = "phemex"
    cache.get_market = lambda asset, quote=None: {"symbol": "BTC/USD:BTC"}
    cache._mark_prefetch_window = (start.to_pydatetime(), end.to_pydatetime())
    cache.download_mark_ohlcv = Mock(return_value=marks)

    asset = Asset("BTC/USD:BTC", Asset.AssetType.CRYPTO_FUTURE)
    for minute in range(0, 180, 5):
        at_exact = start + pd.Timedelta(minutes=minute)
        assert cache.get_perpetual_mark(asset, at_exact) == (70000.0 + minute, True)
        assert cache.get_perpetual_mark(asset, at_exact + pd.Timedelta(seconds=25)) == (70000.0 + minute, False)

    assert cache.download_mark_ohlcv.call_count == 1


def test_ccxt_exchange_pagination_concats_pages_once_instead_of_per_page():
    cache = CcxtCacheDB.__new__(CcxtCacheDB)
    cache.exchange_id = "binance"
    cache.max_download_limit = 50_000
    start_dt = datetime(2026, 1, 1, 0, 0)
    end_dt = datetime(2026, 1, 4, 0, 0)  # 4,320 minutes -> 15 pages at limit=300

    def fake_fetch(api, symbol, timeframe, *, since, limit, params=None):
        page = []
        ts = since
        end_ms = int(pd.Timestamp(end_dt, tz="UTC").timestamp() * 1000)
        for _ in range(limit):
            if ts > end_ms:
                break
            page.append([ts, 100.0, 101.0, 99.0, 100.5, 1.0])
            ts += 60_000
        return page

    cache.api = SimpleNamespace(
        id="binance",
        has={"fetchOHLCV": True},
        markets={"BTC/USDT": {"symbol": "BTC/USDT", "type": "spot"}},
        enableRateLimit=True,
        parse8601=lambda s: int(pd.Timestamp(s, tz="UTC").timestamp() * 1000),
    )

    concat_calls = {"n": 0}
    real_concat = pd.concat

    def counting_concat(*args, **kwargs):
        concat_calls["n"] += 1
        return real_concat(*args, **kwargs)

    with (
        patch("lumibot.tools.ccxt_phemex.fetch_ohlcv", side_effect=fake_fetch),
        patch("lumibot.tools.ccxt_data_store.pd.concat", side_effect=counting_concat),
    ):
        result = cache._get_barset_from_api("BTC/USDT", "1m", start=start_dt, end=end_dt)

    assert len(result) == 4_321
    assert concat_calls["n"] == 1


# ---------------------------------------------------------------------------
# 4. Per-day dividend & split lookup caching in backtesting
# ---------------------------------------------------------------------------


class _NoopIntradayStrategy(Strategy):
    def initialize(self):
        self.sleeptime = "1M"

    def on_trading_iteration(self):
        pass


def test_backtesting_dividends_and_splits_check_once_per_day_per_asset(monkeypatch):
    ny = pytz.timezone("America/New_York")
    data_source = PandasDataBacktesting(
        datetime_start=ny.localize(datetime(2026, 6, 22, 9, 30)),
        datetime_end=ny.localize(datetime(2026, 6, 24, 16, 0)),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    broker = BacktestingBroker(data_source=data_source)
    strategy = _NoopIntradayStrategy(broker=broker, data_source=data_source, budget=10_000.0)
    aapl = Asset("AAPL", Asset.AssetType.STOCK)
    msft = Asset("MSFT", Asset.AssetType.STOCK)
    broker._filled_positions.append(Position(strategy=strategy.name, asset=aapl, quantity=Decimal("10")))
    broker._filled_positions.append(Position(strategy=strategy.name, asset=msft, quantity=Decimal("20")))

    div_calls = {"n": 0}
    split_calls = {"n": 0}

    def fake_divs(assets):
        div_calls["n"] += 1
        d = strategy.get_datetime().date()
        return {a: (0.25 if d == date(2026, 6, 23) and a == aapl else 0.0) for a in assets}

    def fake_splits(assets, quote=None):
        split_calls["n"] += 1
        d = strategy.get_datetime().date()
        return {a: (2.0 if d == date(2026, 6, 23) and a == msft else 0.0) for a in assets}

    monkeypatch.setattr(strategy, "get_yesterday_dividends", fake_divs)
    monkeypatch.setattr(broker.data_source, "get_yesterday_stock_splits", fake_splits)

    # 60 intraday bars on day 1 (zero dividends, zero splits): must query only ONCE each!
    for minute in range(60):
        broker._update_datetime(ny.localize(datetime(2026, 6, 22, 9, 30)) + timedelta(minutes=minute))
        strategy._update_cash_with_dividends()
        strategy._update_positions_with_splits()

    assert div_calls["n"] == 1
    assert split_calls["n"] == 1
    assert strategy.cash == pytest.approx(10_000.0)
    assert broker.get_tracked_position(strategy.name, msft).quantity == pytest.approx(20.0)

    # Day 2: AAPL pays $0.25 x 10 = $2.50, MSFT splits 2:1 -> 40 shares; still only 1 lookup each!
    for minute in range(30):
        broker._update_datetime(ny.localize(datetime(2026, 6, 23, 9, 30)) + timedelta(minutes=minute))
        strategy._update_cash_with_dividends()
        strategy._update_positions_with_splits()

    assert div_calls["n"] == 2
    assert split_calls["n"] == 2
    assert strategy.cash == pytest.approx(10_002.5)
    assert broker.get_tracked_position(strategy.name, msft).quantity == pytest.approx(40.0)


# ---------------------------------------------------------------------------
# 5. _trace_stats reuses serialized positions snapshot when unchanged
# ---------------------------------------------------------------------------


def test_trace_stats_caches_positions_snapshot_when_unchanged():
    ny = pytz.timezone("America/New_York")
    data_source = PandasDataBacktesting(
        datetime_start=ny.localize(datetime(2026, 6, 22, 9, 30)),
        datetime_end=ny.localize(datetime(2026, 6, 22, 16, 0)),
        show_progress_bar=False,
        log_backtest_progress_to_file=False,
    )
    broker = BacktestingBroker(data_source=data_source)
    strategy = _NoopIntradayStrategy(broker=broker, data_source=data_source, budget=10_000.0)
    spy = Asset("SPY", Asset.AssetType.STOCK)
    pos = Position(strategy=strategy.name, asset=spy, quantity=Decimal("15"))
    broker._filled_positions.append(pos)

    minimal_calls = {"n": 0}
    orig_minimal = Asset.to_minimal_dict

    def counting_minimal(self):
        minimal_calls["n"] += 1
        return orig_minimal(self)

    with patch.object(Asset, "to_minimal_dict", counting_minimal):
        for minute in range(25):
            broker._update_datetime(ny.localize(datetime(2026, 6, 22, 9, 30)) + timedelta(minutes=minute))
            strategy._executor._trace_stats(None, None)

        first_phase_calls = minimal_calls["n"]
        # Only called once per unique held position (cash + SPY = 2 calls), NOT 25x!
        assert first_phase_calls <= 2

        # Mutate position quantity and bump revision as broker fill does
        pos.quantity = Decimal("25")
        broker._filled_positions.revision += 1
        broker._update_datetime(ny.localize(datetime(2026, 6, 22, 10, 0)))
        row = strategy._executor._trace_stats(None, None)

    spy_entries = [p for p in row["positions"] if p["asset"].get("symbol") == "SPY"]
    assert spy_entries and spy_entries[0]["quantity"] == 25.0


# ---------------------------------------------------------------------------
# 6. Alpaca _get_trading_times_for_timestep memoizes repeated calendars
# ---------------------------------------------------------------------------


def test_alpaca_trading_times_for_timestep_reuses_cached_index():
    pcal = pd.DataFrame(
        {
            "market_open": pd.to_datetime(["2026-01-02 09:30", "2026-01-05 09:30"]).tz_localize("America/New_York"),
            "market_close": pd.to_datetime(["2026-01-02 16:00", "2026-01-05 16:00"]).tz_localize("America/New_York"),
        }
    )
    first = AlpacaBacktesting._get_trading_times_for_timestep(pcal, "5minute")
    with patch.object(pd.DataFrame, "iterrows", side_effect=AssertionError("Should hit cached trading times")):
        second = AlpacaBacktesting._get_trading_times_for_timestep(pcal, "5minute")
    assert first.equals(second)


# ---------------------------------------------------------------------------
# 7. Indicators hover formatting & plot_returns avoid per-row apply / triple copy
# ---------------------------------------------------------------------------


def test_plot_indicators_and_plot_returns_avoid_row_apply_and_triple_full_copy(tmp_path):
    idx = pd.date_range("2026-01-02 09:30", periods=200, freq="1min", tz="America/New_York")
    lines_df = pd.DataFrame(
        {
            "datetime": idx,
            "name": "EMA20",
            "plot_name": "Price",
            "value": np.linspace(100.0, 110.0, len(idx)),
            "color": "blue",
            "detail_text": [None if i % 2 == 0 else f"bar {i}" for i in range(len(idx))],
        }
    )
    markers_df = pd.DataFrame(
        {
            "datetime": idx[:5],
            "name": "Entry",
            "plot_name": "Price",
            "value": [100.5, 101.0, 101.5, 102.0, 102.5],
            "symbol": "triangle-up",
            "size": 12,
            "color": "green",
            "detail_text": ["go", None, float("nan"), "", "ok"],
        }
    )
    ohlc_df = pd.DataFrame(
        {
            "datetime": idx[:20],
            "name": "Candles",
            "plot_name": "Price",
            "open": np.linspace(100.0, 102.0, 20),
            "high": np.linspace(101.0, 103.0, 20),
            "low": np.linspace(99.0, 101.0, 20),
            "close": np.linspace(100.5, 102.5, 20),
            "detail_text": [None if i % 3 == 0 else f"c{i}" for i in range(20)],
        }
    )

    ind_html = tmp_path / "indicators.html"
    orig_apply = pd.DataFrame.apply

    def forbid_row_apply(self, func, axis=0, *args, **kwargs):
        if axis == 1:
            raise AssertionError("plot_indicators must not call DataFrame.apply(..., axis=1)")
        return orig_apply(self, func, *args, axis=axis, **kwargs)

    with patch.object(pd.DataFrame, "apply", forbid_row_apply):
        plot_indicators(
            plot_file_html=str(ind_html),
            chart_markers_df=markers_df,
            chart_lines_df=lines_df,
            chart_ohlc_df=ohlc_df,
            strategy_name="SpeedTest",
            show_indicators=True,
        )
    assert ind_html.exists()
    assert (tmp_path / "indicators.csv").exists()

    # plot_returns: must still generate valid HTML + CSV while filtering before copying df_final
    strategy_df = pd.DataFrame(
        {
            "portfolio_value": np.linspace(100_000.0, 101_000.0, len(idx)),
            "cash": np.linspace(50_000.0, 51_000.0, len(idx)),
            "return": np.full(len(idx), 0.00005),
            "positions": [[] for _ in range(len(idx))],
        },
        index=idx,
    )
    benchmark_df = pd.DataFrame({"return": np.full(len(idx), 0.00002)}, index=idx)
    trades_df = pd.DataFrame(
        {
            "time": [idx[10], idx[50]],
            "side": ["buy", "sell"],
            "status": ["fill", "fill"],
            "symbol": ["SPY", "SPY"],
            "filled_quantity": [10.0, 10.0],
            "price": [500.0, 505.0],
            "asset.asset_type": ["stock", "stock"],
        }
    )
    ret_html = tmp_path / "trades.html"
    full_copies = {"n": 0}
    orig_copy = pd.DataFrame.copy

    def counting_copy(self, deep=True):
        if len(self) >= len(idx) and "portfolio_value" in self.columns and "side" in self.columns:
            full_copies["n"] += 1
        return orig_copy(self, deep=deep)

    with patch.object(pd.DataFrame, "copy", counting_copy):
        plot_returns(
            strategy_df=strategy_df,
            strategy_name="SpeedTest",
            benchmark_df=benchmark_df,
            benchmark_name="SPY",
            plot_file_html=str(ret_html),
            trades_df=trades_df,
            show_plot=True,
            initial_budget=100_000.0,
        )
    assert ret_html.exists()
    assert full_copies["n"] == 0, f"Expected 0 full-frame copies of merged df_final, got {full_copies['n']}"


# ---------------------------------------------------------------------------
# 8. MarketInputEvidence sliding window avoids per-tick buffer reallocation
# ---------------------------------------------------------------------------


def test_market_input_evidence_sliding_window_compacts_amortized_and_matches_reference():
    start = pd.Timestamp("2026-01-01 00:00", tz="UTC")
    n_total = 1_100
    idx = pd.date_range(start, periods=n_total, freq="1min")
    rng = np.random.default_rng(42)
    close = 100.0 + np.cumsum(rng.normal(0, 0.2, n_total))
    df = pd.DataFrame(
        {
            "open": close,
            "high": close + 0.3,
            "low": close - 0.3,
            "close": close,
            "volume": rng.integers(1, 500, n_total),
        },
        index=idx,
    )
    asset = Asset("ETH", Asset.AssetType.CRYPTO_FUTURE)

    rec = MarketInputEvidence()
    ref = MarketInputEvidence()
    ref.incremental = False
    try:
        from lumibot.backtesting import market_input_evidence as mie

        piece_calls = {"n": 0}
        orig_piece = mie._SeenRows.piece

        def counting_piece(self, k, n):
            piece_calls["n"] += 1
            return orig_piece(self, k, n)

        with patch.object(mie._SeenRows, "piece", counting_piece):
            with rec.deferred_commits(), ref.deferred_commits():
                for offset in range(0, 500, 2):
                    w = df.iloc[offset : offset + 500]
                    rec.record(asset=asset, timestep="minute", when=w.index[-1], frame=w, purpose="history")
                    ref.record(asset=asset, timestep="minute", when=w.index[-1], frame=w, purpose="history")

        assert list(rec.observations) == list(ref.observations)
        assert list(rec.rows.values()) == list(ref.rows.values())
        # Amortized sliding buffer should NOT slice/copy the full backing buffer on every one of the 250 steps
        assert piece_calls["n"] <= 5, f"Expected amortized sliding buffer (<=5 copies), got {piece_calls['n']}"
    finally:
        rec.close()
        ref.close()


# ---------------------------------------------------------------------------
# 9. Review-hardening regressions (IBKR pre-roll timeshift=-1, CCXT empty timestep & us marks,
#    routed dividend retry on transient error, detached trace_stats position dicts)
# ---------------------------------------------------------------------------


def test_ibkr_pre_roll_execution_reads_expand_once_without_refetch_loop():
    """timeshift=-1 reads within 60 minutes before roll must expand coverage once, not refetch every bar."""
    tz = pytz.timezone("America/New_York")
    start = tz.localize(datetime(2025, 1, 2, 9, 30))
    end = tz.localize(datetime(2025, 4, 1, 16, 0))
    ds = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, exchange="CME")
    asset = Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
    roll_dt = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert roll_dt is not None

    requested_ends: list[datetime] = []

    def fake_get_price_data(*, start_dt, end_dt, **_kwargs):
        requested_ends.append(end_dt)
        return _minute_df(
            pd.Timestamp(start_dt).tz_convert("America/New_York").to_pydatetime(),
            pd.Timestamp(end_dt).tz_convert("America/New_York").to_pydatetime() + timedelta(minutes=1),
        )

    with patch("lumibot.tools.ibkr_helper.get_price_data", side_effect=fake_get_price_data) as mocked:
        # Initial mid-run read well before roll clamps to roll_dt.
        ds._update_datetime(tz.localize(datetime(2025, 2, 10, 10, 0)))
        assert ds.get_historical_prices(asset, 5, "minute") is not None
        assert mocked.call_count == 1
        assert pd.Timestamp(requested_ends[0]).tz_convert("UTC") <= pd.Timestamp(roll_dt).tz_convert("UTC")

        # 5 consecutive timeshift=-1 execution reads inside the 60m pre-roll window must trigger
        # exactly ONE expansion to expiration + 1 day, then reuse cache on reads 2..5.
        base_pre_roll = pd.Timestamp(roll_dt).tz_convert("America/New_York") - timedelta(minutes=30)
        for i in range(5):
            ds._update_datetime((base_pre_roll + timedelta(minutes=i)).to_pydatetime())
            bars = ds._pull_source_symbol_bars(asset, 2, timestep="minute", timeshift=-1)
            assert bars is not None
        assert mocked.call_count == 2, f"Expected 1 initial + 1 expansion fetch, got {mocked.call_count}"
        assert pd.Timestamp(requested_ends[1]).tz_convert("America/New_York").date() == date(2025, 3, 22)


def test_ccxt_get_last_price_empty_timestep_uses_default():
    """get_last_price(asset, timestep='') must normalize empty timestep to get_timestep()."""
    from lumibot.data_sources.ccxt_backtesting_data import CcxtBacktestingData

    tz = pytz.timezone("America/New_York")
    idx = pd.date_range("2026-01-01 00:00", periods=5, freq="1min", tz=tz)
    df = pd.DataFrame(
        {"open": [2.0] * 5, "high": [2.6] * 5, "low": [1.9] * 5, "close": [2.5] * 5, "volume": [10.0] * 5},
        index=idx,
    )
    ds = CcxtBacktestingData.__new__(CcxtBacktestingData)
    ds._timestep = "minute"
    ds._datetime = idx[-1].to_pydatetime()
    seen_ts = []

    def fake_pull(asset, length, timestep=None, **_kw):
        seen_ts.append(timestep)
        if not timestep:
            raise ValueError("empty timestep")
        return df.iloc[-length:]

    ds._pull_source_symbol_bars = fake_pull
    price = ds.get_last_price(Asset("BTC", asset_type="crypto"), timestep="")
    assert price == pytest.approx(2.5)
    assert seen_ts == ["minute"]


def test_ccxt_data_store_perpetual_mark_handles_microsecond_index():
    """Prefetched mark frames with datetime64[us, UTC] indices must match nanosecond lookup timestamps."""
    from lumibot.tools.ccxt_data_store import CcxtCacheDB

    store = CcxtCacheDB.__new__(CcxtCacheDB)
    store._mark_prefetch_window = (
        datetime(2026, 1, 1, 0, 0, tzinfo=pytz.UTC),
        datetime(2026, 1, 1, 1, 0, tzinfo=pytz.UTC),
    )
    store.get_market = lambda _asset: {"symbol": "BTC/USDT:USDT"}
    ts = pd.Timestamp("2026-01-01 00:15:00+00:00")
    us_idx = pd.DatetimeIndex([ts]).as_unit("us")
    mark_df = pd.DataFrame(
        {"open": [20.0], "high": [21.0], "low": [19.0], "close": [20.5], "volume": [1.0]},
        index=us_idx,
    )
    store.download_mark_ohlcv = lambda *_a, **_k: mark_df

    mark, exact = store.get_perpetual_mark(Asset("BTC", asset_type="crypto_future"), ts.to_pydatetime())
    assert mark == pytest.approx(20.0)
    assert exact is True


def test_strategy_executor_trace_stats_detaches_cached_position_dicts():
    """Mutating one stats row's serialized positions must not corrupt cached or prior stats rows."""
    from lumibot.strategies.strategy_executor import StrategyExecutor

    spy = Asset("SPY", asset_type="stock")
    pos = Position("Strat", spy, 10)
    rows: list[dict] = []

    class _StubStrat:
        name = "Strat"
        _name = "Strat"
        portfolio_value = 10_000.0
        cash = 5_000.0
        _cash_financing_last_credit_rate_used = None
        _cash_financing_last_debit_rate_used = None
        broker = SimpleNamespace(_filled_positions=SimpleNamespace(revision=1))

        def get_datetime(self):
            return datetime(2026, 1, 1, 10, 0)

        def get_positions(self):
            return [pos]

        def trace_stats(self, context, snapshot_before):
            return {}

        def _append_row(self, row):
            rows.append(row)

    executor = StrategyExecutor.__new__(StrategyExecutor)
    executor.strategy = _StubStrat()
    executor.broker = executor.strategy.broker

    r1 = executor._trace_stats({}, {})
    r2 = executor._trace_stats({}, {})
    r2["positions"][0]["quantity"] = 999.0
    r2["positions"][0]["asset"]["symbol"] = "MUTATED"
    r3 = executor._trace_stats({}, {})

    assert r1["positions"][0]["quantity"] == pytest.approx(10.0)
    assert r1["positions"][0]["asset"]["symbol"] == "SPY"
    assert r3["positions"][0]["quantity"] == pytest.approx(10.0)
    assert r3["positions"][0]["asset"]["symbol"] == "SPY"


def test_routed_dividend_lookup_retries_same_day_after_transient_history_error():
    """When routed get_bars raises on an ex-date, _update_cash_with_dividends must NOT mark
    the symbol checked for the day; a later iteration that succeeds credits the dividend once.
    """
    from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
    from lumibot.strategies._strategy import _Strategy

    spy = Asset("SPY", asset_type="stock")
    usd = Asset("USD", asset_type="forex")
    ts_ex = pytz.timezone("America/New_York").localize(datetime(2026, 6, 19, 10, 0))

    ds = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
    ds._datetime = ts_ex
    ds._provider_spec_for_asset = lambda _a: SimpleNamespace(provider="ibkr")
    ds._backtest_daily_corporate_action_length = lambda: 5

    div_frame = pd.DataFrame(
        {"close": [500.0], "dividend": [1.50]},
        index=pd.DatetimeIndex([pd.Timestamp("2026-06-19 00:00:00", tz="America/New_York")]),
    )
    calls = {"n": 0}
    has_frame = {"ready": False}

    def fake_daily_frame(_asset, quote=None):
        return div_frame if has_frame["ready"] else None

    def fake_get_bars(*_a, **_k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient daily history outage")
        has_frame["ready"] = True

    ds._get_backtest_daily_corporate_action_frame = fake_daily_frame
    ds.get_bars = fake_get_bars

    strat = _Strategy.__new__(_Strategy)
    strat._name = "DivRetryStrat"
    strat._quote_asset = usd
    strat.is_backtesting = True
    strat._dividends_applied_tracker = set()
    strat._dividend_entitlement_date = None
    strat._dividend_entitled_quantity = {}
    import threading

    strat._dividends_checked_today = set()
    strat._executor_instance = SimpleNamespace(lock=threading.Lock())
    cash_pos = Position("DivRetryStrat", usd, 10_000.0)
    stock_pos = Position("DivRetryStrat", spy, 100.0)
    strat.broker = SimpleNamespace(
        data_source=ds,
        get_tracked_positions=lambda _name=None: [cash_pos, stock_pos],
    )
    strat.get_datetime = lambda: ts_ex
    strat.get_positions = lambda include_cash_positions=True: [cash_pos, stock_pos]
    strat._get_cash_position = lambda: cash_pos
    strat._set_cash_position = lambda amt: setattr(cash_pos, "quantity", amt)
    strat.get_yesterday_dividends = lambda assets: ds.get_yesterday_dividends(assets)
    strat._record_backtest_cash_event = lambda **_k: None

    # Iteration 1: get_bars raises -> dividend unverified -> NOT marked checked_today.
    strat._update_cash_with_dividends()
    assert float(cash_pos.quantity) == pytest.approx(10_000.0)
    assert "SPY" not in strat._dividends_checked_today

    # Iteration 2: get_bars succeeds -> dividend $1.50 * 100 = $150 credited once and marked checked.
    strat._update_cash_with_dividends()
    assert float(cash_pos.quantity) == pytest.approx(10_150.0)
    assert "SPY" in strat._dividends_checked_today

    # Iteration 3: already checked -> no extra get_bars calls and no double credit.
    strat._update_cash_with_dividends()
    assert float(cash_pos.quantity) == pytest.approx(10_150.0)
    assert calls["n"] == 2


def test_ibkr_large_negative_timedelta_timeshift_expands_roll_bounded_cache():
    """timeshift=timedelta(hours=-2) at roll_dt - 90m extends past roll_dt and must expand coverage."""
    tz = pytz.timezone("America/New_York")
    start = tz.localize(datetime(2025, 1, 2, 9, 30))
    end = tz.localize(datetime(2025, 4, 1, 16, 0))
    ds = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, exchange="CME")
    asset = Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
    roll_dt = futures_roll.contract_roll_date("NQ", date(2025, 3, 21))
    assert roll_dt is not None

    requested_ends: list[datetime] = []

    def fake_get_price_data(*, start_dt, end_dt, **_kwargs):
        requested_ends.append(end_dt)
        return _minute_df(
            pd.Timestamp(start_dt).tz_convert("America/New_York").to_pydatetime(),
            pd.Timestamp(end_dt).tz_convert("America/New_York").to_pydatetime() + timedelta(minutes=1),
        )

    with patch("lumibot.tools.ibkr_helper.get_price_data", side_effect=fake_get_price_data) as mocked:
        ds._update_datetime(tz.localize(datetime(2025, 2, 10, 10, 0)))
        assert ds.get_historical_prices(asset, 5, "minute") is not None
        assert mocked.call_count == 1
        assert pd.Timestamp(requested_ends[0]).tz_convert("UTC") <= pd.Timestamp(roll_dt).tz_convert("UTC")

        # 90 minutes before roll with a 2-hour forward shift reaches 30m PAST roll_dt -> must expand!
        ds._update_datetime((pd.Timestamp(roll_dt).tz_convert("America/New_York") - timedelta(minutes=90)).to_pydatetime())
        bars = ds._pull_source_symbol_bars(asset, 2, timestep="minute", timeshift=timedelta(hours=-2))
        assert bars is not None
        assert mocked.call_count == 2
        assert pd.Timestamp(requested_ends[1]).tz_convert("America/New_York").date() == date(2025, 3, 22)


def test_stock_split_accounting_error_remains_retryable_same_day():
    """If should_apply_stock_splits_to_positions raises transiently on a split date, the asset
    must NOT be marked checked for the day so a subsequent iteration retries and applies the split.
    """
    import threading
    from lumibot.strategies._strategy import _Strategy

    nvda = Asset("NVDA", asset_type="stock")
    usd = Asset("USD", asset_type="forex")
    ts = pytz.timezone("America/New_York").localize(datetime(2026, 6, 10, 10, 0))
    stock_pos = Position("SplitRetryStrat", nvda, 10)
    cash_pos = Position("SplitRetryStrat", usd, 10_000.0)

    mode_calls = {"n": 0}

    def flaky_should_apply(_asset, quote=None):
        mode_calls["n"] += 1
        if mode_calls["n"] == 1:
            raise RuntimeError("transient accounting mode lookup failure")
        return True

    ds = SimpleNamespace(
        get_yesterday_stock_splits=lambda assets, quote=None: {nvda: 2.0},
        should_apply_stock_splits_to_positions=flaky_should_apply,
    )
    strat = _Strategy.__new__(_Strategy)
    strat._name = "SplitRetryStrat"
    strat._quote_asset = usd
    strat.is_backtesting = True
    strat._executor_instance = SimpleNamespace(lock=threading.Lock())
    strat._stock_splits_applied_tracker = set()
    strat.logger = SimpleNamespace(debug=lambda *a, **k: None, warning=lambda *a, **k: None, info=lambda *a, **k: None)
    strat.broker = SimpleNamespace(
        data_source=ds,
        get_tracked_positions=lambda _name=None: [cash_pos, stock_pos],
        get_active_tracked_orders=lambda strategy=None: [],
        cancel_order=lambda _o: None,
    )
    strat.get_datetime = lambda: ts
    strat._record_backtest_cash_event = lambda **_k: None

    # First call hits accounting-mode error: position stays 10 and NVDA stays unchecked.
    assert strat._update_positions_with_splits() == 0
    assert float(stock_pos.quantity) == pytest.approx(10.0)

    # Second call succeeds: 2:1 split applied cleanly -> 20 shares, and marked checked.
    assert strat._update_positions_with_splits() == 1
    assert float(stock_pos.quantity) == pytest.approx(20.0)
    assert strat._update_positions_with_splits() == 0
    assert float(stock_pos.quantity) == pytest.approx(20.0)
