"""
Tests for the `Data` entity pricing semantics.

Contract:
- `Data.get_last_price()` is trade/bar based only (open/close from bars).
- It must NEVER fall back to bid/ask midpoint (quote/mark pricing is accessed via `get_quote()`
  / `get_price_snapshot()`).
"""

from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytz
import pytest

from lumibot.entities import Asset
from lumibot.entities.data import Data


class TestDataGetLastPriceTradeOnly:
    def _create_data_with_prices(
        self,
        asset: Asset,
        close_prices,
        open_prices=None,
        bid_prices=None,
        ask_prices=None,
        timestep: str = "day",
    ) -> Data:
        if open_prices is None:
            open_prices = close_prices

        n = len(close_prices)
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2024, 1, 1, 9, 30))
        dates = [base_dt + timedelta(days=i) for i in range(n)]

        df_data = {
            "datetime": dates,
            "open": open_prices,
            "high": [
                max(o, c) if o is not None and c is not None else (o or c)
                for o, c in zip(open_prices, close_prices)
            ],
            "low": [
                min(o, c) if o is not None and c is not None else (o or c)
                for o, c in zip(open_prices, close_prices)
            ],
            "close": close_prices,
            "volume": [1000] * n,
        }

        if bid_prices is not None:
            df_data["bid"] = bid_prices
        if ask_prices is not None:
            df_data["ask"] = ask_prices

        df = pd.DataFrame(df_data).set_index("datetime")
        return Data(asset, df, timestep=timestep)

    def test_day_bars_returns_close(self):
        asset = Asset("SPY")
        close_prices = [100.0, 101.0, 102.0]
        data = self._create_data_with_prices(asset, close_prices)

        tz = pytz.timezone("America/New_York")
        dt = tz.localize(datetime(2024, 1, 3, 9, 30))
        assert data.get_last_price(dt) == 102.0

    def test_intraday_returns_open_before_bar_completion(self):
        asset = Asset("SPY")
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2024, 1, 2, 9, 30))
        df = (
            pd.DataFrame(
                {
                    "datetime": [base_dt, base_dt + timedelta(minutes=1)],
                    "open": [100.0, 200.0],
                    "high": [110.0, 210.0],
                    "low": [90.0, 190.0],
                    "close": [110.0, 210.0],
                    "volume": [1000, 1000],
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute")
        dt = base_dt + timedelta(minutes=1)
        assert data.get_last_price(dt) == 200.0

    def test_returns_none_when_close_missing_even_with_bid_ask(self):
        asset = Asset(
            "SPY",
            asset_type="option",
            expiration=datetime(2024, 2, 1).date(),
            strike=400,
            right="CALL",
        )

        close_prices = [None, None, None]
        bid_prices = [10.0, 11.0, 12.0]
        ask_prices = [11.0, 12.0, 13.0]
        data = self._create_data_with_prices(
            asset,
            close_prices,
            open_prices=[None, None, None],
            bid_prices=bid_prices,
            ask_prices=ask_prices,
        )

        tz = pytz.timezone("America/New_York")
        dt = tz.localize(datetime(2024, 1, 3, 9, 30))
        assert data.get_last_price(dt) is None

    def test_returns_none_when_close_nan_even_with_bid_ask(self):
        asset = Asset(
            "SPY",
            asset_type="option",
            expiration=datetime(2024, 2, 1).date(),
            strike=400,
            right="CALL",
        )

        close_prices = [np.nan, np.nan, np.nan]
        bid_prices = [10.0, 11.0, 12.0]
        ask_prices = [11.0, 12.0, 13.0]
        data = self._create_data_with_prices(
            asset,
            close_prices,
            open_prices=[np.nan, np.nan, np.nan],
            bid_prices=bid_prices,
            ask_prices=ask_prices,
        )

        tz = pytz.timezone("America/New_York")
        dt = tz.localize(datetime(2024, 1, 3, 9, 30))
        assert data.get_last_price(dt) is None

    def test_prefers_close_over_bid_ask(self):
        asset = Asset(
            "SPY",
            asset_type="option",
            expiration=datetime(2024, 2, 1).date(),
            strike=400,
            right="CALL",
        )

        close_prices = [5.0, 5.0, 5.0]
        bid_prices = [10.0, 11.0, 12.0]
        ask_prices = [11.0, 12.0, 13.0]
        data = self._create_data_with_prices(
            asset,
            close_prices,
            bid_prices=bid_prices,
            ask_prices=ask_prices,
        )

        tz = pytz.timezone("America/New_York")
        dt = tz.localize(datetime(2024, 1, 3, 9, 30))
        assert data.get_last_price(dt) == 5.0

    def test_strict_intraday_rejects_stale_bar_inside_sparse_frame(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        stale_dt = tz.localize(datetime(2026, 3, 23, 23, 58))
        future_dt = tz.localize(datetime(2026, 4, 20, 0, 0))
        request_dt = tz.localize(datetime(2026, 4, 15, 0, 0))
        df = (
            pd.DataFrame(
                {
                    "datetime": [stale_dt, future_dt],
                    "open": [70511.75, 73830.25],
                    "high": [70521.50, 73847.50],
                    "low": [70505.75, 73771.75],
                    "close": [70511.75, 73835.75],
                    "volume": [0.01964, 0.577128],
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=Asset("USD", asset_type=Asset.AssetType.FOREX))
        data.strict_end_check = True

        with pytest.raises(ValueError, match="resolved to stale .*data refresh required"):
            data.get_last_price(request_dt)

    def test_strict_intraday_allows_recent_bar_within_tolerance(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        bar_dt = tz.localize(datetime(2026, 4, 15, 0, 0))
        request_dt = bar_dt + timedelta(minutes=2)
        future_dt = bar_dt + timedelta(minutes=5)
        df = (
            pd.DataFrame(
                {
                    "datetime": [bar_dt, future_dt],
                    "open": [70500.0, 70520.0],
                    "high": [70525.0, 70535.0],
                    "low": [70490.0, 70510.0],
                    "close": [70511.75, 70530.0],
                    "volume": [1.0, 1.0],
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=Asset("USD", asset_type=Asset.AssetType.FOREX))
        data.strict_end_check = True

        # The recent bar is accepted (not treated as stale), which is what this test protects.
        # 4.6.2: bars are stamped at their start, and this two-row series has 5-minute spacing, so
        # the 00:00 bar is forming until 00:05 and its close (70511.75) is still the future at
        # 00:02. The price known at 00:02 is its open.
        assert data.get_last_price(request_dt) == 70500.0

    def test_strict_crypto_snapshot_allows_short_coinbase_edge_gap(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        quote = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        bar_dt = tz.localize(datetime(2026, 6, 22, 5, 19))
        request_dt = bar_dt + timedelta(minutes=6)
        future_dt = request_dt + timedelta(minutes=10)
        df = (
            pd.DataFrame(
                {
                    "datetime": [bar_dt, future_dt],
                    "open": [64400.0, 64500.0],
                    "high": [64450.0, 64550.0],
                    "low": [64350.0, 64450.0],
                    "close": [64425.0, 64525.0],
                    "volume": [1.0, 1.0],
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=quote)
        data.strict_end_check = True

        # The recent bar is accepted (not treated as stale), which is what this test protects.
        # Because this two-row series has no declared bar duration and only one bar exists by
        # 05:25 (next print 05:35), closure of the 05:19 bar is not causally knowable yet, so
        # the snapshot withholds its future close and exposes its known open (64400.0).
        snapshot = data.get_price_snapshot(request_dt)
        assert snapshot["open"] == 64400.0
        assert snapshot["close"] == 64400.0

        # When the feed declares a native 1-minute bar duration, the 05:19 bar is closed at 05:25.
        data._native_timestep_quantity = 1
        data._native_timestep_unit = "minute"
        assert data.get_price_snapshot(request_dt)["close"] == 64425.0

    def test_strict_intraday_allows_multi_minute_history_at_bucket_boundary(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        quote = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2026, 6, 23, 23, 0))
        dates = [base_dt + timedelta(minutes=i) for i in range(14)]
        df = (
            pd.DataFrame(
                {
                    "datetime": dates,
                    "open": [100.0 + i for i in range(14)],
                    "high": [101.0 + i for i in range(14)],
                    "low": [99.0 + i for i in range(14)],
                    "close": [100.5 + i for i in range(14)],
                    "volume": [1.0] * 14,
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=quote)
        data.strict_end_check = True

        bars = data.get_bars(base_dt + timedelta(minutes=15), length=3, timestep="5m")

        assert bars is not None
        assert list(bars.index) == [base_dt, base_dt + timedelta(minutes=5)]
        assert bars.iloc[-1]["close"] == 109.5
        assert base_dt + timedelta(minutes=10) not in bars.index

    def test_strict_intraday_allows_multi_minute_history_with_coinbase_aggregate_edge_gap(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        quote = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2026, 6, 22, 5, 0))
        dates = [base_dt + timedelta(minutes=i) for i in range(11)]
        df = (
            pd.DataFrame(
                {
                    "datetime": dates,
                    "open": [100.0 + i for i in range(11)],
                    "high": [101.0 + i for i in range(11)],
                    "low": [99.0 + i for i in range(11)],
                    "close": [100.5 + i for i in range(11)],
                    "volume": [1.0] * 11,
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=quote)
        data.strict_end_check = True

        bars = data.get_bars(base_dt + timedelta(minutes=25), length=3, timestep="5m")

        assert bars is not None
        assert not bars.empty
        assert bars.index.max() <= base_dt + timedelta(minutes=5)
        assert base_dt + timedelta(minutes=10) not in bars.index

    def test_strict_intraday_rejects_multi_minute_history_past_bucket_tolerance(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        quote = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2026, 6, 23, 23, 0))
        dates = [base_dt + timedelta(minutes=i) for i in range(14)]
        df = (
            pd.DataFrame(
                {
                    "datetime": dates,
                    "open": [100.0 + i for i in range(14)],
                    "high": [101.0 + i for i in range(14)],
                    "low": [99.0 + i for i in range(14)],
                    "close": [100.5 + i for i in range(14)],
                    "volume": [1.0] * 14,
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=quote)
        data.strict_end_check = True

        with pytest.raises(ValueError, match="after the available data's end"):
            data.get_bars(base_dt + timedelta(minutes=35), length=3, timestep="5m")

    def test_large_tz_aware_repair_avoids_retained_iter_index_dict_and_preserves_lookup(self):
        asset = Asset("MEM")
        index = pd.date_range("2024-01-01", periods=50_001, freq="min", tz="America/New_York")
        df = pd.DataFrame(
            {
                "open": range(len(index)),
                "high": range(len(index)),
                "low": range(len(index)),
                "close": range(len(index)),
                "volume": 1,
            },
            index=index,
        )
        data = Data(asset, df, timestep="minute")

        data.repair_times_and_fill(index)

        assert data.iter_index_dict == {}
        assert "_iter_index_override" not in data.__dict__
        assert data.get_iter_count(index[-1].to_pydatetime()) == len(index) - 1
        assert data.get_iter_count(index[123].to_pydatetime() + timedelta(seconds=30)) == 123
        assert data.iter_index.loc[index[123]] == 123

    def test_get_bars_resample_ignores_non_ohlcv_columns(self):
        asset = Asset("SPY")
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2026, 6, 23, 9, 30))
        dates = [base_dt + timedelta(minutes=i) for i in range(12)]
        df = (
            pd.DataFrame(
                {
                    "datetime": dates,
                    "open": [100.0 + i for i in range(12)],
                    "high": [101.0 + i for i in range(12)],
                    "low": [99.0 + i for i in range(12)],
                    "close": [100.5 + i for i in range(12)],
                    "volume": [10.0] * 12,
                    "bid": [100.25 + i for i in range(12)],
                    "ask": [100.75 + i for i in range(12)],
                    "last_trade_time": dates,
                }
            )
            .set_index("datetime")
        )
        data = Data(asset, df, timestep="minute")
        expected_data = Data(asset, df[["open", "high", "low", "close", "volume"]].copy(), timestep="minute")

        bars = data.get_bars(base_dt + timedelta(minutes=11), length=2, timestep="5m")
        expected = expected_data.get_bars(base_dt + timedelta(minutes=11), length=2, timestep="5m")

        assert bars is not None
        assert expected is not None
        assert list(bars.columns) == ["open", "high", "low", "close", "volume"]
        pd.testing.assert_frame_equal(bars, expected)

    def test_get_bars_between_dates_minute_matches_legacy_dataline_frame(self):
        asset = Asset("SPY")
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2026, 6, 23, 9, 30))
        dates = [base_dt + timedelta(minutes=i) for i in range(20)]
        df = (
            pd.DataFrame(
                {
                    "datetime": dates,
                    "open": [100.0 + i for i in range(20)],
                    "high": [101.0 + i for i in range(20)],
                    "low": [99.0 + i for i in range(20)],
                    "close": [100.5 + i for i in range(20)],
                    "volume": [10.0] * 20,
                    "bid": [100.25 + i for i in range(20)],
                    "ask": [100.75 + i for i in range(20)],
                    "last_trade_time": dates,
                }
            )
            .set_index("datetime")
        )
        data = Data(asset, df, timestep="minute")
        start_date = base_dt + timedelta(minutes=3)
        end_date = base_dt + timedelta(minutes=15)

        legacy = pd.DataFrame(
            data._get_bars_between_dates_dict(start_date=start_date, end_date=end_date, timestep="minute")
        ).set_index("datetime")
        result = data.get_bars_between_dates(timestep="minute", start_date=start_date, end_date=end_date)

        pd.testing.assert_frame_equal(result, legacy)

    def test_get_bars_between_dates_resample_matches_legacy_dataline_frame(self):
        asset = Asset("SPY")
        tz = pytz.timezone("America/New_York")
        base_dt = tz.localize(datetime(2026, 6, 23, 9, 30))
        dates = [base_dt + timedelta(minutes=i) for i in range(30)]
        df = (
            pd.DataFrame(
                {
                    "datetime": dates,
                    "open": [100.0 + i for i in range(30)],
                    "high": [101.0 + i for i in range(30)],
                    "low": [99.0 + i for i in range(30)],
                    "close": [100.5 + i for i in range(30)],
                    "volume": [10.0] * 30,
                    "bid": [100.25 + i for i in range(30)],
                    "ask": [100.75 + i for i in range(30)],
                    "last_trade_time": dates,
                }
            )
            .set_index("datetime")
        )
        data = Data(asset, df, timestep="minute")
        start_date = base_dt + timedelta(minutes=3)
        end_date = base_dt + timedelta(minutes=24)

        legacy = pd.DataFrame(
            data._get_bars_between_dates_dict(start_date=start_date, end_date=end_date, timestep="minute")
        ).set_index("datetime")
        expected = (
            legacy.resample("5min")
            .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
            .dropna()
        )
        result = data.get_bars_between_dates(timestep="5m", start_date=start_date, end_date=end_date)

        pd.testing.assert_frame_equal(result, expected)

    def test_get_quote_includes_source_bar_provenance(self):
        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        tz = pytz.timezone("America/New_York")
        bar_dt = tz.localize(datetime(2026, 4, 15, 0, 0))
        request_dt = bar_dt + timedelta(minutes=2)
        df = (
            pd.DataFrame(
                {
                    "datetime": [bar_dt],
                    "open": [70500.0],
                    "high": [70525.0],
                    "low": [70490.0],
                    "close": [70511.75],
                    "volume": [1.0],
                    "bid": [70510.75],
                    "ask": [70512.75],
                }
            )
            .set_index("datetime")
        )

        data = Data(asset, df, timestep="minute", quote=Asset("USD", asset_type=Asset.AssetType.FOREX))

        quote = data.get_quote(request_dt)

        assert quote["bid"] == 70510.75
        assert quote["ask"] == 70512.75
        assert quote["bar_timestamp"] == bar_dt
        assert quote["bar_timestep"] == "minute"


def _sub_cent_quote_data(kind: str):
    """SHIB/USD minute bars with real quotes around $0.0000123 (closed bars at the asked time)."""
    tz = pytz.timezone("America/New_York")
    idx = pd.DatetimeIndex([tz.localize(datetime(2026, 9, 15, 10, m)) for m in range(3)], name="datetime")
    frame = pd.DataFrame(
        {
            "open": [0.00001230, 0.00001232, 0.00001234],
            "high": [0.00001236, 0.00001238, 0.00001240],
            "low": [0.00001229, 0.00001231, 0.00001233],
            "close": [0.00001233, 0.00001235, 0.00001237],
            "volume": [1e9, 1e9, 1e9],
            "bid": [0.00001232, 0.00001234, 0.00001236],
            "ask": [0.00001234, 0.00001236, 0.00001238],
        },
        index=idx,
    )
    asset = Asset("SHIB", asset_type=Asset.AssetType.CRYPTO)
    quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    if kind == "pandas":
        return Data(asset, frame, timestep="minute", quote=quote), tz
    import polars as pl

    from lumibot.entities.data_polars import DataPolars

    return DataPolars(asset=asset, df=pl.from_pandas(frame.reset_index()), timestep="minute", quote=quote), tz


@pytest.mark.parametrize("kind", ["pandas", "polars"])
def test_quote_keeps_sub_cent_crypto_prices(kind):
    """Data.get_quote / DataPolars.get_quote rounded open/high/low/close/bid/ask to 2 decimals, so a
    SHIB quote of 0.00001236 became 0.0 (and PandasData then dropped it as non-positive)."""
    data, tz = _sub_cent_quote_data(kind)
    quote = data.get_quote(tz.localize(datetime(2026, 9, 15, 10, 3)))  # the 10:02 bar has closed
    assert quote["bid"] == 0.00001236
    assert quote["ask"] == 0.00001238
    assert quote["close"] == 0.00001237
    assert quote["open"] == 0.00001234


def test_stock_quote_values_are_unchanged_by_keeping_precision():
    """Two-decimal stock prices come back exactly as before."""
    tz = pytz.timezone("America/New_York")
    idx = pd.DatetimeIndex([tz.localize(datetime(2026, 9, 15, 10, 0)), tz.localize(datetime(2026, 9, 15, 10, 1))])
    frame = pd.DataFrame({"open": [650.12, 650.2], "high": [650.5, 650.4], "low": [650.0, 650.1],
                          "close": [650.33, 650.25], "volume": [100.0, 120.0], "bid": [650.32, 650.24],
                          "ask": [650.34, 650.26]}, index=idx)
    data = Data(Asset("SPY"), frame, timestep="minute")
    quote = data.get_quote(tz.localize(datetime(2026, 9, 15, 10, 2)))
    assert (quote["open"], quote["close"], quote["bid"], quote["ask"]) == (650.2, 650.25, 650.24, 650.26)


def test_appended_provider_rows_keep_their_own_observation_times():
    index = pd.date_range("2026-10-22 09:30", periods=3, freq="min", tz="America/New_York")
    def frame(instant, price):
        return pd.DataFrame({column: [price] for column in ("open", "high", "low", "close")},
                            index=pd.DatetimeIndex([instant]))
    first = Data(Asset("SYN"), frame(index[0], 100.), timestep="minute")
    first.repair_times_and_fill(index[:2])
    refreshed = Data(Asset("SYN"), pd.concat([first.df, frame(index[2], 120.)]), timestep="minute")
    refreshed.repair_times_and_fill(index)
    assert refreshed.df.loc[index[1], "bar_is_observed"] == False
    assert refreshed.df.loc[index[1], "bar_timestamp"] == index[0]
    quote = refreshed.get_quote(index[2])
    assert quote["bar_is_observed"] == True
    assert quote["bar_timestamp"] == index[2]
    assert refreshed.get_last_price(index[2]) == 120.
