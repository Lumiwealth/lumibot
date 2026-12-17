"""Regression tests for DST fall-back (AmbiguousTimeError) and spring-forward (NonExistentTimeError).

Covers 24/7 crypto/perpetual/futures/forex/index timestamps crossing:
- Fall-back repeated hour: 2026-11-01 01:00..01:59 America/New_York
- Spring-forward skipped hour: 2026-03-08 02:00..02:59 America/New_York
"""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
import pytz

from lumibot.backtesting import AlpacaBacktesting, BacktestingBroker, PandasDataBacktesting
from lumibot.backtesting.routed_backtesting import _align_timestamp_to_index_tz
from lumibot.entities import Asset, Bars, Data, Order
from lumibot.strategies import Strategy
from lumibot.tools.helpers import safe_tz_floor, safe_tz_localize

NY_TZ = pytz.timezone("America/New_York")


def _make_minimal_broker(sim_dt, timestep="minute", source_name="PANDAS"):
    data_source = MagicMock()
    data_source._timestep = timestep
    data_source.SOURCE = source_name
    data_source.tzinfo = NY_TZ
    data_source.get_datetime.return_value = sim_dt
    data_source.is_backtesting = True
    broker = BacktestingBroker.__new__(BacktestingBroker)
    broker.data_source = data_source
    broker._datetime = sim_dt
    broker._sessions_built = True
    broker._daily_sessions = {}
    return broker


class TestBacktestingBrokerDstTransitions:
    @pytest.mark.parametrize(
        "naive_dt",
        [
            datetime(2026, 11, 1, 1, 30),  # fall-back ambiguous
            datetime(2026, 3, 8, 2, 30),  # spring-forward nonexistent
        ],
    )
    def test_bar_matches_now_and_bars_match_now_handle_dst(self, naive_dt):
        aware_edt = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True)
        aware_est = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=False)

        # Case 1: naive sim clock vs aware bar timestamp
        broker_naive = _make_minimal_broker(naive_dt)
        assert isinstance(broker_naive._bar_matches_now(aware_edt), bool)
        idx = pd.DatetimeIndex([aware_edt, aware_est])
        mask = broker_naive._bars_match_now(idx)
        assert len(mask) == 2

        # Case 2: aware EDT and aware EST clocks vs aware bar timestamps
        # (pandas Timestamp.floor("min") raises AmbiguousTimeError here unless handled safely)
        broker_edt = _make_minimal_broker(aware_edt)
        assert broker_edt._bar_matches_now(aware_edt) is True
        assert broker_edt._bar_matches_now(aware_est) is False
        assert broker_edt._bars_match_now(idx).tolist() == [True, False]

        broker_est = _make_minimal_broker(aware_est)
        assert broker_est._bar_matches_now(aware_edt) is False
        assert broker_est._bar_matches_now(aware_est) is True
        assert broker_est._bars_match_now(idx).tolist() == [False, True]

    def test_execution_bar_matches_datetime_across_dst(self):
        aware_edt = NY_TZ.localize(datetime(2026, 11, 1, 1, 30, 15), is_dst=True)
        aware_est = NY_TZ.localize(datetime(2026, 11, 1, 1, 30, 15), is_dst=False)
        naive_ambig = datetime(2026, 11, 1, 1, 30, 0)
        naive_nonexist = datetime(2026, 3, 8, 2, 30, 0)

        broker = _make_minimal_broker(aware_edt)
        assert broker._execution_bar_matches_datetime(aware_edt, aware_edt, "minute") is True
        assert broker._execution_bar_matches_datetime(aware_est, aware_est, "minute") is True
        assert broker._execution_bar_matches_datetime(aware_edt, aware_est, "minute") is False
        assert broker._execution_bar_matches_datetime(aware_edt, aware_edt, "hour") is True
        assert broker._execution_bar_matches_datetime(aware_edt, aware_est, "hour") is False
        # Naive vs aware at ambiguous & nonexistent local wall times
        assert broker._execution_bar_matches_datetime(naive_ambig, aware_edt, "minute") is True
        assert isinstance(broker._execution_bar_matches_datetime(naive_nonexist, aware_edt, "minute"), bool)

    def test_recent_real_bars_and_option_helpers_on_dst_fallback(self):
        aware_edt = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True)
        aware_est = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=False)
        naive_ambig = datetime(2026, 11, 1, 1, 30)
        naive_nonexist = datetime(2026, 3, 8, 2, 30)

        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

        # Continuous naive index crossing fall-back
        naive_index = pd.DatetimeIndex(
            [
                "2026-11-01 00:59:00",
                "2026-11-01 01:00:00",
                "2026-11-01 01:30:00",
                "2026-11-01 01:00:00",
                "2026-11-01 01:30:00",
            ]
        )
        raw_df = pd.DataFrame(
            {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 10.0},
            index=naive_index,
        )

        for sim_dt in (aware_edt, aware_est, naive_ambig, naive_nonexist):
            broker = _make_minimal_broker(sim_dt)
            broker.data_source.get_historical_prices.return_value = SimpleNamespace(df=raw_df)
            frame, ok = broker._read_recent_real_bars(asset, quote, 5, "minute")
            assert ok is True
            assert frame is None or isinstance(frame, pd.DataFrame)
            if sim_dt == aware_edt:
                # EDT 01:30 must NOT include the EST 01:00 or EST 01:30 bars (no look-ahead!)
                assert frame is not None and len(frame) == 3
            elif sim_dt == aware_est:
                # EST 01:30 includes all 5 bars
                assert frame is not None and len(frame) == 5

        # Option helpers on naive ambiguous / nonexistent timestamps
        opt = Asset(
            "SPY",
            asset_type=Asset.AssetType.OPTION,
            expiration=datetime(2026, 11, 20).date(),
            strike=500,
            right="CALL",
        )
        broker = _make_minimal_broker(naive_ambig)
        assert broker._option_years_to_expiry(opt, naive_ambig) is not None
        assert broker._option_years_to_expiry(opt, naive_nonexist) is not None
        assert broker._option_years_to_expiry(opt, aware_edt) is not None
        assert broker._option_years_to_expiry(opt, aware_est) is not None

        # _last_loaded_trade_before_now during DST fall-back
        aware_idx = pd.DatetimeIndex(
            [
                NY_TZ.localize(datetime(2026, 11, 1, 1, 28), is_dst=True),
                NY_TZ.localize(datetime(2026, 11, 1, 1, 29), is_dst=True),
                NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True),
            ]
        )
        opt_df = pd.DataFrame({"close": [2.0, 2.1, 2.2], "volume": [5, 5, 5]}, index=aware_idx)
        trade = broker._last_loaded_trade_before_now(SimpleNamespace(df=opt_df), pd.Timestamp(aware_edt))
        assert trade is not None
        assert trade[1] == pytest.approx(2.1)

    def test_fabrication_guard_and_ibkr_next_bar_localize_on_naive_dst(self):
        """Naive clock at 2026-11-01 01:30 or 2026-03-08 02:30 must not raise AmbiguousTimeError."""
        for naive_dt in (datetime(2026, 11, 1, 1, 30), datetime(2026, 3, 8, 2, 30)):
            broker = _make_minimal_broker(naive_dt, source_name="INTERACTIVEBROKERSREST")
            # Direct check on _timestamps_same_date and _coerce_timestamps_for_execution_check
            aware_ref = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True)
            assert isinstance(broker._timestamps_same_date(pd.Timestamp(naive_dt), pd.Timestamp(aware_ref)), bool)
            bar_ts, sim_ts = broker._coerce_timestamps_for_execution_check(naive_dt, aware_ref)
            assert bar_ts is not None and sim_ts is not None


class TestAlpacaBacktestingDstTransitions:
    def _make_stub_alpaca(self):
        src = AlpacaBacktesting.__new__(AlpacaBacktesting)
        src.tzinfo = NY_TZ
        src._timestep = "minute"
        src.market = "24/7"
        src._data_store = {}
        src._data_datetime_start = NY_TZ.localize(datetime(2026, 3, 1, 0, 0))
        src._data_datetime_end = NY_TZ.localize(datetime(2026, 11, 5, 23, 59))
        src._trading_days = pd.DataFrame()
        return src

    def test_bars_to_frame_and_finish_option_frame_handle_naive_dst_timestamps(self, tmp_path, monkeypatch):
        import lumibot.backtesting.alpaca_backtesting as alpaca_mod

        monkeypatch.setattr(alpaca_mod, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
        src = self._make_stub_alpaca()

        # Single naive ambiguous timestamp (where ambiguous="infer" fails) AND nonexistent timestamp
        for ts_list in (
            [datetime(2026, 11, 1, 1, 30)],
            [datetime(2026, 3, 8, 2, 30)],
            [
                datetime(2026, 11, 1, 0, 30),
                datetime(2026, 11, 1, 1, 0),
                datetime(2026, 11, 1, 1, 30),
                datetime(2026, 11, 1, 1, 0),
                datetime(2026, 11, 1, 1, 30),
                datetime(2026, 11, 1, 2, 0),
            ],
        ):
            raw = pd.DataFrame(
                {
                    "timestamp": ts_list,
                    "open": [10.0] * len(ts_list),
                    "high": [11.0] * len(ts_list),
                    "low": [9.0] * len(ts_list),
                    "close": [10.5] * len(ts_list),
                    "volume": [100.0] * len(ts_list),
                }
            )
            # _bars_to_frame (line 3160)
            bars_obj = SimpleNamespace(df=raw.set_index("timestamp"))
            out_bars = src._bars_to_frame(bars_obj)
            assert out_bars["timestamp"].dt.tz is not None
            assert len(out_bars) == len(ts_list)

            # _finish_option_frame (line 2918)
            out_opt = src._finish_option_frame(
                key="TEST_OPT",
                df=raw.copy(),
                tzinfo=NY_TZ,
                data_datetime_start=src._data_datetime_start,
                data_datetime_end=src._data_datetime_end,
                write_csv=False,
            )
            assert out_opt.index.tz is not None
            assert len(out_opt) == len(ts_list)

            # _finish_window_frame (line 2632) with native multi-minute timestep
            out_win = src._finish_window_frame(
                key="TEST_WIN",
                df=raw.copy(),
                timestep="5minute",
                tzinfo=NY_TZ,
                data_datetime_start=src._data_datetime_start,
                data_datetime_end=src._data_datetime_end,
            )
            assert out_win.index.tz is not None
            assert len(out_win) == len(ts_list)

    def test_alpaca_option_last_price_during_dst_fallback(self):
        """get_last_price for options at 2026-11-01 01:30 EDT/EST must not crash on .floor('min')."""
        src = self._make_stub_alpaca()
        aware_edt = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True)
        aware_est = NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=False)
        opt = Asset(
            "SPY",
            asset_type=Asset.AssetType.OPTION,
            expiration=datetime(2026, 11, 20).date(),
            strike=500,
            right="CALL",
        )

        df = pd.DataFrame(
            {"open": [1.5, 1.8], "high": [1.6, 1.9], "low": [1.4, 1.7], "close": [1.55, 1.85], "volume": [10, 10]},
            index=pd.DatetimeIndex([aware_edt, aware_est]),
        )
        src._datetime = aware_edt
        src._get_option_historical_prices = lambda *a, **kw: Bars(df.iloc[:1], "ALPACA", opt)
        src._get_option_bars_frame = lambda *a, **kw: None
        assert src._get_option_last_price(opt, None) == pytest.approx(1.5)

        src._datetime = aware_est
        src._get_option_historical_prices = lambda *a, **kw: Bars(df, "ALPACA", opt)
        assert src._get_option_last_price(opt, None) == pytest.approx(1.8)


class TestRoutedAndDataDstTransitions:
    def test_routed_align_timestamp_to_index_tz_across_dst(self):
        aware_ref = pd.Timestamp(NY_TZ.localize(datetime(2026, 11, 1, 1, 30), is_dst=True))
        aligned_ambig = _align_timestamp_to_index_tz(datetime(2026, 11, 1, 1, 30), aware_ref)
        assert aligned_ambig.tzinfo is not None
        assert pd.Timestamp(aligned_ambig).tz_convert("UTC") == pd.Timestamp("2026-11-01 05:30:00+00:00")
        aligned_nonexist = _align_timestamp_to_index_tz(datetime(2026, 3, 8, 2, 30), aware_ref)
        assert aligned_nonexist.tzinfo is not None
        assert pd.Timestamp(aligned_nonexist).tz_convert("UTC") == pd.Timestamp("2026-03-08 07:00:00+00:00")

    def test_safe_tz_localize_python_datetime_matches_pandas_nonexistent_policy_and_zoneinfo(self):
        from zoneinfo import ZoneInfo

        gap_naive = datetime(2026, 3, 8, 2, 30)
        # Default nonexistent="shift_forward" must match pd.Timestamp -> 03:00 EDT (07:00 UTC)
        for tz_obj in (NY_TZ, ZoneInfo("America/New_York")):
            py_loc = safe_tz_localize(gap_naive, tz_obj)
            pd_loc = safe_tz_localize(pd.Timestamp(gap_naive), tz_obj)
            assert isinstance(py_loc, datetime) and not isinstance(py_loc, pd.Timestamp)
            assert pd.Timestamp(py_loc).tz_convert("UTC") == pd.Timestamp("2026-03-08 07:00:00+00:00")
            assert pd.Timestamp(py_loc).tz_convert("UTC") == pd_loc.tz_convert("UTC")
            # Caller-supplied nonexistent="raise" must raise for Python datetime too
            with pytest.raises((pytz.NonExistentTimeError, ValueError)):
                safe_tz_localize(gap_naive, tz_obj, nonexistent="raise")
        # Aware inputs keep exact instant conversion
        aware_utc = datetime(2026, 3, 8, 6, 45, tzinfo=pytz.UTC)
        converted = safe_tz_localize(aware_utc, NY_TZ)
        assert pd.Timestamp(converted).tz_convert("UTC") == pd.Timestamp("2026-03-08 06:45:00+00:00")

    def test_safe_tz_floor_preserves_local_wall_clock_for_subhour_offsets_and_nondividing_steps(self):
        # UTC+05:30 (Asia/Kolkata): 10:10 local must floor to 10:00 local (NOT 09:30 via UTC!)
        kolkata = pytz.timezone("Asia/Kolkata")
        ts_k = pd.Timestamp(kolkata.localize(datetime(2026, 6, 1, 10, 10)))
        idx_k = pd.DatetimeIndex([ts_k])
        scalar_k = safe_tz_floor(ts_k, "1h")
        vector_k = safe_tz_floor(idx_k, "1h")
        assert scalar_k.hour == 10 and scalar_k.minute == 0
        assert vector_k[0] == scalar_k

        # Multi-minute step that does not divide the offset (40min on America/New_York):
        ts_ny = pd.Timestamp(NY_TZ.localize(datetime(2026, 6, 1, 10, 10)))
        idx_ny = pd.DatetimeIndex([ts_ny])
        assert safe_tz_floor(idx_ny, "40min")[0] == safe_tz_floor(ts_ny, "40min")

    def test_end_to_end_24_7_crypto_backtest_crosses_dst_fallback_and_spring_forward(self):
        """Full 24/7 backtest crossing 2026-11-01 01:30 EDT/EST and 2026-03-08 02:30 without crashing."""

        class _DstCrossStrategy(Strategy):
            def initialize(self):
                self.sleeptime = "15M"
                self.set_market("24/7")
                self.seen_times = []
                self.placed = False

            def on_trading_iteration(self):
                now = self.get_datetime()
                self.seen_times.append(now)
                asset = self.parameters["asset"]
                quote = self.parameters["quote"]
                price = self.get_last_price(asset, quote=quote)
                assert price is not None and price > 0
                if not self.placed:
                    order = self.create_order(asset, 0.1, Order.OrderSide.BUY, quote=quote)
                    self.submit_order(order)
                    self.placed = True

        asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        quote = Asset("USD", asset_type=Asset.AssetType.FOREX)

        for kind, utc_start, utc_end in [
            ("fallback", "2026-11-01 04:00:00+00:00", "2026-11-01 08:00:00+00:00"),
            ("spring_forward", "2026-03-08 06:00:00+00:00", "2026-03-08 09:00:00+00:00"),
        ]:
            idx_utc = pd.date_range(utc_start, utc_end, freq="1min", tz="UTC")
            idx_ny = idx_utc.tz_convert(NY_TZ)
            n = len(idx_ny)
            prices = np.linspace(50000.0, 50500.0, n)
            df = pd.DataFrame(
                {
                    "open": prices,
                    "high": prices + 10.0,
                    "low": prices - 10.0,
                    "close": prices + 1.0,
                    "volume": np.full(n, 100.0),
                },
                index=idx_ny,
            )
            pandas_data = {(asset, quote): Data(asset, df, timestep="minute", quote=quote)}
            start_dt = idx_ny[15].to_pydatetime()
            end_dt = idx_ny[-15].to_pydatetime()

            results, strat = _DstCrossStrategy.run_backtest(
                PandasDataBacktesting,
                start_dt,
                end_dt,
                pandas_data=pandas_data,
                quote_asset=quote,
                parameters={"asset": asset, "quote": quote},
                show_plot=False,
                show_tearsheet=False,
                save_tearsheet=False,
                show_indicators=False,
                save_logfile=False,
                show_progress_bar=False,
                quiet_logs=True,
                benchmark_asset=None,
            )
            assert strat is not None
            assert len(strat.seen_times) >= 8
            seen_utc = [pd.Timestamp(t).tz_convert("UTC") for t in strat.seen_times]
            if kind == "fallback":
                # Must visit BOTH occurrences of 2026-11-01 01:30 (EDT = 05:30Z, EST = 06:30Z)
                assert pd.Timestamp("2026-11-01 05:30:00+00:00") in seen_utc
                assert pd.Timestamp("2026-11-01 06:30:00+00:00") in seen_utc
            else:
                # Spring-forward: 01:45 EST (06:45Z) advances 15 elapsed minutes directly to 03:00 EDT (07:00Z)
                t_before = pd.Timestamp("2026-03-08 06:45:00+00:00")
                t_after = pd.Timestamp("2026-03-08 07:00:00+00:00")
                assert t_before in seen_utc and t_after in seen_utc
                idx_before = seen_utc.index(t_before)
                assert seen_utc[idx_before + 1] == t_after
                assert strat.seen_times[idx_before].hour == 1 and strat.seen_times[idx_before].minute == 45
                assert strat.seen_times[idx_before + 1].hour == 3 and strat.seen_times[idx_before + 1].minute == 0
            # Verify order actually filled across the DST transition window
            pos = strat.get_position(asset)
            assert pos is not None and float(pos.quantity) == pytest.approx(0.1)
