"""Comprehensive offline unit tests for lumibot.components.vix_helper."""

from __future__ import annotations

import datetime
import sys
import types
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

import lumibot.components.vix_helper as vix_mod
from lumibot.components.vix_helper import VixHelper, _LazyModule, _get_ta_module


def _make_strategy():
    strategy = MagicMock()
    strategy.log_message = MagicMock()
    strategy.add_marker = MagicMock()
    strategy.add_line = MagicMock()
    return strategy


def _make_vix_df(
    start: str = "2025-01-01",
    periods: int = 40,
    base_close: float = 20.0,
    step: float = 0.25,
    tz: str | None = None,
) -> pd.DataFrame:
    dates = pd.date_range(start=start, periods=periods, freq="D", tz=tz)
    closes = [round(base_close + i * step, 4) for i in range(periods)]
    opens = [round(c - 0.5, 4) for c in closes]
    return pd.DataFrame({"Open": opens, "Close": closes}, index=dates)


# ---------------------------------------------------------------------------
# _LazyModule & _get_ta_module
# ---------------------------------------------------------------------------


class TestLazyModuleAndTaLoader:
    def test_lazy_module_load_getattr_setattr_delattr(self, monkeypatch):
        mod_name = "_lumibot_test_lazy_dummy_vix"
        dummy = types.ModuleType(mod_name)
        dummy.alpha = 42
        monkeypatch.setitem(sys.modules, mod_name, dummy)

        lazy = _LazyModule(mod_name)
        assert object.__getattribute__(lazy, "_module") is None

        # First access triggers import and caches module
        assert lazy.alpha == 42
        assert object.__getattribute__(lazy, "_module") is dummy
        # Second access hits cache directly
        assert lazy._load() is dummy

        # __setattr__ writes through to underlying module
        lazy.beta = 99
        assert dummy.beta == 99

        # __delattr__ removes attribute from underlying module
        del lazy.beta
        assert not hasattr(dummy, "beta")

        # __delattr__ for internal slot names deletes slot on proxy itself
        del lazy._module
        with pytest.raises(AttributeError):
            object.__getattribute__(lazy, "_module")

    def test_get_ta_module_patches_missing_nan_and_caches(self, monkeypatch):
        monkeypatch.setattr(vix_mod, "_TA_MODULE", None)

        fake_np = types.SimpleNamespace(nan=float("nan"))
        fake_ta = types.SimpleNamespace(rsi=lambda s, length=14: s)
        imported = []

        def fake_import(name):
            imported.append(name)
            if name == "numpy":
                return fake_np
            if name == "pandas_ta_classic":
                return fake_ta
            raise ImportError(name)

        monkeypatch.setattr(vix_mod, "import_module", fake_import)

        result1 = _get_ta_module()
        assert result1 is fake_ta
        assert hasattr(fake_np, "NaN")
        assert np.isnan(fake_np.NaN)
        assert imported == ["numpy", "pandas_ta_classic"]

        # Second call returns cached module without re-importing
        result2 = _get_ta_module()
        assert result2 is fake_ta
        assert imported == ["numpy", "pandas_ta_classic"]

    def test_get_ta_module_keeps_existing_nan(self, monkeypatch):
        monkeypatch.setattr(vix_mod, "_TA_MODULE", None)
        sentinel_nan = object()
        fake_np = types.SimpleNamespace(nan=float("nan"), NaN=sentinel_nan)
        fake_ta = types.SimpleNamespace(rsi=lambda s, length=14: s)

        def fake_import(name):
            return fake_np if name == "numpy" else fake_ta

        monkeypatch.setattr(vix_mod, "import_module", fake_import)

        assert _get_ta_module() is fake_ta
        assert fake_np.NaN is sentinel_nan


# ---------------------------------------------------------------------------
# Series array caching, datetime conversion, and O(log N) lookups
# ---------------------------------------------------------------------------


class TestSeriesIndexAndLookups:
    def test_ensure_series_arrays_converts_sorts_caches_and_handles_missing_cols(self):
        helper = VixHelper(_make_strategy())
        # Unsorted string index and missing Open column
        df = pd.DataFrame(
            {"Close": [22.0, 18.0, 20.0]},
            index=["2025-01-03", "2025-01-01", "2025-01-02"],
        )

        idx_ns, open_arr, close_arr, idx_tz = helper._ensure_series_arrays("vix", df)
        assert isinstance(df.index, pd.DatetimeIndex)
        assert df.index.is_monotonic_increasing
        assert open_arr is None
        assert list(close_arr) == [18.0, 20.0, 22.0]
        assert idx_tz is None

        # Second call hits cache identically
        idx_ns2, open_arr2, close_arr2, idx_tz2 = helper._ensure_series_arrays("vix", df)
        assert idx_ns2 is idx_ns
        assert close_arr2 is close_arr

        # Different DataFrame with only Open column replaces cache entry
        df_open_only = pd.DataFrame(
            {"Open": [19.0, 21.0]},
            index=pd.date_range("2025-01-01", periods=2, freq="D"),
        )
        _, open_arr3, close_arr3, _ = helper._ensure_series_arrays("vix", df_open_only)
        assert list(open_arr3) == [19.0, 21.0]
        assert close_arr3 is None

    def test_ensure_series_arrays_as_unit_fallback(self, monkeypatch):
        helper = VixHelper(_make_strategy())
        df = _make_vix_df(start="2025-01-01", periods=3, base_close=10.5, step=1.0)

        def _no_as_unit(self, unit):
            raise AttributeError("as_unit unsupported")

        monkeypatch.setattr(pd.DatetimeIndex, "as_unit", _no_as_unit)
        idx_ns, open_arr, close_arr, _ = helper._ensure_series_arrays("compat", df)
        assert len(idx_ns) == 3
        assert list(open_arr) == [10.0, 11.0, 12.0]
        assert list(close_arr) == [10.5, 11.5, 12.5]

    def test_tz_aware_vix_and_vix1d_term_structure_and_stale_cache_refresh(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)

        vix_df = _make_vix_df(start="2025-04-01", periods=10, base_close=20.0, step=0.2, tz="America/New_York")
        vix1d_df = _make_vix_df(start="2025-04-01", periods=10, base_close=16.0, step=0.1, tz="America/New_York")

        def _ticker_factory(symbol):
            t = MagicMock()
            t.history.return_value = vix_df if symbol == "^VIX" else vix1d_df
            return t

        query_dt = datetime.datetime(2025, 4, 6, 10, 0, tzinfo=datetime.timezone.utc)
        with patch("yfinance.Ticker", side_effect=_ticker_factory) as mock_cls:
            vix_val = helper.get_vix_value(query_dt, use_open=False)
            vix1d_val = helper.get_vix_1d_value(query_dt, use_open=False)
            # Contango: longer-dated VIX > VIX1D
            assert vix_val > vix1d_val
            assert mock_cls.call_count == 2

            # Force cache staleness (yesterday) and verify refetch occurs
            helper.last_historical_vix_update = datetime.datetime.now() - datetime.timedelta(days=1)
            vix_refetched = helper.get_vix_value(query_dt, use_open=False)
            assert vix_refetched == pytest.approx(vix_val)
            assert mock_cls.call_count == 3

    def test_datetime_to_index_ns_all_tz_combinations(self):
        ny_tz = pd.Timestamp("2025-01-15", tz="America/New_York").tz
        utc_dt = datetime.datetime(2025, 1, 15, 14, 30, tzinfo=datetime.timezone.utc)
        naive_dt = datetime.datetime(2025, 1, 15, 9, 30)
        aware_ts = pd.Timestamp("2025-01-15 14:30:00", tz="UTC")

        # 1. Fast path: aware stdlib datetime + tz-aware index
        ns_fast = VixHelper._datetime_to_index_ns(utc_dt, ny_tz)
        assert ns_fast == pd.Timestamp(utc_dt).tz_convert(ny_tz).value

        # 2. Naive stdlib datetime + tz-aware index (safe_tz_localize branch)
        ns_naive_to_tz = VixHelper._datetime_to_index_ns(naive_dt, ny_tz)
        assert ns_naive_to_tz == pd.Timestamp("2025-01-15 09:30:00", tz="America/New_York").value

        # 3. Aware pd.Timestamp + tz-aware index (tz_convert branch)
        ns_ts_to_tz = VixHelper._datetime_to_index_ns(aware_ts, ny_tz)
        assert ns_ts_to_tz == ns_fast

        # 4. Aware datetime + tz-naive index (tz_localize(None) branch)
        ns_aware_to_naive = VixHelper._datetime_to_index_ns(utc_dt, None)
        assert ns_aware_to_naive == pd.Timestamp("2025-01-15 14:30:00").value

        # 5. Naive datetime + tz-naive index
        ns_naive_to_naive = VixHelper._datetime_to_index_ns(naive_dt, None)
        assert ns_naive_to_naive == pd.Timestamp("2025-01-15 09:30:00").value

    def test_lookup_series_scalar_and_window_edge_cases(self):
        helper = VixHelper(_make_strategy())
        empty_df = pd.DataFrame(columns=["Open", "Close"], index=pd.DatetimeIndex([]))
        assert helper._lookup_series_scalar("empty", empty_df, datetime.datetime(2025, 1, 10), False) == (None, False)
        assert helper._lookup_series_window("empty", empty_df, datetime.datetime(2025, 1, 10), 5, False) == (None, False)

        df = _make_vix_df(start="2025-01-10", periods=10, base_close=15.0, step=1.0)
        # Before start of series -> pos < 0
        early_dt = datetime.datetime(2025, 1, 5)
        assert helper._lookup_series_scalar("vix", df, early_dt, False) == (None, False)
        assert helper._lookup_series_window("vix", df, early_dt, 5, False) == (None, False)

        # Missing Open column when use_open=True -> arr is None
        df_close_only = df[["Close"]].copy()
        target_dt = datetime.datetime(2025, 1, 15)
        assert helper._lookup_series_scalar("close_only", df_close_only, target_dt, True) == (None, False)
        assert helper._lookup_series_window("close_only", df_close_only, target_dt, 3, True) == (None, False)

        # use_open=False returns previous day's Close (Jan 14 = index 4 -> 15 + 4 = 19.0)
        val_close, ok_close = helper._lookup_series_scalar("vix", df, target_dt, False)
        assert ok_close is True
        assert val_close == 19.0

        # use_open=True returns same day's Open (Jan 15 = index 5 -> 20.0 - 0.5 = 19.5)
        val_open, ok_open = helper._lookup_series_scalar("vix", df, target_dt, True)
        assert ok_open is True
        assert val_open == 19.5

        # Window lookup for 3 calendar days ending Jan 14 (Jan 11..Jan 14 -> 4 values)
        win_vals, ok_win = helper._lookup_series_window("vix", df, target_dt, 3, False)
        assert ok_win is True
        assert win_vals == [16.0, 17.0, 18.0, 19.0]

        win_open, ok_win_open = helper._lookup_series_window("vix", df, target_dt, 2, True)
        assert ok_win_open is True
        assert win_open == [17.5, 18.5, 19.5]


# ---------------------------------------------------------------------------
# VIX data fetch, caching, error paths, checks, percentiles, RSI
# ---------------------------------------------------------------------------


class TestVixMethods:
    def test_get_vix_value_fetch_cache_miss_hit_and_errors(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)

        # None dt returns None immediately
        assert helper.get_vix_value(None) is None

        df = _make_vix_df(start="2025-01-01", periods=10, base_close=18.0, step=0.5)
        mock_ticker = MagicMock()
        mock_ticker.history.return_value = df

        with patch("yfinance.Ticker", return_value=mock_ticker) as mock_cls:
            # Cold fetch -> downloads ^VIX, plots marker, returns previous-day Close
            dt = datetime.datetime(2025, 1, 5)
            val = helper.get_vix_value(dt)
            assert val == pytest.approx(19.5)
            mock_cls.assert_called_once_with("^VIX")
            strategy.add_marker.assert_called_once_with(
                "vix_value", value=val, symbol="square", color="blue"
            )

            # Same-day cached fetch -> no second download
            val_open = helper.get_vix_value(dt, use_open=True)
            assert val_open == pytest.approx(19.5)  # Jan 5 close=20.0, open=19.5
            assert mock_cls.call_count == 1

            # Cached fetch with dt before series -> returns None
            assert helper.get_vix_value(datetime.datetime(2020, 1, 1)) is None

        # Cold fetch where lookup fails (empty DataFrame) -> returns None
        helper_empty = VixHelper(_make_strategy())
        empty_ticker = MagicMock()
        empty_ticker.history.return_value = pd.DataFrame(
            columns=["Open", "Close"], index=pd.DatetimeIndex([])
        )
        with patch("yfinance.Ticker", return_value=empty_ticker):
            assert helper_empty.get_vix_value(datetime.datetime(2025, 1, 5)) is None

        # Exception from yfinance -> logs red error and returns None
        strategy_err = _make_strategy()
        helper_err = VixHelper(strategy_err)
        with patch("yfinance.Ticker", side_effect=RuntimeError("network down")):
            assert helper_err.get_vix_value(datetime.datetime(2025, 1, 5)) is None
        strategy_err.log_message.assert_called()
        assert "ERROR" in strategy_err.log_message.call_args[0][0]

    def test_get_vix_values_fetch_cache_and_errors(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)

        assert helper.get_vix_values(datetime.datetime(2025, 1, 10), None) is None
        assert helper.get_vix_values(None, 10) is None

        df = _make_vix_df(start="2025-01-01", periods=15, base_close=12.0, step=1.0)
        mock_ticker = MagicMock()
        mock_ticker.history.return_value = df

        with patch("yfinance.Ticker", return_value=mock_ticker) as mock_cls:
            vals = helper.get_vix_values(datetime.datetime(2025, 1, 10), window=3)
            assert vals == [17.0, 18.0, 19.0, 20.0]
            mock_cls.assert_called_once_with("^VIX")

            # Warm cache hit
            vals_cached = helper.get_vix_values(datetime.datetime(2025, 1, 10), window=2, use_open=True)
            assert vals_cached == [18.5, 19.5, 20.5]
            assert mock_cls.call_count == 1

            # Warm cache miss (dt before series) -> raises KeyError caught -> returns None
            assert helper.get_vix_values(datetime.datetime(2020, 1, 1), window=5) is None

        # Cold fetch with date before series -> raises KeyError caught -> returns None
        helper_cold_miss = VixHelper(_make_strategy())
        with patch("yfinance.Ticker", return_value=mock_ticker):
            assert helper_cold_miss.get_vix_values(datetime.datetime(2020, 1, 1), window=5) is None

    def test_get_vix_1d_value_fetch_cache_and_errors(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)

        # None dt returns sentinel 1000
        assert helper.get_vix_1d_value(None) == 1000

        df = _make_vix_df(start="2025-02-01", periods=10, base_close=14.0, step=0.5)
        mock_ticker = MagicMock()
        mock_ticker.history.return_value = df

        with patch("yfinance.Ticker", return_value=mock_ticker) as mock_cls:
            dt = datetime.datetime(2025, 2, 5)
            val = helper.get_vix_1d_value(dt)
            assert val == pytest.approx(15.5)
            mock_cls.assert_called_once_with("^VIX1D")
            strategy.add_marker.assert_called_once_with(
                "vix_1d_value", value=val, symbol="square", color="blue"
            )

            # Warm cache hit
            assert helper.get_vix_1d_value(dt, use_open=True) == pytest.approx(15.5)
            assert mock_cls.call_count == 1

            # Warm cache out-of-range -> 1000
            assert helper.get_vix_1d_value(datetime.datetime(2020, 1, 1)) == 1000

        # Cold fetch out-of-range -> 1000
        helper_miss = VixHelper(_make_strategy())
        with patch("yfinance.Ticker", return_value=mock_ticker):
            assert helper_miss.get_vix_1d_value(datetime.datetime(2020, 1, 1)) == 1000

        # Exception -> logs red error and returns 1000
        strategy_err = _make_strategy()
        helper_err = VixHelper(strategy_err)
        with patch("yfinance.Ticker", side_effect=ConnectionError("boom")):
            assert helper_err.get_vix_1d_value(datetime.datetime(2025, 2, 5)) == 1000
        strategy_err.log_message.assert_called()

    def test_check_max_and_min_vix(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)
        dt = datetime.datetime(2025, 1, 10)

        with patch.object(helper, "get_vix_value", return_value=None):
            assert helper.check_max_vix(dt, 25.0) is False
            assert helper.check_min_vix(dt, 10.0) is False
            strategy.add_line.assert_not_called()

        with patch.object(helper, "get_vix_value", return_value=28.0):
            assert helper.check_max_vix(dt, None) is False
            assert helper.check_max_vix(dt, 25.0) is True
            assert helper.check_max_vix(dt, 30.0) is False
            assert helper.check_min_vix(dt, None) is False
            assert helper.check_min_vix(dt, 30.0) is True
            assert helper.check_min_vix(dt, 20.0) is False

        marker_names = [call.args[0] for call in strategy.add_marker.call_args_list]
        assert "vix" in marker_names
        assert "vix_too_high" in marker_names
        assert "vix_too_low" in marker_names

    def test_check_max_and_min_vix_1d(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)
        dt = datetime.datetime(2025, 1, 10)

        with patch.object(helper, "get_vix_1d_value", return_value=18.5):
            assert helper.check_max_vix_1d(dt, None) is False
            assert helper.check_max_vix_1d(dt, 15.0) is True
            assert helper.check_max_vix_1d(dt, 25.0) is False
            assert helper.check_min_vix_1d(dt, None) is False
            assert helper.check_min_vix_1d(dt, 20.0) is True
            assert helper.check_min_vix_1d(dt, 10.0) is False

        marker_names = [call.args[0] for call in strategy.add_marker.call_args_list]
        assert "vix_1d_too_high" in marker_names
        assert "vix_1d_too_low" in marker_names

    def test_vix_percentile_and_check_max_vix_percentile(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)
        dt = datetime.datetime(2025, 1, 20)

        assert helper.get_vix_percentile(None, 20) is None
        assert helper.get_vix_percentile(dt, None) is None

        with patch.object(helper, "get_vix_values", return_value=[]):
            assert helper.get_vix_percentile(dt, 20) is None

        with patch.object(helper, "get_vix_values", return_value=[10.0, 20.0, 30.0]), patch.object(
            helper, "get_vix_value", return_value=None
        ):
            assert helper.get_vix_percentile(dt, 20) is None

        # High percentile (30.0 is top of [10, 20, 30] -> 100.0)
        with patch.object(helper, "get_vix_values", return_value=[10.0, 20.0, 30.0]), patch.object(
            helper, "get_vix_value", return_value=30.0
        ):
            pct = helper.get_vix_percentile(dt, 20)
            assert pct == pytest.approx(100.0)

        # check_max_vix_percentile branches
        assert helper.check_max_vix_percentile(dt, None, 20) is False
        assert helper.check_max_vix_percentile(dt, 80.0, None) is False
        with patch.object(helper, "get_vix_percentile", return_value=None):
            assert helper.check_max_vix_percentile(dt, 80.0, 20) is False
        with patch.object(helper, "get_vix_percentile", return_value=92.5):
            assert helper.check_max_vix_percentile(dt, 80.0, 20) is True
            assert helper.check_max_vix_percentile(dt, 95.0, 20) is False

    def test_vix_rsi_and_check_max_vix_rsi(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)
        dt = datetime.datetime(2025, 2, 20)

        assert helper.get_vix_rsi_value(None, window=14) is None
        with patch.object(helper, "get_vix_values", return_value=None):
            assert helper.get_vix_rsi_value(dt, window=14) is None
        with patch.object(helper, "get_vix_values", return_value=[]):
            assert helper.get_vix_rsi_value(dt, window=14) is None

        # Monotonically rising series -> RSI near 100
        rising = [15.0 + i * 0.5 for i in range(25)]
        with patch.object(helper, "get_vix_values", return_value=rising):
            rsi_val = helper.get_vix_rsi_value(dt, window=14)
            assert rsi_val > 90.0

        # check_max_vix_rsi branches
        assert helper.check_max_vix_rsi(dt, None) is False
        with patch.object(helper, "get_vix_rsi_value", return_value=None):
            assert helper.check_max_vix_rsi(dt, 70.0) is False
        with patch.object(helper, "get_vix_rsi_value", return_value=78.0):
            assert helper.check_max_vix_rsi(dt, 70.0) is True
            assert helper.check_max_vix_rsi(dt, 85.0) is False
        strategy.add_line.assert_called_with("vix_rsi", 78.0)


# ---------------------------------------------------------------------------
# GVZ data fetch, caching, error paths, checks, percentiles, RSI
# ---------------------------------------------------------------------------


class TestGvzMethods:
    def test_get_gvz_value_fetch_cache_and_errors(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)

        assert helper.get_gvz_value(None) == 1000

        df = _make_vix_df(start="2025-03-01", periods=12, base_close=16.0, step=0.5)
        mock_ticker = MagicMock()
        mock_ticker.history.return_value = df

        with patch("yfinance.Ticker", return_value=mock_ticker) as mock_cls:
            dt = datetime.datetime(2025, 3, 5)
            val = helper.get_gvz_value(dt)
            assert val == pytest.approx(17.5)
            mock_cls.assert_called_once_with("^GVZ")
            strategy.add_marker.assert_called_once_with(
                "gvz_value", value=val, symbol="square", color="blue"
            )

            # Warm cache hit
            assert helper.get_gvz_value(dt, use_open=True) == pytest.approx(17.5)
            assert mock_cls.call_count == 1

            # Warm cache out-of-range -> 1000
            assert helper.get_gvz_value(datetime.datetime(2020, 1, 1)) == 1000

        # Cold fetch out-of-range -> 1000
        helper_miss = VixHelper(_make_strategy())
        with patch("yfinance.Ticker", return_value=mock_ticker):
            assert helper_miss.get_gvz_value(datetime.datetime(2020, 1, 1)) == 1000

        # Exception path -> logs red error, prints traceback, returns 1000
        strategy_err = _make_strategy()
        helper_err = VixHelper(strategy_err)
        with patch("yfinance.Ticker", side_effect=RuntimeError("gvz down")), patch(
            "lumibot.components.vix_helper.traceback.print_exc"
        ) as mock_tb:
            assert helper_err.get_gvz_value(datetime.datetime(2025, 3, 5)) == 1000
            mock_tb.assert_called_once()
        strategy_err.log_message.assert_called()

    def test_get_gvz_values_fetch_cache_and_errors(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)

        assert helper.get_gvz_values(datetime.datetime(2025, 3, 10), None) is None
        assert helper.get_gvz_values(None, 5) is None

        df = _make_vix_df(start="2025-03-01", periods=15, base_close=15.0, step=1.0)
        mock_ticker = MagicMock()
        mock_ticker.history.return_value = df

        with patch("yfinance.Ticker", return_value=mock_ticker) as mock_cls:
            vals = helper.get_gvz_values(datetime.datetime(2025, 3, 8), window=2)
            assert vals == [19.0, 20.0, 21.0]
            mock_cls.assert_called_once_with("^GVZ")

            # Warm cache hit
            vals_cached = helper.get_gvz_values(datetime.datetime(2025, 3, 8), window=1, use_open=True)
            assert vals_cached == [20.5, 21.5]
            assert mock_cls.call_count == 1

            # Warm cache miss -> returns None
            assert helper.get_gvz_values(datetime.datetime(2020, 1, 1), window=5) is None

        # Cold fetch out-of-range -> returns None
        helper_cold = VixHelper(_make_strategy())
        with patch("yfinance.Ticker", return_value=mock_ticker):
            assert helper_cold.get_gvz_values(datetime.datetime(2020, 1, 1), window=5) is None

    def test_check_max_and_min_gvz(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)
        dt = datetime.datetime(2025, 3, 10)

        with patch.object(helper, "get_gvz_value", return_value=None):
            assert helper.check_max_gvz(dt, 20.0) is False
            assert helper.check_min_gvz(dt, 10.0) is False
            strategy.add_line.assert_not_called()

        with patch.object(helper, "get_gvz_value", return_value=22.0):
            assert helper.check_max_gvz(dt, None) is False
            assert helper.check_max_gvz(dt, 20.0) is True
            assert helper.check_max_gvz(dt, 25.0) is False
            assert helper.check_min_gvz(dt, None) is False
            assert helper.check_min_gvz(dt, 25.0) is True
            assert helper.check_min_gvz(dt, 15.0) is False

        marker_names = [call.args[0] for call in strategy.add_marker.call_args_list]
        assert "gvz" in marker_names
        assert "gvz_too_high" in marker_names
        assert "gvz_too_low" in marker_names

    def test_gvz_percentile_and_check_max_gvz_percentile(self):
        strategy = _make_strategy()
        helper = VixHelper(strategy)
        dt = datetime.datetime(2025, 3, 15)

        assert helper.get_gvz_percentile(None, 20) is None
        assert helper.get_gvz_percentile(dt, None) is None

        with patch.object(helper, "get_gvz_values", return_value=[]):
            assert helper.get_gvz_percentile(dt, 20) is None

        with patch.object(helper, "get_gvz_values", return_value=[12.0, 16.0, 20.0]), patch.object(
            helper, "get_gvz_value", return_value=None
        ):
            assert helper.get_gvz_percentile(dt, 20) is None

        with patch.object(helper, "get_gvz_values", return_value=[12.0, 16.0, 20.0]), patch.object(
            helper, "get_gvz_value", return_value=20.0
        ):
            pct = helper.get_gvz_percentile(dt, 20)
            assert pct == pytest.approx(100.0)

        assert helper.check_max_gvz_percentile(dt, None, 20) is False
        assert helper.check_max_gvz_percentile(dt, 80.0, None) is False
        with patch.object(helper, "get_gvz_percentile", return_value=None):
            assert helper.check_max_gvz_percentile(dt, 80.0, 20) is False
        with patch.object(helper, "get_gvz_percentile", return_value=90.0):
            assert helper.check_max_gvz_percentile(dt, 80.0, 20) is True
            assert helper.check_max_gvz_percentile(dt, 95.0, 20) is False

    def test_get_gvz_rsi_value(self):
        helper = VixHelper(_make_strategy())
        dt = datetime.datetime(2025, 3, 20)

        assert helper.get_gvz_rsi_value(None, window=14) is None
        with patch.object(helper, "get_gvz_values", return_value=None):
            assert helper.get_gvz_rsi_value(dt, window=14) is None
        with patch.object(helper, "get_gvz_values", return_value=[]):
            assert helper.get_gvz_rsi_value(dt, window=14) is None

        # Oscillating GVZ series produces finite RSI in [0, 100]
        series = [18.0 + (i % 4) * 0.6 - (i % 3) * 0.4 for i in range(25)]
        with patch.object(helper, "get_gvz_values", return_value=series):
            rsi = helper.get_gvz_rsi_value(dt, window=14)
            assert 0.0 <= rsi <= 100.0
