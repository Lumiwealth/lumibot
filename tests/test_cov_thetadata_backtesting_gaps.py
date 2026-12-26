"""Offline unit tests closing coverage gaps in lumibot/backtesting/thetadata_backtesting_pandas.py."""

from __future__ import annotations

import logging
import subprocess
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
import pytz

from lumibot.backtesting import thetadata_backtesting_pandas as tbp
from lumibot.backtesting.thetadata_backtesting_pandas import (
    ThetaDataBacktestingPandas,
    _asset_type_token,
    _parity_log,
)
from lumibot.entities import Asset, Data, Quote
from lumibot.tools import thetadata_helper


NY_TZ = pytz.timezone("America/New_York")


def _make_ds(
    monkeypatch,
    start: datetime = datetime(2025, 1, 2),
    end: datetime = datetime(2025, 1, 31),
    current_dt: datetime | None = None,
    use_quote_data: bool = True,
    timestep: str = "minute",
) -> ThetaDataBacktestingPandas:
    """Create a deterministic offline ThetaDataBacktestingPandas instance."""
    monkeypatch.setenv("DATADOWNLOADER_BASE_URL", "http://127.0.0.1:8080")
    monkeypatch.setattr(thetadata_helper, "reset_theta_terminal_tracking", lambda: None)
    monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.set_queue_client_id", lambda _cid: None)

    ds = ThetaDataBacktestingPandas(
        datetime_start=start,
        datetime_end=end,
        username="test_user",
        password="test_pass",
        use_quote_data=use_quote_data,
    )
    ds._timestep = timestep
    if current_dt is None:
        current_dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
    ds._datetime = current_dt
    return ds


def _ohlc_df(timestamps, close_base=100.0, with_quotes=False, with_missing=False):
    idx = pd.DatetimeIndex(timestamps, name="datetime")
    n = len(idx)
    data = {
        "open": [close_base + i for i in range(n)],
        "high": [close_base + i + 1.0 for i in range(n)],
        "low": [close_base + i - 1.0 for i in range(n)],
        "close": [close_base + i + 0.5 for i in range(n)],
        "volume": [1000 + i * 10 for i in range(n)],
    }
    if with_quotes:
        data["bid"] = [close_base + i + 0.4 for i in range(n)]
        data["ask"] = [close_base + i + 0.6 for i in range(n)]
        data["bid_size"] = [10 for _ in range(n)]
        data["ask_size"] = [12 for _ in range(n)]
        data["last_bid_time"] = idx
        data["last_ask_time"] = idx
    if with_missing:
        data["missing"] = [False for _ in range(n)]
    return pd.DataFrame(data, index=idx)


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch, tmp_path):
    monkeypatch.setattr(thetadata_helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.delenv("THETADATA_OPTION_MTM_OHLC_FALLBACK", raising=False)
    monkeypatch.setattr(
        "lumibot.tools.data_downloader_queue_client.queue_request",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("offline unit test: unmocked queue_request")),
    )
    yield


# ==============================================================================
# 1. Module helpers, __init__, process killing, timezone & metadata helpers
# ==============================================================================


class TestHelpersInitAndMetadata:
    def test_parity_log_asset_type_token_and_is_order_execution_read(self, caplog):
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            _parity_log("parity check %s", "ok")
        assert any("parity check ok" in r.message for r in caplog.records)

        assert _asset_type_token(Asset("SPY", asset_type="stock")) == "stock"
        assert _asset_type_token((Asset("SPX", asset_type="index"), Asset("USD", "forex"))) == "index"
        fake_enum = SimpleNamespace(asset_type=SimpleNamespace(value="AssetType.OPTION"))
        assert _asset_type_token(fake_enum) == "option"

        assert ThetaDataBacktestingPandas._is_order_execution_read(None) is False
        assert ThetaDataBacktestingPandas._is_order_execution_read(True) is False
        assert ThetaDataBacktestingPandas._is_order_execution_read(0) is True
        assert ThetaDataBacktestingPandas._is_order_execution_read(-1.0) is True
        assert ThetaDataBacktestingPandas._is_order_execution_read(2) is False
        assert ThetaDataBacktestingPandas._is_order_execution_read(timedelta(seconds=0)) is True
        assert ThetaDataBacktestingPandas._is_order_execution_read(timedelta(minutes=5)) is False
        assert ThetaDataBacktestingPandas._is_order_execution_read("not-a-delta") is False

    def test_init_without_downloader_kills_local_and_warns_missing_creds(self, monkeypatch):
        monkeypatch.delenv("DATADOWNLOADER_BASE_URL", raising=False)
        monkeypatch.setattr(tbp, "THETADATA_CONFIG", {})
        monkeypatch.setattr("lumibot.tools.data_downloader_queue_client.set_queue_client_id", lambda _cid: None)
        monkeypatch.setattr(thetadata_helper, "reset_theta_terminal_tracking", lambda: None)

        run_calls = []

        def fake_run(cmd, **kwargs):
            run_calls.append(cmd)
            if cmd[0] == "pgrep":
                return SimpleNamespace(stdout="111\n222\n")
            return SimpleNamespace(stdout="")

        monkeypatch.setattr(subprocess, "run", fake_run)
        ds = ThetaDataBacktestingPandas(datetime_start=datetime(2025, 1, 2), datetime_end=datetime(2025, 1, 10))
        assert ["kill", "-9", "111"] in run_calls
        assert ["kill", "-9", "222"] in run_calls

        # kill_processes_by_name empty pids & exception handling
        monkeypatch.setattr(subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=""))
        ds.kill_processes_by_name("ThetaTerminal.jar")
        monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(OSError("pgrep fail")))
        ds.kill_processes_by_name("ThetaTerminal.jar")

    def test_compute_prefetch_complete_all_branches(self):
        t0 = NY_TZ.localize(datetime(2025, 1, 2, 9, 30))
        t1 = NY_TZ.localize(datetime(2025, 1, 10, 16, 0))
        fn = ThetaDataBacktestingPandas._compute_prefetch_complete

        assert fn({"negative_cache": True}, requested_start=t0, effective_start_buffer=timedelta(0), end_requirement=t1, ts_unit="day", requested_length=10) is True
        assert fn({"tail_missing_permanent": True}, requested_start=t0, effective_start_buffer=timedelta(0), end_requirement=t1, ts_unit="day", requested_length=10) is True
        assert fn({"data_rows": "bad"}, requested_start=t0, effective_start_buffer=timedelta(0), end_requirement=t1, ts_unit="day", requested_length=1) is False
        assert fn({"data_start": pd.Timestamp(t0), "data_end": pd.Timestamp(t1), "data_rows": 5}, requested_start=t0, effective_start_buffer=timedelta(days=1), end_requirement=t1, ts_unit="day", requested_length=5) is True
        assert fn({"data_start": pd.Timestamp(t0), "data_end": pd.Timestamp(t1), "data_rows": 5}, requested_start=t0, effective_start_buffer=timedelta(days=1), end_requirement=t1, ts_unit="minute", requested_length=5) is True
        # Bad start/end types hit exception branches
        assert fn({"data_start": "bad", "data_end": "bad", "data_rows": 5}, requested_start=t0, effective_start_buffer=timedelta(days=1), end_requirement=t1, ts_unit="minute", requested_length=1) is False

    def test_normalize_tz_option_expiry_and_record_metadata(self, monkeypatch, caplog):
        ds = _make_ds(monkeypatch)
        assert ds._normalize_default_timezone(None) is None
        assert ds._normalize_default_timezone(pd.Timestamp("2025-01-02 10:00:00", tz="UTC")) is not None

        # Non-pytz tzinfo (AttributeError on localize)
        ds.tzinfo = timezone.utc
        norm = ds._normalize_default_timezone(datetime(2025, 1, 2, 10, 0))
        assert norm.tzinfo is not None

        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        assert ds._option_expiration_end(Asset("SPY")) is None
        assert ds._option_expiration_end(opt) is not None

        # _record_metadata with empty frame, datetime column, index column, missing/negative_cache/empty_fetch_until
        ds.tzinfo = NY_TZ
        key = (opt, Asset("USD", "forex"), "day")
        ds._record_metadata(key, pd.DataFrame(), "day", opt)
        assert ds._dataset_metadata[key]["empty_fetch"] is True

        # Frame with "datetime" column and timezone.utc tz on day
        df_col = pd.DataFrame({
            "datetime": [datetime(2025, 1, 2, 21, 0, tzinfo=timezone.utc)],
            "open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5],
        })
        ds._record_metadata(key, df_col, "day", opt, has_quotes=False)
        assert ds._dataset_metadata[key]["has_ohlc"] is True

        # Frame with "index" column and all missing rows before expiration -> empty_fetch_until
        df_idx_col = pd.DataFrame({
            "index": [pd.Timestamp("2025-01-05 21:00:00+00:00")],
            "open": [float("nan")], "high": [float("nan")], "low": [float("nan")], "close": [float("nan")],
            "missing": [True],
        })
        ds._dataset_metadata.pop(key, None)
        ds._record_metadata(key, df_idx_col, "day", opt)
        assert ds._dataset_metadata[key]["empty_fetch"] is True
        assert "empty_fetch_until" in ds._dataset_metadata[key]

        # Frame all missing THROUGH expiration -> negative_cache=True
        df_exp_missing = pd.DataFrame(
            {"open": [float("nan")], "high": [float("nan")], "low": [float("nan")], "close": [float("nan")], "missing": [True]},
            index=pd.DatetimeIndex(["2025-01-17 21:00:00+00:00"]),
        )
        ds._dataset_metadata.pop(key, None)
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            ds._record_metadata(key, df_exp_missing, "day", opt)
        assert ds._dataset_metadata[key]["negative_cache"] is True

        # _frame_has_ohlc_columns edge cases
        assert ds._frame_has_ohlc_columns(None) is False
        assert ds._frame_has_ohlc_columns(pd.DataFrame({"open": [1.0]})) is False
        # Float with NaN last row, valid first row
        df_nan_last = pd.DataFrame({"open": [1.0, float("nan")], "high": [1.0, float("nan")], "low": [1.0, float("nan")], "close": [1.0, float("nan")]})
        assert ds._frame_has_ohlc_columns(df_nan_last) is True
        # Int columns
        df_int = pd.DataFrame({"open": [1], "high": [2], "low": [1], "close": [2]})
        assert ds._frame_has_ohlc_columns(df_int) is True
        # Object columns with numeric strings vs all bad strings
        df_obj_ok = pd.DataFrame({"open": ["1.5"], "high": ["2.5"], "low": ["1.0"], "close": ["2.0"]})
        assert ds._frame_has_ohlc_columns(df_obj_ok) is True
        df_obj_bad = pd.DataFrame({"open": ["bad"], "high": ["bad"], "low": ["bad"], "close": ["bad"]})
        assert ds._frame_has_ohlc_columns(df_obj_bad) is False
        assert ds._frame_has_quote_columns(pd.DataFrame()) is False

    def test_finalize_day_frame_and_load_sidecar_metadata(self, monkeypatch, caplog):
        ds = _make_ds(monkeypatch)
        cur = NY_TZ.localize(datetime(2025, 1, 15, 9, 30))

        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds._finalize_day_frame(None, cur, 5, None, asset=Asset("SPY")) is None
            assert ds._finalize_day_frame(pd.DataFrame(), cur, 5, None, asset=Asset("SPY")).empty

            # Frame with "datetime" column, naive timestamps, gaps across weekend -> triggers supplemental concat
            dates = ["2025-01-02", "2025-01-03", "2025-01-06", "2025-01-07", "2025-01-08", "2025-01-09", "2025-01-10", "2025-01-13", "2025-01-14"]
            df_in = pd.DataFrame({
                "datetime": dates,
                "open": [100.0 + i for i in range(len(dates))],
                "high": [101.0 + i for i in range(len(dates))],
                "low": [99.0 + i for i in range(len(dates))],
                "close": [100.5 + i for i in range(len(dates))],
                "volume": [1000] * len(dates),
            })
            out = ds._finalize_day_frame(df_in, cur, 5, None, asset=Asset("SPY"))
            assert len(out) == 5

            # With timedelta timeshift
            out_td = ds._finalize_day_frame(df_in, cur, 3, timedelta(days=2), asset=Asset("SPY"))
            assert len(out_td) == 3

            # With int timeshift (normal and exceeding length)
            out_int = ds._finalize_day_frame(df_in, cur, 3, 2, asset=Asset("SPY"))
            assert len(out_int) == 3
            out_int_big = ds._finalize_day_frame(df_in, cur, 3, 50, asset=Asset("SPY"))
            assert out_int_big.empty

            # Frame without OHLC value columns (value_columns == [])
            df_no_ohlc = pd.DataFrame(
                {"custom": [1, 2, 3]},
                index=pd.DatetimeIndex(["2025-01-12", "2025-01-13", "2025-01-14"], tz="UTC"),
            )
            out_no_ohlc = ds._finalize_day_frame(df_no_ohlc, cur, 3, None, asset=Asset("SPY"))
            assert len(out_no_ohlc) == 3

        # _load_sidecar_metadata: missing, day, minute
        stock = Asset("SPY")
        key_d = (stock, Asset("USD", "forex"), "day")
        monkeypatch.setattr(thetadata_helper, "_load_cache_sidecar", lambda _p: None)
        assert ds._load_sidecar_metadata(key_d, stock, "day") is None

        monkeypatch.setattr(
            thetadata_helper,
            "_load_cache_sidecar",
            lambda _p: {"min": "2025-01-02T21:00:00+00:00", "max": "2025-01-10T21:00:00+00:00", "rows": 7, "placeholders": 1},
        )
        meta_d = ds._load_sidecar_metadata(key_d, stock, "day")
        assert meta_d["rows"] == 7 and meta_d["sidecar_loaded"] is True

        key_m = (stock, Asset("USD", "forex"), "minute")
        meta_m = ds._load_sidecar_metadata(key_m, stock, "minute")
        assert meta_m["rows"] == 7


# ==============================================================================
# 2. _update_pandas_data comprehensive branch coverage
# ==============================================================================


class TestUpdatePandasData:
    def test_guards_weekend_negative_cache_and_ndx_proxy(self, monkeypatch):
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 10), current_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 30)))

        # Weekend expiration skipped
        wknd_opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 18), strike=500, right="CALL")  # Saturday
        assert ds._update_pandas_data(wknd_opt, None, 5, "minute") is None

        # Negative option cache skipped
        neg_opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500, right="CALL")
        ds._negative_option_cache.add(neg_opt)
        assert ds._update_pandas_data((neg_opt, Asset("USD", "forex")), None, 5, "minute") is None

        # NDX index proxy via QQQ with scaling (both OHLC and quote)
        ndx = Asset("NDX", asset_type="index")
        fetched_assets = []

        def fake_get_price_data(asset, start, end, timespan="minute", datastyle="ohlc", **kwargs):
            fetched_assets.append((asset.symbol, asset.asset_type, datastyle))
            ts = [
                pd.Timestamp("2025-01-02 15:00:00+00:00"),
                pd.Timestamp("2025-01-03 15:00:00+00:00"),
                pd.Timestamp("2025-01-06 15:00:00+00:00"),
                pd.Timestamp("2025-01-10 21:00:00+00:00"),
            ]
            df = _ohlc_df(ts, close_base=500.0, with_quotes=(datastyle == "quote"))
            df["dividend"] = 0.5
            df["stock_splits"] = 2.0
            return df

        monkeypatch.setattr(thetadata_helper, "get_price_data", fake_get_price_data)
        ds._update_pandas_data(ndx, None, 2, "day", require_quote_data=False, require_ohlc_data=True)
        assert fetched_assets[0][:2] == ("QQQ", "stock")
        key = (ndx, Asset("USD", "forex"), "day")
        assert ds.pandas_data[key].df["close"].iloc[0] == pytest.approx(500.5 * 41.0)
        assert ds.pandas_data[key].df["volume"].iloc[0] == 0.0
        assert ds.pandas_data[key].df["dividend"].iloc[0] == 0.0

        # Intraday NDX index proxy with quote fetch + weekend end clamp
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 5, 12, 0))  # Sunday
        ds._update_pandas_data(ndx, None, 2, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 5, 12, 0)), require_quote_data=True, require_ohlc_data=True)
        assert any(dt_style == "quote" for _, _, dt_style in fetched_assets)

    def test_concurrent_ohlc_quote_merge_ffill_segments_and_dup_cols(self, monkeypatch):
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 6), current_dt=NY_TZ.localize(datetime(2025, 1, 6, 15, 0)))
        stock = Asset("AAPL", asset_type="stock")

        # Include a >120 min gap (Friday -> Monday) so segment-wise ffill runs!
        ts_ohlc = [
            pd.Timestamp("2025-01-03 20:58:00+00:00"),
            pd.Timestamp("2025-01-03 20:59:00+00:00"),
            pd.Timestamp("2025-01-06 14:30:00+00:00"),
            pd.Timestamp("2025-01-06 14:31:00+00:00"),
            pd.Timestamp("2025-01-06 14:35:00+00:00"),
        ]
        df_ohlc = _ohlc_df(ts_ohlc, close_base=200.0)
        # Quote only has values at bar 0 and bar 3 (leaving bar 1 to ffill within Fri segment, and bar 2 NaN across session gap!)
        df_quote = pd.DataFrame(
            {
                "bid": [200.4, 202.4],
                "ask": [200.6, 202.6],
                "bid_size": [5, 8],
                "ask_size": [6, 9],
                "last_bid_time": [ts_ohlc[0], ts_ohlc[3]],
                "last_ask_time": [ts_ohlc[0], ts_ohlc[3]],
                "close": [200.5, 202.5],  # overlapping column dropped cleanly
            },
            index=pd.DatetimeIndex([ts_ohlc[0], ts_ohlc[3]], name="datetime"),
        )

        def fake_get_price_data(asset, start, end, timespan="minute", datastyle="ohlc", **kwargs):
            return df_ohlc.copy() if datastyle == "ohlc" else df_quote.copy()

        monkeypatch.setattr(thetadata_helper, "get_price_data", fake_get_price_data)
        ds._update_pandas_data(stock, None, 5, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 15, 0)), require_quote_data=True, require_ohlc_data=True)
        key = (stock, Asset("USD", "forex"), "minute")
        merged = ds.pandas_data[key].df
        # Bar 1 (Fri 20:59) should be ffilled from bar 0; bar 2 (Mon 14:30 across weekend gap) must remain NaN!
        assert merged.loc[ts_ohlc[1], "bid"] == pytest.approx(200.4)
        assert pd.isna(merged.loc[ts_ohlc[2], "bid"])
        assert merged.loc[ts_ohlc[4], "bid"] == pytest.approx(202.4)

        # Also test _combine_duplicate_columns directly
        dup_df = pd.DataFrame([[np.nan, 10.0, 1.0], [5.0, 20.0, 2.0]], columns=["bid", "bid", "x"])
        dedup = ThetaDataBacktestingPandas._combine_duplicate_columns(dup_df, ["bid", "missing_col"])
        assert list(dedup["bid"]) == [10.0, 5.0]

    def test_fast_reuse_option_mismatch_empty_ttl_and_stale_refresh(self, monkeypatch):
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 10), current_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0)))
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        quote_usd = Asset("USD", "forex")
        key = (opt, quote_usd, "minute")

        # Seed existing option data covering the window -> fast reuse returns None without calling helper
        ts = [
            pd.Timestamp("2025-01-02 14:30:00+00:00"),
            pd.Timestamp("2025-01-06 21:00:00+00:00"),
        ]
        df_opt = _ohlc_df(ts, close_base=5.0, with_quotes=True)
        data_obj = Data(opt, df_opt, timestep="minute", quote=quote_usd)
        ds.pandas_data[key] = data_obj
        ds._data_store[key] = data_obj
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should fast-reuse")))
        assert ds._update_pandas_data(opt, quote_usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0)), require_quote_data=True) is None

        # Empty fetch TTL skip for option
        opt2 = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=550.0, right="CALL")
        key2 = (opt2, quote_usd, "day")
        df_ph = pd.DataFrame(
            {"open": [float("nan")], "high": [float("nan")], "low": [float("nan")], "close": [float("nan")], "missing": [True]},
            index=pd.DatetimeIndex(["2025-01-03 21:00:00+00:00"], name="datetime"),
        )
        d2 = Data(opt2, df_ph, timestep="day", quote=quote_usd)
        ds.pandas_data[key2] = d2
        ds._data_store[key2] = d2
        ds._dataset_metadata[key2] = {
            "timestep": "day",
            "start": NY_TZ.localize(datetime(2025, 1, 3, 0, 0)),
            "end": NY_TZ.localize(datetime(2025, 1, 3, 23, 59)),
            "rows": 1,
            "empty_fetch": True,
            "negative_cache": False,
            "empty_fetch_until": NY_TZ.localize(datetime(2025, 1, 12, 0, 0)),
            "has_ohlc": False,
            "has_quotes": False,
        }
        assert ds._update_pandas_data(opt2, quote_usd, 5, "day", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0))) is None

        # Option negative_cache with prefetch_complete skips refetch
        ds._dataset_metadata[key2]["negative_cache"] = True
        ds._dataset_metadata[key2]["prefetch_complete"] = True
        assert ds._update_pandas_data(opt2, quote_usd, 5, "day", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0))) is None

        # Quote-only fetch failures & empty quote return None gracefully
        opt3 = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=520.0, right="PUT")
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("quote boom")))
        assert ds._update_pandas_data(opt3, quote_usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0)), require_quote_data=True, require_ohlc_data=False) is None

        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: pd.DataFrame())
        assert ds._update_pandas_data(opt3, quote_usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0)), require_quote_data=True, require_ohlc_data=False) is None

        # Empty OHLC for non-expired stock raises ValueError; for expired option returns None
        with pytest.raises(ValueError, match="No OHLC data returned"):
            ds._update_pandas_data(Asset("MSFT"), quote_usd, 5, "day", require_quote_data=False, require_ohlc_data=True)

        expired_opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 3), strike=500.0, right="CALL")
        assert ds._update_pandas_data(expired_opt, quote_usd, 1, "day", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 10, 0))) is None

    def test_coverage_checks_gaps_tail_placeholders_and_disk_reload(self, monkeypatch):
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 20), current_dt=NY_TZ.localize(datetime(2025, 1, 15, 10, 0)))
        quote_usd = Asset("USD", "forex")

        # 1) Stock with >3 days coverage gap raises ValueError
        short_df = _ohlc_df([pd.Timestamp("2025-01-02 21:00:00+00:00"), pd.Timestamp("2025-01-03 21:00:00+00:00")])
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: short_df.copy())
        monkeypatch.setattr(thetadata_helper, "load_cache", lambda *a, **k: None)
        with pytest.raises(ValueError, match=r"\[THETA\]\[COVERAGE\]\[GAP\]"):
            ds._update_pandas_data(Asset("AAPL"), quote_usd, 2, "day")

        # 2) Option with >3 days coverage gap + tail placeholder warns and continues
        opt = Asset("AAPL", asset_type="option", expiration=date(2025, 2, 21), strike=200.0, right="CALL")
        opt_gap_df = _ohlc_df([pd.Timestamp("2025-01-02 21:00:00+00:00"), pd.Timestamp("2025-01-03 21:00:00+00:00")], with_missing=True)
        opt_gap_df.loc[opt_gap_df.index[-1], "missing"] = True
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: opt_gap_df.copy())
        ds._update_pandas_data(opt, quote_usd, 1, "day", start_dt=NY_TZ.localize(datetime(2025, 1, 15, 10, 0)), require_quote_data=True)
        assert ds._dataset_metadata[(opt, quote_usd, "day")].get("quotes_missing_permanent") is True

        # 3) Index with tail placeholder (before end_requirement so not marked tail_missing_permanent yet) clamps datetime_end
        idx_asset = Asset("SPX", asset_type="index")
        idx_df = pd.DataFrame(
            {
                "open": [5900.0, float("nan")],
                "high": [5910.0, float("nan")],
                "low": [5890.0, float("nan")],
                "close": [5905.0, float("nan")],
                "volume": [0, 0],
                "missing": [False, True],
            },
            index=pd.DatetimeIndex(["2025-01-16 21:00:00+00:00", "2025-01-17 21:00:00+00:00"], name="datetime"),
        )
        # Disk reload path returns the same full frame
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: idx_df.copy())
        monkeypatch.setattr(thetadata_helper, "load_cache", lambda *a, **k: idx_df.copy())
        ds._update_pandas_data(idx_asset, quote_usd, 2, "day")
        assert ds._dataset_metadata[(idx_asset, quote_usd, "day")].get("tail_missing_permanent") is True

        # 4) Stock ending with tail placeholder (not permanent) raises ValueError
        ds2 = _make_ds(monkeypatch, start=datetime(2025, 1, 15), end=datetime(2025, 1, 20), current_dt=NY_TZ.localize(datetime(2025, 1, 17, 10, 0)))
        stk_tail_ph = pd.DataFrame(
            {
                "open": [100.0, float("nan")],
                "high": [101.0, float("nan")],
                "low": [99.0, float("nan")],
                "close": [100.5, float("nan")],
                "volume": [1000, 0],
                "missing": [False, True],
            },
            index=pd.DatetimeIndex(["2025-01-15 21:00:00+00:00", "2025-01-16 21:00:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: stk_tail_ph.copy())
        monkeypatch.setattr(thetadata_helper, "load_cache", lambda *a, **k: None)
        with pytest.raises(ValueError, match=r"\[THETA\]\[COVERAGE\]\[TAIL_PLACEHOLDER\]"):
            ds2._update_pandas_data(Asset("IBM"), quote_usd, 2, "day")

        # 5) Merging new quote-only frame into existing OHLC Data preserves OHLC via combine_first
        ds3 = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 6), current_dt=NY_TZ.localize(datetime(2025, 1, 6, 15, 0)))
        nvda = Asset("NVDA")
        ts = [pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-06 15:00:00+00:00")]
        existing_ohlc = _ohlc_df(ts, close_base=140.0)
        key_nvda = (nvda, quote_usd, "minute")
        d_nvda = Data(nvda, existing_ohlc, timestep="minute", quote=quote_usd)
        ds3.pandas_data[key_nvda] = d_nvda
        ds3._data_store[key_nvda] = d_nvda
        new_quote = pd.DataFrame({"bid": [140.4, 141.4], "ask": [140.6, 141.6]}, index=pd.DatetimeIndex(ts, name="datetime"))
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: new_quote.copy())
        ds3._update_pandas_data(nvda, quote_usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 6, 15, 0)), require_quote_data=True, require_ohlc_data=False)
        merged_nvda = ds3.pandas_data[key_nvda].df
        assert "close" in merged_nvda.columns and "bid" in merged_nvda.columns
        assert merged_nvda["close"].iloc[0] == pytest.approx(140.5)


# ==============================================================================
# 3. Dividends, Intraday Detection, Between-Dates, Last Price, Snapshot, Hist
# ==============================================================================


class TestPricesDividendsAndSnapshots:
    def test_get_yesterday_dividends_with_and_without_splits(self, monkeypatch):
        ds = _make_ds(monkeypatch, start=datetime(2020, 1, 1), end=datetime(2025, 1, 1), current_dt=NY_TZ.localize(datetime(2020, 3, 2, 9, 30)))
        goog = Asset("GOOG")
        aapl = Asset("AAPL")
        msft = Asset("MSFT")

        def fake_divs(asset, *a, **k):
            if asset.symbol == "GOOG":
                return pd.DataFrame({"event_date": pd.to_datetime(["2020-03-02"], utc=True), "cash_amount": [2.0]})
            if asset.symbol == "AAPL":
                return pd.DataFrame()
            raise RuntimeError("div fetch error")

        def fake_splits(asset, *a, **k):
            if asset.symbol == "GOOG":
                return pd.DataFrame({"event_date": pd.to_datetime(["2022-07-18"], utc=True), "ratio": [20.0]})
            return pd.DataFrame()

        monkeypatch.setattr(thetadata_helper, "_get_theta_dividends", fake_divs)
        monkeypatch.setattr(thetadata_helper, "_get_theta_splits", fake_splits)

        res = ds.get_yesterday_dividends([goog, aapl, msft])
        assert res[goog] == pytest.approx(0.1)
        assert res[aapl] == 0.0
        assert res[msft] == 0.0
        # 2nd call hits in-memory _theta_dividend_cache
        res2 = ds.get_yesterday_dividends([goog])
        assert res2[goog] == pytest.approx(0.1)

    def test_has_loaded_intraday_series_all_paths(self, monkeypatch):
        now = NY_TZ.localize(datetime(2025, 1, 10, 11, 0))
        ds = _make_ds(monkeypatch, current_dt=now)
        spy = Asset("SPY")
        usd = Asset("USD", "forex")

        assert ds._has_loaded_intraday_series(spy) is False

        # Non-monotonic naive index under custom timestep string ("5minute")
        idx_non_mono = pd.DatetimeIndex(["2025-01-10 10:30:00", "2025-01-09 10:00:00"])
        df_nm = _ohlc_df(idx_non_mono)
        fake_data = SimpleNamespace(df=df_nm, _index_values_ns=None)
        ds._data_store[(spy, usd, "day")] = fake_data  # ignored
        ds._data_store[(spy, usd, "5minute")] = fake_data
        assert ds._has_loaded_intraday_series((spy, usd)) is True

        # Fast-path with real Data object (has _index_values_ns) and pd.Timestamp dt
        ds._datetime = pd.Timestamp(now)
        ts_recent = [pd.Timestamp("2025-01-10 15:30:00+00:00"), pd.Timestamp("2025-01-10 15:59:00+00:00")]
        d_min = Data(spy, _ohlc_df(ts_recent), timestep="minute", quote=usd)
        ds._data_store.clear()
        ds._data_store[(spy, usd, "minute")] = d_min
        assert ds._has_loaded_intraday_series(spy, usd) is True

        # Stale data (>4 days old) -> False
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 20, 11, 0))
        assert ds._has_loaded_intraday_series(spy, usd) is False

    def test_get_historical_prices_between_dates_and_pull_source_bars(self, monkeypatch):
        ds = _make_ds(monkeypatch, timestep="day", current_dt=NY_TZ.localize(datetime(2025, 1, 15, 9, 30)))
        spy = Asset("SPY")
        usd = Asset("USD", "forex")
        dates = [pd.Timestamp(f"2025-01-{d:02d} 21:00:00+00:00") for d in (2, 3, 6, 7, 8, 9, 10, 13, 14)]
        df_day = _ohlc_df(dates, close_base=500.0)
        d_day = Data(spy, df_day, timestep="day", quote=usd)
        ds.pandas_data[(spy, usd, "day")] = d_day
        ds.pandas_data[(spy, usd)] = d_day
        ds._data_store[(spy, usd, "day")] = d_day
        ds._data_store[(spy, usd)] = d_day
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)

        # Implicit timestep=None aligns to day mode
        bars_df = ds._pull_source_symbol_bars(spy, 3, timestep=None)
        assert bars_df is not None and len(bars_df) == 3

        # get_historical_prices_between_dates aligns minute->day in day mode
        bars = ds.get_historical_prices_between_dates(
            spy, timestep="minute", start_date=datetime(2025, 1, 6), end_date=datetime(2025, 1, 10)
        )
        assert bars is not None and not bars.df.empty

        # None response from super returns None
        monkeypatch.setattr(tbp.PandasData, "_pull_source_symbol_bars_between_dates", lambda *a, **k: None)
        assert ds.get_historical_prices_between_dates(spy, timestep="day", start_date=datetime(2025, 1, 6), end_date=datetime(2025, 1, 10)) is None

    def test_get_last_price_forming_bar_strict_check_and_option_lookback(self, monkeypatch, caplog):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 0))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        spy = Asset("SPY")
        usd = Asset("USD", "forex")
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)

        # Forming intraday bar: must return open (101.0), NOT close (101.5)!
        ts = [
            NY_TZ.localize(datetime(2025, 1, 10, 9, 59)),
            NY_TZ.localize(datetime(2025, 1, 10, 10, 0)),
        ]
        df_min = _ohlc_df(ts, close_base=100.0)
        d_min = Data(spy, df_min, timestep="minute", quote=usd)
        d_min.strict_end_check = True
        ds.pandas_data[(spy, usd, "minute")] = d_min
        ds._data_store[(spy, usd, "minute")] = d_min

        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            price = ds.get_last_price(spy, timestep="minute")
        assert price == pytest.approx(101.0)  # open of forming 10:00 bar
        # Same dt -> cache hit
        assert ds.get_last_price(spy, timestep="minute") == pytest.approx(101.0)

        # Strict start/end check rejects future/stale frame
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 10, 9, 0))
        monkeypatch.setattr(tbp.PandasData, "get_last_price", lambda *a, **k: None)
        assert ds.get_last_price(spy, timestep="minute") is None

        ds._datetime = NY_TZ.localize(datetime(2025, 1, 10, 12, 0))
        assert ds.get_last_price(spy, timestep="minute") is None

        # Non-datalines Series fallback path (missing datalines, forming bar with open=0 falls back to prior close)
        ds._datetime = dt
        df_min_zero_open = df_min.copy()
        df_min_zero_open.iloc[1, df_min_zero_open.columns.get_loc("open")] = 0.0
        df_min_zero_open["missing"] = [False, False]
        d_nodl = SimpleNamespace(
            df=df_min_zero_open,
            datalines=None,
            strict_end_check=False,
            timestep="minute",
            get_iter_count=lambda _dt: 1,
            _intraday_state_at=lambda idx, _dt: "forming",
        )
        ds.pandas_data[(spy, usd, "minute")] = d_nodl
        ds._data_store[(spy, usd, "minute")] = d_nodl
        monkeypatch.setattr(ds, "_adjust_stale_daily_price_for_stock_split", lambda _d, v, _dt: v)
        assert ds.get_last_price(spy, timestep="minute") == pytest.approx(100.5)  # prior closed bar close

        # Option day-mode progressive lookback (30d fails, 252d populates valid trade)
        ds._timestep = "day"
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 10, 9, 30))
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 6, 20), strike=500.0, right="CALL")
        opt_key = (opt, usd, "day")
        empty_opt_df = pd.DataFrame(
            {"open": [0.0], "high": [0.0], "low": [0.0], "close": [0.0], "volume": [0], "missing": [True]},
            index=pd.DatetimeIndex(["2025-01-09 21:00:00+00:00"], name="datetime"),
        )
        d_opt = Data(opt, empty_opt_df, timestep="day", quote=usd)
        ds.pandas_data[opt_key] = d_opt
        ds._data_store[opt_key] = d_opt

        lookback_calls = []

        def fake_update(asset, quote, length, timestep, start_dt=None, **k):
            lookback_calls.append(length)
            if length == 30:
                raise RuntimeError("30d fail")
            if length == 252:
                good_df = _ohlc_df([pd.Timestamp("2024-11-15 21:00:00+00:00")], close_base=12.0)
                d_good = Data(opt, good_df, timestep="day", quote=usd)
                ds.pandas_data[opt_key] = d_good
                ds._data_store[opt_key] = d_good

        monkeypatch.setattr(ds, "_update_pandas_data", fake_update)
        p_opt = ds.get_last_price(opt, timestep="minute")  # aligned to day
        assert p_opt == pytest.approx(12.5)
        assert 30 in lookback_calls and 252 in lookback_calls

    def test_get_price_snapshot_and_get_historical_prices_and_cadence(self, monkeypatch):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        spy = Asset("SPY")
        usd = Asset("USD", "forex")

        # Seed minute data -> fast-path in get_price_snapshot skips _update_pandas_data
        ts = [
            NY_TZ.localize(datetime(2025, 1, 2, 9, 30)),
            NY_TZ.localize(datetime(2025, 1, 10, 10, 30)),
            NY_TZ.localize(datetime(2025, 1, 10, 16, 0)),
        ]
        d_min = Data(spy, _ohlc_df(ts, close_base=500.0, with_quotes=True), timestep="minute", quote=usd)
        ds.pandas_data[(spy, usd, "minute")] = d_min
        ds._data_store[(spy, usd, "minute")] = d_min
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should skip refresh")))

        snap = ds.get_price_snapshot(spy, timestep="minute")
        assert snap is not None
        # Second call hits snapshot cache
        assert ds.get_price_snapshot(spy, timestep="minute") == snap

        # Unavailable data returns None; "after the available data's end" ValueError returns None; other ValueError raises
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)
        assert ds.get_price_snapshot(Asset("UNKNOWN"), timestep="minute") is None

        bad_data_end = SimpleNamespace(
            timestep="minute",
            df=_ohlc_df(ts),
            datetime_end=ts[-1],
            get_price_snapshot=MagicMock(side_effect=ValueError("date is after the available data's end")),
        )
        a_end = Asset("ENDX")
        ds.pandas_data[(a_end, usd, "minute")] = bad_data_end
        ds._data_store[(a_end, usd, "minute")] = bad_data_end
        assert ds.get_price_snapshot(a_end, timestep="minute") is None

        bad_data_other = SimpleNamespace(
            timestep="minute",
            df=_ohlc_df(ts),
            datetime_end=ts[-1],
            get_price_snapshot=MagicMock(side_effect=ValueError("some other error")),
        )
        a_err = Asset("ERRX")
        ds.pandas_data[(a_err, usd, "minute")] = bad_data_other
        ds._data_store[(a_err, usd, "minute")] = bad_data_other
        with pytest.raises(ValueError, match="some other error"):
            ds.get_price_snapshot(a_err, timestep="minute")

        # get_historical_prices: return_polars raises
        with pytest.raises(ValueError, match="pandas output only"):
            ds.get_historical_prices("SPY", 5, return_polars=True)

        # Fast-path hit with string asset & open-labeled day bars
        d_day = Data(
            spy,
            _ohlc_df([pd.Timestamp(f"2025-01-{d:02d} 00:00:00+00:00") for d in (2, 3, 6, 7, 8, 9, 10, 13, 14)], close_base=500.0),
            timestep="day",
            quote=usd,
        )
        ds.pandas_data[(spy, usd, "day")] = d_day
        ds._data_store[(spy, usd, "day")] = d_day
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 14, 12, 0))
        monkeypatch.setattr(ds, "_day_bars_are_open_labeled", lambda *a, **k: True)
        hist_open = ds.get_historical_prices("SPY", 3, timestep="day")
        assert hist_open is not None and len(hist_open.df) == 3

        # current_dt before first real bar returns None
        ds._datetime = NY_TZ.localize(datetime(2024, 12, 1, 10, 0))
        monkeypatch.setattr(tbp.PandasData, "get_historical_prices", lambda *a, **k: SimpleNamespace(df=d_day.df.copy()))
        assert ds.get_historical_prices(spy, 3, timestep="day") is None

        # _update_cadence_from_dt: None, day mode, daily lifecycle steps, intraday step
        ds2 = _make_ds(monkeypatch, timestep="minute")
        ds2._update_cadence_from_dt(None)
        ds2._update_cadence_from_dt(pd.Timestamp(NY_TZ.localize(datetime(2025, 1, 2, 8, 30))))
        ds2._update_cadence_from_dt(pd.Timestamp(NY_TZ.localize(datetime(2025, 1, 2, 9, 30))))
        assert ds2._effective_day_mode is True and ds2._observed_intraday_cadence is False
        ds2._update_cadence_from_dt(NY_TZ.localize(datetime(2025, 1, 2, 16, 0)))
        ds2._update_cadence_from_dt(NY_TZ.localize(datetime(2025, 1, 3, 8, 30)))
        assert ds2._observed_intraday_cadence is False
        ds2._update_cadence_from_dt(NY_TZ.localize(datetime(2025, 1, 3, 8, 35)))
        assert ds2._observed_intraday_cadence is True
        ds2._timestep = "day"
        ds2._update_cadence_from_dt(NY_TZ.localize(datetime(2025, 1, 3, 8, 40)))
        assert ds2._effective_day_mode is True


# ==============================================================================
# 4. get_quote (snapshot_only + fast-path + day mode + MTM OHLC fallback) & get_chains
# ==============================================================================


class TestGetQuoteAndGetChains:
    def test_get_quote_snapshot_only_all_branches(self, monkeypatch):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 20))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")

        # 1) Unsupported ts_unit="day" -> caught -> empty Quote
        q_bad_unit = ds.get_quote(opt, timestep="day", snapshot_only=True)
        assert q_bad_unit.price is None and q_bad_unit.bid is None

        # 2) Empty / all-missing snapshot populates negative cache for minute, hour, second
        monkeypatch.setattr(
            thetadata_helper,
            "get_historical_data_snapshot_cached",
            lambda *a, **k: pd.DataFrame({"bid": [float("nan")], "missing": [True]}, index=pd.DatetimeIndex([dt])),
        )
        for ts_str in ("minute", "hour", "second"):
            ds._quote_cache = {}
            q_empty = ds.get_quote(opt, timestep=ts_str, snapshot_only=True)
            assert q_empty.price is None

        # 3) Immediate retry within negative TTL skips snapshot helper
        monkeypatch.setattr(
            thetadata_helper,
            "get_historical_data_snapshot_cached",
            lambda *a, **k: (_ for _ in ()).throw(AssertionError("should hit negative cache")),
        )
        ds._quote_cache = {}
        q_neg = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_neg.price is None

        # 4) Clear negative cache; test intraday snapshot selection (at/before dt, future fallback, bid-only, ask-only, close-only)
        ds._snapshot_negative_cache.clear()
        df_snap = pd.DataFrame(
            {
                "bid": [2.0, 2.2],
                "ask": [2.4, 2.6],
                "bid_size": [10, 15],
                "ask_size": [12, 18],
                "volume": [100, 120],
                "last_bid_time": [dt - timedelta(minutes=1), dt],
                "last_ask_time": [dt - timedelta(minutes=1), dt],
            },
            index=pd.DatetimeIndex([dt - timedelta(minutes=1), dt]),
        )
        monkeypatch.setattr(thetadata_helper, "get_historical_data_snapshot_cached", lambda *a, **k: df_snap)
        ds._quote_cache = {}
        q_mid = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_mid.price == pytest.approx(2.4)

        # Future-only row (at open) + bid-only
        df_bid_only = pd.DataFrame(
            {"bid": [3.0], "ask": [0.0]},
            index=pd.DatetimeIndex([dt + timedelta(minutes=1)]),
        )
        monkeypatch.setattr(thetadata_helper, "get_historical_data_snapshot_cached", lambda *a, **k: df_bid_only)
        ds._quote_cache = {}
        q_bid = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_bid.price == pytest.approx(3.0) and q_bid.ask is None

        # Ask-only
        df_ask_only = pd.DataFrame({"bid": [float("nan")], "ask": [4.5]}, index=pd.DatetimeIndex([dt]))
        monkeypatch.setattr(thetadata_helper, "get_historical_data_snapshot_cached", lambda *a, **k: df_ask_only)
        ds._quote_cache = {}
        q_ask = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_ask.price == pytest.approx(4.5) and q_ask.bid is None

        # No bid/ask, fallback to close field
        df_close_only = pd.DataFrame({"bid": ["bad"], "ask": [-1.0], "close": [5.25]}, index=pd.DatetimeIndex([dt]))
        monkeypatch.setattr(thetadata_helper, "get_historical_data_snapshot_cached", lambda *a, **k: df_close_only)
        ds._quote_cache = {}
        q_close = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_close.price == pytest.approx(5.25)

        # 5) Day mode snapshot_only prefers first two-sided NBBO row inside forward window
        ds._timestep = "day"
        df_day_snap = pd.DataFrame(
            {"bid": [1.0, 2.0], "ask": [float("nan"), 2.4]},
            index=pd.DatetimeIndex([dt, dt + timedelta(minutes=1)]),
        )
        monkeypatch.setattr(thetadata_helper, "get_historical_data_snapshot_cached", lambda *a, **k: df_day_snap)
        ds._quote_cache = {}
        q_day_snap = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_day_snap.bid == pytest.approx(2.0) and q_day_snap.ask == pytest.approx(2.4)

    def test_get_quote_fast_path_day_mode_and_option_mtm_fallback(self, monkeypatch, caplog):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 0))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        spy = Asset("SPY")
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        usd = Asset("USD", "forex")

        # 1) Fast-path intraday forming bar: synthesized bid==close & ask==close replaced with open!
        ts = [
            NY_TZ.localize(datetime(2025, 1, 10, 9, 59)),
            NY_TZ.localize(datetime(2025, 1, 10, 10, 0)),
            NY_TZ.localize(datetime(2025, 1, 10, 10, 1)),
        ]
        df_synth = pd.DataFrame(
            {
                "open": [100.0, 101.0, 102.0],
                "high": [101.0, 102.0, 103.0],
                "low": [99.0, 100.0, 101.0],
                "close": [100.5, 101.5, 102.5],
                "bid": [100.5, 101.5, 0.0],
                "ask": [100.5, 101.5, -1.0],
                "bid_size": [10, 10, float("nan")],
                "ask_size": [10, 10, 10],
                "volume": [500, 600, 700],
            },
            index=pd.DatetimeIndex(ts, name="datetime"),
        )
        d_synth = Data(spy, df_synth, timestep="minute", quote=usd)
        ds.pandas_data[(spy, usd, "minute")] = d_synth
        ds._data_store[(spy, usd, "minute")] = d_synth

        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            q_form = ds.get_quote(spy, timestep="minute")
        assert q_form.price == pytest.approx(101.0)
        assert q_form.bid == pytest.approx(101.0)
        assert q_form.ask == pytest.approx(101.0)
        # Same dt -> cached
        assert ds.get_quote(spy, timestep="minute") is q_form

        # Non-positive bid/ask stripped on bar 2
        ds._datetime = ts[2]
        q_nonpos = ds.get_quote(spy, timestep="minute")
        assert q_nonpos.bid is None and q_nonpos.ask is None

        # 2) Day-mode stock quote reads day_data.get_quote(dt) + exception fallback
        ds._timestep = "day"
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 10, 9, 30))
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)
        d_day = Data(spy, _ohlc_df([pd.Timestamp("2025-01-09 21:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")], close_base=500.0, with_quotes=True), timestep="day", quote=usd)
        ds.pandas_data[(spy, usd, "day")] = d_day
        ds._data_store[(spy, usd, "day")] = d_day
        q_day = ds.get_quote(spy, timestep="minute")  # aligned to day
        assert q_day is not None and q_day.price is not None

        # Day-mode exception falls back to empty Quote
        monkeypatch.setattr(d_day, "get_quote", lambda _dt: (_ for _ in ()).throw(RuntimeError("day quote err")))
        ds._quote_cache = {}
        q_day_err = ds.get_quote(spy, timestep="day")
        assert q_day_err.price is None

        # 3) Option post-processing: super().get_quote raises -> empty Quote -> MTM daily OHLC fallback succeeds!
        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("no quote")))
        monkeypatch.setattr(ds, "get_last_price", lambda *a, **k: 7.75)
        ds._quote_cache = {}
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            q_fb = ds.get_quote(opt, timestep="day")
        assert q_fb.price == pytest.approx(7.75)
        assert q_fb.raw_data["source"] == "thetadata_daily_ohlc_mtm_fallback"

        # Option with bid only, ask only, and fallback raising / disabled
        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: Quote(asset=opt, bid=3.2, ask=None, price=None))
        ds._quote_cache = {}
        assert ds.get_quote(opt, timestep="day").price == pytest.approx(3.2)

        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: Quote(asset=opt, bid=None, ask=3.8, price=None))
        ds._quote_cache = {}
        assert ds.get_quote(opt, timestep="day").price == pytest.approx(3.8)

        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: Quote(asset=opt, bid=None, ask=None, price=-5.0))
        monkeypatch.setattr(ds, "get_last_price", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("last price fail")))
        ds._quote_cache = {}
        assert ds.get_quote(opt, timestep="day").price is None

    def test_get_chains_constraints_and_caching(self, monkeypatch):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 0))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")

        captured = []

        def fake_get_chains_cached(asset, current_date, chain_constraints=None):
            captured.append((asset.symbol, current_date, dict(chain_constraints or {})))
            return {
                "Multiplier": 100,
                "Exchange": "SMART",
                "Chains": {"CALL": {"2025-01-17": [500.0]}, "PUT": {"2025-01-17": [500.0]}},
            }

        monkeypatch.setattr(thetadata_helper, "get_chains_cached", fake_get_chains_cached)

        # Index intraday default max_expiration_date = +45d
        spx = Asset("SPX", asset_type="index")
        c1 = ds.get_chains(spx)
        assert "2025-01-17" in c1["Chains"]["CALL"]
        assert captured[-1][2]["max_expiration_date"] == date(2025, 1, 10) + timedelta(days=45)

        # Second call same date hits _chains_cache
        c2 = ds.get_chains(spx)
        assert c2 is c1 and len(captured) == 1

        # Equity intraday with min_expiration_date > current_date uses min_expiration_date + 60d
        ds._chain_constraints = {"min_expiration_date": datetime(2025, 2, 1, 0, 0)}
        ds.get_chains(Asset("AAPL", asset_type="stock"))
        assert captured[-1][2]["max_expiration_date"] == date(2025, 2, 1) + timedelta(days=60)

        # Advance date invalidates cache; day mode does NOT inject default max_expiration_date
        ds._timestep = "day"
        ds._chain_constraints = {}
        ds._datetime = NY_TZ.localize(datetime(2025, 1, 13, 9, 30))
        ds.get_chains(Asset("AAPL", asset_type="stock"))
        assert "max_expiration_date" not in captured[-1][2]


# ==============================================================================
# 5. Deep Polish Pass for Remaining High-Yield Branches (>90% Combined Target)
# ==============================================================================


class TestBacktestingDeepGaps:
    def test_update_pandas_data_cache_validation_legacy_keys_and_ffill_branches(self, monkeypatch, caplog):
        cur = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 10, 11, 0), current_dt=cur, timestep="minute")
        usd = Asset("USD", "forex")

        # 1) Small-window intraday option aligns end_requirement to session close and clamps to datetime_end
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        opt_df = _ohlc_df(
            [pd.Timestamp("2025-01-10 14:30:00+00:00"), pd.Timestamp("2025-01-10 16:00:00+00:00")],
            close_base=3.0,
            with_quotes=True,
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: opt_df.copy())
        ds._update_pandas_data(opt, usd, 2, "minute", start_dt=cur, require_quote_data=False, require_ohlc_data=True)
        # Second call reuses _session_close_cache_last
        ds._update_pandas_data(opt, usd, 2, "minute", start_dt=cur, require_quote_data=False, require_ohlc_data=True)

        # 2) Legacy 2-tuple cache lookup + timestep mismatch skip + day metadata rebuild with DEBUG logging
        spy = Asset("SPY")
        ts_day = [pd.Timestamp(f"2025-01-{d:02d} 21:00:00+00:00") for d in (2, 3, 6, 7, 8, 9, 10)]
        d_day = Data(spy, _ohlc_df(ts_day, close_base=500.0), timestep="day", quote=usd)
        ds.pandas_data[(spy, usd)] = d_day  # stored under legacy 2-tuple ONLY
        ds._dataset_metadata[(spy, usd)] = {"timestep": "day", "start": None, "end": None, "rows": 7}
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            # Request minute -> skips legacy day entry due to timestep mismatch, then fetches minute
            monkeypatch.setattr(
                thetadata_helper,
                "get_price_data",
                lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 15:30:00+00:00")], close_base=500.0),
            )
            ds._update_pandas_data(spy, usd, 2, "minute", start_dt=cur, require_quote_data=False, require_ohlc_data=True)

            # Request day -> finds legacy 2-tuple day entry, copies to canonical key, rebuilds metadata, reuses!
            ds._update_pandas_data(spy, usd, 2, "day", require_quote_data=False, require_ohlc_data=True)

        # 3) Hour request reuses existing minute data when covered
        ds._update_pandas_data(spy, usd, 1, "hour", start_dt=cur, require_quote_data=False, require_ohlc_data=True)

        # 4) Cache validation: tail_missing_permanent forces end_ok=True, quotes_missing_permanent set, expiration_notice set
        ds.datetime_end = NY_TZ.localize(datetime(2025, 1, 20, 16, 0))
        opt_exp = Asset("AAPL", asset_type="option", expiration=date(2025, 1, 10), strike=200.0, right="CALL")
        k_exp = (opt_exp, usd, "minute")
        d_exp = Data(opt_exp, _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-03 15:00:00+00:00")], close_base=2.0), timestep="minute", quote=usd)
        ds.pandas_data[k_exp] = d_exp
        ds._data_store[k_exp] = d_exp
        ds._dataset_metadata[k_exp] = {
            "timestep": "minute",
            "start": NY_TZ.localize(datetime(2025, 1, 2, 10, 0)),
            "end": NY_TZ.localize(datetime(2025, 1, 3, 10, 0)),
            "rows": 2,
            "has_ohlc": True,
            "has_quotes": False,
            "prefetch_complete": True,
            "tail_missing_permanent": True,
            "expiration": date(2025, 1, 10),
            "expiration_notice": False,
        }
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds._update_pandas_data(opt_exp, usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 15, 10, 0)), require_quote_data=True) is None
        assert ds._dataset_metadata[k_exp]["quotes_missing_permanent"] is True
        assert ds._dataset_metadata[k_exp]["expiration_notice"] is True

        # 5) prefetch_complete=True for index asset with end_ok -> REUSE; then stale -> clears prefetch_complete & refreshes
        spx = Asset("SPX", asset_type="index")
        k_spx = (spx, usd, "minute")
        d_spx = Data(spx, _ohlc_df([pd.Timestamp("2025-01-10 15:00:00+00:00")], close_base=5900.0), timestep="minute", quote=usd)
        ds.pandas_data[k_spx] = d_spx
        ds._data_store[k_spx] = d_spx
        ds._dataset_metadata[k_spx] = {
            "timestep": "minute",
            "start": NY_TZ.localize(datetime(2025, 1, 10, 10, 0)),
            "end": NY_TZ.localize(datetime(2025, 1, 10, 16, 0)),
            "rows": 5,
            "has_ohlc": False,  # triggers cache_covers=False so prefetch_complete index reuse branch runs
            "has_quotes": False,
            "prefetch_complete": True,
        }
        monkeypatch.setattr(ds, "_compute_prefetch_complete", lambda *a, **k: True)
        assert ds._update_pandas_data(spx, usd, 2, "minute", start_dt=cur, require_quote_data=False, require_ohlc_data=True) is None

        # Now make existing_end stale so STALE branch clears prefetch_complete and refreshes
        ds._dataset_metadata[k_spx]["end"] = NY_TZ.localize(datetime(2025, 1, 2, 10, 0))
        monkeypatch.setattr(
            thetadata_helper,
            "get_price_data",
            lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 15:30:00+00:00")], close_base=5900.0),
        )
        ds._update_pandas_data(spx, usd, 2, "minute", start_dt=cur, require_quote_data=False, require_ohlc_data=True)

        # 6) Fast-reuse option mismatch when cached_asset under key differs
        opt_real = Asset("QQQ", asset_type="option", expiration=date(2025, 1, 17), strike=450.0, right="CALL")
        opt_other = Asset("QQQ", asset_type="option", expiration=date(2025, 1, 17), strike=455.0, right="CALL")
        ds.pandas_data[(opt_real, usd, "minute")] = Data(opt_other, _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")], close_base=4.0, with_quotes=True), timestep="minute", quote=usd)
        ds._dataset_metadata[(opt_real, usd, "minute")] = {
            "timestep": "minute",
            "data_start": NY_TZ.localize(datetime(2025, 1, 2, 10, 0)),
            "data_end": NY_TZ.localize(datetime(2025, 1, 10, 16, 0)),
            "rows": 2,
            "has_ohlc": True,
            "has_quotes": True,
        }
        # Override _build_dataset_keys so dataset_key[0] is opt_other (mismatch!)
        orig_build = ds._build_dataset_keys
        monkeypatch.setattr(ds, "_build_dataset_keys", lambda a, q, t: ((opt_other, usd, t), (opt_other, usd)))
        ds.pandas_data[(opt_other, usd, "minute")] = ds.pandas_data[(opt_real, usd, "minute")]
        ds._dataset_metadata[(opt_other, usd, "minute")] = dict(ds._dataset_metadata[(opt_real, usd, "minute")])
        monkeypatch.setattr(
            thetadata_helper,
            "get_price_data",
            lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-10 15:00:00+00:00"), pd.Timestamp("2025-01-10 15:30:00+00:00")], close_base=4.0, with_quotes=True),
        )
        ds._update_pandas_data(opt_real, usd, 1, "minute", start_dt=cur, require_quote_data=True, require_ohlc_data=True)
        monkeypatch.setattr(ds, "_build_dataset_keys", orig_build)

    def test_update_pandas_data_quote_ffill_skip_no_boundaries_tolerance_and_index_clamp(self, monkeypatch):
        cur = NY_TZ.localize(datetime(2025, 1, 10, 15, 0))
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 10), current_dt=cur, timestep="minute")
        usd = Asset("USD", "forex")

        # 1) Concurrent OHLC + empty quote -> warns and proceeds with OHLC only; also tolerance (1-2 days behind)
        stk = Asset("TSLA")
        df_tol = _ohlc_df([pd.Timestamp("2025-01-08 15:00:00+00:00"), pd.Timestamp("2025-01-08 15:01:00+00:00")], close_base=300.0)
        monkeypatch.setattr(
            thetadata_helper,
            "get_price_data",
            lambda asset, *a, datastyle="ohlc", **k: df_tol.copy() if datastyle == "ohlc" else pd.DataFrame(),
        )
        ds._update_pandas_data(stk, usd, 2, "hour", start_dt=cur, require_quote_data=True, require_ohlc_data=True)
        assert (stk, usd, "hour") in ds.pandas_data

        # 2) Concurrent OHLC + quote with NO session boundaries (normal ffill) on hour and second
        stk2 = Asset("META")
        ts_close = [pd.Timestamp("2025-01-10 15:00:00+00:00"), pd.Timestamp("2025-01-10 15:01:00+00:00")]
        df_o = _ohlc_df(ts_close, close_base=600.0)
        df_q = pd.DataFrame({"bid": [600.4], "ask": [600.6]}, index=pd.DatetimeIndex([ts_close[0]], name="datetime"))
        monkeypatch.setattr(
            thetadata_helper,
            "get_price_data",
            lambda asset, *a, datastyle="ohlc", **k: df_o.copy() if datastyle == "ohlc" else df_q.copy(),
        )
        ds._update_pandas_data(stk2, usd, 2, "hour", start_dt=cur, require_quote_data=True, require_ohlc_data=True)
        assert ds.pandas_data[(stk2, usd, "hour")].df["bid"].iloc[1] == pytest.approx(600.4)

        # Now test should_ffill=False when existing_meta already recorded quotes_ffilled for >= rows
        k_m = (stk2, usd, "minute")
        ds._dataset_metadata[k_m] = {
            "timestep": "minute",
            "quotes_ffilled": True,
            "quotes_ffill_rows": 10,
            "data_end": NY_TZ.localize(datetime(2025, 1, 10, 16, 0)),
            "start": NY_TZ.localize(datetime(2025, 1, 10, 10, 0)),
            "end": NY_TZ.localize(datetime(2025, 1, 10, 10, 0)),
            "rows": 1,
            "has_ohlc": True,
            "has_quotes": False,
        }
        ds._update_pandas_data(stk2, usd, 2, "minute", start_dt=cur, require_quote_data=True, require_ohlc_data=True)
        assert pd.isna(ds.pandas_data[k_m].df["bid"].iloc[1])

        # 3) All-placeholder frame retains raw merge + leading placeholder sets metadata_start_override + index clamp datetime_end!
        ds2 = _make_ds(monkeypatch, start=datetime(2025, 1, 10), end=datetime(2025, 1, 15), current_dt=NY_TZ.localize(datetime(2025, 1, 15, 10, 0)))
        spx = Asset("SPX", asset_type="index")
        df_idx_tail = pd.DataFrame(
            {
                "open": [float("nan"), 5900.0, float("nan")],
                "high": [float("nan"), 5910.0, float("nan")],
                "low": [float("nan"), 5890.0, float("nan")],
                "close": [float("nan"), 5905.0, float("nan")],
                "volume": [0, 0, 0],
                "missing": [True, False, True],
            },
            index=pd.DatetimeIndex(["2025-01-10 21:00:00+00:00", "2025-01-13 21:00:00+00:00", "2025-01-14 21:00:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: df_idx_tail.copy())
        monkeypatch.setattr(thetadata_helper, "load_cache", lambda *a, **k: None)
        monkeypatch.setattr(ds2, "update_date_index", lambda: (_ for _ in ()).throw(RuntimeError("idx err")))
        ds2._update_pandas_data(spx, usd, 2, "day")
        assert ds2._dataset_metadata[(spx, usd, "day")].get("tail_missing_permanent") is True

        # 4) All-placeholder option frame sets negative_cache and adds to _negative_option_cache
        opt_all_ph = Asset("AMD", asset_type="option", expiration=date(2025, 1, 10), strike=120.0, right="PUT")
        df_all_ph = pd.DataFrame(
            {"open": [float("nan")], "high": [float("nan")], "low": [float("nan")], "close": [float("nan")], "missing": [True]},
            index=pd.DatetimeIndex(["2025-01-10 21:00:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: df_all_ph.copy())
        ds2._update_pandas_data(opt_all_ph, usd, 1, "day", start_dt=NY_TZ.localize(datetime(2025, 1, 10, 16, 0)))
        assert opt_all_ph in ds2._negative_option_cache

        # 5) coverage_end is None -> option warns & returns, stock raises ValueError
        orig_rec = ds2._record_metadata

        def fake_rec_no_end(key, frame, ts_unit, asset, **kw):
            orig_rec(key, frame, ts_unit, asset, **kw)
            ds2._dataset_metadata[key]["data_end"] = None
            ds2._dataset_metadata[key]["end"] = None

        monkeypatch.setattr(ds2, "_record_metadata", fake_rec_no_end)
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-10 15:00:00+00:00")]))
        opt_no_end = Asset("NFLX", asset_type="option", expiration=date(2025, 1, 17), strike=900.0, right="CALL")
        assert ds2._update_pandas_data(opt_no_end, usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 10, 15, 0))) is None
        with pytest.raises(ValueError, match=r"\[THETA\]\[COVERAGE\]\[NO_END\]"):
            ds2._update_pandas_data(Asset("NFLX"), usd, 1, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 10, 15, 0)))

    def test_get_last_price_datalines_walkback_and_series_fallbacks(self, monkeypatch, caplog):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 3))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        spy = Asset("SPY")
        usd = Asset("USD", "forex")
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)
        monkeypatch.setattr(ds, "_adjust_stale_daily_price_for_stock_split", lambda _d, v, _dt: v)

        # 1) Datalines path: forming bar has open=NaN -> scans backwards skipping missing=True, bad string, <=0 -> finds bar 0!
        ts = [NY_TZ.localize(datetime(2025, 1, 10, 10, m)) for m in range(4)]
        df = pd.DataFrame(
            {"open": [100.0, 101.0, 102.0, float("nan")], "close": [100.5, -1.0, 102.5, 103.5], "missing": [False, False, True, False]},
            index=pd.DatetimeIndex(ts, name="datetime"),
        )
        d_dl = SimpleNamespace(
            df=df,
            strict_end_check=False,
            timestep="minute",
            datalines={
                "open": SimpleNamespace(dataline=[100.0, 101.0, 102.0, "bad"]),
                "close": SimpleNamespace(dataline=[100.5, "bad", 102.5, 103.5]),
                "missing": SimpleNamespace(dataline=[False, False, True, False]),
            },
            get_iter_count=lambda _dt: 3,
            _intraday_state_at=lambda idx, _dt: "forming",
        )
        ds.pandas_data[(spy, usd, "minute")] = d_dl
        ds._data_store[(spy, usd, "minute")] = d_dl
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds.get_last_price(spy, timestep="minute") == pytest.approx(100.5)

        # All closes invalid/missing -> returns None
        d_dl.datalines["close"] = SimpleNamespace(dataline=[0.0, -1.0, float("nan"), 0.0])
        ds._last_price_cache = {}
        monkeypatch.setattr(tbp.PandasData, "get_last_price", lambda *a, **k: None)
        assert ds.get_last_price(spy, timestep="minute") is None

        # 2) Non-datalines Series path: forming bar with valid open; then missing close col; then get_iter_count exception fallback
        d_series = SimpleNamespace(
            df=_ohlc_df(ts, close_base=200.0, with_missing=True),
            datalines=None,
            strict_end_check=False,
            timestep="minute",
            get_iter_count=lambda _dt: 3,
            _intraday_state_at=lambda idx, _dt: "forming",
        )
        ds.pandas_data[(spy, usd, "minute")] = d_series
        ds._data_store[(spy, usd, "minute")] = d_series
        ds._last_price_cache = {}
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds.get_last_price(spy, timestep="minute") == pytest.approx(203.0)

        # get_iter_count raises -> falls back to close_series.loc[index <= dt]
        d_series_err = SimpleNamespace(
            df=_ohlc_df(ts, close_base=200.0),
            datalines=None,
            strict_end_check=False,
            timestep="minute",
            get_iter_count=MagicMock(side_effect=RuntimeError("iter err")),
        )
        ds.pandas_data[(spy, usd, "minute")] = d_series_err
        ds._data_store[(spy, usd, "minute")] = d_series_err
        ds._last_price_cache = {}
        assert ds.get_last_price(spy, timestep="minute") == pytest.approx(203.5)

        # Missing close column returns None
        d_noclose = SimpleNamespace(df=pd.DataFrame({"open": [1.0]}, index=pd.DatetimeIndex([ts[0]])), datalines=None, strict_end_check=False, timestep="minute")
        ds.pandas_data[(spy, usd, "minute")] = d_noclose
        ds._data_store[(spy, usd, "minute")] = d_noclose
        ds._last_price_cache = {}
        assert ds.get_last_price(spy, timestep="minute") is None

    def test_snapshot_keep_intraday_historical_lookback_and_quote_edge_paths(self, monkeypatch):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        ds._effective_day_mode = None  # force scan of pandas_data
        spy = Asset("SPY")
        aapl = Asset("AAPL")
        usd = Asset("USD", "forex")

        # Day data in pandas_data sets _effective_day_mode=True, while spy also has loaded minute bars -> keep_intraday=True!
        d_day = Data(aapl, _ohlc_df([pd.Timestamp("2025-01-09 21:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")]), timestep="day", quote=usd)
        ds.pandas_data[(aapl, usd, "day")] = d_day
        ds._data_store[(aapl, usd, "day")] = d_day

        ts_min = [NY_TZ.localize(datetime(2025, 1, 10, 10, 29)), NY_TZ.localize(datetime(2025, 1, 10, 10, 30)), NY_TZ.localize(datetime(2025, 1, 10, 10, 31))]
        d_min = Data(spy, _ohlc_df(ts_min, close_base=500.0), timestep="minute", quote=usd)
        ds.pandas_data[(spy, usd, "minute")] = d_min
        ds._data_store[(spy, usd, "minute")] = d_min
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)

        snap = ds.get_price_snapshot(spy, timestep="minute")
        assert snap is not None and ds._effective_day_mode is True

        # get_historical_prices: fast-path misses lookback (starts at 10:29, needs 100 bars) -> falls back to super + future bar pruning
        monkeypatch.setattr(
            tbp.PandasData,
            "get_historical_prices",
            lambda *a, **k: SimpleNamespace(df=_ohlc_df([dt + timedelta(minutes=5)], close_base=505.0)),
        )
        pruned_bars = ds.get_historical_prices(spy, 100, timestep="minute")
        assert pruned_bars is not None and pruned_bars.df.empty

        # get_quote: snapshot_only exception path returns empty Quote; fast_data exception falls back to super; option MTM disabled via env
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        monkeypatch.setattr(
            thetadata_helper,
            "get_historical_data_snapshot_cached",
            lambda *a, **k: (_ for _ in ()).throw(RuntimeError("snap crash")),
        )
        q_err = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_err.price is None

        # Option with MTM fallback disabled via env + non-numeric bid/ask/price
        monkeypatch.setenv("THETADATA_OPTION_MTM_OHLC_FALLBACK", "false")
        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: Quote(asset=opt, bid="bad", ask="bad", price="bad"))
        ds._quote_cache = {}
        q_no_fb = ds.get_quote(opt, timestep="day")
        assert q_no_fb.price is None

        # fast_data block exception falls back to super().get_quote
        bad_fast = SimpleNamespace(
            timestep="minute",
            df=_ohlc_df(ts_min, with_quotes=True),
            datetime_start=ts_min[0],
            datetime_end=ts_min[-1],
            get_iter_count=MagicMock(side_effect=RuntimeError("fast fail")),
        )
        ds.pandas_data[(spy, usd, "minute")] = bad_fast
        ds._quote_cache = {}
        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: Quote(asset=spy, price=501.0))
        q_fb_super = ds.get_quote(spy, timestep="minute")
        assert q_fb_super.price == pytest.approx(501.0)

        # get_chains with non-dict _chain_constraints exercises exception guards cleanly
        ds._chain_constraints = object()
        monkeypatch.setattr(
            thetadata_helper,
            "get_chains_cached",
            lambda **k: {"Multiplier": 100, "Exchange": "SMART", "Chains": {"CALL": {}, "PUT": {}}},
        )
        ch = ds.get_chains(Asset("MSFT"))
        assert "Chains" in ch


# ==============================================================================
# 6. Final Targeted Push for >90% Combined Coverage on Backtesting Module
# ==============================================================================


class TestBacktestingFinal90Push:
    def test_frame_has_ohlc_exception_and_day_rebuild_and_fast_reuse_bounds(self, monkeypatch, caplog):
        cur = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 10), current_dt=cur, timestep="minute")
        usd = Asset("USD", "forex")

        # _frame_has_ohlc_columns exception fallback (pd.to_numeric raises -> falls back to series.notna().any())
        df_obj = pd.DataFrame({"open": ["1.0"], "high": ["2.0"], "low": ["0.5"], "close": ["1.5"]})
        with monkeypatch.context() as mp:
            mp.setattr(pd, "to_numeric", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("num fail")))
            assert ds._frame_has_ohlc_columns(df_obj) is True
            df_obj_na = pd.DataFrame({"open": [None], "high": [None], "low": [None], "close": [None]})
            assert ds._frame_has_ohlc_columns(df_obj_na) is False

        # Pre-seed canonical day data and run day update with DEBUG logging (covers L1184-1200 + fast-reuse L1242-1279!)
        spy = Asset("SPY")
        ts_day = [pd.Timestamp(f"2025-01-{d:02d} 21:00:00+00:00") for d in (2, 3, 6, 7, 8, 9, 10)]
        d_day = Data(spy, _ohlc_df(ts_day, close_base=500.0), timestep="day", quote=usd)
        ds.pandas_data[(spy, usd, "day")] = d_day
        ds._data_store[(spy, usd, "day")] = d_day
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            ds._update_pandas_data(spy, usd, 2, "day")

        # Fast-reuse computing coverage_start/coverage_end from df.index when datetime_start/end are None and persisting metadata
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        opt_df = _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")], close_base=4.0, with_quotes=True)
        fake_opt_data = SimpleNamespace(df=opt_df, timestep="minute", datetime_start=None, datetime_end=None)
        ds.pandas_data[(opt, usd, "minute")] = fake_opt_data
        ds._data_store[(opt, usd, "minute")] = fake_opt_data
        ds._dataset_metadata[(opt, usd, "minute")] = {"timestep": "minute", "has_quotes": True, "has_ohlc": True}
        assert ds._update_pandas_data(opt, usd, 1, "minute", start_dt=cur, require_quote_data=True, require_ohlc_data=True) is None
        assert ds._dataset_metadata[(opt, usd, "minute")]["data_start"] is not None

        # Index intraday clamping exception paths + day trading_dates exception path
        spx = Asset("SPX", asset_type="index")
        monkeypatch.setattr("lumibot.tools.helpers.get_trading_days", lambda **k: (_ for _ in ()).throw(RuntimeError("cal err")))
        monkeypatch.setattr(thetadata_helper, "get_trading_dates", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("td err")))
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")], close_base=5900.0))
        ds._update_pandas_data(spx, usd, 2, "minute", start_dt=cur, require_quote_data=False, require_ohlc_data=True)
        ds._update_pandas_data(spx, usd, 2, "day", require_quote_data=False, require_ohlc_data=True)

    def test_update_pandas_data_dup_index_merge_legacy_meta_and_index_tail_clamp(self, monkeypatch):
        cur = NY_TZ.localize(datetime(2025, 1, 15, 10, 0))
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 10), end=datetime(2025, 1, 15), current_dt=cur, timestep="minute")
        usd = Asset("USD", "forex")

        # 1) Index ending with tail placeholder BEFORE end_requirement (within 3d tolerance) -> clamps ds.datetime_end!
        spx = Asset("SPX", asset_type="index")
        df_idx_clamp = pd.DataFrame(
            {
                "open": [5900.0, float("nan")],
                "high": [5910.0, float("nan")],
                "low": [5890.0, float("nan")],
                "close": [5905.0, float("nan")],
                "volume": [0, 0],
                "missing": [False, True],
            },
            index=pd.DatetimeIndex(["2025-01-10 21:00:00+00:00", "2025-01-13 21:00:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: df_idx_clamp.copy())
        monkeypatch.setattr(thetadata_helper, "load_cache", lambda *a, **k: None)
        ds._dataset_metadata[(spx, usd)] = {"timestep": "day"}  # legacy_meta present!
        ds._update_pandas_data(spx, usd, 2, "day")
        assert ds._dataset_metadata[(spx, usd, "day")]["tail_missing_permanent"] is True
        assert ds.datetime_end.date() == date(2025, 1, 10)

        # 2) Duplicate columns in quote concat + duplicate indices in existing_data & new_df + naive index in _prep_frame
        ds2 = _make_ds(monkeypatch, start=datetime(2025, 1, 10), end=datetime(2025, 1, 10), current_dt=NY_TZ.localize(datetime(2025, 1, 10, 15, 0)), timestep="minute")
        aapl = Asset("AAPL")
        ts_dup = pd.DatetimeIndex(["2025-01-10 15:00:00", "2025-01-10 15:00:00", "2025-01-10 15:01:00"], name="datetime")  # naive + duplicate
        existing_dup = SimpleNamespace(
            df=pd.DataFrame({"open": [1.0, 1.0, 2.0], "high": [1.0, 1.0, 2.0], "low": [1.0, 1.0, 2.0], "close": [1.0, 1.0, 2.0], "volume": [10, 10, 20]}, index=ts_dup.tz_localize("UTC")),
            timestep="minute",
            datetime_start=None,
            datetime_end=None,
        )
        ds2.pandas_data[(aapl, usd, "minute")] = existing_dup
        ds2._data_store[(aapl, usd, "minute")] = existing_dup
        ds2._dataset_metadata[(aapl, usd, "minute")] = {"timestep": "minute", "start": None, "end": None, "rows": 1, "has_ohlc": True, "has_quotes": False}
        ds2._dataset_metadata[(aapl, usd)] = {"timestep": "minute"}

        df_o_dup = pd.DataFrame(
            {"open": [1.0, 1.1], "high": [1.2, 1.3], "low": [0.9, 1.0], "close": [1.05, 1.15], "volume": [10, 20]},
            index=pd.DatetimeIndex(["2025-01-10 15:00:00+00:00", "2025-01-10 15:01:00+00:00"], name="datetime"),
        )
        # Quote df with duplicate "bid" column name triggers _combine_duplicate_columns inside _update_pandas_data!
        df_q_dup = pd.DataFrame(
            [[np.nan, 1.04, 1.06], [1.14, 1.14, 1.16]],
            columns=["bid", "bid", "ask"],
            index=pd.DatetimeIndex(["2025-01-10 15:00:00+00:00", "2025-01-10 15:01:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(
            thetadata_helper,
            "get_price_data",
            lambda asset, *a, datastyle="ohlc", **k: df_o_dup.copy() if datastyle == "ohlc" else df_q_dup.copy(),
        )
        ds2._update_pandas_data(aapl, usd, 2, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 10, 15, 0)), require_quote_data=True, require_ohlc_data=True)
        assert ds2.pandas_data[(aapl, usd, "minute")].df["bid"].iloc[0] == pytest.approx(1.04)

        # Also exercise naive index + "datetime" column inside _prep_frame on a fresh asset
        df_naive_col = pd.DataFrame({
            "datetime": ["2025-01-10 15:00:00", "2025-01-10 15:01:00"],
            "open": [10.0, 11.0], "high": [10.5, 11.5], "low": [9.5, 10.5], "close": [10.2, 11.2], "volume": [10, 20],
        })
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: df_naive_col.copy())
        ds2._update_pandas_data(Asset("PREPF"), usd, 2, "minute", start_dt=NY_TZ.localize(datetime(2025, 1, 10, 15, 0)), require_quote_data=False)

        # 3) Option with legacy_meta present hits quotes_missing_permanent & negative_cache legacy_meta sync
        opt_lm = Asset("MSFT", asset_type="option", expiration=date(2025, 1, 10), strike=400.0, right="CALL")
        ds2._dataset_metadata[(opt_lm, usd)] = {"timestep": "day"}
        df_opt_lm = pd.DataFrame(
            {"open": [float("nan")], "high": [float("nan")], "low": [float("nan")], "close": [float("nan")], "missing": [True]},
            index=pd.DatetimeIndex(["2025-01-10 21:00:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: df_opt_lm.copy())
        ds2._update_pandas_data(opt_lm, usd, 1, "day", start_dt=NY_TZ.localize(datetime(2025, 1, 10, 15, 0)), require_quote_data=True)
        assert ds2._dataset_metadata[(opt_lm, usd)]["negative_cache"] is True

        # 4) Cache validation with naive existing_end in day mode (compares .date() cleanly)
        naive_data = SimpleNamespace(df=df_o_dup.copy(), timestep="day", datetime_start=None, datetime_end=None)
        a_naive = Asset("NAIVE1")
        ds2.pandas_data[(a_naive, usd, "day")] = naive_data
        ds2._dataset_metadata[(a_naive, usd, "day")] = {
            "timestep": "day",
            "start": datetime(2025, 1, 10, 9, 0),
            "end": datetime(2025, 1, 10, 16, 0),  # naive!
            "rows": 2,
            "has_ohlc": True,
            "has_quotes": False,
        }
        monkeypatch.setattr(ds2, "_compute_prefetch_complete", lambda *a, **k: False)
        ds2._update_pandas_data(a_naive, usd, 2, "day", require_quote_data=False)

    def test_last_price_snapshot_historical_and_quote_corner_cases(self, monkeypatch, caplog):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
        ds = _make_ds(monkeypatch, current_dt=dt, timestep="minute")
        spy = Asset("SPY")
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        usd = Asset("USD", "forex")
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)
        monkeypatch.setattr(ds, "_adjust_stale_daily_price_for_stock_split", lambda _d, v, _dt: v)

        # 1) get_last_price: empty df, strict_end_check exception, datalines forming with valid open + non-isoformat index, datalines exception -> series fallback
        d_empty = SimpleNamespace(df=pd.DataFrame(), strict_end_check=False, timestep="minute")
        ds.pandas_data[(spy, usd, "minute")] = d_empty
        ds._data_store[(spy, usd, "minute")] = d_empty
        monkeypatch.setattr(tbp.PandasData, "get_last_price", lambda *a, **k: None)
        assert ds.get_last_price(spy, timestep="minute") is None

        # strict_end_check raising inside comparison
        d_strict_err = SimpleNamespace(df=_ohlc_df([dt]), strict_end_check=True, datetime_start="bad", datetime_end="bad", timestep="minute")
        ds.pandas_data[(spy, usd, "minute")] = d_strict_err
        ds._data_store[(spy, usd, "minute")] = d_strict_err
        ds._last_price_cache = {}
        assert ds.get_last_price(spy, timestep="minute") is None

        # datalines forming with valid positive open & non-isoformat index + DEBUG enabled
        df_str_idx = pd.DataFrame({"open": [105.0], "close": [106.0], "missing": [False]}, index=["bar-0"])
        d_form_ok = SimpleNamespace(
            df=df_str_idx,
            strict_end_check=False,
            timestep="minute",
            datalines={
                "open": SimpleNamespace(dataline=[105.0]),
                "close": SimpleNamespace(dataline=[106.0]),
                "missing": SimpleNamespace(dataline=[False]),
            },
            get_iter_count=lambda _dt: 0,
            _intraday_state_at=lambda idx, _dt: "forming",
        )
        ds.pandas_data[(spy, usd, "minute")] = d_form_ok
        ds._data_store[(spy, usd, "minute")] = d_form_ok
        ds._last_price_cache = {}
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds.get_last_price(spy, timestep="minute") == pytest.approx(105.0)

        # Non-forming datalines with non-isoformat index
        d_form_ok._intraday_state_at = lambda idx, _dt: "closed"
        ds._last_price_cache = {}
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds.get_last_price(spy, timestep="minute") == pytest.approx(106.0)

        # Series fallback: forming bar with bad open & bad missing, then non-forming with missing astype(bool) raising, then all closes <= 0
        class _BadMissingSeries(pd.Series):
            def astype(self, *a, **k):
                raise ValueError("cannot astype")

        df_bad_m = pd.DataFrame({"open": ["bad"], "close": [107.0], "missing": [0]}, index=["bar-0"])
        df_bad_m["missing"] = _BadMissingSeries([0], index=["bar-0"])
        d_ser_bad = SimpleNamespace(
            df=df_bad_m,
            datalines=None,
            strict_end_check=False,
            timestep="minute",
            get_iter_count=lambda _dt: 0,
            _intraday_state_at=lambda idx, _dt: "closed",
        )
        ds.pandas_data[(spy, usd, "minute")] = d_ser_bad
        ds._data_store[(spy, usd, "minute")] = d_ser_bad
        ds._last_price_cache = {}
        with caplog.at_level(logging.DEBUG, logger=tbp.__name__):
            assert ds.get_last_price(spy, timestep="minute") == pytest.approx(107.0)

        # 2) _has_loaded_intraday_series: None data_obj, empty df, bad timestep string
        ds._data_store.clear()
        ds._data_store[(spy, usd, "minute")] = None
        ds._data_store[(spy, usd, "hour")] = SimpleNamespace(df=pd.DataFrame())
        ds._data_store[(spy, usd, "invalid_ts_unit")] = SimpleNamespace(df=_ohlc_df([dt]))
        assert ds._has_loaded_intraday_series(spy, usd) is False

        # 3) get_price_snapshot: legacy 2-tuple fallback when 3-tuple missing in pandas_data
        d_leg = Data(spy, _ohlc_df([dt - timedelta(minutes=1), dt, dt + timedelta(minutes=1)], close_base=500.0, with_quotes=True), timestep="minute", quote=usd)
        ds.pandas_data.clear()
        ds.pandas_data[(spy, usd)] = d_leg
        ds._data_store[(spy, usd, "minute")] = d_leg
        ds._price_snapshot_cache = {}
        assert ds.get_price_snapshot(spy, timestep="minute") is not None

        # 4) get_historical_prices: naive bars df triggers tz_convert exception cleanly; legacy 2-tuple fallback
        monkeypatch.setattr(
            tbp.PandasData,
            "get_historical_prices",
            lambda *a, **k: SimpleNamespace(df=_ohlc_df([datetime(2025, 1, 10, 10, 29)], close_base=500.0)),
        )
        ds._data_store.clear()
        ds.pandas_data.clear()
        ds.pandas_data[(spy, usd)] = d_leg
        ds._data_store[(spy, usd, "minute")] = d_leg
        # Clear date_end to force fast-path fallthrough
        hp = ds.get_historical_prices(spy, 50, timestep="minute")
        assert hp is not None

        # 5) get_quote: option with valid two-sided bid/ask -> computes mid; fast_data under legacy 2-tuple key with missing column & non-numeric bid
        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: Quote(asset=opt, bid=2.0, ask=2.4, price=None))
        ds._quote_cache = {}
        q_opt_mid = ds.get_quote(opt, timestep="day")
        assert q_opt_mid.price == pytest.approx(2.2)

        # fast_data under legacy 2-tuple with missing bid_size & None volume
        df_leg_q = pd.DataFrame(
            {"open": [100.0], "high": [101.0], "low": [99.0], "close": [100.5], "bid": [100.4], "ask": [100.6]},
            index=pd.DatetimeIndex([dt], name="datetime"),
        )
        fast_leg = SimpleNamespace(
            timestep="minute",
            df=df_leg_q,
            datetime_start=dt - timedelta(minutes=1),
            datetime_end=dt + timedelta(minutes=1),
            get_iter_count=lambda _dt: 0,
            datalines={
                "close": SimpleNamespace(dataline=[100.5]),
                "bid": SimpleNamespace(dataline=[100.4]),
                "ask": SimpleNamespace(dataline=[100.6]),
                "volume": SimpleNamespace(dataline=[None]),
            },
        )
        ds.pandas_data.clear()
        ds.pandas_data[(spy, usd)] = fast_leg
        ds._quote_cache = {}
        q_fast_leg = ds.get_quote(spy, timestep="minute")
        assert q_fast_leg.price == pytest.approx(100.5)

        # snapshot_only: ivl_ms <= 0 clamped, malformed missing column, loc exception fallback
        monkeypatch.setattr(ds, "convert_timestep_str_to_timedelta", lambda _ts: (timedelta(0), "minute"))
        df_weird = pd.DataFrame({"bid": [1.0], "ask": [1.2], "missing": [False]}, index=["not-a-ts"])
        monkeypatch.setattr(thetadata_helper, "get_historical_data_snapshot_cached", lambda *a, **k: df_weird)
        ds._quote_cache = {}
        ds._snapshot_negative_cache = {}
        q_weird = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_weird.price == pytest.approx(1.1)

        # Day mode snapshot_only with non-datetime index triggers loc[start_dt:end_dt] exception fallback
        ds._timestep = "day"
        ds._quote_cache = {}
        q_weird_day = ds.get_quote(opt, timestep="minute", snapshot_only=True)
        assert q_weird_day.price == pytest.approx(1.1)

    def test_backtesting_final_90_percent_branches(self, monkeypatch):
        dt = NY_TZ.localize(datetime(2025, 1, 10, 10, 30))
        ds = _make_ds(monkeypatch, start=datetime(2025, 1, 2), end=datetime(2025, 1, 10), current_dt=dt, timestep="minute")
        spy = Asset("SPY")
        opt = Asset("SPY", asset_type="option", expiration=date(2025, 1, 17), strike=500.0, right="CALL")
        usd = Asset("USD", "forex")

        # 1) Fast-reuse: missing quotes/OHLC, OPTION_SKIP when dataset_key[0] is not an Asset, and start_buffer_ok fallback L1759-1764
        df_q_only = pd.DataFrame(
            {"bid": [100.0, 101.0], "ask": [100.2, 101.2]},
            index=pd.DatetimeIndex(["2024-12-29 15:00:00+00:00", "2025-01-11 21:00:00+00:00"], name="datetime"),
        )
        d_q = SimpleNamespace(df=df_q_only, timestep="minute", datetime_start=None, datetime_end=None)
        ds.pandas_data[(spy, usd, "minute")] = d_q
        ds._dataset_metadata[(spy, usd, "minute")] = {
            "timestep": "minute",
            "start": NY_TZ.localize(datetime(2024, 12, 29, 10, 0)),
            "end": NY_TZ.localize(datetime(2025, 1, 11, 16, 0)),
            "rows": 1,  # < requested_length=5 so cache_covers=False -> reaches L1758!
            "has_ohlc": False,
            "has_quotes": True,
        }
        # require_ohlc_data=False, require_quote_data=True -> L1764 returns None without fetching!
        monkeypatch.setattr(
            thetadata_helper,
            "get_price_data",
            lambda *a, **k: (_ for _ in ()).throw(AssertionError("should return early at L1764")),
        )
        assert ds._update_pandas_data(spy, usd, 5, "minute", start_dt=dt, require_quote_data=True, require_ohlc_data=False) is None

        # require_ohlc_data=True when has_ohlc=False -> L1761-1762 passes through to fetch!
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")]))
        ds._update_pandas_data(spy, usd, 5, "minute", start_dt=dt, require_quote_data=False, require_ohlc_data=True)

        # OPTION_SKIP when dataset_key[0] is not an Asset
        orig_keys = ds._build_dataset_keys
        monkeypatch.setattr(ds, "_build_dataset_keys", lambda a, q, t: (("NOT_AN_ASSET", usd, t), ("NOT_AN_ASSET", usd)))
        ds.pandas_data[("NOT_AN_ASSET", usd, "minute")] = SimpleNamespace(
            df=_ohlc_df([pd.Timestamp("2025-01-02 15:00:00+00:00"), pd.Timestamp("2025-01-10 21:00:00+00:00")], with_quotes=True),
            timestep="minute",
            datetime_start=NY_TZ.localize(datetime(2025, 1, 2, 10, 0)),
            datetime_end=NY_TZ.localize(datetime(2025, 1, 10, 16, 0)),
        )
        ds._dataset_metadata[("NOT_AN_ASSET", usd, "minute")] = {"timestep": "minute", "has_ohlc": True, "has_quotes": True}
        ds._update_pandas_data(opt, usd, 1, "minute", start_dt=dt, require_quote_data=True, require_ohlc_data=True)
        monkeypatch.setattr(ds, "_build_dataset_keys", orig_keys)

        # 2) Duplicate timestamps in new_df merged with existing_data + non-DatetimeIndex quote ffill
        a_dup = Asset("DUPNEW")
        df_ex = _ohlc_df([pd.Timestamp("2025-01-10 15:00:00+00:00")])
        ds.pandas_data[(a_dup, usd, "minute")] = Data(a_dup, df_ex, timestep="minute", quote=usd)
        ds._dataset_metadata[(a_dup, usd, "minute")] = {"timestep": "minute", "start": NY_TZ.localize(datetime(2025, 1, 10, 10, 0)), "end": NY_TZ.localize(datetime(2025, 1, 10, 10, 0)), "rows": 1, "has_ohlc": True, "has_quotes": False}
        df_new_dup = pd.DataFrame(
            {"open": [10.0, 10.5], "high": [11.0, 11.5], "low": [9.0, 9.5], "close": [10.2, 10.7], "volume": [10, 20]},
            index=pd.DatetimeIndex(["2025-01-10 15:00:00+00:00", "2025-01-10 15:00:00+00:00"], name="datetime"),
        )
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda *a, **k: df_new_dup.copy())
        ds._update_pandas_data(a_dup, usd, 2, "minute", start_dt=dt, require_quote_data=False)

        # Non-DatetimeIndex in quote ffill (string index -> simple ffill branch L2150-2156 -> _prep_frame converts to DatetimeIndex)
        a_str = Asset("STRIDX")
        df_o_str = pd.DataFrame(
            {"open": [10.0, 11.0], "high": [10.5, 11.5], "low": [9.5, 10.5], "close": [10.2, 11.2], "volume": [10, 20]},
            index=["2025-01-10 15:00:00+00:00", "2025-01-10 15:01:00+00:00"],
        )
        df_q_str = pd.DataFrame({"bid": [10.1], "ask": [10.3]}, index=["2025-01-10 15:00:00+00:00"])
        monkeypatch.setattr(thetadata_helper, "get_price_data", lambda asset, *a, datastyle="ohlc", **k: df_o_str.copy() if datastyle == "ohlc" else df_q_str.copy())
        ds._update_pandas_data(a_str, usd, 2, "minute", start_dt=dt, require_quote_data=True, require_ohlc_data=True)
        assert ds.pandas_data[(a_str, usd, "minute")].df["bid"].iloc[1] == pytest.approx(10.1)

        # 3) get_last_price: datalines get_iter_count raises -> falls through to series fallback; series index <= dt raises -> uses full closes
        monkeypatch.setattr(ds, "_update_pandas_data", lambda *a, **k: None)
        monkeypatch.setattr(ds, "_adjust_stale_daily_price_for_stock_split", lambda _d, v, _dt: v)
        d_dl_err = SimpleNamespace(
            df=pd.DataFrame({"open": ["bad"], "close": [88.5], "missing": ["bad"]}, index=["not-a-dt"]),
            strict_end_check=False,
            timestep="minute",
            datalines={"close": SimpleNamespace(dataline=[88.5])},
            get_iter_count=MagicMock(side_effect=RuntimeError("iter boom")),
            _intraday_state_at=lambda idx, _dt: "forming",
        )
        ds.pandas_data[(spy, usd, "minute")] = d_dl_err
        ds._data_store[(spy, usd, "minute")] = d_dl_err
        ds._last_price_cache = {}
        assert ds.get_last_price(spy, timestep="minute") == pytest.approx(88.5)

        # 4) get_price_snapshot: candidate_data lacking quotes/OHLC, datetime_end=None, bad timestep exception, 3-tuple -> 2-tuple fallback
        a_snap = Asset("SNAPX")
        ds.pandas_data[(a_snap, usd, "minute")] = SimpleNamespace(df=df_q_only, timestep="minute", datetime_end=None)  # lacks OHLC
        ds._price_snapshot_cache = {}
        assert ds.get_price_snapshot(a_snap, timestep="minute") is None

        # Option candidate lacking quotes + datetime_end=None
        ds.pandas_data[(opt, usd, "minute")] = SimpleNamespace(df=_ohlc_df([dt]), timestep="minute", datetime_end=None)
        ds._price_snapshot_cache = {}
        assert ds.get_price_snapshot(opt, timestep="minute") is None

        # 3-tuple returned by find_asset_in_data_store, only 2-tuple in pandas_data
        d_real = Data(a_snap, _ohlc_df([dt - timedelta(minutes=1), dt, dt + timedelta(minutes=1)], close_base=50.0, with_quotes=True), timestep="minute", quote=usd)
        ds.pandas_data.pop((a_snap, usd, "minute"), None)
        ds.pandas_data[(a_snap, usd)] = d_real
        monkeypatch.setattr(ds, "find_asset_in_data_store", lambda *a, **k: (a_snap, usd, "minute"))
        ds._price_snapshot_cache = {}
        assert ds.get_price_snapshot(a_snap, timestep="minute") is not None

        # Bad timestep triggers convert_timestep_str_to_timedelta except blocks
        orig_conv = ds.convert_timestep_str_to_timedelta
        monkeypatch.setattr(ds, "convert_timestep_str_to_timedelta", lambda _ts: (_ for _ in ()).throw(ValueError("bad ts")))
        ds._price_snapshot_cache = {}
        assert ds.get_price_snapshot(a_snap, timestep="weird") is not None
        monkeypatch.setattr(ds, "convert_timestep_str_to_timedelta", orig_conv)

        # 5) get_historical_prices: fast-path _finalize_day_frame returning empty + 3-tuple->2-tuple fallback + date_end/date_start errors
        monkeypatch.setattr(ds, "_day_bars_are_open_labeled", lambda *a, **k: True)
        monkeypatch.setattr(ds, "_finalize_day_frame", lambda *a, **k: pd.DataFrame())
        monkeypatch.setattr(tbp.PandasData, "_pull_source_symbol_bars", lambda *a, **k: _ohlc_df([pd.Timestamp("2025-01-02 00:00:00+00:00"), pd.Timestamp("2025-01-10 00:00:00+00:00")]))
        monkeypatch.setattr(tbp.PandasData, "get_historical_prices", lambda *a, **k: SimpleNamespace(df=_ohlc_df([dt])))
        ds._data_store[(a_snap, usd, "day")] = SimpleNamespace(
            df=_ohlc_df([pd.Timestamp("2024-12-01 00:00:00+00:00"), pd.Timestamp("2025-01-15 00:00:00+00:00")]),
            date_start=pd.Timestamp("2024-12-01 00:00:00+00:00"),
            date_end=pd.Timestamp("2025-01-15 00:00:00+00:00"),
        )
        ds.pandas_data.pop((a_snap, usd, "day"), None)
        ds.pandas_data[(a_snap, usd)] = d_real
        monkeypatch.setattr(ds, "find_asset_in_data_store", lambda *a, **k: (a_snap, usd, "day"))
        assert ds.get_historical_prices(a_snap, 2, timestep="day") is not None

        # 6) _update_cadence_from_dt exception guards + get_quote SimpleNamespace non-numeric bid/ask/price + bad timestep
        ds._cadence_last_dt = "not-a-datetime"
        ds._update_cadence_from_dt("also-not-a-datetime")

        monkeypatch.setattr(tbp.PandasData, "get_quote", lambda *a, **k: SimpleNamespace(bid="bad", ask="bad", price="bad", raw_data=None))
        monkeypatch.setenv("THETADATA_OPTION_MTM_OHLC_FALLBACK", "false")
        ds._quote_cache = {}
        q_bad_fields = ds.get_quote(opt, timestep="day")
        assert q_bad_fields.price is None

        # get_quote bad timestep triggers except in fast_data check & refresh check
        monkeypatch.setattr(ds, "convert_timestep_str_to_timedelta", lambda _ts: (_ for _ in ()).throw(ValueError("bad ts")))
        ds._quote_cache = {}
        q_bad_ts = ds.get_quote(opt, timestep="weird")
        assert q_bad_ts is not None
