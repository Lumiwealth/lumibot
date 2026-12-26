"""Comprehensive offline unit tests for databento_helper and databento_helper_polars."""

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pytest

from lumibot.entities import Asset
from lumibot.tools import databento_helper, databento_helper_polars

MODULES = [databento_helper, databento_helper_polars]
MODULE_IDS = ["pandas", "polars"]


@pytest.fixture(autouse=True)
def isolated_databento_env(tmp_path, monkeypatch):
    """Isolate cache directories and in-memory instrument definition caches."""
    pandas_cache = tmp_path / "databento_pandas"
    polars_cache = tmp_path / "databento_polars"
    pandas_cache.mkdir(parents=True, exist_ok=True)
    polars_cache.mkdir(parents=True, exist_ok=True)

    monkeypatch.setattr(databento_helper, "LUMIBOT_DATABENTO_CACHE_FOLDER", str(pandas_cache))
    monkeypatch.setattr(databento_helper_polars, "LUMIBOT_DATABENTO_CACHE_FOLDER", str(polars_cache))
    monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", True)
    monkeypatch.setattr(databento_helper_polars, "DATABENTO_AVAILABLE", True)

    databento_helper._INSTRUMENT_DEFINITION_CACHE.clear()
    databento_helper_polars._INSTRUMENT_DEFINITION_CACHE.clear()
    yield
    databento_helper._INSTRUMENT_DEFINITION_CACHE.clear()
    databento_helper_polars._INSTRUMENT_DEFINITION_CACHE.clear()


def _make_ohlcv_df(timestamps, close_start=5000.0, symbol=None, tz="UTC", index_name="ts_event"):
    idx = pd.DatetimeIndex(timestamps, name=index_name)
    if tz is not None:
        idx = idx.tz_localize(tz) if idx.tz is None else idx.tz_convert(tz)
    n = len(timestamps)
    data = {
        "open": [close_start + i for i in range(n)],
        "high": [close_start + i + 2.0 for i in range(n)],
        "low": [close_start + i - 2.0 for i in range(n)],
        "close": [close_start + i + 0.5 for i in range(n)],
        "volume": [100 + i * 10 for i in range(n)],
    }
    if symbol is not None:
        data["symbol"] = [symbol] * n
    return pd.DataFrame(data, index=idx)


class _FakeDataResult:
    def __init__(self, df: pd.DataFrame):
        self._df = df

    def to_df(self) -> pd.DataFrame:
        return self._df.copy()


# =============================================================================
# DataBentoClient tests (shared across both modules)
# =============================================================================


@pytest.mark.parametrize("mod", MODULES, ids=MODULE_IDS)
class TestDataBentoClient:
    def test_init_and_lazy_client_availability(self, mod, monkeypatch):
        monkeypatch.setattr(mod, "DATABENTO_AVAILABLE", False)
        with pytest.raises(ImportError, match="DataBento package not available"):
            mod.DataBentoClient(api_key="k")

        monkeypatch.setattr(mod, "DATABENTO_AVAILABLE", True)
        created = []

        class FakeHistorical:
            def __init__(self, key=None):
                self.key = key
                created.append(self)

        monkeypatch.setattr(mod, "Historical", FakeHistorical)
        client = mod.DataBentoClient(api_key="secret", timeout=10, max_retries=2)
        assert client._client is None
        first = client.client
        assert first.key == "secret"
        assert client.client is first
        assert len(created) == 1

        client._recreate_client()
        assert client._client is None
        second = client.client
        assert second is not first
        assert len(created) == 2

        # If DATABENTO_AVAILABLE flips to False before lazy init
        client._recreate_client()
        monkeypatch.setattr(mod, "DATABENTO_AVAILABLE", False)
        with pytest.raises(ImportError, match="DataBento package not available"):
            _ = client.client

    def test_get_available_range_success_and_failure(self, mod, monkeypatch):
        fake_hist = MagicMock()
        fake_hist.metadata.get_dataset_range.return_value = {
            "start": "2020-01-01T00:00:00Z",
            "end": "2025-06-01T00:00:00Z",
        }
        monkeypatch.setattr(mod, "Historical", lambda key=None: fake_hist)

        client = mod.DataBentoClient(api_key="k")
        assert client.get_available_range("GLBX.MDP3")["end"] == "2025-06-01T00:00:00Z"

        fake_hist.metadata.get_dataset_range.side_effect = RuntimeError("network down")
        assert client.get_available_range("GLBX.MDP3") == {}

    def test_get_historical_data_clamps_end_and_handles_return_types(self, mod, monkeypatch):
        raw_df = _make_ohlcv_df(["2025-01-02 14:30:00", "2025-01-02 14:31:00"])
        fake_hist = MagicMock()
        fake_hist.metadata.get_dataset_range.return_value = {
            "start": "2020-01-01T00:00:00Z",
            "end": "2025-01-02T15:00:00+00:00",
        }
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(raw_df)
        monkeypatch.setattr(mod, "Historical", lambda key=None: fake_hist)

        client = mod.DataBentoClient(api_key="k")
        # Request end is tz-aware and beyond available_end -> gets clamped
        result = client.get_historical_data(
            dataset="GLBX.MDP3",
            symbols="MESH5",
            schema="ohlcv-1m",
            start=datetime(2025, 1, 2, 14, 0, tzinfo=timezone.utc),
            end=datetime(2025, 1, 5, 16, 0, tzinfo=timezone.utc),
        )
        assert len(result) == 2
        called_end = fake_hist.timeseries.get_range.call_args.kwargs["end"]
        assert pd.Timestamp(called_end) == pd.Timestamp("2025-01-02 15:00:00")

        # Request end within available range and data returned without to_df()
        fake_hist.timeseries.get_range.return_value = [
            {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 50}
        ]
        result2 = client.get_historical_data(
            dataset="GLBX.MDP3",
            symbols="MESH5",
            schema="ohlcv-1m",
            start=datetime(2025, 1, 2, 14, 0),
            end=datetime(2025, 1, 2, 14, 30),
        )
        assert isinstance(result2, pd.DataFrame)
        assert len(result2) == 1
        assert fake_hist.timeseries.get_range.call_args.kwargs["end"] == datetime(2025, 1, 2, 14, 30)

    def test_get_historical_data_auth_retry_and_exhaustion(self, mod, monkeypatch):
        raw_df = _make_ohlcv_df(["2025-01-02 14:30:00"])
        calls = {"n": 0, "created": 0}

        def make_hist(key=None):
            calls["created"] += 1
            hist = MagicMock()
            hist.metadata.get_dataset_range.return_value = {}

            def get_range(**kwargs):
                calls["n"] += 1
                if calls["n"] == 1:
                    raise RuntimeError("401 Unauthorized token expired")
                return _FakeDataResult(raw_df)

            hist.timeseries.get_range.side_effect = get_range
            return hist

        monkeypatch.setattr(mod, "Historical", make_hist)
        client = mod.DataBentoClient(api_key="k", max_retries=2)
        df = client.get_historical_data("GLBX.MDP3", "MESH5", "ohlcv-1m", "2025-01-02", "2025-01-03")
        assert len(df) == 1
        assert calls["created"] == 2

        # Exhaust retries on persistent 403 Forbidden
        def make_failing_hist(key=None):
            hist = MagicMock()
            hist.metadata.get_dataset_range.return_value = {}
            hist.timeseries.get_range.side_effect = RuntimeError("403 Forbidden")
            return hist

        monkeypatch.setattr(mod, "Historical", make_failing_hist)
        client2 = mod.DataBentoClient(api_key="k", max_retries=1)
        with pytest.raises(mod.DataBentoAuthenticationError, match="authentication failed"):
            client2.get_historical_data("GLBX.MDP3", "MESH5", "ohlcv-1m", "2025-01-02", "2025-01-03")

    def test_get_historical_data_non_auth_error_fails_fast(self, mod, monkeypatch):
        fake_hist = MagicMock()
        fake_hist.metadata.get_dataset_range.return_value = {}
        fake_hist.timeseries.get_range.side_effect = ValueError("invalid dataset parameter")
        monkeypatch.setattr(mod, "Historical", lambda key=None: fake_hist)

        client = mod.DataBentoClient(api_key="k", max_retries=3)
        with pytest.raises(ValueError, match="invalid dataset parameter"):
            client.get_historical_data("GLBX.MDP3", "MESH5", "ohlcv-1m", "2025-01-02", "2025-01-03")
        assert fake_hist.timeseries.get_range.call_count == 1

    @pytest.mark.xfail(
        strict=True,
        reason="Known DataBentoClient defect: late `from datetime import timedelta` triggers UnboundLocalError when reference_date=None.",
    )
    def test_get_instrument_definition_default_reference_date(self, mod, monkeypatch):
        fake_hist = MagicMock()
        monkeypatch.setattr(mod, "Historical", lambda key=None: fake_hist)
        client = mod.DataBentoClient(api_key="k")
        def_df = pd.DataFrame([{"unit_of_measure_qty": 5.0, "expiration": "2025-03-21T00:00:00Z"}])
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(def_df)
        result = client.get_instrument_definition("GLBX.MDP3", "MESH5")
        assert result is not None and result["unit_of_measure_qty"] == 5.0

    def test_get_instrument_definition_all_date_types_and_edges(self, mod, monkeypatch):
        fake_hist = MagicMock()
        monkeypatch.setattr(mod, "Historical", lambda key=None: fake_hist)
        client = mod.DataBentoClient(api_key="k")

        # 2. reference_date as datetime + to_df() with unit_of_measure_qty
        def_df = pd.DataFrame([{"unit_of_measure_qty": 5.0, "expiration": "2025-03-21T00:00:00Z"}])
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(def_df)
        d2 = client.get_instrument_definition("GLBX.MDP3", "MESH5", reference_date=datetime(2025, 2, 10, 9, 30))
        assert d2["unit_of_measure_qty"] == 5.0
        assert fake_hist.timeseries.get_range.call_args.kwargs["start"] == "2025-02-10"
        assert fake_hist.timeseries.get_range.call_args.kwargs["end"] == "2025-02-11"

        # 3. reference_date as date object, raw list return (no to_df), without unit_of_measure_qty
        fake_hist.timeseries.get_range.return_value = [{"min_price_increment": 0.25}]
        d3 = client.get_instrument_definition("GLBX.MDP3", "MESH5", reference_date=date(2025, 2, 12))
        assert d3 == {"min_price_increment": 0.25}
        assert fake_hist.timeseries.get_range.call_args.kwargs["start"] == "2025-02-12"
        assert fake_hist.timeseries.get_range.call_args.kwargs["end"] == "2025-02-13"

        # 4. reference_date as string + empty DataFrame -> returns None
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(pd.DataFrame())
        assert client.get_instrument_definition("GLBX.MDP3", "MESH5", reference_date="2025-02-14") is None
        assert fake_hist.timeseries.get_range.call_args.kwargs["end"] == "2025-02-15"

        # 5. Exception -> returns None
        fake_hist.timeseries.get_range.side_effect = RuntimeError("boom")
        assert client.get_instrument_definition("GLBX.MDP3", "MESH5", reference_date="2025-02-14") is None


# =============================================================================
# Symbol, dataset, schema, filename tests (shared across both modules)
# =============================================================================


@pytest.mark.parametrize("mod", MODULES, ids=MODULE_IDS)
class TestSymbolDatasetSchemaHelpers:
    def test_convert_to_databento_format(self, mod):
        assert mod._convert_to_databento_format("MESU25") == "MESU5"
        assert mod._convert_to_databento_format("ESH24") == "ESH4"
        assert mod._convert_to_databento_format("MESH5") == "MESH5"
        assert mod._convert_to_databento_format("SPY") == "SPY"
        assert mod._convert_to_databento_format("MOCKED_CONTRACT", "MES") == "MESKT"
        assert mod._convert_to_databento_format("CENTRALIZED_RESULT", "ES") == "ESNT"
        # Mismatched asset_symbol falls through
        assert mod._convert_to_databento_format("MOCKED_CONTRACT", "OTHER") == "MOCKED_CONTRACT"

    def test_generate_databento_symbol_alternatives(self, mod):
        assert mod._generate_databento_symbol_alternatives("MES", "MESH24") == ["MESH4"]
        assert mod._generate_databento_symbol_alternatives("ES", "CENTRALIZED_RESULT") == ["ESNT"]
        assert mod._generate_databento_symbol_alternatives("MES", "MOCKED_CONTRACT") == ["MESKT"]
        # Short/unexpected contract format -> returned as-is
        assert mod._generate_databento_symbol_alternatives("MES", "MESH4") == ["MESH4"]

    def test_format_futures_symbol_for_databento(self, mod, monkeypatch):
        # 1. Symbol already contains contract month/year
        already = Asset("MESZ5", asset_type=Asset.AssetType.FUTURE)
        assert mod._format_futures_symbol_for_databento(already) == "MESZ5"

        # 2. CONT_FUTURE with and without reference_date
        cont = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        monkeypatch.setattr(
            Asset,
            "resolve_continuous_futures_contract",
            lambda self, reference_date=None, year_digits=1: f"{self.symbol}H25",
        )
        assert mod._format_futures_symbol_for_databento(cont, reference_date=datetime(2025, 1, 15)) == "MESH25"
        assert mod._format_futures_symbol_for_databento(cont, reference_date=None) == "MESH5"

        # 3. FUTURE with explicit expiration
        fut_exp = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 12, 19))
        assert mod._format_futures_symbol_for_databento(fut_exp) == "MESZ25"

        # 4. FUTURE without expiration -> auto-resolved as continuous future
        fut_no_exp = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        assert mod._format_futures_symbol_for_databento(fut_no_exp, reference_date=datetime(2025, 1, 15)) == "ESH25"
        assert mod._format_futures_symbol_for_databento(fut_no_exp, reference_date=None) == "ESH5"

        # 5. Non-futures asset -> raw symbol
        stock = Asset("aapl", asset_type=Asset.AssetType.STOCK)
        assert mod._format_futures_symbol_for_databento(stock) == "AAPL"

    def test_determine_dataset_and_schema(self, mod):
        assert mod._determine_databento_dataset_from_symbol("MES") == "GLBX.MDP3"
        assert mod._determine_databento_dataset_from_symbol("CL") == "GLBX.MDP3"

        fut = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        assert mod._determine_databento_dataset(fut, venue="CME") == "GLBX.MDP3"
        assert mod._determine_databento_dataset(fut, venue="CBOT") == "GLBX.MDP3"
        assert mod._determine_databento_dataset(fut, venue="ICE") == "IFEU.IMPACT"
        assert mod._determine_databento_dataset(fut, venue="OTHER") == "GLBX.MDP3"
        assert mod._determine_databento_dataset(fut, venue=None) == "GLBX.MDP3"

        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        assert mod._determine_databento_dataset(stock) == "XNAS.ITCH"

        crypto = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        assert mod._determine_databento_dataset(crypto) == "GLBX.MDP3"

        assert mod._determine_databento_schema("minute") == "ohlcv-1m"
        assert mod._determine_databento_schema("1m") == "ohlcv-1m"
        assert mod._determine_databento_schema("hour") == "ohlcv-1h"
        assert mod._determine_databento_schema("1h") == "ohlcv-1h"
        assert mod._determine_databento_schema("day") == "ohlcv-1d"
        assert mod._determine_databento_schema("1day") == "ohlcv-1d"
        assert mod._determine_databento_schema("unknown") == "ohlcv-1m"

    def test_build_cache_filename(self, mod):
        fut = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
        p_min = mod._build_cache_filename(
            fut,
            datetime(2025, 1, 2, 9, 30),
            datetime(2025, 1, 3, 16, 0),
            "minute",
        )
        assert p_min.name == "MES_20250321_minute_202501020930_202501031600.parquet"

        p_day = mod._build_cache_filename(
            fut,
            date(2025, 1, 2),
            date(2025, 1, 10),
            "day",
            symbol_override="MESH5",
        )
        assert p_day.name == "MESH5_day_20250102_20250110.parquet"


# =============================================================================
# Cache, UTC normalization, DataFrame normalization, front-month filtering
# =============================================================================


@pytest.mark.parametrize("mod", MODULES, ids=MODULE_IDS)
class TestCacheAndNormalization:
    def test_ensure_datetime_index_utc(self, mod):
        # Naive DatetimeIndex with no name
        df_naive = pd.DataFrame(
            {"close": [1.0]},
            index=pd.DatetimeIndex(["2025-01-02 14:30:00"]),
        )
        res = mod._ensure_datetime_index_utc(df_naive)
        assert str(res.index.tz) == "UTC"
        assert res.index.name == "datetime"

        # Non-UTC DatetimeIndex
        df_ny = pd.DataFrame(
            {"close": [1.0]},
            index=pd.DatetimeIndex(["2025-01-02 09:30:00"], tz="America/New_York", name="ts_event"),
        )
        res_ny = mod._ensure_datetime_index_utc(df_ny)
        assert str(res_ny.index.tz) == "UTC"
        assert res_ny.index[0].hour == 14

        # Non-DatetimeIndex left alone
        df_int = pd.DataFrame({"close": [1.0]}, index=[0])
        assert isinstance(mod._ensure_datetime_index_utc(df_int).index, pd.Index)

    def test_save_and_load_cache_variants_and_corrupted(self, mod, tmp_path, monkeypatch):
        missing = tmp_path / "does_not_exist.parquet"
        assert mod._load_cache(missing) is None

        # Normal save & reload (with DatetimeIndex)
        df = _make_ohlcv_df(["2025-01-02 14:30:00", "2025-01-02 14:31:00"], tz=None)
        cache_path = tmp_path / "sub" / "ok.parquet"
        mod._save_cache(df, cache_path)
        loaded = mod._load_cache(cache_path)
        assert loaded is not None
        assert len(loaded) == 2
        if mod is databento_helper:
            assert str(loaded.index.tz) == "UTC"
        else:
            # In databento_helper_polars, _save_cache resets index to 'datetime' (tz-aware),
            # which select_dtypes(include=['datetime64']) does not match in _load_cache.
            assert "datetime" in loaded.columns

        # Parquet saved with DatetimeIndex directly (no reset_index)
        idx_path = tmp_path / "direct_dt_index.parquet"
        df.to_parquet(idx_path, engine="pyarrow")
        loaded_idx = mod._load_cache(idx_path)
        assert isinstance(loaded_idx.index, pd.DatetimeIndex)
        assert str(loaded_idx.index.tz) == "UTC"

        # Parquet with no datetime columns at all
        no_dt_path = tmp_path / "no_dt.parquet"
        pd.DataFrame({"close": [10.0, 11.0]}).to_parquet(no_dt_path, engine="pyarrow")
        loaded_no_dt = mod._load_cache(no_dt_path)
        assert len(loaded_no_dt) == 2

        # Save non-DatetimeIndex df
        mod._save_cache(pd.DataFrame({"close": [1.0]}), tmp_path / "plain.parquet")

        # Parquet with ts_event column explicitly
        ts_path = tmp_path / "with_ts_event.parquet"
        df_ts = pd.DataFrame({
            "ts_event": pd.to_datetime(["2025-01-02 15:00:00", "2025-01-02 15:01:00"]),
            "close": [100.0, 101.0],
        })
        df_ts.to_parquet(ts_path, engine="pyarrow")
        loaded_ts = mod._load_cache(ts_path)
        assert len(loaded_ts) == 2
        assert str(loaded_ts.index.tz) == "UTC"

        # Parquet with generic naive datetime64 column (not named ts_event) and RangeIndex
        dt_path = tmp_path / "with_other_dt.parquet"
        df_dt = pd.DataFrame({
            "bar_time": pd.to_datetime(["2025-01-02 15:00:00"]),
            "close": [100.0],
        })
        df_dt.to_parquet(dt_path, engine="pyarrow")
        loaded_dt = mod._load_cache(dt_path)
        assert isinstance(loaded_dt.index, pd.DatetimeIndex)
        assert str(loaded_dt.index.tz) == "UTC"

        # Corrupted parquet -> returns None and unlinks file
        bad_path = tmp_path / "corrupt.parquet"
        bad_path.write_bytes(b"not a parquet file")
        assert mod._load_cache(bad_path) is None
        assert not bad_path.exists()

        # _save_cache error handling
        monkeypatch.setattr(pd.DataFrame, "to_parquet", MagicMock(side_effect=OSError("disk full")))
        mod._save_cache(df, tmp_path / "fail.parquet")

    def test_normalize_databento_dataframe(self, mod):
        # Empty df
        empty = pd.DataFrame()
        assert mod._normalize_databento_dataframe(empty).empty

        # String 'timestamp' column, missing 'high' and 'volume', unsorted, non-numeric 'open'
        raw = pd.DataFrame({
            "timestamp": ["2025-01-02 14:35:00", "2025-01-02 14:30:00"],
            "open": ["bad", "100.0"],
            "low": [98.0, 99.0],
            "close": [101.0, 100.5],
        })
        norm = mod._normalize_databento_dataframe(raw)
        assert list(norm.index) == sorted(norm.index)
        assert str(norm.index.tz) == "UTC"
        assert norm["volume"].tolist() == [0, 0]
        assert pd.isna(norm["high"]).all()
        assert pd.isna(norm.iloc[1]["open"])
        assert norm.iloc[0]["open"] == 100.0

        # 'time' column already datetime64
        raw_time = pd.DataFrame({
            "time": pd.to_datetime(["2025-01-02 14:30:00"]),
            "open": [10.0], "high": [11.0], "low": [9.0], "close": [10.5], "volume": [5],
        })
        norm_t = mod._normalize_databento_dataframe(raw_time)
        assert len(norm_t) == 1

        # No timestamp column and non-DatetimeIndex
        raw_no_ts = pd.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10]})
        norm_no_ts = mod._normalize_databento_dataframe(raw_no_ts)
        assert len(norm_no_ts) == 1

    def test_filter_front_month_rows_pandas(self, mod):
        # Empty / missing symbol / schedule=None shortcuts
        empty = pd.DataFrame()
        assert mod._filter_front_month_rows_pandas(empty, [("MESH5", None, None)]).empty
        no_sym = _make_ohlcv_df(["2025-01-02 14:30:00"])
        assert len(mod._filter_front_month_rows_pandas(no_sym, [("MESH5", None, None)])) == 1
        with_sym = _make_ohlcv_df(["2025-01-02 14:30:00"], symbol="MESH5")
        assert len(mod._filter_front_month_rows_pandas(with_sym, None)) == 1

        # UTC tz-aware df with mixed naive and tz-aware schedule bounds
        df1 = _make_ohlcv_df(["2025-03-10 14:00:00", "2025-03-15 14:00:00"], close_start=5000.0, symbol="MESH5")
        df2 = _make_ohlcv_df(["2025-03-10 14:00:00", "2025-03-15 14:00:00"], close_start=5050.0, symbol="MESM5")
        combined = pd.concat([df1, df2]).sort_index()
        schedule = [
            ("MESH5", datetime(2025, 3, 1, 0, 0), datetime(2025, 3, 13, 0, 0, tzinfo=timezone.utc)),
            ("MESM5", datetime(2025, 3, 13, 0, 0, tzinfo=timezone.utc), None),
        ]
        filtered = mod._filter_front_month_rows_pandas(combined, schedule)
        assert len(filtered) == 2
        assert filtered["symbol"].tolist() == ["MESH5", "MESM5"]

        # Schedule matches nothing -> falls back to original df
        no_match = mod._filter_front_month_rows_pandas(combined, [("MESZ9", None, None)])
        assert len(no_match) == len(combined)

        # Tz-naive df with tz-aware schedule bounds
        df_naive = combined.copy()
        df_naive.index = df_naive.index.tz_localize(None)
        filtered_naive = mod._filter_front_month_rows_pandas(df_naive, schedule)
        assert len(filtered_naive) == 2
        assert filtered_naive["symbol"].tolist() == ["MESH5", "MESM5"]


# =============================================================================
# Multiplier fetch tests (shared across both modules)
# =============================================================================


@pytest.mark.parametrize("mod", MODULES, ids=MODULE_IDS)
class TestMultiplierFetch:
    def test_fetch_and_update_futures_multiplier_all_branches(self, mod):
        client = MagicMock()

        # 1. Non-futures asset -> skipped
        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        mod._fetch_and_update_futures_multiplier(client, stock, "AAPL")
        client.get_instrument_definition.assert_not_called()

        # 2. Multiplier already != 1 -> skipped
        fut_preset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
        mod._fetch_and_update_futures_multiplier(client, fut_preset, "MESH5")
        client.get_instrument_definition.assert_not_called()

        # 3. Cache hit with unit_of_measure_qty
        mod._INSTRUMENT_DEFINITION_CACHE[("MESH5", "GLBX.MDP3")] = {"unit_of_measure_qty": 5}
        fut_cached = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        mod._fetch_and_update_futures_multiplier(client, fut_cached, "MESH5")
        assert fut_cached.multiplier == 5
        client.get_instrument_definition.assert_not_called()

        # 4. Cache entry missing unit_of_measure_qty -> falls through to fetch
        mod._INSTRUMENT_DEFINITION_CACHE[("MESM5", "GLBX.MDP3")] = {"other": 1}
        client.get_instrument_definition.return_value = {
            "unit_of_measure_qty": 50,
            "expiration": "2025-06-20T00:00:00Z",
        }
        fut_fetch = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        mod._fetch_and_update_futures_multiplier(client, fut_fetch, "MESM5")
        assert fut_fetch.multiplier == 50
        assert fut_fetch.expiration == date(2025, 6, 20)

        # 5. Definition missing unit_of_measure_qty + unparseable expiration
        client.get_instrument_definition.return_value = {"expiration": "not-a-date"}
        fut_bad_exp = Asset("NQ", asset_type=Asset.AssetType.FUTURE)
        mod._fetch_and_update_futures_multiplier(client, fut_bad_exp, "NQH5")
        assert fut_bad_exp.multiplier == 1
        assert fut_bad_exp.expiration is None

        # 6. Definition returned None
        client.get_instrument_definition.return_value = None
        fut_none = Asset("RTY", asset_type=Asset.AssetType.CONT_FUTURE)
        mod._fetch_and_update_futures_multiplier(client, fut_none, "RTYH5")
        assert fut_none.multiplier == 1


# =============================================================================
# get_price_data_from_databento tests (shared across both modules)
# =============================================================================


@pytest.mark.parametrize("mod", MODULES, ids=MODULE_IDS)
class TestGetPriceDataFromDataBento:
    def test_unavailable_returns_none(self, mod, monkeypatch):
        monkeypatch.setattr(mod, "DATABENTO_AVAILABLE", False)
        asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        res = mod.get_price_data_from_databento("k", asset, datetime(2025, 1, 2), datetime(2025, 1, 3))
        assert res is None

    def test_cont_future_fetch_cache_and_roll_schedule(self, mod, monkeypatch):
        asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        start = datetime(2025, 3, 10, 14, 0, tzinfo=timezone.utc)
        end = datetime(2025, 3, 16, 14, 0, tzinfo=timezone.utc)

        monkeypatch.setattr(mod.futures_roll, "resolve_symbols_for_range", lambda *a, **k: ["MESM5"])
        # front_symbol not in symbols -> triggers symbols.insert(0, front_symbol)
        monkeypatch.setattr(mod.futures_roll, "resolve_symbol_for_datetime", lambda *a, **k: "MESH5")
        monkeypatch.setattr(
            mod.futures_roll,
            "build_roll_schedule",
            lambda *a, **k: [
                ("MESH5", datetime(2025, 3, 10, 0, 0, tzinfo=timezone.utc), datetime(2025, 3, 13, 0, 0, tzinfo=timezone.utc)),
                ("MESM5", datetime(2025, 3, 13, 0, 0, tzinfo=timezone.utc), datetime(2025, 3, 20, 0, 0, tzinfo=timezone.utc)),
            ],
        )

        hist_calls = []

        class FakeClient:
            def __init__(self, api_key):
                self.api_key = api_key

            def get_instrument_definition(self, dataset, symbol, reference_date=None):
                return {"unit_of_measure_qty": 5}

            def get_historical_data(self, dataset, symbols, schema, start, end, **kwargs):
                hist_calls.append(symbols)
                if symbols == "MESH5":
                    return _make_ohlcv_df(["2025-03-10 14:30:00", "2025-03-15 14:30:00"], close_start=5000.0)
                return _make_ohlcv_df(["2025-03-10 14:30:00", "2025-03-15 14:30:00"], close_start=5100.0)

        monkeypatch.setattr(mod, "DataBentoClient", FakeClient)

        res = mod.get_price_data_from_databento("k", asset, start, end, timestep="minute")
        assert res is not None
        assert asset.multiplier == 5
        assert hist_calls == ["MESH5", "MESM5"]
        if isinstance(res, pl.DataFrame):
            assert res.height == 2
            assert "symbol" not in res.columns
            assert res["close"].to_list() == [5000.5, 5101.5]
        else:
            assert len(res) == 2
            assert "symbol" not in res.columns
            assert res["close"].tolist() == [5000.5, 5101.5]

        # Second call uses cache -> no additional historical API calls
        hist_calls.clear()
        res_cached = mod.get_price_data_from_databento("k", asset, start, end, timestep="minute")
        assert res_cached is not None
        assert hist_calls == []

        # force_cache_update=True -> bypasses cache and re-fetches
        res_forced = mod.get_price_data_from_databento("k", asset, start, end, timestep="minute", force_cache_update=True)
        assert res_forced is not None
        assert hist_calls == ["MESH5", "MESM5"]

    def test_future_without_expiration_and_specific_future_and_end_le_start(self, mod, monkeypatch):
        # 1. FUTURE with no expiration treated as CONT_FUTURE + end <= start for hour and day schemas
        fut_no_exp = Asset("MES", asset_type=Asset.AssetType.FUTURE)
        monkeypatch.setattr(mod.futures_roll, "resolve_symbols_for_range", lambda *a, **k: ["MESH5"])
        monkeypatch.setattr(mod.futures_roll, "resolve_symbol_for_datetime", lambda *a, **k: "MESH5")
        monkeypatch.setattr(mod.futures_roll, "build_roll_schedule", lambda *a, **k: [])

        captured_ends = []

        class FakeClient:
            def __init__(self, api_key):
                pass

            def get_instrument_definition(self, *a, **k):
                return {"unit_of_measure_qty": 5}

            def get_historical_data(self, dataset, symbols, schema, start, end, **kwargs):
                captured_ends.append((schema, start, end))
                return _make_ohlcv_df(["2025-01-02 14:00:00"], close_start=5000.0)

        monkeypatch.setattr(mod, "DataBentoClient", FakeClient)

        t0 = datetime(2025, 1, 2, 14, 0)
        for ts, expected_delta in [("minute", timedelta(minutes=1)), ("hour", timedelta(hours=1)), ("day", timedelta(days=1))]:
            res = mod.get_price_data_from_databento("k", fut_no_exp, t0, t0, timestep=ts, force_cache_update=True)
            assert res is not None
            _, s_used, e_used = captured_ends[-1]
            assert e_used == s_used + expected_delta

        # 2. Specific FUTURE with expiration
        fut_exp = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 3, 21))
        res_exp = mod.get_price_data_from_databento("k", fut_exp, t0, t0 + timedelta(hours=1), timestep="minute")
        assert res_exp is not None

    def test_error_paths_auth_generic_empty_and_client_init(self, mod, monkeypatch):
        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        t0 = datetime(2025, 1, 2, 14, 0)
        t1 = datetime(2025, 1, 2, 15, 0)
        monkeypatch.setattr(mod.futures_roll, "build_roll_schedule", lambda *a, **k: [])

        # 1. Multiplier client fails, data client also fails -> returns None
        monkeypatch.setattr(mod, "DataBentoClient", MagicMock(side_effect=RuntimeError("init fail")))
        assert mod.get_price_data_from_databento("k", stock, t0, t1) is None

        # 2. DataBentoAuthenticationError re-raises
        class AuthFailClient:
            def __init__(self, api_key):
                pass

            def get_instrument_definition(self, *a, **k):
                return None

            def get_historical_data(self, *a, **k):
                raise mod.DataBentoAuthenticationError("bad key")

        monkeypatch.setattr(mod, "DataBentoClient", AuthFailClient)
        with pytest.raises(mod.DataBentoAuthenticationError, match="bad key"):
            mod.get_price_data_from_databento("k", stock, t0, t1)

        # 3. Non-auth exception in get_historical_data -> returns None
        class GenericFailClient:
            def __init__(self, api_key):
                pass

            def get_instrument_definition(self, *a, **k):
                return None

            def get_historical_data(self, *a, **k):
                raise RuntimeError("transient error")

        monkeypatch.setattr(mod, "DataBentoClient", GenericFailClient)
        assert mod.get_price_data_from_databento("k", stock, t0, t1) is None

        # 4. Empty DataFrame returned -> returns None
        class EmptyClient:
            def __init__(self, api_key):
                pass

            def get_instrument_definition(self, *a, **k):
                return None

            def get_historical_data(self, *a, **k):
                return pd.DataFrame()

        monkeypatch.setattr(mod, "DataBentoClient", EmptyClient)
        assert mod.get_price_data_from_databento("k", stock, t0, t1) is None


# =============================================================================
# get_last_price_from_databento tests (shared across both modules)
# =============================================================================


@pytest.mark.parametrize("mod", MODULES, ids=MODULE_IDS)
class TestGetLastPriceFromDataBento:
    def test_unavailable_and_cont_future_none_resolution(self, mod, monkeypatch):
        asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        monkeypatch.setattr(mod, "DATABENTO_AVAILABLE", False)
        assert mod.get_last_price_from_databento("k", asset) is None

        monkeypatch.setattr(mod, "DATABENTO_AVAILABLE", True)
        monkeypatch.setattr(Asset, "resolve_continuous_futures_contract", lambda self, **k: None)
        monkeypatch.setattr(mod, "_format_futures_symbol_for_databento", lambda *a, **k: None)
        assert mod.get_last_price_from_databento("k", asset) is None

    def test_range_formats_and_successful_last_price(self, mod, monkeypatch):
        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        cont = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        monkeypatch.setattr(Asset, "resolve_continuous_futures_contract", lambda self, **k: "MESH25")

        df_ok = pd.DataFrame({"close": [5010.25, 5012.75]})

        range_variants = [
            SimpleNamespace(end=pd.Timestamp("2025-01-02 15:00:00", tz="UTC")),
            SimpleNamespace(end=pd.Timestamp("2025-01-02 15:00:00")),
            SimpleNamespace(end="2025-01-02 15:00:00"),
            {"end": "2025-01-02 15:00:00"},
            {"unexpected": "format"},
        ]

        for idx, rv in enumerate(range_variants):
            fake_hist = MagicMock()
            fake_hist.metadata.get_dataset_range.return_value = rv
            if idx % 2 == 0:
                fake_hist.timeseries.get_range.return_value = _FakeDataResult(df_ok)
            else:
                fake_hist.timeseries.get_range.return_value = [{"close": 5012.75}]
            monkeypatch.setattr(mod, "Historical", lambda key: fake_hist)

            target_asset = cont if idx == 0 else stock
            price = mod.get_last_price_from_databento("k", target_asset)
            assert price == pytest.approx(5012.75)

        # get_dataset_range raises -> falls back to now - 1 day and still succeeds
        fake_hist = MagicMock()
        fake_hist.metadata.get_dataset_range.side_effect = RuntimeError("meta error")
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(df_ok)
        monkeypatch.setattr(mod, "Historical", lambda key: fake_hist)
        assert mod.get_last_price_from_databento("k", stock) == pytest.approx(5012.75)

    def test_failure_and_empty_branches(self, mod, monkeypatch):
        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)

        # 1. None data returned
        fake_hist = MagicMock()
        fake_hist.metadata.get_dataset_range.return_value = {"end": "2025-01-02 15:00:00"}
        fake_hist.timeseries.get_range.return_value = None
        monkeypatch.setattr(mod, "Historical", lambda key: fake_hist)
        assert mod.get_last_price_from_databento("k", stock) is None

        # 2. Empty DataFrame
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(pd.DataFrame())
        assert mod.get_last_price_from_databento("k", stock) is None

        # 3. Missing 'close' column / all-NaN close
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(pd.DataFrame({"open": [1.0]}))
        assert mod.get_last_price_from_databento("k", stock) is None

        fake_hist.timeseries.get_range.return_value = _FakeDataResult(pd.DataFrame({"close": [float("nan")]}))
        assert mod.get_last_price_from_databento("k", stock) is None

        # 4. Symbology error vs generic error
        fake_hist.timeseries.get_range.side_effect = RuntimeError("symbology_invalid_request: none of the symbols could be resolved")
        assert mod.get_last_price_from_databento("k", stock) is None

        fake_hist.timeseries.get_range.side_effect = RuntimeError("timeout")
        assert mod.get_last_price_from_databento("k", stock) is None

        # 5. Outer Historical() constructor failure
        monkeypatch.setattr(mod, "Historical", MagicMock(side_effect=RuntimeError("bad auth")))
        assert mod.get_last_price_from_databento("k", stock) is None


# =============================================================================
# Module-specific tests (pandas-only and polars-only branches)
# =============================================================================


class TestPandasSpecificBranches:
    def test_auto_expiry_future_format_branch(self, monkeypatch):
        fut = Asset("MES", asset_type=Asset.AssetType.FUTURE)
        fut.auto_expiry = Asset.AutoExpiry.FRONT_MONTH
        monkeypatch.setattr(Asset, "resolve_continuous_futures_contract", lambda self, **k: "MESH5")
        assert databento_helper._format_futures_symbol_for_databento(fut, reference_date=datetime(2025, 1, 10)) == "MESH5"

    def test_last_price_with_reference_date_and_tz_aware_dict_end(self, monkeypatch):
        cont = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
        monkeypatch.setattr(Asset, "resolve_continuous_futures_contract", lambda self, **k: "MESH25")
        fake_hist = MagicMock()
        fake_hist.metadata.get_dataset_range.return_value = {"end": "2025-01-02T15:00:00Z"}
        fake_hist.timeseries.get_range.return_value = _FakeDataResult(pd.DataFrame({"close": [5200.0]}))
        monkeypatch.setattr(databento_helper, "Historical", lambda key: fake_hist)
        price = databento_helper.get_last_price_from_databento("k", cont, reference_date=datetime(2025, 1, 2))
        assert price == pytest.approx(5200.0)


class TestPolarsSpecificBranches:
    def test_filter_front_month_rows_polars(self):
        # Empty / missing symbol / schedule=None
        assert databento_helper_polars._filter_front_month_rows_polars(pd.DataFrame(), [("MESH5", None, None)]).empty
        no_sym = _make_ohlcv_df(["2025-03-10 14:00:00"])
        assert len(databento_helper_polars._filter_front_month_rows_polars(no_sym, [("MESH5", None, None)])) == 1
        with_sym = _make_ohlcv_df(["2025-03-10 14:00:00"], symbol="MESH5")
        assert len(databento_helper_polars._filter_front_month_rows_polars(with_sym, None)) == 1

        # UTC tz-aware df with naive & tz-aware bounds
        df1 = _make_ohlcv_df(["2025-03-10 14:00:00", "2025-03-15 14:00:00"], close_start=5000.0, symbol="MESH5", index_name="datetime")
        df2 = _make_ohlcv_df(["2025-03-10 14:00:00", "2025-03-15 14:00:00"], close_start=5050.0, symbol="MESM5", index_name="datetime")
        combined = pd.concat([df1, df2]).sort_index()
        schedule = [
            ("MESH5", datetime(2025, 3, 1, 0, 0), datetime(2025, 3, 13, 0, 0, tzinfo=timezone.utc)),
            ("MESM5", datetime(2025, 3, 13, 0, 0, tzinfo=timezone.utc), datetime(2025, 3, 20, 0, 0)),
        ]
        filtered = databento_helper_polars._filter_front_month_rows_polars(combined, schedule)
        assert len(filtered) == 2
        assert filtered["symbol"].tolist() == ["MESH5", "MESM5"]

        # Schedule matches nothing -> falls back to original df
        no_match = databento_helper_polars._filter_front_month_rows_polars(combined, [("MESZ9", None, None)])
        assert len(no_match) == len(combined)

        # Tz-naive df with tz-aware and naive schedule bounds
        df_naive = combined.copy()
        df_naive.index = df_naive.index.tz_localize(None)
        filtered_naive = databento_helper_polars._filter_front_month_rows_polars(df_naive, schedule)
        assert len(filtered_naive) == 2
        assert filtered_naive["symbol"].tolist() == ["MESH5", "MESM5"]

    def test_ensure_polars_datetime_timezone_and_precision(self):
        # Missing column
        df_no_col = pl.DataFrame({"close": [1.0]})
        assert databento_helper_polars._ensure_polars_datetime_timezone(df_no_col).equals(df_no_col)
        assert databento_helper_polars._ensure_polars_datetime_precision(df_no_col).equals(df_no_col)

        # Non-datetime column
        df_int = pl.DataFrame({"datetime": [1, 2], "close": [1.0, 2.0]})
        assert databento_helper_polars._ensure_polars_datetime_timezone(df_int).equals(df_int)
        assert databento_helper_polars._ensure_polars_datetime_precision(df_int).equals(df_int)

        # Naive microsecond datetime -> UTC + nanosecond
        df_naive_us = pl.DataFrame({
            "datetime": [datetime(2025, 1, 2, 14, 30)],
            "close": [100.0],
        }).with_columns(pl.col("datetime").cast(pl.Datetime("us")))
        tz_fixed = databento_helper_polars._ensure_polars_datetime_timezone(df_naive_us)
        assert tz_fixed.schema["datetime"].time_zone == "UTC"
        # Calling again on tz-aware returns unchanged
        assert databento_helper_polars._ensure_polars_datetime_timezone(tz_fixed).schema["datetime"].time_zone == "UTC"

        prec_fixed = databento_helper_polars._ensure_polars_datetime_precision(tz_fixed, time_unit="ns")
        assert prec_fixed.schema["datetime"] == pl.Datetime("ns", "UTC")
        # Already matching target dtype -> unchanged
        assert databento_helper_polars._ensure_polars_datetime_precision(prec_fixed, time_unit="ns").schema["datetime"] == pl.Datetime("ns", "UTC")

    def test_return_polars_false_wrapper_and_reset_index_edge_cases(self, monkeypatch):
        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        t0 = datetime(2025, 1, 2, 14, 0)
        t1 = datetime(2025, 1, 2, 15, 0)
        monkeypatch.setattr(databento_helper_polars.futures_roll, "build_roll_schedule", lambda *a, **k: [])

        class FakeClient:
            def __init__(self, api_key):
                pass

            def get_instrument_definition(self, *a, **k):
                return None

            def get_historical_data(self, *a, **k):
                return _make_ohlcv_df(["2025-01-02 14:30:00"], close_start=200.0)

        monkeypatch.setattr(databento_helper_polars, "DataBentoClient", FakeClient)

        # return_polars=False returns pandas DataFrame
        res_pd = databento_helper_polars.get_price_data_from_databento("k", stock, t0, t1, return_polars=False)
        assert isinstance(res_pd, pd.DataFrame)

        # Compatibility wrapper returns polars DataFrame
        res_pl = databento_helper_polars.get_price_data_from_databento_polars("k", stock, t0, t1)
        assert isinstance(res_pl, pl.DataFrame)
        assert "datetime" in res_pl.columns
        assert res_pl.schema["datetime"] == pl.Datetime("ns", "UTC")

        # Edge case: reset_index produces 'ts_event' instead of 'datetime'
        orig_norm = databento_helper_polars._normalize_databento_dataframe

        def norm_with_ts_name(df):
            out = orig_norm(df)
            out.index.name = "ts_event"
            return out

        monkeypatch.setattr(databento_helper_polars, "_normalize_databento_dataframe", norm_with_ts_name)
        res_ts = databento_helper_polars.get_price_data_from_databento("k", stock, t0, t1, force_cache_update=True)
        assert isinstance(res_ts, pl.DataFrame)
        assert "datetime" in res_ts.columns

        # Edge case: combined has non-datetime index (triggers fallback rename of first_col)
        def norm_non_dt(df):
            return pd.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [10]}, index=[0])

        monkeypatch.setattr(databento_helper_polars, "_normalize_databento_dataframe", norm_non_dt)
        res_fallback = databento_helper_polars.get_price_data_from_databento("k", stock, t0, t1, force_cache_update=True)
        assert isinstance(res_fallback, pl.DataFrame)
        assert "datetime" in res_fallback.columns
