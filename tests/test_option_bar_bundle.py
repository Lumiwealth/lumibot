from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from lumibot.tools import option_bar_bundle


def _sample_bars(start_price: float) -> pd.DataFrame:
    idx = pd.date_range("2025-10-10 13:30:00+00:00", periods=3, freq="1min", tz="UTC")
    return pd.DataFrame(
        {
            "open": [start_price, start_price + 0.1, start_price + 0.2],
            "high": [start_price + 0.2, start_price + 0.3, start_price + 0.4],
            "low": [start_price - 0.1, start_price, start_price + 0.1],
            "close": [start_price + 0.05, start_price + 0.15, start_price + 0.25],
            "volume": [10, 20, 30],
        },
        index=idx,
    )


def test_parse_occ_option_key_extracts_root_and_expiry_month():
    assert option_bar_bundle.parse_occ_key("SPY251017C00580000") == ("SPY", date(2025, 10, 17), "2025-10")
    assert option_bar_bundle.parse_occ_key("SPXW251121P06000000") == ("SPXW", date(2025, 11, 21), "2025-11")
    assert option_bar_bundle.parse_occ_key("AAPL") is None


def test_write_and_read_option_bundle_packs_many_contracts_into_one_file(tmp_path: Path):
    c1 = "SPY251017C00580000"
    c2 = "SPY251017P00580000"
    c3 = "SPY251017C00585000"  # confirmed empty

    bundle_path = option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        frames={c1: _sample_bars(5.0), c2: _sample_bars(3.0)},
        confirmed_empty=[c3],
        cache_root=tmp_path,
    )
    assert bundle_path.is_file()
    # One single parquet file holds all contracts for (SPY, 2025-10, 1m).
    parquet_files = list(tmp_path.rglob("*.parquet"))
    assert len(parquet_files) == 1

    loaded, empty_syms = option_bar_bundle.read_bundle_symbols(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        symbols=[c1, c2, c3, "SPY251017P00999000"],
        cache_root=tmp_path,
    )
    assert set(loaded.keys()) == {c1, c2}
    assert len(loaded[c1]) == 3
    assert loaded[c1]["close"].iloc[0] == pytest.approx(5.05)
    assert loaded[c2]["close"].iloc[0] == pytest.approx(3.05)
    assert empty_syms == {c3}
    assert "SPY251017P00999000" not in loaded
    assert "SPY251017P00999000" not in empty_syms


def test_merge_into_existing_bundle_preserves_prior_contracts(tmp_path: Path):
    c1 = "SPY251017C00580000"
    c2 = "SPY251017C00590000"
    option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        frames={c1: _sample_bars(5.0)},
        cache_root=tmp_path,
    )
    option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        frames={c2: _sample_bars(2.0)},
        cache_root=tmp_path,
    )
    loaded, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        symbols=[c1, c2],
        cache_root=tmp_path,
    )
    assert set(loaded.keys()) == {c1, c2}
    assert loaded[c1]["open"].iloc[0] == pytest.approx(5.0)
    assert loaded[c2]["open"].iloc[0] == pytest.approx(2.0)
