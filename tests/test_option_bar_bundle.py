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


def test_fetch_alpaca_bars_reads_expired_options_from_bundle_with_zero_provider_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from types import SimpleNamespace
    from lumibot import constants
    from lumibot.tools.alpaca_history import fetch_alpaca_bars

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    option_bar_bundle.clear_memory_cache()

    c1 = "SPY251017C00580000"
    c2 = "SPY251017P00580000"
    c3 = "SPY251017C00585000"  # confirmed empty
    option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        frames={c1: _sample_bars(5.0), c2: _sample_bars(3.0)},
        confirmed_empty=[c3],
        coverage_start=datetime(2025, 10, 1, tzinfo=timezone.utc),
        coverage_end=datetime(2025, 10, 18, tzinfo=timezone.utc),
        cache_root=tmp_path,
    )

    class OptionBarsRequest:
        def __init__(self, symbol_or_symbols, start, end):
            self.symbol_or_symbols = symbol_or_symbols
            self.timeframe = SimpleNamespace(amount=1, unit="Minute")
            self.start = start
            self.end = end
            self.limit = None
            self.sort = None

        def model_copy(self, *, update):
            return OptionBarsRequest(
                update.get("symbol_or_symbols", self.symbol_or_symbols),
                update.get("start", self.start),
                update.get("end", self.end),
            )

    provider_calls = []
    client = SimpleNamespace(_api_key="test-key", _oauth_token=None)
    req = OptionBarsRequest(
        [c1, c2, c3],
        start=datetime(2025, 10, 10, 13, 0, tzinfo=timezone.utc),
        end=datetime(2025, 10, 10, 14, 0, tzinfo=timezone.utc),
    )

    def fail_if_called(r):
        provider_calls.append(r)
        raise AssertionError("Provider must not be called when expired options hit the bundle")

    res = fetch_alpaca_bars(client, req, fail_if_called, now=datetime(2025, 11, 1, tzinfo=timezone.utc))
    assert provider_calls == []
    assert res.df.attrs["historyCache"]["optionBundleHits"] == 3
    assert set(res.df.index.get_level_values(0).unique()) == {c1, c2}
    assert len(res.df.xs(c1, level=0)) == 3

    # Coverage-window safety: requesting earlier than coverage_start falls back to provider.
    early_req = OptionBarsRequest(
        [c1],
        start=datetime(2025, 9, 1, tzinfo=timezone.utc),
        end=datetime(2025, 10, 10, 14, 0, tzinfo=timezone.utc),
    )
    fallback_calls = []

    def fallback_provider(r):
        fallback_calls.append(list(r.symbol_or_symbols))
        return SimpleNamespace(df=_sample_bars(5.0))

    res2 = fetch_alpaca_bars(client, early_req, fallback_provider, now=datetime(2025, 11, 1, tzinfo=timezone.utc))
    assert fallback_calls == [[c1]]
    assert len(res2.df) == 3


def test_option_bundle_remote_cache_fetches_bundle_at_most_once_across_strikes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    option_bar_bundle.clear_memory_cache()
    src_dir = tmp_path / "remote_src"
    dst_dir = tmp_path / "local_dst"
    c1 = "SPY251017C00580000"
    c2 = "SPY251017P00580000"
    src_file = option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-10",
        timestep="1m",
        frames={c1: _sample_bars(5.0), c2: _sample_bars(3.0)},
        cache_root=src_dir,
    )
    ensure_calls = []

    class FakeRemoteCache:
        enabled = True

        def ensure_local_file(self, local_path: Path):
            ensure_calls.append(local_path)
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_bytes(src_file.read_bytes())

    monkeypatch.setattr(option_bar_bundle, "_get_remote_cache", lambda: FakeRemoteCache())

    loaded1, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2025-10", timestep="1m", symbols=[c1], cache_root=dst_dir, use_remote_cache=True
    )
    loaded2, _ = option_bar_bundle.read_bundle_symbols(
        root="SPY", expiry_month="2025-10", timestep="1m", symbols=[c2], cache_root=dst_dir, use_remote_cache=True
    )
    assert set(loaded1.keys()) == {c1}
    assert set(loaded2.keys()) == {c2}
    # 1 S3 GET total for the whole month bundle across multiple strike reads.
    assert len(ensure_calls) == 1
