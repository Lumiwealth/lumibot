"""TDD performance & invariant tests for MarketInputEvidence ephemeral SQLite spool."""
import time
import numpy as np
import pandas as pd

from lumibot.backtesting.market_input_evidence import MarketInputEvidence
from lumibot.entities import Asset


def test_ephemeral_spool_avoids_per_call_disk_fsync_and_stays_bit_identical():
    rec = MarketInputEvidence()
    try:
        # Ephemeral temp spool must not fsync disk on every single get_historical_prices call
        sync_mode = rec._connection.execute("PRAGMA synchronous").fetchone()[0]
        j_mode = rec._connection.execute("PRAGMA journal_mode").fetchone()[0].lower()
        assert sync_mode == 0, f"Expected PRAGMA synchronous=OFF (0) for ephemeral spool, got {sync_mode}"
        assert j_mode == "memory", f"Expected PRAGMA journal_mode=memory for ephemeral spool, got {j_mode}"

        # Sliding-window correctness vs incremental=False reference
        idx = pd.date_range("2026-10-01 09:30", periods=300, freq="1min", tz="America/New_York")
        df = pd.DataFrame(
            {
                "open": np.linspace(100.0, 110.0, 300),
                "high": np.linspace(100.5, 110.5, 300),
                "low": np.linspace(99.5, 109.5, 300),
                "close": np.linspace(100.2, 110.2, 300),
                "volume": np.arange(1000, 1300, dtype=np.int64),
            },
            index=idx,
        )
        asset = Asset("MSTU", asset_type=Asset.AssetType.STOCK)

        ref = MarketInputEvidence()
        ref.incremental = False
        try:
            for end in range(200, 220):
                window = df.iloc[end - 200 : end]
                when = idx[end - 1].to_pydatetime()
                rec.record(asset=asset, timestep="minute", when=when, frame=window, purpose="history")
                ref.record(asset=asset, timestep="minute", when=when, frame=window, purpose="history")
            assert list(rec.observations) == list(ref.observations)
            assert dict(rec.rows) == dict(ref.rows)
        finally:
            ref.close()
    finally:
        rec.close()
