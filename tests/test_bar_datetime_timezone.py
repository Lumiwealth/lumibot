from datetime import datetime, timezone

import polars as pl
import pytest

from lumibot.entities import Asset, Bars


@pytest.mark.parametrize(
    ("instant", "expected"),
    [
        (datetime(2025, 1, 6, 14, 30, tzinfo=timezone.utc), "2025-01-06T09:30:00-05:00"),
        # Both occurrences of 01:30 in New York must retain their distinct instants.
        (datetime(2025, 11, 2, 5, 30, tzinfo=timezone.utc), "2025-11-02T01:30:00-04:00"),
        (datetime(2025, 11, 2, 6, 30, tzinfo=timezone.utc), "2025-11-02T01:30:00-05:00"),
    ],
)
def test_split_bar_datetime_preserves_instant(instant, expected):
    frame = pl.DataFrame(
        {"datetime": [instant], "open": [10], "high": [12], "low": [9], "close": [11], "volume": [100]}
    )
    bars = Bars(frame, "test", Asset("SPY"), return_polars=True)

    (bar,) = bars.split()

    assert bar.datetime.isoformat() == expected
    assert bar.datetime.timestamp() == bar.timestamp == instant.timestamp()
