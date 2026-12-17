"""Bounded, per-simulated-day negative cache for backtest price lookups.

A backtest can hold a position whose symbol stops being priceable mid-run (delisted,
renamed, halted, or simply absent from the data provider). Portfolio valuation asks
for that asset's price on every iteration, and a provider that raises for an unknown
symbol would otherwise either crash the backtest or repeat the same failing (often
network-backed) lookup and log a traceback each time.

This cache records an asset as unpriced for the remainder of the current simulated
day after a hard lookup failure. It is generic: it never names a symbol, never maps
one ticker to another, and it forgets every entry when the simulated day changes, so
an asset that becomes priceable again is retried the next day.
"""

from __future__ import annotations

import datetime as _dt
from collections import OrderedDict
from typing import Any, Hashable

DEFAULT_MAX_UNPRICED_ENTRIES = 256


def unpriced_asset_key(asset: Any) -> Hashable:
    """Return a stable hashable identity for an asset or (base, quote) pair."""
    try:
        hash(asset)
    except TypeError:
        return repr(asset)
    return asset


def simulated_day(value: Any) -> _dt.date | None:
    """Return the calendar day of a simulated datetime, or None when unknown."""
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    return None


class UnpricedLookupCache:
    """Remember assets with no usable price for the current simulated day only.

    The cache is bounded (least recently marked entries are evicted first) and is
    cleared whenever a lookup or mark arrives for a different simulated day.
    """

    def __init__(self, max_entries: int = DEFAULT_MAX_UNPRICED_ENTRIES) -> None:
        if int(max_entries) < 1:
            raise ValueError("max_entries must be at least 1")
        self.max_entries = int(max_entries)
        self._day: _dt.date | None = None
        self._entries: "OrderedDict[Hashable, str]" = OrderedDict()

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def day(self) -> _dt.date | None:
        return self._day

    def _roll_day(self, day: _dt.date | None) -> bool:
        """Move to ``day``; return False when the day is unknown (cache disabled)."""
        if day is None:
            return False
        if day != self._day:
            self._day = day
            self._entries.clear()
        return True

    def is_unpriced(self, asset: Any, when: Any) -> bool:
        if not self._roll_day(simulated_day(when)):
            return False
        return unpriced_asset_key(asset) in self._entries

    def reason(self, asset: Any, when: Any) -> str | None:
        if not self._roll_day(simulated_day(when)):
            return None
        return self._entries.get(unpriced_asset_key(asset))

    def mark_unpriced(self, asset: Any, when: Any, reason: str) -> bool:
        """Record ``asset`` as unpriced today; return True only for a new entry."""
        if not self._roll_day(simulated_day(when)):
            return False
        key = unpriced_asset_key(asset)
        is_new = key not in self._entries
        self._entries[key] = str(reason)
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)
        return is_new
