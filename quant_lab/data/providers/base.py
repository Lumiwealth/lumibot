"""Provider-neutral contracts. Capabilities are explicit, never inferred from empty data."""

from abc import ABC, abstractmethod
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class Capability(StrEnum):
    OHLCV = "ohlcv"
    QUOTES = "quotes"
    TRADES = "trades"
    OPTION_CHAIN = "option_chain"
    HISTORICAL_CONTRACTS = "historical_contracts"
    CONTRACT_METADATA = "contract_metadata"
    STREAM = "stream"


class UnsupportedCapability(NotImplementedError):
    pass


@dataclass(frozen=True)
class DataRequest:
    capability: Capability
    symbols: tuple[str, ...]
    start: datetime
    end: datetime
    as_of: datetime

    def __post_init__(self) -> None:
        if any(
            t.tzinfo is None or t.utcoffset() is None for t in (self.start, self.end, self.as_of)
        ):
            raise ValueError("Market data timestamps must be timezone-aware")
        if not self.symbols or any(not s.strip() for s in self.symbols):
            raise ValueError("At least one nonempty symbol is required")
        if not self.start < self.end <= self.as_of:
            raise ValueError("Require start < end <= as_of to prevent future-data requests")


@dataclass(frozen=True)
class MarketRecord:
    symbol: str
    event_time: datetime
    available_time: datetime
    values: Mapping[str, object]

    def __post_init__(self) -> None:
        if any(
            t.tzinfo is None or t.utcoffset() is None
            for t in (self.event_time, self.available_time)
        ):
            raise ValueError("Market data timestamps must be timezone-aware")
        if self.available_time < self.event_time:
            raise ValueError("Availability cannot precede the event")


class MarketDataProvider(ABC):
    name: str
    capabilities: frozenset[Capability]

    def require(self, capability: Capability) -> None:
        if capability not in self.capabilities:
            raise UnsupportedCapability(f"{self.name} does not implement {capability}")

    @abstractmethod
    def historical(self, request: DataRequest) -> Sequence[MarketRecord]:
        """Return records available by as_of; missing data must remain explicit.

        OHLCV values: open/high/low/close/volume; quotes: bid/ask and sizes;
        trades: price/size; contracts: expiry/strike/right/underlying/identifiers.
        Adapters must normalize timestamps, units, symbology and per-symbol errors.
        """

    def stream(self, request: DataRequest) -> Iterator[MarketRecord]:
        raise UnsupportedCapability(f"{self.name} streaming has not been implemented")
