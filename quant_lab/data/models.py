"""Validated, immutable research records. Missing vendor values remain null."""

from datetime import date, datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

NonNegative = Annotated[float, Field(ge=0)]
Positive = Annotated[float, Field(gt=0)]


class Record(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


class AssetClass(StrEnum):
    EQUITY = "equity"
    OPTION = "option"
    FUTURE = "future"
    FUTURES_OPTION = "futures_option"
    FOREX = "forex"
    CRYPTO = "crypto"
    ACCOUNT = "account"


class Provenance(Record):
    source: str = Field(min_length=1)
    feed: str = Field(min_length=1)
    asset_class: AssetClass
    event_time: AwareDatetime | None = None
    received_at: AwareDatetime
    nature: tuple[
        Literal[
            "indicative", "delayed", "exchange", "historical", "synthetic", "account", "metadata"
        ],
        ...,
    ] = Field(min_length=1)


class DataQuality(Record):
    flags: tuple[str, ...] = ()


class EquityInstrument(Record):
    symbol: str = Field(min_length=1)
    provenance: Provenance
    instrument_type: Literal["stock", "etf", "unknown"] = "unknown"
    currency: str = "USD"


class ContractMetadata(Record):
    provider_id: str | None = None
    exercise_style: str | None = None
    multiplier: Positive | None = None
    deliverable_size: Positive | None = None
    tradable: bool | None = None
    status: str | None = None
    open_interest: int | None = Field(default=None, ge=0)
    open_interest_date: date | None = None
    # A contract's deliverables can differ from its cash premium multiplier.
    deliverables_json: str | None = None


class OptionContract(Record):
    symbol: str = Field(min_length=1)
    underlying: str = Field(min_length=1)
    expiration: date
    strike: Positive
    right: Literal["call", "put"]
    provenance: Provenance
    metadata: ContractMetadata = Field(default_factory=ContractMetadata)


class UnderlyingPrice(Record):
    symbol: str
    price: Positive
    price_type: Literal["last_trade", "midpoint"]
    provenance: Provenance


class Candle(Record):
    symbol: str
    timeframe: str
    adjustment: str = "raw"
    open: Positive
    high: Positive
    low: Positive
    close: Positive
    volume: NonNegative
    provenance: Provenance

    @model_validator(mode="after")
    def validate_range(self):
        if not self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high:
            raise ValueError("OHLC prices are inconsistent")
        if self.provenance.event_time is None:
            raise ValueError("Candle requires an event timestamp")
        return self


class Greeks(Record):
    delta: float | None = Field(default=None, ge=-1, le=1)
    gamma: float | None = None
    theta: float | None = None
    vega: float | None = None
    rho: float | None = None


class OptionQuote(Record):
    symbol: str
    bid: NonNegative | None = None
    ask: NonNegative | None = None
    bid_size: NonNegative | None = None
    ask_size: NonNegative | None = None
    provenance: Provenance

    def quality(self, now: datetime, max_age_seconds: float) -> DataQuality:
        if now.tzinfo is None or now.utcoffset() is None or max_age_seconds < 0:
            raise ValueError("Require aware time and nonnegative quote age")
        flags = []
        if self.bid is None or self.ask is None:
            flags.append("missing_price")
        elif self.ask < self.bid:
            flags.append("crossed_market")
        elif self.bid == 0 or self.ask == 0:
            flags.append("zero_price")
        if self.bid_size is None or self.ask_size is None:
            flags.append("missing_size")
        elif self.bid_size == 0 or self.ask_size == 0:
            flags.append("zero_size")
        if self.provenance.event_time is None:
            flags.append("missing_timestamp")
        else:
            age = (now - self.provenance.event_time).total_seconds()
            if age < 0:
                flags.append("future_timestamp")
            elif age > max_age_seconds:
                flags.append("stale")
        return DataQuality(flags=tuple(flags))


class OptionObservation(Record):
    contract: OptionContract
    quote: OptionQuote | None = None
    greeks: Greeks | None = None
    implied_volatility: NonNegative | None = None
    analytics_time: AwareDatetime | None = None
    volume: int | None = Field(default=None, ge=0)
    volume_date: date | None = None
    quality: DataQuality = Field(default_factory=DataQuality)

    @model_validator(mode="after")
    def quote_identity(self):
        if self.quote is not None and self.quote.symbol != self.contract.symbol:
            raise ValueError("Quote and contract symbols differ")
        return self


class OptionChain(Record):
    underlying: str
    underlying_price: UnderlyingPrice | None = None
    observations: tuple[OptionObservation, ...]
    provenance: Provenance
    quality: DataQuality = Field(default_factory=DataQuality)

    @model_validator(mode="after")
    def validate_membership(self):
        symbols = [row.contract.symbol for row in self.observations]
        if len(symbols) != len(set(symbols)):
            raise ValueError("Duplicate option contract")
        if any(row.contract.underlying != self.underlying for row in self.observations):
            raise ValueError("Chain contains another underlying")
        if self.underlying_price and self.underlying_price.symbol != self.underlying:
            raise ValueError("Underlying price symbol mismatch")
        return self


class AccountSnapshot(Record):
    status: str
    equity: float | None = None
    cash: float | None = None
    buying_power: float | None = None
    options_buying_power: float | None = None
    options_approved_level: int | None = None
    options_trading_level: int | None = None
    trading_blocked: bool | None = None
    account_blocked: bool | None = None
    shorting_enabled: bool | None = None
    provenance: Provenance


class PositionSnapshot(Record):
    symbol: str
    quantity: float
    side: str
    market_value: float | None = None
    cost_basis: float | None = None
    unrealized_pl: float | None = None
    provenance: Provenance
