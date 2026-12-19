"""Pure chain filtering, with explicit rejection reasons for absent or unsafe data."""

from datetime import date, datetime
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import Field, model_validator

from quant_lab.data.models import OptionChain, Record


class ScanFilters(Record):
    underlying: str | None = None
    expiration: date | None = None
    min_dte: int = Field(default=0, ge=0)
    max_dte: int | None = Field(default=None, ge=0)
    min_strike: float | None = Field(default=None, gt=0)
    max_strike: float | None = Field(default=None, gt=0)
    right: Literal["call", "put"] | None = None
    moneyness: Literal["itm", "atm", "otm"] | None = None
    atm_tolerance: float = Field(default=0.01, ge=0, lt=1)
    min_delta: float | None = Field(default=None, ge=-1, le=1)
    max_delta: float | None = Field(default=None, ge=-1, le=1)
    min_iv: float | None = Field(default=None, ge=0)
    max_iv: float | None = Field(default=None, ge=0)
    min_open_interest: int | None = Field(default=None, ge=0)
    min_volume: int | None = Field(default=None, ge=0)
    max_spread: float | None = Field(default=None, ge=0)
    max_spread_fraction: float | None = Field(default=None, ge=0)
    max_quote_age: float = Field(default=120, ge=0)
    max_underlying_age: float = Field(default=120, ge=0)

    @model_validator(mode="after")
    def ranges(self):
        for suffix in ("dte", "strike", "delta", "iv"):
            lo, hi = getattr(self, f"min_{suffix}"), getattr(self, f"max_{suffix}")
            if lo is not None and hi is not None and hi < lo:
                raise ValueError(f"Reversed {suffix} range")
        return self


class ScanResult(Record):
    chain: OptionChain
    rejected: dict[str, tuple[str, ...]]


def scan(chain: OptionChain, filters: ScanFilters, as_of: datetime) -> ScanResult:
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("Scanner requires aware as_of")
    if as_of < chain.provenance.received_at:
        raise ValueError("Cannot scan a chain unavailable at as_of")
    accepted, rejected = [], {}
    today = as_of.astimezone(ZoneInfo("America/New_York")).date()
    for row in chain.observations:
        contract, quote = row.contract, row.quote
        reasons = []
        if contract.provenance.received_at > as_of:
            reasons.append("contract_unavailable_at_as_of")
        if filters.underlying and contract.underlying != filters.underlying.upper():
            reasons.append("underlying")
        if filters.expiration and contract.expiration != filters.expiration:
            reasons.append("expiration")
        if filters.right and contract.right != filters.right:
            reasons.append("right")
        dte = (contract.expiration - today).days
        values = {
            "dte": dte,
            "strike": contract.strike,
            "delta": row.greeks.delta if row.greeks else None,
            "iv": row.implied_volatility,
        }
        for name, value in values.items():
            lo, hi = getattr(filters, f"min_{name}"), getattr(filters, f"max_{name}")
            if (lo is not None or hi is not None) and value is None:
                reasons.append(f"missing_{name}")
            elif value is not None and (
                (lo is not None and value < lo) or (hi is not None and value > hi)
            ):
                reasons.append(name)
        for name, value in (
            ("open_interest", contract.metadata.open_interest),
            ("volume", row.volume),
        ):
            minimum = getattr(filters, f"min_{name}")
            if minimum is not None and (value is None or value < minimum):
                reasons.append(f"missing_{name}" if value is None else name)
        if quote is None:
            reasons.append("missing_quote")
        else:
            reasons.extend(quote.quality(as_of, filters.max_quote_age).flags)
            if quote.provenance.received_at > as_of:
                reasons.append("quote_unavailable_at_as_of")
            if quote.bid is not None and quote.ask is not None:
                spread = quote.ask - quote.bid
                midpoint = (quote.ask + quote.bid) / 2
                if filters.max_spread is not None and spread > filters.max_spread:
                    reasons.append("spread")
                if filters.max_spread_fraction is not None:
                    if midpoint <= 0 or spread / midpoint > filters.max_spread_fraction:
                        reasons.append("spread_fraction")
        if filters.moneyness:
            price = chain.underlying_price
            timestamp = price.provenance.event_time if price else None
            if (
                price is None
                or timestamp is None
                or price.provenance.received_at > as_of
                or not 0 <= (as_of - timestamp).total_seconds() <= filters.max_underlying_age
            ):
                reasons.append("missing_or_stale_underlying")
            else:
                relative = (price.price - contract.strike) / price.price
                if abs(relative) <= filters.atm_tolerance:
                    money = "atm"
                elif (relative > 0) == (contract.right == "call"):
                    money = "itm"
                else:
                    money = "otm"
                if money != filters.moneyness:
                    reasons.append("moneyness")
        if reasons:
            rejected[contract.symbol] = tuple(dict.fromkeys(reasons))
        else:
            accepted.append(row)
    return ScanResult(
        chain=chain.model_copy(update={"observations": tuple(accepted)}), rejected=rejected
    )
