"""Deterministic synthetic example. Never a provider quote or research result."""

from datetime import UTC, date, datetime, timedelta

from quant_lab.data.models import (
    AssetClass,
    ContractMetadata,
    Greeks,
    OptionChain,
    OptionContract,
    OptionObservation,
    OptionQuote,
    Provenance,
    UnderlyingPrice,
)


def example_chain(symbol: str = "SPY") -> OptionChain:
    now = datetime(2026, 12, 19, 15, tzinfo=UTC)

    def stamp(asset):
        return Provenance(
            source="synthetic_fixture",
            feed="synthetic",
            asset_class=asset,
            event_time=now - timedelta(seconds=5),
            received_at=now,
            nature=("synthetic",),
        )

    contract = OptionContract(
        symbol=f"{symbol}270115C00500000",
        underlying=symbol,
        expiration=date(2027, 1, 15),
        strike=500,
        right="call",
        provenance=stamp(AssetClass.OPTION),
        metadata=ContractMetadata(
            multiplier=100,
            deliverable_size=100,
            open_interest=1000,
            open_interest_date=date(2026, 12, 18),
        ),
    )
    return OptionChain(
        underlying=symbol,
        provenance=stamp(AssetClass.OPTION),
        underlying_price=UnderlyingPrice(
            symbol=symbol, price=500, price_type="last_trade", provenance=stamp(AssetClass.EQUITY)
        ),
        observations=(
            OptionObservation(
                contract=contract,
                greeks=Greeks(delta=0.5),
                implied_volatility=0.20,
                analytics_time=now - timedelta(seconds=5),
                volume=None,
                quote=OptionQuote(
                    symbol=contract.symbol,
                    bid=4.9,
                    ask=5.1,
                    bid_size=10,
                    ask_size=12,
                    provenance=stamp(AssetClass.OPTION),
                ),
            ),
        ),
    )
