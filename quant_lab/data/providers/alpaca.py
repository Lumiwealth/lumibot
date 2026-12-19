"""Alpaca Basic read-only adapter. IEX equities, indicative options; no feed upgrades."""

import json
from datetime import UTC, date, datetime, timedelta

from alpaca.data.enums import Adjustment, DataFeed, OptionsFeed
from alpaca.data.requests import OptionChainRequest, StockBarsRequest, StockLatestTradeRequest
from alpaca.data.timeframe import TimeFrame
from alpaca.trading.requests import GetOptionContractsRequest
from pydantic import ValidationError

from quant_lab.config.settings import Settings
from quant_lab.data.models import (
    AccountSnapshot,
    AssetClass,
    Candle,
    ContractMetadata,
    DataQuality,
    Greeks,
    OptionChain,
    OptionContract,
    OptionObservation,
    OptionQuote,
    PositionSnapshot,
    Provenance,
    UnderlyingPrice,
)
from quant_lab.data.providers.base import Capability, DataRequest, MarketDataProvider, MarketRecord
from quant_lab.data.providers.clients import alpaca_market_data_clients
from quant_lab.data.providers.transport import ProviderError, ReadPolicy, protect_sdk
from quant_lab.execution.paper import paper_account_client


def utc_now() -> datetime:
    return datetime.now(UTC)


class AlpacaProvider(MarketDataProvider):
    name = "alpaca"
    capabilities = frozenset(
        {Capability.OHLCV, Capability.OPTION_CHAIN, Capability.CONTRACT_METADATA, Capability.QUOTES}
    )

    def __init__(
        self, settings: Settings, *, clients=None, clock=utc_now, policy: ReadPolicy | None = None
    ):
        settings.require_alpaca()
        self.clock = clock
        if clients is None:
            stock, option = alpaca_market_data_clients(settings, raw_data=True)
            trading = paper_account_client(settings, raw_data=True)
            shared = policy or ReadPolicy()
            self._stock, self._option, self._trading = (
                protect_sdk(c, shared) for c in (stock, option, trading)
            )
        else:
            self._stock, self._option, self._trading = clients

    @staticmethod
    def _read(method, *args):
        try:
            return method(*args)
        except Exception:
            # Never propagate APIError text, request headers or raw response bodies.
            raise ProviderError(
                "Alpaca read failed; check credentials, permissions or rate limit"
            ) from None

    def _stamp(self, asset_class, feed, nature, event_time=None) -> Provenance:
        return Provenance(
            source=self.name,
            feed=feed,
            asset_class=asset_class,
            nature=nature,
            event_time=event_time,
            received_at=self.clock(),
        )

    def account(self) -> AccountSnapshot:
        raw = self._read(self._trading.get_account)
        fields = {
            name: raw.get(name)
            for name in AccountSnapshot.model_fields
            if name not in {"provenance", "status"}
        }
        return AccountSnapshot(
            status=raw["status"],
            **fields,
            provenance=self._stamp(AssetClass.ACCOUNT, "paper", ("account",)),
        )

    def positions(self) -> tuple[PositionSnapshot, ...]:
        result = []
        for raw in self._read(self._trading.get_all_positions):
            asset_class = {
                "us_equity": AssetClass.EQUITY,
                "us_option": AssetClass.OPTION,
                "crypto": AssetClass.CRYPTO,
            }.get(raw["asset_class"])
            if asset_class is None:
                raise ProviderError("Unknown position asset class; cannot normalize safely")
            result.append(
                PositionSnapshot(
                    symbol=raw["symbol"],
                    quantity=raw["qty"],
                    side=raw["side"],
                    market_value=raw.get("market_value"),
                    cost_basis=raw.get("cost_basis"),
                    unrealized_pl=raw.get("unrealized_pl"),
                    provenance=self._stamp(asset_class, "paper", ("account",)),
                )
            )
        return tuple(result)

    def underlying_price(self, symbol: str) -> UnderlyingPrice | None:
        raw = self._read(
            self._stock.get_stock_latest_trade,
            StockLatestTradeRequest(symbol_or_symbols=symbol, feed=DataFeed.IEX),
        )
        trade = raw.get(symbol)
        if not trade:
            return None
        return UnderlyingPrice(
            symbol=symbol,
            price=trade["p"],
            price_type="last_trade",
            provenance=self._stamp(AssetClass.EQUITY, "iex", ("exchange",), trade.get("t")),
        )

    def candles(
        self, symbol: str, start: datetime, end: datetime, timeframe: TimeFrame = TimeFrame.Day
    ) -> tuple[Candle, ...]:
        # Historical downloads are observed now, not evidence of point-in-time availability.
        DataRequest(Capability.OHLCV, (symbol,), start, end, self.clock())
        raw = self._read(
            self._stock.get_stock_bars,
            StockBarsRequest(
                symbol_or_symbols=symbol,
                start=start,
                end=end,
                timeframe=timeframe,
                feed=DataFeed.IEX,
                adjustment=Adjustment.RAW,
            ),
        )
        result = []
        for bar in raw.get(symbol, []):
            candle = Candle(
                symbol=symbol,
                timeframe=str(timeframe),
                open=bar["o"],
                high=bar["h"],
                low=bar["l"],
                close=bar["c"],
                volume=bar["v"],
                provenance=self._stamp(
                    AssetClass.EQUITY, "iex", ("exchange", "historical"), bar["t"]
                ),
            )
            if start <= candle.provenance.event_time < end:
                result.append(candle)
        return tuple(result)

    def historical(self, request: DataRequest) -> tuple[MarketRecord, ...]:
        self.require(request.capability)
        if request.capability != Capability.OHLCV:
            raise ProviderError("Only historical equity OHLCV is implemented")
        if request.as_of < self.clock():
            raise ProviderError("Stored point-in-time data is required for this as_of")
        result = []
        for symbol in request.symbols:
            for candle in self.candles(symbol, request.start, request.end):
                # Strict: current vendor history cannot prove earlier availability.
                if candle.provenance.received_at > request.as_of:
                    raise ProviderError("Stored point-in-time data is required for this as_of")
                result.append(
                    MarketRecord(
                        symbol,
                        candle.provenance.event_time,
                        candle.provenance.received_at,
                        candle.model_dump(mode="json"),
                    )
                )
        return tuple(result)

    def contracts(self, symbol: str, start: date, end: date) -> tuple[OptionContract, ...]:
        if end < start:
            raise ValueError("Expiration range is reversed")
        contracts, seen = {}, set()
        token = None
        for _ in range(100):
            raw = self._read(
                self._trading.get_option_contracts,
                GetOptionContractsRequest(
                    underlying_symbols=[symbol],
                    expiration_date_gte=start,
                    expiration_date_lte=end,
                    limit=1000,
                    page_token=token,
                    show_deliverables=True,
                ),
            )
            for item in raw.get("option_contracts") or []:
                metadata = ContractMetadata(
                    provider_id=item.get("id"),
                    exercise_style=item.get("style"),
                    multiplier=item.get("multiplier"),
                    deliverable_size=item.get("size"),
                    tradable=item.get("tradable"),
                    status=item.get("status"),
                    open_interest=item.get("open_interest"),
                    open_interest_date=item.get("open_interest_date"),
                    deliverables_json=(
                        json.dumps(item["deliverables"], sort_keys=True)
                        if item.get("deliverables") is not None
                        else None
                    ),
                )
                contract = OptionContract(
                    symbol=item["symbol"],
                    underlying=item["underlying_symbol"],
                    expiration=item["expiration_date"],
                    strike=item["strike_price"],
                    right=item["type"],
                    metadata=metadata,
                    provenance=self._stamp(AssetClass.OPTION, "contract_metadata", ("metadata",)),
                )
                if contract.underlying != symbol or not start <= contract.expiration <= end:
                    raise ProviderError("Contract response does not match requested universe")
                contracts[contract.symbol] = contract
            token = raw.get("next_page_token")
            if not token:
                return tuple(contracts[key] for key in sorted(contracts))
            if token in seen:
                raise ProviderError("Repeated contract page token; incomplete universe")
            seen.add(token)
        raise ProviderError("Contract pagination limit reached; incomplete universe")

    def chain(self, symbol: str, start: date, end: date, max_quote_age: float = 120) -> OptionChain:
        symbol = symbol.upper().strip()
        contracts = self.contracts(symbol, start, end)
        snapshots = self._read(
            self._option.get_option_chain,
            OptionChainRequest(
                underlying_symbol=symbol,
                expiration_date_gte=start,
                expiration_date_lte=end,
                feed=OptionsFeed.INDICATIVE,
            ),
        )
        price = self.underlying_price(symbol)
        observations = []
        for contract in contracts:
            snapshot = snapshots.get(contract.symbol, {})
            raw_quote = snapshot.get("latestQuote")
            quote = None
            flags = []
            if raw_quote:
                try:
                    quote = OptionQuote(
                        symbol=contract.symbol,
                        bid=raw_quote.get("bp"),
                        ask=raw_quote.get("ap"),
                        bid_size=raw_quote.get("bs"),
                        ask_size=raw_quote.get("as"),
                        provenance=self._stamp(
                            AssetClass.OPTION, "indicative", ("indicative",), raw_quote.get("t")
                        ),
                    )
                    flags.extend(quote.quality(self.clock(), max_quote_age).flags)
                except ValidationError:
                    flags.append("invalid_quote")
            else:
                flags.append("missing_quote")
            try:
                greeks = Greeks(**snapshot["greeks"]) if snapshot.get("greeks") else None
                iv = snapshot.get("impliedVolatility")
                analytics = OptionObservation(
                    contract=contract, greeks=greeks, implied_volatility=iv
                )
            except ValidationError:
                flags.append("invalid_analytics")
                analytics = OptionObservation(contract=contract)
            flags.append("analytics_timestamp_unavailable")
            observations.append(
                analytics.model_copy(
                    update={
                        "quote": quote,
                        "quality": DataQuality(flags=tuple(flags)),
                    }
                )
            )
        unknown = set(snapshots) - {c.symbol for c in contracts}
        flags = ["indicative_quotes_not_exchange_nbbo", "snapshot_volume_unavailable"]
        if unknown:
            flags.append("snapshots_without_contract_metadata")
        if not contracts:
            flags.append("empty_contract_universe")
        return OptionChain(
            underlying=symbol,
            underlying_price=price,
            observations=tuple(observations),
            quality=DataQuality(flags=tuple(flags)),
            provenance=self._stamp(AssetClass.OPTION, "indicative", ("indicative",)),
        )

    def close(self) -> None:
        for client in (self._stock, self._option, self._trading):
            client._session.close()

    def default_chain(self, symbol: str) -> OptionChain:
        today = self.clock().astimezone(UTC).date()
        return self.chain(symbol, today, today + timedelta(days=60))
