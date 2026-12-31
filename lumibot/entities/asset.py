import math
from collections import UserDict
from decimal import Decimal, InvalidOperation
from enum import Enum

from lumibot._lazy_imports import lazy_class

date = lazy_class("datetime", "date")
datetime = lazy_class("datetime", "datetime")


FUTURES_MONTH_CODES = {
    1: "F", 2: "G", 3: "H", 4: "J", 5: "K", 6: "M",
    7: "N", 8: "Q", 9: "U", 10: "V", 11: "X", 12: "Z"
}


def parse_symbol(*args, **kwargs):
    from lumibot.tools import parse_symbol as _parse_symbol

    return _parse_symbol(*args, **kwargs)


from lumibot.tools.types import StrEnum


class Asset:
    """
    This is a base class for Assets including stocks, futures, options,
    forex, and crypto.

    Parameters
    ----------
    symbol : str
        Symbol of the stock or underlying in case of futures/options.
    asset_type : str
        Type of the asset. Asset types are only 'stock', 'option', 'future', 'forex', 'crypto'
        default : 'stock'
    expiration : datetime.date
        Option or futures expiration.
        The datetime.date will be converted to broker specific formats.
        IB Format: for options "YYYYMMDD", for futures "YYYYMM"
    strike : str
        Options strike as string.
    right : str
        'CALL' or 'PUT'
        default : ""
    multiplier : float
        Contract price multiplier. Explicit values are preserved.
        Defaults to 100 for options and 1 for other asset types.
    underlying_asset : Asset
        Underlying asset for options.

    Attributes
    ----------
    symbol : string (required)
        The symbol used to retrieve stock quotes if stock. The underlying
        symbol if option. For Forex: The base currency.
    asset_type : (string, default: `stock`)
        One of the following:
        - 'stock'
        - 'option'
        - 'future'
        - 'forex'
        - 'crypto'
        - 'multileg'
    expiration : datetime.date (required if asset_type is 'option' or 'future')
        Contract expiration dates for futures and options.
    strike : float (required if asset_type is 'option')
        Contract strike price.
    right : str (required if asset_type is 'option')
        Option call or put.
    multiplier : float
        Positive finite contract price scale; distinct from leverage.
    precision : str (required if asset_type is 'crypto')
        Conversion currency.
    outcome : str, optional
        Selected prediction outcome, normalized to lowercase. Included in asset
        identity and serialization when supplied; token-ID assets may omit it.
    _right : list of str
        Acceptable values for right.

    Methods
    -------
    asset_type_must_be_one_of(@"asset_type")
        validates asset types.
    right_must_be_one_of(@"right")
        validates rights types.

    Example
    -------
    >>> # Create an Asset object for a stock.
    >>> from lumibot.entities import Asset
    >>> asset = Asset(symbol="AAPL")

    >>> # Create an Asset object for a futures contract with specific expiration.
    >>> from lumibot.entities import Asset
    >>> asset = Asset(symbol="ES", asset_type='future', expiration=datetime.date(2021, 12, 17))

    >>> # Create an Asset object for a futures contract with auto-expiry (front month).
    >>> from lumibot.entities import Asset
    >>> asset = Asset(symbol="MES", asset_type=Asset.AssetType.FUTURE, auto_expiry=Asset.AutoExpiry.FRONT_MONTH)

    >>> # Create an Asset object for a futures contract with auto-expiry (next quarter).
    >>> from lumibot.entities import Asset
    >>> asset = Asset(symbol="ES", asset_type=Asset.AssetType.FUTURE, auto_expiry=Asset.AutoExpiry.NEXT_QUARTER)

    >>> # Create an Asset object for a continuous futures contract (recommended for backtesting).
    >>> from lumibot.entities import Asset
    >>> asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)

    >>> # Create an Asset object for an options contract.
    >>> from lumibot.entities import Asset
    >>> asset = Asset(
    >>>     symbol="AAPL",
    >>>     asset_type='option',
    >>>     expiration=datetime.date(2021, 11, 26),
    >>>     strike=155,
    >>>     right= 'CALL',
    >>> )

    >>> # Create an Asset object for a FOREX contract.
    >>> from lumibot.entities import Asset
    >>> base_asset = Asset(symbol="USD", asset_type='forex')
    >>> quote_asset = Asset(symbol="EUR", asset_type='forex')
    >>> order = self.create_order(asset, 100, 'BUY', quote=quote_asset)
    >>> self.submit_order(order)

    >>> # Create an Asset object for crypto.
    >>> from lumibot.entities import Asset
    >>> base = Asset(symbol="BTC", asset_type='crypto')
    >>> quote = Asset(symbol="USDT", asset_type='crypto')
    >>> order = self.create_order(asset, 100, 'BUY', quote=quote)
    >>> self.submit_order(order)
    """

    class OptionRight(StrEnum):
        CALL = "CALL"
        PUT = "PUT"

    class AssetType(StrEnum):
        STOCK = "stock" # Stock
        OPTION = "option" # Option
        FUTURE = "future" # Future
        CRYPTO_FUTURE = "crypto_future" # Crypto Future
        CONT_FUTURE = "cont_future" # Continuous future
        FOREX = "forex" # Forex or cash
        CRYPTO = "crypto" # Crypto
        PREDICTION_CONTRACT = "prediction_contract" # Prediction market outcome contract
        INDEX = "index" # Index
        MULTILEG = "multileg" # Multileg option
        UNKNOWN = "unknown" # Broker object Lumibot cannot classify yet

    class AutoExpiry(StrEnum):
        FRONT_MONTH = "front_month"  # Front month (rolling; determined by broker/data source)
        NEXT_QUARTER = "next_quarter"  # Next quarterly expiry (when applicable)
        AUTO = "auto"  # Alias for FRONT_MONTH

    # Pull the rights from the OptionRight class
    _right: list = [v for k, v in OptionRight.__dict__.items() if not k.startswith("__")]
    _asset_type_aliases = {
        "us_equity": AssetType.STOCK,
    }

    def __init__(
        self,
        symbol: str,
        asset_type: str = AssetType.STOCK,
        expiration: date = None,
        strike: float = 0.0,
        right: str = None,
        multiplier: float | None = None,
        leverage: int = 1,
        precision: str = None,
        underlying_asset: "Asset" = None,
        auto_expiry: str = None,
        outcome: str | None = None,
        contract_spec=None,
        chain_id: int | None = None,
        token_address: str | None = None,
        decimals: int | None = None,
    ):
        """
        Parameters
        ----------
        symbol : str
            Symbol of the stock or underlying in case of futures/options.
        asset_type : str
            Type of the asset. Asset types are only 'stock', 'option', 'future', 'forex', 'crypto', 'crypto_future'
            default : 'stock'
        expiration : datetime.date
            Option or futures expiration.
            The datetime.date will be converted to broker specific formats.
            IB Format: for options "YYYYMMDD", for futures "YYYYMM"
        strike : str
            Options strike as string.
        right : str
            'CALL' or 'PUT'
            default : ""
        multiplier : float
            Contract price multiplier. Explicit values are preserved.
            Defaults to 100 for options and 1 for other asset types.
        underlying_asset : Asset
            Underlying asset for options.
        auto_expiry : str or Asset.AutoExpiry, optional
            Automatic expiry resolution for futures.

            IMPORTANT: When `auto_expiry` is set on a futures asset, the concrete contract/expiration is
            resolved by the broker/data source at query/order time (so that live trading and backtesting
            can roll deterministically as time moves forward). For this reason, `Asset.expiration` remains
            `None` unless you explicitly provide `expiration=...`.

        Raises
        ------
        ValueError
            If the asset type is not one of the accepted types.
        ValueError
            If the right is not one of the accepted types.

        Returns
        -------
        None
        """
        # Capitalize the symbol because some brokers require it
        self.symbol = symbol.upper() if symbol is not None else None
        self.asset_type = asset_type
        self.strike = strike
        if multiplier is not None:
            message = "Asset multiplier must be a positive finite number"
            try:
                numeric_multiplier = Decimal(str(multiplier))
            except (InvalidOperation, TypeError, ValueError) as exc:
                raise ValueError(message) from exc
            if not numeric_multiplier.is_finite() or numeric_multiplier <= 0:
                raise ValueError(message)
            multiplier = (
                int(numeric_multiplier)
                if numeric_multiplier == numeric_multiplier.to_integral_value()
                else float(numeric_multiplier)
            )
            if isinstance(multiplier, float) and (not math.isfinite(multiplier) or multiplier <= 0):
                raise ValueError(message)
        self._explicit_multiplier = multiplier is not None
        self.multiplier = multiplier if multiplier is not None else (
            100 if (asset_type is self.AssetType.OPTION or (type(asset_type) is not self.AssetType and asset_type == self.AssetType.OPTION)) else 1
        )
        # Onchain identity is explicit; a ticker alone cannot identify a token.
        if chain_id is not None or token_address is not None or decimals is not None:
            import re

            if not (asset_type is self.AssetType.CRYPTO or (type(asset_type) is not self.AssetType and asset_type == self.AssetType.CRYPTO)):
                raise ValueError("Chain identity is supported only for crypto assets")
            if type(chain_id) is not int or chain_id <= 0:
                raise ValueError("chain_id must be a positive integer")
            if not isinstance(token_address, str) or not (
                token_address == "native" or re.fullmatch(r"0x[0-9a-fA-F]{40}", token_address)
            ):
                raise ValueError("token_address must be an EVM address or 'native'")
            if type(decimals) is not int or not 0 <= decimals <= 36:
                raise ValueError("decimals must be an integer between 0 and 36")
        self.chain_id = chain_id
        self.token_address = token_address.lower() if token_address else None
        self.decimals = decimals
        self.precision = precision
        self.outcome = str(outcome).strip().casefold() if outcome is not None else None
        self.underlying_asset = underlying_asset

        # Leverage for futures assets (ignored for other asset types)
        self.leverage = leverage if asset_type in (self.AssetType.FUTURE, self.AssetType.CRYPTO_FUTURE) else 1
        self.contract_spec = contract_spec
        if contract_spec is not None:
            from .contract import ContractSpec

            if isinstance(contract_spec, dict):
                self.contract_spec = ContractSpec.from_dict(contract_spec)
            elif not isinstance(contract_spec, ContractSpec):
                raise TypeError("contract_spec must be ContractSpec or its serialized dictionary")
            if multiplier is None and self.contract_spec.quantity_unit == "contracts":
                self.multiplier = float(self.contract_spec.contract_size)

        # If the underlying asset is set but the symbol is not, set the symbol to the underlying asset symbol
        if self.underlying_asset is not None and self.symbol is None:
            self.symbol = self.underlying_asset.symbol

        # If the expiration is a datetime object, convert it to date.
        # House filings and other public rows carry ISO date strings.
        if expiration is not None and isinstance(expiration, datetime):
            self.expiration = expiration.date()
        elif isinstance(expiration, str):
            text = expiration.strip()
            parsed = None
            for fmt, size in (("%Y-%m-%d", 10), ("%Y%m%d", 8), ("%m/%d/%Y", 10)):
                try:
                    parsed = datetime.strptime(text[:size], fmt).date()
                    break
                except ValueError:
                    continue
            self.expiration = parsed if parsed is not None else expiration
        else:
            self.expiration = expiration

        # Handle auto expiry for futures
        self.auto_expiry = auto_expiry
        # Do not materialize a single expiration for auto-expiry futures. The backtesting/live data
        # stack must resolve the correct contract as the clock advances (roll-aware).
        #
        # NOTE: This also avoids `date.today()` skew when backtesting historical periods.

        # Preserve explicit contract terms, including adjusted or mini options.

        # Note: Futures multipliers should be fetched from data provider (e.g., DataBento)
        # at the data source level, not hardcoded here. The Asset class accepts multiplier
        # as a parameter if the data source provides it.

        # Make sure right is upper case
        if right is not None:
            self.right = right.upper()

        self.asset_type = self.asset_type_must_be_one_of(asset_type)
        self.right = self.right_must_be_one_of(right)
        raw_asset_type = getattr(self.asset_type, "value", self.asset_type)
        self._cached_asset_type_key = str(raw_asset_type).lower() if raw_asset_type is not None else ""
        # Cache the hash: Asset objects are used heavily as dict keys during backtests (quotes, bars,
        # chains, positions). Recomputing tuple hashes millions of times dominates CPU in option-heavy
        # strategies; caching preserves correctness as long as identity fields remain unchanged.
        auto_expiry_key = (
            self.auto_expiry if (self.asset_type == self.AssetType.FUTURE and self.expiration is None) else None
        )
        futures_underlier_key = None
        if (
            self.asset_type == self.AssetType.OPTION
            and self.underlying_asset is not None
            and self.underlying_asset.asset_type
            in (
                self.AssetType.FUTURE,
                self.AssetType.CONT_FUTURE,
                self.AssetType.CRYPTO_FUTURE,
            )
        ):
            underlier = self.underlying_asset
            underlier_auto_expiry = (
                underlier.auto_expiry
                if (underlier.asset_type == self.AssetType.FUTURE and underlier.expiration is None)
                else None
            )
            futures_underlier_key = (
                underlier.symbol,
                underlier.asset_type,
                underlier.expiration,
                underlier_auto_expiry,
            )
        self._futures_underlier_key = futures_underlier_key
        identity = (self.symbol, self.asset_type, self.expiration, self.strike, self.right, auto_expiry_key)
        if futures_underlier_key is not None:
            identity = (*identity, ("futures_underlier", futures_underlier_key))
        if self.chain_id is not None:
            identity = ("evm", self.chain_id, self.token_address)
        self._cached_hash = hash(identity if self.outcome is None else (*identity, self.outcome))
        minimal_type = str(self.asset_type) if self.asset_type else "stock"
        minimal_dict = {
            "symbol": self.symbol,
            "type": minimal_type,
        }
        if self.asset_type in (self.AssetType.OPTION, "option"):
            if self.strike:
                minimal_dict["strike"] = float(self.strike)
            if self.expiration:
                minimal_dict["exp"] = (
                    self.expiration.isoformat() if hasattr(self.expiration, "isoformat") else str(self.expiration)
                )
            if self.right:
                minimal_dict["right"] = str(self.right)
            if self.multiplier:
                minimal_dict["mult"] = self.multiplier
            if futures_underlier_key is not None:
                minimal_dict["underlying_asset"] = self.underlying_asset.to_minimal_dict()
        elif self.asset_type in (
            self.AssetType.FUTURE,
            self.AssetType.CONT_FUTURE,
            self.AssetType.CRYPTO_FUTURE,
            "future",
            "cont_future",
            "crypto_future",
        ):
            if self.expiration:
                minimal_dict["exp"] = (
                    self.expiration.isoformat() if hasattr(self.expiration, "isoformat") else str(self.expiration)
                )
            elif self.auto_expiry is not None:
                minimal_dict["auto_expiry"] = str(self.auto_expiry)
            if self.multiplier and self.multiplier != 1:
                minimal_dict["mult"] = self.multiplier
        if self.chain_id is not None:
            minimal_dict.update(chain_id=self.chain_id, token_address=self.token_address, decimals=self.decimals)
        if self.outcome is not None:
            minimal_dict["outcome"] = self.outcome
        self._cached_minimal_dict = minimal_dict

    @classmethod
    def symbol2asset(cls, symbol: str):
        """
        Convert a symbol string to an Asset object. This is particularly useful for converting option symbols.

        Parameters
        ----------
        symbol : str
            The symbol string to convert.

        Returns
        -------
        Asset
            The Asset object.
        """
        if not symbol:
            raise ValueError("Cannot convert an empty symbol to an Asset object.")

        from lumibot.tools import parse_symbol

        symbol_info = parse_symbol(symbol)
        if symbol_info["type"] == "option":
            return Asset(
                symbol=symbol_info["stock_symbol"],
                asset_type="option",
                expiration=symbol_info["expiration_date"],
                strike=symbol_info["strike_price"],
                right=symbol_info["option_type"],
            )
        elif symbol_info["type"] == "stock":
            return Asset(symbol=symbol, asset_type="stock")
        elif symbol_info["type"] == "future":
            return Asset(symbol=symbol, asset_type="future", expiration=symbol_info["expiration_date"])
        elif symbol_info["type"] == "forex":
            return Asset(symbol=symbol, asset_type="forex")
        elif symbol_info["type"] == "crypto":
            return Asset(symbol=symbol, asset_type="crypto")
        else:
            return Asset(symbol=None)

    def __repr__(self):
        if getattr(self, "outcome", None) is not None:
            return f"{self.symbol} ({self.outcome})"
        if self.asset_type == "future":
            if self.expiration is not None:
                return f"{self.symbol} {self.expiration}"
            if self.auto_expiry:
                return f"{self.symbol} ({self.auto_expiry})"
            return f"{self.symbol}"
        elif self.asset_type == "option":
            base = f"{self.symbol} {self.expiration} {self.strike} {self.right}"
            if getattr(self, "_futures_underlier_key", None) is not None and self.underlying_asset is not None:
                return f"{base} ({self.underlying_asset})"
            return base
        else:
            return f"{self.symbol}"

    def __str__(self):
        if getattr(self, "outcome", None) is not None:
            return f"{self.symbol} ({self.outcome})"
        if self.asset_type == "future":
            if self.expiration is not None:
                return f"{self.symbol} {self.expiration}"
            if self.auto_expiry:
                return f"{self.symbol} ({self.auto_expiry})"
            return f"{self.symbol}"
        elif self.asset_type == "option":
            base = f"{self.symbol} {self.expiration} {self.strike} {self.right}"
            if getattr(self, "_futures_underlier_key", None) is not None and self.underlying_asset is not None:
                return f"{base} ({self.underlying_asset})"
            return base
        else:
            return f"{self.symbol}"

    def __eq__(self, other):
        if self is other:
            return True

        if type(other) is not Asset and not isinstance(other, Asset):
            return False

        if self._cached_hash != other._cached_hash:
            return False

        sd = self.__dict__
        od = other.__dict__
        chain_id = sd.get("chain_id")
        other_chain_id = od.get("chain_id")
        if chain_id is not None or other_chain_id is not None:
            return (
                chain_id == other_chain_id
                and (self.asset_type is other.asset_type or self.asset_type == other.asset_type)
                and sd.get("token_address") == od.get("token_address")
                and sd.get("outcome") == od.get("outcome")
            )

        # Optimize: Check symbol first as it's most likely to differ
        if self.symbol != other.symbol:
            return False

        self_at = self.asset_type
        other_at = other.asset_type
        at_cls = self.AssetType
        if not (
            (self_at is other_at or (not (type(self_at) is at_cls and type(other_at) is at_cls) and self_at == other_at))
            and self.expiration == other.expiration
            and self.strike == other.strike
            and (self.right is other.right or self.right == other.right)
            and sd.get("outcome") == od.get("outcome")
            and sd.get("_futures_underlier_key") == od.get("_futures_underlier_key")
        ):
            return False

        # Auto-expiry futures are roll wrappers; they must not collide with each other.
        if self.expiration is None and other.expiration is None:
            fut_at = at_cls.FUTURE
            if (
                (self_at is fut_at or (type(self_at) is not at_cls and self_at == fut_at))
                and (other_at is fut_at or (type(other_at) is not at_cls and other_at == fut_at))
            ):
                return self.auto_expiry == other.auto_expiry

        return True

    def __hash__(self):
        """Make Asset hashable for use in sets and dicts."""
        return self._cached_hash

    def asset_type_must_be_one_of(self, v):
        if v is None or isinstance(v, self.AssetType):
            return v

        v = v.lower()
        if v in self._asset_type_aliases:
            return self._asset_type_aliases[v]
        try:
            asset_type = self.AssetType(v)
        except ValueError:
            valid_asset_types = ", ".join(member.value for member in self.AssetType)
            raise ValueError(f"`asset_type` must be one of {valid_asset_types}") from None
        return asset_type

    def right_must_be_one_of(self, v):
        if v is None or isinstance(v, self.OptionRight):
            return v

        v = v.upper()
        try:
            right = self.OptionRight(v)
        except ValueError:
            valid_rights = ", ".join([x for x in self.OptionRight])
            raise ValueError(f"`right` must be one of {valid_rights}, uppercase") from None
        return right

    def is_valid(self):
        # All assets should have a symbol
        if self.symbol is None:
            return False

        # All assets should have an asset type
        if self.asset_type is None:
            return False

        # If it's an option it should have an expiration date, strike and right
        if self.asset_type == "option":
            if self.expiration is None:
                return False
            if self.strike is None:
                return False
            if self.right is None:
                return False

        return True

    # ========= Serialization methods ===========
    def to_minimal_dict(self) -> dict:
        """
        Return a minimal dictionary representation of the asset for progress logging.

        This creates a lightweight representation suitable for real-time progress updates,
        containing only the essential fields needed to identify the asset.

        Returns
        -------
        dict
            A minimal dictionary with keys:
            - symbol: The asset symbol (e.g., "AAPL", "SPY")
            - type: The asset type (e.g., "stock", "option", "future")
            - For options: strike, exp (expiration), right (CALL/PUT), mult (multiplier)
            - For futures: exp (expiration), mult (multiplier if != 1)

        Example
        -------
        >>> asset = Asset(symbol="AAPL")
        >>> asset.to_minimal_dict()
        {'symbol': 'AAPL', 'type': 'stock'}

        >>> option = Asset(symbol="AAPL", asset_type="option", strike=150,
        ...                expiration=date(2024, 12, 20), right="CALL")
        >>> option.to_minimal_dict()
        {'symbol': 'AAPL', 'type': 'option', 'strike': 150.0, 'exp': '2024-12-20', 'right': 'CALL', 'mult': 100}
        """
        return dict(self._cached_minimal_dict)

    def to_dict(self):
        result = {
            "symbol": self.symbol,
            "asset_type": self.asset_type,
            "expiration": self.expiration.strftime("%Y-%m-%d") if self.expiration else None,
            "auto_expiry": self.auto_expiry,
            "strike": self.strike,
            "right": self.right,
            "multiplier": self.multiplier,
            "leverage": self.leverage,
            "precision": self.precision,
            "underlying_asset": self.underlying_asset.to_dict() if self.underlying_asset else None,
        }

        if getattr(self, "chain_id", None) is not None:
            result.update(chain_id=self.chain_id, token_address=self.token_address, decimals=self.decimals)
        if getattr(self, "outcome", None) is not None:
            result["outcome"] = self.outcome
        if getattr(self, "contract_spec", None) is not None:
            result["contract_spec"] = self.contract_spec.to_dict()
        if getattr(self, "_explicit_multiplier", False):
            result["explicit_multiplier"] = True
        auto_synced_mult = getattr(self, "_lumibot_auto_synced_multiplier", None)
        if auto_synced_mult is not None:
            result["auto_synced_multiplier"] = auto_synced_mult
        return result

    @classmethod
    def from_dict(cls, data):
        """Reconstruct an Asset from a serialized dict.

        Legacy payloads without ``explicit_multiplier`` treat a futures multiplier of ``1``
        as an unspecified default so contract metadata sync remains enabled after restore.
        """
        asset = cls(
            symbol=data["symbol"],
            asset_type=data.get("asset_type", data.get("type", "stock")),
            expiration=data.get("expiration", data.get("exp")),
            auto_expiry=data.get("auto_expiry"),
            strike=data.get("strike", 0),
            right=data.get("right"),
            multiplier=data.get("multiplier", data.get("mult")),
            leverage=data.get("leverage", 1),
            chain_id=data.get("chain_id"),
            token_address=data.get("token_address"),
            decimals=data.get("decimals"),
            precision=data.get("precision"),
            underlying_asset=cls.from_dict(data["underlying_asset"]) if data.get("underlying_asset") else None,
            outcome=data.get("outcome"),
            contract_spec=data.get("contract_spec"),
        )
        if "explicit_multiplier" in data:
            asset._explicit_multiplier = bool(data["explicit_multiplier"])
        elif data.get("auto_synced_multiplier") is not None and data.get("auto_synced_multiplier") == asset.multiplier:
            asset._explicit_multiplier = False
        else:
            default_mult = 100 if asset.asset_type == cls.AssetType.OPTION else 1
            if asset.multiplier == default_mult:
                asset._explicit_multiplier = False
        if data.get("auto_synced_multiplier") is not None:
            asset._lumibot_auto_synced_multiplier = data["auto_synced_multiplier"]
        return asset

    def _calculate_auto_expiry(self, auto_expiry):
        """
        Calculate automatic expiry date for futures contracts

        Parameters
        ----------
        auto_expiry : str
            Type of auto expiry: 'front_month', 'next_quarter', 'auto', or True

        Returns
        -------
        datetime.date
            The calculated expiry date
        """
        from datetime import date

        current_date = date.today()

        # Handle different auto_expiry options
        if auto_expiry in [True, Asset.AutoExpiry.AUTO, Asset.AutoExpiry.FRONT_MONTH]:
            return self._get_front_month_expiry(current_date)
        elif auto_expiry == Asset.AutoExpiry.NEXT_QUARTER:
            return self._get_next_quarterly_expiry(current_date)
        else:
            # Default to front month if unrecognized option
            return self._get_front_month_expiry(current_date)

    def _get_front_month_expiry(self, current_date):
        """Get the front month (nearest) futures expiry"""
        # Standard futures expiry: 3rd Friday of the month
        # For active months, use quarterly cycle: Mar, Jun, Sep, Dec
        quarterly_months = [3, 6, 9, 12]

        current_year = current_date.year
        current_month = current_date.month

        # Find the next quarterly month
        target_month = None
        target_year = current_year

        for month in quarterly_months:
            if month >= current_month:
                target_month = month
                break

        # If no month found in current year, use March of next year
        if target_month is None:
            target_month = 3
            target_year += 1

        # Calculate 3rd Friday of the target month
        third_friday = self._get_third_friday(target_year, target_month)

        # If we're in the expiry month and past the 3rd Friday, move to next quarter
        if target_year == current_year and target_month == current_month and current_date >= third_friday:
            next_quarter_idx = (quarterly_months.index(target_month) + 1) % len(quarterly_months)
            if next_quarter_idx == 0:  # Wrapped around to March of next year
                target_year += 1
                target_month = 3
            else:
                target_month = quarterly_months[next_quarter_idx]
            third_friday = self._get_third_friday(target_year, target_month)

        return third_friday

    def _get_next_quarterly_expiry(self, current_date):
        """Get the next quarterly expiry (Mar, Jun, Sep, Dec)"""
        # This is the same as front month for most futures since they follow quarterly cycles
        return self._get_front_month_expiry(current_date)

    def _get_third_friday(self, year, month):
        """Calculate the 3rd Friday of a given month/year"""
        from datetime import date, timedelta

        # Start with the first day of the month
        first_day = date(year, month, 1)

        # Find the first Friday
        days_until_friday = (4 - first_day.weekday()) % 7  # Friday is day 4
        first_friday = first_day + timedelta(days=days_until_friday)

        # Add 14 days to get the third Friday
        third_friday = first_friday + timedelta(days=14)

        return third_friday

    # ========== Continuous Futures Resolution Methods ==========

    def resolve_continuous_futures_contract(
        self,
        reference_date: datetime = None,
        year_digits: int = 2,
    ) -> str:
        """
        Resolve a continuous futures asset to a specific contract symbol with
        controllable year formatting.

        Parameters
        ----------
        reference_date : datetime, optional
            Reference date for contract resolution. Defaults to ``datetime.now()``.
        year_digits : int, optional
            Number of digits to use for the year portion. Supported values:
            ``1`` (e.g., ``MNQZ5``), ``2`` (default, e.g., ``MNQZ25``), and ``4``
            (e.g., ``MNQZ2025``).

        Returns
        -------
        str
            Formatted futures contract symbol.

        Raises
        ------
        ValueError
            If invoked on a non-continuous futures asset or if ``year_digits`` is
            unsupported.
        """
        variants = self.resolve_continuous_futures_contract_variants(reference_date)

        if year_digits not in variants:
            raise ValueError(
                f"Unsupported year_digits={year_digits} for futures contract formatting"
            )

        return variants[year_digits]

    def resolve_continuous_futures_contract_variants(
        self, reference_date: datetime = None
    ) -> dict:
        """
        Resolve a continuous futures contract and return multiple formatting variants.

        Parameters
        ----------
        reference_date : datetime, optional
            Reference date for contract resolution. Defaults to ``datetime.now()``.

        Returns
        -------
        dict
            Dictionary containing contract variants keyed by the number of year
            digits (1, 2, 4) along with metadata keys ``base``, ``target_year`` and
            ``target_month``.

        Raises
        ------
        ValueError
            If invoked on a non-continuous futures asset.
        """
        if self.asset_type != self.AssetType.CONT_FUTURE:
            raise ValueError(
                "resolve_continuous_futures_contract_variants() can only be called on CONT_FUTURE assets"
            )

        base_contract, target_year, target_month, effective_reference = (
            self._determine_continuous_contract_components(reference_date)
        )

        variants = self._build_contract_variants(base_contract, target_year)
        variants["base"] = base_contract
        variants["target_year"] = target_year
        variants["target_month"] = target_month

        self._warn_on_outdated_contract(effective_reference, target_year, target_month, variants[2])

        return variants

    def get_potential_futures_contracts(self, reference_date: datetime = None) -> list:
        """
        Get a list of potential futures contracts in order of preference.

        This is useful for data sources or brokers that need to try multiple
        contract symbols to find available data.

        Returns
        -------
        list
            List of potential contract symbols in order of preference

        Raises
        ------
        ValueError
            If called on a non-continuous futures asset
        """
        if self.asset_type != self.AssetType.CONT_FUTURE:
            raise ValueError(
                f"get_potential_futures_contracts() can only be called on CONT_FUTURE assets, got {self.asset_type}"
            )

        return self._generate_potential_contracts(reference_date)

    def _generate_current_futures_contract(self, reference_date: datetime = None) -> str:
        """
        Generate the most appropriate futures contract for the given date.

        Parameters
        ----------
        reference_date : datetime, optional
            Reference date for contract resolution. If None, uses current date.

        Returns
        -------
        str
            Contract symbol (e.g., 'MESU25')
        """
        variants = self.resolve_continuous_futures_contract_variants(reference_date)
        return variants[2]

    def _generate_potential_contracts(self, reference_date: datetime = None) -> list:
        """
        Generate potential contract symbols in order of preference.

        Returns
        -------
        list
            List of contract symbols
        """
        now = reference_date or datetime.now()
        y = now.year
        m = now.month
        d = now.day

        # Compute quarterly anchors (Mar, Jun, Sep, Dec) succinctly
        quarter_months = [3, 6, 9, 12]

        # Find the index of the first quarterly month >= current month; if none, wrap to next year
        idx = next((i for i, qm in enumerate(quarter_months) if qm >= m), None)
        if idx is None:
            idx = 0
            y += 1

        # Mid-month roll rule: if we're in a quarterly month and past mid-month (>=15), advance to next quarter
        if m in quarter_months and d >= 15:
            idx = (idx + 1) % 4
            if idx == 0:
                y += 1

        q1_month, q1_year = quarter_months[idx], y

        # Helper to advance N quarters ahead
        def advance_quarter(month: int, year: int, steps: int = 1):
            i = quarter_months.index(month)
            new_i = i + steps
            return quarter_months[new_i % 4], year + (new_i // 4)

        # Next two quarters
        q2_month, q2_year = advance_quarter(q1_month, q1_year, 1)
        q3_month, q3_year = advance_quarter(q2_month, q2_year, 1)
        target_quarters = [(q1_month, q1_year), (q2_month, q2_year), (q3_month, q3_year)]

        potential_contracts = []

        # Local helper to generate all standard variants for a given month code/year
        # Add quarterly contracts in multiple formats
        for month, year in target_quarters:
            month_code = FUTURES_MONTH_CODES.get(month, "Z")
            base = f"{self.symbol}{month_code}"
            variants = self._build_contract_variants(base, year)
            potential_contracts.append(variants[2])  # Standard (two-digit year)
            potential_contracts.append(variants[1])  # Single-digit year
            potential_contracts.append(f"{self.symbol}.{month_code}{year % 100:02d}")  # Dot notation
            potential_contracts.append(variants[4])  # Full year variant

        # Monthly backups: next 3 months from now
        for moff in range(1, 4):
            tm = m + moff
            ty = y
            while tm > 12:
                tm -= 12
                ty += 1
            mc = FUTURES_MONTH_CODES.get(tm, 'H')
            base = f"{self.symbol}{mc}"
            variants = self._build_contract_variants(base, ty)
            for variant in (variants[2], variants[1]):
                if variant not in potential_contracts:
                    potential_contracts.append(variant)

        # De-duplicate preserving order
        seen = set()
        unique = []
        for c in potential_contracts:
            if c not in seen:
                seen.add(c)
                unique.append(c)

        # Ensure the resolved primary contract appears first so downstream
        # consumers try the preferred contract before fallbacks.
        try:
            primary = self.resolve_continuous_futures_contract(reference_date)
        except ValueError:
            primary = None
        if primary and primary in unique:
            unique.remove(primary)
            unique.insert(0, primary)

        return unique

    def _determine_continuous_contract_components(
        self, reference_date: datetime = None
    ) -> tuple[str, int, int, datetime]:
        """Return base symbol, target year/month, and effective reference date."""
        if reference_date is None:
            reference_date = datetime.now()

        from lumibot.tools import futures_roll

        target_year, target_month = futures_roll.determine_contract_year_month(
            self.symbol,
            reference_date,
        )

        month_code = FUTURES_MONTH_CODES.get(target_month, "U")
        base_contract = f"{self.symbol}{month_code}"

        return base_contract, target_year, target_month, reference_date

    @staticmethod
    def _build_contract_variants(contract_base: str, target_year: int) -> dict:
        """Build contract variants for different year digit formats."""
        two_digit = target_year % 100
        variants = {
            1: f"{contract_base}{two_digit % 10}",
            2: f"{contract_base}{two_digit:02d}",
            4: f"{contract_base}{target_year}",
        }
        return variants

    def _warn_on_outdated_contract(
        self,
        reference_date: datetime,
        target_year: int,
        target_month: int,
        contract: str,
    ) -> None:
        """Emit a warning if the resolved contract is significantly in the past."""
        contract_age_months = (
            (reference_date.year - target_year) * 12 + (reference_date.month - target_month)
        )

        if contract_age_months > 6:
            import logging

            logger = logging.getLogger(__name__)
            logger.warning(
                "⚠️ FUTURES CONTRACT WARNING: Resolved %s continuous future to %s "
                "which is %s months old (target: %04d-%02d). Consider adjusting the backtest window.",
                self.symbol,
                contract,
                contract_age_months,
                target_year,
                target_month,
            )

class AssetsMapping(UserDict):
    def __init__(self, mapping):
        UserDict.__init__(self, mapping)
        symbols_mapping = {k.symbol: v for k, v in mapping.items()}
        self._symbols_mapping = symbols_mapping

    def __missing__(self, key):
        if isinstance(key, str):
            if key in self._symbols_mapping:
                return self._symbols_mapping[key]
        raise KeyError(key)

    def __contains__(self, key):
        if isinstance(key, str):
            return key in self._symbols_mapping
        return key in self.data

    def __setitem__(self, key, value):
        if isinstance(key, str):
            self.data[Asset(symbol=key)] = value
        else:
            self.data[key] = value
