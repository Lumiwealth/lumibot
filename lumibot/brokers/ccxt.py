from __future__ import annotations

import math
import os
import re
import time
from collections import OrderedDict, deque
from copy import deepcopy
from threading import Lock

from lumibot._lazy_imports import LazyLogger, LazyModule, lazy_class

from .broker import Broker, LumibotBrokerAPIError
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED, OrderSupport  # noqa: F401

logger = LazyLogger(__name__)

# Exchanges whose ccxt adapter passes ``timeInForce`` through unmapped and whose API
# uses its own words. Phemex answers GTC/IOC/FOK with 39999 "Error in place order".
_NATIVE_TIME_IN_FORCE = {
    "phemex": {"GTC": "GoodTillCancel", "IOC": "ImmediateOrCancel", "FOK": "FillOrKill", "PO": "PostOnly"},
}

# Exchanges that keep conditional/stop/trigger open orders on a separate REST query
# selected via CCXT's unified ``params={"trigger": True}`` flag.
_SEPARATE_TRIGGER_OPEN_ORDER_EXCHANGES = frozenset({
    "okx",
    "bybit",
    "bitget",
    "gate",
    "kucoin",
    "kucoinfutures",
    "modetrade",
    "woofipro",
    "bingx",
    "mexc",
    "htx",
})

# Raw ``order["info"]`` keys inspected by LumiBot's CCXT parser/reconciliation logic.
_CCXT_ORDER_INFO_KEEP_KEYS = frozenset({
    "posSide",
    "positionSide",
    "holdSide",
    "positionIdx",
    "reduceOnly",
    "feeCurrency",
    "cumFeeRv",
    "cumFeeEv",
    "ordType",
    "stopLoss",
    "takeProfit",
    "triggerPrice",
    "clientOrderId",
    "algo_order_id",
    "algoOrderId",
    "root_algo_order_id",
    "rootAlgoOrderId",
    "trigger_price",
    "algo_status",
    "root_algo_status",
    "algoStatus",
    "rootAlgoStatus",
    "algo_type",
    "algoType",
})

# Major USD-pegged stablecoins valued 1:1 against USD only when the exchange
# lists no market conversion path (e.g. USDC-collateral perpetual venues).
_USD_STABLECOINS = frozenset({"USDC", "USDT", "DAI", "FDUSD", "USDP", "TUSD", "PYUSD"})

# Max symbols per batch fetch_tickers call when valuing multi-asset balances.
_VALUATION_BATCH_CHUNK_SIZE = 200
# Short TTL for batch-fetched valuation prices so concurrent balance refreshes coalesce.
_VALUATION_CACHE_TTL_SECONDS = 15.0

# Raw algo/stop status values returned inside ``response["info"]`` (e.g. Mode Trade / Orderly).
_ALGO_STATUS_TO_UNIFIED = {
    "NEW": "open",
    "OPEN": "open",
    "PENDING": "open",
    "INCOMPLETE": "open",
    "PARTIAL_FILLED": "open",
    "PARTIALLY_FILLED": "open",
    "EDIT_SENT": "open",
    "FILLED": "closed",
    "COMPLETED": "closed",
    "CANCELLED": "canceled",
    "CANCELED": "canceled",
    "CANCEL_SENT": "canceled",
    "CANCEL_ALL_SENT": "canceled",
    "REJECTED": "rejected",
    "EXPIRED": "expired",
}


def _slim_ccxt_order_row(response):
    """Copy a cached CCXT order dict while stripping bloated unused raw ``info`` fields."""
    row = dict(response)
    info = row.get("info")
    if isinstance(info, dict) and info:
        row["info"] = {k: v for k, v in info.items() if k in _CCXT_ORDER_INFO_KEEP_KEYS}
    return row
TYPE_CHECKING = False
json = LazyModule("json")
datetime = LazyModule("datetime")
Asset = lazy_class("lumibot.entities", "Asset")
Order = lazy_class("lumibot.entities", "Order")
Decimal = lazy_class("decimal", "Decimal")

if TYPE_CHECKING:
    from lumibot.entities import Position


def colored(*args, **kwargs):
    from termcolor import colored as _colored

    return _colored(*args, **kwargs)


def _position_class():
    from lumibot.entities import Position

    return Position


class Ccxt(Broker):
    """
    Crypto broker using CCXT.
    """

    # Activity-epoch- and iteration-guarded short burst cache for live get_position/get_positions.
    # Prevents multi-pair scanners from firing hundreds of redundant fetch_balance() calls inside
    # a single iteration while immediately invalidating on every submit, modify, cancel, fill, or
    # stream update and always refreshing on max_age=0 or each new iteration.
    DEFAULT_LIVE_POSITION_CACHE_TTL_SECONDS = 5.0

    # Activity-epoch- and iteration-guarded short burst cache for live broad get_orders().
    # Prevents per-symbol reconciliation loops from firing hundreds of redundant open-order REST
    # bursts inside a single iteration while immediately invalidating on every submit, modify,
    # cancel, fill, or stream update and always refreshing on max_age=0, targeted identifier
    # lookups, or each new iteration.
    DEFAULT_LIVE_ORDER_CACHE_TTL_SECONDS = 5.0

    # Bounded retry policy for read-only CCXT account and open-order REST fetches on transient
    # network/availability errors (NEVER applied to mutating create/cancel/edit order endpoints).
    READ_RETRY_MAX_RETRIES = 2
    READ_RETRY_BACKOFF_SECONDS = (0.5, 1.5)

    # Trailing stops depend on the exchange (see supports_order); compound orders
    # use the exchange's own attached-order parameters through custom_params.
    ORDER_SUPPORT = {
        "market": ORDER_NATIVE, "limit": ORDER_NATIVE, "stop": ORDER_NATIVE, "stop_limit": ORDER_NATIVE,
        "trailing_stop": ORDER_NATIVE,
        "bracket": (ORDER_UNSUPPORTED, "Bracket orders are not supported by CCXT in LumiBot; use the exchange's "
                    "native attached-order parameters through custom_params."),
        "oto": (ORDER_UNSUPPORTED, "OTO orders are not supported by CCXT in LumiBot; use the exchange's native "
                "attached-order parameters through custom_params."),
        "oco": (ORDER_UNSUPPORTED, "OCO orders are not supported by CCXT in LumiBot; use the exchange's native "
                "attached-order parameters through custom_params."),
        "trailing_leg": ORDER_UNSUPPORTED,
        "stop_limit_leg": ORDER_UNSUPPORTED,
    }


    def __init__(self, config, data_source: CcxtData = None, max_workers=20, chunk_size=100, **kwargs):
        from lumibot.data_sources import CcxtData

        if data_source is None:
            data_source = CcxtData(config, max_workers=max_workers, chunk_size=chunk_size)
        if not isinstance(data_source, CcxtData):
            raise ValueError(f"Ccxt Broker's Data Source must be of type {CcxtData}")
        self.api = data_source.api
        self._contract_accounts_lock = Lock()
        self._contract_accounts_cache = None
        self._balance_snapshot_lock = Lock()
        self._balance_snapshot = None
        self._balance_snapshot_epoch = 0
        self._stream_orders = OrderedDict()
        self._stream_order_scopes = {}
        self._submitted_orders = {}
        self._pending_client_orders = {}
        self._orders_bootstrapped = False
        self._order_stream_generation = 0
        self._order_bootstrap_lock = Lock()
        self._rest_order_buffer = None
        self._order_read_markets = None
        self._closed_order_read_days = None
        self._applied_leverage = {}
        broker_config = config
        if isinstance(config, dict):
            from lumibot.tools.pem_utils import normalize_pem_key

            broker_config = dict(config)
            for key_field in ("secret", "privateKey"):
                if isinstance(broker_config.get(key_field), str):
                    broker_config[key_field] = normalize_pem_key(broker_config[key_field])
        super().__init__(name="ccxt", config=broker_config, data_source=data_source, max_workers=max_workers, **kwargs)

        # Override default market setting for crypto to be 24/7, but still respect config/env if set
        self.market = (config.get("MARKET") if config else None) or os.environ.get("MARKET") or "24/7"
        self.fetch_open_orders_last_request_time = None
        self.binance_all_orders_rate_limit = 5
        if not isinstance(self.data_source, CcxtData):
            raise ValueError(f"Ccxt Broker's Data Source must be of type {CcxtData}")
        self.api = self.data_source.api

    def _order_checkpoint_account_identity(self):
        """Stable non-secret account binding for CCXT order checkpoints across restarts."""
        config = getattr(self, "config", None)
        if not isinstance(config, dict):
            config = getattr(getattr(self, "data_source", None), "config", None)
        if not isinstance(config, dict):
            config = {}

        api = getattr(self, "api", None)
        raw_exchange_id = config.get("exchange_id") or getattr(api, "id", None)
        if not isinstance(raw_exchange_id, str) or not raw_exchange_id.strip():
            return None
        exchange_id = raw_exchange_id.strip().lower()

        if "sandbox" in config:
            sandbox = self._checkpoint_bool(config.get("sandbox"), default=True)
        else:
            raw_sandbox = getattr(api, "isSandboxModeEnabled", None)
            sandbox = raw_sandbox if isinstance(raw_sandbox, bool) else True
        environment = "sandbox" if sandbox else "live"

        options = config.get("options") if isinstance(config.get("options"), dict) else {}
        raw_subaccount = (
            config.get("subaccount")
            or config.get("SUBACCOUNT")
            or options.get("subaccount")
            or options.get("SUBACCOUNT")
        )
        subaccount = (
            str(raw_subaccount).strip()
            if isinstance(raw_subaccount, (str, int)) and str(raw_subaccount).strip()
            else None
        )

        identity = {
            "exchange_id": exchange_id,
            "environment": environment,
        }
        if subaccount:
            identity["subaccount"] = subaccount

        explicit_account = (
            getattr(self, "account_number", None)
            or getattr(self, "account_id", None)
            or config.get("account_id")
            or config.get("ACCOUNT_ID")
            or config.get("account_number")
            or config.get("ACCOUNT_NUMBER")
        )
        if isinstance(explicit_account, (str, int)) and str(explicit_account).strip():
            identity["account_id"] = str(explicit_account).strip()
            return identity

        raw_wallet = config.get("walletAddress") or getattr(api, "walletAddress", None)
        if isinstance(raw_wallet, str) and raw_wallet.strip():
            identity["wallet_address"] = raw_wallet.strip().lower()
            return identity

        raw_key = config.get("apiKey") or getattr(api, "apiKey", None)
        raw_uid = config.get("uid") or getattr(api, "uid", None)
        key_parts = [
            str(part).strip()
            for part in (raw_key, raw_uid)
            if isinstance(part, (str, int)) and str(part).strip()
        ]
        if not key_parts:
            return None
        fingerprint = self._checkpoint_identity_fingerprint(
            "ccxt", exchange_id, environment, subaccount or "", *key_parts
        )
        if not fingerprint:
            return None
        identity["key_fingerprint"] = fingerprint
        return identity

    def _ensure_markets_loaded(self):
        ensure = getattr(self.data_source, "_ensure_markets_loaded", None)
        if callable(ensure):
            ensure()

    def get_market(self, asset, quote=None):
        return self.data_source.get_market(asset, quote)

    def get_asset(self, symbol):
        """Build an asset from provider metadata; contract quantities are contracts."""
        market = self.get_market(symbol)
        if market.get("option"):
            # CCXT options map to LumiBot option assets (base, expiry, strike, right).
            expiry = datetime.datetime.fromtimestamp(market["expiry"] / 1000, tz=datetime.timezone.utc).date()
            strike = market["strike"]
            strike = int(strike) if float(strike).is_integer() else float(strike)
            return Asset(market["base"], asset_type="option", expiration=expiry, strike=strike,
                         right=str(market["optionType"]).upper(), multiplier=market.get("contractSize") or 1)
        if market.get("contract"):
            return Asset(market["symbol"], asset_type="crypto_future", multiplier=market["contractSize"],
                         contract_spec=self.get_contract_spec(market["symbol"]))
        return Asset(market["base"], asset_type="crypto")

    def get_order_size_rules(self, asset, quote=None):
        """Smallest order and quantity step from the exchange's market info.

        The published amount minimum when there is one, else the amount step (Phemex
        BTC/USDT:USDT publishes only a 0.001 step). Contract markets size in contracts.
        """
        import ccxt
        from decimal import Decimal

        market = self.get_market(asset, quote)
        precision = (market.get("precision") or {}).get("amount")
        step = None
        if precision is not None:
            mode = getattr(self.api, "precisionMode", ccxt.DECIMAL_PLACES)
            if mode == ccxt.TICK_SIZE:
                step = Decimal(str(precision))
            elif mode == ccxt.DECIMAL_PLACES:
                step = Decimal(1).scaleb(-int(precision))
        minimum = ((market.get("limits") or {}).get("amount") or {}).get("min")
        min_cost = ((market.get("limits") or {}).get("cost") or {}).get("min")
        contract = bool(market.get("contract"))
        size = market.get("contractSize")
        return {
            "min_quantity": Decimal(str(minimum)) if minimum is not None else step,
            "quantity_step": step,
            "min_notional": Decimal(str(min_cost)) if min_cost is not None else None,
            "contract_size": Decimal(str(size)) if contract and size is not None else None,
            "quantity_unit": "contracts" if contract else "base",
        }

    def get_contract_spec(self, asset, quote=None):
        from lumibot.entities import ContractSpec

        return ContractSpec.from_ccxt_market(self.get_market(asset, quote))

    @staticmethod
    def _position_side(response):
        """Hedge leg named by a unified or native exchange field, else None (netted)."""
        info = response.get("info") or {}
        for side in (response.get("positionSide"), info.get("posSide"), info.get("positionSide"),
                     info.get("holdSide")):
            if side is not None and str(side).lower() in ("long", "short"):
                return str(side).lower()
        # Position index: 1 = buy-side hedge leg, 2 = sell-side hedge leg, 0 = one-way.
        # Phemex order lists name the leg the same way in posSide (1 Long, 2 Short, 3 Merged).
        for index in (info.get("positionIdx"), info.get("posSide")):
            index = str("" if index is None else index).strip()
            if index in ("1", "2"):
                return "long" if index == "1" else "short"
        side = str(response.get("side") or "").lower()
        # Unified positions name their leg long/short; orders say buy/sell, which is not a leg.
        return side if response.get("hedged") and side in ("long", "short") else None

    @staticmethod
    def _phemex_uses_real_values(market):
        return (market.get("info") or {}).get("type") == "PerpetualV2"

    def _phemex_contract_accounts(self):
        """Read every metadata-discovered settlement wallet and its positions.

        Phemex V2 uses the G endpoints and unscaled Rv values. Legacy contracts
        use the original endpoints and currency-specific Ev scaling. Routing by
        product metadata also covers newly listed settlement currencies.
        """
        import ccxt

        self._ensure_markets_loaded()
        with self._contract_accounts_lock:
            started_at = time.monotonic()
            cache_epoch_before = getattr(self, "_live_position_cache_epoch", 0)
            snap_epoch_before = getattr(self, "_balance_snapshot_epoch", 0)
            activity_epoch_before = getattr(self, "_order_activity_epoch", 0)
            iteration_before = getattr(self, "_live_iteration_id", 0)
            base_cache_ttl = min(1.0, self._balance_snapshot_seconds())
            requested_max_age = self._requested_account_snapshot_max_age()
            effective_cache_ttl = (
                min(base_cache_ttl, requested_max_age)
                if requested_max_age is not None
                else base_cache_ttl
            )
            cached = self._contract_accounts_cache
            if effective_cache_ttl > 0.0 and cached is not None:
                if (
                    len(cached) == 6
                    and cached[2] == cache_epoch_before
                    and cached[3] == snap_epoch_before
                    and cached[4] == activity_epoch_before
                    and cached[5] == iteration_before
                    and 0.0 <= started_at - cached[0] < effective_cache_ttl
                ):
                    return cached[1]
                if len(cached) == 2 and 0.0 <= started_at - cached[0] < effective_cache_ttl:
                    return cached[1]
            groups = {}
            for market in self.api.markets.values():
                if market.get("contract"):
                    groups.setdefault((market["settle"], self._phemex_uses_real_values(market)), []).append(market)
            result = {"positions": [], "balances": {}}
            for (settle, real), markets in sorted(groups.items()):
                currency = self.api.currency(settle)
                request = {"currency": currency["id"]}
                endpoint = self.api.privateGetGAccountsAccountPositions if real else self.api.privateGetAccountsAccountPositions
                try:
                    response = self._call_ccxt_read_with_retry(
                        "account",
                        f"phemex_contract_accounts({settle})",
                        lambda ep=endpoint, req=request: ep(dict(req)),
                    )
                except ccxt.ExchangeError as exc:
                    try:
                        error = json.loads(str(exc)[str(exc).index("{"):])
                    except (ValueError, TypeError):
                        error = {}
                    if not isinstance(error, dict):
                        error = {}
                    # 39108 "Currency not supported.": this account has no wallet in
                    # that settlement currency, so it holds nothing there. Retired
                    # catalog entries cause it on mainnet; the testnet lists a USD
                    # contract with no USD wallet. Other errors still raise.
                    if str(error.get("code")) == "39108":
                        logger.warning("Phemex has no %s settlement wallet for this account; skipping it", settle)
                        continue
                    raise
                data = response.get("data") or {}
                account = data.get("account") or {}
                values = {}
                for name, key in (("total", "accountBalance"), ("used", "totalUsedBalance")):
                    if key + "Rv" in account:
                        values[name] = Decimal(str(account[key + "Rv"]))
                    elif key + "Ev" in account:
                        values[name] = Decimal(str(account[key + "Ev"])) / Decimal(10) ** int(currency.get("valueScale", 8))
                    else:
                        raise ValueError(f"Phemex {settle} account omitted {key}")
                values["free"] = values["total"] - values["used"]
                result["balances"][settle] = values
                for raw in data.get("positions") or []:
                    contract = next((item for item in self.api.markets.values()
                                     if item.get("contract") and item["id"] == raw.get("symbol")
                                     and item["settle"] == settle), None)
                    result["positions"].append(self.api.parse_position(raw, contract))
            if (
                base_cache_ttl > 0.0
                and getattr(self, "_live_position_cache_epoch", 0) == cache_epoch_before
                and getattr(self, "_balance_snapshot_epoch", 0) == snap_epoch_before
                and getattr(self, "_order_activity_epoch", 0) == activity_epoch_before
                and getattr(self, "_live_iteration_id", 0) == iteration_before
            ):
                self._contract_accounts_cache = (
                    started_at,
                    result,
                    cache_epoch_before,
                    snap_epoch_before,
                    activity_epoch_before,
                    iteration_before,
                )
            return result

    def _fetch_derivative_positions(self):
        if self.api.id == "phemex":
            return self._phemex_contract_accounts()["positions"]
        # One call per contract type the exchange actually lists (swap first, as before),
        # so dated futures and options positions are read too.
        present = {m.get("type") for m in self.api.markets.values() if m.get("contract")}
        types = [t for t in ("swap", "future", "option") if t in present] or ["swap"]
        positions = []
        for market_type in types:
            try:
                rows = self._call_ccxt_read_with_retry(
                    "account",
                    f"fetch_positions({market_type})",
                    lambda mt=market_type: self.api.fetch_positions(params={"type": mt}),
                )
                positions.extend(rows or [])
            except Exception as exc:
                if market_type == types[0]:
                    raise
                logger.warning("CCXT %s positions for %s could not be read: %s",
                               market_type, self.api.id, type(exc).__name__)
        return positions

    def set_position_mode(self, hedged, asset, params=None):
        market = self.get_market(asset)
        if self.api.id == "phemex" and self._phemex_uses_real_values(market):
            return self.api.privatePutGPositionsSwitchPosModeSync({
                "symbol": market["id"], "targetPosMode": "Hedged" if hedged else "OneWay", **(params or {})})
        return self.api.set_position_mode(hedged, market["symbol"], params or {})

    def set_leverage(self, leverage, asset, params=None):
        pair = self.get_market(asset)["symbol"]
        applied = self.__dict__.setdefault("_applied_leverage", {})
        if not params and applied.get(pair) == leverage:
            return None
        result = self.api.set_leverage(leverage, pair, params or {})
        if not params:
            applied[pair] = leverage
        return result

    def set_margin_mode(self, margin_mode, asset, params=None):
        return self.api.set_margin_mode(margin_mode, self.get_market(asset)["symbol"], params or {})

    def fetch_funding_rate(self, asset, params=None):
        return self.api.fetch_funding_rate(self.get_market(asset)["symbol"], params or {})

    # =========Clock functions=====================

    def get_timestamp(self):
        """Returns the current UNIX timestamp representation from CCXT"""
        logger.warning("The method 'get_time_to_close' is not applicable with Crypto 24/7 markets.")
        return self.api.microseconds() / 1000000

    def is_market_open(self):
        """The market is always open for Crypto.

        Returns
        -------
        True
        """
        return True

    def get_time_to_open(self):
        """Not applicable with Crypto 24/7 markets.

        Returns
        -------
        None
        """
        logger.warning("The method 'get_time_to_open' is not applicable with Crypto 24/7 markets.")
        return None

    def get_time_to_close(self):
        """Not applicable with Crypto 24/7 markets.

        Returns
        -------
        None
        """
        logger.debug("The method 'get_time_to_close' is not applicable with Crypto 24/7 markets.")
        return None

    def is_margin_enabled(self):
        """Check if the broker is using margin trading"""
        return "margin" in self._config and self._config["margin"]

    def _record_ccxt_request(self, kind: str) -> None:
        """Record a real CCXT REST request in live SpeedSummary telemetry (best-effort)."""
        if getattr(self, "IS_BACKTESTING_BROKER", False):
            return
        try:
            self._speed_summary().request(kind)
        except Exception:
            pass

    def _read_retry_max_retries(self) -> int:
        raw = os.environ.get("LUMIBOT_CCXT_READ_MAX_RETRIES")
        if raw is not None and str(raw).strip():
            try:
                value = int(raw)
            except ValueError:
                value = int(getattr(self, "READ_RETRY_MAX_RETRIES", 2))
            return max(0, value)
        return max(0, int(getattr(self, "READ_RETRY_MAX_RETRIES", 2)))

    def _read_retry_backoff_seconds(self) -> tuple[float, ...]:
        raw = os.environ.get("LUMIBOT_CCXT_READ_RETRY_BACKOFF_SECONDS")
        if raw is not None and str(raw).strip():
            parsed = []
            for part in str(raw).split(","):
                part = part.strip()
                if not part:
                    continue
                try:
                    val = float(part)
                except ValueError:
                    parsed = []
                    break
                if not math.isfinite(val) or val < 0.0:
                    parsed = []
                    break
                parsed.append(val)
            if parsed:
                return tuple(parsed)
        raw_attr = getattr(self, "READ_RETRY_BACKOFF_SECONDS", (0.5, 1.5))
        if isinstance(raw_attr, (int, float)):
            val = float(raw_attr)
            return (val if math.isfinite(val) and val >= 0.0 else 0.0,)
        delays = []
        for item in raw_attr or ():
            try:
                val = float(item)
            except (TypeError, ValueError):
                continue
            if math.isfinite(val) and val >= 0.0:
                delays.append(val)
        return tuple(delays)

    @staticmethod
    def _is_transient_ccxt_read_error(exc: Exception) -> bool:
        import ccxt

        if isinstance(exc, ccxt.ExchangeError):
            return False
        return isinstance(
            exc,
            (
                ccxt.RequestTimeout,
                ccxt.NetworkError,
                ccxt.DDoSProtection,
                ccxt.ExchangeNotAvailable,
            ),
        )

    @staticmethod
    def _is_permanent_unsupported_ccxt_read_error(exc: Exception) -> bool:
        import ccxt

        return isinstance(exc, (ccxt.NotSupported, ccxt.AccountNotEnabled, ccxt.PermissionDenied))

    def _call_ccxt_read_with_retry(self, kind: str, operation: str, fn):
        """Execute a read-only CCXT REST call with bounded retry on transient network errors.

        NEVER use for mutating order calls (create_order, cancel_order, edit_order).
        Every actual REST attempt is recorded in SpeedSummary via ``_record_ccxt_request``.
        """
        max_retries = self._read_retry_max_retries()
        backoff_schedule = self._read_retry_backoff_seconds()
        total_attempts = max_retries + 1
        exchange_id = getattr(getattr(self, "api", None), "id", "ccxt")

        for attempt in range(total_attempts):
            self._record_ccxt_request(kind)
            try:
                return fn()
            except Exception as exc:
                if attempt >= max_retries or not self._is_transient_ccxt_read_error(exc):
                    raise
                delay = (
                    backoff_schedule[min(attempt, len(backoff_schedule) - 1)]
                    if backoff_schedule
                    else 0.0
                )
                logger.warning(
                    "CCXT read '%s' on %s hit transient %s (attempt %d/%d); retrying in %.2fs",
                    operation,
                    exchange_id,
                    type(exc).__name__,
                    attempt + 1,
                    total_attempts,
                    delay,
                )
                if delay > 0.0:
                    time.sleep(delay)

    def _balance_snapshot_seconds(self) -> float:
        env_pos_ttl = os.environ.get("LUMIBOT_LIVE_POSITION_CACHE_TTL")
        if env_pos_ttl is not None and str(env_pos_ttl).strip():
            if self._default_live_position_cache_ttl() <= 0.0:
                return 0.0
        raw = os.environ.get("CCXT_BALANCE_SNAPSHOT_SECONDS")
        if raw is not None and str(raw).strip():
            try:
                value = float(raw)
            except ValueError:
                return 1.0
            return value if value > 0.0 and math.isfinite(value) else 0.0
        if env_pos_ttl is not None and str(env_pos_ttl).strip():
            return min(1.0, self._default_live_position_cache_ttl())
        return 1.0

    def _drop_account_snapshot(self) -> None:
        lock = self.__dict__.setdefault("_balance_snapshot_lock", Lock())
        with lock:
            self._balance_snapshot_epoch = getattr(self, "_balance_snapshot_epoch", 0) + 1
            self._balance_snapshot = None
        self._contract_accounts_cache = None

    def _fetch_balance(self):
        params = {"type": "spot"} if self.api.id == "phemex" else {}

        if self.is_margin_enabled():
            params["type"] = "margin"

        params_key = tuple(sorted(params.items()))
        base_seconds = self._balance_snapshot_seconds()
        requested_max_age = self._requested_account_snapshot_max_age()
        effective_seconds = (
            min(base_seconds, requested_max_age)
            if requested_max_age is not None
            else base_seconds
        )
        lock = self.__dict__.setdefault("_balance_snapshot_lock", Lock())
        now = time.monotonic()
        cached_payload = None
        with lock:
            snap_epoch = getattr(self, "_balance_snapshot_epoch", 0)
            activity_epoch = getattr(self, "_order_activity_epoch", 0)
            iteration_id = getattr(self, "_live_iteration_id", 0)
            cached = getattr(self, "_balance_snapshot", None)
            if (
                effective_seconds > 0.0
                and cached is not None
                and cached[1] == params_key
                and cached[2] == snap_epoch
                and cached[3] == activity_epoch
                and cached[4] == iteration_id
                and 0.0 <= now - cached[0] < effective_seconds
            ):
                cached_payload = cached[5]
        if cached_payload is not None:
            return deepcopy(cached_payload)

        response = self._call_ccxt_read_with_retry(
            "account",
            "fetch_balance",
            lambda: self.api.fetch_balance(dict(params)),
        )
        if base_seconds > 0.0:
            snapshot_copy = deepcopy(response)
            with lock:
                if (
                    getattr(self, "_balance_snapshot_epoch", 0) == snap_epoch
                    and getattr(self, "_order_activity_epoch", 0) == activity_epoch
                    and getattr(self, "_live_iteration_id", 0) == iteration_id
                ):
                    self._balance_snapshot = (
                        now,
                        params_key,
                        snap_epoch,
                        activity_epoch,
                        iteration_id,
                        snapshot_copy,
                    )
        return response

    # =========Positions functions==================
    @staticmethod
    def _balance_rows(balances):
        """Read CCXT's unified currency maps, including older per-currency results."""
        reserved = {"total", "free", "used", "info", "timestamp", "datetime", "debt"}
        totals = balances.get("total") or {}
        currencies = set(totals)
        currencies.update(key for key, value in balances.items()
                          if key not in reserved and isinstance(value, dict) and "total" in value)
        for currency in sorted(currencies):
            row = balances.get(currency) or {}
            total = totals.get(currency, row.get("total"))
            if total is None or Decimal(str(total)) == 0:
                continue
            free = (balances.get("free") or {}).get(currency, row.get("free"))
            used = (balances.get("used") or {}).get(currency, row.get("used"))
            if free is None and used is not None:
                free = Decimal(str(total)) - Decimal(str(used))
            if used is None and free is not None:
                used = Decimal(str(total)) - Decimal(str(free))
            yield {"currency": currency, "total": total, "free": free, "used": used}

    def _currency_conversion_path(self, currency, quote):
        """Use quoted base/quote prices without assuming currency parity.

        Preserve the existing direct/inverse pair choice. Prefer a spot-only
        route before using contract reference prices; option premiums cannot
        value their underlying currency.
        """
        direct, inverse = f"{currency}/{quote}", f"{quote}/{currency}"
        if direct in self.api.markets:
            return [(direct, False)]
        if inverse in self.api.markets:
            return [(inverse, True)]
        markets = [market for market in self.api.markets.values()
                   if market.get("active") is not False and not market.get("option")
                   and market.get("base") and market.get("quote")]
        for include_contracts in (False, True):
            edges = {}
            for market in markets:
                if market.get("contract") and not include_contracts:
                    continue
                base, target, symbol = market["base"], market["quote"], market["symbol"]
                edges.setdefault(base, []).append((target, symbol, False))
                edges.setdefault(target, []).append((base, symbol, True))
            pending, seen = deque([(currency, [])]), {currency}
            while pending:
                current, path = pending.popleft()
                for target, symbol, inverted in edges.get(current, []):
                    if target in seen:
                        continue
                    next_path = path + [(symbol, inverted)]
                    if target == quote:
                        return next_path
                    seen.add(target)
                    pending.append((target, next_path))
        return None

    @staticmethod
    def _extract_usable_ticker_price(ticker):
        if not isinstance(ticker, dict):
            return None
        raw = ticker.get("last")
        if raw is None:
            return None
        try:
            price = Decimal(str(raw))
        except Exception:
            return None
        return price if price.is_finite() and price > 0 else None

    def _prefetch_valuation_prices(self, symbols):
        """Batch-fetch valuation prices via fetch_tickers for multi-asset accounts.

        Groups symbols by market type (spot/swap/future) and only uses batch
        ``fetch_tickers`` when a group has 2+ symbols and the exchange supports it.
        Concurrent multi-asset balance refreshes share a short TTL cache so rapid
        calls coalesce into a single batch request instead of hammering public
        per-symbol ticker endpoints.
        """
        from lumibot.data_sources.ccxt_data import call_with_ccxt_rate_limit_retry

        prices = {}
        if len(symbols) < 2:
            return prices

        fetch_tickers = getattr(self.api, "fetch_tickers", None)
        has_map = getattr(self.api, "has", None) or {}
        if not callable(fetch_tickers) or not has_map.get("fetchTickers"):
            return prices

        markets = getattr(self.api, "markets", None) or {}
        groups = {}
        for symbol in symbols:
            market_type = (markets.get(symbol) or {}).get("type") or "spot"
            groups.setdefault(market_type, []).append(symbol)

        batch_groups = [group for group in groups.values() if len(group) >= 2]
        if not batch_groups:
            return prices

        lock = self.__dict__.setdefault("_valuation_lock", Lock())
        cache = self.__dict__.setdefault("_valuation_ticker_cache", {})
        with lock:
            now = time.monotonic()
            for group in batch_groups:
                missing = []
                for sym in group:
                    entry = cache.get(sym)
                    if entry is not None and (now - entry[0]) <= _VALUATION_CACHE_TTL_SECONDS:
                        prices[sym] = entry[1]
                    else:
                        missing.append(sym)
                if not missing:
                    continue
                for start in range(0, len(missing), _VALUATION_BATCH_CHUNK_SIZE):
                    chunk = missing[start : start + _VALUATION_BATCH_CHUNK_SIZE]
                    try:
                        batch = call_with_ccxt_rate_limit_retry(
                            lambda batch_syms=chunk: fetch_tickers(batch_syms)
                        )
                    except Exception as exc:
                        logger.debug(
                            "CCXT batch fetch_tickers failed for %d symbols on %s; falling back to per-symbol reads: %s",
                            len(chunk),
                            getattr(self.api, "id", "ccxt"),
                            exc,
                        )
                        continue
                    if not isinstance(batch, dict):
                        continue
                    fetched_at = time.monotonic()
                    for sym in chunk:
                        price = self._extract_usable_ticker_price(batch.get(sym))
                        if price is not None:
                            prices[sym] = price
                            cache[sym] = (fetched_at, price)
        return prices

    def _currency_value(self, currency, units, quote_asset, *, _prefetched_prices=None, _path=None):
        from lumibot.data_sources.ccxt_data import call_with_ccxt_rate_limit_retry

        if currency == quote_asset.symbol:
            return units
        path = _path if _path is not None else self._currency_conversion_path(currency, quote_asset.symbol)
        if path is None:
            curr_upper = str(currency or "").upper()
            quote_upper = str(getattr(quote_asset, "symbol", quote_asset) or "").upper()
            if (
                (curr_upper in _USD_STABLECOINS and (quote_upper == "USD" or quote_upper in _USD_STABLECOINS))
                or (curr_upper == "USD" and quote_upper in _USD_STABLECOINS)
            ):
                return units
            logger.warning("No %s valuation market for %s; excluded from CCXT equity", quote_asset, currency)
            return Decimal("0")
        value = units
        for symbol, inverted in path:
            price = _prefetched_prices.get(symbol) if _prefetched_prices is not None else None
            if price is None:
                ticker = call_with_ccxt_rate_limit_retry(lambda sym=symbol: self.api.fetch_ticker(sym))
                price = self._extract_usable_ticker_price(ticker)
                if price is None:
                    raise ValueError(f"No usable CCXT valuation price for {symbol}")
                if _prefetched_prices is not None:
                    _prefetched_prices[symbol] = price
            value = value / price if inverted else value * price
        return value

    def _get_balances_at_broker(self, quote_asset, strategy):
        """Return cash, non-cash holdings plus PnL, and equity in quote units."""
        cash = Decimal("0")
        positions_value = Decimal("0")
        self._ensure_markets_loaded()
        rows = list(self._balance_rows(self._fetch_balance()))
        contracts = None
        if self.api.id == "phemex" and any(m.get("contract") for m in self.api.markets.values()):
            contracts = self._phemex_contract_accounts()
            rows.extend({"currency": currency, **balance} for currency, balance in contracts["balances"].items())

        non_quote_items = []
        for row in rows:
            currency, units = row["currency"], Decimal(str(row["total"]))
            if currency == quote_asset.symbol:
                cash += units
            elif units:
                non_quote_items.append((currency, units))

        contract_pnl_items = []
        if contracts:
            for position in contracts["positions"]:
                pnl = position.get("unrealizedPnl")
                if pnl is None and Decimal(str(position.get("contracts") or 0)) != 0:
                    raise ValueError(f"Phemex omitted unrealized PnL for {position['symbol']}")
                if pnl:
                    settlement = self.get_market(position["symbol"])["settle"]
                    contract_pnl_items.append((settlement, Decimal(str(pnl))))

        paths = {}
        unique_symbols = []
        seen_symbols = set()
        for currency, _ in (*non_quote_items, *contract_pnl_items):
            if currency == quote_asset.symbol or currency in paths:
                continue
            path = self._currency_conversion_path(currency, quote_asset.symbol)
            paths[currency] = path
            if path:
                for symbol, _inverted in path:
                    if symbol not in seen_symbols:
                        seen_symbols.add(symbol)
                        unique_symbols.append(symbol)

        prefetched = self._prefetch_valuation_prices(unique_symbols)

        for currency, units in non_quote_items:
            positions_value += self._currency_value(
                currency,
                units,
                quote_asset,
                _prefetched_prices=prefetched,
                _path=paths.get(currency),
            )
        for settlement, pnl_dec in contract_pnl_items:
            positions_value += self._currency_value(
                settlement,
                pnl_dec,
                quote_asset,
                _prefetched_prices=prefetched,
                _path=paths.get(settlement),
            )
        return float(cash), float(positions_value), float(cash + positions_value)

    def _parse_broker_position(self, position, strategy, orders=None):
        """parse a broker position representation
        into a position object"""
        Position = _position_class()

        if "contracts" in position:
            market = self.get_market(position["symbol"])
            quantity = Decimal(str(position.get("contracts") or 0))
            if position.get("side") == "short":
                quantity = -abs(quantity)
            position_id = position.get("id") if self.api.id != "phemex" else None
            result = Position(strategy, self.get_asset(market["symbol"]), quantity, orders=orders,
                              avg_fill_price=position.get("entryPrice"),
                              position_side=self._position_side(position), position_id=position_id)
            result.current_price = position.get("markPrice")
            result.pnl = position.get("unrealizedPnl")
            result.currency = market["settle"]
            result.exchange = self.api.id
            return result

        symbol = position["currency"]
        hold = position["used"]
        available = position["free"]
        quantity = Decimal(str(position["total"]))

        self._ensure_markets_loaded()
        currency = self.api.currencies.get(symbol) or {}
        precision = currency.get("precision")
        if precision is not None:
            import ccxt

            if self.api.precisionMode == ccxt.DECIMAL_PLACES:
                precision = Decimal("10") ** -precision
            elif self.api.precisionMode == ccxt.SIGNIFICANT_DIGITS:
                # Significant digits cannot be represented as a fixed coin increment.
                precision = None

        asset = Asset(
            symbol=symbol,
            asset_type="crypto",
            precision=precision,
        )

        position_return = Position(strategy, asset, quantity, hold=hold, available=available, orders=orders)
        return position_return

    def _pull_broker_position(self, asset, position_side=None):
        market = self.get_market(asset) if asset.asset_type == "crypto_future" else None
        matches = [row for row in self._pull_broker_positions()
                   if (row.get("symbol") == market["symbol"] if market else row.get("currency") == asset.symbol)
                   and (position_side is None or self._position_side(row) == position_side)]
        if len(matches) > 1:
            raise ValueError(f"Multiple positions for {asset.symbol}; specify position_side")
        return matches[0] if matches else None

    def _pull_broker_positions(self, strategy=None):
        """Read spot holdings using the unified balance contract on every exchange."""
        quote_asset = getattr(strategy, "quote_asset", None) if strategy is not None else None
        if quote_asset is None:
            quote_asset = getattr(self, "quote_asset", None)
        quote = getattr(quote_asset, "symbol", quote_asset) if quote_asset is not None else None
        rows = [row for row in self._balance_rows(self._fetch_balance()) if row["currency"] != quote]
        self._ensure_markets_loaded()
        supports_positions = self.api.has.get("fetchPositions")
        if supports_positions is None:
            # Some CCXT adapters implement the unified method but omit its
            # capability flag. An actual override supplies that capability;
            # keep an explicit False and the base NotSupported method intact.
            from ccxt import Exchange

            implementation = getattr(type(self.api), "fetch_positions", None)
            supports_positions = implementation is not None and implementation is not Exchange.fetch_positions
        if supports_positions and any(m.get("contract") for m in self.api.markets.values()):
            seen = set()
            for position in self._fetch_derivative_positions():
                key = (position["symbol"], self._position_side(position),
                       position.get("id") if self.api.id != "phemex" else None)
                if key not in seen and Decimal(str(position.get("contracts") or 0)) != 0:
                    rows.append(position)
                    seen.add(key)
        return rows

    def _parse_broker_positions(self, broker_positions, strategy):
        """parse a list of broker positions into a
        list of position objects"""
        result = []
        for broker_position in broker_positions:
            new_pos = self._parse_broker_position(broker_position, strategy)

            # Check if the position is not None
            if new_pos is not None:
                result.append(new_pos)

        return result

    def _pull_positions(self, strategy):
        """Get the account positions. return a list of
        position objects"""
        response = self._pull_broker_positions(strategy)
        strategy_name = getattr(strategy, "name", strategy)
        result = self._parse_broker_positions(response, strategy_name)
        return result

    def _pull_position(self, strategy, asset, position_side=None):
        """
        Pull a single position from the broker that matches the asset and strategy. If no position is found, None is
        returned.

        Parameters
        ----------
        strategy: Strategy
            The strategy object that placed the order to pull
        asset: Asset
            The asset to pull the position for

        Returns
        -------
        Position
            The position object for the asset and strategy if found, otherwise None
        """
        response = self._pull_broker_position(asset, position_side=position_side)
        return self._parse_broker_position(response, getattr(strategy, "name", strategy)) if response else None

    @staticmethod
    def _normalize_ccxt_order_response(response):
        """Fill unified order fields from raw ``info`` when an exchange omits them (e.g. Mode Trade algo orders)."""
        if not isinstance(response, dict):
            return response
        info = response.get("info")
        if not isinstance(info, dict) or not info:
            return response

        needs_id = response.get("id") in (None, "")
        needs_trigger = response.get("triggerPrice") is None and response.get("stopPrice") is None
        needs_status = response.get("status") in (None, "")
        needs_amount = response.get("amount") is None
        needs_filled = response.get("filled") is None
        needs_avg = response.get("average") is None
        if not (needs_id or needs_trigger or needs_status or needs_amount or needs_filled or needs_avg):
            return response

        normalized = dict(response)
        if needs_id:
            for key in ("algo_order_id", "algoOrderId", "root_algo_order_id", "rootAlgoOrderId", "order_id", "orderId"):
                raw_id = info.get(key)
                if raw_id not in (None, "", 0, "0"):
                    normalized["id"] = str(raw_id)
                    break
        if needs_trigger:
            raw_trigger = info.get("trigger_price")
            if raw_trigger in (None, ""):
                raw_trigger = info.get("triggerPrice")
            if raw_trigger not in (None, ""):
                normalized["triggerPrice"] = raw_trigger
        if needs_status:
            raw_status = (
                info.get("algo_status")
                or info.get("root_algo_status")
                or info.get("algoStatus")
                or info.get("rootAlgoStatus")
                or info.get("status")
            )
            if raw_status not in (None, ""):
                key = str(raw_status).upper().strip()
                normalized["status"] = _ALGO_STATUS_TO_UNIFIED.get(key, str(raw_status).lower())
        if needs_amount and info.get("quantity") not in (None, ""):
            normalized["amount"] = info["quantity"]
        if needs_filled and info.get("total_executed_quantity") not in (None, ""):
            normalized["filled"] = info["total_executed_quantity"]
        if needs_avg and info.get("average_executed_price") not in (None, "", "0", 0):
            normalized["average"] = info["average_executed_price"]
        return normalized

    @staticmethod
    def _is_trigger_order(order) -> bool:
        """Return True when ``order`` is a stop / trigger / algo order."""
        if order is None:
            return False
        order_type = str(getattr(order, "order_type", "") or "").lower()
        if order_type in ("stop", "stop_limit", "trailing_stop"):
            return True
        if getattr(order, "stop_price", None) is not None:
            return True
        custom_params = getattr(order, "custom_params", None) or {}
        if custom_params.get("trigger") or custom_params.get("stop") or custom_params.get("triggerPrice") is not None:
            return True
        raw = getattr(order, "_raw", None)
        if isinstance(raw, dict):
            if raw.get("triggerPrice") is not None or raw.get("stopPrice") is not None:
                return True
            info = raw.get("info")
            if isinstance(info, dict) and any(
                info.get(k) not in (None, "", 0, "0")
                for k in ("algo_order_id", "algoOrderId", "root_algo_order_id", "rootAlgoOrderId", "algo_type", "algoType")
            ):
                return True
        return False

    # =======Orders and assets functions=========
    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        """parse a broker order representation
        to an order object"""
        response = self._normalize_ccxt_order_response(response)
        market = self.get_market(response["symbol"])
        asset = self.get_asset(market["symbol"])
        quote = market["quote"]
        order_type = response.get("type") or "market"
        trigger = response.get("triggerPrice") or response.get("stopPrice")
        if trigger is not None and order_type in ("market", "limit"):
            order_type = "stop" if order_type == "market" else "stop_limit"
        inferred_filled = self._infer_closed_filled(response)
        avg_fill_price = response.get("average")
        if avg_fill_price is None and inferred_filled is not None and inferred_filled > 0:
            avg_fill_price = response.get("price")
        if isinstance(avg_fill_price, str):
            avg_fill_price = float(avg_fill_price)
        raw_amount = response["amount"]
        amount = Decimal(raw_amount) if isinstance(raw_amount, str) else raw_amount
        order = Order(
            strategy_name, asset, amount, response["side"],
            limit_price=response.get("price") if order_type in ("limit", "stop_limit") else None,
            stop_price=trigger,
            time_in_force=(response.get("timeInForce") or "gtc").lower(),
            quote=Asset(quote, asset_type="crypto"), order_type=order_type,
            avg_fill_price=avg_fill_price,
            position_side=self._position_side(response),
        )
        order.reduce_only = response.get("reduceOnly") or (response.get("info") or {}).get("reduceOnly", False)
        order.set_identifier(response["id"])
        order.status = self._unified_order_status(response)
        if inferred_filled is not None and inferred_filled > 0:
            order.filled_quantity = inferred_filled
        for field, timestamp in (
            ("broker_create_date", response.get("timestamp")),
            ("broker_update_date", response.get("lastTradeTimestamp") or response.get("lastUpdateTimestamp")),
        ):
            if timestamp:
                setattr(order, field, datetime.datetime.fromtimestamp(timestamp / 1000, tz=datetime.timezone.utc))
        order.update_raw(response)
        return order

    @staticmethod
    def _infer_closed_filled(response):
        """Return executed quantity as Decimal when directly reported or provably filled on a closed order."""
        def _parse_dec(val):
            if val is None or val == "":
                return None
            try:
                dec = Decimal(str(val))
            except Exception:
                return None
            return dec if dec.is_finite() else None

        reported = _parse_dec(response.get("filled"))
        if reported is not None:
            return reported
        if response.get("status") != "closed":
            return None

        amount_dec = _parse_dec(response.get("amount"))
        remaining_dec = _parse_dec(response.get("remaining"))
        cost_dec = _parse_dec(response.get("cost"))
        raw_price = response.get("average") if response.get("average") is not None else response.get("price")
        price_dec = _parse_dec(raw_price)

        # 1. Explicit embedded execution trades (highest fidelity when `filled` is omitted)
        trades_implied = None
        trades = response.get("trades")
        if isinstance(trades, list) and trades:
            trade_amounts = []
            valid_trades = True
            for trade in trades:
                if not isinstance(trade, dict):
                    valid_trades = False
                    break
                trade_amt = _parse_dec(trade.get("amount"))
                if trade_amt is None or trade_amt < 0:
                    valid_trades = False
                    break
                trade_amounts.append(trade_amt)
            if valid_trades and trade_amounts:
                trades_implied = sum(trade_amounts, Decimal("0"))

        # 2. Executed cost / fill price evidence
        cost_implied = None
        if cost_dec is not None and cost_dec > 0 and price_dec is not None and price_dec > 0:
            cost_implied = cost_dec / price_dec
            if (
                amount_dec is not None
                and amount_dec > 0
                and remaining_dec == 0
                and abs(cost_implied - amount_dec) <= amount_dec * Decimal("1e-9")
            ):
                cost_implied = amount_dec

        # 3. Remaining-based evidence: strictly requires remaining < amount so an
        # unpopulated closed order with filled=None and remaining==amount remains unknown ("closed").
        remaining_implied = None
        if (
            amount_dec is not None
            and amount_dec > 0
            and remaining_dec is not None
            and 0 <= remaining_dec < amount_dec
        ):
            remaining_implied = amount_dec - remaining_dec

        # Prefer trades and executed cost/price evidence over assuming full requested amount
        # when remaining==0 or remaining is omitted (e.g. quote-sized market buy closed at 15 of 31).
        if trades_implied is not None:
            return trades_implied
        if cost_implied is not None:
            if remaining_implied is not None and remaining_dec > 0 and remaining_implied < cost_implied:
                return remaining_implied
            return cost_implied
        if cost_dec is not None and cost_dec == 0:
            if remaining_implied is not None and remaining_dec > 0:
                return remaining_implied
            return Decimal("0")
        if remaining_implied is not None:
            return remaining_implied
        return None

    @classmethod
    def _unified_order_status(cls, response):
        """CCXT ``closed`` means finished, not filled: Phemex also maps Deactivated to it."""
        status = response.get("status") or "new"
        if status != "closed":
            return status
        filled = cls._infer_closed_filled(response)
        if filled is None:
            return status  # executed amount unknown: neither a fill nor a cancel can be claimed
        return "fill" if filled > 0 else "canceled"

    def _pull_broker_order(self, identifier):
        order = self.get_tracked_order(identifier) or self._submitted_orders.get(str(identifier))
        if order is not None and self.api.has.get("fetchOrder"):
            pair = self.get_market(order.pair or order.asset, order.quote)["symbol"]
            params = self._position_request_params(order)
            if self.api.id == "modetrade" and self._is_trigger_order(order):
                params["trigger"] = True
            self._record_ccxt_request("order")
            return self._normalize_ccxt_order_response(
                self.api.fetch_order(identifier, pair, **({"params": params} if params else {}))
            )
        if str(identifier) in self._stream_orders:
            return self._stream_orders[str(identifier)]
        if self.api.id == "phemex":
            raise ValueError("Phemex order lookup requires a known order market")
        orders = self._pull_broker_all_orders() + self._pull_broker_closed_orders()
        return next((item for item in orders if str(item.get("id")) == str(identifier)), None)

    @staticmethod
    def _trades_to_closed_order_rows(trades):
        """Synthesize unified closed-order rows from ``fetch_my_trades`` results."""
        grouped = OrderedDict()
        for trade in trades or []:
            if not isinstance(trade, dict):
                continue
            order_id = trade.get("order") or trade.get("id")
            if order_id is None:
                continue
            key = str(order_id)
            amount = Decimal(str(trade.get("amount") or 0))
            price = Decimal(str(trade.get("price") or 0))
            raw_cost = trade.get("cost")
            cost = Decimal(str(raw_cost)) if raw_cost is not None else amount * price
            ts = trade.get("timestamp")
            bucket = grouped.get(key)
            if bucket is None:
                bucket = {
                    "id": str(order_id),
                    "clientOrderId": None,
                    "symbol": trade.get("symbol"),
                    "type": trade.get("type") or "market",
                    "side": trade.get("side") or "buy",
                    "amount": Decimal("0"),
                    "filled": Decimal("0"),
                    "cost": Decimal("0"),
                    "weighted_price": Decimal("0"),
                    "timestamp": ts,
                    "lastTradeTimestamp": ts,
                    "fees": [],
                }
                grouped[key] = bucket
            bucket["amount"] += amount
            bucket["filled"] += amount
            bucket["cost"] += cost
            bucket["weighted_price"] += amount * price
            if ts is not None:
                if bucket["timestamp"] is None or ts < bucket["timestamp"]:
                    bucket["timestamp"] = ts
                if bucket["lastTradeTimestamp"] is None or ts > bucket["lastTradeTimestamp"]:
                    bucket["lastTradeTimestamp"] = ts
            if trade.get("fee"):
                bucket["fees"].append(trade["fee"])

        rows = []
        for bucket in grouped.values():
            filled = bucket["filled"]
            avg = float(bucket["weighted_price"] / filled) if filled > 0 else None
            rows.append({
                "id": bucket["id"],
                "clientOrderId": None,
                "symbol": bucket["symbol"],
                "type": bucket["type"],
                "side": bucket["side"],
                "amount": float(bucket["amount"]),
                "filled": float(filled),
                "remaining": 0.0,
                "price": avg,
                "average": avg,
                "cost": float(bucket["cost"]),
                "status": "closed",
                "timestamp": bucket["timestamp"],
                "lastTradeTimestamp": bucket["lastTradeTimestamp"],
                "fees": bucket["fees"] or None,
                "triggerPrice": None,
                "stopPrice": None,
                "info": {},
            })
        return rows

    def _fetch_closed_orders_with_fallback(self, symbol=None, since=None, limit=None, params=None):
        """Read finished orders via ``fetchClosedOrders``, falling back to ``fetchOrders`` or ``fetchMyTrades``."""
        has = getattr(self.api, "has", None) or {}
        kwargs = {}
        if since is not None:
            kwargs["since"] = since
        if limit is not None:
            kwargs["limit"] = limit
        if params is not None:
            kwargs["params"] = dict(params)

        if has.get("fetchClosedOrders"):
            self._record_ccxt_request("order")
            if symbol is not None:
                return self.api.fetch_closed_orders(symbol, **kwargs) or []
            return self.api.fetch_closed_orders(**kwargs) or []

        if has.get("fetchOrders") and callable(getattr(self.api, "fetch_orders", None)):
            self._record_ccxt_request("order")
            rows = (
                self.api.fetch_orders(symbol, **kwargs)
                if symbol is not None
                else self.api.fetch_orders(**kwargs)
            ) or []
            return [
                row for row in rows
                if str(row.get("status") or "").lower() not in ("open", "new", "pending")
            ]

        if has.get("fetchMyTrades") and callable(getattr(self.api, "fetch_my_trades", None)):
            self._record_ccxt_request("order")
            trades = (
                self.api.fetch_my_trades(symbol, **kwargs)
                if symbol is not None
                else self.api.fetch_my_trades(**kwargs)
            ) or []
            return self._trades_to_closed_order_rows(trades)

        return []

    def _pull_broker_closed_orders(self):
        params = {}
        if self.is_margin_enabled() and self.api.id == "kucoin":
            params["tradeType"] = "MARGIN_TRADE"
        return self._fetch_closed_orders_with_fallback(params=params)

    def set_order_read_markets(self, symbols):
        """Limit open-order reads to these markets, or ``None`` for the whole account.

        Some exchanges answer open orders one market at a time (Phemex). A broker
        built without a stream then scans every active market: 322 requests on
        Phemex, about 39 seconds of rate limiting per read. A reader that shows
        one market (a chart, a single-order check) names it here and the read asks
        about that market only. Unknown markets are refused so a wrong name never
        reads as "no orders".
        """
        if symbols is None:
            self._order_read_markets = None
            self._invalidate_live_order_cache()
            return
        self._ensure_markets_loaded()
        resolved = []
        for symbol in symbols:
            market = self.api.markets.get(symbol)
            if market is not None:
                resolved.append(market["symbol"])
                continue
            # A crypto asset is often named by its base alone ("BTC"), as order rows are.
            # Read each active market of that base: a handful of requests, not every market.
            same_base = [
                item["symbol"]
                for item in self.api.markets.values()
                if "/" not in str(symbol)
                and str(item.get("base") or "").upper() == str(symbol).upper()
                and item.get("active") is not False
            ]
            if not same_base:
                raise ValueError(f"{self.api.id} has no market {symbol!r} to read orders from")
            resolved.extend(name for name in same_base if name not in resolved)
        self._order_read_markets = resolved
        self._invalidate_live_order_cache()

    def set_closed_order_read_window(self, days):
        """Also return finished orders from the last ``days`` for the named markets.

        Applies only with ``set_order_read_markets``, because many exchanges answer
        order history one market at a time. ``None`` returns to open orders only.
        """
        self._closed_order_read_days = days
        self._invalidate_live_order_cache()

    def _recent_closed_order_rows(self):
        if not self._closed_order_read_days or self._order_read_markets is None:
            return []
        has = getattr(self.api, "has", None) or {}
        if not (has.get("fetchClosedOrders") or has.get("fetchOrders") or has.get("fetchMyTrades")):
            return []
        now = datetime.datetime.now(datetime.timezone.utc)
        since = int((now - datetime.timedelta(days=self._closed_order_read_days)).timestamp() * 1000)
        rows = []
        for symbol in self._order_read_markets:
            try:
                rows.extend(self._fetch_closed_orders_with_fallback(symbol, since=since, limit=100))
            except Exception as exc:  # History is an extra: open orders must still load.
                logger.warning(f"{self.api.id} closed-order read failed for {symbol}: {exc}")
        return rows

    def _pull_all_orders(self, strategy_name, strategy_object):
        rows = list(self._pull_broker_all_orders())
        seen = {str(row.get("id")) for row in rows}
        rows.extend(row for row in self._recent_closed_order_rows() if str(row.get("id")) not in seen)
        return self._parse_broker_orders(rows, strategy_name, strategy_object=strategy_object)

    def _order_scan_markets(self):
        if self._order_read_markets is not None:
            return list(self._order_read_markets)
        return [market["symbol"] for market in self.api.markets.values() if market.get("active") is not False]

    @staticmethod
    def _is_phemex_missing_symbol_error(exc):
        """Return True when Phemex reports a catalog symbol is missing/delisted (code 10500)."""
        if type(exc).__name__ == "BadSymbol":
            return True
        text = str(exc)
        lowered = text.lower()
        return "failed to find symbol" in lowered or '"code":10500' in lowered or '"code": 10500' in lowered

    def _fetch_phemex_open_orders(self, symbols):
        """Fetch open orders for Phemex symbols, tolerating stale/delisted catalog entries on multi-market scans."""
        rows = []
        skipped_errors = []
        succeeded = 0
        for symbol in symbols:
            try:
                rows.extend(
                    self._call_ccxt_read_with_retry(
                        "order",
                        f"fetch_open_orders({symbol})",
                        lambda sym=symbol: self.api.fetch_open_orders(sym),
                    )
                    or []
                )
                succeeded += 1
            except Exception as exc:
                if len(symbols) > 1 and self._is_phemex_missing_symbol_error(exc):
                    logger.warning(f"phemex open-order read skipped missing symbol {symbol}: {exc}")
                    skipped_errors.append(exc)
                    continue
                raise
        if symbols and succeeded == 0 and skipped_errors:
            raise skipped_errors[0]
        return rows

    def _pull_broker_all_orders(self):
        """Get the broker open orders"""
        if self.api.id == "phemex":
            self._ensure_markets_loaded()
            # When the caller explicitly scoped open-order reads (e.g., a single-order
            # cancel/modify or single-chart read), query only those markets instead of
            # bootstrapping all ~700 Phemex markets over REST.
            if self._order_read_markets is not None:
                return self._fetch_phemex_open_orders(self._order_scan_markets())
            if self.stream is not None:
                scopes = []
                if any(m.get("spot") for m in self.api.markets.values()):
                    scopes.append({"type": "spot"})
                contracts = [m for m in self.api.markets.values() if m.get("contract")]
                if any(not self._phemex_uses_real_values(m) for m in contracts):
                    scopes.append({"type": "swap"})
                if any(self._phemex_uses_real_values(m) for m in contracts):
                    scopes.append({"type": "swap", "settle": "USDT"})
                for scope in scopes:
                    self.stream.subscribe("watch_balance", params=scope)
                    self.stream.wait_subscribed("watch_orders", params=scope)
                with self._order_bootstrap_lock:
                    if not self._orders_bootstrapped:
                        self._bootstrap_phemex_orders()
                with self._lock:
                    return [dict(order) for order in self._stream_orders.values()
                            if order.get("status") in ("open", "new", "pending")]
            # Phemex REST requires a market symbol. A stream-disabled account
            # needs the full discovery scan to avoid losing external orders,
            # unless the reader named the markets it shows.
            return self._fetch_phemex_open_orders(self._order_scan_markets())

        if self.stream is not None and self.api.apiKey:
            self.stream.subscribe("watch_orders")
            self.stream.subscribe("watch_balance")
        exchange_id = str(getattr(self.api, "id", None) or getattr(self.api, "exchangeId", "") or "").lower()
        # For binance api rate limit on calling all orders at once.
        if exchange_id == "binance":
            self.api.options["warnOnFetchOpenOrdersWithoutSymbol"] = False
            if self.fetch_open_orders_last_request_time is not None:
                net_rate_limit = (
                    self.binance_all_orders_rate_limit
                    - (datetime.datetime.now() - self.fetch_open_orders_last_request_time).seconds
                )
                if net_rate_limit > 0:
                    logger.info(
                        f"Binance all order rate limit is being exceeded, bot sleeping for "
                        f"{net_rate_limit} seconds."
                    )
                    self.sleep(net_rate_limit)
            self.fetch_open_orders_last_request_time = datetime.datetime.now()

        params = {}

        if self.is_margin_enabled() and exchange_id == "kucoin":
            params["tradeType"] = "MARGIN_TRADE"

        return self._fetch_generic_open_orders(params)

    def _should_query_trigger_open_orders(self):
        exchange_id = str(getattr(self.api, "id", "") or "").lower()
        has = getattr(self.api, "has", None) or {}
        return exchange_id in _SEPARATE_TRIGGER_OPEN_ORDER_EXCHANGES or bool(has.get("fetchTriggerOrders"))

    @staticmethod
    def _dedupe_order_rows(rows):
        seen = set()
        deduped = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            key = str(row.get("id")) if row.get("id") is not None else None
            if key is not None:
                if key in seen:
                    continue
                seen.add(key)
            deduped.append(row)
        return deduped

    def _fetch_open_orders_with_optional_trigger(self, symbol, params):
        rows = []
        req_params = dict(params)
        primary_rows = self._call_ccxt_read_with_retry(
            "order",
            f"fetch_open_orders({symbol or 'all'})",
            (
                (lambda: self.api.fetch_open_orders(symbol, params=dict(req_params)))
                if symbol is not None
                else (lambda: self.api.fetch_open_orders(params=dict(req_params)))
            ),
        )
        rows.extend(primary_rows or [])
        if self._should_query_trigger_open_orders():
            trigger_params = {**req_params, "trigger": True}
            try:
                trigger_rows = self._call_ccxt_read_with_retry(
                    "order",
                    f"fetch_open_orders_trigger({symbol or 'all'})",
                    (
                        (lambda: self.api.fetch_open_orders(symbol, params=dict(trigger_params)))
                        if symbol is not None
                        else (lambda: self.api.fetch_open_orders(params=dict(trigger_params)))
                    ),
                )
                rows.extend(trigger_rows or [])
            except Exception as exc:
                if not self._is_permanent_unsupported_ccxt_read_error(exc):
                    self._invalidate_live_order_cache()
                logger.debug(
                    "%s conditional/trigger open-order read failed for %s: %s",
                    getattr(self.api, "id", "ccxt"),
                    symbol or "all",
                    exc,
                )
        return [self._normalize_ccxt_order_response(r) for r in rows]

    def _fetch_generic_open_orders(self, base_params):
        """Fetch open (and conditional/trigger) orders across any CCXT exchange.

        Respects explicit ``_order_read_markets`` scoping, passes derivative market
        ``type`` params (e.g. ``swap`` / ``future`` / ``option``) whenever loaded
        markets span types outside the exchange's ``defaultType``, and queries
        conditional/trigger orders on exchanges that separate them.
        """
        markets = getattr(self.api, "markets", None) or {}
        default_type = str((getattr(self.api, "options", None) or {}).get("defaultType") or "").lower()
        rows = []

        if self._order_read_markets is not None:
            for symbol in self._order_scan_markets():
                market = markets.get(symbol) or {}
                req_params = dict(base_params)
                market_type = str(market.get("type") or "").lower()
                if market_type and market_type != default_type:
                    req_params.setdefault("type", market_type)
                rows.extend(self._fetch_open_orders_with_optional_trigger(symbol, req_params))
            return self._dedupe_order_rows(rows)

        # Unscoped read: primary default-type query first.
        rows.extend(self._fetch_open_orders_with_optional_trigger(None, base_params))

        # If loaded markets include derivative types not covered by defaultType, query each.
        if markets:
            present_types = {
                str(m.get("type") or "").lower()
                for m in markets.values()
                if isinstance(m, dict) and m.get("contract") and m.get("active") is not False
            }
            extra_types = [t for t in ("swap", "future", "option") if t in present_types and t != default_type]
            for market_type in extra_types:
                type_params = {**base_params, "type": market_type}
                try:
                    rows.extend(self._fetch_open_orders_with_optional_trigger(None, type_params))
                except Exception as exc:
                    if not self._is_permanent_unsupported_ccxt_read_error(exc):
                        self._invalidate_live_order_cache()
                    logger.debug(
                        "%s %s open-order read skipped: %s",
                        getattr(self.api, "id", "ccxt"),
                        market_type,
                        exc,
                    )

        return self._dedupe_order_rows(rows)

    def _bootstrap_phemex_orders(self):
        """Reconcile REST discovery with buffered native frames under one lock.

        Phemex has symbol-scoped open-order REST endpoints and no AOP snapshot
        completion marker. Discover all active instruments once after channel
        acknowledgment, then consume live frames. Reconnects repeat discovery.
        """
        with self._lock:
            generation = self._order_stream_generation
            self._rest_order_buffer = []
        try:
            active_symbols = [
                market["symbol"]
                for market in self.api.markets.values()
                if market.get("active") is not False
            ]
            rows = self._fetch_phemex_open_orders(active_symbols)
        except Exception:
            with self._lock:
                self._rest_order_buffer = None
            raise
        with self._lock:
            buffered = self._rest_order_buffer
            self._rest_order_buffer = None
            self._stream_orders.clear()
            self._stream_order_scopes.clear()
            groups = {}
            for row in rows:
                market = self.get_market(row["symbol"])
                scope = {"type": "spot"}
                if market.get("contract"):
                    scope = {"type": "swap", "currency": market["settle"]}
                    if self._phemex_uses_real_values(market):
                        scope["settle"] = "USDT"  # V2 protocol selector, not a currency filter.
                key = tuple(sorted(scope.items()))
                groups.setdefault(key, []).append(row)
            for scope, observations in groups.items():
                self._on_ccxt_orders(observations, dict(scope))
            for observations, scope, snapshot in buffered:
                self._on_ccxt_orders(observations, scope, snapshot)
            self._orders_bootstrapped = generation == self._order_stream_generation

    def _on_ccxt_stream_disconnect(self):
        with self._lock:
            self._orders_bootstrapped = False
            self._order_stream_generation += 1
        self._invalidate_live_position_cache()
        self._invalidate_live_order_cache()

    def _flatten_order(self, order):
        # A REST acknowledgement can register or finish an order before the
        # optional submission worker gets here. Do not enqueue it a second time.
        return [] if order._new_event.is_set() or order._closed_event.is_set() else [order]

    def supports_order(self, order=None, *, order_type=None, order_class=None, asset_type=None,
                       trailing_leg=None, stop_limit_leg=None):
        """Trailing stops follow the exchange's own CCXT capability flags."""
        support = super().supports_order(order, order_type=order_type, order_class=order_class,
                                         asset_type=asset_type, trailing_leg=trailing_leg,
                                         stop_limit_leg=stop_limit_leg)
        kind = str(order.order_type if order is not None else order_type or "").lower()
        if kind != Order.OrderType.TRAIL or support.mode != ORDER_NATIVE:
            return support
        has = getattr(getattr(self, "api", None), "has", {}) or {}
        exchange = getattr(getattr(self, "api", None), "id", "this exchange")
        if order is None:
            percent = amount = True
        else:
            percent, amount = order.trail_percent is not None, order.trail_price is not None
        if (percent and has.get("createTrailingPercentOrder")) or (amount and has.get("createTrailingAmountOrder")):
            return support
        return OrderSupport(ORDER_UNSUPPORTED,
                            f"Trailing stop orders of this kind are not supported by {exchange} through CCXT.")

    def _submit_order(self, order):
        """Submit through CCXT's unified order API, preserving native parameters."""
        if order.order_class not in (None, "simple"):
            order.set_error(LumibotBrokerAPIError(
                f"{order.order_class} orders are not supported by CCXT in LumiBot; use the exchange's native "
                "attached-order parameters through custom_params"
            ))
            return order
        if order.quantity is None or order.quantity <= 0:
            order.set_error("Order quantity must be greater than zero")
            return order
        trailing_params = None
        if order.order_type == Order.OrderType.TRAIL:
            # CCXT's unified trailing fields; only send them where the exchange
            # declares support, otherwise refuse instead of sending a plain order.
            has = getattr(self.api, "has", {}) or {}
            if order.trail_percent is not None and has.get("createTrailingPercentOrder"):
                trailing_params = {"trailingPercent": str(order.trail_percent)}
            elif order.trail_price is not None and has.get("createTrailingAmountOrder"):
                trailing_params = {"trailingAmount": str(order.trail_price)}
            else:
                order.set_error(LumibotBrokerAPIError(
                    f"Trailing stop orders of this kind are not supported by {self.api.id} through CCXT."
                ))
                return order
        self._ensure_markets_loaded()
        try:
            market = self.get_market(order.pair or order.asset, order.quote)
        except ValueError as exc:
            order.set_error(exc)
            return order
        pair = market["symbol"]
        order.pair = pair
        submission_started = False
        accepted_response = None
        client_id = None
        if market.get("contract"):
            order.asset.multiplier = market["contractSize"]
        try:
            order.quantity = Decimal(self.api.amount_to_precision(pair, order.quantity))
            for field in ("limit_price", "stop_price"):
                price = getattr(order, field, None)
                if price is not None:
                    setattr(order, field, Decimal(self.api.price_to_precision(pair, price)))
            limits = self.api.markets[pair].get("limits") or {}
            for price in (order.limit_price, order.stop_price):
                if price is not None:
                    self._check_market_limit("price", price, limits)
            if order.limit_price is not None:
                cost = order.limit_price * order.quantity
                if market.get("contract"):
                    cost = self.get_contract_exposure(order.asset, order.quantity, order.limit_price)["quote"]
                self._check_market_limit("cost", cost, limits)
            params = {}
            if self.is_margin_enabled() and self.api.id == "kucoin":
                params["tradeType"] = "MARGIN_TRADE"
            if order.stop_price is not None:
                params["triggerPrice"] = str(order.stop_price)
            if trailing_params:
                params.update(trailing_params)
            if order.time_in_force and order.time_in_force.lower() != "day":
                time_in_force = order.time_in_force.upper()
                params["timeInForce"] = _NATIVE_TIME_IN_FORCE.get(self.api.id, {}).get(time_in_force, time_in_force)
            if getattr(order, "reduce_only", False):
                params["reduceOnly"] = True
            if order.position_side is not None:
                params["hedged"] = True
                if self.api.id in ("phemex", "okx"):
                    params["posSide"] = order.position_side.capitalize() if self.api.id == "phemex" else order.position_side
                if order.side != ("buy" if order.position_side == "long" else "sell"):
                    params["reduceOnly"] = True
            params.update(order.custom_params or {})
            if self.api.id == "phemex":
                params.setdefault("clientOrderId", str(order.identifier))
            if market.get("contract") and not market.get("option") and not getattr(order, "reduce_only", False) and not params.get("reduceOnly"):
                self._apply_asset_leverage(order.asset, pair)
            client_id = params.get("clientOrderId")
            if client_id:
                self._pending_client_orders[str(client_id)] = order
            args = self.create_order_args(order)
            self._note_order_activity()
            self._record_ccxt_request("order")
            submission_started = True
            response = self._normalize_ccxt_order_response(self.api.create_order(*args, params=params))
            accepted_response = response
            with self._lock:
                if response.get("id") is None:
                    order.status = "unknown"
                    order.error_message = "Submission outcome unknown: exchange returned no order ID"
                    self._unprocessed_orders.append(order)
                    return order
                order.set_identifier(response["id"])
                self._submitted_orders[str(order.identifier)] = order
                self._apply_ccxt_order_observation(order, response)
                queued = self._stream_orders.get(str(order.identifier))
                if queued is not None:
                    self._apply_ccxt_order_observation(order, queued)
                if client_id:
                    self._pending_client_orders.pop(str(client_id), None)
        except Exception as exc:
            import ccxt

            if accepted_response is not None and accepted_response.get("id") is not None:
                order.error_message = f"Accepted order observation could not be applied: {type(exc).__name__}; reconcile"
                order.update_raw(accepted_response)
                if not order._new_event.is_set():
                    order.status = "unknown"
                    self._unprocessed_orders.append(order)
            elif submission_started and isinstance(exc, ccxt.NetworkError):
                order.status = "unknown"
                order.error_message = f"Submission outcome unknown after {type(exc).__name__}; reconcile before retrying"
                self._unprocessed_orders.append(order)
            else:
                if client_id:
                    self._pending_client_orders.pop(str(client_id), None)
                order.set_error(exc)
            logger.error("CCXT order submission for %s: %s", order.pair, type(exc).__name__)
        finally:
            if submission_started:
                self._note_order_activity()
        return order

    def _apply_asset_leverage(self, asset, pair, reduce_only=False):
        """Set ``asset.leverage`` on opening contract orders, as the Bitunix broker does.

        Only a leverage above 1 is applied: ``Asset`` defaults to 1, and treating that
        default as an instruction would reset leverage a user set with ``set_leverage``.
        A failure is logged and the order still goes, matching Bitunix.
        """
        if reduce_only:
            return
        leverage = getattr(asset, "leverage", 1) or 1
        if leverage <= 1:
            return
        applied = self.__dict__.setdefault("_applied_leverage", {})
        if applied.get(pair) == leverage:
            return
        try:
            self.api.set_leverage(leverage, pair, {})
            applied[pair] = leverage
            logger.info("Set leverage for %s to %sx", pair, leverage)
        except Exception as exc:
            logger.warning("Could not set leverage for %s to %sx: %s", pair, leverage, exc)

    @staticmethod
    def _check_market_limit(field, value, limits):
        for bound, limit in (limits.get(field) or {}).items():
            if limit is None:
                continue
            limit = Decimal(str(limit))
            if (bound == "min" and value < limit) or (bound == "max" and value > limit):
                raise ValueError(f"CCXT {field} {value} exceeds market {bound} {limit}")

    def create_order_args(self, order):
        """Build the unified symbol, type, side, coin quantity and optional price."""
        order_type = {"stop": "market", "stop_limit": "limit", "trailing_stop": "market"}.get(order.order_type, order.order_type)
        price = str(order.limit_price) if order.limit_price is not None else None
        if order_type == "market" and order.side == "buy" and self.api.options.get("createMarketBuyOrderRequiresPrice"):
            price = self.data_source.get_last_price(order.asset, quote=order.quote)
            if price is None:
                raise ValueError(f"A price is required to calculate market-buy cost for {order.pair}")
            price = str(price)
        return [order.pair, order_type, order.side, str(order.quantity), price]

    def cancel_order(self, order):
        """Cancel using the unified market identity; only confirm terminal responses."""
        self._before_order_action(getattr(order, "strategy", None))
        pair = self.get_market(order.pair or order.asset, order.quote)["symbol"]
        params = self._position_request_params(order)
        if self.api.id == "modetrade" and self._is_trigger_order(order):
            params["trigger"] = True
        try:
            def _cancel_attempt(attempt):
                self._record_ccxt_request("order")
                return self.api.cancel_order(order.identifier, pair, **({"params": attempt} if attempt else {}))

            response = self._normalize_ccxt_order_response(
                self._with_position_mode_retry(order, params, _cancel_attempt)
            )
            if str(response.get("id")) == str(order.identifier) and response.get("status") in ("canceled", "cancelled", "expired"):
                with self._lock:
                    self._apply_ccxt_order_observation(order, response)
            return response
        finally:
            self._note_order_activity()

    _POSITION_MODE_MISMATCH = re.compile(r'"code"\s*:\s*"?20004\b|TE_ERR_INCONSISTENT_POS_MODE')

    def _with_position_mode_retry(self, order, params, call):
        """Send a cancel or amend once more in the account's other Phemex position mode.

        Phemex open-order rows do not always name the hedge leg, so an order read back
        from the exchange can reach cancel/amend with no leg. ccxt then sends
        ``posSide="Merged"`` and a Hedge-mode account refuses it with 20004
        (TE_ERR_INCONSISTENT_POS_MODE); a remembered leg on a One-Way account is refused
        the same way. Phemex changed nothing on that refusal, so one resend in the other
        form is safe. The leg comes from the order itself: an opening buy or a closing
        sell is the Long leg. Any other error, or a second 20004, is raised unchanged.
        """
        try:
            return call(params)
        except Exception as exc:
            if self.api.id != "phemex" or not self._POSITION_MODE_MISMATCH.search(str(exc)):
                raise
            if params.get("posSide") in ("Long", "Short"):
                leg = None
            else:
                leg = "long" if (str(order.side).lower() == "buy") != bool(getattr(order, "reduce_only", False)) else "short"
            retry = {key: value for key, value in params.items() if key != "posSide"}
            retry["posSide"] = leg.capitalize() if leg else "Merged"
            logger.info("Phemex position mode differs for order %s; resending once as %s", order.identifier,
                        retry["posSide"])
            response = call(retry)
            order.position_side = leg
            return response

    def _position_request_params(self, order):
        if order.position_side is None:
            return {}
        if self.api.id == "phemex":
            return {"posSide": order.position_side.capitalize()}
        if self.api.id == "okx":
            return {"posSide": order.position_side}
        return {}

    def cancel_open_orders(self, strategy, orders: list[Order] | None = None):
        """Cancel the supplied orders or active orders owned by the strategy."""
        strategy_name = getattr(strategy, "name", strategy)
        candidates = orders if orders is not None else self.get_tracked_orders(strategy_name)
        for order in candidates:
            if order.strategy == strategy_name and order.is_active():
                self.cancel_order(order)

    def _modify_order(self, order, limit_price=None, stop_price=None, quantity=None):
        if not order.is_active():
            return None
        has = getattr(self.api, "has", None) or {}
        if not has.get("editOrder"):
            raise NotImplementedError(
                f"{getattr(self.api, 'id', 'This exchange')} does not support in-place order modification "
                "(editOrder) through CCXT; cancel the order and submit a new order instead."
            )
        target_quantity = order.quantity if quantity is None else quantity
        qty_dec = Decimal(str(target_quantity))
        if not qty_dec.is_finite() or qty_dec <= 0:
            raise ValueError("Order quantity must be positive")
        pair = self.get_market(order.pair or order.asset, order.quote)["symbol"]
        price = order.limit_price if limit_price is None else limit_price
        trigger = order.stop_price if stop_price is None else stop_price
        if price is not None:
            price = self.api.price_to_precision(pair, price)
        params = {**(order.custom_params or {}), **self._position_request_params(order)}
        if order.reduce_only:
            params["reduceOnly"] = True
        if trigger is not None:
            params["triggerPrice"] = self.api.price_to_precision(pair, trigger)
        if self.api.id == "modetrade" and (self._is_trigger_order(order) or trigger is not None):
            params["trigger"] = True
            if trigger is not None:
                params["trigger_price"] = params["triggerPrice"]
        # SMART_LIMIT is LumiBot's controller around a native limit order, not
        # an exchange order type. Preserve stop/stop-limit and quantity modes.
        order_type = {"stop": "market", "stop_limit": "limit", "smart_limit": "limit"}.get(
            order.order_type, order.order_type,
        )
        amount = self.api.amount_to_precision(pair, qty_dec)
        self._note_order_activity()
        try:
            def _edit_attempt(attempt):
                self._record_ccxt_request("order")
                return self.api.edit_order(
                    order.identifier, pair, order_type, order.side, amount, price, params=attempt
                )

            response = self._normalize_ccxt_order_response(
                self._with_position_mode_retry(order, params, _edit_attempt)
            )
        finally:
            self._note_order_activity()
        if quantity is not None:
            order.quantity = Decimal(str(amount))
        if limit_price is not None:
            order.limit_price = Decimal(str(price))
        if stop_price is not None:
            order.stop_price = Decimal(str(params["triggerPrice"]))
        with self._lock:
            self._apply_ccxt_order_observation(order, response)
        return order

    def get_historical_account_value(self):
        logger.error("The function get_historical_account_value is not " "implemented yet for CCXT.")
        return {"hourly": None, "daily": None}

    def wait_for_order_registrations(self, orders):
        return self.wait_for_orders_registration(orders)

    def wait_for_order_executions(self, orders):
        return self.wait_for_orders_execution(orders)

    def _get_stream_object(self):
        from lumibot.trading_builtins.ccxt_stream import CcxtStream

        stream = CcxtStream(self.api, self._config, on_orders=self._on_ccxt_orders,
                            on_balance=self._on_ccxt_balance, on_disconnect=self._on_ccxt_stream_disconnect)
        self.data_source._stream = stream
        return stream

    def _launch_stream(self):
        # Pro construction, network activity and authentication stay lazy.
        # A subscription starts the one managed event loop when needed.
        self._register_stream_events()

    def _register_stream_events(self):
        return

    def _run_stream(self):
        self.stream.start()

    def _on_ccxt_balance(self, balance):
        self._invalidate_live_position_cache()
        self._invalidate_live_order_cache()
        self._stream_established()

    def _on_ccxt_orders(self, orders, scope, snapshot=False):
        scope_key = tuple(sorted(scope.items()))
        with self._lock:
            try:
                if self._rest_order_buffer is not None:
                    self._rest_order_buffer.append((deepcopy(orders), dict(scope), snapshot))
                if snapshot:
                    for identifier in list(self._stream_orders):
                        if self._stream_order_scopes.get(identifier) == scope_key:
                            del self._stream_orders[identifier]
                            self._stream_order_scopes.pop(identifier, None)
                for response in orders:
                    response = self._normalize_ccxt_order_response(response)
                    if response.get("id") is None:
                        continue
                    identifier = str(response["id"])
                    local = self.get_tracked_order(identifier) or self._submitted_orders.get(identifier)
                    if local is None and response.get("clientOrderId"):
                        local = self._pending_client_orders.get(str(response["clientOrderId"]))
                        if local is not None:
                            local.set_identifier(response["id"])
                            self._invalidate_order_caches()
                    if local is not None and local._closed_event.is_set() and response.get("status") in ("open", "new", "pending"):
                        continue
                    previous = self._stream_orders.get(identifier) or {}
                    if response.get("filled") is not None and previous.get("filled") is not None:
                        if Decimal(str(response["filled"])) < Decimal(str(previous["filled"])):
                            continue
                    self._stream_orders[identifier] = _slim_ccxt_order_row(response)
                    self._stream_order_scopes[identifier] = scope_key
                    if local is not None:
                        self._apply_ccxt_order_observation(local, response)
                # Retain all open orders, with a bounded terminal replay cache.
                terminal = [key for key, value in self._stream_orders.items()
                            if value.get("status") not in ("open", "new", "pending")]
                for identifier in terminal[:-1000]:
                    del self._stream_orders[identifier]
                    self._stream_order_scopes.pop(identifier, None)
            finally:
                if orders or snapshot:
                    self._invalidate_live_order_cache()
                if not snapshot and orders:
                    self._invalidate_live_position_cache()
        self._stream_established()

    def _apply_ccxt_order_observation(self, order, response):
        """Reduce cumulative REST/WS observations through the shared lifecycle."""
        status = response.get("status")
        already = self._processed_fill_quantity(order)
        reported = self._infer_closed_filled(response)
        filled = reported if reported is not None else already
        if filled < already or (order.is_filled() and status in ("open", "new", "pending")):
            return False
        delta = filled - already
        changed = False
        if not order._new_event.is_set() and status not in ("rejected", "error"):
            self._process_trade_event(order, self.NEW_ORDER)
            changed = True
        if delta > 0:
            market = self.api.markets.get(order.pair or order.asset.symbol) or {}
            size = Decimal(str(market.get("contractSize") or 1))
            inverse = market.get("inverse", False)
            previous_cost = sum((Decimal(str(tx.quantity)) * size / Decimal(str(tx.price)) if inverse
                                 else Decimal(str(tx.quantity)) * size * Decimal(str(tx.price))
                                 for tx in order.transactions), Decimal("0"))
            cost = response.get("cost")
            average = response.get("average") or response.get("price")
            # Some exchange replies leave cost at zero on a real fill but report the average or price.
            if (cost is None or Decimal(str(cost)) == 0) and average:
                average = Decimal(str(average))
                cost = filled * size / average if inverse else filled * size * average
            if cost is None:
                raise ValueError(f"CCXT execution omitted price for order {order.identifier}")
            delta_cost = Decimal(str(cost)) - previous_cost
            if delta_cost <= 0:
                raise ValueError(f"CCXT execution returned invalid cumulative cost for order {order.identifier}")
            price = delta * size / delta_cost if inverse else delta_cost / (delta * size)
            if price <= 0:
                raise ValueError(f"CCXT execution returned an invalid price for order {order.identifier}")
            event = self.FILLED_ORDER if status == "closed" or filled >= Decimal(str(order.quantity)) else self.PARTIALLY_FILLED_ORDER
            self._process_trade_event(order, event, price=float(price), filled_quantity=float(delta),
                                      multiplier=order.asset.multiplier)
            order._broker_synced_filled_quantity = filled
            order._broker_synced_tx_count = len(order.transactions)
            changed = True
        if filled > 0 and getattr(order, "filled_quantity", None) != filled:
            order.filled_quantity = filled
            order._broker_synced_filled_quantity = max(
                filled,
                getattr(order, "_broker_synced_filled_quantity", Decimal("0")),
            )
            order._broker_synced_tx_count = len(order.transactions)
            changed = True
        avg_or_price = response.get("average") if response.get("average") is not None else response.get("price")
        if avg_or_price is not None and filled:
            order.avg_fill_price = avg_or_price
        fees = response.get("fees") or ([response["fee"]] if response.get("fee") else [])
        if not fees and self.api.id == "phemex":
            info = response.get("info") or {}
            market = self.api.markets.get(order.pair or order.asset.symbol) or {}
            currency = info.get("feeCurrency") or market.get("settle")
            if currency and ("cumFeeRv" in info or "cumFeeEv" in info):
                if "cumFeeRv" in info:
                    fee = Decimal(str(info["cumFeeRv"]))
                else:
                    scale = (self.api.currency(currency) or {}).get("valueScale", 8)
                    fee = Decimal(str(info["cumFeeEv"])) / Decimal(10) ** int(scale)
                fees = [{"currency": currency, "cost": float(fee)}]
        if fees:
            order.fees = fees
        order.update_raw(response)
        if status == "closed" and reported is not None:
            if filled > 0 and not (order.is_filled() and order._filled_event.is_set()):
                if self._finalize_already_filled_order(
                    order,
                    filled,
                    average_price=avg_or_price,
                    raw=response,
                    _hold_order_lock=False,
                ):
                    changed = True
            elif filled == 0 and not order.is_canceled() and not order.is_filled():
                self._process_trade_event(order, self.CANCELED_ORDER)
                changed = True
        elif status in ("canceled", "cancelled", "expired") and not order.is_canceled() and not order.is_filled():
            self._process_trade_event(order, self.CANCELED_ORDER)
            if status == "expired":
                order.status = Order.OrderStatus.EXPIRED
            changed = True
        elif status in ("rejected", "error") and order.status != "error":
            self._process_trade_event(order, self.ERROR_ORDER, error=response.get("error") or "Exchange rejected order")
            changed = True
        elif status in ("open", "new") and order.status in ("unprocessed", "submitted") and not filled:
            self._process_trade_event(order, self.NEW_ORDER)
            changed = True
        if order._closed_event.is_set():
            self._submitted_orders.pop(str(order.identifier), None)
            for client_id, pending in list(self._pending_client_orders.items()):
                if pending is order:
                    del self._pending_client_orders[client_id]
        return changed

    def _apply_direct_order_observation(self, order_lumi, matched_order):
        with self._lock:
            return self._apply_ccxt_order_observation(order_lumi, matched_order._raw)
