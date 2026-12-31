import datetime
from collections import namedtuple
from decimal import Decimal
from enum import Enum
from threading import Event, Lock
from typing import TYPE_CHECKING, Union
from uuid import UUID
from contextvars import ContextVar

if TYPE_CHECKING:
    from lumibot.entities.asset import Asset
    from lumibot.entities.smart_limit import SmartLimitConfig

import lumibot.entities as entities
from lumibot.entities import _status_clock

from lumibot._lazy_imports import LazyLogger, lazy_class
from lumibot.tools.types import check_positive, check_price

logger = LazyLogger(__name__)
Asset = lazy_class("lumibot.entities.asset", "Asset")
SmartLimitConfig = lazy_class("lumibot.entities.smart_limit", "SmartLimitConfig")

_LAZY_EVENT_LOCK = Lock()


def _uuid4_hex():
    import uuid

    return uuid.uuid4().hex


def _smart_limit_config_class():
    from lumibot.entities.smart_limit import SmartLimitConfig

    return SmartLimitConfig


class _TrackedChildOrdersList(list):
    """Picklable list subclass that notifies `Order._terminal_order_mutation_rev` if a child
    order is attached AFTER the parent order was indexed as childless in a terminal bucket."""

    def __init__(self, iterable=(), scanned_flag=None):
        super().__init__(iterable)
        self._scanned_flag = scanned_flag

    def _notify_if_scanned(self) -> None:
        flag = self.__dict__.get("_scanned_flag")
        if flag is not None and flag[0]:
            flag[0] = False
            Order._terminal_order_mutation_rev += 1

    def append(self, item):
        super().append(item)
        self._notify_if_scanned()

    def extend(self, iterable):
        before = len(self)
        super().extend(iterable)
        if len(self) != before:
            self._notify_if_scanned()

    def insert(self, index, item):
        super().insert(index, item)
        self._notify_if_scanned()

    def __setitem__(self, index, value):
        super().__setitem__(index, value)
        self._notify_if_scanned()

    def __iadd__(self, other):
        before = len(self)
        res = super().__iadd__(other)
        if len(self) != before:
            self._notify_if_scanned()
        return res


class _LazyEvent:
    """Event-like helper that only allocates a real threading.Event when `.wait()` is used.

    WHY: Creating multiple `threading.Event()` objects per Order is a measurable hot path in
    minute-level backtests that submit many orders (each Event allocates a Condition/Lock). Most
    backtests never call `.wait()`, so we can save significant overhead by deferring allocation.
    """

    __slots__ = ("_flag", "_event")

    def __init__(self) -> None:
        self._flag = False
        self._event: Event | None = None

    def __getstate__(self) -> bool:
        return bool(self._flag)

    def __setstate__(self, state) -> None:
        # Support both new compact bool state and legacy pre-4.6.150 __slots__ pickle
        # payloads `(None, {'_flag': bool, '_event': None})` or dicts.
        flag = False
        if isinstance(state, tuple) and len(state) == 2:
            dict_state, slot_state = state
            if isinstance(slot_state, dict):
                if "_flag" in slot_state:
                    flag = bool(slot_state["_flag"])
                elif "_is_set" in slot_state:
                    flag = bool(slot_state["_is_set"])
            elif isinstance(dict_state, dict):
                if "_flag" in dict_state:
                    flag = bool(dict_state["_flag"])
                elif "_is_set" in dict_state:
                    flag = bool(dict_state["_is_set"])
        elif isinstance(state, dict):
            if "_flag" in state:
                flag = bool(state["_flag"])
            elif "_is_set" in state:
                flag = bool(state["_is_set"])
        else:
            flag = bool(state)
        self._flag = flag
        self._event = None

    def is_set(self) -> bool:
        return bool(self._flag)

    def set(self) -> None:
        self._flag = True
        event = self._event
        if event is not None:
            event.set()

    def clear(self) -> None:
        self._flag = False
        event = self._event
        if event is not None:
            event.clear()

    def wait(self, timeout: float | None = None) -> bool:
        if self._flag:
            return True

        event = self._event
        if event is None:
            with _LAZY_EVENT_LOCK:
                event = self._event
                if event is None:
                    event = Event()
                    if self._flag:
                        event.set()
                    self._event = event
        return bool(event.wait(timeout=timeout))


from lumibot.tools.types import StrEnum


SELL = "sell"
BUY = "buy"

VALID_STATUS = [
    "unprocessed",
    "new",
    "open",
    "submitted",
    "awaiting_approval",
    "fill",
    "partial_fill",
    "cancelling",
    "canceled",
    "error",
    "cash_settled",
    "assigned",
    "assignment",
    "exercise",
    "exercised",
    "expired",
    "unknown",
    "pending_replace",
    "done_for_day",
    "suspended",
    "stopped",
    "replaced",
]
STATUS_ALIAS_MAP = {
    "cancelled": "canceled",
    "cancel": "canceled",
    "cash": "cash_settled",
    "expired": "expired",  # Alpaca/Tradier status
    "filled": "fill",  # IBKR/Alpaca/Tradier status
    "partially_filled": "partial_fill",  # Alpaca/Tradier status
    "pending": "open",  # Tradier status
    "presubmitted": "new",  # IBKR status
    "apicancelled": "canceled",  # IBKR status
    "pendingcancel": "cancelling",  # IBKR status
    "inactive": "error",  # IBKR status
    "pendingsubmit": "new",  # IBKR status
    "apipending": "new",  # IBKR status
    "rejected": "error",  # Tradier status
    "submit": "submitted",
    "pending_approval": "awaiting_approval",  # MetaMask Agent Wallet MFA approval
    "awaiting_mfa": "awaiting_approval",  # MetaMask Agent Wallet MFA approval
    "done_for_day": "done_for_day",  # Alpaca status
    "replaced": "replaced",  # Alpaca status
    "stopped": "stopped",  # Alpaca status
    "suspended": "suspended",  # Alpaca status
    "pending_cancel": "cancelling",  # Alpaca status
    "pending_new": "new",  # Alpaca status
    "pending_replace": "pending_replace",  # Alpaca status
    "pending_review": "open",  # Alpaca status
    "accepted": "open",  # Alpaca status
    "calculated": "open",  # Alpaca status
    "accepted_for_bidding": "open",  # Alpaca status
    "held": "open",  # Alpaca status
    "assignment": "assigned",
    "exercise": "exercised",
}

NONE_TYPE = type(None)  # Order is shadowing 'type' parameter, this is a workaround to still access type(None)

# Orders currently being serialized by Order.to_dict on this thread/context.
_SERIALIZING_ORDERS: ContextVar[frozenset] = ContextVar("lumibot_serializing_orders", default=frozenset())

class Order:
    Transaction = namedtuple("Transaction", ["quantity", "price"])

    # Freshness labels (live). ``status_updated_at``: UTC time the status last changed.
    # ``status_checked_at``: UTC time a broker read last confirmed it. ``status_source``:
    # "rest" or "stream" when the adapter reports where the status came from (Schwab
    # does); None when the adapter does not say (every other broker today).
    status_updated_at = None
    status_source = None
    status_checked_at = None
    # Turned on by live brokers (Broker._enable_order_status_times); backtests create
    # many orders and never pay for the wall-clock call.
    _record_status_times = _status_clock.ENABLED
    _terminal_order_mutation_rev: int = 0

    class OrderClass(StrEnum):
        SIMPLE = "simple"
        BRACKET = "bracket"
        OCO = "oco"
        OTO = "oto"
        MULTILEG = "multileg"

    class OrderType(StrEnum):
        MARKET = "market"
        LIMIT = "limit"
        STOP = "stop"
        STOP_LIMIT = "stop_limit"
        TRAIL = "trailing_stop"
        SMART_LIMIT = "smart_limit"
        UNKNOWN = "unknown"

    class OrderSide(StrEnum):
        BUY = "buy"
        SELL = "sell"
        BUY_TO_COVER = "buy_to_cover"
        SELL_SHORT = "sell_short"
        BUY_TO_OPEN = "buy_to_open"
        BUY_TO_CLOSE = "buy_to_close"
        SELL_TO_OPEN = "sell_to_open"
        SELL_TO_CLOSE = "sell_to_close"
        UNKNOWN = "unknown"

    class OrderStatus(StrEnum):
        UNPROCESSED = "unprocessed"
        SUBMITTED = "submitted"
        AWAITING_APPROVAL = "awaiting_approval"
        OPEN = "open"
        NEW = "new"
        CANCELLING = "cancelling"
        PENDING_REPLACE = "pending_replace"
        DONE_FOR_DAY = "done_for_day"
        SUSPENDED = "suspended"
        STOPPED = "stopped"
        REPLACED = "replaced"
        CANCELED = "canceled"
        FILLED = "fill"
        PARTIALLY_FILLED = "partial_fill"
        CASH_SETTLED = "cash_settled"
        ASSIGNED = "assigned"
        EXERCISED = "exercised"
        ERROR = "error"
        REJECTED = "error"
        EXPIRED = "expired"
        UNKNOWN = "unknown"

    ACTIVE_STATUSES = (
        OrderStatus.PENDING_REPLACE,
        OrderStatus.DONE_FOR_DAY,
        OrderStatus.SUSPENDED,
        OrderStatus.STOPPED,
        OrderStatus.UNPROCESSED,
        OrderStatus.SUBMITTED,
        OrderStatus.AWAITING_APPROVAL,
        OrderStatus.OPEN,
        OrderStatus.NEW,
        OrderStatus.CANCELLING,
        OrderStatus.PARTIALLY_FILLED,
    )

    # PERF: avoid iterating Enum classes in every `Order.__init__` call (hot path in backtests).
    _ORDER_CLASS_BY_VALUE = {oc.value: oc for oc in OrderClass}
    _ORDER_CLASS_VALUES_STR = ", ".join(oc.value for oc in OrderClass)
    _ORDER_TYPE_VALUES_STR = ", ".join(ot.value for ot in OrderType)
    _ORDER_STATUS_BY_VALUE = {status.value: status for status in OrderStatus}

    def __init__(
        self,
        strategy,
        asset: Union[str, "Asset"] = None,
        quantity: float = None,
        side: OrderSide = None,
        limit_price: float = None,
        stop_price: float = None,
        stop_limit_price: float = None,
        trail_price: float = None,
        trail_percent: float = None,
        secondary_limit_price: float = None,
        secondary_stop_price: float = None,
        secondary_stop_limit_price: float = None,
        secondary_trail_price: float = None,
        secondary_trail_percent: float = None,
        take_profit_price: float = None,  # Deprecated
        stop_loss_price: float = None,  # Deprecated
        stop_loss_limit_price: float = None,  # Deprecated
        time_in_force: str = "day",
        good_till_date: datetime.datetime = None,
        exchange: str = None,
        position_filled: bool = False,
        quote: "Asset" = None,
        pair: str = None,
        date_created: datetime.datetime = None,
        type: Union[OrderType, None] = None,  # Deprecated, use 'order_type' instead
        order_type: Union[OrderType, None] = None,
        order_class: Union[OrderClass, None] = OrderClass.SIMPLE,
        trade_cost: float = None,
        trade_slippage: float = None,
        custom_params: dict = None,
        identifier: str = None,
        avg_fill_price: float = None,
        error_message: str = None,
        child_orders: Union[list, None] = None,
        tag: str = "",
        status: OrderStatus = "unprocessed",
        smart_limit: "SmartLimitConfig" = None,
        position_side: str = None,
        position_id: str = None,
        reduce_only: bool = False,
    ):
        """Order class for managing individual orders.

        Order class for creating order objects that will track details
        of each order through the lifecycle of the order from creation
        through cancel, fill or closed for other reasons.

        Each order must be tied to one asset only. The order will carry
        instructions for quanity, side (buy/sell), pricing information,
        order types, valid through period, etc.

        Parameters
        ----------
        strategy : str
            The strategy that created the order.
        asset : Asset
            The asset that will be traded. While it is possible to
            create a string asset when trading stocks in the strategy
            script, all string stocks are converted to `Asset` inside
            Lumibot before creating the `Order` object. Therefore, all
            `Order` objects will only have an `Asset` object.

            If trading cryptocurrency, this asset will be the base
            of the trading pair. For example: if trading `BTC/ETH`, then
            asset will be for `BTC`.

            For cryptocurrencies, it is also possible to enter this as
            a tuple containing `(base, quote)
        quantity : float
            The number of shares or units to trade.
        side : str
            Whether the order is `buy` or `sell`.
        limit_price : float
            A Limit order is an order to buy or sell at a specified
            price or better. The Limit order ensures that if the
            order fills, it will not fill at a price less favorable
            than your limit price, but it does not guarantee a fill.
        stop_price : float
            A Stop order is an instruction to submit a buy or sell
            market order if and when the user-specified stop trigger
            price is attained or penetrated.

            In cryptocurrencies, if the order has both a `stop_price`
            and a `limit_price`, then once the stop price is met, a
            limit order will become active with the `limit_price'.
        stop_limit_price : float
            Stop loss with limit price used to ensure a specific fill price
            when the stop price is reached. For more information, visit:
            https://www.investopedia.com/terms/s/stop-limitorder.asp
        secondary_limit_price : float
            Limit price used for child orders of Advanced Orders like
            Bracket Orders and One Triggers Other (OTO) orders. One Cancels
            Other (OCO) orders do not use this field as the primary prices
            can specify all info needed to execute the OCO (because there is
            no corresponding Entry Order).
        secondary_stop_price : float
            Stop price used for child orders of Advanced Orders like
            Bracket Orders and One Triggers Other (OTO) orders. One Cancels
            Other (OCO) orders do not use this field as the primary prices
            can specify all info needed to execute the OCO (because there is
            no corresponding Entry Order).
        secondary_stop_limit_price : float
            Stop limit price used for child orders of Advanced Orders like
            Bracket Orders and One Triggers Other (OTO) orders. One Cancels
            Other (OCO) orders do not use this field as the primary prices
            can specify all info needed to execute the OCO (because there is
            no corresponding Entry Order).
        time_in_force : str
            Amount of time the order is in force. Order types include:
                - `day` Orders valid for the remainder of the day.
                - 'gtc' Good until cancelled.
                - 'gtd' Good until date. (IB only)
                - 'ioc' Immediate or cancelled.
            (Default: 'day')
        good_till_date : datetime.datetime
            This is the time order is valid for Good Though Date orders.
        take_profit_price : float
            Limit price used for bracket orders and one cancels other
            orders. (Deprecated, use 'secondary_limit_price' instead)
        stop_loss_price : float
            Stop price used for bracket orders and one cancels other
            orders. (Deprecated, use 'secondary_stop_price' instead)
        stop_loss_limit_price : float
            Stop loss with limit price used to ensure a specific fill price.
            (Deprecated, use 'secondary_stop_limit_price' instead)
        trail_price : float
            Trailing stop orders allow you to continuously and
            automatically keep updating the stop price threshold based
            on the stock price movement. `trail_price` sets the
            trailing price in dollars.
        trail_percent : float
            Trailing stop orders allow you to continuously and
            automatically keep updating the stop price threshold based
            on the stock price movement. `trail_percent` sets the
            trailing price in percent.
        secondary_trail_price : float
            Trailing stop price for child orders of Advanced Orders like Bracket or OTO orders.
        secondary_trail_percent : float
            Trailing stop percent for child orders of Advanced Orders like Bracket or OTO orders.
        position_filled : bool
            The order has been filled.
        exchange : str
            The exchange where the order will be placed.
            Default = None
        quote : Asset
            This is the base cryptocurrency. For example, if trading
            `BTC/ETH` this parameter will be 'ETH' (as an Asset object).
        pair : str
            A string representation of the trading pair. eg: `BTC/USD`.
        date_created : datetime.datetime
            The date the order was created.
        type : str or Order.OrderType
            The type of order. Possible values are: `market`, `limit`, `stop`, `stop_limit`, `trail`, `trail_limit`.
            (Deprecated, use 'order_type' instead)
        order_type : str or Order.OrderType
            The type of order. Possible values are: `market`, `limit`, `stop`, `stop_limit`, `trail`, `trail_limit`,
            `smart_limit`.
        order_class : str
            The order class. Possible values are: `simple`, `bracket`, `oco`, `oto`, `multileg`.
        smart_limit : SmartLimitConfig
            Configuration for SMART_LIMIT orders. When set, the order type defaults to `smart_limit`.
        trade_cost : float
            The cost of this order in the quote currency.
        custom_params : dict
            A dictionary of custom parameters that can be used to pass additional information to the broker. This is useful for passing custom parameters to the broker that are not supported by Lumibot.
            Eg. `custom_params={"leverage": 3}` for Kraken margin trading.
        avg_fill_price: float
            The average price that the order was fileld at.
        tag: str
            A tag that can be used to identify the order. This is useful for tracking orders in the broker. Not all
            brokers support this feature and lumibot will simply ignore it for those that don't.
        identifier : str
            A unique identifier for the order. If not provided, a random UUID will be generated.
        error_message : str
            The error message if the order was not processed successfully.
        child_orders : list
            A list of child orders that are associated with this order. This is useful for bracket orders where the
            take profit and stop loss orders are associated with the parent order, or for OCO orders where the two orders
            are associated with each other.
        Examples
        --------
        >>> from lumibot.entities import Asset
        >>> from lumibot.entities import Order
        >>> asset = Asset("MSFT", "stock")
        >>> order = self.create_order(
        ...     asset,
        ...     quantity=100,
        ...     side="buy",
        ...     limit_price=100,
        ...     stop_price=90,
        ...     stop_limit_price=80,
        ... )
        >>> order.asset
        Asset(symbol='MSFT', asset_type='stock')
        >>> order.quantity
        100
        >>> order.side
        'buy'
        >>> order.limit_price
        100
        >>> order.stop_price
        90
        >>> order.stop_limit_price
        80
        >>> order.time_in_force
        'day'
        >>> order.exchange
        'SMART'
        >>> order.position_filled
        False
        >>> order.status
        'open'
        >>> order.order_type
        'limit'
        >>> order.order_class
        'simple'
        >>> order.strategy
        'test'

        """
        # Ensure child_orders is properly initialized as a plain instance attribute (picklable
        # tracked list, zero weakrefs, 100% compatible with Mock(spec=Order) and legacy pickles).
        flag = [False]
        self.__dict__["_terminal_scanned_flag"] = flag
        self.__dict__["child_orders"] = _TrackedChildOrdersList(
            child_orders if isinstance(child_orders, list) else (),
            flag,
        )

        if asset == quote and asset is not None:
            logger.error(
                f"When creating an Order, asset and quote must be different. Got asset = {asset} and quote = {quote}"
            )
            return

        if isinstance(asset, str):
            asset = entities.Asset(symbol=asset)

        # Initialization default values
        self.strategy = strategy

        # If quantity is negative, then make sure it is positive
        if quantity is not None and quantity < 0:
            # Warn the user that the quantity is negative
            logger.warning(
                f"Quantity for order {identifier} is negative ({quantity}). Changing to positive because quantity must always be positive for orders."
            )
            quantity = abs(quantity)

        # It is possible for crypto currencies to arrive as a tuple of
        # two assets.
        if isinstance(asset, tuple) and "crypto" == asset[0].asset_type:
            self.asset = asset[0]
            self.quote = asset[1]
        else:
            self.asset = asset
            self.quote = quote

        self.symbol = self.asset.symbol if self.asset else None
        self.identifier = identifier if identifier else _uuid4_hex()
        self.parent_identifier = None
        self._status = Order.OrderStatus.UNPROCESSED
        self._date_created = date_created
        self.side = None
        self.time_in_force = time_in_force
        self.good_till_date = good_till_date
        self.__dict__["position_filled"] = position_filled
        self.limit_price = None
        self.stop_price = None
        self.stop_limit_price = None
        self.trail_price = None
        self.trail_percent = None
        self.secondary_limit_price = None
        self.secondary_stop_price = None
        self.secondary_stop_limit_price = None
        self.secondary_trail_price = None
        self.secondary_trail_percent = None
        self.price_triggered = False
        self.take_profit_price = None # Used for bracket, OTO, and OCO orders TODO: Remove this because it is confusing (use child orders instead)
        self.stop_loss_price = None # Used for bracket, OTO, and OCO orders TODO: Remove this because it is confusing (use child orders instead)
        self.stop_loss_limit_price = None
        self.transactions = []
        self.order_class = order_class
        self.dependent_order = None
        self.dependent_order_filled = False
        self.order_type = order_type
        self.smart_limit = smart_limit
        self.trade_cost = trade_cost
        self.trade_slippage = 0.0 if trade_slippage is None else trade_slippage
        self.custom_params = custom_params
        self.position_side = str(position_side).lower() if position_side is not None else None
        self.position_id = position_id
        self.reduce_only = bool(reduce_only)
        self._trail_stop_price = None  # Used by backtesting broker to track desired trailing stop price so far
        self.tag = tag
        self._avg_fill_price = avg_fill_price # The weighted average filled price for this order. Calculated if not given by broker
        self.broker_create_date = None  # The datetime the order was created by the broker
        self.broker_update_date = None  # The datetime the order was last updated by the broker
        self.status = status

        # Options:
        self.exchange = exchange

        # Cryptocurrency market.
        if self.asset and "crypto" == self.asset.asset_type:
            from lumibot.tools.symbol_normalization import build_ccxt_crypto_symbol

            self.pair = build_ccxt_crypto_symbol(self.asset.symbol, self.quote.symbol) or (
                f"{self.asset.symbol}/{self.quote.symbol}"
            )
        else:
            self.pair = pair

        # setting events
        # PERF: use lazy events to avoid allocating multiple Condition/Lock objects per Order when
        # no code is awaiting order lifecycle transitions (common in backtests).
        self._new_event = _LazyEvent()
        self._canceled_event = _LazyEvent()
        self._partial_filled_event = _LazyEvent()
        self._filled_event = _LazyEvent()
        self._closed_event = _LazyEvent()

        # setting internal variables
        self._raw = None
        self._transmitted = False
        self._error = None
        self.error_message = error_message

        self._quantity = quantity

        try:
            self.side = side if isinstance(side, (self.OrderSide, NONE_TYPE)) else self.OrderSide(side)
        except ValueError:
            raise ValueError(f"Order: Invalid side {side}. Must be one of:"
                             f" {', '.join([str(s.value) for s in self.OrderSide])}") from None

        try:
            self.order_class = order_class \
                if isinstance(order_class, (self.OrderClass, NONE_TYPE)) else self.OrderClass(order_class)
        except ValueError:
            raise ValueError(f"Order: Invalid order_class '{order_class}'. Must be one of:"
                             f" {', '.join([str(oc.value) for oc in self.OrderClass])}") from None

        # Check - deprecated parameters and inform the user
        #
        # PERF: This constructor is a hot path in minute-level backtests that can create 100k+
        # orders. Avoid building the deprecated-parameter map and calling `locals()` on every
        # Order when none of the deprecated parameters are used (the common case).
        if (
            take_profit_price is not None
            or stop_loss_price is not None
            or stop_loss_limit_price is not None
            or type is not None
        ):
            deprecated_params = {
                "take_profit_price": "limit_price",
                "stop_loss_price": "stop_price",
                "stop_loss_limit_price": "stop_limit_price",
                "type": "order_type",
            }
            for param, new_param in deprecated_params.items():
                if locals()[param] is not None:
                    # Get caller information for better debugging
                    import inspect
                    frame = inspect.currentframe().f_back
                    filename = frame.f_code.co_filename.split('/')[-1]  # Just the filename
                    lineno = frame.f_lineno
                    function_name = frame.f_code.co_name

                    logger.warning(f"DEPRECATED in {filename}:{function_name}:{lineno} - "
                                 f"Order parameter '{param}' is deprecated. Use '{new_param}' instead.")

                    if locals()[new_param]:
                        raise ValueError(f"You cannot set both {param} and {new_param}. "
                                       f"This may cause unexpected behavior.")
                    locals()[new_param] = locals()[param]

        # TODO: Remove when type//take_profit_price/stop_loss_price/stop_loss_limit_price are finally
        #  deprecated permanently
        secondary_limit_price = secondary_limit_price if secondary_limit_price is not None \
            else take_profit_price if take_profit_price is not None else secondary_limit_price
        secondary_stop_price = secondary_stop_price if secondary_stop_price is not None \
            else stop_loss_price if stop_loss_price is not None else secondary_stop_price
        secondary_stop_limit_price = secondary_stop_limit_price if secondary_stop_limit_price is not None \
            else stop_loss_limit_price if stop_loss_limit_price is not None else secondary_stop_limit_price
        order_type = order_type if order_type is not None else type if type is not None else order_type

        # Check - only provide a single stoploss modifier like trail_price, trail_percent, stop_limit_price, etc.
        unique_sl_modifiers = ["stop_limit_price", "trail_price", "trail_percent"]
        unique_secondary_modifiers = ["secondary_stop_limit_price", "secondary_trail_price", "secondary_trail_percent"]

        # PERF: avoid `locals()` + list scanning in the common case where these modifiers are unset.
        unique_count = int(stop_limit_price is not None) + int(trail_price is not None) + int(trail_percent is not None)
        if unique_count > 1:
            raise ValueError(
                f"Order: You can only specify one of {', '.join(unique_sl_modifiers)}. {unique_count} were given."
            )
        secondary_unique_count = (
            int(secondary_stop_limit_price is not None)
            + int(secondary_trail_price is not None)
            + int(secondary_trail_percent is not None)
        )
        if secondary_unique_count > 1:
            raise ValueError(
                f"Order: You can only specify one of {', '.join(unique_secondary_modifiers)}. "
                f"{secondary_unique_count} were given."
            )

        # Check - Order Class values passed in the 'type' parameter is depricated. OTO/Bracket/etc should
        # be passed in the 'order_class' parameter. The 'type' parameter should only be used for order types like
        # market, limit, stop, etc.
        deprecated_order_class = None
        if isinstance(order_type, self.OrderClass):
            deprecated_order_class = order_type
        elif isinstance(order_type, str):
            deprecated_order_class = self._ORDER_CLASS_BY_VALUE.get(order_type.strip().lower())

        if deprecated_order_class is not None:
            logger.warning(f"Order: Passing Advanced order class ({self.order_type}) in 'order_type' field is "
                            f"deprecated. Please use 'order_class' instead. "
                            f"Valid Classes: {self._ORDER_CLASS_VALUES_STR} | "
                            f"Valid Types: {self._ORDER_TYPE_VALUES_STR}")
            self.order_class = deprecated_order_class
            self.order_type = None
            order_type = None

        # Check - Order Class values passed in the 'type' parameter is depricated. OTO/Bracket/etc should
        # This is done here so that the older depricated parameters are still accepted for backwards compatibility
        if order_type in (self.OrderType.SMART_LIMIT, "smart_limit") and self.smart_limit is None:
            self.smart_limit = _smart_limit_config_class()()

        try:
            self.order_type = order_type \
                if isinstance(order_type, (self.OrderType, NONE_TYPE)) else self.OrderType(order_type)
        except ValueError:
            raise ValueError(f"Order: Invalid order_type {order_type}. Must be one of:"
                             f" {', '.join([str(t.value) for t in self.OrderType])}") from None

        # PERF: Market orders are extremely common (especially in backtests/benchmarks). When all
        # price modifiers are unset and the order is a simple MARKET, we already initialized the
        # price fields to `None` above. Skip the additional helper calls/validation to reduce
        # per-order overhead (this code path can run 100k+ times per backtest).
        if (
            self.order_class is self.OrderClass.SIMPLE
            and self.order_type is self.OrderType.MARKET
            and self.smart_limit is None
            and limit_price
            is stop_price
            is stop_limit_price
            is trail_price
            is trail_percent
            is secondary_limit_price
            is secondary_stop_price
            is secondary_stop_limit_price
            is secondary_trail_price
            is secondary_trail_percent
            is None
        ):
            return

        self._set_prices(
            limit_price,
            stop_price,
            stop_limit_price,
            trail_price,
            trail_percent,
            secondary_limit_price,
            secondary_stop_price,
            secondary_stop_limit_price,
            secondary_trail_price,
            secondary_trail_percent,
        )

        self._set_type_and_prices(
            limit_price,
            stop_price,
            stop_limit_price,
            trail_price,
            trail_percent,
            position_filled,
        )
        # A stop-limit's limit is public under two names. Brokers and the backtester
        # each read one of them, so carry the value in both; never guess when both
        # were given and differ.
        if self.order_type is self.OrderType.STOP_LIMIT:
            if self.limit_price is None and self.stop_limit_price is not None:
                self.limit_price = self.stop_limit_price
            elif self.stop_limit_price is None and self.limit_price is not None:
                self.stop_limit_price = self.limit_price
        self._set_order_class_children(
            secondary_limit_price,
            secondary_stop_price,
            secondary_stop_limit_price,
            secondary_trail_price,
            secondary_trail_percent,
        )
    def is_advanced_order(self):
        order_class = self.order_class
        return (
            order_class is self.OrderClass.OCO
            or order_class is self.OrderClass.BRACKET
            or order_class is self.OrderClass.OTO
        )

    def is_buy_order(self):
        side = self.side
        if side is None:
            return False
        return (
            side is self.OrderSide.BUY
            or side is self.OrderSide.BUY_TO_OPEN
            or side is self.OrderSide.BUY_TO_COVER
            or side is self.OrderSide.BUY_TO_CLOSE
        )

    def is_sell_order(self):
        side = self.side
        if side is None:
            return False
        return (
            side is self.OrderSide.SELL
            or side is self.OrderSide.SELL_SHORT
            or side is self.OrderSide.SELL_TO_OPEN
            or side is self.OrderSide.SELL_TO_CLOSE
        )

    def is_stop_order(self):
        order_type = self.order_type
        return (
            order_type is self.OrderType.STOP
            or order_type is self.OrderType.STOP_LIMIT
            or order_type is self.OrderType.TRAIL
        )

    def is_parent(self) -> bool:
        """
        Check if the order is a parent order. Parent orders are typically Multileg orders where the child orders
        do the actual trading and cash settlements and the parent order is a container that holds them all together.
        Lumibot should not update any positions/cash balances when parent orders fill.

        Returns
        -------
        bool
            True if the order is a parent order, False otherwise.
        """
        return bool(self.child_orders) or getattr(self, "order_class", None) == self.OrderClass.MULTILEG

    def add_child_order(self, o):
        """
        Add a child order to the parent order.

        Parameters
        ----------
        o : Order
            The child order to add to the parent order.
        """
        self.child_orders.append(o)

    def update_trail_stop_price(self, price):
        """Update the trail stop price.
        This will be used to determine if a trailing stop order should be triggered in a backtest.
        Buy thresholds can only decrease; sell thresholds can only increase.
        Backtesting uses a fractional percentage offset (0.02 means 2%).

        Parameters
        ----------

        price : float
            The last price of the asset. For trailing stop orders, this is the price that will be used to update the trail stop price.
        """
        # If the order is not a trailing stop order, then do nothing.
        if self.order_type is not self.OrderType.TRAIL:
            return

        # Trail modifiers are validated as numeric, but may be `Decimal` depending on how the
        # strategy constructed the order. Convert to floats to keep arithmetic stable across
        # backtesting/live code paths.
        trail_percent = self.trail_percent
        if isinstance(trail_percent, Decimal):
            trail_percent = float(trail_percent)

        trail_price = self.trail_price
        if isinstance(trail_price, Decimal):
            trail_price = float(trail_price)

        # Update the trail stop price if we have a trail_percent
        if trail_percent is not None:
            # Get potential trail stop price
            if self.is_buy_order():
                potential_trail_stop_price = price * (1 + trail_percent)
            # Buy/Sell are the only valid sides, so we can use else here.
            else:
                potential_trail_stop_price = price * (1 - trail_percent)

            # Set the trail stop price if it has not been set yet.
            if self._trail_stop_price is None:
                self._trail_stop_price = potential_trail_stop_price
                return

            # Ratchet down the trail stop price for a buy order if the price has decreased.
            if self.is_buy_order() and potential_trail_stop_price < self._trail_stop_price:
                # Update the trail stop price
                self._trail_stop_price = potential_trail_stop_price

            # Ratchet up the trail stop price for a sell order if the price has increased.
            if self.is_sell_order() and potential_trail_stop_price > self._trail_stop_price:
                # Update the trail stop price
                self._trail_stop_price = potential_trail_stop_price

        # Update the trail stop price if we have a trail_price
        if trail_price is not None:
            # Get potential trail stop price
            if self.is_buy_order():
                potential_trail_stop_price = price + trail_price
            elif self.is_sell_order():
                potential_trail_stop_price = price - trail_price
            else:
                raise ValueError(f"side must be either 'buy' or 'sell'. Got {self.side} instead.")

            # Set the trail stop price if it has not been set yet.
            if self._trail_stop_price is None:
                self._trail_stop_price = potential_trail_stop_price
                return

            # Ratchet down the trail stop price for a buy order if the price has decreased.
            if self.is_buy_order() and potential_trail_stop_price < self._trail_stop_price:
                # Update the trail stop price
                self._trail_stop_price = potential_trail_stop_price

            # Ratchet up the trail stop price for a sell order if the price has increased.
            if self.is_sell_order() and potential_trail_stop_price > self._trail_stop_price:
                # Update the trail stop price
                self._trail_stop_price = potential_trail_stop_price

    def get_current_trail_stop_price(self):
        """
        Get the current trailing stop price. This is the price that the trailing stop order will be triggered at.

        Returns
        -------
        float
            The current trailing stop price.
        """
        return self._trail_stop_price

    def _set_prices(
            self,
            limit_price,
            stop_price,
            stop_limit_price,
            trail_price,
            trail_percent,
            secondary_limit_price,
            secondary_stop_price,
            secondary_stop_limit_price,
            secondary_trail_price,
            secondary_trail_percent,
    ):
        # PERF: these helpers are called for every Order, but most Orders are market orders
        # (all price inputs are `None`). Avoid the function call overhead in that common case.
        cp = check_price
        cpos = check_positive

        self.limit_price = None if limit_price is None else cp(limit_price, "limit_price must be float.", nullable=True)
        self.stop_price = None if stop_price is None else cp(stop_price, "stop_price must be float.", nullable=True)
        self.stop_limit_price = (
            None
            if stop_limit_price is None
            else cp(stop_limit_price, "stop_limit_price must be float.", nullable=True)
        )
        self.trail_price = None if trail_price is None else cp(trail_price, "trail_price must be positive float.", nullable=True)
        self.trail_percent = None if trail_percent is None else cpos(trail_percent, float, "trail_percent must be positive float.")

        self.secondary_limit_price = (
            None
            if secondary_limit_price is None
            else cp(secondary_limit_price, "secondary_limit_price must be float.", nullable=True)
        )
        self.secondary_stop_price = (
            None
            if secondary_stop_price is None
            else cp(secondary_stop_price, "secondary_stop_price must be float.", nullable=True)
        )
        self.secondary_stop_limit_price = (
            None
            if secondary_stop_limit_price is None
            else cp(secondary_stop_limit_price, "secondary_stop_limit_price must be float.", nullable=True)
        )
        self.secondary_trail_price = (
            None
            if secondary_trail_price is None
            else cp(secondary_trail_price, "secondary_trail_price must be positive float.", nullable=True)
        )
        self.secondary_trail_percent = (
            None
            if secondary_trail_percent is None
            else cpos(secondary_trail_percent, float, "secondary_trail_percent must be positive float.")
        )

    def _set_type_and_prices(
        self,
        limit_price,
        stop_price,
        stop_limit_price,
        trail_price,
        trail_percent,
        position_filled,
    ):
        if self.order_type is None:
            if self.smart_limit is not None:
                self.order_type = self.OrderType.SMART_LIMIT
                return
            # Check if this is a trailing stop order
            if trail_price is not None or trail_percent is not None:
                self.order_type = self.OrderType.TRAIL

            # Check if this is a market order
            elif limit_price is None and stop_price is None:
                self.order_type = self.OrderType.MARKET

            # Check if this is a stop order
            elif limit_price is None and stop_price is not None:
                self.order_type = self.OrderType.STOP if not stop_limit_price else self.OrderType.STOP_LIMIT

            # Check if this is a limit order
            elif limit_price is not None and stop_price is None:
                self.order_type = self.OrderType.LIMIT

            elif self.order_class is self.OrderClass.OCO:
                # This is a "One-Cancel-Other" advanced order. All info needed to calculate the child orders exists
                # so they will be created automatically here unless specified directly by the user. It is expected that
                # the broker will only submit the child orders as active orders, the parent order is just to tie them
                # together.
                self.order_type = self.OrderType.LIMIT

            else:
                raise ValueError(
                    "Order type could not be determined. If you are trying to create an advanced order such \
                                 as a Bracket Order, OCO or OTO, please specify the order_class parameter when \
                                 creating the order."
                )

    def _set_order_class_children(self, secondary_limit_price, secondary_stop_price, secondary_stop_limit_price,
                                  secondary_trail_price, secondary_trail_percent):

        # A trailing stop is a stop leg on its own; it needs no fixed secondary_stop_price.
        has_stop_leg = (
            secondary_stop_price is not None
            or secondary_trail_price is not None
            or secondary_trail_percent is not None
        )

        is_perpetual = getattr(self.asset, "asset_type", None) == entities.Asset.AssetType.CRYPTO_FUTURE
        child_position_kwargs = {
            "position_side": self.position_side,
            "position_id": self.position_id,
        }

        if self.order_class is self.OrderClass.OCO:
            # This is a "One-Cancel-Other" advanced order. All info needed to calculate the child orders exists
            # so they will be created automatically here unless specified directly by the user. It is expected that
            # the broker will only submit the child orders as active orders, the parent order is just to tie them
            # together.
            if not self.child_orders and self.stop_price is not None and self.limit_price is not None:
                # Create the child orders
                limit_order = Order(
                    strategy=self.strategy,
                    asset=self.asset,
                    quantity=self.quantity,
                    side=self.side,
                    limit_price=self.limit_price,
                    order_type=Order.OrderType.LIMIT,
                    quote=self.quote,
                    time_in_force=self.time_in_force,
                    good_till_date=self.good_till_date,
                    reduce_only=self.reduce_only,
                    **child_position_kwargs,
                )
                stop_order = Order(
                    # Stop Type will be filled in automatically for child based on the Stop Modifiers
                    strategy=self.strategy,
                    asset=self.asset,
                    quantity=self.quantity,
                    side=self.side,
                    stop_price=self.stop_price,
                    stop_limit_price=self.stop_limit_price,
                    trail_price=self.trail_price,
                    trail_percent=self.trail_percent,
                    quote=self.quote,
                    time_in_force=self.time_in_force,
                    good_till_date=self.good_till_date,
                    reduce_only=self.reduce_only,
                    **child_position_kwargs,
                )
                # Set dependencies so that the two orders will cancel the other in BackTesting
                limit_order.dependent_order = stop_order
                stop_order.dependent_order = limit_order
                self.child_orders = [limit_order, stop_order]

            elif len(self.child_orders) == 2:
                # Verify that the child orders are valid order objects
                for child_order in self.child_orders:
                    if not isinstance(child_order, Order):
                        raise ValueError("Child orders must be of type Order")
            else:
                raise ValueError("Order class is OCO but child orders are not set and no limit/stop prices have "
                                 "been provided.")

        elif self.order_class is self.OrderClass.BRACKET:
            # This is a "Bracket" advanced order which typically consists of a primary (entry) order and
            # two child orders. The user can provide their own list of child orders to the parent order object to
            # override the defaults. It is expected that the broker object will submit the parent (entry) order as
            # well as the child orders.

            # Create the child orders. There can be one or two child orders depending on what secondary values
            # have been provided.
            if not self.child_orders:
                child_side = self.OrderSide.SELL_TO_CLOSE if self.is_buy_order() else self.OrderSide.BUY_TO_CLOSE
                exit_reduce_only = True if is_perpetual else self.reduce_only
                if secondary_limit_price is not None:
                    self.child_orders.append(
                        Order(
                            strategy=self.strategy,
                            asset=self.asset,
                            quantity=self.quantity,
                            side=child_side,
                            limit_price=secondary_limit_price,
                            order_type=Order.OrderType.LIMIT,
                            quote=self.quote,
                            time_in_force=self.time_in_force,
                            good_till_date=self.good_till_date,
                            reduce_only=exit_reduce_only,
                            **child_position_kwargs,
                        )
                    )
                if has_stop_leg:
                    self.child_orders.append(
                        Order(
                            # Stop Type will be filled in automatically for child based on the Stop Modifiers
                            strategy=self.strategy,
                            asset=self.asset,
                            quantity=self.quantity,
                            side=child_side,
                            stop_price=secondary_stop_price,
                            stop_limit_price=secondary_stop_limit_price,
                            trail_price=secondary_trail_price,
                            trail_percent=secondary_trail_percent,
                            quote=self.quote,
                            time_in_force=self.time_in_force,
                            good_till_date=self.good_till_date,
                            reduce_only=exit_reduce_only,
                            **child_position_kwargs,
                        )
                    )

            # Error check that at least 1 child order exists
            if not self.child_orders:
                raise ValueError("Order class is BRACKET but no child orders or secondary limit/stop prices "
                                 "have been provided.")
            elif len(self.child_orders) > 1:
                # Set dependencies so that the two orders will cancel the other in BackTesting
                self.child_orders[0].dependent_order = self.child_orders[1]
                self.child_orders[1].dependent_order = self.child_orders[0]

        elif self.order_class is self.OrderClass.OTO:
            # This is a "One-Triggers-One" advanced order. This order is typically used as a "half-bracket" where the
            # parent order is an entry order and the child order is either the stop or limit order that will be
            # placed if the parent order is filled. It is expected that the broker object will submit the
            # parent (entry) order as well as the child order.
            # Implement child orders: Open Position Order, one Triggered Order (Limit or Stop)
            if not self.child_orders:
                if secondary_limit_price is not None and has_stop_leg:
                    raise ValueError("Order class is OTO but both secondary limit and stop prices have been provided. "
                                     "OTO only allows for one of these values.")
                if secondary_limit_price is None and not has_stop_leg:
                    raise ValueError("Order class is OTO but no child order, secondary limit price, or secondary stop "
                                     "price has been provided. Must provide exactly one child order or one of "
                                     "'secondary_limit_price' or 'secondary_stop_price'.")

                child_side = self.OrderSide.SELL_TO_CLOSE if self.is_buy_order() else self.OrderSide.BUY_TO_CLOSE
                exit_reduce_only = True if is_perpetual else self.reduce_only
                if secondary_limit_price is not None:
                    self.child_orders.append(
                        Order(
                            strategy=self.strategy,
                            asset=self.asset,
                            quantity=self.quantity,
                            side=child_side,
                            limit_price=secondary_limit_price,
                            order_type=Order.OrderType.LIMIT,
                            quote=self.quote,
                            time_in_force=self.time_in_force,
                            good_till_date=self.good_till_date,
                            reduce_only=exit_reduce_only,
                            **child_position_kwargs,
                        )
                    )
                elif has_stop_leg:
                    self.child_orders.append(
                        Order(
                            # Stop Type will be filled in automatically for child based on the Stop Modifiers
                            strategy=self.strategy,
                            asset=self.asset,
                            quantity=self.quantity,
                            side=child_side,
                            stop_price=secondary_stop_price,
                            stop_limit_price=secondary_stop_limit_price,
                            trail_price=secondary_trail_price,
                            trail_percent=secondary_trail_percent,
                            quote=self.quote,
                            time_in_force=self.time_in_force,
                            good_till_date=self.good_till_date,
                            reduce_only=exit_reduce_only,
                            **child_position_kwargs,
                        )
                    )
            elif len(self.child_orders) == 1:
                if not isinstance(self.child_orders[0], Order):
                    raise ValueError("OTO child order must be of type Order")
            else:
                raise ValueError("Order class is OTO but child_orders must contain exactly one child order.")

            # Error check that only 1 child order exists
            if len(self.child_orders) != 1:
                raise ValueError(f"Order class is OTO found {len(self.child_orders)} child orders. OTO requires exactly"
                                 f" one child order.")

    def __setattr__(self, name, value):
        if name == "child_orders":
            d = self.__dict__
            flag = d.get("_terminal_scanned_flag")
            if flag is None:
                flag = [False]
                d["_terminal_scanned_flag"] = flag
            if value is not None:
                if flag[0] and len(value) > 0:
                    flag[0] = False
                    Order._terminal_order_mutation_rev += 1
                value = _TrackedChildOrdersList(value, flag)
            d["child_orders"] = value
            return
        if name == "position_filled" and not value:
            flag = self.__dict__.get("_terminal_scanned_flag")
            if flag is not None and flag[0]:
                flag[0] = False
                Order._terminal_order_mutation_rev += 1
        object.__setattr__(self, name, value)

    def __setstate__(self, state) -> None:
        d = self.__dict__
        if isinstance(state, dict):
            d.update(state)
        elif isinstance(state, tuple) and len(state) == 2 and isinstance(state[0], dict):
            d.update(state[0])
        flag = d.get("_terminal_scanned_flag")
        if not isinstance(flag, list) or len(flag) != 1:
            flag = [False]
            d["_terminal_scanned_flag"] = flag
        # Migrate either pre-4.6.150 (`child_orders`, `position_filled`) or intermediate
        # (`_child_orders`, `_position_filled`) pickle layouts cleanly into plain attributes.
        if "_child_orders" in d and "child_orders" not in d:
            d["child_orders"] = d.pop("_child_orders")
        else:
            d.pop("_child_orders", None)
        existing_children = d.get("child_orders")
        if existing_children is not None:
            if not isinstance(existing_children, _TrackedChildOrdersList):
                d["child_orders"] = _TrackedChildOrdersList(existing_children, flag)
            elif existing_children.__dict__.get("_scanned_flag") is None:
                existing_children._scanned_flag = flag
        if "_position_filled" in d and "position_filled" not in d:
            d["position_filled"] = d.pop("_position_filled")
        else:
            d.pop("_position_filled", None)
        for ev_name in ("_new_event", "_canceled_event", "_partial_filled_event", "_filled_event", "_closed_event"):
            if d.get(ev_name) is None:
                d[ev_name] = _LazyEvent()

    @property
    def avg_fill_price(self):
        return self._avg_fill_price

    @avg_fill_price.setter
    def avg_fill_price(self, value):
        # Keep the broker's precision (the constructor always did). Rounding to 2 decimals turned
        # a sub-cent crypto fill into 0.0 and moved forex and sub-penny option fills, and live
        # brokers pass this value into _process_filled_order, so cash and positions booked it.
        self._avg_fill_price = float(value) if value is not None else None

    @property
    def identifier(self):
        return self._identifier

    @identifier.setter
    def identifier(self, value):
        self._identifier = value
        if self.is_parent():
            for child_order in self.child_orders:
                child_order.parent_identifier = value

    @property
    def status(self):
        return self._status

    @status.setter
    def status(self, value):
        # Remember when the status really changed (UTC). Compare after alias mapping so
        # "filled" -> "fill" or "Filled" -> "fill" is not counted as a change.
        if not Order._record_status_times:
            self._set_status_value(value)
            return
        previous = getattr(self, "_status", None)
        self._set_status_value(value)
        if value is not None and getattr(self, "_status", None) != previous:
            self.status_updated_at = datetime.datetime.now(datetime.timezone.utc)

    def _set_status_value(self, value):
        if isinstance(value, Order.OrderStatus):
            self._status = value
        elif value and isinstance(value, str):
            normalized = value.lower()
            canonical = STATUS_ALIAS_MAP.get(normalized, normalized)
            enum_member = Order._ORDER_STATUS_BY_VALUE.get(canonical)
            if enum_member is not None:
                self._status = enum_member
            elif canonical in VALID_STATUS:
                self._status = canonical
            else:
                self._status = canonical
                # Log an error
                logger.error(f"Invalid order status: {value}")
        flag = self.__dict__.get("_terminal_scanned_flag")
        if flag is not None and flag[0] and not self.is_filled() and not self.is_canceled():
            flag[0] = False
            Order._terminal_order_mutation_rev += 1

    @property
    def quantity(self):
        return self._quantity

    @quantity.setter
    def quantity(self, value):
        # All non-crypto assets must be of type 'int'.
        if not isinstance(value, Decimal):
            if isinstance(value, float):
                value = Decimal(str(value))

        quantity = Decimal(value)
        self._quantity = quantity

        # Update the quantity for all OCO child orders. Multileg orders will have child orders that
        # can have different quantities, so do not update them here.
        if self.order_class is not self.OrderClass.MULTILEG and self.child_orders:
            for child_order in self.child_orders:
                child_order.quantity = quantity

    def __hash__(self):
        # PERF: `identifier` is a property; hashing uses the backing field directly.
        return hash(self._identifier)

    # Compares two order objects to see if they are the same.
    def __eq__(self, other):
        # If the other object is not an Order object, then they are not equal.
        if not isinstance(other, Order):
            return False

        # Orders are uniquely identified by their identifier; comparing deeper fields is expensive
        # and can be inconsistent with `__hash__` which also hashes the identifier.
        # PERF: compare backing fields directly (avoid property getters).
        return self._identifier == other._identifier

    def __repr__(self):
        if self.asset is None:
            self.rep_asset = self.symbol
        else:
            if "crypto" == self.asset.asset_type:
                self.rep_asset = f"{self.pair}"
            elif "future" == self.asset.asset_type:
                self.rep_asset = f"{self.symbol} {self.asset.expiration}"
            elif "option" == self.asset.asset_type:
                self.rep_asset = f"{self.symbol} {self.asset.expiration} " f"{self.asset.right} {self.asset.strike}"
            else:
                self.rep_asset = self.symbol

        price = None
        for attribute in ["limit_price", "stop_price", "take_profit_price"]:
            if getattr(self, attribute) is not None:
                price = getattr(self, attribute)
                break
        if self.is_filled():
            price = self.get_fill_price()

        # If there are child orders, list them in the repr
        if self.child_orders:
            # If there is an order class, use that in the repr instead of the type
            if self.order_class:
                repr_str = f"{self.order_class} {self.quantity} order |"
            else:
                repr_str = f"{self.order_type} {self.quantity} order |"

            # Add the child orders to the repr
            for child_order in self.child_orders:
                child_str = str(child_order).replace('|', '')
                repr_str = f"{repr_str} child {child_str} |"
        else:
            repr_str = f"{self.order_type} order of | {self.quantity} {self.rep_asset} {self.side} |"
        if price:
            repr_str = f"{repr_str} @ ${price}"

        repr_str = f"{repr_str} {self.status}"
        return repr_str

    def set_identifier(self, identifier):
        self.identifier = identifier

    def add_transaction(self, price, quantity):
        transaction = self.Transaction(price=price, quantity=quantity)
        self.transactions.append(transaction)

    def cash_pending(self, strategy):
        # Returns the impact to cash of any unfilled shares.
        quantity_unfilled = self.quantity - sum([transaction.quantity for transaction in self.transactions])
        if quantity_unfilled == 0:
            return 0
        elif len(self.transactions) == 0:
            cash_value = self.quantity * strategy.get_last_price(self.asset)
        else:
            cash_value = quantity_unfilled * self.transactions[-1].price
        if self.side == SELL:
            return cash_value
        else:
            return -cash_value

    def get_fill_price(self):
        """
        Get the weighted average filled price for this order. Option contracts often encounter partial fills,
        so the weighted average is the only valid price that can be used for PnL calculations.

        Returns
        -------
        float
            The weighted average filled price for this order. 0.0 will be returned if the order
            has not yet been filled.
        """
        # Average price is set directly by the broker for parent orders
        if self.avg_fill_price is not None:
            return self.avg_fill_price

        # Only calculate on filled orders
        if not self.transactions or not self.quantity:
            return None

        # Check if x.price is None
        if any(x.price is None for x in self.transactions):
            return None

        # calculate the weighted average filled price since options often encounter partial fills
        # Some Backtest runs are using a Decimal for the Transaction quantity, so we need to convert to float
        filled = sum(float(x.quantity) for x in self.transactions)
        if not filled:
            return None
        average = sum(float(x.price) * float(x.quantity) for x in self.transactions) / filled
        return average if self.asset.asset_type == "prediction_contract" else round(average, 2)

    _CANCELED_STATUS_STRINGS = frozenset({"cancelled", "canceled", "cancel", "error", "expired", "replaced"})
    _FILLED_STATUS_STRINGS = frozenset(
        {"filled", "fill", "cash_settled", "assigned", "assignment", "exercise", "exercised"}
    )
    _FAST_ACTIVE_STATUS_STRINGS = frozenset(
        {"open", "submitted", "new", "accepted", "pending_new", "partially_filled", "partial_fill", "cancelling", "pending_cancel", "held", "unsubmitted"}
    )

    def is_active(self):
        """
        Returns whether this order is active.
        Returns
        -------
        bool
            True if the order is active, False otherwise.
        """
        # Fast-path: most orders are simple and active; avoid recursively scanning children
        # or allocating lowercase strings unless the parent itself is no longer active.
        st = self.status
        if st is self.OrderStatus.UNKNOWN:
            return False
        if type(st) is self.OrderStatus:
            if not self.position_filled and st._value_ in self._FAST_ACTIVE_STATUS_STRINGS:
                return True
        elif st == self.OrderStatus.UNKNOWN:
            return False
        if not self.is_filled() and not self.is_canceled():
            return True
        if not self.child_orders:
            return False
        return any(child.is_active() for child in self.child_orders)

    def is_canceled(self):
        """
        Returns whether this order has been cancelled.

        Returns
        -------
        bool
            True if the order has been cancelled, False otherwise.
        """
        # ``cancelling`` means the broker has accepted or is processing a cancel
        # request.  It is deliberately active/non-terminal because a fill can
        # still win the race before the broker confirms cancellation.
        st = self.status
        if type(st) is self.OrderStatus:
            return st._value_ in self._CANCELED_STATUS_STRINGS
        return st.lower() in self._CANCELED_STATUS_STRINGS

    def is_filled(self):
        """
        Returns whether this order has been filled.

        Returns
        -------
        bool
            True if the order has been filled, False otherwise.
        """
        if self.position_filled:
            return True
        st = self.status
        if type(st) is self.OrderStatus:
            return st._value_ in self._FILLED_STATUS_STRINGS
        return st.lower() in self._FILLED_STATUS_STRINGS

    def equivalent_status(self, status) -> bool:
        """Returns if the status is equivalent to the order status."""
        status = status.status if isinstance(status, Order) else status

        if not status:
            return False
        elif self.status.lower() in [status.lower(), STATUS_ALIAS_MAP.get(status.lower(), "")]:
            return True
        # Treat active "acknowledged" statuses as equivalent across brokers.
        # WHY: Some brokers (notably Tradier) can report an active order as "submitted" for extended
        # periods or flip between "open" and "submitted". Treating these as distinct can cause polling
        # streams to emit repeated NEW events in long-running workers.
        elif {self.status.lower(), status.lower()}.issubset({"open", "new", "submitted"}):
            return True
        else:
            return False

    @classmethod
    def is_equivalent_status(cls, status1, status2) -> bool:
        """Returns if the 2 statuses passed are equivalent."""

        if not status1 or not status2:
            return False
        elif status1.lower() == status2.lower():  # Direct match check
            return True
        elif status1.lower() in STATUS_ALIAS_MAP.get(status2.lower(), []):
            return True
        elif status2.lower() in STATUS_ALIAS_MAP.get(status1.lower(), []):
            # Bidirectional alias check
            return True
        elif {status1.lower(), status2.lower()}.issubset({"open", "new", "submitted"}):
            return True
        else:
            return False

    def set_error(self, error):
        self.status = "error"
        self._error = error
        self.error_message = str(error)
        self._closed_event.set()

    def was_transmitted(self):
        return self._transmitted

    def update_raw(self, raw):
        if raw is not None:
            self._transmitted = True
            self._raw = raw

    def to_position(self, quantity):
        # Safety check for invalid orders
        if self.asset is None:
            logger.error(f"Cannot create position from order {self.identifier} - asset is None")
            return None

        position_qty = Decimal(str(quantity)) if isinstance(quantity, float) else Decimal(quantity)
        if self.is_sell_order():
            position_qty = -position_qty

        pos_asset = self.asset
        raw_type = str(getattr(pos_asset, "asset_type", "") or "").strip().lower()
        if "." in raw_type:
            raw_type = raw_type.split(".")[-1]
        if raw_type in {"future", "cont_future"}:
            try:
                import copy as _copy

                pos_asset = _copy.copy(pos_asset)
            except Exception:
                pass

        position = entities.Position(
            self.strategy,
            pos_asset,
            position_qty,
            orders=[self],
            avg_fill_price=self.avg_fill_price,
            position_side=self.position_side,
            position_id=self.position_id,
        )
        if getattr(self, "quote", None) is not None:
            position.quote = self.quote
        if getattr(self, "exchange", None) is not None:
            position.exchange = self.exchange
        return position

    def get_increment(self):
        increment = self.quantity
        if self.side == SELL:
            if not self.is_option():
                increment = -increment
        if self.side == BUY:
            if self.is_option():
                increment = -increment
        return float(increment)

    def is_option(self):
        """Return true if this order is an option."""
        return True if "option" == self.asset.asset_type else False

    # ======Setting the events methods===========

    def set_new(self):
        self._new_event.set()

    def set_canceled(self):
        self._canceled_event.set()
        self._closed_event.set()

    def set_partially_filled(self):
        self._partial_filled_event.set()

    def set_filled(self):
        self._filled_event.set()
        self._closed_event.set()

    # =========Waiting methods==================

    def wait_to_be_registered(self):
        logger.info("Waiting for order %r to be registered" % self)
        self._new_event.wait()
        logger.info("Order %r registered" % self)

    def wait_to_be_closed(self):
        logger.info("Waiting for broker to execute order %r" % self)
        self._closed_event.wait()
        logger.info("Order %r executed by broker" % self)

    # ========= Serialization methods ===========

    def to_minimal_dict(self) -> dict:
        """
        Return a minimal dictionary representation of the order for progress logging.

        This creates a lightweight representation suitable for real-time progress updates,
        containing only the essential fields needed to display the order.

        Returns
        -------
        dict
            A minimal dictionary with keys:
            - asset: Minimal asset dict (from asset.to_minimal_dict())
            - side: Order side (buy, sell, etc.)
            - qty: Order quantity
            - type: Order type (market, limit, stop, etc.)
            - status: Order status (new, filled, canceled, etc.)
            - limit: Limit price (only if set)
            - stop: Stop price (only if set)

        Example
        -------
        >>> order = Order(strategy="MyStrategy", asset=Asset("AAPL"), quantity=100,
        ...               side="buy", order_type="limit", limit_price=150.00)
        >>> order.to_minimal_dict()
        {'asset': {'symbol': 'AAPL', 'type': 'stock'}, 'side': 'buy', 'qty': 100,
         'type': 'limit', 'status': 'new', 'limit': 150.0}
        """
        result = {
            "asset": self.asset.to_minimal_dict() if self.asset and hasattr(self.asset, 'to_minimal_dict') else None,
            "side": str(self.side) if self.side else None,
            "qty": float(self.quantity) if self.quantity else 0,
            "type": str(self.order_type) if self.order_type else "market",
            "status": str(self.status) if self.status else "unprocessed",
        }

        # Only include prices if they're set
        if self.position_side is not None:
            result["position_side"] = self.position_side
        if self.position_id is not None:
            result["position_id"] = self.position_id
        if self.limit_price is not None:
            result["limit"] = float(self.limit_price)
        if self.stop_price is not None:
            result["stop"] = float(self.stop_price)
        if self.smart_limit is not None:
            result["smart_limit"] = self.smart_limit.to_dict()

        if isinstance(getattr(self, "decision_journal", None), dict):
            result["decision_journal"] = dict(self.decision_journal)
        if isinstance(getattr(self, "trade_decision_journal", None), dict):
            result["trade_decision_journal"] = dict(self.trade_decision_journal)

        return result

    def to_dict(self):
        # Linked orders (bracket/OCO siblings via `dependent_order`, or any other
        # order reference) are written as identifiers. Nesting their full dicts
        # recursed forever on mutually linked stop/target orders. `child_orders`
        # stays nested; an order already being serialized higher up the tree is
        # also written as its identifier, so any order graph is finite.
        active = _SERIALIZING_ORDERS.get()
        if id(self) in active:
            return self._identifier_text()
        token = _SERIALIZING_ORDERS.set(active | {id(self)})
        try:
            return self._to_dict_body()
        finally:
            _SERIALIZING_ORDERS.reset(token)

    def _identifier_text(self):
        return str(self._identifier) if isinstance(self._identifier, UUID) else self._identifier

    def _to_dict_body(self):
        # Initialize an empty dictionary for serializable attributes
        order_dict = {}

        # List of non-serializable keys (thread locks, events, internal data, etc.)
        # EXPANDED to exclude problematic fields that cause DynamoDB 400KB errors
        non_serializable_keys = [
            "_new_event", "_canceled_event", "_partial_filled_event", "_filled_event", "_closed_event",
            "_bars",        # Historical bar data (can be 1.8MB+)
            "_raw",         # Raw broker response (can be 22KB+)
            "_transmitted", # Internal state
            "_error",       # Internal error tracking
            "_broker",      # Broker reference
            "transactions", # Can be large transaction history
        ]

        # Iterate through all attributes in the object's __dict__
        for key, value in self.__dict__.items():
            # Skip known non-serializable attributes by name
            if key in non_serializable_keys:
                continue

            # Skip ALL fields starting with underscore (Python internals)
            if key.startswith('_'):
                continue

            # Convert datetime objects to ISO format for JSON serialization
            if isinstance(value, UUID):
                order_dict[key] = str(value)
            elif isinstance(value, datetime.datetime):
                order_dict[key] = value.isoformat()

            # If it is a Decimal object, convert it to a float
            elif isinstance(value, Decimal):
                order_dict[key] = float(value)

            # A reference to another order (e.g. dependent_order) is its identifier.
            elif isinstance(value, Order):
                order_dict[key] = value._identifier_text()

            # Recursively handle objects that have their own to_dict method (like asset, quote, etc.)
            elif hasattr(value, "to_dict"):
                order_dict[key] = value.to_dict()

            # Handle lists of objects, ensuring to call to_dict on each if applicable
            elif isinstance(value, list):
                order_dict[key] = [item.to_dict() if hasattr(item, "to_dict") else item for item in value]

            # Add serializable attributes directly
            else:
                order_dict[key] = value

        # Add essential properties that might be stored with underscores
        #
        # WHY THIS MATTERS:
        # to_dict() above iterates self.__dict__ and skips any attribute whose
        # name starts with an underscore. But several of our most important
        # fields use the `self._foo` backing-store + `@property foo` pattern
        # (identifier, avg_fill_price, status, quantity). Without these explicit
        # emissions, those fields would be silently dropped when serializing
        # Orders — which is exactly what happened historically with the
        # BotSpot order-history endpoint (timestamp/price/order_id nulls).
        order_dict['quantity'] = float(self.quantity) if isinstance(self.quantity, Decimal) else self.quantity
        order_dict['status'] = self.status
        # `identifier` is the canonical order ID that downstream consumers
        # (strategy listener, UI, broker adapters) rely on for dedup and display.
        order_dict['identifier'] = str(self._identifier) if isinstance(self._identifier, UUID) else self._identifier
        # `avg_fill_price` is the weighted fill price for filled/partially-filled
        # orders — the single most important field for P&L and trade review.
        order_dict['avg_fill_price'] = (
            float(self._avg_fill_price) if self._avg_fill_price is not None else None
        )

        return order_dict

    @classmethod
    def from_dict(cls, order_dict):
        # Extract the core essential arguments to pass to __init__
        asset_data = order_dict.get('asset')
        asset_obj = None
        if asset_data and isinstance(asset_data, dict):
            # Assuming Asset has its own from_dict method
            asset_obj = entities.Asset.from_dict(asset_data)
        quote_data = order_dict.get('quote')
        quote_obj = entities.Asset.from_dict(quote_data) if isinstance(quote_data, dict) else quote_data

        # Extract essential arguments, using None if the values are missing
        strategy = order_dict.get('strategy', None)
        side = order_dict.get('side', None)  # Default to None if side is missing
        quantity = order_dict.get('quantity', None)

        # Create the initial object using the essential arguments
        obj = cls(
            strategy=strategy,
            side=side,
            asset=asset_obj,  # Pass the constructed asset object
            quote=quote_obj,
            quantity=quantity
        )

        # List of non-serializable keys (thread locks, events, etc.)
        non_serializable_keys = [
            "_new_event", "_canceled_event", "_partial_filled_event", "_filled_event", "_closed_event"
        ]

        # Handle additional fields directly after the instance is created
        for key, value in order_dict.items():
            if key not in ['strategy', 'side', 'asset', 'quote', 'quantity'] and key not in non_serializable_keys:

                # Convert datetime strings back to datetime objects
                if isinstance(value, str) and "T" in value:
                    try:
                        setattr(obj, key, datetime.datetime.fromisoformat(value))
                    except ValueError:
                        setattr(obj, key, value)

                elif key == "smart_limit":
                    setattr(obj, key, _smart_limit_config_class().from_dict(value))

                # Recursively convert nested objects using from_dict (for objects like quote)
                elif isinstance(value, dict) and hasattr(cls, key) and hasattr(getattr(cls, key), 'from_dict'):
                    nested_class = getattr(cls, key)
                    setattr(obj, key, nested_class.from_dict(value))

                # Handle list of orders (child_orders)
                elif isinstance(value, list) and key == 'child_orders':
                    child_orders = [cls.from_dict(item) for item in value]  # Recursively create Order objects
                    setattr(obj, key, child_orders)

                # Set simple values directly
                else:
                    setattr(obj, key, value)

        cls._relink_dependent_orders([obj, *(obj.child_orders or [])])
        return obj

    @staticmethod
    def _relink_dependent_orders(orders):
        """Point ``dependent_order`` identifiers back at the order objects.

        ``to_dict`` writes linked orders (bracket/OCO stop and target) by
        identifier. After restoring a set of orders, this rebuilds the links
        among them. Identifiers with no restored order stay as they are."""
        orders = [order for order in orders if isinstance(order, Order)]
        by_id = {str(order.identifier): order for order in orders if order.identifier is not None}
        for order in orders:
            linked = getattr(order, "dependent_order", None)
            if linked is not None and not isinstance(linked, Order) and str(linked) in by_id:
                order.dependent_order = by_id[str(linked)]
