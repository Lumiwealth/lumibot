"""
ProjectX Broker Implementation for Lumibot

Provides futures trading functionality through ProjectX broker integration.
Supports multiple underlying brokers (TSX, TOPONE, etc.) via ProjectX gateway.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager

from lumibot._lazy_imports import LazyLogger, LazyModule, LazyPytzTimezoneRef, lazy_class
from lumibot.brokers.broker import Broker
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED  # noqa: F401
# PollingStream usage was removed to align with centralized lifecycle in core Broker

# Import moved to avoid circular dependency
# from lumibot.credentials import PROJECTX_CONFIG

logger = LazyLogger(__name__)
TYPE_CHECKING = False
datetime = lazy_class("datetime", "datetime")
timedelta = lazy_class("datetime", "timedelta")
_DEFAULT_PYTZ = LazyPytzTimezoneRef("America/New_York")
Asset = lazy_class("lumibot.entities", "Asset")
DataSource = lazy_class("lumibot.data_sources", "DataSource")
Order = lazy_class("lumibot.entities", "Order")
Position = lazy_class("lumibot.entities", "Position")
ProjectXClient = None

if TYPE_CHECKING:
    from lumibot.data_sources import DataSource
    from lumibot.entities import Position


def _default_pytz():
    return _DEFAULT_PYTZ._load()


def __getattr__(name):
    if name == "LUMIBOT_DEFAULT_PYTZ":
        return _default_pytz()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _get_projectx_client_class():
    global ProjectXClient
    if ProjectXClient is None:
        from lumibot.tools.projectx_helpers import ProjectXClient
    return ProjectXClient


def _position_class():
    from lumibot.entities import Position

    return Position


def colored(*args, **kwargs):
    from termcolor import colored as _colored

    return _colored(*args, **kwargs)


class _LazyProjectXClient:
    def __init__(self, config, factory=None):
        self._config = config
        self._factory = factory
        self._client = None

    def _load(self):
        if self._client is None:
            factory = self._factory or _get_projectx_client_class()
            self._client = factory(self._config)
        return self._client

    def __getattr__(self, name):
        return getattr(self._load(), name)

    def __setattr__(self, name, value):
        if name in {"_config", "_factory", "_client"}:
            object.__setattr__(self, name, value)
            return
        setattr(self._load(), name, value)


def create_bracket_meta(*args, **kwargs):
    from lumibot.tools.projectx_helpers import create_bracket_meta as _create_bracket_meta

    return _create_bracket_meta(*args, **kwargs)


def normalize_bracket_entry_tag(*args, **kwargs):
    from lumibot.tools.projectx_helpers import normalize_bracket_entry_tag as _normalize_bracket_entry_tag

    return _normalize_bracket_entry_tag(*args, **kwargs)


def build_unique_order_tag(*args, **kwargs):
    from lumibot.tools.projectx_helpers import build_unique_order_tag as _build_unique_order_tag

    return _build_unique_order_tag(*args, **kwargs)


def select_effective_prices(*args, **kwargs):
    from lumibot.tools.projectx_helpers import select_effective_prices as _select_effective_prices

    return _select_effective_prices(*args, **kwargs)


def bracket_child_tag(*args, **kwargs):
    from lumibot.tools.projectx_helpers import bracket_child_tag as _bracket_child_tag

    return _bracket_child_tag(*args, **kwargs)


def parse_bracket_tag(*args, **kwargs):
    from lumibot.tools.projectx_helpers import parse_bracket_tag as _parse_bracket_tag

    return _parse_bracket_tag(*args, **kwargs)


def derive_base_tag(*args, **kwargs):
    from lumibot.tools.projectx_helpers import derive_base_tag as _derive_base_tag

    return _derive_base_tag(*args, **kwargs)


def early_store_bracket_meta(*args, **kwargs):
    from lumibot.tools.projectx_helpers import early_store_bracket_meta as _early_store_bracket_meta

    return _early_store_bracket_meta(*args, **kwargs)


def restore_bracket_meta_if_needed(*args, **kwargs):
    from lumibot.tools.projectx_helpers import restore_bracket_meta_if_needed as _restore_bracket_meta_if_needed

    return _restore_bracket_meta_if_needed(*args, **kwargs)


def should_spawn_bracket_children(*args, **kwargs):
    from lumibot.tools.projectx_helpers import should_spawn_bracket_children as _should_spawn_bracket_children

    return _should_spawn_bracket_children(*args, **kwargs)


def build_bracket_child_spec(*args, **kwargs):
    from lumibot.tools.projectx_helpers import build_bracket_child_spec as _build_bracket_child_spec

    return _build_bracket_child_spec(*args, **kwargs)


class ProjectX(Broker):
    """
    ProjectX broker implementation for futures trading.
    
    Supports multiple underlying brokers through ProjectX gateway.
    Base URLs are provided automatically for all supported firms.
    
    Required Configuration:
    - PROJECTX_{FIRM}_API_KEY: API key for the broker
    - PROJECTX_{FIRM}_USERNAME: Username for the broker  
    - PROJECTX_{FIRM}_PREFERRED_ACCOUNT_NAME: Account name for trading
    
    Optional Configuration:
    - PROJECTX_FIRM: Explicitly specify firm (auto-detected if not set)
    - PROJECTX_{FIRM}_BASE_URL: Override default API URL
    - PROJECTX_{FIRM}_STREAMING_BASE_URL: Override default streaming URL
    
    Supported firms: topstepx, topone, tickticktrader, alphaticks,
    aquafutures, blueguardianfutures, blusky, bulenox, e8x, fundingfutures,
    thefuturesdesk, futureselite, fxifyfutures, goatfundedfutures, holaprime,
    nexgen, tx3funding, demo, daytraders
    """

    # Brackets are simulated: LumiBot places the stop and target after the entry
    # fills and cancels the other when one fills. Both exits rest at the broker
    # once placed, but placing them and cancelling the sibling need the strategy
    # to be running (a restart catches up on the next sync).
    ORDER_SUPPORT = {
        "market": ORDER_NATIVE, "limit": ORDER_NATIVE, "stop": ORDER_NATIVE,
        "stop_limit": (ORDER_UNSUPPORTED, "Stop-limit orders are not supported by ProjectX in LumiBot. Use a stop "
                       "order instead."),
        "trailing_stop": (ORDER_UNSUPPORTED, "Trailing stop orders are not supported by ProjectX in LumiBot yet. "
                          "Use a stop order instead."),
        "bracket": (ORDER_SIMULATED, "LumiBot simulates ProjectX brackets: it places the stop and target after the "
                    "entry fills and cancels the other when one fills. The exits rest at ProjectX once placed, but "
                    "placing them and cancelling the sibling only happen while the strategy is running."),
        "oto": (ORDER_UNSUPPORTED, "OTO orders are not supported by ProjectX in LumiBot. Use a bracket order or "
                "submit the exit after the entry fills."),
        "oco": (ORDER_UNSUPPORTED, "OCO orders are not supported by ProjectX in LumiBot. Submit the stop and target "
                "as separate orders."),
        "trailing_leg": ORDER_UNSUPPORTED,
        "stop_limit_leg": (ORDER_UNSUPPORTED, "Stop-limit exits are not supported by ProjectX in LumiBot; the "
                           "bracket stop is a plain stop order. Use secondary_stop_price only."),
    }


    # Order type mappings (ProjectX values - CORRECTED from real Project X library)
    ORDER_TYPE_MAPPING = {
        "limit": 1,       # Limit order
        "market": 2,      # Market order
        "stop": 4,        # Stop order
        "trail": 5,       # Trailing stop order
        "join_bid": 6,    # Join bid order
        "join_ask": 7,    # Join ask order
    }

    # Order side mappings (ProjectX values - CORRECTED from real Project X library)
    ORDER_SIDE_MAPPING = {
        "buy": 0,   # Buy/Long
        "sell": 1,  # Sell/Short
    }

    # ProjectX order status to Lumibot status mapping (FIXED based on actual ProjectX API documentation)
    # Source: ProjectX API docs show OrderStatus enum: Open=1, Filled=2, Cancelled=3, Expired=4, Rejected=5, Pending=6
    ORDER_STATUS_MAPPING = {
        1: "open",             # Open (active order on exchange)
        2: "filled",           # Filled (completely executed)
        3: "cancelled",        # Cancelled
        4: "expired",          # Expired (mapped to canceled in adapter conversion)
        5: "rejected",         # Rejected (will be aliased to "error")
        6: "new",              # Pending (new order, not yet on exchange)
        # Extended statuses that may exist in some ProjectX implementations:
        7: "partially_filled", # Partially filled (if supported)
        8: "replaced",         # Order replaced/modified
        9: "pending_cancel",   # Cancel request pending
        10: "pending_replace", # Replace request pending
        11: "suspended",       # Order suspended
        12: "triggered",       # Stop/conditional order triggered
    }

    POSITION_TYPE_MAPPING = {
        1: "long",
        2: "short",
    }

    def __init__(self, config: dict = None, data_source: DataSource = None,
                 connect_stream: bool = True, max_workers: int = 20, firm: str = None):
        """
        Initialize ProjectX broker.
        
        Args:
            config: Configuration dictionary (optional, auto-detected from environment)
            data_source: Data source for market data
            connect_stream: Whether to connect to streaming data
            max_workers: Maximum worker threads for async operations
            firm: Specific firm to use (auto-detected if not provided)
        """
        # Use environment config if not provided
        if config is None:
            from lumibot.credentials import get_projectx_config
            config = get_projectx_config(firm)

        # Validate required configuration
        required_fields = ["api_key", "username", "base_url"]
        missing_fields = [field for field in required_fields if not config.get(field)]
        if missing_fields:
            firm_name = config.get("firm", "unknown")
            raise ValueError(
                f"Missing required ProjectX configuration for {firm_name}: {', '.join(missing_fields)}. "
                f"Please set: PROJECTX_{firm_name}_API_KEY, PROJECTX_{firm_name}_USERNAME. "
                f"Base URL should be provided automatically for supported firms."
            )

        # Warning if no preferred account name is set
        if not config.get("preferred_account_name"):
            firm_name = config.get("firm", "unknown")
            self.logger = LazyLogger(f"ProjectXBroker_{firm_name}")
            self.logger.warning(
                f"No preferred account name set for {firm_name}. "
                f"Consider setting PROJECTX_{firm_name}_PREFERRED_ACCOUNT_NAME for better account selection."
            )

        self.config = config
        self.firm = config.get("firm")

        # The default broker and its market-data source share authentication and hubs.
        from lumibot.data_sources.projectx_data import ProjectXData
        if data_source is None:
            data_source = ProjectXData(config)
            self.client = _LazyProjectXClient(config, ProjectXClient)
            data_source.client = self.client
        elif (isinstance(ProjectXData, type) and isinstance(data_source, ProjectXData)
              and getattr(data_source, "config", None) == config):
            self.client = data_source.client
        else:
            self.client = _LazyProjectXClient(config, ProjectXClient)

        # Account management
        self.account_id = None
        self.account_info = {}

        # Streaming connection
        self.connect_stream = connect_stream
        self.streaming_client = None

        # Order/position caches
        self._positions_cache = {}  # Store positions
        # Bracket tracking maps (synthetic implementation)
        self._bracket_parent_by_child_id = {}
        self._bracket_meta = {}  # parent_id -> meta dict (persistent across conversions)
        # Asset cache for contract ID lookups
        self._asset_cache = {}
        self._contract_cache = {}

        # Lock to serialize order-update event dispatch and prevent race conditions
        # when "fill" and "new" websocket events arrive concurrently for the same order
        # (e.g. instantly-filling market orders). Use RLock so bracket-spawn callbacks
        # that re-enter dispatch don't deadlock.
        self._order_update_lock = threading.RLock()
        self._execution_reports = {}

        # Orders configuration
        self.order_lookback_days = 30  # Look back period for fetching historical orders
        # One-order reads (set_order_read_markets): None means the normal 30-day read.
        self._order_read_markets = None
        self._order_read_floor = None
        self._closed_order_read_days = None

        # Thread management
        self.max_workers = max_workers

        # Setup logging
        self.logger = LazyLogger(f"ProjectXBroker_{self.firm}")

        # Initialize parent class
        super().__init__(
            name=f"ProjectX_{self.firm}",
            data_source=data_source,
            connect_stream=connect_stream,
            max_workers=max_workers
        )

        self.logger.debug(f"ProjectX broker initialized for {self.firm}")
        self.logger.debug(f"Data source: {data_source.__class__.__name__ if data_source else 'None'}")
        self.logger.debug(f"Streaming enabled: {connect_stream}")

        # Check if we should auto-connect
        if not self.account_id:
            self.logger.debug("Account ID not set, will connect when needed")

    def _order_checkpoint_account_identity(self):
        """Stable account binding for ProjectX order checkpoints across restarts."""
        account_id = getattr(self, "account_id", None)
        if not account_id:
            account_id = getattr(self, "_checkpoint_resolved_account_id", None)
        if not account_id:
            client = getattr(self, "client", None)
            getter = getattr(client, "get_preferred_account_id", None)
            if callable(getter):
                try:
                    account_id = getter()
                except Exception as exc:
                    self.logger.debug(
                        "ProjectX account identity unavailable for order checkpoint: %s",
                        type(exc).__name__,
                    )
                    return None
                if account_id:
                    self._checkpoint_resolved_account_id = account_id
        if not account_id:
            return None
        raw_firm = getattr(self, "firm", None) or (getattr(self, "config", None) or {}).get("firm") or "projectx"
        firm = str(raw_firm).strip().lower() or "projectx"
        return {
            "firm": firm,
            "account_id": str(account_id).strip(),
        }

    # (dedupe set will be lazily created in _on_new_order override)

    def connect(self):
        """Connect to ProjectX broker and set up account."""
        try:
            self.logger.debug(f"Connecting to ProjectX broker: {self.firm}")

            # Get account information
            self.logger.debug("Getting preferred account ID")
            self.account_id = self.client.get_preferred_account_id()

            if not self.account_id:
                self.logger.error("❌ No suitable account found")
                raise Exception("No suitable account found")

            self.logger.info(f"✅ Connected with account ID: {self.account_id}")

            # Set up streaming if enabled
            if self.connect_stream:
                self.logger.debug("Setting up streaming connection")
                if not self._setup_streaming():
                    return False

            # No adapter-level sync; rely on core Broker's first-iteration handling

            self.logger.debug("ProjectX broker connection complete")
            return True

        except Exception as e:
            # Keep the real reason (for example "HTTP 429 Too Many Requests") so
            # callers can tell the customer why, instead of only "no account ID".
            self.last_connect_error = str(e)
            self.logger.error(f"❌ Failed to connect to ProjectX: {e}")
            return False

    def _connect_failure_message(self, purpose: str) -> str:
        message = f"Failed to auto-connect for {purpose} - no account ID available"
        reason = getattr(self, "last_connect_error", None)
        return f"{message} ({reason})" if reason else message

    def _setup_streaming(self):
        """Set up streaming data connection."""
        try:
            self.logger.debug(f"Setting up streaming for account ID: {self.account_id}")
            self.streaming_client = self.client.get_streaming_client(self.account_id)

            # Set up event handlers
            self.streaming_client.on_order_update = self._handle_order_update
            self.streaming_client.on_position_update = self._handle_position_update
            self.streaming_client.on_trade_update = self._handle_trade_update
            self.streaming_client.on_account_update = self._handle_account_update

            # Start streaming connection
            if (self.streaming_client.start_user_hub()
                    and self.streaming_client.subscribe_all(self.account_id)):
                self.logger.debug(f"Subscribed to all streams for account {self.account_id}")
                # KEY FIX: Complete stream handshake for Lumibot integration
                self._stream_established()
                return True
            else:
                self.logger.warning("Failed to establish streaming connection")

        except Exception as e:
            self.logger.error(f"Failed to setup streaming: {e}")
        return False

    def disconnect(self):
        """Disconnect from ProjectX broker."""
        try:
            if self.streaming_client:
                self.streaming_client.stop()
            self.logger.info("Disconnected from ProjectX broker")
        except Exception as e:
            self.logger.error(f"Error disconnecting: {e}")

    # --- Logging dedupe override ---
    @classmethod
    def strategy_tag_matches(cls, tag, strategy_name):
        if super().strategy_tag_matches(tag, strategy_name):
            return True
        if str(tag or '').startswith('BG') and ':' in str(tag) and parse_bracket_tag(str(tag)) is None:
            return False
        base = derive_base_tag(str(tag or ''))
        if len(base) == 54 and all(c in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-' for c in base):
            from lumibot.tools.projectx_helpers import projectx_owner_identity, projectx_strategy_identity
            if base[:32] == projectx_strategy_identity(strategy_name):
                return True
            # A launcher-bound owner (stable per running bot) keeps ownership
            # when the strategy's display name changes between code revisions.
            owner = getattr(cls, "order_ownership_id", None)
            return owner not in (None, "") and base[:32] == projectx_owner_identity(owner)
        name, separator, suffix = base.rpartition('-')
        if not separator:
            return False
        if len(suffix) == 32 and all(c in '0123456789abcdef' for c in suffix):
            return super().strategy_tag_matches(name, strategy_name)
        # Older tags retained up to eight upper-case characters. Only exact
        # complete names are identifiable; a truncated shared prefix is ambiguous.
        return (len(suffix) == 10 and suffix.isdigit() and len(str(strategy_name)) <= 8
                and name == str(strategy_name).upper())

    def _reconcile_protective_fill(self, order, terminal):
        order.filled_quantity = sum(float(tx.quantity) for tx in order.transactions)
        if self._is_bracket_parent(order):
            self._maybe_spawn_bracket_children(order)
        elif self._is_bracket_child(order):
            parent_id = self._bracket_parent_by_child_id.get(order.identifier)
            parent = self.get_tracked_order(parent_id) if parent_id else None
            if parent is not None:
                self._maybe_spawn_bracket_children(parent)

    def _process_partially_filled_order(self, order, price, quantity):
        with self._lock:
            # A first authoritative receipt can be partial without any NEW
            # acknowledgement. Transition our retained SUBMITTED entry once.
            self._unprocessed_orders.remove(order.identifier, key='identifier')
            return super()._process_partially_filled_order(order, price, quantity)

    def _on_filled_order(self, position, order, price, quantity, multiplier):
        self._reconcile_protective_fill(order, terminal=True)
        super()._on_filled_order(position, order, price, quantity, multiplier)

    def _on_partially_filled_order(self, position, order, price, quantity, multiplier):
        self._reconcile_protective_fill(order, terminal=False)
        super()._on_partially_filled_order(position, order, price, quantity, multiplier)

    def _on_canceled_order(self, order):
        super()._on_canceled_order(order)
        parent_id = self._bracket_parent_by_child_id.get(order.identifier)
        parent = self.get_tracked_order(parent_id) if parent_id else None
        if parent is not None:
            self._maybe_spawn_bracket_children(parent)

    def _on_new_order(self, order):  # override to suppress duplicates
        if not hasattr(self, '_creation_log_ids'):
            self._creation_log_ids = set()
        oid = str(getattr(order, 'identifier', None) or getattr(order, 'id', None) or id(order))
        if oid not in self._creation_log_ids:
            self._creation_log_ids.add(oid)
            # replicate original log format
            self.logger.info(colored(f"New order was created: {order}", color="green"))
        else:
            # silent or debug-level suppression; keep a trace
            self.logger.debug(f"[dedupe] suppressed duplicate creation log for order {oid}")
            return
        # Continue normal event dispatch via base behavior (manual copy since not calling super())
        payload = dict(order=order)
        subscriber = self._get_subscriber(order.strategy)
        if subscriber:
            subscriber.add_event(subscriber.NEW_ORDER, payload)

    # ========== Required Broker Methods ==========

    def _record_bracket_cancel_intent(self, order):
        parent_id = self._bracket_parent_by_child_id.get(order.identifier)
        parent = self.get_tracked_order(parent_id) if parent_id else None
        meta = getattr(parent, '_synthetic_bracket', None) if parent else None
        if meta:
            for children in meta.get('generations', {0: meta['children']}).values():
                for kind, identifier in children.items():
                    if identifier == order.identifier:
                        meta.setdefault('disabled_kinds', set()).add(kind)
        return meta

    def cancel_orders(self, orders):
        orders = list(orders)
        # Record the complete batch before any acknowledgement can re-enter
        # reconciliation from a worker in the base cancel implementation.
        for order in orders:
            self._record_bracket_cancel_intent(order)
        return super().cancel_orders(orders)

    def cancel_order(self, order: Order) -> bool:
        """Cancel the requested order without silently re-arming that exit kind."""
        meta = self._record_bracket_cancel_intent(order)
        accepted = self._cancel_order_request(order)
        if accepted and meta:
            meta.setdefault('cancel_requests', set()).add(order.identifier)
        return accepted

    def _cancel_order_request(self, order: Order) -> bool:
        """Send an exact-ID cancel; synthetic rollover does not change user intent."""
        if getattr(order, '_projectx_submission_state', None) == 'unknown':
            order.error = 'Submission identity unresolved; reconcile its exact tag before changing it'
            return False
        try:
            if not order.identifier:
                self.logger.error("Cannot cancel order without ID")
                return False

            response = self.client.order_cancel(self.account_id, int(order.identifier))
            success = False
            if isinstance(response, dict):
                success = response.get("success") is True
            elif isinstance(response, bool):
                success = response

            if success:
                # Update order status
                # order.status = "cancelled"
                # Downgrade adapter-level logs; centralized system handles lifecycle
                self.logger.debug(f"Order {order.identifier} cancelled successfully")
                return True
            else:
                error_msg = None
                if isinstance(response, dict):
                    error_msg = response.get("error") or response.get("errorMessage")
                if not error_msg:
                    error_msg = "Unknown cancel failure"
                self.logger.error(f"Failed to cancel order {order.identifier}: {error_msg}")
                return False

        except Exception as e:
            self.logger.error(f"Error cancelling order {order.identifier}: {e}")
            return False

    def _modify_order(self, order: Order, limit_price: float = None,
                     stop_price: float = None, quantity: int | float | Decimal | None = None) -> bool:
        """Modify an existing order (limit_price, stop_price, and/or contract quantity)."""
        if getattr(order, '_projectx_submission_state', None) == 'unknown':
            order.error = 'Submission identity unresolved; reconcile its exact tag before changing it'
            return False

        target_qty_dec = None
        if quantity is not None:
            from decimal import Decimal

            target_qty_dec = Decimal(str(quantity))
            if not target_qty_dec.is_finite() or target_qty_dec <= 0:
                raise ValueError("Order quantity must be positive")
            if target_qty_dec != target_qty_dec.to_integral_value():
                raise ValueError("ProjectX futures order quantity must be a positive whole number of contracts")
            target_size = int(target_qty_dec)
        else:
            target_size = int(order.quantity)

        try:
            if not order.identifier:
                self.logger.error("Cannot modify order without ID")
                return False

            # Get contract tick size for price rounding; optional market-data lookup
            # must never block amending a working order whose venue ID is already known.
            contract_id = None
            try:
                contract_id = self.data_source._get_contract_id_from_asset(order.asset)
            except Exception as lookup_err:
                self.logger.warning(
                    f"Skipping tick-size rounding for order {order.identifier} modification: {lookup_err}"
                )
            if contract_id:
                tick_size = self.client.get_contract_tick_size(contract_id)

                # Round prices to tick size and handle Decimal case that can't be serialized
                if limit_price is not None:
                    limit_price = self.client.round_to_tick_size(float(limit_price), tick_size)
                if stop_price is not None:
                    stop_price = self.client.round_to_tick_size(float(stop_price), tick_size)

            response = self.client.order_modify(
                account_id=self.account_id,
                order_id=int(order.identifier),
                size=target_size,
                limit_price=limit_price,
                stop_price=stop_price
            )

            if response and response.get("success"):
                # Update order prices and quantity
                if target_qty_dec is not None:
                    order.quantity = target_qty_dec
                if limit_price is not None:
                    order.limit_price = limit_price
                if stop_price is not None:
                    order.stop_price = stop_price

                # Adapter should not emit high-level lifecycle logs
                self.logger.debug(f"Order {order.identifier} modified successfully")
                return True
            else:
                error_msg = response.get("errorMessage", "Unknown error") if response else "No response"
                self.logger.error(f"Failed to modify order {order.identifier}: {error_msg}")
                return False

        except ValueError:
            raise
        except Exception as e:
            self.logger.error(f"Error modifying order {order.identifier}: {e}")
            return False

    def _submission_terms(self, order):
        """Immutable local intent, independent of mutable lifecycle observations."""
        return (self.account_id, order.strategy, order.asset.to_dict(), order.side, order.quantity,
                order.order_type, order.limit_price, order.stop_price, order.order_class,
                order.secondary_limit_price, order.secondary_stop_price, order.time_in_force, order.tag)

    def _existing_submission(self, order):
        for reserved_tag, candidate in getattr(self, '_local_submissions', {}).items():
            if (candidate is order or reserved_tag == order.tag
                    or getattr(candidate, '_projectx_local_id', None) == order.identifier
                    or candidate.identifier == order.identifier):
                if candidate._projectx_submission_terms != self._submission_terms(order):
                    raise ValueError('ProjectX submission identity reused with different immutable terms')
                return candidate
        return None

    @staticmethod
    def _set_submission_outcome(order, state):
        order._projectx_submission_state = state
        order.submission_outcome = {
            'broker_state_certainty': 'confirmed_submitted' if state == 'accepted' else
                                      'confirmed_rejected' if state == 'rejected' else 'unknown',
            'reconciliation_required': state == 'unknown',
        }

    def _bind_submission_identifier(self, order, identifier):
        """Rekey the locally owned object without replacing its provenance or fills."""
        with self._lock:
            identifier = str(identifier)
            previous = getattr(order, '_projectx_provider_id', None)
            if previous is None and self._submission_terms(order) != order._projectx_submission_terms:
                self._set_submission_outcome(order, 'unknown')
                raise ValueError('Local order terms changed while submission acknowledgement was pending')
            if previous is not None and previous != identifier:
                order.submission_outcome['reconciliation_required'] = True
                order.error = 'Conflicting provider identifiers for the same submission tag'
                raise ValueError(order.error)
            if previous is not None:
                return  # A repeated ACK cannot erase a later reconciliation conflict.
            other = self.get_tracked_order(identifier)
            if other is not None and other is not order:
                raise ValueError('Provider identifier already belongs to another tracked order')
            old_id = order.identifier
            order.identifier = identifier
            order._projectx_provider_id = identifier
            if order._projectx_submission_state == 'rejected' and order.status == 'error':
                # Exact venue identity can supersede an earlier unbound REST
                # rejection; it must not inherit that provisional closed state.
                order.status = 'submitted'
            self._set_submission_outcome(order, 'accepted')
            if getattr(order, '_is_bracket_parent', False):
                self._bracket_meta.pop(old_id, None)
                order._synthetic_bracket['parent_id'] = identifier
                self._bracket_meta[identifier] = order._synthetic_bracket
            self._clean_order_trackers(order)
            if order.status == 'submitted':
                self._new_orders.remove(identifier, key='identifier')
                self._unprocessed_orders.append(order)
                self._invalidate_order_caches()

    def _adopt_submission_receipt(self, row):
        """Only a complete exact-account/tag/terms receipt can resolve a local handoff."""
        tag = row.get('customTag')
        by_tag = getattr(self, '_local_submissions', {}).get(tag) if isinstance(tag, str) else None
        tracked = self.get_tracked_order(str(row.get('id')))
        by_id = (tracked if tracked is not None and
                 getattr(tracked, '_projectx_provider_id', None) == str(row.get('id')) else None)
        if by_tag is not None and by_id is not None and by_tag is not by_id:
            for candidate in (by_tag, by_id):
                candidate._projectx_reconciliation_receipt = dict(row)
                candidate.submission_outcome['reconciliation_required'] = True
                candidate.error = 'Submission tag and provider identifier refer to different local intents'
            raise ValueError(by_id.error)
        order = by_tag or by_id
        if order is None:
            return
        order._projectx_reconciliation_receipt = dict(row)
        if by_id is not None and tag is not None and tag != order._projectx_submission_terms[-1]:
            order.submission_outcome['reconciliation_required'] = True
            order.error = 'Bound provider identifier has a conflicting submission tag'
            raise ValueError(order.error)
        wire = order._projectx_submission_wire
        provider_id = getattr(order, '_projectx_provider_id', None)
        if (any(type(row.get(key)) is not int for key in ('accountId', 'side', 'type'))
                or row.get('accountId') != wire['account_id']
                or row.get('contractId') != wire['contract_id']
                or row.get('side') != wire['side'] or row.get('type') != wire['type']):
            order.error = 'Submission receipt immutable venue identity is incomplete or conflicting'
            order.submission_outcome['reconciliation_required'] = True
            raise ValueError(order.error)
        if provider_id is not None:
            if str(row.get('id')) != provider_id:
                order.submission_outcome['reconciliation_required'] = True
                raise ValueError('Conflicting provider identifiers for the same submission tag')
            # Already-bound orders may have subsequently been modified. Their
            # original size/price are not immutable provider lifecycle fields.
            return
        identifier = row.get('id')
        valid_id = (type(identifier) is int and identifier > 0) or (
            isinstance(identifier, str) and identifier.isascii() and identifier.isdecimal()
            and int(identifier) > 0)
        if (not valid_id or any(type(row.get(key)) is not int for key in ('size', 'status'))
                or row.get('size') != wire['size']
                or (wire['limit_price'] is not None and row.get('limitPrice') != wire['limit_price'])
                or (wire['stop_price'] is not None and row.get('stopPrice') != wire['stop_price'])
                or row.get('status') not in self.ORDER_STATUS_MAPPING
                or row.get('id') is None):
            order.error = 'Submission receipt identity or terms are incomplete or conflicting'
            order.submission_outcome['reconciliation_required'] = True
            raise ValueError(order.error)
        try:
            self._bind_submission_identifier(order, row['id'])
        except ValueError:
            order.update_raw(dict(row))
            raise
        if row['status'] == 5:
            self._set_submission_outcome(order, 'rejected')

    def _refresh_missing_active_order_from_broker(self, order_lumi, *args, **kwargs):
        # A missing receipt cannot terminalize a locally owned uncertain handoff.
        if getattr(order_lumi, '_projectx_submission_state', None) == 'unknown':
            return False
        return super()._refresh_missing_active_order_from_broker(order_lumi, *args, **kwargs)

    def _submit_order(self, order: Order) -> Order:
        """Submit a new order to the broker."""
        # Refuse what this adapter cannot place instead of dropping legs or prices.
        if self._refuse_unsupported_order(order):
            return order
        with self._order_update_lock:
            existing = self._existing_submission(order)
            if existing is not None:
                return existing
            if getattr(order, '_projectx_submission_preparing', False):
                return order
            if hasattr(order, 'submission_outcome'):
                outcome = order.submission_outcome
                if (not isinstance(outcome, dict)
                        or not isinstance(outcome.get('broker_state_certainty'), str)
                        or outcome.get('broker_state_certainty') not in {'confirmed_submitted', 'confirmed_rejected'}
                        or type(outcome.get('reconciliation_required', False)) is not bool
                        or outcome.get('reconciliation_required', False)):
                    raise ValueError('Prior submission requires reconciliation; no local identity reservation is available')
            build_unique_order_tag(order, owner_id=getattr(self, "order_ownership_id", None))
            if order.order_class == Order.OrderClass.BRACKET and not getattr(order, '_is_bracket_child', False):
                order.tag, _ = normalize_bracket_entry_tag(order.tag)
            existing = self._existing_submission(order)
            if existing is not None:
                return existing
            # One caller owns preparation; duplicates must not report rejection
            # while that owner can still hand the request to transport.
            order._projectx_submission_preparing = True
            self._set_submission_outcome(order, 'unknown')
            order._projectx_submission_state = 'not_submitted'
        response = None
        try:
            from decimal import Decimal
            size = Decimal(str(order.quantity))
            if not size.is_finite() or size <= 0 or size != size.to_integral_value():
                raise ValueError("ProjectX futures quantities must be positive whole contracts")
            # Get contract ID from asset
            contract_id = self.data_source._get_contract_id_from_asset(order.asset)
            if not contract_id:
                self._set_submission_outcome(order, 'rejected')
                order.status = "rejected"
                order.error = f"Could not find contract for {order.asset.symbol}"
                return order

            self._asset_cache[contract_id] = order.asset

            # Log order submission details
            self.logger.debug(f"Submitting order: {order.asset.symbol}, qty={order.quantity}, "
                            f"side={order.side}, type={order.order_type}")

            # Get contract tick size for price rounding
            tick_size = self.client.get_contract_tick_size(contract_id)

            # Map order type and side
            order_type = self.ORDER_TYPE_MAPPING.get(order.order_type.lower())
            if order_type is None:
                self._set_submission_outcome(order, 'rejected')
                order.status = "rejected"
                order.error = f"Unsupported order type: {order.order_type}"
                return order

            side_t = "buy" if order.is_buy_order() else "sell" if order.is_sell_order() else "unknown"
            order_side = self.ORDER_SIDE_MAPPING.get(side_t, None)
            if order_side is None:
                self._set_submission_outcome(order, 'rejected')
                order.status = "rejected"
                order.error = f"Unsupported order side: {order.side}"
                return order

            # Detect synthetic bracket parent (do NOT apply secondary prices to entry)
            is_bracket_parent = (
                order.order_class == Order.OrderClass.BRACKET
                and not getattr(order, '_is_bracket_child', False)
            )

            if is_bracket_parent:
                self.logger.debug(
                    f"[BRACKET DETECT] parent candidate id(temp)={getattr(order,'id',None)} tag={getattr(order,'tag',None)} "
                    f"order_class={getattr(order,'order_class',None)} sec_limit={getattr(order,'secondary_limit_price',None)} "
                    f"sec_stop={getattr(order,'secondary_stop_price',None)} limit={getattr(order,'limit_price',None)} stop={getattr(order,'stop_price',None)}"
                )
                # Capture intended TP/SL from secondary_* without sending them in parent
                tp_price = getattr(order, 'secondary_limit_price', None)
                sl_price = getattr(order, 'secondary_stop_price', None)
                # Use helper to build synthetic bracket metadata (pure, low-risk extraction)
                order._synthetic_bracket = create_bracket_meta(tp_price, sl_price)
                order._is_bracket_parent = True
                # Order(order_class=BRACKET) builds local exit placeholders. ProjectX
                # never sends them: it places its own exits after the entry fills.
                # Kept, they stay "unprocessed" forever, so a filled entry looks
                # active and order sync keeps looking up exits the venue never had.
                order.child_orders = []
                # Early store meta with a temporary key (will update key once broker id returned)
                # Early provisional meta store under temp key
                temp_key = getattr(order, 'id', None) or f"temp_{id(order)}"
                if not hasattr(self, '_bracket_meta'):
                    self._bracket_meta = {}
                early_store_bracket_meta(self._bracket_meta, temp_key, order._synthetic_bracket, self.logger)
                # Entry prices: only use primary limit/stop (rare) else None
                limit_price = self.client.round_to_tick_size(order.limit_price, tick_size) if getattr(order, 'limit_price', None) is not None else None
                stop_price = self.client.round_to_tick_size(order.stop_price, tick_size) if getattr(order, 'stop_price', None) is not None else None
            else:
                # Use extracted pure helper for non-bracket price selection
                limit_price, stop_price = select_effective_prices(order, self.client, tick_size)

            # Submit order
            # NOTE: ProjectXClient.order_place expects parameter name 'type', not 'order_type'
            # Passing 'order_type' caused: unexpected keyword argument 'order_type'
            # Ensure we supply a UNIQUE custom tag (ProjectX requires uniqueness per account)
            # Unique tag generation via helper (mirrors prior logic)
            previous_tag = getattr(order, 'tag', None)
            build_unique_order_tag(order, owner_id=getattr(self, "order_ownership_id", None))
            if previous_tag != getattr(order, 'tag', None):
                self.logger.debug(f"Auto-assigned order tag {order.tag}")

            # Apply bracket parent tag normalization AFTER tag generation
            if is_bracket_parent:
                # Normalize entry tag using helper (pure, preserves prior behavior)
                normalized_tag, base_tag = normalize_bracket_entry_tag(order.tag)
                if normalized_tag:
                    order.tag = normalized_tag
                if base_tag and hasattr(order, '_synthetic_bracket'):
                    order._synthetic_bracket['base_tag'] = base_tag

            from lumibot.tools.projectx_helpers import ProjectXOrderSubmissionError, projectx_order_placement_outcome
            with self._order_update_lock:
                existing = self._existing_submission(order)
                if existing is not None:
                    return existing
                order._projectx_submission_terms = self._submission_terms(order)
                order._projectx_local_id = order.identifier
                order._projectx_submission_wire = dict(account_id=self.account_id,
                    contract_id=contract_id, type=order_type, side=order_side, size=order.quantity,
                    limit_price=limit_price, stop_price=stop_price)
                if not hasattr(self, '_local_submissions'):
                    self._local_submissions = {}
                self._local_submissions[order.tag] = order
                self._set_submission_outcome(order, 'unknown')
                order.status = 'submitted'  # Sent is not an acknowledgement or NEW event.
                self._unprocessed_orders.append(order)
                self._invalidate_order_caches()
            try:
                response = self.client.order_place(
                    account_id=self.account_id,
                    contract_id=contract_id,
                    type=order_type,
                    side=order_side,
                    size=order.quantity,
                    limit_price=limit_price,
                    stop_price=stop_price,
                    custom_tag=order.tag
                )

            except ProjectXOrderSubmissionError as exc:
                response = exc.response
            outcome = projectx_order_placement_outcome(response)
            # Read response fields before locking lifecycle state. Even a
            # callback interleaving here must lose to an already-bound receipt.
            error_msg = str(response.get('errorMessage') or 'Provider rejected order') if outcome == 'rejected' else None
            with self._order_update_lock:
                order._projectx_submission_response = response
                if getattr(order, '_projectx_provider_id', None) is not None:
                    if outcome == 'accepted':
                        self._bind_submission_identifier(order, response['orderId'])
                    return order
                self._set_submission_outcome(order, outcome)
                order.update_raw(response if isinstance(response, dict) else {'response': response})
                if outcome == 'unknown':
                    order.error = 'Submission outcome unknown; reconcile this exact custom tag before any replacement'
                elif outcome == 'accepted':
                    self._bind_submission_identifier(order, response['orderId'])
                    if order.status == 'submitted':
                        self._process_trade_event(order, self.NEW_ORDER)
                else:
                    # Binding and this transition share the observation lock;
                    # a concurrent exact receipt cannot be overwritten here.
                    order.status = 'rejected'
                    order.error = ('max_position_exceeded' if 'maximum position exceeded' in error_msg.lower()
                                   else error_msg)
                    self._clean_order_trackers(order)
            if outcome == 'rejected':
                self.logger.error(f"Failed to submit order: {error_msg}")
            return order

        except Exception as e:
            message = str(e)
            with self._order_update_lock:
                if getattr(order, '_projectx_provider_id', None) is None:
                    if order._projectx_submission_state == 'not_submitted':
                        self._set_submission_outcome(order, 'rejected')
                    if order._projectx_submission_state == 'accepted':
                        self._set_submission_outcome(order, 'unknown')
                    order.status = 'submitted' if order._projectx_submission_state == 'unknown' else 'rejected'
                order.error = message
                if order._projectx_submission_state == 'unknown':
                    order.update_raw(response if isinstance(response, dict) else {
                        'submission_outcome': dict(order.submission_outcome), 'error': message})
            self.logger.error(f"Error submitting order: {message}")
            return order
        finally:
            with self._order_update_lock:
                order._projectx_submission_preparing = False

    def _get_balances_at_broker(self, quote_asset: Asset, strategy) -> tuple:
        """Get account balances from the broker.
        
        Returns:
            tuple: (cash_value, positions_value, total_liquidation_value)
            
        Raises:
            Exception: If unable to retrieve balance data (instead of returning misleading 0.0 values)
        """
        try:
            # Ensure we have an account_id
            if not self.account_id:
                self.logger.debug("Auto-connecting to get account ID")
                if not self.connect():
                    raise Exception(self._connect_failure_message("balance retrieval"))

            # Use cached account balance method
            balance_data = self.client.get_account_balance(self.account_id)

            # Extract balance information
            cash_balance = float(balance_data.get("cash", 0.0))
            equity = float(balance_data.get("equity", 0.0))

            # For futures, typically:
            # - cash = available cash
            # - equity = total account value (cash + unrealized PnL)
            # - positions_value = unrealized PnL
            positions_value = equity - cash_balance
            total_liquidation_value = equity

            self.logger.debug(f"Account balance - Cash: ${cash_balance:.2f}, Positions Value: ${positions_value:.2f}, Total: ${total_liquidation_value:.2f}")

            return (cash_balance, positions_value, total_liquidation_value)

        except Exception as e:
            self.logger.error(f"❌ Failed to retrieve account balance: {e}")
            # DO NOT return (0.0, 0.0, 0.0) as it's misleading - $0 is a valid account balance!
            # Instead, raise an exception to indicate the API failure
            raise Exception(f"Unable to retrieve account balance from ProjectX: {e}")

    def _get_orders_at_broker(self) -> List[Order]:
        """Get all orders from the broker with performance optimization."""
        try:
            # Ensure we have an account_id
            if not self.account_id:
                self.logger.debug("Auto-connecting to get account ID")
                if not self.connect():
                    raise Exception(self._connect_failure_message("order retrieval"))

            # Get orders from last 30 days to catch filled/cancelled orders
            # Note: Orders may disappear quickly after being filled
            end_date = datetime.now(_default_pytz()).replace(hour=23, minute=59, second=59)
            start_date = end_date.replace(hour=0, minute=0, second=0) - timedelta(days=self.order_lookback_days)

            orders_data = self.client.get_orders(
                account_id=self.account_id,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat()
            )

            self.logger.debug(f"Retrieved {len(orders_data)} orders from broker")

            # Convert recent orders with detailed logging
            recent_orders = []
            conversion_attempts = 0
            conversion_successes = 0

            # Preserve every provider-returned order, including older working exits.
            for broker_order in orders_data:
                conversion_attempts += 1
                try:
                    # Guard against unexpected payload shapes (e.g., list)
                    if not isinstance(broker_order, dict):
                        self.logger.debug(f"Skipping non-dict order payload: {type(broker_order)}")
                        continue
                    order_id = broker_order.get('id', 'unknown')

                    # Minimal logging - only log issues, not every successful conversion
                    order = self._convert_broker_order_to_lumibot_order(broker_order)
                    if order is not None:
                        recent_orders.append(order)
                        conversion_successes += 1
                    else:
                        self.logger.debug(f"❌ Order {order_id} conversion returned None")

                except Exception as e:
                    # Guard against non-dict in error path
                    order_id = broker_order.get('id', 'unknown') if isinstance(broker_order, dict) else 'unknown'
                    self.logger.error(f"❌ Failed to convert order {order_id}: {e}")
                    import traceback
                    self.logger.error(f"Full traceback: {traceback.format_exc()}")
                    continue

            self.logger.debug(f"Order conversion results: {conversion_successes}/{conversion_attempts} successful")

            # Final safety check - filter out any None orders that might have slipped through
            orders = [order for order in recent_orders if order is not None]
            self._restore_bracket_links(orders)
            self.logger.debug(f"✅ Processed {len(orders)} recent/active orders from {len(orders_data)} total")
            return orders

        except Exception as e:
            self.logger.error(f"❌ Error getting orders: {e}")
            raise RuntimeError(f"ProjectX order state is unavailable: {e}") from e

    def _get_positions_at_broker(self) -> List[Position]:
        """Get all positions from the broker."""
        try:
            # Ensure we have an account_id
            if not self.account_id:
                self.logger.debug("Auto-connecting to get account ID")
                if not self.connect():
                    raise Exception(self._connect_failure_message("position retrieval"))

            positions_data = self.client.get_positions(self.account_id)

            self.logger.debug(f"Retrieved {len(positions_data)} positions from broker")

            positions = []

            for broker_position in positions_data:
                try:
                    if not isinstance(broker_position, dict):
                        self.logger.debug(f"Skipping non-dict position payload: {type(broker_position)}")
                        continue
                    position = self._convert_broker_position_to_lumibot_position(broker_position)
                    if position is not None:
                        positions.append(position)
                        # Update cache
                        self._positions_cache[position.asset] = position
                    else:
                        contract_id = broker_position.get('contractId', 'unknown') if isinstance(broker_position, dict) else 'unknown'
                        self.logger.debug(f"Position {contract_id} conversion returned None")
                except Exception as e:
                    contract_id = broker_position.get('contractId', 'unknown') if isinstance(broker_position, dict) else 'unknown'
                    self.logger.error(f"❌ Failed to convert position {contract_id}: {e}")
                    continue

            # Final safety check - filter out any None positions
            positions = [position for position in positions if position is not None]

            # Log summary of converted positions
            if positions:
                position_summary = ", ".join([f"{pos.quantity} {pos.asset.symbol}" for pos in positions])
                self.logger.debug(f"Converted {len(positions)} positions: {position_summary}")
            else:
                # Downgraded to debug to avoid repetitive noise
                self.logger.debug("No positions found")

            return positions

        except Exception as e:
            self.logger.error(f"❌ Error getting positions: {e}")
            raise Exception(f"Unable to retrieve positions from ProjectX: {e}")

    def get_chains(self, asset: Asset) -> Dict:
        """
        Get options chains for an asset.
        
        ProjectX is a futures broker, so this method is not applicable.
        Raises NotImplementedError as futures don't have options chains.
        """
        raise NotImplementedError("ProjectX is a futures broker - options chains are not supported")

    def get_historical_account_value(self) -> dict:
        """Get the historical account value of the account."""
        # ProjectX doesn't provide historical account value endpoint
        # Return empty dict for now
        return {}

    def _get_stream_object(self):
        """Get the broker stream connection."""
        # ProjectX uses SignalR streaming which is handled in the streaming_client
        return self.streaming_client

    def _register_stream_events(self):
        """No-op: adapter doesn't emit lifecycle; core Broker manages routing."""
        return

    def _run_stream(self):
        """Run the stream."""
        # SignalR stream is already running via streaming_client
        pass

    def _pull_positions(self, strategy) -> List[Position]:
        """Get the account positions from the broker."""
        positions = self._get_positions_at_broker()
        strategy_name = self._strategy_name_from_input(strategy)
        for position in positions:
            if not position.strategy:
                position.strategy = strategy_name
        return positions

    def _pull_position(self, strategy, asset: Asset) -> Position:
        """Pull a single position from the broker that matches the asset."""
        positions = self._get_positions_at_broker()
        for position in positions:
            if position.asset == asset:
                return position
        return None

    def _parse_broker_order(self, response: dict, strategy_name: str, strategy_object=None) -> Order:
        """Parse a broker order representation to an order object."""
        order = self._convert_broker_order_to_lumibot_order(response)
        if order is not None and not order.strategy:
            order.strategy = strategy_name
        return order

    def _pull_broker_order(self, identifier: str) -> Order:
        """Get a broker order representation by its id."""
        # ProjectX doesn't have a single order endpoint, use cached orders
        cached_order = self.get_tracked_order(identifier)
        # Safety check to ensure we don't return None orders
        if cached_order is not None:
            return cached_order
        return None

    def _pull_all_orders(self, strategy_name, strategy_object):
        """Restore accepted bracket links on the ordinary strategy startup/sync path."""
        orders = super()._pull_all_orders(strategy_name, strategy_object)
        self._restore_bracket_links(orders)
        return orders

    @staticmethod
    def _latest_trade_timestamp(trades: List[dict]):
        """Return the latest non-empty creationTimestamp across matched trades."""
        from lumibot.tools.projectx_helpers import _to_utc_iso

        timestamps = [row.get("creationTimestamp") for row in trades if row.get("creationTimestamp")]
        if not timestamps:
            return None

        def _sort_key(ts):
            try:
                return (1, _to_utc_iso(ts, is_est=False))
            except Exception:
                return (0, str(ts))

        return max(timestamps, key=_sort_key)

    def set_order_read_markets(self, symbols):
        """Read for one order, or ``None`` for the normal 30-day account read.

        ProjectX returns working orders for the whole account in one request, so a
        market name cannot narrow the request itself. A caller that checks or changes
        one order (a chart cancel or modify) names its market here, and each order
        read becomes: every working order (``Order/searchOpen``, any age) plus order
        and trade history since the oldest working or already-read order, never later
        than midnight. A Practice account with about 1,300 orders in 30 days read all
        of them, and all their trades, before and after every cancel.
        """
        self._order_read_floor = None
        if symbols is None:
            self._order_read_markets = None
            return
        if isinstance(symbols, str):
            raise ValueError("Name the markets as a list, for example ['MES']")
        names = [str(symbol).strip() for symbol in symbols if symbol is not None and str(symbol).strip()]
        if not names or len(names) != len(list(symbols)):
            raise ValueError(f"ProjectX cannot read orders for markets {symbols!r}")
        self._order_read_markets = names

    def set_closed_order_read_window(self, days):
        """A read that wants finished orders (a chart's fills) keeps the normal 30-day reach.

        Only reads for working orders, or for one order being changed, take the short
        window of ``set_order_read_markets``. ``None`` returns to that short window.
        """
        self._closed_order_read_days = days

    @staticmethod
    def _projectx_time(value):
        """Parse a ProjectX timestamp (``Z`` or offset, up to 7 decimals); naive means UTC."""
        import re
        from datetime import timezone

        if not value:
            return None
        text = str(value).strip().replace("Z", "+00:00")
        text = re.sub(r"(\.\d{6})\d+", r"\1", text)
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)

    def _one_order_read_start(self, midnight):
        """Working orders and the earliest point the history read must reach, or None."""
        try:
            working = self.client.search_open_orders(self.account_id)
        except Exception as exc:
            self.logger.warning(f"ProjectX working-order read failed ({exc}); reading 30 days instead")
            return None, None
        times = [self._projectx_time(row.get("creationTimestamp")) for row in working if isinstance(row, dict)]
        times += [
            self._projectx_time(getattr(order, "broker_create_date", None))
            for order in self.get_all_orders()
            if order.is_active()
        ]
        # A minute of slack before the oldest order for clock skew; never further
        # back than the normal read, never later than midnight.
        earliest = min([midnight, *(t - timedelta(minutes=1) for t in times if t is not None)])
        if self._order_read_floor is not None:
            earliest = min(earliest, self._order_read_floor)
        earliest = max(earliest, midnight - timedelta(days=self.order_lookback_days))
        self._order_read_floor = earliest
        return working, earliest.astimezone(midnight.tzinfo)

    def _pull_broker_all_orders(self) -> List[dict]:
        """Get all orders from broker, including recently filled ones via trades."""
        try:
            # REST-only callers defer connection until their first read, just
            # as positions and the other order-read path already do.
            if not self.account_id and not self.connect():
                raise RuntimeError(self._connect_failure_message("order retrieval"))
            # Get all orders from today to catch any recent activity
            end_date = datetime.now(_default_pytz()).replace(hour=23, minute=59, second=59)
            midnight = end_date.replace(hour=0, minute=0, second=0)
            start_date = midnight - timedelta(days=self.order_lookback_days)
            working = None
            if self._order_read_markets is not None and not self._closed_order_read_days:
                working, one_order_start = self._one_order_read_start(midnight)
                if one_order_start is not None:
                    start_date = one_order_start

            self.logger.debug(f"Searching orders: account={self.account_id}, "
                            f"start={start_date.isoformat()}, end={end_date.isoformat()}")

            # Search for orders
            orders = self.client.order_search(
                account_id=self.account_id,
                start_datetime=start_date.isoformat(),
                end_datetime=end_date.isoformat()
            )

            # Process order search results
            order_list = []
            if isinstance(orders, list):
                order_list = orders
                self.logger.debug(f"API returned {len(orders)} orders")
            elif isinstance(orders, dict) and orders.get("success"):
                order_list = orders.get("orders", [])
                self.logger.debug(f"API returned {len(order_list)} orders")
            if working:
                # A working order is never dropped because the history window missed it.
                seen = {str(row.get("id")) for row in order_list if isinstance(row, dict)}
                order_list = list(order_list) + [
                    row for row in working if isinstance(row, dict) and str(row.get("id")) not in seen
                ]

            # Recover execution totals only for orders whose original terms are known.
            # A trade alone cannot reveal the original order's size/type or final state.
            trades_by_order = {}
            try:
                for trade in self._search_recent_trades(start_date, end_date):
                    if not trade.get("voided") and trade.get("id") is not None:
                        trades_by_order.setdefault(str(trade.get("orderId")), {})[trade["id"]] = trade
                for order in order_list:
                    trades = list(trades_by_order.get(str(order.get("id")), {}).values())
                    if not trades:
                        continue
                    quantity = sum(float(row.get("size") or 0) for row in trades)
                    priced_quantity = sum(
                        float(row.get("size") or 0)
                        for row in trades
                        if row.get("price") is not None
                    )
                    notional = sum(
                        float(row.get("size") or 0) * float(row["price"])
                        for row in trades
                        if row.get("price") is not None
                    )
                    if quantity > 0:
                        existing_fill_vol = float(order.get("fillVolume") or 0)
                        order["fillVolume"] = max(existing_fill_vol, quantity)
                        if priced_quantity > 0 and (
                            order.get("filledPrice") in (None, 0) or quantity > existing_fill_vol
                        ):
                            order["filledPrice"] = notional / priced_quantity
                    if not order.get("updateTimestamp"):
                        latest_ts = self._latest_trade_timestamp(trades)
                        if latest_ts is not None:
                            order["updateTimestamp"] = latest_ts
            except Exception as exc:
                self.logger.warning(f"Execution history recovery unavailable: {type(exc).__name__}")

            # Reconstruct complete generation lineage before core applies any fills.
            converted = [self._convert_broker_order_to_lumibot_order(row) for row in order_list]
            self._restore_bracket_links([order for order in converted if order is not None])
            return order_list

        except Exception as e:
            self.logger.error(f"Error getting all orders: {e}")
            raise RuntimeError(f"ProjectX order state is unavailable: {e}") from e
    
    def _search_recent_trades(self, start_date, end_date) -> List[dict]:
        """Search for recent trades to identify filled orders."""
        try:
            # Use the ProjectX trade search API
            response = self.client.api.trade_search(
                account_id=self.account_id,
                start_timestamp=start_date.isoformat(),
                end_timestamp=end_date.isoformat()
            )
            
            if response and response.get("success"):
                trades = response.get("trades", [])
                return trades
            return []
        except Exception as e:
            self.logger.debug(f"Error searching trades: {e}")
            return []

    def _get_contract_id_from_asset(self, asset: Asset) -> str:
        """Get ProjectX contract ID from Lumibot asset. DEPRICATED: use data_source method."""
        self.logger.warning(f"⚠️ _get_contract_id_from_asset is deprecated in broker; use data_source method instead.")
        try:
            symbol = asset.symbol
            cache_key = f"{symbol}_{asset.asset_type}"
            if cache_key in self._contract_cache:
                return self._contract_cache[cache_key]

            # Start with the API client lookup because ProjectX only allows a single contract per symbol and
            # near the end of the quarter it is hard to predict which contract will be active. Result will be cached
            # to avoid repeated API lookups.
            contract_id = self.client.find_contract_by_symbol(symbol)

            # Handle continuous futures using Asset class logic
            if not contract_id and asset.asset_type == Asset.AssetType.CONT_FUTURE:
                self.logger.debug(f"Converting continuous future {symbol} to specific contract")

                try:
                    # Use Asset class method to resolve continuous futures
                    potential_contracts = asset.get_potential_futures_contracts()

                    for contract_symbol in potential_contracts:
                        # Convert to ProjectX format if needed
                        if not contract_symbol.startswith("CON.F.US."):
                            # Parse symbol like "MESU25" -> "CON.F.US.MES.U25"
                            if len(contract_symbol) >= 4:
                                base_symbol = contract_symbol[:-3]  # Remove last 3 chars
                                month_year = contract_symbol[-3:]   # Get month + year code
                                if len(month_year) == 3:
                                    month_code = month_year[0]
                                    year_code = month_year[1:]
                                    contract_id = f"CON.F.US.{base_symbol}.{month_code}{year_code}"
                                else:
                                    contract_id = f"CON.F.US.{symbol}.{month_year}"
                            else:
                                contract_id = f"CON.F.US.{symbol}.U25"  # Fallback
                        else:
                            contract_id = contract_symbol

                        self.logger.debug(f"✅ Using Asset class contract: {contract_id}")

                except Exception as asset_error:
                    self.logger.warning(f"⚠️ Asset class resolution failed, falling back to client method: {asset_error}")

            if not contract_id:
                self.logger.error(f"Contract not found for asset: {asset.symbol} (type: {asset.asset_type})")
                return ""

            # Update the cache
            self._contract_cache[cache_key] = contract_id

            self.logger.debug(f"✅ Found contract ID: {contract_id} for {symbol}")
            return contract_id

        except Exception as e:
            self.logger.error(f"Error getting contract ID for {asset.symbol}: {e}")
            return ""

    def _convert_broker_order_to_lumibot_order(self, broker_order: dict) -> Order:
        """Convert ProjectX order to Lumibot Order object."""
        try:
            # Ignore unexpected payloads
            if not isinstance(broker_order, dict):
                return None
            with self._order_update_lock:
                local = self.get_tracked_order(str(broker_order.get('id')))
                if (local is not None and hasattr(local, '_projectx_submission_terms')
                        and getattr(local, '_projectx_provider_id', None) is None
                        and getattr(self, '_local_submissions', {}).get(broker_order.get('customTag')) is not local):
                    raise ValueError('Local order identifier is not yet a verified provider identity')
                self._adopt_submission_receipt(broker_order)
            # Get asset from contract - use efficient lookup
            contract_id = broker_order.get("contractId")
            tracked = self.get_tracked_order(str(broker_order.get("id")))
            asset = tracked.asset if tracked is not None else self._get_asset_from_contract_id_cached(contract_id)

            if not asset:
                # Don't log warnings for every failed conversion - too noisy
                return None

            # Convert order type
            order_type_id = broker_order.get("type")
            order_type = self._get_order_type_from_id(order_type_id)

            # Convert order side (corrected mapping)
            side_id = broker_order.get("side")
            side = "buy" if side_id == 0 else "sell" if side_id == 1 else "unknown"

            # Convert status with detailed logging
            status_id = broker_order.get("status")
            status = self.ORDER_STATUS_MAPPING.get(status_id, f"unknown_status_{status_id}")

            if status.startswith("unknown_status_"):
                # Downgrade to debug to avoid adapter-level noise
                self.logger.debug(f"Unknown order status ID: {status_id} for order {broker_order.get('id')}")

            # Get the broker's order ID
            broker_order_id = str(broker_order.get("id"))
            # If we have a cached order, reuse critical lifecycle info & prevent status downgrade
            cached_order = self.get_tracked_order(broker_order_id)
            if cached_order:
                # Prevent status regression (e.g., filled -> new) from out-of-order stream messages
                terminal_statuses = {"fill", "filled", "canceled", "cancelled", "error"}
                if cached_order.status and cached_order.status.lower() in terminal_statuses:
                    # If incoming status is earlier lifecycle, keep terminal info
                    if status in ("new", "open"):
                        return cached_order  # Keep existing terminal order unchanged

            # Create Order object with broker's ID as identifier from the start
            order = Order(
                strategy="",  # Will be set by strategy when needed
                asset=asset,
                quantity=broker_order.get("size", 0),
                side=side,
                order_type=order_type,  # Use order_type instead of deprecated 'type'
                identifier=broker_order_id  # Set identifier to broker's ID right away
            )

            # Set additional properties
            order.identifier = broker_order_id
            order.status = status
            order.broker_status = self.ORDER_STATUS_MAPPING.get(status_id)
            order.limit_price = broker_order.get("limitPrice")
            order.stop_price = broker_order.get("stopPrice")
            order.tag = broker_order.get("customTag")

            # Helper to return first non-None value from broker_order for given keys
            def _first_non_none(keys, default=None):
                for key in keys:
                    if key in broker_order and broker_order.get(key) is not None:
                        return broker_order.get(key)
                return default

            # Quantity & fill info
            order._projectx_execution_known = (status_id == 2 or any(
                broker_order.get(key) is not None for key in ("fillVolume", "filledSize", "filledQty")))
            order.filled_quantity = _first_non_none(("fillVolume", "filledSize", "filledQty"),
                                                  order.quantity if status_id == 2 else 0)
            order.avg_fill_price = _first_non_none(("filledPrice", "avgFillPrice", "averagePrice", "avgPrice",
                                                    "fillPrice", "price", "lastFillPrice"), None)

            if status in {"new", "open"} and 0 < float(order.filled_quantity or 0) < float(order.quantity):
                order.status = "partial_fill"

            # Set timestamps using the helper to avoid KeyError if only one field exists
            order.broker_create_date = _first_non_none(("creationTimestamp", "createdDateTime"), None)
            order.created_at = order.broker_create_date
            order.broker_update_date = _first_non_none(("updateTimestamp", "updatedDateTime"), None)

            # If cached order exists, inherit strategy & any previously known fill data
            if cached_order:
                if getattr(cached_order, 'strategy', None):
                    order.strategy = cached_order.strategy
                # Propagate synthetic bracket metadata & flags
                restore_bracket_meta_if_needed(order, {broker_order_id: cached_order} if cached_order else {}, getattr(self, '_bracket_meta', {}), self.logger)
                if getattr(cached_order, '_is_bracket_parent', False):
                    order._is_bracket_parent = True
                if getattr(cached_order, '_bracket_children_submitted', False):
                    order._bracket_children_submitted = True
                if getattr(cached_order, '_is_bracket_child', False):
                    order._is_bracket_child = True
                if hasattr(cached_order, '_bracket_parent_id') and not hasattr(order, '_bracket_parent_id'):
                    order._bracket_parent_id = getattr(cached_order, '_bracket_parent_id')
            # Attempt to resolve strategy when missing (prevents 'Subscriber  not found')
            if not getattr(order, 'strategy', None):
                # 1. Tag prefix heuristic (tag generated like STRATNAME-XXXXXXXX)
                if order.tag and hasattr(self, '_subscribers') and self._subscribers:
                    try:
                        owners = [getattr(sub, 'name', '') or str(sub) for sub in self._subscribers]
                        owners = [name for name in owners if self.strategy_tag_matches(order.tag, name)]
                        if len(owners) == 1:
                            order.strategy = owners[0]
                    except Exception:
                        pass
                # 2. Single subscriber shortcut
                if not order.tag and not getattr(order, 'strategy', None) and hasattr(self, '_subscribers') and len(self._subscribers) == 1:
                    only_sub = self._subscribers[0]
                    order.strategy = getattr(only_sub, 'name', '') or str(only_sub)
                # 3. Fallback to cached order even if strategy empty string above
                if (not getattr(order, 'strategy', None)) and cached_order and getattr(cached_order, 'strategy', None):
                    order.strategy = cached_order.strategy

            # Restore bracket meta from persistent map if not already attached
            if restore_bracket_meta_if_needed(order, self._orders_cache if hasattr(self, '_orders_cache') else {}, getattr(self, '_bracket_meta', {}), self.logger):
                if getattr(order, '_synthetic_bracket', None):
                    order._is_bracket_parent = True

            return order

        except Exception as e:
            # Keep error log; avoid crashing conversion loop
            self.logger.error(f"Error converting broker order: {e}")
            return None

    # ================= Lifecycle Processing Helpers ==================
    # Adapter-level lifecycle routing removed; rely on core Broker's centralized processors

    def _convert_broker_position_to_lumibot_position(self, broker_position: dict) -> Position:
        """Convert ProjectX position to Lumibot Position object."""
        try:
            Position = _position_class()
            # Ignore unexpected payloads
            if not isinstance(broker_position, dict):
                return None
            # Get asset from contract - use efficient cached lookup
            contract_id = broker_position.get("contractId")
            asset = self._get_asset_from_contract_id_cached(contract_id)

            if not asset:
                return None

            # Create Position object. Lumibot uses positive quantity for long, negative for short
            direction = self.POSITION_TYPE_MAPPING.get(broker_position.get("type"), "")
            quantity = broker_position.get("size", 0) if direction != "short" else -broker_position.get("size", 0)

            # Try both field names: avgPrice and averagePrice
            avg_price = broker_position.get("avgPrice") or broker_position.get("averagePrice", 0.0)

            position = Position(
                strategy="",  # Will be set by strategy
                asset=asset,
                quantity=quantity,
                avg_fill_price=avg_price
            )

            # Set additional properties
            position.unrealized_pnl = broker_position.get("unrealizedPnl", 0.0)
            position.realized_pnl = broker_position.get("realizedPnl", 0.0)

            return position

        except Exception as e:
            # Keep error for debugging; no adapter-level lifecycle logs
            self.logger.error(f"Error converting broker position: {e}")
            return None

    def _get_asset_from_contract_id(self, contract_id: str) -> Asset:
        from lumibot.tools.projectx_helpers import asset_from_contract_details
        return asset_from_contract_details(self.client.get_contract_details(contract_id))

    def _get_asset_from_contract_id_cached(self, contract_id: str) -> Asset:
        if not contract_id:
            return None
        if contract_id in self._asset_cache:
            return self._asset_cache[contract_id]
        # Preserve a caller's dated contract identity through order/position recovery.
        for key, value in getattr(self.data_source, "_contract_cache", {}).items():
            if value == contract_id and isinstance(key, tuple):
                symbol, asset_type, expiration = key
                asset = Asset(symbol, asset_type=asset_type, expiration=expiration)
                from lumibot.tools.projectx_helpers import contract_price_multiplier
                multiplier = None
                try:
                    multiplier = contract_price_multiplier(self.client.get_contract_details(contract_id))
                except Exception as exc:
                    self.logger.warning(f"Could not read contract multiplier for {contract_id}: {type(exc).__name__}")
                if multiplier is not None:
                    asset.multiplier = multiplier
                    self._asset_cache[contract_id] = asset
                return asset
        try:
            asset = self._get_asset_from_contract_id(contract_id)
            if asset is not None:
                self._asset_cache[contract_id] = asset
                self._learn_contract_root(contract_id, asset.symbol)
                return asset
        except Exception as exc:
            self.logger.warning(f"Could not read contract metadata for {contract_id}: {type(exc).__name__}")
        # Fallback to contract ID pattern when contract details fail or return {} (e.g. HTTP 429).
        # Intentionally do NOT cache this degraded fallback so a subsequent non-throttled lookup
        # can still populate the exact exchange root and tick-based multiplier.
        return self._extract_asset_from_contract_pattern(contract_id)

    # ProjectX names some products in its contract ids by an internal root that is not the
    # exchange's (CON.F.US.EP.Z26 is ES, name "ESZ6"; CON.F.US.ENQ.H25 is NQ, name "NQH5").
    # A full contract read gives the exchange root from the name; this table is for the
    # degraded read (contract details throttled with HTTP 429), so a fill keeps naming the
    # market the chart and the strategy use. Other roots are learned from full reads.
    PROJECTX_INTERNAL_ROOTS = {"EP": "ES", "ENQ": "NQ"}

    def _learn_contract_root(self, contract_id, symbol):
        parts = str(contract_id or "").split(".")
        if len(parts) >= 5 and parts[0] == "CON" and parts[1] == "F" and parts[3] and symbol:
            learned = getattr(self, "_learned_contract_roots", None)
            if learned is None:
                learned = self._learned_contract_roots = {}
            learned[parts[3]] = str(symbol)

    def _exchange_root(self, internal_root):
        learned = getattr(self, "_learned_contract_roots", None) or {}
        return learned.get(internal_root) or self.PROJECTX_INTERNAL_ROOTS.get(internal_root, internal_root)

    def _extract_asset_from_contract_pattern(self, contract_id: str) -> Asset:
        """Extract asset symbol from common contract ID patterns to avoid API calls."""
        try:
            # Common pattern: CON.F.<REGION>.SYMBOL.EXPIRY (e.g., CON.F.US.MES.U25, CON.F.US.MGC.G27)
            if contract_id.startswith("CON.F."):
                parts = contract_id.split(".")
                if len(parts) >= 5 and parts[3]:
                    symbol = self._exchange_root(parts[3])

                    # For continuous futures, use the base symbol as cont_future
                    # This matches what the strategy expects
                    return Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE)

            # Add other pattern extractions as needed
            # Pattern: SYMBOL-EXPIRY (e.g., MES-MAR25)
            if "-" in contract_id:
                symbol = contract_id.split("-")[0]
                if symbol:
                    return Asset(symbol, asset_type=Asset.AssetType.CONT_FUTURE)

            return None

        except Exception:
            return None

    def _get_order_type_from_id(self, type_id: int) -> str:
        """Convert ProjectX order type ID to string."""
        reverse_mapping = {v: k for k, v in self.ORDER_TYPE_MAPPING.items()}
        order_type = reverse_mapping.get(type_id, "market")

        # Fix ProjectX to Lumibot order type mapping
        if order_type == "trail":
            return "trailing_stop"

        return order_type

    def _update_orders_cache(self):
        """
        Update the orders cache with latest data.
        DEPRICATION WARNING: This method is no longer needed with using stored broker orders since double caching
        caused more issues than it solved. The core Broker's get_tracked_order directly returns the latest broker
        order data, so this cache update is redundant and can be removed in future versions. Keeping it here for now
        to avoid breaking changes, but it will no longer be called or maintained.
        """
        try:
            orders = self._get_orders_at_broker()
            for order in orders:
                if order is not None:  # Defensive check
                    self._orders_cache[order.identifier] = order
        except Exception as e:
            self.logger.error(f"Error updating orders cache: {e}")

    def _update_positions_cache(self):
        """Update the positions cache with latest data."""
        try:
            positions = self._get_positions_at_broker()
            for position in positions:
                if position is not None:  # Defensive check
                    self._positions_cache[position.asset] = position
        except Exception as e:
            self.logger.error(f"Error updating positions cache: {e}")

    # ========== Event Dispatch Methods ==========

    @contextmanager
    def _order_observation(self):
        """Serialize observations, then reconcile protection outside the stream lock."""
        deferred = set()
        previous = None
        try:
            with self._order_update_lock:
                self._bracket_observation_deferred = getattr(self, '_bracket_observation_deferred', {})
                thread_id = threading.get_ident()
                previous = self._bracket_observation_deferred.get(thread_id)
                self._bracket_observation_deferred[thread_id] = deferred
                try:
                    yield
                finally:
                    self._bracket_observation_deferred.pop(thread_id, None)
                    if previous is not None:
                        previous.update(deferred)
                        self._bracket_observation_deferred[thread_id] = previous
        finally:
            for parent_id in deferred if previous is None else ():
                parent = self.get_tracked_order(parent_id)
                if parent is not None:
                    self._maybe_spawn_bracket_children(parent)

    def _detect_and_dispatch_order_changes(self, new_order):
        """Detect status changes and dispatch appropriate events.

        This method acquires ``_order_update_lock`` to serialize concurrent
        websocket callbacks (e.g. a "fill" and a "new" event arriving at the
        same time for a market order that fills instantly).  Using an RLock
        allows bracket-spawn helpers that re-enter dispatch to proceed without
        deadlocking.
        """
        try:
            with self._order_observation():
                cached_order = self.get_tracked_order(new_order.identifier)
                if cached_order:
                    # Preserve strategy name from cached order
                    if not new_order.strategy and cached_order.strategy:
                        new_order.strategy = cached_order.strategy

                    if (cached_order.status != new_order.status or
                            float(getattr(new_order, "filled_quantity", 0) or 0) >
                            sum(float(tx.quantity) for tx in cached_order.transactions)):
                        self.logger.debug(f"Order status change detected: {new_order.identifier} {cached_order.status} -> {new_order.status}")
                        self._dispatch_status_change(cached_order, new_order)
                else:
                    # First time seeing this order
                    if new_order.status == "new" or new_order.status == "open":
                        # New order being tracked for first time
                        self._process_trade_event(new_order, self.NEW_ORDER)
                    else:
                        # Order was created before strategy started - handle initial state
                        self._handle_pre_existing_order(new_order)
        except Exception as e:
            self.logger.error(f"Error detecting order changes for {new_order.identifier}: {e}")

    def _dispatch_status_change(self, cached_order, new_order):
        """Apply cumulative provider fills once, then preserve any terminal state."""
        if hasattr(new_order, "_projectx_execution_known"):
            cached_order._projectx_execution_known = self._bracket_snapshot_complete(new_order)
            if not cached_order._projectx_execution_known:
                return
        status = str(new_order.status).lower()
        if getattr(new_order, "broker_status", None) is not None:
            cached_order.broker_status = new_order.broker_status
        previous_status = str(cached_order.status).lower()
        quantity = getattr(new_order, "filled_quantity", None)
        if not quantity and status in {"fill", "filled"}:
            quantity = new_order.quantity
        accounted = sum(float(tx.quantity) for tx in cached_order.transactions)
        total = float(quantity or 0)
        delta = total - accounted
        if delta > 0:
            price = getattr(new_order, "avg_fill_price", None)
            if price is None:
                self.logger.warning(f"Fill price missing for order {new_order.identifier}; awaiting execution data")
            else:
                event = self.FILLED_ORDER if total >= float(cached_order.quantity) else self.PARTIALLY_FILLED_ORDER
                if not self._reconcile_cumulative_execution(cached_order, total, price,
                        terminal=event == self.FILLED_ORDER):
                    self.logger.warning(f"Invalid or incomplete execution data for order {new_order.identifier}")
                    return
                cached_order.filled_quantity = total
                if previous_status in {"canceled", "error"} and event == self.PARTIALLY_FILLED_ORDER:
                    cached_order.status = previous_status
        if status in {'new', 'open'} and cached_order.status == 'submitted':
            self._process_trade_event(cached_order, self.NEW_ORDER)
        if status in {"fill", "filled", "partial_fill", "new", "open"}:
            return
        if str(cached_order.status).lower() == status:
            return
        if status == "canceled":
            self._process_trade_event(cached_order, self.CANCELED_ORDER)
        elif status == "error":
            self._process_trade_event(cached_order, self.ERROR_ORDER)

    # ======== Synthetic Bracket Helpers =========
    # A BRACKET parent order (order_class=BRACKET) carries only the entry details; TP/SL are
    # supplied via secondary_limit_price / secondary_stop_price and captured into synthetic
    # metadata for this synthetic path. On parent submission we:
    #   1. Build meta (tp/sl/base_tag/children flags) and early-store under temp key.
    #   2. After broker assigns real order id, meta is migrated & children may spawn immediately
    #      (handles ultra-fast fills racing earlier implementations).
    #   3. On fill/status events, _maybe_spawn_bracket_children re-validates meta & spawns
    #      one limit (TP) and/or one stop (SL) child, tagging them BRK_TP_/BRK_STOP_ + base.
    #   4. Child fills invoke sibling cancellation for synthetic OCO behavior.
    # Resilience:
    #   - Meta restoration helper reattaches state if cache entries lost or events reorder.
    #   - Spawn predicate centralizes gate conditions; reasons logged at DEBUG for diagnostics.
    # Helpers live in projectx_helpers.py to keep this broker lean and testable.
    def _restore_bracket_links(self, orders):
        """Recover all accepted generations; absent history never means zero exits."""
        groups = {}
        for order in orders:
            parsed = parse_bracket_tag(str(order.tag or ''))
            if parsed:
                kind, generation, base = parsed
                groups.setdefault(base, []).append((kind, generation, order))
        for base, records in groups.items():
            parents = [order for kind, _, order in records if kind == 'entry']
            if len(parents) != 1:
                continue
            observed_parent = parents[0]
            parent = self.get_tracked_order(observed_parent.identifier) or observed_parent
            meta = getattr(parent, '_synthetic_bracket', None) or self._bracket_meta.get(parent.identifier)
            restoring = meta is None
            if restoring:
                meta = create_bracket_meta(None, None)
                meta.update(base_tag=base, generations={}, observed_children={}, restored=True)
            generations = meta.setdefault('generations', {0: meta['children']})
            seen = {}
            for kind, generation, child in records:
                if kind == 'entry':
                    continue
                key = (generation, kind)
                if key in seen and seen[key] != child.identifier:
                    meta['history_error'] = 'Ambiguous protective generation identifiers'
                    continue
                seen[key] = child.identifier
                if child.asset != parent.asset or not (
                        (parent.is_buy_order() and child.is_sell_order())
                        or (parent.is_sell_order() and child.is_buy_order())):
                    meta['history_error'] = 'Protective identity does not match its parent'
                    continue
                bucket = generations.setdefault(generation, {})
                if kind in bucket and bucket[kind] != child.identifier:
                    meta['history_error'] = 'Protective generation identity changed'
                    continue
                bucket[kind] = child.identifier
                meta.setdefault('observed_children', {})[child.identifier] = child
                for target in (child, self.get_tracked_order(child.identifier)):
                    if target is not None:
                        target._is_bracket_child = True
                        target._bracket_parent_id = parent.identifier
                self._bracket_parent_by_child_id[child.identifier] = parent.identifier
                if meta.get('tp_price' if kind == 'tp' else 'sl_price') is None:
                    meta['tp_price' if kind == 'tp' else 'sl_price'] = child.limit_price if kind == 'tp' else child.stop_price
                meta.setdefault('submission_holds', {}).pop((generation, kind), None)
            if not generations:
                continue
            current = max(generations)
            meta['generation'] = current
            meta['children'] = generations[current]
            if meta.get('restored'):
                # Without both original sides or every prior generation, the
                # available history cannot establish the complete exit ledger.
                meta['history_complete'] = (min(generations) == 0 and len(generations) == current + 1
                    and all(set(children) == {'tp', 'sl'} for children in generations.values()))
            parent._synthetic_bracket = observed_parent._synthetic_bracket = meta
            parent._is_bracket_parent = observed_parent._is_bracket_parent = True
            self._bracket_meta[parent.identifier] = meta

    def _is_bracket_parent(self, order: Order) -> bool:
        if getattr(order, '_is_bracket_parent', False):
            return True
        key = getattr(order, 'identifier', None) or getattr(order, 'id', None)
        return bool(getattr(self, '_bracket_meta', {}).get(key))

    def _is_bracket_child(self, order: Order) -> bool:
        return getattr(order, '_is_bracket_child', False)

    @staticmethod
    def _bracket_execution_quantity(order):
        from decimal import Decimal
        if getattr(order, '_projectx_execution_known', True) is False:
            raise ValueError('Protective execution history is incomplete')
        values = [Decimal(str(tx.quantity)) for tx in order.transactions]
        cumulative = Decimal(str(getattr(order, 'filled_quantity', None) or 0))
        if not values and order.is_filled() and getattr(order, 'filled_quantity', None) is None:
            cumulative = Decimal(str(order.quantity))
        for value in [*values, cumulative]:
            if not value.is_finite() or value < 0 or value != value.to_integral_value():
                raise ValueError('Invalid cumulative futures execution quantity')
        total = max(sum(int(value) for value in values), int(cumulative))
        if total > Decimal(str(order.quantity)):
            raise ValueError('Execution quantity exceeds accepted order quantity')
        if order.is_filled() and total != Decimal(str(order.quantity)):
            raise ValueError('Terminal execution quantity is incomplete')
        return total

    @staticmethod
    def _bracket_child_terminal(child):
        return (child.is_filled() or child.status in {'canceled', 'expired', 'replaced'}
                or (child.status == 'error' and getattr(child, 'broker_status', None) == 'rejected'))

    def _bracket_child(self, meta, identifier):
        return self.get_tracked_order(identifier) or meta.get('observed_children', {}).get(identifier)

    def _cancel_bracket_child(self, meta, child):
        if self._bracket_child_terminal(child):
            return True
        pending = meta.setdefault('cancel_requests', set())
        if child.identifier in pending:
            return False
        previous_status = child.status
        child.status = 'cancelling'
        pending.add(child.identifier)
        try:
            accepted = self._cancel_order_request(child)
        except Exception as exc:
            self.logger.error(f"Protective cancel failed for {child.identifier}: {exc}")
            accepted = False
        if not accepted:
            pending.discard(child.identifier)
            if child.status == 'cancelling':
                child.status = previous_status
        return self._bracket_child_terminal(child)

    def _maybe_spawn_bracket_children(self, parent: Order):
        """Reconcile residual exposure against every accepted protective generation."""
        meta = getattr(parent, '_synthetic_bracket', None) or self._bracket_meta.get(parent.identifier)
        if not meta:
            return
        parent._synthetic_bracket = meta
        with self._order_update_lock:
            deferred = getattr(self, '_bracket_observation_deferred', {}).get(threading.get_ident())
            if deferred is not None:
                deferred.add(parent.identifier)
                return
            if getattr(self, '_bracket_sync_depth', 0):
                owner = getattr(self, '_bracket_sync_threads', {}).get(threading.get_ident())
                if owner is not None and not self.order_belongs_to_local_strategy(parent, owner):
                    return
                self._bracket_deferred_events = getattr(self, '_bracket_deferred_events', set())
                self._bracket_deferred_events.add(parent.identifier)
                return
            if meta.get('reconciling'):
                meta['reconcile_again'] = True
                return
            meta['reconciling'] = True
        released = False
        try:
            while True:
                try:
                    self._reconcile_bracket_state(parent, meta)
                except Exception as exc:
                    meta['reconciliation_error'] = str(exc)
                    self.logger.error(f"ProjectX bracket {parent.identifier} requires reconciliation: {exc}")
                with self._order_update_lock:
                    if meta.pop('reconcile_again', False):
                        continue
                    meta['reconciling'] = False
                    released = True
                    return
        finally:
            if not released:
                with self._order_update_lock:
                    meta['reconciling'] = False

    def _reconcile_bracket_state(self, parent, meta):
        generations = meta.setdefault('generations', {0: meta['children']})
        meta.setdefault('generation', max(generations))
        while True:
            with self._order_update_lock:
                if getattr(self, '_bracket_sync_depth', 0):
                    self._bracket_deferred_events = getattr(self, '_bracket_deferred_events', set())
                    self._bracket_deferred_events.add(parent.identifier)
                    return
            if meta.get('snapshot_incomplete'):
                raise ValueError('Protective order snapshot was only partially applied')
            if meta.get('history_error') or meta.get('history_complete') is False:
                raise ValueError(meta.get('history_error') or 'Protective generation history is incomplete')
            entered = self._bracket_execution_quantity(parent)
            if entered <= 0:
                return
            known = {}
            for children in generations.values():
                for identifier in children.values():
                    child = self._bracket_child(meta, identifier)
                    if child is None:
                        raise ValueError(f'Protective order {identifier} is missing')
                    known[identifier] = child
            exited = sum(self._bracket_execution_quantity(child) for child in known.values())
            residual = entered - exited
            meta['entry_executed_quantity'] = entered
            meta['exit_executed_quantity'] = exited
            meta['residual_quantity'] = residual
            children = generations[meta['generation']]
            meta['children'] = children
            current = [known[identifier] for identifier in children.values()]
            disabled = meta.get('disabled_kinds', set())
            enabled = {kind for kind in ('tp', 'sl') if meta.get('tp_price' if kind == 'tp' else 'sl_price') is not None} - disabled
            if not enabled:
                meta['active'] = False
                return
            old = [child for identifier, child in known.items() if identifier not in children.values()]
            closing = (residual <= 0 or meta.get('generation_rejected')
                or any(self._bracket_child_terminal(known[identifier])
                           for kind, identifier in children.items() if kind not in disabled))
            if closing:
                execution_closed = any(child.is_filled() and self._bracket_execution_quantity(child) > 0 for child in current)
                if meta.get('restored') and residual > 0 and not execution_closed:
                    raise ValueError('Restored bracket intent is unknown; protective actions require strategy confirmation')
                for child in current:
                    self._cancel_bracket_child(meta, child)
                if any(not self._bracket_child_terminal(child) for child in current):
                    meta['active'] = True
                    return
                if meta.get('submitting_child') or meta.get('submission_holds'):
                    return
                meta['active'] = False
                if residual <= 0:
                    if residual < 0:
                        raise ValueError('Protective executions exceed entry executions; reconcile the position')
                    return
                # Retain old IDs and fill quantities; only fresh IDs may
                # protect later entry fills after all old exits are terminal.
                if meta.get('restored'):
                    raise ValueError('Restored bracket intent is unknown; new protection requires strategy confirmation')
                generation = meta['generation'] + 1
                generations[generation] = {}
                meta.update(generation=generation, children=generations[generation],
                            active=True, children_submitted=False, generation_rejected=False)
                continue
            if any(not self._bracket_child_terminal(child) for child in old):
                return
            if meta.get('submission_holds'):
                return
            # Re-read after every remote handoff. A reentrant entry or exit
            # fill changes the next action, not an already completed order.
            action = None
            for kind, price in (('tp', meta.get('tp_price')), ('sl', meta.get('sl_price'))):
                if price is None or kind in disabled:
                    continue
                child = known.get(children.get(kind))
                if child is None:
                    action = ('create', kind, price, None)
                    break
                if child.status == 'cancelling' or child.identifier in meta.get('cancel_requests', set()):
                    return
                required_total = self._bracket_execution_quantity(child) + residual
                if int(child.quantity) != required_total:
                    action = ('modify', kind, required_total, child)
                    break
            if action is None:
                meta.update(active=True, protected_quantity=residual, children_submitted=True)
                parent._bracket_children_submitted = True
                meta.pop('reconciliation_error', None)
                return
            operation, kind, price, child = action
            if operation == 'modify':
                if meta.get('restored'):
                    raise ValueError('Restored bracket intent is unknown; protective actions require strategy confirmation')
                response = self.client.order_modify(account_id=self.account_id,
                    order_id=int(child.identifier), size=price)
                if not response or not response.get('success'):
                    raise ValueError(f'Protective resize not acknowledged for {child.identifier}')
                if not self._bracket_child_terminal(child) and child.status != 'cancelling':
                    child.quantity = price
                continue
            if meta.get('restored'):
                raise ValueError('Restored bracket intent is unknown; new protection requires strategy confirmation')
            generation = meta['generation']
            base = meta.get('base_tag') or derive_base_tag(parent.tag or '')
            tag = bracket_child_tag(kind, base, generation=generation)
            meta['submitting_child'] = kind
            meta['submission_quantity'] = residual
            created = None
            try:
                created = self._create_bracket_child(parent, kind=kind, price=price, base_tag=base)
            except Exception:
                meta.setdefault('submission_holds', {})[(generation, kind)] = tag
                raise
            finally:
                meta.pop('submitting_child', None)
                meta.pop('submission_quantity', None)
            outcome = getattr(created, '_projectx_submission_state', None)
            if created and created.identifier and (outcome == 'accepted' or (
                    outcome is None and str(created.status).lower() not in {'error', 'rejected'})):
                children[kind] = created.identifier
                self._bracket_parent_by_child_id[created.identifier] = parent.identifier
            elif outcome == 'unknown':
                meta.setdefault('submission_holds', {})[(generation, kind)] = tag
                raise ValueError(f'Protective submission outcome unknown for exact tag {tag}')
            else:
                meta['generation_rejected'] = True
                raise ValueError(f'Protective {kind} submission rejected')

    def _create_bracket_child(self, parent: Order, kind: str, price: float, base_tag: str) -> Order:
        """Create and submit a single bracket child (tp or sl)."""
        spec = build_bracket_child_spec(parent, kind, price, base_tag)
        child = Order(
            strategy=parent.strategy,
            asset=parent.asset,
            quantity=getattr(parent, "_synthetic_bracket", {}).get("submission_quantity",
                getattr(parent, "filled_quantity", None) or parent.quantity),
            side=spec['side'],
            order_type=spec['order_type'],
            identifier=None
        )
        # Mark as child to bypass bracket detection
        child._is_bracket_child = True
        child._bracket_parent_id = parent.identifier
        # Lets strategies link the real exits to the entry that opened them.
        child.parent_identifier = parent.identifier
        try:
            from datetime import datetime
            child.created_at = datetime.now()
        except Exception:
            pass
        generation = getattr(parent, '_synthetic_bracket', {}).get('generation', 0)
        child.tag = bracket_child_tag(kind, base_tag, generation=generation)
        # Attach lightweight meta pointer for diagnostics (not full meta copy to avoid divergence)
        try:
            child._synthetic_bracket_child = True
        except Exception:
            pass
        # Assign prices
        if spec['price_key'] == 'limit_price':
            child.limit_price = spec['price_value']
        else:
            child.stop_price = spec['price_value']
        # Submit
        submitted = self._submit_order(child)
        if submitted and getattr(submitted, '_projectx_submission_state', None) == 'unknown':
            self.logger.error(f"Bracket child outcome unknown (kind={kind}) for parent {parent.identifier}")
        elif (not submitted or not getattr(submitted, 'identifier', None)
                or str(submitted.status).lower() in {'error', 'rejected'}):
            self.logger.error(f"Bracket child submission failed (kind={kind}) for parent {parent.identifier}")
        else:
            self.logger.debug(f"Bracket child submitted: parent={parent.identifier} kind={kind} id={submitted.identifier} price={price}")
        return submitted

    def _bracket_snapshot_complete(self, order):
        from decimal import Decimal
        try:
            quantity = self._bracket_execution_quantity(order)
            return quantity == 0 or self._valid_fill_price(order, Decimal(str(order.avg_fill_price)))
        except (ValueError, TypeError, ArithmeticError):
            return False

    def _apply_direct_order_observation(self, order_lumi, matched_order):
        thread_rows = getattr(self, '_bracket_sync_rows', {}).get(threading.get_ident())
        if thread_rows is not None:
            parent_id = (order_lumi.identifier if self._is_bracket_parent(order_lumi)
                         else self._bracket_parent_by_child_id.get(order_lumi.identifier))
            if parent_id:
                thread_rows.setdefault(parent_id, set()).add(order_lumi.identifier)
        if hasattr(matched_order, '_projectx_execution_known'):
            order_lumi._projectx_execution_known = self._bracket_snapshot_complete(matched_order)
            if not order_lumi._projectx_execution_known:
                raise ValueError('ProjectX cumulative execution evidence is incomplete')
        return super()._apply_direct_order_observation(order_lumi, matched_order)

    def _orders_for_strategy_sync(self, orders, strategy):
        # Recovered tags encode the full owner, but cannot be decoded into its
        # display name until sync supplies that name. Preserve the adapter's
        # verified-tag recovery contract and never replace another owner.
        #
        # WHY (2026-12-05): the order search returns the whole account, and
        # _parse_broker_order stamps the syncing strategy's name on every row
        # that has no owner yet. Returning those rows let a bot adopt the
        # person's own orders (placed on the broker's site or from another app)
        # at its first account read; cancel_open_orders() on stop or restart
        # then cancelled them. Only orders this instance already tracks, or
        # whose tag was built from this strategy's identity, belong in its
        # local state. Untracked foreign orders stay live at the broker and are
        # named once in the log (same contract as Schwab).
        name = self._strategy_name_from_input(strategy)
        owned, unmanaged = [], []
        for order in orders:
            tracked = self.get_tracked_order(order.identifier, use_placeholders=True)
            if tracked is not None:
                if tracked.strategy and tracked.strategy != name:
                    continue  # another local strategy's order: never replace its owner
                if not tracked.strategy and self.strategy_tag_matches(order.tag, name):
                    tracked.strategy = name
                if tracked.strategy:
                    order.strategy = tracked.strategy
                owned.append(order)
                continue
            if self.strategy_tag_matches(order.tag, name):
                order.strategy = name
                owned.append(order)
            elif order.is_active():
                unmanaged.append(str(order.identifier))
        self._warn_unmanaged_open_orders(unmanaged)
        return owned

    def _warn_unmanaged_open_orders(self, identifiers):
        """Name, once, open account orders this strategy did not place."""
        warned = self.__dict__.setdefault("_unmanaged_open_orders_warned", set())
        new = [identifier for identifier in identifiers if identifier not in warned]
        if not new:
            return
        warned.update(new)
        self.logger.warning(
            "Not managing %d open order(s) on this ProjectX account that this strategy did not place: %s. "
            "They stay live at the broker; this strategy will not track, modify or cancel them.",
            len(new), ", ".join(new),
        )

    def sync_orders(self, strategy):
        strategy_name = self._strategy_name_from_input(strategy)
        with self._order_update_lock:
            self._bracket_sync_depth = getattr(self, '_bracket_sync_depth', 0) + 1
            self._bracket_sync_threads = getattr(self, '_bracket_sync_threads', {})
            previous_owner = self._bracket_sync_threads.get(threading.get_ident())
            self._bracket_sync_threads[threading.get_ident()] = strategy_name
            self._bracket_sync_rows = getattr(self, '_bracket_sync_rows', {})
            previous_rows = self._bracket_sync_rows.get(threading.get_ident())
            self._bracket_sync_rows[threading.get_ident()] = {}
        completed = False
        try:
            super().sync_orders(strategy)
            completed = True
            with self._order_update_lock:
                if not hasattr(self, '_bracket_synced_strategies'):
                    self._bracket_synced_strategies = set()
                self._bracket_synced_strategies.add(strategy_name)
        finally:
            with self._order_update_lock:
                rows = self._bracket_sync_rows.pop(threading.get_ident())
                if previous_rows is not None:
                    self._bracket_sync_rows[threading.get_ident()] = previous_rows
                    for parent_id, identifiers in rows.items():
                        previous_rows.setdefault(parent_id, set()).update(identifiers)
                for parent_id, identifiers in rows.items():
                    parent = self.get_tracked_order(parent_id)
                    meta = getattr(parent, '_synthetic_bracket', None) if parent else None
                    if meta is not None:
                        required = {parent_id}
                        for children in meta.get('generations', {0: meta.get('children', {})}).values():
                            required.update(children.values())
                        if not completed:
                            meta['snapshot_incomplete'] = True
                        elif required.issubset(identifiers):
                            meta.pop('snapshot_incomplete', None)
                self._bracket_sync_depth -= 1
                if previous_owner is None:
                    self._bracket_sync_threads.pop(threading.get_ident(), None)
                else:
                    self._bracket_sync_threads[threading.get_ident()] = previous_owner
                owners = set()
                if not self._bracket_sync_depth:
                    owners = getattr(self, '_bracket_synced_strategies', set())
                    self._bracket_synced_strategies = set()
                deferred = set()
                if not self._bracket_sync_depth:
                    deferred = getattr(self, '_bracket_deferred_events', set())
                    self._bracket_deferred_events = set()
            # Apply all cumulative rows before deciding whether an exit is live.
            for parent_id in tuple(self._bracket_meta):
                parent = self.get_tracked_order(parent_id)
                if parent is not None and (parent_id in deferred or any(
                        self.order_belongs_to_local_strategy(parent, name) for name in owners)):
                    self._maybe_spawn_bracket_children(parent)

    def _handle_bracket_child_fill(self, child: Order):
        parent_id = self._bracket_parent_by_child_id.get(child.identifier)
        parent = self.get_tracked_order(parent_id) if parent_id else None
        if parent is not None:
            self._maybe_spawn_bracket_children(parent)

    def _handle_pre_existing_order(self, order):
        """Handle orders that existed before strategy started."""
        try:
            # Process as new order first, then handle final state
            if self._first_iteration:
                if order.status.lower() == "fill":
                    self._process_trade_event(order, self.NEW_ORDER)
                    price = getattr(order, 'avg_fill_price', None)
                    quantity = getattr(order, 'filled_quantity', None) or getattr(order, 'quantity', None)
                    if price and quantity:
                        self._process_trade_event(order, self.FILLED_ORDER, price=price, filled_quantity=quantity, multiplier=order.asset.multiplier if order.asset else 1)
                elif order.status.lower() == "canceled":
                    self._process_trade_event(order, self.NEW_ORDER)
                    self._process_trade_event(order, self.CANCELED_ORDER)
                elif order.status.lower() == "error":
                    self._process_trade_event(order, self.NEW_ORDER) 
                    self._process_trade_event(order, self.ERROR_ORDER)
                else:
                    # Just process as new
                    self._process_trade_event(order, self.NEW_ORDER)
            else:
                # Not first iteration, just add as new
                self._process_new_order(order)
        except Exception as e:
            self.logger.error(f"Error handling pre-existing order {order.identifier}: {e}")

    # ========== Streaming Event Handlers ==========

    def _handle_order_update(self, data):
        """Handle order update from streaming."""
        try:
            # Process streaming order updates
            
            # Stream can deliver a single dict or a list of dicts
            payloads = data if isinstance(data, list) else [data]
            for item in payloads:
                # Check if item is actually a dict
                if not isinstance(item, dict):
                    self.logger.debug(f"Unexpected order item type: {type(item)}")
                    continue
                
                # Extract the actual order data from the wrapper
                # Format is {'action': 1, 'data': {...actual order data...}}
                order_data = item.get('data', item)  # Use item itself if no 'data' key
                if order_data.get("accountId") not in (None, self.account_id):
                    continue

                # Process order data from streaming
                order = self._convert_broker_order_to_lumibot_order(order_data)
                if order is not None:
                    # KEY FIX: Detect status changes and dispatch lifecycle events
                    self._detect_and_dispatch_order_changes(order)
                    self.logger.debug(f"Order update processed: {order.identifier} -> {order.status}")
        except Exception as e:
            self.logger.error(f"Error handling order update: {e}", exc_info=True)

    def _handle_position_update(self, data):
        """Cache account totals; strategy positions remain owned by core fill/sync logic."""
        payloads = data if isinstance(data, list) else [data]
        for item in payloads:
            if not isinstance(item, dict):
                continue
            item = item.get("data", item)
            if item.get("accountId") not in (None, self.account_id):
                continue
            position = self._convert_broker_position_to_lumibot_position(item)
            if position is None:
                continue
            if not position.quantity:
                self._positions_cache.pop(position.asset, None)
            else:
                self._positions_cache[position.asset] = position

    def _handle_trade_update(self, data):
        """Reconcile unique provider executions with cumulative order updates."""
        from types import SimpleNamespace
        payloads = data if isinstance(data, list) else [data]
        for item in payloads:
            if not isinstance(item, dict):
                continue
            trade = item.get("data", item)
            if trade.get("voided"):
                self.logger.warning("Provider reported a voided execution; account reconciliation required")
                continue
            if trade.get("accountId") not in (None, self.account_id):
                continue
            order_id = str(trade.get("orderId"))
            with self._order_observation():
                order = self.get_tracked_order(order_id)
                if order is None or trade.get("id") is None:
                    continue
                if (hasattr(order, '_projectx_submission_terms')
                        and getattr(order, '_projectx_provider_id', None) is None):
                    # A trade has no exact tag/terms receipt with which to bind
                    # an unresolved local identifier to the provider's ID.
                    continue
                wire = getattr(order, '_projectx_submission_wire', None)
                if wire is not None and (
                        ('contractId' in trade and trade['contractId'] != wire['contract_id'])
                        or ('side' in trade and (type(trade['side']) is not int or trade['side'] != wire['side']))):
                    order._projectx_reconciliation_trade = dict(trade)
                    order.submission_outcome['reconciliation_required'] = True
                    order.error = 'Trade receipt contradicts the bound order identity'
                    continue
                price, size = trade.get("price"), trade.get("size")
                if price is None or size is None or float(size) <= 0:
                    continue
                reports = self._execution_reports.setdefault(order_id, {})
                if trade["id"] in reports:
                    continue
                reports[trade["id"]] = trade
                total = sum(float(row["size"]) for row in reports.values())
                notional = sum(float(row["size"]) * float(row["price"]) for row in reports.values())
                # Fees remain provider facts even when an order update arrived first.
                order.trade_cost = sum(float(row.get("fees") or 0) for row in reports.values())
                snapshot = SimpleNamespace(identifier=order_id, filled_quantity=total,
                    quantity=order.quantity, avg_fill_price=notional / total,
                    status="fill" if total >= float(order.quantity) else "partial_fill")
                self._dispatch_status_change(order, snapshot)
        self._update_positions_cache()

    def _handle_account_update(self, data):
        """Handle account update from streaming."""
        try:
            # Account updates may be dict or list; keep last dict seen
            if isinstance(data, list):
                for item in data:
                    if isinstance(item, dict):
                        self.account_info = item
            elif isinstance(data, dict):
                self.account_info = data
            self.logger.debug("Account update received")
        except Exception as e:
            self.logger.error(f"Error handling account update: {e}")

    def _add_subscriber(self, subscriber):
        """Override to sync orders when a strategy is added."""
        super()._add_subscriber(subscriber)
    # No adapter-level sync; core Broker handles first-iteration lifecycle
