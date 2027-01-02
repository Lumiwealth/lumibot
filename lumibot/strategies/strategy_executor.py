import re
from lumibot.tools.shared_market_calendars import get_market_calendar
import math
import os
import time
from contextlib import contextmanager
from functools import wraps
from queue import Empty, Queue
from threading import Event, Lock, RLock, Thread, current_thread

from lumibot._lazy_imports import LazyLogger, LazyModule, lazy_class

_telemetry = LazyModule("lumibot.tools.backtest_telemetry")

logger = LazyLogger(__name__)

# Warn when a single on_trading_iteration blocks for longer than this; long
# iterations delay cancel/deadline checks that still live only inside the scan
# loop. Fill/hedge callbacks use a priority drain path and are not gated on the
# scan finishing.
_ITERATION_OVERRUN_WARN_SECONDS = 120.0

# Events that must wake the live order-management loop immediately (hedges,
# cancels, errors). NEW_ORDER is intentionally excluded so startup floods do not
# thrash the wakeup event.
_PRIORITY_TRADE_EVENTS = frozenset({"fill", "partial_fill", "canceled", "error"})

# How often the OTIM thread drains the event queue while a live user scan runs.
_PRIORITY_DRAIN_INTERVAL_SECONDS = 0.05


def should_hold_trade_event_for_sync(*, hold_trade_events: bool, is_backtesting: bool, type_event: str) -> bool:
    """Re-export: see lumibot.brokers.trade_event_priority."""
    from lumibot.brokers.trade_event_priority import should_hold_trade_event_for_sync as _impl

    return _impl(
        hold_trade_events=hold_trade_events,
        is_backtesting=is_backtesting,
        type_event=type_event,
    )

pd = LazyModule("pandas")
mcal = LazyModule("pandas_market_calendars")
Asset = lazy_class("lumibot.entities", "Asset")
datetime = lazy_class("datetime", "datetime")
timedelta = lazy_class("datetime", "timedelta")
timezone = lazy_class("datetime", "timezone")
Order = lazy_class("lumibot.entities", "Order")
Decimal = lazy_class("decimal", "Decimal")

SNAPSHOT_CAPTURE_THROTTLE_SECONDS = 1.9
CLOSED_MARKET_PREPARATION_EVENT = "closed_market_prepare"


class ClosedMarketOrderMutationError(RuntimeError):
    """Raised when strategy code tries to mutate broker orders during data preparation."""


def _default_pytz():
    from lumibot.constants import LUMIBOT_DEFAULT_PYTZ

    return LUMIBOT_DEFAULT_PYTZ


def get_trading_days(*args, **kwargs):
    from lumibot.tools import get_trading_days as _get_trading_days

    return _get_trading_days(*args, **kwargs)


def _scheduled_run_timing_class():
    from lumibot.strategies.scheduled_timing import ScheduledRunTiming

    return ScheduledRunTiming


def _truthy(value):
    return str(value or "").strip().lower() in {"1", "true", "yes", "y", "on"}


def _int_env(name, default):
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def staticdecorator(func):
    return func.__get__("")


def _append_locals(func):
    from lumibot.tools.decorators import append_locals

    return append_locals(func)


def _getfullargspec(*args, **kwargs):
    import inspect

    return inspect.getfullargspec(*args, **kwargs)


def _callable_positional_arg_names(func):
    if hasattr(func, "__wrapped__"):
        return None
    code = getattr(func, "__code__", None)
    if code is None:
        return None
    return code.co_varnames[:code.co_argcount]


def _format_exc():
    import traceback

    return traceback.format_exc()


def build_price_ladder(*args, **kwargs):
    from lumibot.tools.smart_limit_utils import build_price_ladder as _impl

    return _impl(*args, **kwargs)


def compute_final_price(*args, **kwargs):
    from lumibot.tools.smart_limit_utils import compute_final_price as _impl

    return _impl(*args, **kwargs)


def compute_final_price_from_mid(*args, **kwargs):
    from lumibot.tools.smart_limit_utils import compute_final_price_from_mid as _impl

    return _impl(*args, **kwargs)


def compute_mid(*args, **kwargs):
    from lumibot.tools.smart_limit_utils import compute_mid as _impl

    return _impl(*args, **kwargs)


def infer_tick_size(*args, **kwargs):
    from lumibot.tools.smart_limit_utils import infer_tick_size as _impl

    return _impl(*args, **kwargs)


def round_to_tick(*args, **kwargs):
    from lumibot.tools.smart_limit_utils import round_to_tick as _impl

    return _impl(*args, **kwargs)


class StrategyExecutor(Thread):
    # Trading events flags
    NEW_ORDER = "new"
    CANCELED_ORDER = "canceled"
    FILLED_ORDER = "fill"
    PARTIALLY_FILLED_ORDER = "partial_fill"
    ERROR_ORDER = "error"

    def __init__(self, strategy):
        super(StrategyExecutor, self).__init__()
        self.daemon = True
        self.stop_event = Event()
        self.lock = Lock()
        self.queue = Queue()
        self.priority_queue = Queue()
        self._event_drain_lock = RLock()
        self._smart_limit_lock = RLock()
        self._graceful_exit_lock = RLock()
        self._exiting = False
        self._smart_limit_pending_replacements = {}
        self._live_iteration_callbacks_ready = False

        self.strategy = strategy
        self._strategy_context = None
        self.broker = self.strategy.broker
        self.result = {}
        self._in_trading_iteration = False

        # Store any exception that occurs during execution
        self.exception = None
        self._run_once_requested = False
        self._run_once_user_iteration_ran = False
        self._run_once_closed_market_preparation = False
        self._run_once_market_open_override = None
        strategy_logger = getattr(self.strategy, "logger", logger)
        self._scheduled_timing = None
        self._scheduled_timing_logger = strategy_logger

        # APScheduler is only needed for continuous live loops and explicit cron callbacks.
        # Scheduled run_once deployments skip it, so create it lazily.
        self.scheduler = None
        self._scheduler_job_executor = None

        # Initialize a target count and a current count for cron jobs to 0.
        # These are used to determine when to execute the on_trading_iteration method.
        self.cron_count_target = 0
        self.cron_count = 0

        # Create an Event object for the check queue stop event.
        self.check_queue_stop_event = Event()
        # Priority wake for fill/cancel/error events so check_queue does not sleep
        # a full 0.5s while a hedge is waiting.
        self._queue_wakeup = Event()

        # Keep track of Abrupt Closing method execution
        self.abrupt_closing = False

        # Keep track of when LifCycle methods should be called.  This is important for Live trading sessions that
        # run over multiple days and need to call the lifecycle methods at the correct time.
        self.lifecycle_last_date = {
            "after_market_closes": None,
            "before_market_opens": None,
            "before_market_closes": None,
        }

        self._market_closed_logged = False  # Track if closed message was logged

        # Cache for market type detection to avoid repeated expensive calendar lookups
        self._market_type_cache = {}

        # Backtests can run millions of iterations; per-iteration "heartbeat" logs dominate runtime
        # when the sink is stdout/CloudWatch. Keep them opt-in during backtesting.
        self._log_iteration_heartbeat = True
        if self.broker.IS_BACKTESTING_BROKER:
            self._log_iteration_heartbeat = os.environ.get("BACKTESTING_LOG_ITERATION_HEARTBEAT", "").lower() == "true"

        # Backtests can also spend significant CPU time capturing locals from user lifecycle methods.
        # Keep locals capture opt-in during backtesting; portfolio value/cash/positions are still
        # recorded via trace_stats even when locals are not captured.
        self._capture_locals = True
        if self.broker.IS_BACKTESTING_BROKER:
            self._capture_locals = os.environ.get("BACKTESTING_CAPTURE_LOCALS", "").lower() == "true"

        self._on_trading_iteration_callable = (
            _append_locals(self.strategy.on_trading_iteration)
            if self._capture_locals
            else self.strategy.on_trading_iteration
        )

    def _create_scheduler(self):
        from apscheduler.executors.pool import ThreadPoolExecutor
        from apscheduler.jobstores.memory import MemoryJobStore
        from apscheduler.schedulers.background import BackgroundScheduler

        job_stores = {"default": MemoryJobStore(), "On_Trading_Iteration": MemoryJobStore()}
        self._scheduler_job_executor = ThreadPoolExecutor()
        return BackgroundScheduler(jobstores=job_stores, executors={"default": self._scheduler_job_executor})

    def ensure_scheduler(self):
        if self.scheduler is None:
            self.scheduler = self._create_scheduler()
        return self.scheduler

    def _get_scheduled_timing(self):
        if self._scheduled_timing is None:
            self._scheduled_timing = _scheduled_run_timing_class()(logger=self._scheduled_timing_logger)
        return self._scheduled_timing

    @staticmethod
    def _scheduled_exact_enabled():
        return _truthy(os.environ.get("LUMIBOT_SCHEDULED_EXECUTION")) and bool(
            os.environ.get("LUMIBOT_SCHEDULED_TARGET_RUN_AT")
        )

    def _scheduled_now_utc(self):
        return datetime.now(timezone.utc)

    @staticmethod
    def _scheduled_iso(value):
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _scheduled_record_timing(self, **fields):
        if not _truthy(os.environ.get("LUMIBOT_SCHEDULED_EXECUTION")):
            return
        self._get_scheduled_timing().record(**fields)

    def _scheduled_write_timing(self):
        if self._scheduled_timing is not None:
            self._scheduled_timing.write()

    def _scheduled_wait_until_target(self):
        if not self._scheduled_exact_enabled():
            return True
        return self._get_scheduled_timing().wait_until_target(
            now_utc=self._scheduled_now_utc,
            monotonic=time.monotonic,
            sleep=time.sleep,
            log_message=self.strategy.log_message,
        )

    def _scheduled_drain_after_iteration(self):
        self._get_scheduled_timing().drain_after_iteration(
            stop_event=self.stop_event,
            process_queue=self._process_run_once_work,
            pending_work=self._scheduled_pending_work,
            work_timeout_seconds=self._scheduled_work_timeout_seconds,
            now_utc=self._scheduled_now_utc,
            monotonic=time.monotonic,
            sleep=time.sleep,
        )

    def _run_once_active_orders(self):
        get_active = getattr(self.broker, "get_active_tracked_orders", None)
        if callable(get_active):
            orders = get_active(strategy=self.strategy.name)
            # is_active can be true on a terminal parent because it has resting
            # bracket children. Those children must not prolong the entry ladder.
            return [order for order in orders if not order.is_filled() and not order.is_canceled()]
        get_tracked = getattr(self.broker, "get_tracked_orders", None)
        if callable(get_tracked):
            return [order for order in get_tracked(self.strategy.name) if order.is_active()]
        return []

    def _scheduled_pending_work(self):
        """Only runtime-managed work blocks exit; passive broker orders do not."""
        pending = {}
        submissions = getattr(self.broker, "_orders_queue", None)
        # qsize/empty miss a dequeued submission whose broker request is still running.
        unfinished = getattr(submissions, "unfinished_tasks", 0)
        if unfinished:
            pending["broker_submissions"] = unfinished
        for order in self._run_once_active_orders():
            if order.order_type == Order.OrderType.SMART_LIMIT and order.smart_limit is not None:
                pending["smart_limit_orders"] = pending.get("smart_limit_orders", 0) + 1
            elif str(order.status).lower() in {"cancelling", "pending_cancel", "pending_replace", "unprocessed"}:
                pending["broker_transitions"] = pending.get("broker_transitions", 0) + 1
        queued_callbacks = self.queue.qsize() + self.priority_queue.qsize()
        replacements = getattr(self, "_smart_limit_pending_replacements", {})
        if replacements:
            pending["smart_limit_replacements"] = len(replacements)
        if queued_callbacks:
            pending["order_callbacks"] = queued_callbacks
        return pending

    def _scheduled_work_timeout_seconds(self):
        """Allow configured SmartLimit lifetimes plus bounded broker-response grace."""
        timeout = 300.0
        for order in self._run_once_active_orders():
            config = getattr(order, "smart_limit", None)
            if order.order_type != Order.OrderType.SMART_LIMIT or config is None:
                continue
            duration = (
                max(config.get_step_count() - 1, 0) * max(config.get_step_seconds(), 1)
                + max(config.get_final_hold_seconds(), 0)
            )
            timeout = max(timeout, duration + 300.0)
        return timeout

    def _process_run_once_work(self):
        # run_once does not start the continuous live check_queue worker. It
        # must advance native SmartLimit ladders itself until they are terminal.
        self.process_queue()
        if callable(getattr(self.broker, "get_active_tracked_orders", None)) or callable(
            getattr(self.broker, "get_tracked_orders", None)
        ):
            self._process_smart_limit_orders()
        self.process_queue()

    @staticmethod
    def _scheduled_target_event():
        if not _truthy(os.environ.get("LUMIBOT_SCHEDULED_EXECUTION")):
            return ""
        return str(os.environ.get("LUMIBOT_SCHEDULED_TARGET_EVENT") or "").strip().lower()

    @contextmanager
    def _block_broker_order_mutations(self):
        """Block supported broker order mutation APIs for a preparation-only lifecycle."""
        blocked_names = (
            "submit_order",
            "submit_orders",
            "_submit_order",
            "_submit_orders",
            "cancel_order",
            "cancel_orders",
            "_cancel_order",
            "_cancel_orders",
            "modify_order",
            "_modify_order",
        )
        missing = object()
        original_instance_values = {}

        def blocked(*_args, **_kwargs):
            raise ClosedMarketOrderMutationError(
                "Broker order mutations are disabled during closed-market preparation"
            )

        for name in blocked_names:
            original_instance_values[name] = self.broker.__dict__.get(name, missing)
            setattr(self.broker, name, blocked)
        try:
            yield
        finally:
            for name, original in original_instance_values.items():
                if original is missing:
                    self.broker.__dict__.pop(name, None)
                else:
                    setattr(self.broker, name, original)

    def _scheduled_regular_equity_market_open_precheck(self, market):
        if getattr(self.broker, "name", None) != "alpaca":
            return None
        if str(market or "").upper() not in {"NASDAQ", "NYSE", "STOCK"}:
            return None
        try:
            now = self._scheduled_now_utc()
            if now.weekday() >= 5:
                return False
            seconds = now.hour * 3600 + now.minute * 60 + now.second
            # Safe UTC bounds for US equities across DST/standard time:
            # market can never be open before 13:30 UTC or at/after 21:00 UTC.
            if seconds < 13 * 3600 + 30 * 60 or seconds >= 21 * 3600:
                return False
        except Exception:
            return None
        return None

    def _initialize_live_market_calendars_for_run_once(self):
        market = self.broker.market
        self._run_once_market_open_override = None
        if market == "24/7":
            return
        if not self._scheduled_exact_enabled():
            market_open_precheck = self._scheduled_regular_equity_market_open_precheck(market)
            if market_open_precheck is False:
                self._run_once_market_open_override = False
                return
        try:
            self._initialize_live_market_calendars(market, now_utc=self._scheduled_now_utc())
        except Exception as e:
            if hasattr(self.strategy, "logger"):
                self.strategy.logger.warning(f"Could not initialize live market calendar: {e}")

    def _initialize_live_market_calendars(self, market, now_utc=None):
        """Initialize a bounded live calendar that covers the current session."""
        now = now_utc or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        else:
            now = now.astimezone(timezone.utc)

        buffer = timedelta(days=14)
        self.broker.initialize_market_calendars(
            get_trading_days(
                market=market,
                start_date=now - buffer,
                end_date=now + buffer + timedelta(days=1),
                tzinfo=_default_pytz(),
            )
        )

    def _is_continuous_market(self, market_name):
        """
        Determine if a market trades continuously (24/7 or near-24/7) by checking its trading schedule.
        
        This method uses pandas_market_calendars to check actual trading hours and caches results
        to avoid expensive repeated lookups during backtesting.
        
        Args:
            market_name (str): Name of the market (e.g., 'NYSE', 'us_futures', '24/7')
            
        Returns:
            bool: True if market trades continuously (>=20 hours per day), False otherwise
        """
        if market_name in self._market_type_cache:
            return self._market_type_cache[market_name]

        try:
            # Special cases that are definitely continuous
            if market_name == "24/7":
                self._market_type_cache[market_name] = True
                return True

            cal = get_market_calendar(market_name, mcal.get_calendar)

            # Sample ~1.5 weeks so we can observe weekend gaps as well as daily spans.
            reference_day = pd.Timestamp('2025-01-13', tz='UTC')  # Monday
            schedule = cal.schedule(
                start_date=(reference_day - timedelta(days=3)),
                end_date=(reference_day + timedelta(days=7)),
            )

            if schedule.empty:
                self._market_type_cache[market_name] = False
                return False

            durations = schedule["market_close"] - schedule["market_open"]
            avg_duration = durations.mean()
            duration_hours = avg_duration.total_seconds() / 3600 if avg_duration is not pd.NaT else 0

            # Detect long breaks (weekends/maintenance) between sessions.
            if len(schedule) >= 2:
                next_opens = schedule["market_open"].iloc[1:].reset_index(drop=True)
                prev_closes = schedule["market_close"].iloc[:-1].reset_index(drop=True)
                gaps = (next_opens - prev_closes)
                max_gap = gaps.max()
                gap_hours = max_gap.total_seconds() / 3600 if isinstance(max_gap, pd.Timedelta) else 0
            else:
                gap_hours = 0

            # Treat as continuous only if it runs >=20h *and* has no multi-hour gaps (>=6h) between sessions.
            is_continuous = (duration_hours >= 20.0) and (gap_hours < 6.0)

            self._market_type_cache[market_name] = is_continuous
            return is_continuous

        except Exception as e:
            # If we can't determine market type, default to non-continuous for safety
            # Log the error for debugging
            if hasattr(self, 'strategy') and hasattr(self.strategy, 'logger'):
                self.strategy.logger.warning(f"Could not determine market type for {market_name}: {e}")

            self._market_type_cache[market_name] = False
            return False

    @property
    def name(self):
        return self.strategy._name

    @property
    def should_continue(self):
        return not self.stop_event.is_set()

    def check_queue(self):
        # Define a function that checks the queue and processes the queue. This is run continuously in a separate
        # thread in live. Priority fill/cancel events set `_queue_wakeup` so we do
        # not wait a full half-second while a hedge is pending.
        while not self.check_queue_stop_event.is_set():
            try:
                self.process_queue()
            except Empty:
                pass
            try:
                self._process_smart_limit_orders()
            except Exception as exc:
                self.strategy.logger.error(f"SMART_LIMIT processing failed: {exc}")
            timeout = 0.1 if self._in_trading_iteration else 0.5
            self._queue_wakeup.wait(timeout=timeout)
            self._queue_wakeup.clear()

    def safe_sleep(self, sleeptime):
        # This method should only be run in back testing. If it's running during live, something has gone wrong.

        if self.broker.IS_BACKTESTING_BROKER:
            self.process_queue()
            update_payload = self._build_backtest_progress_payload()
            advance = getattr(self.broker, "_advance_checking_resting_orders", None)
            if callable(advance):
                # Resting stops and limits are checked on every loaded bar the clock passes.
                advance(sleeptime, self.strategy, after_event=self.process_queue, **update_payload)
            else:
                self.broker._update_datetime(sleeptime, **update_payload)
        else:
            # live: actually sleep
            time.sleep(sleeptime)

    def _build_backtest_progress_payload(self):
        """Build the optional progress/logging payload for backtests.

        Keep this work out of the main loop when both the progress bar and file logging are disabled.
        When file logging is enabled, only serialize positions/orders near the logging boundary.
        """
        data_source = getattr(self.broker, "data_source", None)
        if data_source is None:
            return {}

        show_progress = bool(getattr(data_source, "_show_progress_bar", False))
        log_progress = bool(getattr(data_source, "log_backtest_progress_to_file", False))
        if not show_progress and not log_progress:
            return {}

        cash_value = getattr(self.strategy, "cash", None)
        # Progress logging runs before advancing the backtest clock. It must not
        # force a fresh portfolio valuation because valuation can trigger price
        # lookups at data edges and block simulated time advancement.
        portfolio_value = getattr(self.strategy, "portfolio_value", None)
        if portfolio_value is None:
            portfolio_value = getattr(self.strategy, "_portfolio_value", None)
        if portfolio_value is None:
            portfolio_value = cash_value

        payload = {
            "cash": cash_value,
            "portfolio_value": portfolio_value,
        }

        should_capture_snapshot = log_progress
        if should_capture_snapshot:
            try:
                last_logging_time = getattr(data_source, "_last_logging_time", None)
                if last_logging_time is not None:
                    # Stay just under the data-source ~2s logging cadence so we do not miss the boundary.
                    should_capture_snapshot = (
                        datetime.now() - last_logging_time
                    ).total_seconds() >= SNAPSHOT_CAPTURE_THROTTLE_SECONDS
            except Exception:
                should_capture_snapshot = True

        if not should_capture_snapshot:
            return payload

        payload["initial_budget"] = getattr(self.strategy, "_initial_budget", None)
        payload["positions"] = None
        payload["orders"] = None

        def _safe_minimal_payload(items):
            minimal_items = []
            for item in items:
                try:
                    minimal_items.append(item.to_minimal_dict())
                except Exception:
                    continue
            return minimal_items or None

        try:
            positions = self.strategy.get_positions()
            payload["positions"] = _safe_minimal_payload(positions) if positions else None

            active_orders = None
            get_active = getattr(self.broker, "get_active_tracked_orders", None)
            if callable(get_active):
                try:
                    active_orders = get_active(strategy=self.strategy.name)
                except Exception:
                    active_orders = None

            if active_orders is None:
                orders = self.broker.get_tracked_orders(strategy=self.strategy.name)
                active_orders = [o for o in orders if o.is_active()] if orders else []
            payload["orders"] = _safe_minimal_payload(active_orders) if active_orders else None
        except Exception:
            return payload
        return payload

    def sync_broker(self):
        # Log that we are syncing the broker.
        self.strategy.logger.debug("Syncing the broker.")

        # Only audit the broker positions during live trading.
        if self.broker.IS_BACKTESTING_BROKER:
            return

        # Nothing can have changed at the broker since the last good order-list and
        # account read (see Broker.idle_read_skip_age for the safety rules): skip both.
        idle_age = self.broker.idle_read_skip_age(self.strategy) if hasattr(self.broker, "idle_read_skip_age") else None
        if idle_age is not None:
            self.strategy.logger.debug(f"[IdleRead] order list and account served from reads {idle_age:.1f} s old")
            return

        # Ensure that the orders are submitted to the broker before auditing.
        # Short sleeps: a tight spin here holds the GIL and slows the order and
        # fill threads it is waiting for (seen as a ~0.7 s pause after a live fill).
        orders_queue_len = len(self.broker._orders_queue.queue)
        while orders_queue_len > 0:
            time.sleep(0.002)
            orders_queue_len = len(self.broker._orders_queue.queue)

        # Traps all new trade/order notifications to list broker._held_trades
        # Trapped at the broker._process_trade_event method
        self.broker._hold_trade_events = True

        try:
            # Get the snapshot.
            # If the _held_trades list is not empty, process these and then snapshot again
            # ensuring that the lumibot broker and the real broker should match.
            held_trades_len = 1
            cash_broker_max_retries = 3
            cash_broker_retries = 0
            orders_broker = []
            positions_broker = []
            while held_trades_len > 0:
                # Snapshot for the broker and lumibot:
                self.strategy
                try:
                    broker_balances = self.broker._get_balances_at_broker(self.strategy.quote_asset, self.strategy)
                except Exception as balance_exc:
                    # Gracefully handle rate-limit style failures by falling back to cached values when available
                    status_code = getattr(balance_exc, "status_code", None)
                    message = str(balance_exc)
                    cached_balances = getattr(self.broker, "_cached_balances", None)

                    if status_code == 429 or "rate limit" in message.lower():
                        if cached_balances is not None:
                            self.strategy.logger.warning(
                                "Broker balance refresh hit rate limit; using cached values and continuing"
                            )
                            broker_balances = cached_balances
                        else:
                            self.strategy.logger.warning(
                                "Broker balance refresh hit rate limit and no cached value is available; retrying"
                            )
                            broker_balances = None
                    else:
                        # Unexpected failure follows legacy retry path
                        self.strategy.logger.warning(
                            f"Broker balance refresh failed with {balance_exc}; retrying"
                        )
                        broker_balances = None

                if broker_balances is None:
                    if cash_broker_retries < cash_broker_max_retries:
                        self.strategy.logger.info("Unable to get cash from broker, trying again.")
                        cash_broker_retries += 1
                        continue
                    else:
                        self.strategy.logger.info(
                            f"Unable to get the cash balance after {cash_broker_max_retries} "
                            f"tries; leaving last known cash and portfolio values unchanged."
                        )
                        break
                else:
                    cash_balance = broker_balances[0]
                    portfolio_value = broker_balances[2]
                    if cash_balance is not None:
                        self.strategy._set_cash_position(cash_balance)
                    if portfolio_value is not None:
                        self.strategy.portfolio_value = portfolio_value
                    cash_str = f"${float(cash_balance):.2f}" if cash_balance is not None else "N/A"
                    portfolio_str = f"${float(portfolio_value):.2f}" if portfolio_value is not None else "N/A"
                    self.strategy.logger.debug(f"Got Cash Balance: {cash_str}, Portfolio: {portfolio_str}")


                held_trades_len = len(self.broker._held_trades)
                if held_trades_len > 0:
                    self.broker._hold_trade_events = False
                    self.broker.process_held_trades()
                    self.broker._hold_trade_events = True

            # POSITIONS
            # Update Lumibot positions to match broker positions.
            # Any new trade notifications will not affect the sync as they
            # are being held pending the completion of the sync.
            pos_started_at = time.monotonic()
            pos_epoch_before = getattr(self.broker, "_order_activity_epoch", 0)
            pos_iteration_before = getattr(self.broker, "_live_iteration_id", 0)
            pos_cache_epoch_before = getattr(self.broker, "_live_position_cache_epoch", 0)
            self.broker.sync_positions(self.strategy)
            if self._in_trading_iteration:
                record_refresh = getattr(self.broker, "_record_live_positions_refresh", None)
                if callable(record_refresh):
                    record_refresh(
                        self.strategy,
                        epoch_before=pos_epoch_before,
                        iteration_before=pos_iteration_before,
                        cache_epoch_before=pos_cache_epoch_before,
                        refreshed_at=pos_started_at,
                    )

            # Use the broker's normalization/reconciliation owner. The former
            # duplicate executor path restored an order's requested quantity as its
            # executed quantity and charged cash already included in the snapshot.
            ord_started_at = time.monotonic()
            ord_epoch_before = getattr(self.broker, "_order_activity_epoch", 0)
            ord_iteration_before = getattr(self.broker, "_live_iteration_id", 0)
            ord_cache_epoch_before = getattr(self.broker, "_live_order_cache_epoch", 0)
            self.broker.sync_orders(self.strategy)
            if self._in_trading_iteration:
                record_order_refresh = getattr(self.broker, "_record_live_orders_refresh", None)
                if callable(record_order_refresh):
                    record_order_refresh(
                        self.strategy,
                        epoch_before=ord_epoch_before,
                        iteration_before=ord_iteration_before,
                        cache_epoch_before=ord_cache_epoch_before,
                        refreshed_at=ord_started_at,
                    )
        finally:
            self.broker._invalidate_order_caches()
            self.broker._hold_trade_events = False
            self.broker.process_held_trades()

    @staticmethod
    def _index_orders_by_identifier(orders: list[Order]) -> dict:
        orders_by_identifier = {}
        for order in orders:
            identifier = order.identifier
            existing = orders_by_identifier.get(identifier)
            if existing is None:
                orders_by_identifier[identifier] = order
            elif isinstance(existing, list):
                existing.append(order)
            else:
                orders_by_identifier[identifier] = [existing, order]
        return orders_by_identifier

    @staticmethod
    def _get_all_order_identifiers(orders_broker: list[Order]) -> set:
        """
        Extract all order identifiers from a list of broker orders.

        This function iterates through each order in orders_broker once,
        collecting both the main order identifiers and their child order
        identifiers into a single set.

        Parameters
        ----------
        orders_broker : list
            A list of Order objects from the broker

        Returns
        -------
        set
            A set containing all unique order identifiers
        """
        broker_identifiers = set()
        for order in orders_broker:
            if order is not None:  # Defensive check for None orders
                broker_identifiers.add(order.identifier)
                for child_order in order.child_orders:
                    broker_identifiers.add(child_order.identifier)
        return broker_identifiers

    def add_event(self, event_name, payload):
        if event_name in _PRIORITY_TRADE_EVENTS:
            self.priority_queue.put((event_name, payload))
            self._queue_wakeup.set()
        else:
            self.queue.put((event_name, payload))

    def process_event(self, event, payload, skip_first_iteration_events=True):
        # Log that we are processing an event.
        if self.strategy.logger.isEnabledFor(10):
            self.strategy.logger.debug(f"Processing event: {event}, payload: {payload}")

        # If it's the first iteration, we don't want to process any events.
        # This is because in this case we are most likely processing events that occurred before the strategy started.
        # Callers draining fills the strategy itself just produced mid-iteration pass False.
        if (
            skip_first_iteration_events
            and not self._live_iteration_callbacks_ready
            and (self.strategy._first_iteration or self.broker._first_iteration)
        ):
            # Reduce noise on startup: log at debug instead of info
            if self.strategy.logger.isEnabledFor(10):
                self.strategy.logger.debug(
                    f"Skipping event {event} because it is the first iteration. Payload: {payload}"
                )

            return

        if event == self.NEW_ORDER:
            # Log that we are processing a new order.
            if self.strategy.logger.isEnabledFor(20):
                self.strategy.logger.info(f"Processing a new order, payload: {payload}")

            self._on_new_order(**payload)

        elif event == self.CANCELED_ORDER:
            # Log that we are processing a canceled order.
            if self.strategy.logger.isEnabledFor(20):
                self.strategy.logger.info(f"Processing a canceled order, payload: {payload}")

            self._on_canceled_order(**payload)

        elif event == self.FILLED_ORDER:
            order = payload["order"]
            price = payload["price"]
            quantity = payload["quantity"]
            multiplier = payload["multiplier"]

            # Parent orders do not affect cash/trades directly; individual child_orders do. Avoid
            # enum conversion overhead for the common case (non-parent orders).
            update_cash = True
            if order.is_parent():
                order_class_value = getattr(order, "order_class", None)
                try:
                    order_class_enum = (
                        Order.OrderClass(order_class_value)
                        if order_class_value is not None
                        else None
                    )
                except ValueError:
                    order_class_enum = None

                if order_class_enum not in (
                    Order.OrderClass.BRACKET,
                    Order.OrderClass.OTO,
                ):
                    update_cash = False

            asset_type = getattr(order.asset, "asset_type", None)

            if (
                update_cash
                and asset_type not in (
                    Asset.AssetType.CRYPTO,
                    Asset.AssetType.CRYPTO_FUTURE,
                    Asset.AssetType.FUTURE,
                    Asset.AssetType.CONT_FUTURE,
                    Asset.AssetType.PREDICTION_CONTRACT,
                )
                and quantity
                and price is not None
            ):
                self.strategy._update_cash(order, quantity, price, multiplier)

            self._on_filled_order(**payload)

        elif event == self.PARTIALLY_FILLED_ORDER:
            order = payload["order"]
            price = payload["price"]
            quantity = payload["quantity"]
            multiplier = payload["multiplier"]

            update_cash = True
            order_class_value = getattr(order, "order_class", None)
            try:
                order_class_enum = (
                    Order.OrderClass(order_class_value)
                    if order_class_value is not None
                    else None
                )
            except ValueError:
                order_class_enum = None

            if order.is_parent() and order_class_enum not in (
                Order.OrderClass.BRACKET,
                Order.OrderClass.OTO,
            ):
                update_cash = False

            asset_type = getattr(order.asset, "asset_type", None)

            if (
                update_cash
                and asset_type not in (
                    Asset.AssetType.CRYPTO,
                    Asset.AssetType.CRYPTO_FUTURE,
                    Asset.AssetType.FUTURE,
                    Asset.AssetType.CONT_FUTURE,
                    Asset.AssetType.PREDICTION_CONTRACT,
                )
                and quantity is not None
                and price is not None
            ):
                self.strategy._update_cash(order, quantity, price, multiplier)

            self._on_partially_filled_order(**payload)

        elif event == self.ERROR_ORDER:                             # <--- handle error
            self.strategy.logger.error(f"Processing an error order, payload: {payload}")
            self._on_error_order(**payload)

        else:
            self.strategy.logger.error(f"Event {event} not recognized. Payload: {payload}")

    def process_queue(self, skip_first_iteration_events=True):
        # PERF: Backtests execute synchronously on one thread; skip acquiring the drain lock
        # and raising two `queue.Empty` exceptions 4x per bar when both queues are empty.
        if (
            self.broker.IS_BACKTESTING_BROKER
            and not self.priority_queue.queue
            and not self.queue.queue
        ):
            return
        # A callback may itself drain newly queued events; keep that reentrant,
        # while preventing the background and iteration workers from overlapping.
        with self._event_drain_lock:
            while True:
                try:
                    event, payload = self.priority_queue.get_nowait()
                except Empty:
                    try:
                        event, payload = self.queue.get_nowait()
                    except Empty:
                        break
                if skip_first_iteration_events:
                    self.process_event(event, payload)
                else:
                    self.process_event(event, payload, skip_first_iteration_events=False)

    def _refresh_smart_limit_order(self, order):
        """Reconcile a mutation's outcome using the broker's normalized reads.

        Streams may be delayed or disconnected. A missing/error response is
        never cancellation confirmation. Follow only broker-provided replacement
        links so an old replaced record cannot authorize a duplicate purchase.
        """
        pull = getattr(self.broker, "_pull_order", None)
        apply = getattr(self.broker, "_apply_direct_order_observation", None)
        if not callable(pull) or not callable(apply):
            return False
        try:
            identifier = order.identifier
            seen = set()
            while identifier is not None and str(identifier) not in seen:
                seen.add(str(identifier))
                observed = pull(identifier, order.strategy)
                if observed is None or str(observed.identifier) != str(identifier):
                    return False
                if observed.status != Order.OrderStatus.REPLACED:
                    break
                identifier = getattr(observed, "replaced_by", None)
            else:
                return False
            if str(order.identifier) != str(observed.identifier):
                order.identifier = observed.identifier
                for child in order.child_orders:
                    child.parent_identifier = order.identifier
            apply(order, observed)
            return True
        except Exception as exc:
            self.strategy.logger.error(f"SMART_LIMIT status refresh failed for {order.identifier}: {exc}")
            return False

    @staticmethod
    def _smart_limit_remaining(order):
        processed = sum((Decimal(str(t.quantity)) for t in order.transactions), Decimal(0))
        filled = max(processed, Decimal(str(getattr(order, "filled_quantity", 0) or 0)))
        return max(Decimal(0), Decimal(str(order.quantity)) - filled)

    @staticmethod
    def _smart_limit_replacement_order(order, quantity):
        """A new remainder has fresh lifecycle state; never reuse a filled object."""
        fields = (
            "strategy", "asset", "side", "quote", "exchange", "time_in_force", "good_till_date", "tag",
            "stop_price", "stop_limit_price", "trail_price", "trail_percent", "secondary_limit_price",
            "secondary_stop_price", "secondary_stop_limit_price", "secondary_trail_price", "secondary_trail_percent",
            "position_side", "position_id", "reduce_only", "order_class",
        )
        values = {field: getattr(order, field, None) for field in fields}
        replacement = Order(**values, quantity=quantity, order_type=Order.OrderType.LIMIT,
                            limit_price=order.limit_price, custom_params=dict(order.custom_params or {}))
        if "client_order_id" in replacement.custom_params:
            replacement.custom_params["client_order_id"] = str(replacement.identifier)
        return replacement

    def _advance_smart_limit_replacement(self, intent, now):
        order, state = intent["order"], intent["order"]._smart_limit_state
        # A submission with an uncertain outcome consumes this attempt. Never
        # create fresh identities until the broker resolves that attempt.
        if intent.get("submission_attempted"):
            return
        interval = getattr(self.broker, "polling_interval", 5)
        interval = max(1, float(interval)) if isinstance(interval, (int, float)) else 5
        if now - intent.get("refresh_at", float("-inf")) < interval:
            return
        intent["refresh_at"] = now
        confirmed = self._refresh_smart_limit_order(order)
        if not order._closed_event.is_set():
            if not intent.get("cancel_requested"):
                try:
                    self.broker.cancel_order(order)
                    intent["cancel_requested"] = True
                except Exception as exc:
                    self.strategy.logger.error(f"SMART_LIMIT cancel failed for {order.identifier}: {exc}")
                confirmed = self._refresh_smart_limit_order(order)
            if not order._closed_event.is_set():
                return
        # A fill may win either replace or cancel. Error/expired/replaced is not
        # an affirmative cancellation of the current live replacement chain.
        if order.is_filled() or str(order.status).lower() not in {"canceled", "cancelled", "cancel"}:
            self._smart_limit_pending_replacements.pop(id(order), None)
            return
        if not confirmed and not callable(getattr(self.broker, "_pull_order", None)):
            # A real stream callback can itself confirm terminal cancellation.
            # Its closed event is sufficient, unlike a copied status string.
            confirmed = order._canceled_event.is_set()
        if not confirmed:
            return
        deadline = state["step_seconds"] * (state["steps"] - 1) + state["final_hold_seconds"]
        remaining = self._smart_limit_remaining(order)
        if remaining <= 0 or now - state["created_at"] >= deadline:
            self._smart_limit_pending_replacements.pop(id(order), None)
            return
        try:
            if intent["multileg"]:
                children = []
                for child in order.child_orders:
                    expected = Decimal(str(child.quantity)) * remaining / Decimal(str(order.quantity))
                    if self._smart_limit_remaining(child) != expected:
                        # Do not duplicate an asymmetrically executed leg while
                        # the package/leg observations are still inconsistent.
                        return
                    children.append(self._smart_limit_replacement_order(child, expected))
                intent["submission_attempted"] = True
                submitted = self.broker.submit_orders(
                    children, is_multileg=True, order_type=intent["order_type"], price=intent["price"],
                )
                replacement = submitted[0] if isinstance(submitted, list) and submitted else submitted
            else:
                replacement = self._smart_limit_replacement_order(order, remaining)
                replacement.limit_price = intent["price"]
                intent["submission_attempted"] = True
                self.broker.submit_order(replacement)
            if replacement is None:
                return
            replacement.smart_limit = order.smart_limit
            replacement.order_type = Order.OrderType.SMART_LIMIT
            replacement._smart_limit_state = dict(state)
            replacement._smart_limit_state.pop("cancel_requested", None)
            if intent["multileg"]:
                replacement._smart_limit_state["multileg_order_type"] = intent["order_type"]
                replacement.limit_price = 0.0 if intent["price"] is None else float(intent["price"])
            self._smart_limit_pending_replacements.pop(id(order), None)
        except Exception as exc:
            self.strategy.logger.error(f"SMART_LIMIT replacement failed for {order.identifier}: {exc}")

    def _process_smart_limit_orders(self):
        if self.broker.IS_BACKTESTING_BROKER:
            return

        with self._smart_limit_lock:
            self._process_smart_limit_orders_locked()

    def _process_smart_limit_orders_locked(self):

        # SMART_LIMIT should only operate on active orders. Scanning the full tracked-order
        # history (which can include large closed/filled histories) in a tight background loop
        # can cause significant allocation churn and high RSS in long-lived workers.
        #
        # Prefer the broker's fast-path active order list when available.
        get_active = getattr(self.broker, "get_active_tracked_orders", None)
        if callable(get_active):
            orders = get_active(strategy=self.strategy.name)
        else:
            orders = [o for o in self.broker.get_tracked_orders(self.strategy.name) if o.is_active()]

        pending = self._smart_limit_pending_replacements
        if not orders and not pending:
            return

        now = time.monotonic()
        # Terminal callbacks remove orders from the active fast path, but a
        # confirmed-cancel remainder still has one pending replacement intent.
        for intent in list(pending.values()):
            self._advance_smart_limit_replacement(intent, now)
        for order in orders:
            smart_limit = getattr(order, "smart_limit", None)
            if smart_limit is None or order.order_type != Order.OrderType.SMART_LIMIT:
                continue
            if order.is_filled() or order.is_canceled():
                continue
            if id(order) in pending:
                continue
            state = getattr(order, "_smart_limit_state", None)
            if state is not None and state.get("cancel_requested"):
                last_refresh = state.get("cancel_refresh_at", float("-inf"))
                interval = getattr(self.broker, "polling_interval", 5)
                interval = max(1, float(interval)) if isinstance(interval, (int, float)) else 5
                if now - last_refresh >= interval:
                    state["cancel_refresh_at"] = now
                    self._refresh_smart_limit_order(order)
                continue
            if str(order.status).lower() in {"cancelling", "pending_cancel", "pending_replace"}:
                # Keep the run alive for broker confirmation without repeatedly
                # canceling/repricing an order whose mutation is already pending.
                interval = getattr(self.broker, "polling_interval", 5)
                interval = max(1, float(interval)) if isinstance(interval, (int, float)) else 5
                if now - getattr(order, "_smart_limit_transition_refresh_at", float("-inf")) >= interval:
                    order._smart_limit_transition_refresh_at = now
                    self._refresh_smart_limit_order(order)
                continue

            state = getattr(order, "_smart_limit_state", None)
            if state is None:
                state = {
                    "created_at": now,
                    "step_index": 0,
                    "steps": max(1, smart_limit.get_step_count()),
                    "step_seconds": max(1, smart_limit.get_step_seconds()),
                    "final_hold_seconds": smart_limit.get_final_hold_seconds(),
                }
                order._smart_limit_state = state
            else:
                # Defensive: older/corrupt state should not crash the executor.
                try:
                    if int(state.get("steps", 0)) <= 0:
                        state["steps"] = max(1, smart_limit.get_step_count())
                    if int(state.get("step_seconds", 0)) <= 0:
                        state["step_seconds"] = max(1, smart_limit.get_step_seconds())
                except Exception:
                    state["steps"] = max(1, smart_limit.get_step_count())
                    state["step_seconds"] = max(1, smart_limit.get_step_seconds())

            elapsed = now - state["created_at"]
            step_index = min(state["steps"] - 1, int(elapsed // state["step_seconds"]))
            final_hold_start = state["step_seconds"] * (state["steps"] - 1)
            interval = getattr(self.broker, "polling_interval", 5)
            interval = max(1, float(interval)) if isinstance(interval, (int, float)) else 5

            if state.get("modify_uncertain"):
                if now < state.get("modify_refresh_at", float("-inf")):
                    continue
                state["modify_refresh_at"] = now + interval
                if not self._refresh_smart_limit_order(order) or not order.is_active():
                    continue
                if str(order.status).lower() in {"pending_cancel", "pending_replace", "cancelling"}:
                    continue
                # A working snapshot can predate the amendment. Never reprice
                # again, but retain the original deadline to cancel that ID.
                if elapsed < final_hold_start + state["final_hold_seconds"]:
                    continue
                state.pop("modify_uncertain")
            if step_index == state["steps"] - 1 and elapsed >= final_hold_start + state["final_hold_seconds"]:
                if now < state.get("cancel_retry_at", float("-inf")):
                    continue
                if state.get("cancel_failures"):
                    # Never send another mutation on a missing or stale read.
                    state["cancel_retry_at"] = now + interval
                    if not self._refresh_smart_limit_order(order) or not order.is_active():
                        continue
                    if (state["cancel_failures"] >= 3 or order.status == Order.OrderStatus.CANCELLING
                            or state.get("cancel_uncertain")):
                        continue
                try:
                    self.broker.cancel_order(order)
                    state["cancel_requested"] = True
                    state["cancel_refresh_at"] = now
                    state.pop("cancel_failures", None)
                    state.pop("cancel_retry_at", None)
                    self._refresh_smart_limit_order(order)
                except Exception as exc:
                    self.strategy.logger.error(f"SMART_LIMIT cancel failed for {order.identifier}: {exc}")
                    # A fill or prior terminal state may have beaten cancel; refresh
                    # immediately before scheduling any retry, and apply bounded
                    # exponential backoff so SMART_LIMIT can never spin on failures.
                    self._refresh_smart_limit_order(order)
                    if order.is_active() and not order.is_filled() and not order.is_canceled():
                        failures = int(state.get("cancel_failures", 0)) + 1
                        state["cancel_failures"] = failures
                        state["cancel_uncertain"] = getattr(
                            exc, "write_outcome_unknown", isinstance(exc, (TimeoutError, ConnectionError))
                        )
                        backoff = min(60.0, interval * (2 ** min(failures - 1, 4)))
                        state["cancel_retry_at"] = now + backoff
                continue

            if step_index == state["step_index"]:
                # On scheduled/streamless runs, live push events are disabled; poll
                # bounded order status so fills are detected without waiting for final_hold.
                stream_disabled = (
                    not getattr(self.broker, "connect_stream", True)
                    or getattr(self.broker, "order_event_state", None) in {"disabled", "polling"}
                )
                if stream_disabled and now - state.get("status_refresh_at", float("-inf")) >= interval:
                    state["status_refresh_at"] = now
                    self._refresh_smart_limit_order(order)
                continue

            state["step_index"] = step_index

            if order.order_class == Order.OrderClass.MULTILEG and order.child_orders:
                quote_data: list[tuple[Order, float | None, float | None]] = []
                for leg in order.child_orders:
                    try:
                        quote = self.strategy.get_quote(leg.asset, quote=leg.quote, exchange=leg.exchange)
                        leg_bid = getattr(quote, "bid", None)
                        leg_ask = getattr(quote, "ask", None)
                    except Exception:
                        leg_bid = None
                        leg_ask = None
                    quote_data.append((leg, leg_bid, leg_ask))

                if any(b is None or a is None or not math.isfinite(b) or not math.isfinite(a)
                       or b < 0 or a <= 0 or b > a for _, b, a in quote_data):
                    if not getattr(order, "_smart_limit_missing_quote_logged", False):
                        self.strategy.log_message(
                            f"[SMART_LIMIT] Missing bid/ask for {order.asset}; keeping last limit.",
                            color="yellow",
                        )
                        order._smart_limit_missing_quote_logged = True
                    continue

                net_best = 0.0
                net_fastest = 0.0
                from lumibot.tools.helpers import get_multileg_quantity_units

                _, ratios = get_multileg_quantity_units(leg.quantity for leg in order.child_orders)
                for (leg, leg_bid, leg_ask), ratio in zip(quote_data, ratios):
                    if leg.is_buy_order():
                        net_best += ratio * float(leg_bid)
                        net_fastest += ratio * float(leg_ask)
                    else:
                        net_best -= ratio * float(leg_ask)
                        net_fastest -= ratio * float(leg_bid)

                tick = infer_tick_size(net_best, net_fastest)
                mid = compute_mid(net_best, net_fastest)
                final_signed = compute_final_price_from_mid(mid, net_fastest, smart_limit.final_price_pct)
                ladder = build_price_ladder(mid, final_signed, smart_limit.get_step_count())
                target_signed = round_to_tick(ladder[step_index], tick, side="buy")

                target_type = "even" if abs(target_signed) < 1e-9 else ("debit" if target_signed > 0 else "credit")
                target_price = abs(target_signed) if target_type != "even" else 0.0
                if target_type == "even" and getattr(self.broker, "name", "").lower() == "tradier":
                    target_price = None

                current_type = state.get("multileg_order_type")
                if current_type is None:
                    current_type = target_type
                    state["multileg_order_type"] = current_type

                if current_type == target_type and target_price is not None and order.limit_price is not None:
                    if abs(float(order.limit_price) - float(target_price)) < 1e-9:
                        continue
                if current_type == target_type and target_type == "even":
                    continue

                should_replace = current_type != target_type
                if not should_replace:
                    try:
                        if target_price is None:
                            should_replace = True
                        else:
                            self.broker.modify_order(order, limit_price=float(target_price))
                            order.limit_price = float(target_price)
                            continue
                    except Exception:
                        should_replace = True

                if should_replace:
                    intent = {"order": order, "price": target_price, "order_type": target_type, "multileg": True}
                    pending[id(order)] = intent
                    self._advance_smart_limit_replacement(intent, now)

                continue

            side = "buy" if order.is_buy_order() else "sell"
            try:
                quote = self.strategy.get_quote(order.asset, quote=order.quote, exchange=order.exchange)
            except Exception:
                quote = None
            bid = getattr(quote, "bid", None)
            ask = getattr(quote, "ask", None)

            from lumibot.tools.smart_limit_utils import extended_session, usable_extended_quote
            if extended_session(order) and not usable_extended_quote(quote):
                # Preserve the resting order and final cancellation deadline.
                continue
            if (bid is None or ask is None or not math.isfinite(bid) or not math.isfinite(ask)
                    or bid < 0 or ask <= 0 or bid > ask):
                if not getattr(order, "_smart_limit_missing_quote_logged", False):
                    self.strategy.log_message(
                        f"[SMART_LIMIT] Missing bid/ask for {order.asset}; keeping last limit.",
                        color="yellow",
                    )
                    order._smart_limit_missing_quote_logged = True
                continue

            tick = infer_tick_size(bid, ask)
            mid = compute_mid(bid, ask)
            final_price = compute_final_price(bid, ask, side, smart_limit.final_price_pct)
            ladder = build_price_ladder(mid, final_price, smart_limit.get_step_count())
            target_price = round_to_tick(ladder[step_index], tick, side=side)

            if order.limit_price is not None and abs(float(order.limit_price) - target_price) < 1e-9:
                continue

            try:
                self.broker.modify_order(order, limit_price=target_price)
                if order.is_active():
                    order.limit_price = target_price
            except Exception as exc:
                if getattr(exc, "write_outcome_unknown", False):
                    # The venue may have accepted the change. Reconcile the
                    # existing identity before any subsequent write.
                    state["modify_uncertain"] = True
                    self._refresh_smart_limit_order(order)
                    continue
                intent = {"order": order, "price": target_price, "order_type": None, "multileg": False}
                pending[id(order)] = intent
                self._advance_smart_limit_replacement(intent, now)

    def stop(self):
        self.stop_event.set()
        self._on_abrupt_closing(KeyboardInterrupt())

    def join(self, timeout=None):
        super(StrategyExecutor, self).join(timeout)

    # =======Decorators===========================

    def _before_lifecycle_method(self):
        self.process_queue()

    def _after_lifecycle_method(self):
        self.process_queue()

    @staticdecorator
    @staticmethod
    def lifecycle_method(func_input):
        @wraps(func_input)
        def func_output(self, *args, **kwargs):
            if self.should_continue:
                self._before_lifecycle_method()
                result = func_input(self, *args, **kwargs)
                self._after_lifecycle_method()

                return result

        return func_output

    @staticdecorator
    @staticmethod
    def event_method(func_input):
        @wraps(func_input)
        def func_output(self, *args, **kwargs):
            if self.should_continue:
                result = func_input(self, *args, **kwargs)
                return result

        return func_output

    @staticdecorator
    @staticmethod
    def trace_stats(func_input):
        @wraps(func_input)
        def func_output(self, *args, **kwargs):
            self.strategy._update_portfolio_value()
            snapshot_before = {}
            if getattr(self, "_capture_locals", False):
                snapshot_before = self.strategy._copy_dict()
            result = func_input(self, *args, **kwargs)
            if func_input.__name__ == "_on_trading_iteration":
                self.strategy._apply_daily_cash_financing_if_needed()
                self.strategy._update_portfolio_value()
            self._trace_stats(self._strategy_context, snapshot_before)
            return result

        return func_output

    def _trace_stats(self, context, snapshot_before):
        if context is None:
            result = {}
        else:
            result = self.strategy.trace_stats(context, snapshot_before)

        result["datetime"] = self.strategy.get_datetime()
        result["portfolio_value"] = self.strategy.portfolio_value  # Fast lookup for portfolio value
        result["cash"] = self.strategy.cash
        result["cash_deposits_total"] = float(getattr(self.strategy, "_cash_deposits_total", 0.0))
        result["cash_withdrawals_total"] = float(getattr(self.strategy, "_cash_withdrawals_total", 0.0))
        result["cash_adjustments_net_total"] = float(getattr(self.strategy, "_cash_adjustments_net_total", 0.0))
        result["cash_financing_enabled"] = bool(getattr(self.strategy, "_cash_financing_enabled", False))
        result["cash_financing_account_mode"] = str(getattr(self.strategy, "_cash_financing_account_mode", "margin"))
        result["cash_financing_credit_total"] = float(getattr(self.strategy, "_cash_financing_credit_total", 0.0))
        result["cash_financing_debit_total"] = float(getattr(self.strategy, "_cash_financing_debit_total", 0.0))
        result["cash_financing_net_total"] = float(getattr(self.strategy, "_cash_financing_net_total", 0.0))
        result["cash_financing_days_accrued"] = int(getattr(self.strategy, "_cash_financing_days_accrued", 0))
        result["cash_financing_events"] = int(getattr(self.strategy, "_cash_financing_events", 0))
        result["cash_financing_last_credit_rate_used"] = getattr(
            self.strategy,
            "_cash_financing_last_credit_rate_used",
            None,
        )
        result["cash_financing_last_debit_rate_used"] = getattr(
            self.strategy,
            "_cash_financing_last_debit_rate_used",
            None,
        )

        # Add positions column
        # PERF: Reuse the serialized minimal positions snapshot while tracked positions
        # and their quantities have not changed (avoids hundreds of thousands of
        # `Asset.to_minimal_dict()` allocations on high-frequency backtests).
        positions = self.strategy.get_positions()
        if not positions:
            result["positions"] = []
        else:
            filled_positions = getattr(getattr(self.strategy, "broker", None), "_filled_positions", None)
            positions_rev = getattr(filled_positions, "revision", None)
            pos_sig = (
                positions_rev,
                tuple((id(getattr(p, "asset", None)), getattr(p, "quantity", None)) for p in positions),
            )
            cached_positions = getattr(self, "_trace_positions_cache", None)
            if cached_positions is not None and cached_positions[0] == pos_sig:
                result["positions"] = [
                    {
                        "asset": dict(p["asset"]) if isinstance(p["asset"], dict) else p["asset"],
                        "quantity": p["quantity"],
                    }
                    for p in cached_positions[1]
                ]
            else:
                positions_list = []
                for position in positions:
                    # IMPORTANT: Never put raw Asset objects into stats rows.
                    # They break parquet export (pyarrow cannot serialize arbitrary Python objects),
                    # and they bloat logs. Keep this minimal and JSON/parquet-friendly.
                    asset_value = getattr(position, "asset", None)
                    try:
                        if asset_value is not None and hasattr(asset_value, "to_minimal_dict"):
                            asset_value = asset_value.to_minimal_dict()
                    except Exception:
                        # Fall back to a string representation to keep tracing resilient.
                        asset_value = str(asset_value)

                    quantity_value = getattr(position, "quantity", None)
                    try:
                        quantity_value = float(quantity_value) if quantity_value is not None else 0.0
                    except Exception:
                        quantity_value = 0.0

                    pos_dict = {
                        "asset": asset_value,
                        "quantity": quantity_value,
                    }
                    positions_list.append(pos_dict)
                self._trace_positions_cache = (pos_sig, tuple(positions_list))
                result["positions"] = [
                    {
                        "asset": dict(p["asset"]) if isinstance(p["asset"], dict) else p["asset"],
                        "quantity": p["quantity"],
                    }
                    for p in positions_list
                ]

        self.strategy._append_row(result)
        return result

    def _record_backtest_milestone(self, name):
        if not getattr(self.broker, "IS_BACKTESTING_BROKER", False):
            return
        try:
            recorder = getattr(self.broker.data_source, "record_runtime_milestone", None)
            if callable(recorder):
                recorder(name)
        except Exception:
            pass

    # =======Lifecycle methods====================

    @lifecycle_method
    def _initialize(self):
        self.strategy.log_message(f"Strategy {self.strategy._name} is initializing", color="green")
        self.strategy.logger.debug("Executing the initialize lifecycle method")

        safe_params_to_pass = {}
        if self.strategy.parameters:
            args = _callable_positional_arg_names(self.strategy.initialize)
            if args is None:
                # Do this for backwards compatibility with non-Python callables and wrappers.
                initialize_argspecs = _getfullargspec(self.strategy.initialize)
                args = initialize_argspecs.args
            for arg in args:
                if arg in self.strategy.parameters and arg != "self":
                    safe_params_to_pass[arg] = self.strategy.parameters[arg]
        self._record_backtest_milestone("initialize_entered_at")
        self.strategy.initialize(**safe_params_to_pass)
        self._record_backtest_milestone("initialize_completed_at")

        # Backtesting perf guard:
        # For daily-cadence strategies (e.g. sleeptime="1D"), prime the data source cadence so
        # the very first price/quote lookup does not force an expensive minute-history prefetch.
        #
        # This is especially important for routed providers (IBKR stock/index paths) where minute
        # prefetch across long windows can dominate runtime before the strategy requests any daily bars.
        if self.strategy.is_backtesting:
            try:
                sleep_value = str(getattr(self.strategy, "sleeptime", "") or "").strip().lower()
                if sleep_value.endswith("d"):
                    data_source = getattr(self.broker, "data_source", None)
                    # A data source whose bar size the caller set explicitly (for example
                    # AlpacaBacktesting(timestep="minute")) keeps it; only defaults are primed.
                    if data_source is not None and not getattr(data_source, "_timestep_explicit", False):
                        setattr(data_source, "_timestep", "day")
                        if hasattr(data_source, "_effective_day_mode"):
                            setattr(data_source, "_effective_day_mode", True)
                        if hasattr(data_source, "_observed_intraday_cadence"):
                            setattr(data_source, "_observed_intraday_cadence", False)
            except Exception:
                pass

    @lifecycle_method
    @trace_stats
    def _before_market_opens(self):
        self.strategy.logger.debug("Executing the before_market_opens lifecycle method")
        self.strategy.before_market_opens()

    @lifecycle_method
    @trace_stats
    def _before_starting_trading(self):
        self.strategy.logger.debug("Executing the before_starting_trading lifecycle method")
        self.strategy.before_starting_trading()

    def _run_live_trading_iteration_with_priority_drains(self, on_trading_iteration):
        """Run user on_trading_iteration without gating fill/hedge callbacks.

        A long live scan previously blocked APScheduler from re-entering OTIM, and
        pure-Python scan work could starve the background check_queue thread via
        the GIL. Running the user iteration on a helper thread lets this thread
        keep draining priority fill/cancel events so hedge submission is not
        delayed by the full scan duration.
        """
        # Synchronization has finished. Discard queued startup notifications
        # before user code can submit an order, then let every drain deliver
        # fresh callbacks even while the public first-iteration flags stay true.
        with self._event_drain_lock:
            self.process_queue()
            self._live_iteration_callbacks_ready = True

        done = Event()
        errors: list[BaseException] = []

        def _user_iteration():
            try:
                on_trading_iteration()
            except BaseException as exc:  # noqa: BLE001 - re-raised below
                errors.append(exc)
            finally:
                done.set()

        strategy_name = getattr(self.strategy, "name", None) or getattr(self.strategy, "_name", "strategy")
        worker = Thread(
            target=_user_iteration,
            name=f"OTIM-user-{strategy_name}",
            daemon=True,
        )
        worker.start()
        while not done.wait(timeout=_PRIORITY_DRAIN_INTERVAL_SECONDS):
            try:
                self.process_queue()
            except Empty:
                pass
            try:
                self._process_smart_limit_orders()
            except Exception as exc:
                self.strategy.logger.error(
                    f"SMART_LIMIT processing failed during priority drain: {exc}"
                )
        worker.join(timeout=5.0)
        if errors:
            raise errors[0]

    @lifecycle_method
    @trace_stats
    def _on_trading_iteration(self):
        # The flag says "the user's iteration is running". Ticks that only count toward
        # a longer sleeptime, and market-closed ticks, return early and must not leave
        # it set (it gates the wake after a fill and the queue poll interval).
        try:
            return self._on_trading_iteration_body()
        finally:
            self._in_trading_iteration = False

    def _prefetch_live_quotes(self):
        """Live: let each data source fetch the quotes asked for recently in one request."""
        if self.broker.IS_BACKTESTING_BROKER:
            return
        sources = {}
        for source in (getattr(self.broker, "data_source", None), getattr(self.broker, "option_source", None)):
            if source is not None:
                sources[id(source)] = source
        for source in sources.values():
            prefetch = getattr(source, "prefetch_quotes", None)
            if not callable(prefetch):
                continue
            try:
                prefetch()
            except Exception as exc:
                self.strategy.logger.warning(f"Quote prefetch failed; quotes are asked for one by one: {exc}")

    def _on_trading_iteration_body(self):
        self._in_trading_iteration = True
        is_backtest_broker = self.broker.IS_BACKTESTING_BROKER
        is_backtesting = self.strategy.is_backtesting

        # If we are running live, we need to check if it's time to execute the trading iteration.
        if not is_backtesting:
            # Increase the cron count by 1.
            self.cron_count += 1

            # If the cron count is equal to the cron count target, reset the cron count to 0 and continue (execute
            # the on_trading_iteration method).
            if self.cron_count >= self.cron_count_target:
                self.cron_count = 0
            else:
                # If the cron count is not equal to the cron count target, return and do not execute the
                # on_trading_iteration method.
                return

        if not is_backtest_broker:
            begin_iter = getattr(self.broker, "_begin_live_trading_iteration", None)
            if callable(begin_iter):
                begin_iter()

        log_iteration_heartbeat = self._log_iteration_heartbeat
        if is_backtest_broker and is_backtesting and not log_iteration_heartbeat:
            sleep_units = None
            start_dt = None
            start_perf = time.perf_counter()
        else:
            # Check if self.strategy.sleeptime is a number or a string.
            sleep_units = self._parse_sleeptime(self.strategy.sleeptime)[1].lower()
            start_dt = datetime.now()
            start_perf = None
            self.sync_broker()

        # Check if we are in market hours.
        if not self.broker.is_market_open():
            if not self._market_closed_logged:
                self.strategy.log_message("The market is not currently open, skipping this trading iteration", color="blue")
                self._market_closed_logged = True
            return
        else:
            self._market_closed_logged = False  # Reset when market opens

        # Send the account summary to Discord (live only)
        if not is_backtesting:
            self.strategy.send_account_summary_to_discord()

        self._strategy_context = None
        if log_iteration_heartbeat:
            # Optimization: avoid tz conversions/strftime unless we are actually logging.
            if start_dt.tzinfo is None:
                start_dt_tz = start_dt.replace(tzinfo=_default_pytz())
            else:
                start_dt_tz = start_dt.astimezone(_default_pytz())
            start_str = start_dt_tz.strftime("%Y-%m-%d %I:%M:%S %p %Z")
            self.strategy.log_message(
                f"Bot is running. Executing the on_trading_iteration lifecycle method at {start_str}",
                color="green",
            )
        on_trading_iteration = self._on_trading_iteration_callable
        if not is_backtest_broker:
            self._prefetch_live_quotes()

        # Time-consuming
        try:
            # Variable Restore
            if not self._run_once_requested and (not is_backtest_broker or getattr(self.strategy, "_db_connection", None) is not None):
                self.strategy.load_variables_from_db()
            if is_backtest_broker:
                if not getattr(self, "_first_callback_recorded", False):
                    self._first_callback_recorded = True
                    self._record_backtest_milestone("first_callback_entered_at")
                telemetry_mod = getattr(self, "_resolved_telemetry", None)
                if telemetry_mod is None:
                    telemetry_mod = _telemetry._load()
                    self._resolved_telemetry = telemetry_mod
                iteration_started = telemetry_mod.iteration_started()
                try:
                    on_trading_iteration()
                finally:
                    telemetry_mod.iteration_finished(iteration_started, getattr(self.broker, "datetime", None))
            else:
                # Live: drain fill/hedge events while the user scan runs so a
                # 100s+ on_trading_iteration cannot gate order management.
                self._run_live_trading_iteration_with_priority_drains(on_trading_iteration)

            self.strategy._first_iteration = False
            self.broker._first_iteration = False
            if self._capture_locals:
                self._strategy_context = getattr(on_trading_iteration, "locals", None)
            else:
                self._strategy_context = None
            if is_backtest_broker and is_backtesting and not log_iteration_heartbeat:
                self.strategy._last_on_trading_iteration_datetime = datetime.now()
                self.process_queue()
                self._in_trading_iteration = False
                if getattr(self.strategy, "_db_connection", None) is not None:
                    self.strategy.backup_variables_to_db()
                runtime = time.perf_counter() - start_perf
                if runtime > _ITERATION_OVERRUN_WARN_SECONDS:
                    self.strategy.log_message(
                        f"on_trading_iteration took {runtime:.1f}s. Fill/hedge callbacks use a priority path and "
                        f"are not gated on the scan finishing, but any deadline/cancel logic that only runs inside "
                        f"on_trading_iteration still waits (sleeptime={self.strategy.sleeptime!r} does not interrupt "
                        "a running iteration). Prefer on_filled_order for hedges; cache option chains/quotes and "
                        "narrow get_orders calls in the hot path.",
                        color="yellow",
                    )
                return
            self.strategy._last_on_trading_iteration_datetime = datetime.now()
            self.process_queue()

            end_dt = datetime.now()
            runtime = (end_dt - start_dt).total_seconds()
            if not is_backtest_broker:
                try:
                    self.broker._get_order_health().iteration(runtime)
                except Exception:
                    pass
                try:
                    recorder = self.broker._speed_summary()
                    recorder.iteration(runtime)
                    recorder.maybe_emit(self.strategy.logger)
                except Exception:
                    pass

            # Variable Backup
            self._in_trading_iteration = False
            self.strategy.backup_variables_to_db()

            # Update cron count to account for how long this iteration took to complete so that the next iteration will
            # occur at the correct time.
            self.cron_count = self._seconds_to_sleeptime_count(int(runtime), sleep_units)

            # sleeptime cannot interrupt a running iteration: APScheduler skips
            # ticks while this job is executing. Fill/hedge callbacks drain on a
            # priority path during the scan, but deadline/cancel logic that still
            # lives only inside on_trading_iteration waits until it finishes.
            if runtime > _ITERATION_OVERRUN_WARN_SECONDS:
                self.strategy.log_message(
                    f"on_trading_iteration took {runtime:.1f}s. Fill/hedge callbacks use a priority path and "
                    f"are not gated on the scan finishing, but any deadline/cancel logic that only runs inside "
                    f"on_trading_iteration still waits (sleeptime={self.strategy.sleeptime!r} does not interrupt "
                    "a running iteration). Prefer on_filled_order for hedges; cache option chains/quotes and "
                    "narrow get_orders calls in the hot path.",
                    color="yellow",
                )
            next_run_time = self.get_next_ap_scheduler_run_time()
            if next_run_time is not None and log_iteration_heartbeat:
                # Format the date to be used in the log message.
                if end_dt.tzinfo is None:
                    end_dt_tz = end_dt.replace(tzinfo=_default_pytz())
                else:
                    end_dt_tz = end_dt.astimezone(_default_pytz())
                end_str = end_dt_tz.strftime("%Y-%m-%d %I:%M:%S %p %Z")
                dt_str = next_run_time.strftime("%Y-%m-%d %I:%M:%S %p %Z")
                self.strategy.log_message(
                    f"Trading iteration ended at {end_str}, next check in time is {dt_str}. Took {runtime:.2f}s", color="blue"
                )

            elif log_iteration_heartbeat:
                if end_dt.tzinfo is None:
                    end_dt_tz = end_dt.replace(tzinfo=_default_pytz())
                else:
                    end_dt_tz = end_dt.astimezone(_default_pytz())
                end_str = end_dt_tz.strftime("%Y-%m-%d %I:%M:%S %p %Z")
                self.strategy.log_message(f"Trading iteration ended at {end_str}", color="blue")
        except Exception as e:
            # If backtesting, raise the exception
            if self.broker.IS_BACKTESTING_BROKER:
                raise e

            # Log the error
            self.strategy.log_message(
                f"An error occurred during the on_trading_iteration lifecycle method: {e}", color="red"
            )

            # Log the traceback
            self.strategy.log_message(_format_exc(), color="red")

            if self._run_once_requested:
                self.exception = e
                raise

            # Hold _graceful_exit_lock across crash handling + gracefully_exit so
            # StrategyExecutor.run() never returns before on_bot_crash, broker
            # disconnect, and self.vars backup finish on this worker thread.
            exit_lock = getattr(self, "_graceful_exit_lock", None)
            if exit_lock is not None:
                exit_lock.acquire()
            try:
                self._exiting = True
                self.exception = e
                self._on_bot_crash(e)
            finally:
                stop_event = getattr(self, "stop_event", None)
                if stop_event is not None:
                    stop_event.set()
                if exit_lock is not None:
                    exit_lock.release()

    @lifecycle_method
    @trace_stats
    def _before_market_closes(self):
        self.strategy.logger.debug("Executing the before_market_closes lifecycle method")
        self.strategy.before_market_closes()

    @lifecycle_method
    @trace_stats
    def _after_market_closes(self):
        self.strategy.logger.debug("Executing the after_market_closes lifecycle method")
        self.strategy.after_market_closes()

    @lifecycle_method
    @trace_stats
    def _on_strategy_end(self):
        self.strategy.logger.debug("Executing the on_strategy_end lifecycle method")
        self.strategy.on_strategy_end()
        self.strategy._dump_stats()

    # ======Events methods========================

    @event_method
    def _on_bot_crash(self, error):
        """Use this lifecycle event to execute code
        when an exception is raised and the bot crashes"""
        self.strategy.log_message("Executing the on_bot_crash event method")
        if not self.broker.IS_BACKTESTING_BROKER:
            # One tip per run, live only; never raises.
            from lumibot.components.agents import botspot_hint

            botspot_hint.show_bot_crash_tip(self.strategy.logger)
        self.strategy.on_bot_crash(error)

        self.gracefully_exit()


    def _on_abrupt_closing(self, error):
        """Use this lifecycle event to execute code
        when the main trader was shut down (Keyboard Interuption, ...)
        Example: self.sell_all()"""

        # Ensure this doesn't run every time you do ctrl+c
        if self.abrupt_closing:
            return

        self.strategy.log_message("Executing the on_abrupt_closing event method")
        self.abrupt_closing = True
        self.strategy.on_abrupt_closing()

        self.gracefully_exit()


    def gracefully_exit(self):
        exit_lock = getattr(self, "_graceful_exit_lock", None)
        if exit_lock is not None:
            exit_lock.acquire()
        try:
            self._exiting = True

            # Shutdown APScheduler FIRST to prevent infinite error loops during exit
            if hasattr(self, 'scheduler') and self.scheduler is not None:
                try:
                    if self.scheduler.running:
                        # Remove all jobs first to prevent new scheduling
                        self.scheduler.remove_all_jobs()
                        # APScheduler holds its jobs lock while shutting down executors.
                        # A running iteration can need that lock to read its next run.
                        # Stop dispatch first, then join our workers outside scheduler locks.
                        self.scheduler.shutdown(wait=False)
                    job_executor = getattr(self, "_scheduler_job_executor", None)
                    if job_executor is not None:
                        pool_threads = getattr(getattr(job_executor, "_pool", None), "_threads", None)
                        in_worker_thread = bool(pool_threads and current_thread() in pool_threads)
                        job_executor.shutdown(wait=not in_worker_thread)
                        self._scheduler_job_executor = None
                    # Set scheduler to None to prevent reuse
                    self.scheduler = None
                except Exception as e:
                    # Log but don't let scheduler shutdown errors prevent graceful exit
                    print(f"Warning: Error shutting down scheduler: {e}")
                    # Force set to None even if shutdown failed
                    self.scheduler = None

            if self.broker.IS_BACKTESTING_BROKER:
                self.strategy._dump_stats()

            if self.strategy.broker is not None and hasattr(self.strategy.broker, '_close_connection'):
                try:
                    self.strategy.broker._close_connection()
                except Exception as exc:
                    strategy_logger = getattr(self.strategy, "logger", None)
                    if strategy_logger is not None:
                        strategy_logger.warning(f"Error closing broker connection during graceful exit: {exc}")

            # Stop and cleanup check_queue thread
            self.check_queue_stop_event.set()
            if hasattr(self, 'check_queue_thread') and self.check_queue_thread is not None:
                if self.check_queue_thread.is_alive():
                    self.check_queue_thread.join(timeout=5.0)

            self.strategy.backup_variables_to_db()
        finally:
            # Signal stop_event AFTER broker disconnect & variable backup finish so
            # StrategyExecutor.run() never exits before graceful cleanup completes.
            stop_event = getattr(self, "stop_event", None)
            if stop_event is not None:
                stop_event.set()
            if exit_lock is not None:
                exit_lock.release()

    def __del__(self):
        """Destructor to ensure scheduler is shut down when executor is garbage collected"""
        try:
            if hasattr(self, 'scheduler') and self.scheduler is not None:
                if self.scheduler.running:
                    # Remove all jobs first to prevent new scheduling
                    self.scheduler.remove_all_jobs()
                    # Quick shutdown during garbage collection
                    self.scheduler.shutdown(wait=False)
                self.scheduler = None
        except Exception:
            # Ignore errors during garbage collection
            pass

    @event_method
    def _on_new_order(self, order):
        if not self._owns_order_event(order):
            return
        self.strategy.on_new_order(order)

    def _persist_variables_after_order_event(self):
        if self.broker.IS_BACKTESTING_BROKER:
            return
        backup = getattr(self.strategy, "backup_variables_to_db", None)
        if callable(backup):
            try:
                backup()
            except Exception:
                self.strategy.logger.error("Error backing up variables after order callback", exc_info=True)

    @event_method
    def _on_canceled_order(self, order):
        if not self._owns_order_event(order):
            return
        self.strategy.on_canceled_order(order)
        self._persist_variables_after_order_event()

    def _owns_order_event(self, order):
        owned = self.broker.IS_BACKTESTING_BROKER or self.broker.order_belongs_to_local_strategy(
            order, getattr(self.strategy, "name", None) or getattr(self.strategy, "_name", None)
        )
        if not owned:
            self.broker._record_foreign_callback()
        return owned

    def _record_fill_callback_time(self, started):
        if self.broker.IS_BACKTESTING_BROKER:
            return
        try:
            recorder = self.broker._speed_summary()
            recorder.fill_callback(started, time.monotonic())
            recorder.maybe_emit(self.strategy.logger)
        except Exception:
            pass

    def _wake_iteration_after_fill(self, partial: bool = False):
        """Run the next live trading iteration now instead of at its next scheduled tick.

        Opt-in (``wake_iteration_on_fill = True`` on the strategy class): a strategy that
        acts on a fill in its next iteration (send the hedge, start the next trade)
        should not wait out the rest of its sleeptime. Off by default because a strategy
        that places its order in every iteration (daily, DCA) would place it again.
        Partial fills wake only with ``wake_iteration_on_partial_fill = True``. Only when
        no iteration is running; at most one wake per fill burst. Backtests never wake.
        """
        if self.broker.IS_BACKTESTING_BROKER or not getattr(self.strategy, "wake_iteration_on_fill", False):
            return
        if partial and not getattr(self.strategy, "wake_iteration_on_partial_fill", False):
            return
        if getattr(self, "_in_trading_iteration", False) or self._is_running_once():
            return
        scheduler = getattr(self, "scheduler", None)
        if scheduler is None or not getattr(scheduler, "running", False):
            return
        now = time.monotonic()
        if now - getattr(self, "_last_fill_wake", -1e9) < 0.25:
            return
        self._last_fill_wake = now
        try:
            job = scheduler.get_job("OTIM", jobstore="On_Trading_Iteration")
            if job is None:
                return
            # The iteration counts cron ticks; make the woken tick an executing one.
            self.cron_count = max(int(self.cron_count_target or 1) - 1, 0)
            job.modify(next_run_time=datetime.now().astimezone())
            self.strategy.logger.debug("Next trading iteration moved to now after a fill")
        except Exception as exc:
            self.strategy.logger.debug(f"Could not wake the trading iteration after a fill: {exc}")

    def _is_running_once(self):
        return bool(getattr(self, "_run_once_requested", False))

    @event_method
    def _on_partially_filled_order(self, position, order, price, quantity, multiplier):
        if not self._owns_order_event(order):
            return
        if not self.broker.IS_BACKTESTING_BROKER:
            self.broker._record_fill_callback_entry()
        callback_started = time.monotonic()
        self.strategy.on_partially_filled_order(position, order, price, quantity, multiplier)
        self._persist_variables_after_order_event()
        self._record_fill_callback_time(callback_started)
        self._wake_iteration_after_fill(partial=True)

    @event_method
    def _on_filled_order(self, position, order, price, quantity, multiplier):
        # Shared-account safety: never invoke strategy fill/hedge handlers for
        # orders owned by a different strategy (tag/strategy mismatch).
        local_name = getattr(self.strategy, "name", None) or getattr(self.strategy, "_name", None)
        order_strategy = getattr(order, "strategy", None)
        order_tag = getattr(order, "tag", None)
        if not self._owns_order_event(order):
            if self.strategy.logger.isEnabledFor(20):
                self.strategy.logger.info(
                    f"Skipping on_filled_order for foreign order "
                    f"id={getattr(order, 'identifier', None)} strategy={order_strategy!r} "
                    f"tag={order_tag!r} local={local_name!r}"
                )
            return

        if not self.broker.IS_BACKTESTING_BROKER:
            self.broker._record_fill_callback_entry()
        callback_started = time.monotonic()
        self.strategy.on_filled_order(position, order, price, quantity, multiplier)
        self._persist_variables_after_order_event()
        self._record_fill_callback_time(callback_started)
        self._wake_iteration_after_fill()

        # PERF: In backtesting we never send Discord notifications (`Strategy.send_discord_message`
        # hard-returns), but building the formatted message is still non-trivial work and can
        # dominate high-churn backtests (100k+ fills). Skip the message construction entirely.
        if self.broker.IS_BACKTESTING_BROKER:
            # Let our listener know that an order has been filled (set in the callback)
            if hasattr(self.strategy, "_filled_order_callback") and callable(self.strategy._filled_order_callback):
                self.strategy._filled_order_callback(self, position, order, price, quantity, multiplier)
            return

        # Get the portfolio value
        # NOTE: In backtesting/unit-test harnesses we can process fills before portfolio value has
        # been computed (or with a zero/empty portfolio). This event should not crash the run just
        # because the Discord message can't compute a percentage.
        try:
            portfolio_value = float(self.strategy.portfolio_value or 0.0)
        except Exception:
            portfolio_value = 0.0

        try:
            price_value = float(price) if price is not None else 0.0
            quantity_value = float(quantity) if quantity is not None else 0.0
            multiplier_value = float(multiplier) if multiplier is not None else 1.0

            order_asset = getattr(order, "asset", None)
            child_orders = getattr(order, "child_orders", None) or []
            is_multileg = getattr(order, "order_class", None) == Order.OrderClass.MULTILEG

            # Calculate the value of the position
            order_value = price_value * quantity_value

            # If option (or an all-option multileg package whose parent asset is the underlying stock),
            # multiply by the option contract multiplier. Mixed stock+option combos keep combo pricing.
            if getattr(order_asset, "asset_type", None) == Asset.AssetType.OPTION:
                order_value = order_value * multiplier_value
            elif is_multileg and child_orders and all(
                getattr(getattr(child, "asset", None), "asset_type", None) == Asset.AssetType.OPTION
                for child in child_orders
            ):
                effective_multiplier = (
                    multiplier_value
                    if multiplier_value != 1.0
                    else float(getattr(child_orders[0].asset, "multiplier", None) or 100.0)
                )
                order_value = order_value * effective_multiplier

            # Calculate the percent of the portfolio that this position represents
            percent_of_portfolio = (order_value / portfolio_value) if portfolio_value else 0.0

            # Capitalize the side safely (multileg or broker-synthesized parent orders may omit side)
            raw_side = getattr(order, "side", None)
            side_value = getattr(raw_side, "value", raw_side)
            side = str(side_value).capitalize() if side_value else "Filled"

            # Check if we are buying or selling
            is_buy_fn = getattr(order, "is_buy_order", None)
            if callable(is_buy_fn) and is_buy_fn():
                emoji = "🟢📈 "
            else:
                emoji = "🔴📉 "

            # Multileg parent fills intentionally pass position=None from Broker._process_filled_order
            # because legs map to multiple positions rather than a single Position object.
            position_asset = getattr(position, "asset", None) if position is not None else None
            if position_asset is not None:
                asset_label = str(position_asset)
            elif order_asset is not None:
                asset_label = (
                    f"{order_asset} multileg ({len(child_orders)} legs)"
                    if (is_multileg and child_orders)
                    else str(order_asset)
                )
            elif is_multileg and child_orders:
                asset_label = f"multileg ({len(child_orders)} legs)"
            else:
                asset_label = "unknown asset"

            # Create a message to send to Discord
            message = f"""
                {emoji} {side} {quantity_value:,.2f} {asset_label} @ ${price_value:,.2f} ({percent_of_portfolio:,.0%} of the account)
                Trade Total = ${order_value:,.2f}
                Account Value = ${portfolio_value:,.0f}
                """

            # Check if we should hide trades
            if self.strategy.hide_trades:
                message = f"Trade executed but hidden due to hide_trades setting. Account Value = ${portfolio_value:,.0f}"
                self.strategy.send_discord_message(message, silent=False)
            else:
                # Send the message to Discord
                self.strategy.send_discord_message(message, silent=False)
        except Exception as exc:
            # Live notification formatting or Discord delivery must never crash a strategy
            # after a fill or skip `_filled_order_callback`. Log only the exception type so
            # transport errors never expose webhook URLs or tokens in logs.
            strategy_logger = getattr(self.strategy, "logger", None)
            if strategy_logger is not None:
                strategy_logger.warning(
                    f"Failed to send filled-order notification for order {getattr(order, 'identifier', None)} ({type(exc).__name__})."
                )

        # Let our listener know that an order has been filled (set in the callback)
        if hasattr(self.strategy, "_filled_order_callback") and callable(self.strategy._filled_order_callback):
            self.strategy._filled_order_callback(self, position, order, price, quantity, multiplier)

    @event_method
    def _on_error_order(self, order, error=None):                 # <--- new handler
        """
        Use this lifecycle event to execute code
        when an order error is reported
        """
        self.strategy.log_message("Executing the on_error_order event method", color="red")
        if hasattr(self.strategy, "on_error_order"):
            try:
                self.strategy.on_error_order(order, error)
            except TypeError:
                try:
                    self.strategy.on_error_order(order)
                except Exception:
                    self.strategy.logger.error("Error in on_error_order handler", exc_info=True)
            self._persist_variables_after_order_event()
        else:
            # no user handler defined—just log the error
            self.strategy.logger.error(f"Unhandled order error: {order}, error: {error}")

    _SLEEPTIME_PARSE_CACHE: dict = {}
    _SLEEPTIME_SECONDS_MULT = {"S": 1, "M": 60, "H": 3600, "D": 86400}

    @staticmethod
    def _sleeptime_to_seconds(sleeptime):
        """Convert the sleeptime to seconds."""
        count, unit = StrategyExecutor._parse_sleeptime(sleeptime)
        return count * StrategyExecutor._SLEEPTIME_SECONDS_MULT[unit]

    _SLEEPTIME_UNITS = {
        "s": "S", "sec": "S", "secs": "S", "second": "S", "seconds": "S",
        "m": "M", "t": "M", "min": "M", "mins": "M", "minute": "M", "minutes": "M",
        "h": "H", "hr": "H", "hrs": "H", "hour": "H", "hours": "H",
        "d": "D", "day": "D", "days": "D",
    }

    @staticmethod
    def _parse_sleeptime(sleeptime):
        """``(count, unit)`` for a sleeptime, unit one of S, M, H, D.

        An integer is minutes. A string is a whole number followed by a unit, short or spelled
        out the way bar sizes are: "15M", "15T", "1H", "1D", "300S", "15 minutes", "1 hour",
        "2 hours", "1 day".
        """
        if type(sleeptime) is int:
            return sleeptime, "M"
        if type(sleeptime) is str:
            cached = StrategyExecutor._SLEEPTIME_PARSE_CACHE.get(sleeptime)
            if cached is not None:
                return cached
            match = re.fullmatch(r"\s*(\d+)\s*([A-Za-z]+)\s*", sleeptime)
            if match:
                unit = StrategyExecutor._SLEEPTIME_UNITS.get(match.group(2).lower())
                if unit is not None:
                    res = (int(match.group(1)), unit)
                    if len(StrategyExecutor._SLEEPTIME_PARSE_CACHE) < 256:
                        StrategyExecutor._SLEEPTIME_PARSE_CACHE[sleeptime] = res
                    return res
        elif isinstance(sleeptime, int) and not isinstance(sleeptime, bool):
            return sleeptime, "M"
        elif isinstance(sleeptime, str):
            match = re.fullmatch(r"\s*(\d+)\s*([A-Za-z]+)\s*", sleeptime)
            if match:
                unit = StrategyExecutor._SLEEPTIME_UNITS.get(match.group(2).lower())
                if unit is not None:
                    return int(match.group(1)), unit
        raise ValueError(
            f"Invalid sleeptime {sleeptime!r}. Use a whole number of minutes (for example 15) or a whole number "
            "followed by a unit: \"30S\" or \"30 seconds\", \"15M\" or \"15 minutes\", \"1H\" or \"1 hour\", "
            "\"2 hours\", \"1D\" or \"1 day\"."
        )

    @staticmethod
    def _seconds_to_sleeptime_count(seconds, unit="s"):
        """
        Convert seconds to the sleeptime count
        Parameters
        ----------
        seconds : int
            The number of seconds
        unit : str
            The unit of time to convert to (M, S, H, D)

        Returns
        -------
        int
            The number of units of time that the seconds represent
        """
        if unit.lower() == "s":
            return seconds
        elif unit.lower() == "m" or unit.lower() == "t":
            return seconds // 60
        elif unit.lower() == "h":
            return seconds // (60 * 60)
        elif unit.lower() == "d":
            return seconds / (60 * 60 * 24)
        else:
            raise ValueError("The unit must be 'S', 'M', 'T', 'H', or 'D'")

    # This method calculates the trigger for the strategy based on the 'sleeptime' attribute of the strategy.
    def calculate_strategy_trigger(self, force_start_immediately=False):
        """Calculate the trigger for the strategy based on the 'sleeptime' attribute of the strategy.

        Parameters
        ----------

        force_start_immediately : bool, optional
            When sleeptime is in days (eg. self.sleeptime = "1D") Whether to start the strategy immediately or wait
            until the market opens. The default is True.
        """

        # An integer is minutes; a string is a count and a unit ("15M", "1H", "15 minutes", "1 hour").
        # Unparseable values raise a ValueError that lists valid forms.
        time_raw, units = self._parse_sleeptime(self.strategy.sleeptime)

        # Assign the raw time to the target count for cron jobs so that later we can compare the current count to the
        # target count.
        self.cron_count_target = time_raw

        # Create a dictionary to define the cron trigger based on the units of time.
        kwargs = {}
        if units in "Ss":
            kwargs["second"] = "*"
        elif units in "MmTt":
            kwargs["minute"] = "*"
        elif units in "Hh":
            kwargs["hour"] = "*"

            # Start immediately (at the closest minute) if force_start_immediately is True
            if force_start_immediately:
                # Get the current time in local timezone
                local_time = datetime.now().astimezone()

                # Add one minute to the local_time
                local_time = local_time + timedelta(minutes=1)

                # Get the minute
                minute = local_time.minute

                # Minute with 0 in front if less than 10
                kwargs["minute"] = f"0{minute}" if minute < 10 else str(minute)

        elif units in "Dd":
            kwargs["day"] = "*"

            # Start immediately (at the closest minute) if force_start_immediately is True
            # or if the market is currently open
            if force_start_immediately or self.broker.is_market_open():
                # Get the current time in local timezone
                local_time = datetime.now().astimezone()

                # Add one minute to the local_time
                local_time = local_time + timedelta(minutes=1)

                # Get the hour
                hour = local_time.hour

                # Get the minute
                minute = local_time.minute

                # Hour with 0 in front if less than 10
                kwargs["hour"] = f"0{hour}" if hour < 10 else str(hour)
                # Minute with 0 in front if less than 10
                kwargs["minute"] = f"0{minute}" if minute < 10 else str(minute)

            # Start at the market open time
            else:
                # Get the market hours for the strategy and add 5 seconds with proper rollover
                # so we don't start trading before market open or emit second >= 60.
                open_time_this_day = self.broker.utc_to_local(
                    self.broker.market_hours(close=False, next=False)
                ) + timedelta(seconds=5)

                # Get the hour
                hour = open_time_this_day.hour

                # Get the minute
                minute = open_time_this_day.minute

                # Get the second
                second = open_time_this_day.second

                # Hour with 0 in front if less than 10
                kwargs["hour"] = f"0{hour}" if hour < 10 else str(hour)
                # Minute with 0 in front if less than 10
                kwargs["minute"] = f"0{minute}" if minute < 10 else str(minute)
                # Second with 0 in front if less than 10
                kwargs["second"] = f"0{second}" if second < 10 else str(second)

                self.strategy.logger.info(
                    f"The strategy will run at {kwargs['hour']}:{kwargs['minute']}:{kwargs['second']} every day. "
                    f"If instead you want to start right now and run every {time_raw} days then set "
                    f"force_start_immediately=True in the strategy's class initialization code. Or set "
                    f"the `MARKET` environment variable/secret to '24/7' to run the strategy continuously."
                )

        # Return a CronTrigger object with the calculated settings.
        from apscheduler.triggers.cron import CronTrigger

        return CronTrigger(**kwargs)

    # TODO: speed up this function, it's a major bottleneck for backtesting
    def _advance_to_next_trading_day(self):
        """Advance to the next trading day for non-continuous markets"""
        if not self.strategy.is_backtesting:
            # For live trading, don't advance time - let real time pass
            return True

        # For backtesting, check if we should advance to the next trading day

        # First, check if we've reached the end of the backtest period
        if not self.broker.should_continue():
            return False

        # Get current time and backtest end time
        current_time = self.broker.datetime
        end_time = self.broker.data_source.datetime_end

        # If advancing to next trading day would exceed the backtest end time, don't advance
        # This ensures we end at the exact time specified in the backtest, not at market open of next day
        from datetime import timedelta
        next_day = current_time + timedelta(days=1)
        if next_day.date() > end_time.date():
            # We're on the last day of backtesting, don't advance further
            return False

        # Advance to the next trading day
        try:
            self.strategy.await_market_to_open()
            return self.broker.should_continue()
        except Exception as e:
            self.strategy.logger.warning(f"Could not advance to next trading day: {e}")
            return False

    def _strategy_sleep(self):
        """Sleep for the strategy's sleep time"""

        # Check if this is a continuous market using actual calendar data
        market_name = getattr(self.broker, "market", None)
        is_continuous_market = market_name and self._is_continuous_market(market_name)
        time_to_close = None

        # Set the sleeptime to close.
        if is_continuous_market and self.strategy.is_backtesting:
            # For continuous markets in backtesting, treat as always open
            time_to_before_closing = float("inf")
        else:
            # For traditional markets or live trading, check actual market close times
            # TODO: next line speed implication: v high (2233 microseconds) get_time_to_close()
            time_to_close = self.broker.get_time_to_close()

            if time_to_close is None:
                time_to_close = 0

            time_to_before_closing = time_to_close - self.strategy.minutes_before_closing * 60

        # Raises a clear ValueError listing valid forms when the sleeptime cannot be parsed.
        _count, units = self._parse_sleeptime(self.strategy.sleeptime)

        strategy_sleeptime = _count * self._SLEEPTIME_SECONDS_MULT[units]

        # Check if we should stop
        if not self.should_continue or strategy_sleeptime == 0:
            return False

        # If the market is closed and this is not a continuous market, handle appropriately
        if time_to_before_closing <= 0 and not is_continuous_market:
            # For backtesting: market close means end of current trading day, not end of entire backtest
            # For live trading: market close means stop trading
            if self.strategy.is_backtesting:
                # Backtesting must still process expired option contracts at end-of-day.
                # The strategy's sleeptime is often much shorter than the remaining time-to-close,
                # so the "oversleep to close" path below is not taken. Without settling here, 0DTE
                # strategies accumulate expired contracts and can appear to "freeze" late in the
                # backtest due to exploding open positions.
                if hasattr(self.broker, "process_expired_option_contracts"):
                    self.broker.process_expired_option_contracts(self.strategy)
                # In backtesting, when market closes, we should advance to the next trading day
                # The broker should handle advancing to the next day automatically
                # Just return False to end this trading session, but the main loop should continue
                # if there are more trading days within the backtest period
                return False
            else:
                # For live trading, stop when market closes
                return False

        if self.strategy.logger.isEnabledFor(10):
            self.strategy.logger.debug("Sleeping for %s seconds", strategy_sleeptime)

        # Run process orders at the market close time first (if not continuous market)
        if not is_continuous_market:
            # If strategy sleep time is greater than the time to close, process expired option contracts.
            if strategy_sleeptime > time_to_close:
                # Sleep until the market closes.
                self.safe_sleep(time_to_close)

                # Check if the broker has a function to process expired option contracts.
                if hasattr(self.broker, "process_expired_option_contracts"):
                    # Process expired option contracts.
                    self.broker.process_expired_option_contracts(self.strategy)

                # For backtesting with non-continuous markets, after reaching market close,
                # we should end the trading session for this day and return False to break out
                # of the backtesting loop. The main loop will then call _advance_to_next_trading_day()
                # to move to the next trading day.
                #
                # IMPORTANT: Skip this ONLY for pure PandasDataBacktesting sources (not Polygon
                # which inherits from PandasData) to maintain backward compatibility with existing
                # tests that expect pandas daily data to process multiple days in a single call.
                is_pure_pandas_data = (hasattr(self.broker, 'data_source') and
                                      type(self.broker.data_source).__name__ in ('PandasData', 'PandasDataBacktesting'))

                if self.strategy.is_backtesting and not is_pure_pandas_data:
                    return False

                # For live trading or pandas data, continue with the remaining sleep time
                strategy_sleeptime -= time_to_close

        # TODO: next line speed implication: medium (371 microseconds)
        self.safe_sleep(strategy_sleeptime)

        return True

    # ======Helper methods for _run_trading_session ====================

    def _is_pandas_daily_data_source(self):
        """Return True only for *pure* Pandas daily backtests (not Polygon/ThetaData).

        This route exists to support user-supplied `PandasDataBacktesting` runs where the
        strategy should iterate over the provided DataFrame index (`_date_index`).

        IMPORTANT: Do not apply this optimization to providers that *inherit* from
        PandasData (e.g., PolygonDataBacktesting, ThetaDataBacktestingPandas). Those
        providers manage their own market calendars and can switch `_timestep` to `"day"`
        for daily-cadence strategies; treating them as "pure pandas daily" can cause the
        backtest to terminate after a single bar.
        """
        data_source = getattr(self.broker, "data_source", None)
        if not self.strategy.is_backtesting or data_source is None:
            return False

        # Strict class-name check to avoid matching derived providers.
        if type(data_source).__name__ not in ("PandasData", "PandasDataBacktesting"):
            return False

        return getattr(data_source, "SOURCE", None) == "PANDAS" and getattr(data_source, "_timestep", None) == "day"

    def _process_pandas_daily_data(self):
        """Process pandas daily data and execute one trading iteration"""
        dates = self.broker.data_source._date_index
        if self.broker.data_source._iter_count is None:
            # Get the first date from _date_index equal or greater than
            # backtest start date.
            future_dates = dates[dates > self.broker.datetime]
            if len(future_dates) == 0:
                # No more dates available - we've reached the end of data
                logger.info("[BACKTEST] No future dates available in _date_index; end of data reached")
                self.stop_event.set()  # Signal main loop to exit
                return
            self.broker.data_source._iter_count = dates.get_loc(future_dates[0])
        else:
            self.broker.data_source._iter_count += 1

        # Check bounds before accessing _date_index
        if self.broker.data_source._iter_count >= len(dates):
            logger.info("[BACKTEST] _iter_count (%d) exceeded available dates (%d); end of data reached",
                        self.broker.data_source._iter_count, len(dates))
            self.stop_event.set()  # Signal main loop to exit
            return

        dt = self.broker.data_source._date_index[self.broker.data_source._iter_count]
        update_payload = self._build_backtest_progress_payload()
        self.broker._update_datetime(dt, **update_payload)
        update_splits = getattr(self.strategy, "_update_positions_with_splits", None)
        if callable(update_splits):
            update_splits()
        self.strategy._update_cash_with_dividends()

        self._on_trading_iteration()

        if self.broker.IS_BACKTESTING_BROKER:
            self.broker.process_pending_orders(strategy=self.strategy)

    def _should_continue_trading_loop(self, jobs, is_continuous_market, should_we_stop):
        """Determine if the trading loop should continue based on various conditions"""
        if not jobs:
            return False

        if not self.broker.should_continue():
            return False

        if not self.should_continue:
            return False

        # For continuous markets, ignore should_we_stop (they never stop for market hours)
        if not is_continuous_market and should_we_stop:
            return False

        return True

    def _setup_live_trading_scheduler(self):
        """Set up the APScheduler for live trading sessions"""
        self.ensure_scheduler()

        # Start scheduler and ensure the OTIM job is present
        if not self.scheduler.running:
            self.scheduler.start()

        # Choose the cron trigger for the strategy based on the desired sleep time.
        chosen_trigger = self.calculate_strategy_trigger(
            force_start_immediately=self.strategy.force_start_immediately
        )

        # Add the on_trading_iteration job if it's not already scheduled
        if self.scheduler.get_job("OTIM") is None:
            self.scheduler.add_job(
                self._on_trading_iteration,
                chosen_trigger,
                id="OTIM",
                name="On Trading Iteration Main Thread",
                jobstore="On_Trading_Iteration",
            )

        # Set the cron count to the cron count target so that the on_trading_iteration method will be executed
        # the first time the scheduler runs.
        self.cron_count = self.cron_count_target

    def _calculate_should_we_stop(self):
        """Calculate if we should stop based on time to close and minutes before closing"""
        time_to_close = self.broker.get_time_to_close()

        if time_to_close is None:
            return False
        else:
            # Check if it's time to stop the strategy based on the time to close and the strategy's minutes before
            # closing.
            return time_to_close <= self.strategy.minutes_before_closing * 60

    def _handle_lifecycle_methods(self):
        """Handle all lifecycle method timing and execution"""
        current_datetime = self.strategy.get_datetime()
        current_date = current_datetime.date()
        min_before_closing = timedelta(minutes=self.strategy.minutes_before_closing)
        min_before_open = timedelta(minutes=self.strategy.minutes_before_opening)
        min_after_close = timedelta(minutes=self.strategy.minutes_after_closing)

        market_close_time = self.broker.market_close_time()
        market_open_time = self.broker.market_open_time()

        # After market closes
        if (
            market_close_time is not None
            and current_datetime >= market_close_time + min_after_close
            and current_date != self.lifecycle_last_date['after_market_closes']
        ):
            self._after_market_closes()
            self.lifecycle_last_date['after_market_closes'] = current_date

        # Before market closes
        elif (
            market_close_time is not None
            and current_datetime >= market_close_time - min_before_closing
            and current_date != self.lifecycle_last_date['before_market_closes']
        ):
            self._before_market_closes()
            self.lifecycle_last_date['before_market_closes'] = current_date

        # Before market opens
        elif (
            market_open_time is not None
            and current_datetime >= market_open_time - min_before_open
            and current_date != self.lifecycle_last_date['before_market_opens']
        ):
            self._before_market_opens()
            self.lifecycle_last_date['before_market_opens'] = current_date

    def _ensure_progress_inside_open_session(self, time_to_close):
        """Advance a simulated broker clock if it is stuck while the market is open.

        Live brokers run on the wall clock and have no clock to move.
        """
        if not getattr(self.broker, "IS_BACKTESTING_BROKER", False) or not callable(
            getattr(self.broker, "_update_datetime", None)
        ):
            return time_to_close
        if self.broker.is_market_open() and (time_to_close is None or time_to_close <= 0):
            self.strategy.logger.debug(
                "Broker clock stalled with market open; nudging forward by one second."
            )
            self.broker._update_datetime(1)
            return self.broker.get_time_to_close()

        return time_to_close

    def _setup_market_session(self, has_data_source):
        """Set up the market session for non-24/7 markets"""
        self._send_startup_cloud_update()

        # Set date to the start date, but account for minutes_before_opening
        self.strategy.await_market_to_open()  # set new time and bar length. Check if hit bar max or date max.

        # Check if we should continue to run when we are in a new day.
        broker_continue = self.broker.should_continue()
        if not broker_continue:
            return False

        # Pure pandas daily backtests process corporate actions on each dataframe row in
        # `_process_pandas_daily_data`. Provider-routed pandas backtests still need this open-session
        # path so split-adjusted positions are visible to pre-market lifecycle hooks.
        if not has_data_source or not self._is_pandas_daily_data_source():
            update_splits = getattr(self.strategy, "_update_positions_with_splits", None)
            if callable(update_splits):
                update_splits()
            self.strategy._update_cash_with_dividends()

        if not self.broker.is_market_open():
            self._before_market_opens()
            self.lifecycle_last_date['before_market_opens'] = self.strategy.get_datetime().date()

        # Now go to the actual open without considering minutes_before_opening
        self.strategy.await_market_to_open(timedelta=0)
        if not self.broker.should_continue():
            return False
        self._before_starting_trading()
        self.lifecycle_last_date['before_starting_trading'] = self.strategy.get_datetime().date()

        return True

    def _send_startup_cloud_update(self):
        """Publish one live account snapshot before a live runner waits for market open."""
        if self.strategy.is_backtesting:
            return

        try:
            sent = self.strategy.send_update_to_cloud()
        except Exception as e:
            self.strategy.logger.warning(f"Could not send startup cloud update: {e}")
            self.strategy.logger.debug(_format_exc())
            return

        if sent:
            self._last_updated_cloud = datetime.now()

    def _run_backtesting_loop(self, is_continuous_market, time_to_close):
        """Execute the main backtesting iteration loop"""
        iteration_count = 0

        buffer_seconds = int(max(0, (self.strategy.minutes_before_closing or 0) * 60))
        # Include the exact buffer boundary for intraday strategies.
        #
        # Example (minutes_before_closing=1, close at 18:00):
        # - time_to_close==60s corresponds to 17:59:00, which should still execute one final
        #   on_trading_iteration() before we enter the close-handling lifecycle.
        #
        # Use a 1-second cushion so minutes_before_closing=0 preserves the legacy "stop at close"
        # behavior (time_to_close must remain strictly positive).
        threshold = max(0, buffer_seconds - 1)

        while is_continuous_market or (time_to_close is not None and (time_to_close > threshold)):
            iteration_count += 1

            # Stop after we pass the backtesting end date
            if self.broker.IS_BACKTESTING_BROKER and self.broker.datetime >= self.broker.data_source.datetime_end:
                break

            if not self._is_pandas_daily_data_source():
                update_splits = getattr(self.strategy, "_update_positions_with_splits", None)
                if callable(update_splits):
                    update_splits()
                self.strategy._update_cash_with_dividends()

            self._on_trading_iteration()

            if self.broker.IS_BACKTESTING_BROKER:
                self.broker.process_pending_orders(strategy=self.strategy)

            # Sleep until the next trading iteration
            sleep_result = self._strategy_sleep()
            if not sleep_result:
                break

            # Recalculate time_to_close for the next iteration
            if not is_continuous_market:
                time_to_close = self.broker.get_time_to_close()

        # Don't log this to avoid creating root handler
        # self.strategy.log_message(f"Backtesting loop completed with {iteration_count} iterations")

    # ======Execution methods ====================
    def _run_trading_session(self):
        """This is really intraday trading method. Timeframes of less than a day, seconds,
        minutes, hours.
        """

        has_data_source = getattr(self.broker, "data_source", None) is not None
        market_name = getattr(self.broker, "market", None)
        is_continuous_market = market_name and self._is_continuous_market(market_name)

        # Process pandas daily and get out.
        if self._is_pandas_daily_data_source():
            self._process_pandas_daily_data()
            return

        # Set up market session and determine time_to_close
        if not is_continuous_market:
            # Set up market session and check if we should continue
            if not self._setup_market_session(has_data_source):
                if not self.strategy.is_backtesting:
                    stop_event = getattr(self, "stop_event", None)
                    if stop_event is not None:
                        stop_event.wait(1)
                    else:
                        time.sleep(1)
                return
            time_to_close = self._ensure_progress_inside_open_session(self.broker.get_time_to_close())
        else:
            time_to_close = float("inf")

        if not self.strategy.is_backtesting:
            # Start APScheduler for the trading session.
            self._setup_live_trading_scheduler()

            # Calculate if we should stop based on market timing
            should_we_stop = self._calculate_should_we_stop()

            # Clean up any existing check_queue thread before starting new one
            if hasattr(self, 'check_queue_thread') and self.check_queue_thread is not None:
                if self.check_queue_thread.is_alive():
                    self.check_queue_stop_event.set()
                    self.check_queue_thread.join(timeout=5.0)
            
            # Reset the stop event for the new thread
            self.check_queue_stop_event.clear()
            
            # Start the check_queue thread which will run continuously in the background, checking if any items have
            # been added to the queue and executing them.
            self.check_queue_thread = Thread(target=self.check_queue)
            self.check_queue_thread.start()

            next_run_time = self.get_next_ap_scheduler_run_time()
            if next_run_time is not None:
                # Format the date to be used in the log message.
                dt_str = next_run_time.strftime("%Y-%m-%d %I:%M:%S %p %Z")
                self.strategy.log_message(f"Strategy will check in again at: {dt_str}", color="blue")

            # Loop until the strategy should stop.
            loop_count = 0
            while True:
                loop_count += 1

                # Log every 60 iterations (roughly every minute) to track loop activity
                if loop_count % 60 == 1:
                    self.strategy.logger.debug(f"Main loop iteration #{loop_count} - Market closed status check")

                # Send data to cloud every minute FIRST - regardless of market status
                should_send_cloud_update = (not hasattr(self, '_last_updated_cloud')) or ((datetime.now() - self._last_updated_cloud) >= timedelta(minutes=1))
                if should_send_cloud_update:
                    time_since_last = "never" if not hasattr(self, '_last_updated_cloud') else str(datetime.now() - self._last_updated_cloud)
                    self.strategy.logger.debug(f"Sending cloud update (last update: {time_since_last} ago)")
                    try:
                        self.strategy.send_update_to_cloud()
                    except Exception as exc:
                        self.strategy.logger.warning(f"Could not send periodic cloud update: {exc}")
                    self._last_updated_cloud = datetime.now()

                # Get the current jobs from the scheduler (may be None if gracefully exited previously)
                if self.scheduler is None:
                    if not self.should_continue or getattr(self, "_exiting", False) or self.exception is not None:
                        break
                    self.strategy.log_message("⚠️ Scheduler is None, attempting to recreate", color="yellow")
                    # Attempt to re-create and start the scheduler
                    self._setup_live_trading_scheduler()

                jobs = self.scheduler.get_jobs() if self.scheduler is not None else []

                # Log scheduler status every minute
                if loop_count % 60 == 1:
                    self.strategy.logger.debug(f"Scheduler jobs: {len(jobs)} active")

                # Check if we should continue trading loop
                should_continue = self._should_continue_trading_loop(jobs, is_continuous_market, should_we_stop)
                if not should_continue:
                    self.strategy.logger.debug(f"Trading loop should stop: jobs={len(jobs)}, continuous={is_continuous_market}, should_stop={should_we_stop}")
                    break

                # Handle LifeCycle methods
                self._handle_lifecycle_methods()

                self.stop_event.wait(1)  # Interruptible sleep to save CPU

            # If the live loop exited because the strategy stopped, crashed (gracefully_exit),
            # or the broker signaled shutdown, wait for any in-flight graceful cleanup to finish
            # and return immediately instead of falling into await_market_to_close().
            if (
                not self.should_continue
                or not self.broker.should_continue()
                or getattr(self, "_exiting", False)
                or self.exception is not None
            ):
                exit_lock = getattr(self, "_graceful_exit_lock", None)
                if exit_lock is not None:
                    with exit_lock:
                        pass
                return

        #####
        # The main loop for backtesting if strategy is 24 hours
        ####
        # TODO: speed up this loop for backtesting (it's a major bottleneck)

        if self.strategy.is_backtesting:
            self._run_backtesting_loop(is_continuous_market, time_to_close)

            # If the backtest ended because we advanced past the configured end bound, do not
            # advance the clock to "market close". This is especially important for futures
            # sessions that cross midnight: awaiting the session close can jump far beyond the
            # backtest window and trigger out-of-range data refreshes (and queue submits) in what
            # should be a warm-cache, bounded run.
            try:
                datetime_end = getattr(getattr(self.broker, "data_source", None), "datetime_end", None)
                if datetime_end is not None and self.broker.datetime >= datetime_end:
                    # Still run the close lifecycle once so stats/tearsheets have a final mark-to-market
                    # snapshot, but avoid advancing time beyond the configured backtest window.
                    if self.broker.is_market_open():
                        self._before_market_closes()

                    if hasattr(self.broker, "process_expired_option_contracts"):
                        self.broker.process_expired_option_contracts(self.strategy)

                    self._after_market_closes()
                    return
            except Exception:
                pass

        self.strategy.await_market_to_close()
        if self.broker.is_market_open():
            self._before_market_closes()  # perhaps the user could set the time of day based on their data that the market closes?

        self.strategy.await_market_to_close(timedelta=0)

        # Backtesting must cash-settle expired option/futures contracts at end-of-day.
        #
        # The intraday backtesting loop stops running iterations once we enter the
        # `minutes_before_closing` window. That means we may never hit the
        # `_strategy_sleep()` branch that previously handled settlement. Ensure we
        # always settle after we advance the clock to the session close so 0DTE
        # strategies don't accumulate expired contracts (which can look like a hang
        # late in long backtests).
        if self.strategy.is_backtesting and hasattr(self.broker, "process_expired_option_contracts"):
            self.broker.process_expired_option_contracts(self.strategy)

        self._after_market_closes()

    def get_next_ap_scheduler_run_time(self):
        # Fast-path before importing apscheduler: backtests never create a scheduler, and
        # importing apscheduler eagerly scans all importlib.metadata entry_points (~1-3s).
        scheduler = self.scheduler
        if scheduler is None:
            return None
        from apscheduler.schedulers.background import BackgroundScheduler

        if not isinstance(scheduler, BackgroundScheduler):
            return None

        # Get the current jobs from the scheduler.
        jobs = scheduler.get_jobs()

        if not jobs or len(jobs) == 0:
            return None

        # Log the next run time of the on_trading_iteration method.
        next_run_time = jobs[0].next_run_time

        return next_run_time

    def _run_live_once(self):
        """Run exactly one live trading iteration without starting APScheduler."""
        if self.strategy.is_backtesting:
            raise RuntimeError("run_once is only supported for live trading strategies")

        # Scheduled one-shot runs must restore state before any lifecycle hook can read or mutate self.vars.
        self.strategy.load_variables_from_db()
        self.strategy.log_message("Running one live trading iteration", color="blue")

        self.cron_count_target = 1
        self.cron_count = 0
        waited_for_target = False
        if self._scheduled_exact_enabled():
            if not self._scheduled_wait_until_target():
                return False
            waited_for_target = True
            self._run_once_market_open_override = None

        market_open = (
            self._run_once_market_open_override
            if self._run_once_market_open_override is not None
            else self.broker.is_market_open()
        )
        self._run_once_user_iteration_ran = False
        if not market_open:
            if self._scheduled_target_event() == CLOSED_MARKET_PREPARATION_EVENT:
                self._run_once_closed_market_preparation = True
                if not waited_for_target and not self._scheduled_wait_until_target():
                    return False
                self.strategy.log_message(
                    "Running closed-market data preparation with broker order mutations disabled",
                    color="blue",
                )
                self._scheduled_record_timing(
                    iteration_started_at=self._scheduled_iso(self._scheduled_now_utc()),
                    target_event=CLOSED_MARKET_PREPARATION_EVENT,
                    status="closed_market_preparation_started",
                )
                with self._block_broker_order_mutations():
                    self.strategy.on_closed_market_iteration()
                self.strategy.backup_variables_to_db()
                self._scheduled_record_timing(
                    iteration_finished_at=self._scheduled_iso(self._scheduled_now_utc()),
                    target_event=CLOSED_MARKET_PREPARATION_EVENT,
                    status="closed_market_preparation_completed",
                    exact_timing_verified=True,
                )
                return True
            self._scheduled_record_timing(
                status="market_closed",
                exact_timing_verified=True,
            )
            return True

        if market_open:
            # Each scheduled run is a fresh live session, so the per-session hook runs every tick.
            self._before_starting_trading()
            self.lifecycle_last_date["before_starting_trading"] = self.strategy.get_datetime().date()

        if not waited_for_target and not self._scheduled_wait_until_target():
            return False
        try:
            self._scheduled_record_timing(
                iteration_started_at=self._scheduled_iso(self._scheduled_now_utc()),
                status="iteration_started",
            )
            self._on_trading_iteration()
            self._run_once_user_iteration_ran = True
            self._scheduled_record_timing(
                iteration_finished_at=self._scheduled_iso(self._scheduled_now_utc()),
                status="iteration_finished",
            )
            self.process_queue()
            self._scheduled_drain_after_iteration()
            return True
        finally:
            self._in_trading_iteration = False

    def _publish_run_once_final_cloud_state(self):
        """Publish the final broker state for a successful scheduled run."""
        publisher = getattr(self.strategy, "send_update_to_cloud", None)
        if not callable(publisher):
            return False

        try:
            return publisher() is not False
        except Exception as exc:
            self.strategy.logger.warning(
                "Scheduled run completed, but its final cloud snapshot could not be published: %s",
                exc,
            )
            self.strategy.logger.debug(_format_exc())
            return False

    def run_once(self):
        self._run_once_requested = True
        try:
            # Set the strategy name at the broker
            self.broker.set_strategy_name(self.strategy._name)

            self._initialize()
            self._initialize_live_market_calendars_for_run_once()
            self._scheduled_record_timing(
                strategy_initialized_at=self._scheduled_iso(self._scheduled_now_utc()),
                status="strategy_initialized",
            )
            iteration_ran = self._run_live_once()
            if iteration_ran and self._run_once_user_iteration_ran:
                self._on_strategy_end()
                # on_strategy_end and its callbacks can enqueue more broker
                # work. Publish and disconnect only after that work finishes too.
                if self._scheduled_pending_work():
                    self._scheduled_drain_after_iteration()
                self._scheduled_record_timing(status="completed", exact_timing_verified=True)
            if iteration_ran:
                self._publish_run_once_final_cloud_state()

            self.result = self.strategy._analysis
            self.gracefully_exit()
            return bool(iteration_ran)
        except Exception as e:
            try:
                self.strategy.logger.error(e)
                self.strategy.logger.error(_format_exc())
                try:
                    if self._run_once_closed_market_preparation:
                        with self._block_broker_order_mutations():
                            self._on_bot_crash(e)
                    else:
                        self._on_bot_crash(e)
                except Exception as e1:
                    self.strategy.logger.error(e1)
                    self.strategy.logger.error(_format_exc())
            finally:
                self.exception = e
                self.result = self.strategy._analysis if hasattr(self.strategy, '_analysis') else {}
            return False
        finally:
            self._run_once_user_iteration_ran = False
            self._run_once_closed_market_preparation = False
            self._run_once_requested = False
            self._run_once_market_open_override = None

    def run(self):
        try:
            # Only overload the broker sleep method when backtesting
            if self.broker.IS_BACKTESTING_BROKER:
                self.broker.sleep = self.safe_sleep

            # Set the strategy name at the broker
            self.broker.set_strategy_name(self.strategy._name)

            self._initialize()
            if self.strategy.is_backtesting:
                from lumibot.tools.report_speedups import start_requested_report_prewarm

                start_requested_report_prewarm()

            # Get the trading days based on the market that the strategy is trading on
            market = self.broker.market

            # Initialize broker calendar and caches using trading days.
            #
            # For *pure* PandasData backtests, derive the calendar from the data itself so the
            # StrategyExecutor can run on timestamps that exist in the supplied DataFrames
            # (including daily bars where market_open == market_close).
            #
            # IMPORTANT: do NOT apply this to PolygonDataBacktesting (or other providers that
            # inherit from PandasData) because their _date_index is typically empty at startup.
            # In that case, get_trading_days_pandas() returns a "full-day open" dummy calendar
            # (00:00–23:59:59), which can skip lifecycle hooks like before_market_opens() and
            # breaks legacy backtests (e.g. tests/backtest/test_polygon.py).
            data_source = getattr(self.broker, "data_source", None)
            is_pure_pandas_data_source = (
                self.strategy.is_backtesting
                and data_source is not None
                and type(data_source).__name__ in ("PandasData", "PandasDataBacktesting")
                and hasattr(data_source, "get_trading_days_pandas")
            )
            if is_pure_pandas_data_source:
                self.broker.initialize_market_calendars(data_source.get_trading_days_pandas())
            else:
                # PERFORMANCE: default `get_trading_days()` spans 1950->today, which can be very expensive.
                # In backtesting we know the simulation window; bound the calendar query to that range
                # (+/- a small buffer) so schedule generation is O(window) instead of O(decades).
                if self.strategy.is_backtesting:
                    try:
                        datetime_start = (
                            getattr(self.broker, "datetime_start", None)
                            or getattr(data_source, "datetime_start", None)
                            or getattr(self.strategy, "_backtesting_start", None)
                            or getattr(self.strategy, "backtesting_start", None)
                        )
                        datetime_end = (
                            getattr(self.broker, "datetime_end", None)
                            or getattr(data_source, "datetime_end", None)
                            or getattr(self.strategy, "_backtesting_end", None)
                            or getattr(self.strategy, "backtesting_end", None)
                        )
                        tzinfo = getattr(data_source, "tzinfo", None) or _default_pytz()

                        if datetime_start is not None and datetime_end is not None:
                            buffer = timedelta(days=14)
                            # `get_trading_days` treats end_date as exclusive; include the final day.
                            self.broker.initialize_market_calendars(
                                get_trading_days(
                                    market=market,
                                    start_date=datetime_start - buffer,
                                    end_date=datetime_end + buffer + timedelta(days=1),
                                    tzinfo=tzinfo,
                                )
                            )
                        else:
                            self.broker.initialize_market_calendars(get_trading_days(market))
                    except Exception:
                        self.broker.initialize_market_calendars(get_trading_days(market))
                else:
                    self._initialize_live_market_calendars(market)

            #####
            # Main strategy execution loop
            ####

            # Determine market type once to avoid repeated lookups
            market_name = getattr(self.broker, "market", None)
            is_continuous_market = market_name and self._is_continuous_market(market_name)

            from contextlib import ExitStack
            from lumibot.backtesting.market_input_evidence import market_input_deferred_commits

            with ExitStack() as _evidence_stack:
                if self.strategy.is_backtesting:
                    _seen_sources = set()
                    for _src in (
                        getattr(self.broker, "data_source", None),
                        getattr(self.broker, "option_source", None),
                    ):
                        if _src is not None and id(_src) not in _seen_sources:
                            _seen_sources.add(id(_src))
                            _evidence_stack.enter_context(market_input_deferred_commits(_src))

                while self.broker.should_continue() and self.should_continue:
                    try:
                        self._run_trading_session()

                    except Exception as e:
                        # The bot crashed so log the error, call the on_bot_crash method, and continue
                        self.strategy.logger.error(e)
                        self.strategy.logger.error(_format_exc())
                        try:
                            self._on_bot_crash(e)
                        except Exception as e1:
                            self.strategy.logger.error(e1)
                            self.strategy.logger.error(_format_exc())

                        # In BackTesting, we want to stop the bot if it crashes so there isn't an infinite loop
                        if self.strategy.is_backtesting:
                            raise e  # Re-raise original exception to preserve error message for tests

                        # In live trading, pause briefly before retrying so a persistently failing
                        # session (e.g. network outage) cannot spin this loop at 100% CPU.
                        stop_event = getattr(self, "stop_event", None)
                        if stop_event is not None:
                            stop_event.wait(1)
                        else:
                            time.sleep(1)

                    # Different logic for continuous vs non-continuous markets
                    if (
                        not self.should_continue
                        or not self.broker.should_continue()
                        or getattr(self, "_exiting", False)
                    ):
                        break
                    if not self.strategy.is_backtesting and self.exception is not None:
                        break
                    if self._is_pandas_daily_data_source():
                        # Pandas daily backtests advance via ``_process_pandas_daily_data`` (date-index driven),
                        # so we must NOT also advance via the exchange trading calendar.
                        if hasattr(self, "stop_event") and self.stop_event.is_set():
                            break
                        continue
                    if is_continuous_market:
                        # For continuous markets (24/7, futures), _run_trading_session handles the entire backtest
                        # No need to call _strategy_sleep or continue the loop - we're done
                        break
                    else:
                        # For non-continuous markets (stocks), advance to next trading day
                        if not self._advance_to_next_trading_day():
                            # Can't advance to next day (end of backtest period)
                            break
            exit_lock = getattr(self, "_graceful_exit_lock", None)
            if exit_lock is not None:
                with exit_lock:
                    pass
            if not self.strategy.is_backtesting and self.exception is not None:
                self.result = self.strategy._analysis if hasattr(self.strategy, "_analysis") else {}
                return False

            try:
                # In backtesting we sometimes use ``stop_event`` as an internal sentinel to end the
                # simulation loop (e.g., the pure Pandas daily fast-path sets it when the data index
                # is exhausted). The lifecycle decorator blocks execution when ``stop_event`` is set,
                # which unintentionally skips ``on_strategy_end`` and leaves ``strategy.stats`` unset.
                #
                # Always allow ``on_strategy_end`` to run for backtests so stats/analysis are finalized
                # deterministically for unit tests and CI.
                if self.strategy.is_backtesting and hasattr(self, "stop_event") and self.stop_event.is_set():
                    self.stop_event.clear()
                    try:
                        self._on_strategy_end()
                    finally:
                        self.stop_event.set()
                else:
                    self._on_strategy_end()
            except Exception as e:
                self.strategy.logger.error(e)
                self.strategy.logger.error(_format_exc())
                self._on_bot_crash(e)
                self.result = self.strategy._analysis
                return False

            self.result = self.strategy._analysis
            return True

        except Exception as e:
            # Log and surface any exceptions that occur before/around initialize so they are never silent
            try:
                self.strategy.logger.error(e)
                self.strategy.logger.error(_format_exc())
                # Attempt to notify the strategy via on_bot_crash hook
                try:
                    self._on_bot_crash(e)
                except Exception as e1:
                    self.strategy.logger.error(e1)
                    self.strategy.logger.error(_format_exc())
            finally:
                # Store the exception so the main thread can check it
                self.exception = e
                self.result = self.strategy._analysis if hasattr(self.strategy, '_analysis') else {}
            # Don't re-raise here; main thread (Trader) will handle raising/logging
            return False
