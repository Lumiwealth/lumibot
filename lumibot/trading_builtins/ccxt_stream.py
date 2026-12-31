"""One managed CCXT Pro client for a broker's public and private subscriptions."""

import asyncio
from collections import OrderedDict
from copy import deepcopy
import json
import threading
import time
import weakref

from lumibot._lazy_imports import LazyLogger
from lumibot.data_sources.ccxt_data import (
    _is_ccxt_rate_limit_error,
    configure_ccxt_sandbox_mode,
    slim_ccxt_markets,
)
from lumibot.tools.pem_utils import normalize_pem_key

logger = LazyLogger(__name__)

# Market-data channels are bounded so strategies scanning hundreds of symbols
# cannot exhaust exchange WebSocket subscription limits and starve private
# account channels (watch_orders / watch_balance).
_MARKET_DATA_METHODS = frozenset({"watch_ticker", "watch_order_book", "watch_trades", "watch_ohlcv"})
_UNWATCH_METHOD_MAP = {
    "watch_ticker": ("unWatchTicker", "un_watch_ticker"),
    "watch_order_book": ("unWatchOrderBook", "un_watch_order_book"),
    "watch_trades": ("unWatchTrades", "un_watch_trades"),
    "watch_ohlcv": ("unWatchOHLCV", "un_watch_ohlcv"),
}
DEFAULT_MAX_MARKET_SUBSCRIPTIONS = 25


class CcxtStream:
    def __init__(
        self,
        api,
        config,
        on_orders=None,
        on_balance=None,
        client_factory=None,
        on_disconnect=None,
        max_market_subscriptions=DEFAULT_MAX_MARKET_SUBSCRIPTIONS,
    ):
        self.api = api
        normalized_config = dict(config)
        for key_field in ("secret", "privateKey"):
            if isinstance(normalized_config.get(key_field), str):
                normalized_config[key_field] = normalize_pem_key(normalized_config[key_field])
        self.config = normalized_config
        self.on_orders = on_orders
        self.on_balance = on_balance
        self.client_factory = client_factory
        self.on_disconnect = on_disconnect
        self._max_market_subscriptions = (
            max(1, int(max_market_subscriptions)) if max_market_subscriptions is not None else None
        )
        self._private_request_scopes = {}
        self._private_acks = {}
        self._condition = threading.Condition()
        self._ready = threading.Event()
        self._thread = None
        self._loop = None
        self._client = None
        self._tasks = {}
        self._task_generations = {}
        self._key_generations = {}
        self._key_locks = {}
        self._market_specs = {}
        self._states = {}
        self._market_lru = OrderedDict()
        self._generation = 0
        self._stopping = False

    def start(self):
        with self._condition:
            if self._stopping:
                raise RuntimeError("CCXT stream is closed")
            if self._thread is None:
                self._thread = threading.Thread(target=self._run, name="ccxt-stream", daemon=True)
                self._thread.start()
        if not self._ready.wait(5):
            raise TimeoutError("CCXT stream event loop did not start")

    def _run(self):
        asyncio.run(self._serve())

    async def _serve(self):
        self._loop = asyncio.get_running_loop()
        self._shutdown = asyncio.Event()
        self._ready.set()
        try:
            await self._shutdown.wait()
        finally:
            for task in list(self._tasks.values()):
                task.cancel()
            if self._tasks:
                await asyncio.gather(*self._tasks.values(), return_exceptions=True)
            self._tasks.clear()
            client = self._client
            self._client = None
            if client is not None:
                try:
                    await client.close()
                finally:
                    for attr in ("markets", "currencies", "markets_by_id"):
                        mapping = getattr(client, attr, None)
                        if isinstance(mapping, dict):
                            mapping.clear()
            with self._condition:
                self._private_request_scopes.clear()
                self._private_acks.clear()
                self._condition.notify_all()

    def stop(self):
        with self._condition:
            self._stopping = True
            self._condition.notify_all()
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._shutdown.set)
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=10)
            if self._thread.is_alive():
                raise TimeoutError("CCXT stream client did not close")

    def watch_params(self, method, symbol=None):
        market = (self.api.markets or {}).get(symbol) or {}
        if self.api.id == "phemex" and (market.get("info") or {}).get("type") == "PerpetualV2":
            channels = {"watch_ticker": "perp_market24h_pack_p.subscribe",
                        "watch_order_book": "orderbook_p.subscribe", "watch_trades": "trade_p.subscribe",
                        "watch_ohlcv": "kline_p.subscribe"}
            if method in channels:
                return {"method": channels[method]}
        return {}

    @staticmethod
    def _key(method, kwargs):
        return method, json.dumps(kwargs, sort_keys=True)

    def _can_unwatch_method(self, method):
        spec = _UNWATCH_METHOD_MAP.get(method)
        if spec is None:
            return False
        has_flag, unwatch_name = spec
        client = self._client
        if client is not None:
            unwatch = getattr(client, unwatch_name, None)
            if not callable(unwatch):
                return False
            has_map = getattr(client, "has", None)
            if isinstance(has_map, dict):
                return bool(has_map.get(has_flag))
            return True
        # Before the WS client is initialized, inspect exchange metadata if available.
        has_map = getattr(self.api, "has", None)
        if isinstance(has_map, dict) and has_flag in has_map:
            return bool(has_map.get(has_flag))
        try:
            import ccxt.pro

            exchange_class = getattr(ccxt.pro, getattr(self.api, "id", ""), None)
            if exchange_class is not None:
                desc = exchange_class.describe() if callable(getattr(exchange_class, "describe", None)) else {}
                desc_has = (desc or {}).get("has") or {}
                if has_flag in desc_has:
                    return bool(desc_has.get(has_flag))
        except Exception:
            pass
        return False

    def _evict_lru_market_locked(self, incoming_key):
        evicted = []
        while len(self._market_lru) >= self._max_market_subscriptions:
            old_key, _ = self._market_lru.popitem(last=False)
            if old_key == incoming_key:
                continue
            self._states.pop(old_key, None)
            old_spec = self._market_specs.pop(old_key, None)
            old_gen = self._key_generations.get(old_key)
            if old_spec is not None and old_gen is not None:
                evicted.append((old_key, old_spec[0], old_spec[1], old_gen))
        return evicted

    def _get_key_lock(self, key):
        lock = self._key_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._key_locks[key] = lock
        return lock

    async def _evict_and_unwatch(self, key, method, kwargs, expected_gen):
        async with self._get_key_lock(key):
            with self._condition:
                # If the key was resubscribed before this cleanup ran, leave the replacement alone.
                if self._key_generations.get(key) != expected_gen:
                    return
            task = self._tasks.get(key)
            if task is not None and self._task_generations.get(key) == expected_gen:
                self._tasks.pop(key, None)
                self._task_generations.pop(key, None)
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            spec = _UNWATCH_METHOD_MAP.get(method)
            client = self._client
            if spec is not None and client is not None:
                unwatch = getattr(client, spec[1], None)
                if callable(unwatch):
                    try:
                        await unwatch(**kwargs)
                    except Exception as exc:
                        logger.debug("CCXT %s failed for %s: %s", spec[1], kwargs.get("symbol"), exc)

    def _schedule_eviction(self, key, method, kwargs, expected_gen):
        asyncio.create_task(self._evict_and_unwatch(key, method, kwargs, expected_gen))

    def subscribe(self, method, **kwargs):
        params = {**self.watch_params(method, kwargs.get("symbol")), **(kwargs.pop("params", None) or {})}
        if params:
            kwargs["params"] = params
        key = self._key(method, kwargs)
        self.start()
        evicted = []
        with self._condition:
            is_market = method in _MARKET_DATA_METHODS
            if is_market and self._max_market_subscriptions is not None:
                if key in self._market_lru:
                    self._market_lru.move_to_end(key)
                else:
                    if len(self._market_lru) >= self._max_market_subscriptions:
                        oldest_key = next(iter(self._market_lru))
                        if not self._can_unwatch_method(oldest_key[0]):
                            # Adapter cannot unsubscribe on the exchange: enforce bounded
                            # admission and let callers fall back immediately to REST.
                            return None
                        evicted = self._evict_lru_market_locked(key)
                    self._market_lru[key] = None
                    self._market_specs[key] = (method, deepcopy(kwargs))
            state = self._states.setdefault(key, {})
            active_task = self._tasks.get(key)
            active_gen = self._task_generations.get(key)
            cur_gen = self._key_generations.get(key)
            needs_spawn = (
                not state.get("pending")
                and (active_task is None or active_task.done() or active_gen != cur_gen)
            )
            if needs_spawn:
                self._generation += 1
                gen = self._generation
                self._key_generations[key] = gen
                state["pending"] = True
                self._loop.call_soon_threadsafe(self._schedule_spawn, key, method, deepcopy(kwargs), gen)
            if evicted:
                self._condition.notify_all()
        if evicted and self._loop is not None and not self._loop.is_closed():
            for old_key, old_method, old_kwargs, old_gen in evicted:
                self._loop.call_soon_threadsafe(self._schedule_eviction, old_key, old_method, old_kwargs, old_gen)
        return key

    def snapshot(self, method, *, timeout=10, max_age=5, require_snapshot=False, **kwargs):
        key = self.subscribe(method, **kwargs)
        if key is None:
            raise TimeoutError(
                f"CCXT {method} subscription capacity reached for {kwargs.get('symbol', 'account')}; falling back to REST"
            )
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            while not self._stopping:
                state = self._states.get(key)
                if state is None:
                    raise TimeoutError(f"CCXT {method} subscription for {kwargs.get('symbol', 'account')} was evicted")
                if key in self._market_lru:
                    self._market_lru.move_to_end(key)
                age = time.monotonic() - state.get("at", 0)
                if "value" in state and state.get("error") is None and (max_age is None or age <= max_age):
                    if not require_snapshot or state.get("snapshot_seen"):
                        return deepcopy(state["value"])
                if state.get("terminal_error"):
                    raise state["error"]
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    raise TimeoutError(f"No usable CCXT {method} snapshot for {kwargs.get('symbol', 'account')}")
                self._condition.wait(remaining)
        raise RuntimeError("CCXT stream closed while waiting for data")

    def wait_subscribed(self, method, *, params, timeout=10):
        """Wait for a Phemex channel acknowledgment, not an account snapshot.

        The provider explicitly allows zero initial AOP snapshots. REST must
        establish account state; an acknowledgment only establishes transport.
        """
        key = self.subscribe(method, params=params)
        scope = self._key("private", params)
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            while not self._stopping:
                ack = self._private_acks.get(scope, {})
                if ack.get("error") is not None:
                    raise ack["error"]
                if ack.get("ready"):
                    return
                state = self._states.get(key, {})
                if state.get("terminal_error"):
                    raise state["error"]
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    raise TimeoutError("Phemex private subscription was not acknowledged")
                self._condition.wait(remaining)
        raise RuntimeError("CCXT stream closed while subscribing")

    def _schedule_spawn(self, key, method, kwargs, gen):
        asyncio.create_task(self._spawn_serialized(key, method, kwargs, gen))

    async def _spawn_serialized(self, key, method, kwargs, gen):
        async with self._get_key_lock(key):
            with self._condition:
                state = self._states.get(key)
                if state is None or self._key_generations.get(key) != gen:
                    return
                state.pop("pending", None)
            old_task = self._tasks.get(key)
            if old_task is not None and not old_task.done():
                old_task.cancel()
                await asyncio.gather(old_task, return_exceptions=True)
            with self._condition:
                if key not in self._states or self._key_generations.get(key) != gen:
                    return
            self._tasks[key] = asyncio.create_task(self._watch(key, method, kwargs, gen))
            self._task_generations[key] = gen

    def _get_client(self):
        if self._client is not None:
            return self._client
        if self.client_factory is not None:
            client = self.client_factory()
        else:
            import ccxt.pro

            exchange_class = getattr(ccxt.pro, self.api.id, None)
            if exchange_class is None:
                import ccxt

                raise ccxt.NotSupported(f"No CCXT Pro adapter for {self.api.id}")
            if self.api.id == "phemex":
                stream_ref = weakref.ref(self)

                class PhemexClient(exchange_class):
                    def handle_message(self, socket, message):
                        super().handle_message(socket, message)
                        stream = stream_ref()
                        if stream is not None:
                            stream._phemex_message(self, message)

                exchange_class = PhemexClient
            client_config = {**self.config, "newUpdates": True}
            for key_field in ("secret", "privateKey"):
                if isinstance(client_config.get(key_field), str):
                    client_config[key_field] = normalize_pem_key(client_config[key_field])
            if client_config.get("sandbox", True) and str(self.api.id or "").lower() in ("binance", "binanceusdm", "binancecoinm"):
                client_config["sandbox"] = False
            client = exchange_class(client_config)
            from lumibot.tools.ccxt_partner_ids import apply_partner_config

            apply_partner_config(client)
        configure_ccxt_sandbox_mode(client, self.config.get("sandbox", True))
        client.set_markets(slim_ccxt_markets(self.api.markets or {}), self.api.currencies or {})
        self._client = client
        return client

    async def _watch(self, key, method, kwargs, gen=None):
        delay = 0.2
        while not self._stopping:
            if gen is not None:
                with self._condition:
                    if self._key_generations.get(key) != gen or key not in self._states:
                        return
            try:
                client = self._get_client()
                watch = getattr(client, method, None)
                if watch is None:
                    import ccxt

                    raise ccxt.NotSupported(f"{self.api.id} has no {method} method")
                watch_kwargs = kwargs
                request_id = None
                if self.api.id == "phemex" and method in ("watch_orders", "watch_balance"):
                    # Upstream uses seconds as request IDs for all private
                    # channels. Distinct IDs let acknowledgments identify the
                    # subscribed family even when channels start concurrently.
                    request_id = client.request_id()
                    with self._condition:
                        self._private_request_scopes[request_id] = self._key("private", kwargs.get("params", {}))
                    watch_kwargs = {**kwargs, "params": {**kwargs.get("params", {}), "id": request_id}}
                try:
                    result = await watch(**watch_kwargs)
                finally:
                    if request_id is not None:
                        with self._condition:
                            self._private_request_scopes.pop(request_id, None)
                # Native frames also deliver empty account snapshots and fix
                # Phemex's V2 USDC generic-order channel resolution in CCXT.
                if not (self.api.id == "phemex" and method in ("watch_orders", "watch_balance")):
                    self._publish(key, result)
                delay = 0.2
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                import ccxt

                with self._condition:
                    state = self._states.get(key)
                    if state is None:
                        return
                    state["error"] = exc
                    state["snapshot_seen"] = False
                    state["terminal_error"] = isinstance(exc, (ccxt.NotSupported, ccxt.AuthenticationError,
                                                                ccxt.ArgumentsRequired, ccxt.BadSymbol))
                    self._condition.notify_all()
                    disconnected = isinstance(exc, (ccxt.NetworkError, ConnectionError))
                    if disconnected:
                        self._private_acks.clear()
                if disconnected and self.on_disconnect is not None:
                    self.on_disconnect()
                logger.warning("CCXT %s subscription failed: %s", method, type(exc).__name__)
                if state["terminal_error"]:
                    return
                if _is_ccxt_rate_limit_error(exc):
                    sleep_for = max(delay, 2.0)
                    stagger = (sum(ord(ch) for ch in f"{method}:{key[1]}") % 100) / 400.0 * sleep_for
                    await asyncio.sleep(sleep_for + stagger)
                    delay = min(max(delay * 2, 4.0), 30.0)
                else:
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 10)

    def _publish(self, key, value, snapshot=False, scope=None):
        method, encoded = key
        if method == "watch_orders" and self.on_orders:
            self.on_orders(value, scope if scope is not None else json.loads(encoded).get("params", {}), snapshot)
        elif method == "watch_balance" and self.on_balance:
            self.on_balance(value)
        with self._condition:
            if method in _MARKET_DATA_METHODS and key not in self._states:
                return
            state = self._states.setdefault(key, {})
            state.update(value=deepcopy(value), at=time.monotonic(), error=None)
            state["snapshot_seen"] = state.get("snapshot_seen", False) or snapshot
            self._condition.notify_all()

    def _phemex_message(self, client, message):
        with self._condition:
            scope = self._private_request_scopes.pop(message.get("id"), None)
            if scope is not None:
                success = (message.get("result") or {}).get("status") == "success" and not message.get("error")
                if success:
                    self._private_acks[scope] = {"ready": True}
                else:
                    import ccxt

                    self._private_acks[scope] = {"error": ccxt.ExchangeError("Phemex rejected the private subscription")}
                self._condition.notify_all()
        for field, balance_scope in (("wallets", {"type": "spot"}),
                                     ("accounts", {"type": "swap"}),
                                     ("accounts_p", {"type": "swap", "settle": "USDT"})):
            if field not in message:
                continue
            key = self._key("watch_balance", {"params": balance_scope})
            snapshot = message.get("type") == "snapshot"
            with self._condition:
                # wo snapshots replace all spot wallets; AOP snapshots replace
                # one collateral account, not the entire perpetual family.
                previous = {} if snapshot and field == "wallets" else deepcopy(
                    self._states.get(key, {}).get("value", {}))
            rows = {code: value for code, value in previous.items()
                    if isinstance(value, dict) and "total" in value}
            # CCXT has already parsed the frame. Keep each account family's
            # values separate from its shared, cross-family balance cache.
            for raw_balance in message[field]:
                code = client.safe_currency_code(raw_balance["currency"])
                rows[code] = deepcopy(client.balance[code])
            balance = {**rows, **{name: {code: row.get(name) for code, row in rows.items()}
                                  for name in ("free", "used", "total")}}
            self._publish(key, balance, snapshot=snapshot)
        if "orders_p" in message:
            raw, scope = message["orders_p"], {"type": "swap", "settle": "USDT"}
        elif "orders" in message:
            raw = message["orders"]
            scope = {"type": "spot"} if isinstance(raw, dict) else {"type": "swap"}
        else:
            return
        if isinstance(raw, dict):
            orders = [client.parse_order(item) for item in raw.get("open", []) + raw.get("closed", [])]
        else:
            orders = [client.parse_ws_swap_order(item) for item in raw]
        # USDT here selects CCXT's V2 protocol, not a settlement-currency
        # filter: the aop_p account channel contains every V2 settlement.
        key = self._key("watch_orders", {"params": scope})
        if scope["type"] == "spot":
            self._publish(key, orders, snapshot=message.get("type") == "snapshot")
            return
        account_field = "accounts_p" if "orders_p" in message else "accounts"
        currencies = {client.safe_currency_code(row["currency"])
                      for row in message.get(account_field, [])}
        groups = {currency: [] for currency in currencies}
        for order in orders:
            market = (self.api.markets or {}).get(order.get("symbol")) or {}
            currency = market.get("settle")
            if currency is None and len(currencies) == 1:
                currency = next(iter(currencies))
            groups.setdefault(currency, []).append(order)
        if not groups:
            self._publish(key, orders, snapshot=message.get("type") == "snapshot")
        for currency, account_orders in groups.items():
            account_scope = {**scope, "currency": currency} if currency is not None else scope
            self._publish(key, account_orders, snapshot=message.get("type") == "snapshot",
                          scope=account_scope)
