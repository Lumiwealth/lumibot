"""Comprehensive offline unit tests for traders and trading_builtins.

Covers:
- lumibot/trading_builtins/safe_list.py
- lumibot/trading_builtins/custom_stream.py
- lumibot/trading_builtins/ccxt_stream.py
- lumibot/traders/trader.py
- lumibot/traders/debug_log_trader.py
"""

from __future__ import annotations

import asyncio
import csv
import logging
import queue
import signal
import sys
import threading
import time
import types
from pathlib import Path
from unittest.mock import MagicMock

import ccxt
import pytest

from lumibot.traders.debug_log_trader import DebugLogTrader
from lumibot.traders.trader import PROFILE_COLUMNS, Trader, write_yappi_profile_csv
from lumibot.trading_builtins import ccxt_stream as ccxt_stream_mod
from lumibot.trading_builtins.ccxt_stream import CcxtStream
from lumibot.trading_builtins.custom_stream import CustomStream, PollingStream
from lumibot.trading_builtins.safe_list import SafeList, SafeOrderDict


# =============================================================================
# 1. lumibot/trading_builtins/safe_list.py
# =============================================================================


class _OrderPrivateId:
    def __init__(self, ident, symbol="AAPL", status="open"):
        self._identifier = ident
        self.symbol = symbol
        self.status = status


class _OrderPublicId:
    def __init__(self, ident, symbol="MSFT", status="new"):
        self.identifier = ident
        self.symbol = symbol
        self.status = status


class _OrderNoId:
    def __init__(self, symbol="SPY"):
        self.symbol = symbol


class TestSafeListAndSafeOrderDict:
    @pytest.mark.parametrize("use_lock", [False, True])
    def test_safe_list_full_api(self, use_lock):
        lock = threading.RLock() if use_lock else None

        with pytest.raises(ValueError, match="RLock"):
            SafeList(threading.Lock())  # Lock != RLock

        sl = SafeList(lock)
        assert not sl
        assert len(sl) == 0
        assert repr(sl) == "[]"

        sl.append("a")
        sl.extend([])  # empty extend does not bump revision
        assert sl.revision == 1
        sl.extend(["b", "c"])
        assert sl.revision == 2
        assert bool(sl) is True
        assert len(sl) == 3
        assert "b" in sl
        assert list(sl) == ["a", "b", "c"]
        assert sl[1] == "b"

        sl[1] = "B"
        assert sl[1] == "B"
        assert sl.revision == 3
        assert sl.non_fifo_revision == 1

        # __add__ deduplicates union
        sl2 = SafeList(lock, initial=["B", "d"])
        combined = sl + sl2
        assert set(combined.get_list()) == {"a", "B", "c", "d"}

        # remove by value
        sl.remove("B")
        assert "B" not in sl
        assert sl.non_fifo_revision == 2

        # remove with non-string key raises
        with pytest.raises(ValueError, match="key must be a string"):
            sl.remove("a", key=123)

        # remove_all on single-item and empty list
        sl_one = SafeList(lock, initial=["only"])
        sl_one.remove_all()
        assert len(sl_one) == 0
        sl_one.remove_all()
        assert len(sl_one) == 0

    @pytest.mark.parametrize("use_lock", [False, True])
    def test_safe_list_remove_by_identifier_and_custom_key(self, use_lock):
        lock = threading.RLock() if use_lock else None
        o1 = _OrderPrivateId("id-1", symbol="AAPL")
        o2 = _OrderPublicId("id-2", symbol="MSFT")
        o3 = _OrderNoId(symbol="SPY")
        sl = SafeList(lock, initial=[o1, o2, o3])

        # key="identifier" finds both _identifier and identifier, and safely skips missing match
        sl.remove("id-1", key="identifier")
        assert o1 not in sl
        sl.remove("id-2", key="identifier")
        assert o2 not in sl
        rev_before = sl.revision
        sl.remove("missing-id", key="identifier")
        assert sl.revision == rev_before

        # Arbitrary attribute key
        sl.append(o1)
        sl.remove("NOPE", key="symbol")
        assert sl.revision == rev_before + 1
        sl.remove("SPY", key="symbol")
        assert o3 not in sl
        assert sl.get_list() == [o1]

    @pytest.mark.parametrize("use_lock", [False, True])
    def test_safe_list_trim_to_last(self, use_lock):
        lock = threading.RLock() if use_lock else None
        sl = SafeList(lock, initial=[1, 2, 3, 4, 5])

        # keep_last >= len -> 0 removed
        assert sl.trim_to_last(5) == 0
        assert sl.trim_to_last(10) == 0
        assert sl.trimmed_count == 0

        # keep_last < len -> keeps last 2
        assert sl.trim_to_last(2) == 3
        assert sl.get_list() == [4, 5]
        assert sl.trimmed_count == 3

        # keep_last <= 0 -> empties list
        assert sl.trim_to_last(0) == 2
        assert sl.get_list() == []
        assert sl.trimmed_count == 5

        # keep_last <= 0 on already empty list -> 0 removed, no revision bump
        rev = sl.revision
        assert sl.trim_to_last(-1) == 0
        assert sl.revision == rev

    @pytest.mark.parametrize("use_lock", [False, True])
    def test_safe_order_dict_full_api(self, use_lock):
        lock = threading.RLock() if use_lock else None

        with pytest.raises(ValueError, match="RLock"):
            SafeOrderDict(lock="not-a-lock")

        o1 = _OrderPrivateId("ord-1", symbol="AAPL", status="open")
        o2 = _OrderPublicId("ord-2", symbol="MSFT", status="filled")
        o3 = _OrderPrivateId(300, symbol="TSLA", status="canceled")
        no_id = _OrderNoId()

        sd = SafeOrderDict(lock=lock, initial=[o1])
        assert bool(sd) is True
        assert len(sd) == 1
        assert repr(sd) == repr([o1])
        assert "ord-1" in sd
        assert o1 in sd
        assert o2 not in sd
        assert no_id not in sd

        # append without identifier raises
        with pytest.raises(ValueError, match="identifier"):
            sd.append(no_id)

        sd.extend([o2, o3])
        assert len(sd) == 3
        assert list(sd) == [o1, o2, o3]
        assert list(sd.get_list()) == [o1, o2, o3]

        # get_by_identifier: None, str, int, missing
        assert sd.get_by_identifier(None) is None
        assert sd.get_by_identifier("ord-1") is o1
        assert sd.get_by_identifier(300) is o3
        assert sd.get_by_identifier("nope") is None

        # remove by string key (present & absent)
        sd.remove("ord-1")
        assert "ord-1" not in sd
        rev = sd.revision
        sd.remove("does-not-exist")
        assert sd.revision == rev

        # remove by object (present, absent, no_id)
        sd.remove(o2)
        assert o2 not in sd
        sd.remove(o2)  # already gone
        sd.remove(no_id)  # ignored

        # remove by key="identifier" (present & absent)
        sd.append(o1)
        sd.remove("ord-1", key="identifier")
        assert "ord-1" not in sd
        sd.remove("ord-1", key="identifier")

        # remove with invalid non-str key raises
        with pytest.raises(ValueError, match="key must be a string"):
            sd.remove("300", key=999)

        # remove by arbitrary key (missing & present)
        sd.remove("NOPE", key="status")
        assert len(sd) == 1
        sd.remove("canceled", key="status")
        assert len(sd) == 0
        assert not sd


# =============================================================================
# 2. lumibot/trading_builtins/custom_stream.py
# =============================================================================


class TestCustomStreamAndPollingStream:
    def test_custom_stream_sync_dispatch_queue_full_and_stop(self):
        stream = CustomStream()
        seen = []

        @stream.add_action("trade")
        def on_trade(price=0):
            seen.append(price)

        @stream.add_action("boom")
        def on_boom():
            raise RuntimeError("handler crash")

        # wait_until_complete=True runs inline, swallows handler errors
        stream.dispatch("trade", wait_until_complete=True, price=123.45)
        stream.dispatch("unregistered", wait_until_complete=True, x=1)
        stream.dispatch("boom", wait_until_complete=True)
        assert seen == [123.45]

        # _process_queue_event with payload=None
        stream._process_queue_event("trade", None)
        assert seen == [123.45, 0]

        # Async dispatch fills queue (maxsize 100), 101st drops cleanly
        for i in range(105):
            stream.dispatch("trade", price=i)
        assert stream._queue.qsize() == 100

        # stop() drains queue and prevents subsequent dispatches
        stream.stop()
        assert stream._queue.empty()
        stream.dispatch("trade", price=999)
        assert stream._queue.empty()

    def test_custom_stream_background_thread_error_and_empty_race(self):
        stream = CustomStream()
        done = threading.Event()
        seen = []

        @stream.add_action("ok")
        def on_ok(val):
            seen.append(val)

        @stream.add_action("fail_once")
        def on_fail_once():
            raise RuntimeError("transient error")

        @stream.add_action("fail_and_stop")
        def on_fail_and_stop():
            stream._stop_event.set()
            done.set()
            raise RuntimeError("stopping error")

        t = threading.Thread(target=stream.run, args=("test-stream",), daemon=True)
        stream._thread = t
        t.start()
        try:
            # Wait briefly for at least one queue.Empty cycle
            time.sleep(0.11)
            stream.dispatch("ok", val="hello")
            stream.dispatch("fail_once")
            stream.dispatch("ok", val="after-error")
            stream.dispatch("fail_and_stop")
            assert done.wait(timeout=2.0)
        finally:
            stream.stop()
            t.join(timeout=2.0)

        assert not t.is_alive()
        assert seen == ["hello", "after-error"]

        # Test queue.Empty break inside _run and Empty race inside stop()
        s2 = CustomStream()
        t2 = threading.Thread(target=s2._run, daemon=True)
        s2._thread = t2
        t2.start()
        time.sleep(0.01)
        s2.stop()
        assert not t2.is_alive()

        # Exercise `except queue.Empty:` inside stop() when empty() lies
        s3 = CustomStream()
        fake_q = MagicMock()
        fake_q.empty.return_value = False
        fake_q.get_nowait.side_effect = queue.Empty()
        s3._queue = fake_q
        s3.stop()

    def test_polling_stream_poll_lifecycle_and_errors(self):
        # Missing poll action raises ValueError
        unconfigured = PollingStream(polling_interval=0.05)
        with pytest.raises(ValueError, match="No action is defined"):
            unconfigured._poll()

        # Direct _poll() exception handling: queue.Full and generic Exception
        ps_err = PollingStream(polling_interval=0.05)
        ps_err.add_action(PollingStream.POLL_EVENT)(lambda: (_ for _ in ()).throw(queue.Full()))
        ps_err._poll()  # handled gracefully

        ps_err.add_action(PollingStream.POLL_EVENT)(lambda: (_ for _ in ()).throw(RuntimeError("poll boom")))
        ps_err._poll()  # handled gracefully

        # Running PollingStream thread: processes dispatched event, runs poll on timeout, recovers from event error
        ps = PollingStream(polling_interval=0.05)
        polled = threading.Event()
        events = []

        @ps.add_action(PollingStream.POLL_EVENT)
        def do_poll():
            events.append("poll")
            polled.set()

        @ps.add_action("msg")
        def on_msg(text):
            events.append(text)

        @ps.add_action("bad")
        def on_bad():
            raise RuntimeError("bad event")

        @ps.add_action("bad_stop")
        def on_bad_stop():
            ps._stop_event.set()
            raise RuntimeError("stop after bad")

        t = threading.Thread(target=ps.run, args=("poll-test",), daemon=True)
        ps._thread = t
        t.start()
        try:
            ps.dispatch("msg", text="m1")
            ps.dispatch("bad")
            assert polled.wait(timeout=2.0)
            ps.dispatch("bad_stop")
            t.join(timeout=2.0)
        finally:
            ps.stop()
            t.join(timeout=2.0)

        assert not t.is_alive()
        assert "m1" in events
        assert "poll" in events

        # Also exercise queue.Empty + stop_event set break in PollingStream._run
        ps2 = PollingStream(polling_interval=0.05)
        ps2.add_action(PollingStream.POLL_EVENT)(lambda: None)
        t2 = threading.Thread(target=ps2._run, daemon=True)
        ps2._thread = t2
        t2.start()
        time.sleep(0.01)
        ps2.stop()
        assert not t2.is_alive()


# =============================================================================
# 3. lumibot/trading_builtins/ccxt_stream.py
# =============================================================================


class _FakeCcxtProClient:
    def __init__(self, id_="kraken", watch_handlers=None):
        self.id = id_
        self.urls = {}
        self.markets = {"BTC/USDT": {"id": "BTCUSDT"}}
        self.currencies = {"BTC": {"id": "BTC"}}
        self.markets_by_id = {"BTCUSDT": {"id": "BTCUSDT"}}
        self.balance = {}
        self.sandbox_calls = []
        self.closed = False
        self._req_counter = 0
        self._watch_handlers = watch_handlers or {}

    def set_sandbox_mode(self, flag):
        self.sandbox_calls.append(flag)

    def set_markets(self, markets, currencies=None):
        self.markets = dict(markets)
        self.currencies = dict(currencies or {})

    def request_id(self):
        self._req_counter += 1
        return self._req_counter

    def safe_currency_code(self, code):
        return str(code).upper()

    def parse_order(self, item):
        return {"id": item["id"], "symbol": item["symbol"], "parsed": "spot"}

    def parse_ws_swap_order(self, item):
        return {"id": item["id"], "symbol": item["symbol"], "parsed": "swap"}

    async def close(self):
        self.closed = True

    def __getattr__(self, name):
        if name in self._watch_handlers:
            return self._watch_handlers[name]
        raise AttributeError(name)


def _make_api(id_="kraken", markets=None, currencies=None):
    return types.SimpleNamespace(
        id=id_,
        markets=markets if markets is not None else {"BTC/USDT": {"id": "BTCUSDT", "settle": "USDT", "info": {"type": "spot", "junk": 1}}},
        currencies=currencies if currencies is not None else {"USDT": {"code": "USDT"}},
    )


class TestCcxtStream:
    def test_watch_params_and_start_stop_lifecycle(self):
        phemex_api = _make_api(
            id_="phemex",
            markets={"BTC/USDT:USDT": {"info": {"type": "PerpetualV2"}}},
        )
        stream = CcxtStream(phemex_api, {"sandbox": True})
        assert stream.watch_params("watch_ticker", "BTC/USDT:USDT") == {"method": "perp_market24h_pack_p.subscribe"}
        assert stream.watch_params("watch_order_book", "BTC/USDT:USDT") == {"method": "orderbook_p.subscribe"}
        assert stream.watch_params("watch_orders", "BTC/USDT:USDT") == {}
        assert stream.watch_params("watch_ticker", "UNKNOWN") == {}

        # Start idempotency + stop + start after stop raises
        stream.start()
        stream.start()
        stream.stop()
        with pytest.raises(RuntimeError, match="closed"):
            stream.start()

        # Start timeout branch
        s_timeout = CcxtStream(_make_api(), {})
        s_timeout._thread = MagicMock()
        s_timeout._ready = MagicMock(wait=MagicMock(return_value=False))
        with pytest.raises(TimeoutError, match="did not start"):
            s_timeout.start()

        # Stop timeout branch when thread stays alive
        s_stuck = CcxtStream(_make_api(), {})
        fake_thread = MagicMock()
        fake_thread.is_alive.return_value = True
        s_stuck._thread = fake_thread
        with pytest.raises(TimeoutError, match="did not close"):
            s_stuck.stop()

    def test_snapshot_publish_callbacks_and_dedup_subscribe(self):
        orders_cb = []
        balance_cb = []
        ticker_calls = 0

        async def watch_ticker(symbol=None, params=None):
            nonlocal ticker_calls
            ticker_calls += 1
            if ticker_calls == 1:
                return {"symbol": symbol, "last": 50000.0}
            await asyncio.sleep(5)
            return {"symbol": symbol, "last": 50001.0}

        async def watch_orders(params=None):
            await asyncio.sleep(0.01)
            return [{"id": "o1"}]

        async def watch_balance(params=None):
            await asyncio.sleep(0.01)
            return {"USDT": {"total": 100.0}}

        fake_client = _FakeCcxtProClient(
            id_="kraken",
            watch_handlers={
                "watch_ticker": watch_ticker,
                "watch_orders": watch_orders,
                "watch_balance": watch_balance,
            },
        )
        stream = CcxtStream(
            _make_api("kraken"),
            {"sandbox": False},
            on_orders=lambda val, scope, snap: orders_cb.append((val, scope, snap)),
            on_balance=lambda val: balance_cb.append(val),
            client_factory=lambda: fake_client,
        )
        try:
            k1 = stream.subscribe("watch_ticker", symbol="BTC/USDT")
            k2 = stream.subscribe("watch_ticker", symbol="BTC/USDT")
            assert k1 == k2

            snap = stream.snapshot("watch_ticker", symbol="BTC/USDT", timeout=2.0, max_age=5.0)
            assert snap == {"symbol": "BTC/USDT", "last": 50000.0}

            # Mutating returned deepcopy does not mutate internal state
            snap["last"] = -1
            assert stream.snapshot("watch_ticker", symbol="BTC/USDT", timeout=2.0, max_age=None)["last"] == 50000.0

            ord_snap = stream.snapshot("watch_orders", timeout=2.0)
            bal_snap = stream.snapshot("watch_balance", timeout=2.0)
            assert ord_snap == [{"id": "o1"}]
            assert bal_snap == {"USDT": {"total": 100.0}}
            assert len(orders_cb) >= 1
            assert len(balance_cb) >= 1
        finally:
            stream.stop()

        assert fake_client.closed is True
        assert fake_client.markets == {}
        assert fake_client.currencies == {}
        assert fake_client.markets_by_id == {}

    def test_watch_errors_disconnect_terminal_and_snapshot_timeouts(self, monkeypatch):
        disconnects = []
        attempts = {"net": 0}
        real_sleep = asyncio.sleep

        async def watch_flaky(symbol=None):
            attempts["net"] += 1
            if attempts["net"] == 1:
                raise ccxt.NetworkError("drop")
            if attempts["net"] == 2:
                return {"ok": True}
            await real_sleep(5)
            return {"ok": True}

        async def watch_auth_fail(symbol=None):
            raise ccxt.AuthenticationError("bad key")

        async def watch_slow(symbol=None):
            await real_sleep(5)
            return {"late": True}

        fake_client = _FakeCcxtProClient(
            id_="kraken",
            watch_handlers={
                "watch_ticker": watch_flaky,
                "watch_trades": watch_auth_fail,
                "watch_ohlcv": watch_slow,
            },
        )
        # Speed up retry backoff sleep inside _watch
        async def fast_sleep(delay):
            await real_sleep(0.005 if delay < 1 else delay)

        monkeypatch.setattr(ccxt_stream_mod.asyncio, "sleep", fast_sleep)

        stream = CcxtStream(
            _make_api("kraken"),
            {"sandbox": False},
            client_factory=lambda: fake_client,
            on_disconnect=lambda: disconnects.append(True),
        )
        try:
            # Network error triggers on_disconnect, retries, then succeeds
            res = stream.snapshot("watch_ticker", symbol="BTC/USDT", timeout=2.0)
            assert res == {"ok": True}
            assert len(disconnects) >= 1

            # require_snapshot=True times out when only non-snapshot values exist
            with pytest.raises(TimeoutError, match="No usable CCXT watch_ticker"):
                stream.snapshot("watch_ticker", symbol="BTC/USDT", timeout=0.01, require_snapshot=True)

            # Terminal AuthenticationError propagates immediately
            with pytest.raises(ccxt.AuthenticationError):
                stream.snapshot("watch_trades", symbol="BTC/USDT", timeout=2.0)

            # Missing method on client raises ccxt.NotSupported (terminal)
            with pytest.raises(ccxt.NotSupported):
                stream.snapshot("watch_nonexistent", symbol="BTC/USDT", timeout=2.0)

            # Timeout waiting for slow watch
            with pytest.raises(TimeoutError, match="No usable CCXT watch_ohlcv"):
                stream.snapshot("watch_ohlcv", symbol="BTC/USDT", timeout=0.01)

            # Waiting for snapshot while stream stops raises RuntimeError
            err_box = []

            def waiter():
                try:
                    stream.snapshot("watch_ohlcv", symbol="BTC/USDT", timeout=5.0)
                except Exception as exc:
                    err_box.append(exc)

            wt = threading.Thread(target=waiter, daemon=True)
            wt.start()
            time.sleep(0.01)
            stream.stop()
            wt.join(timeout=2.0)
            assert len(err_box) == 1 and isinstance(err_box[0], RuntimeError)
        finally:
            stream.stop()

    def test_get_client_default_ccxt_pro_binance_phemex_and_unsupported(self, monkeypatch):
        partner_applied = []
        created_configs = []

        class _BaseExchange:
            def __init__(self, cfg):
                created_configs.append(dict(cfg))
                self.id = cfg.get("_id", "phemex")
                self.urls = {"demo": "https://demo"}
                self.markets = {}
                self.currencies = {}
                self.demo_enabled = False
                self.sandbox_flag = None
                self.handled_messages = []

            def enable_demo_trading(self, flag):
                self.demo_enabled = flag

            def set_sandbox_mode(self, flag):
                self.sandbox_flag = flag

            def set_markets(self, markets, currencies=None):
                self.markets = markets
                self.currencies = currencies

            def handle_message(self, socket, message):
                self.handled_messages.append(message)

        class _BinanceExchange(_BaseExchange):
            def __init__(self, cfg):
                cfg = {**cfg, "_id": "binanceusdm"}
                super().__init__(cfg)

        class _PhemexExchange(_BaseExchange):
            def __init__(self, cfg):
                cfg = {**cfg, "_id": "phemex"}
                super().__init__(cfg)

        fake_ccxt_pro = types.ModuleType("ccxt.pro")
        fake_ccxt_pro.binanceusdm = _BinanceExchange
        fake_ccxt_pro.phemex = _PhemexExchange
        monkeypatch.setitem(sys.modules, "ccxt.pro", fake_ccxt_pro)
        monkeypatch.setattr(ccxt, "pro", fake_ccxt_pro, raising=False)
        monkeypatch.setattr(
            "lumibot.tools.ccxt_partner_ids.apply_partner_config",
            lambda client: partner_applied.append(client.id),
        )

        # 1) Unsupported exchange raises ccxt.NotSupported
        s_bad = CcxtStream(_make_api("unknown_exchange"), {"sandbox": True})
        with pytest.raises(ccxt.NotSupported):
            s_bad._get_client()

        # 2) Binance USDM sandbox=True flips client_config["sandbox"]=False and enables demo trading
        s_bin = CcxtStream(_make_api("binanceusdm"), {"sandbox": True})
        c_bin = s_bin._get_client()
        assert created_configs[-1]["sandbox"] is False
        assert c_bin.demo_enabled is True
        assert s_bin._get_client() is c_bin  # cached

        # 3) Phemex wraps handle_message to invoke stream._phemex_message
        s_phx = CcxtStream(_make_api("phemex"), {"sandbox": False})
        phemex_msgs = []
        s_phx._phemex_message = lambda cli, msg: phemex_msgs.append(msg)
        c_phx = s_phx._get_client()
        c_phx.handle_message(None, {"ping": 1})
        assert c_phx.handled_messages == [{"ping": 1}]
        assert phemex_msgs == [{"ping": 1}]
        assert "binanceusdm" in partner_applied and "phemex" in partner_applied

    def test_phemex_private_ack_wait_subscribed_and_native_frames(self):
        orders_events = []
        balance_events = []

        phemex_api = _make_api(
            id_="phemex",
            markets={
                "BTC/USDT:USDT": {"settle": "USDT"},
                "ETH/USDC:USDC": {"settle": "USDC"},
                "NO_SETTLE": {},
            },
        )
        stream = CcxtStream(
            phemex_api,
            {"sandbox": False},
            on_orders=lambda val, scope, snap: orders_events.append((val, scope, snap)),
            on_balance=lambda val: balance_events.append(val),
        )
        fake_client = _FakeCcxtProClient(id_="phemex")
        fake_client.balance = {
            "USDT": {"free": 80.0, "used": 20.0, "total": 100.0},
            "USDC": {"free": 50.0, "used": 0.0, "total": 50.0},
            "BTC": {"free": 1.0, "used": 0.0, "total": 1.0},
        }

        # 1) Ack success & ack failure
        scope_ok = stream._key("private", {"type": "swap"})
        scope_err = stream._key("private", {"type": "spot"})
        stream._private_request_scopes[101] = scope_ok
        stream._private_request_scopes[102] = scope_err
        stream._phemex_message(fake_client, {"id": 101, "result": {"status": "success"}})
        stream._phemex_message(fake_client, {"id": 102, "error": {"code": 401}})
        assert stream._private_acks[scope_ok] == {"ready": True}
        assert isinstance(stream._private_acks[scope_err]["error"], ccxt.ExchangeError)

        # 2) Balance frames: spot wallets snapshot & incremental, swap accounts, swap accounts_p
        stream._phemex_message(fake_client, {"type": "snapshot", "wallets": [{"currency": "BTC"}]})
        stream._phemex_message(fake_client, {"type": "incremental", "wallets": [{"currency": "USDT"}]})
        spot_bal_key = stream._key("watch_balance", {"params": {"type": "spot"}})
        assert set(stream._states[spot_bal_key]["value"]["total"].keys()) == {"BTC", "USDT"}
        assert stream._states[spot_bal_key]["snapshot_seen"] is True

        # Swap accounts_p snapshot preserves previous settlement coin while updating new one
        stream._phemex_message(fake_client, {"type": "snapshot", "accounts_p": [{"currency": "USDT"}]})
        stream._phemex_message(fake_client, {"type": "snapshot", "accounts_p": [{"currency": "USDC"}]})
        swap_bal_key = stream._key("watch_balance", {"params": {"type": "swap", "settle": "USDT"}})
        assert set(stream._states[swap_bal_key]["value"]["total"].keys()) == {"USDT", "USDC"}

        # 3) Spot orders dict (open + closed)
        stream._phemex_message(
            fake_client,
            {
                "type": "snapshot",
                "orders": {
                    "open": [{"id": "s1", "symbol": "BTC/USDT"}],
                    "closed": [{"id": "s2", "symbol": "BTC/USDT"}],
                },
            },
        )
        assert orders_events[-1][0] == [
            {"id": "s1", "symbol": "BTC/USDT", "parsed": "spot"},
            {"id": "s2", "symbol": "BTC/USDT", "parsed": "spot"},
        ]
        assert orders_events[-1][1] == {"type": "spot"}
        assert orders_events[-1][2] is True

        # 4) Swap orders_p grouped by settle currency (including empty group for USDC account)
        orders_events.clear()
        stream._phemex_message(
            fake_client,
            {
                "type": "snapshot",
                "accounts_p": [{"currency": "USDT"}, {"currency": "USDC"}],
                "orders_p": [{"id": "p1", "symbol": "BTC/USDT:USDT"}],
            },
        )
        by_curr = {scope["currency"]: val for val, scope, _ in orders_events}
        assert len(by_curr["USDT"]) == 1
        assert by_curr["USDC"] == []

        # 5) Swap orders (list) where order market has settle=None and single account currency -> falls back to sole currency
        orders_events.clear()
        stream._phemex_message(
            fake_client,
            {
                "type": "incremental",
                "accounts": [{"currency": "BTC"}],
                "orders": [{"id": "sw1", "symbol": "NO_SETTLE"}],
            },
        )
        assert orders_events[-1][1] == {"type": "swap", "currency": "BTC"}

        # 6) Swap orders (list) with NO accounts and empty orders -> empty groups publishes directly
        orders_events.clear()
        stream._phemex_message(fake_client, {"type": "snapshot", "orders": []})
        assert len(orders_events) == 1
        assert orders_events[0][0] == []

    def test_phemex_watch_and_wait_subscribed_branches(self):
        ack_trigger = {"mode": "ok"}

        async def watch_orders(params=None):
            req_id = params.get("id")
            if ack_trigger["mode"] == "ok":
                stream._phemex_message(fake_client, {"id": req_id, "result": {"status": "success"}})
                await asyncio.sleep(5)
                return []
            if ack_trigger["mode"] == "reject":
                stream._phemex_message(fake_client, {"id": req_id, "error": {"msg": "denied"}})
                await asyncio.sleep(5)
                return []
            if ack_trigger["mode"] == "terminal":
                raise ccxt.AuthenticationError("bad phemex key")
            await asyncio.sleep(5)
            return []

        fake_client = _FakeCcxtProClient(id_="phemex", watch_handlers={"watch_orders": watch_orders})
        stream = CcxtStream(_make_api("phemex"), {"sandbox": False}, client_factory=lambda: fake_client)
        try:
            # 1) Ack succeeds
            stream.wait_subscribed("watch_orders", params={"type": "swap"}, timeout=2.0)

            # 2) Ack rejected -> raises ExchangeError
            ack_trigger["mode"] = "reject"
            with pytest.raises(ccxt.ExchangeError):
                stream.wait_subscribed("watch_orders", params={"type": "spot"}, timeout=2.0)

            # 3) Terminal error on watch -> raises AuthenticationError
            ack_trigger["mode"] = "terminal"
            with pytest.raises(ccxt.AuthenticationError):
                stream.wait_subscribed("watch_orders", params={"type": "swap", "settle": "USDC"}, timeout=2.0)

            # 4) Timeout waiting for ack -> raises TimeoutError
            ack_trigger["mode"] = "hang"
            with pytest.raises(TimeoutError, match="not acknowledged"):
                stream.wait_subscribed("watch_orders", params={"type": "swap", "settle": "ETH"}, timeout=0.01)

            # 5) Stop while waiting -> raises RuntimeError
            err_box = []

            def wait_fn():
                try:
                    stream.wait_subscribed("watch_orders", params={"type": "swap", "settle": "SOL"}, timeout=5.0)
                except Exception as exc:
                    err_box.append(exc)

            wt = threading.Thread(target=wait_fn, daemon=True)
            wt.start()
            time.sleep(0.01)
            stream.stop()
            wt.join(timeout=2.0)
            assert len(err_box) == 1 and isinstance(err_box[0], RuntimeError)
        finally:
            stream.stop()


# =============================================================================
# 4 & 5. lumibot/traders/trader.py and lumibot/traders/debug_log_trader.py
# =============================================================================


class _FakeExecutor:
    def __init__(self, name="TestStrat", result=None, exception=None, abrupt_closing=False, strat=None):
        self.name = name
        self.result = result if result is not None else {"sharpe": 1.5}
        self.exception = exception
        self.abrupt_closing = abrupt_closing
        self.strategy = strat or types.SimpleNamespace(_name=name)
        self.started = False
        self.joined = False
        self.ran_once = False
        self.stopped = False

    def start(self):
        self.started = True

    def join(self):
        self.joined = True

    def run_once(self):
        self.ran_once = True

    def stop(self):
        self.stopped = True


def _make_strategy(name="TestStrat", is_backtest=False, analyze=True, executor=None):
    broker = MagicMock()
    broker.is_backtesting_broker.return_value = is_backtest
    strat = MagicMock()
    strat._name = name
    strat.name = name
    strat.broker = broker
    strat.backtesting_start = "2024-01-01"
    strat.backtesting_end = "2024-01-05"
    strat._analyze_backtest = analyze
    strat._executor = executor or _FakeExecutor(name=name, strat=strat)
    return strat


class TestTraderAndDebugLogTrader:
    def test_write_yappi_profile_csv_folding_sorting_and_truncation(self, tmp_path):
        stats = [
            types.SimpleNamespace(full_name="mod:10 foo", module="mod", lineno=10, name="foo", ncall=2, nactualcall=2, ttot=1.5, tsub=0.5),
            types.SimpleNamespace(full_name="mod:10 foo", module="mod", lineno=10, name="foo", ncall=3, nactualcall=1, ttot=2.5, tsub=1.0),
            types.SimpleNamespace(full_name="mod:20 bar", module="mod", lineno=20, name="bar", ncall=0, nactualcall=0, ttot=5.0, tsub=5.0),
            types.SimpleNamespace(full_name="mod:30 baz", module="mod", lineno=30, name="baz", ncall=1, nactualcall=1, ttot=0.1, tsub=0.1),
        ]
        callback_returns = []

        class _FakeYappi:
            @staticmethod
            def get_func_stats(filter_callback=None):
                for s in stats:
                    callback_returns.append(filter_callback(s))

        out_csv = tmp_path / "nested" / "profile.csv"
        written = write_yappi_profile_csv(_FakeYappi, out_csv, max_rows=2)
        assert written == 2
        assert callback_returns == [False, False, False, False]

        with out_csv.open("r", encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
        assert rows[0] == PROFILE_COLUMNS
        # Row 1: bar (ttot=5.0, ncall=0 -> tavg=0.0)
        assert rows[1][0] == "mod:20 bar"
        assert float(rows[1][8]) == 0.0
        # Row 2: foo folded (ncall=5, nactual=3, ttot=4.0, tsub=1.5, tavg=0.8)
        assert rows[2][0] == "mod:10 foo"
        assert int(rows[2][4]) == 5
        assert int(rows[2][5]) == 3
        assert float(rows[2][6]) == pytest.approx(4.0)
        assert float(rows[2][8]) == pytest.approx(0.8)
        assert rows[2][9] == "all"

    def test_init_debug_log_trader_and_validation_errors(self, tmp_path, monkeypatch):
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_startup_tip", lambda lg: None)

        with pytest.raises(ValueError, match="logfile must be a string"):
            Trader(logfile=12345)

        log_path = tmp_path / "sub" / "trader.log"
        t = Trader(logfile=str(log_path), backtest=True, debug=False, quiet_logs=True)
        assert t.logfile == log_path
        assert t.logdir == log_path.parent
        assert log_path.parent.exists()
        assert t.is_backtest_broker is False

        dlt = DebugLogTrader()
        assert dlt.debug is True
        assert dlt.logfile is None
        assert dlt.logdir == Path("logs")

        # No strategies
        with pytest.raises(RuntimeError, match="No strategies to run"):
            dlt.run_all()

        # Mismatched backtest flag
        t_mismatch = Trader(backtest=False, strategies=[_make_strategy(is_backtest=True)])
        with pytest.raises(RuntimeError, match="cannot mix backtesting and live"):
            t_mismatch.run_all()

        # Multiple backtest strategies
        t_multi_bt = Trader(backtest=True, strategies=[_make_strategy("s1", True), _make_strategy("s2", True)])
        with pytest.raises(Exception, match="only backtest one"):
            t_multi_bt.run_all()

        # Multiple live strategies
        t_multi_live = Trader(backtest=False)
        t_multi_live.add_strategy(_make_strategy("s1", False))
        t_multi_live.add_strategy(_make_strategy("s2", False))
        with pytest.raises(NotImplementedError, match="multiple live strategies"):
            t_multi_live.run_all()

        # run_once + async_
        t_live = Trader(backtest=False, strategies=[_make_strategy("s1", False)])
        with pytest.raises(RuntimeError, match="run_once cannot be combined"):
            t_live.run_all(async_=True, run_once=True)

        # run_once + backtest
        t_bt = Trader(backtest=True, strategies=[_make_strategy("s1", True)])
        with pytest.raises(RuntimeError, match="only supported for live"):
            t_bt.run_all(run_once=True)

    def test_live_run_all_async_run_once_exceptions_and_stop(self, monkeypatch):
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_startup_tip", lambda lg: None)
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_live_run_tip", lambda lg: None)
        monkeypatch.setattr(signal, "signal", lambda sig, handler: None)
        monkeypatch.setattr("lumibot.tools.lumibot_logger.set_log_level", lambda lvl: None)

        # 1) Live run_all(run_once=True)
        strat = _make_strategy("LiveStrat", is_backtest=False)
        trader = Trader(backtest=False, strategies=[strat])
        res = trader.run_all(run_once=True)
        assert res == {"LiveStrat": {"sharpe": 1.5}}
        assert strat._executor.ran_once is True
        assert strat._executor.started is False

        # 2) run_once propagates executor exception
        bad_exec = _FakeExecutor(name="BadLive", exception=ValueError("live crash"))
        t_err = Trader(backtest=False, strategies=[_make_strategy("BadLive", False, executor=bad_exec)])
        with pytest.raises(ValueError, match="live crash"):
            t_err.run_all(run_once=True)

        # 3) run_all_async starts pool without joining and returns strategies
        strat_async = _make_strategy("AsyncStrat", is_backtest=False)
        t_async = Trader(backtest=False, strategies=[strat_async])
        returned = t_async.run_all_async()
        assert returned == [strat_async]
        assert strat_async._executor.started is True
        assert strat_async._executor.joined is False

        # 4) _join_pool propagates executor exception
        bad_join_exec = _FakeExecutor(name="BadJoin", exception=RuntimeError("join crash"))
        t_join_err = Trader(backtest=False, strategies=[_make_strategy("BadJoin", False, executor=bad_join_exec)])
        with pytest.raises(RuntimeError, match="join crash"):
            t_join_err.run_all()
        assert bad_join_exec.joined is True

        # 5) stop_all stops active executors and skips those with abrupt_closing=True
        e1 = _FakeExecutor("E1", abrupt_closing=False)
        e2 = _FakeExecutor("E2", abrupt_closing=True)
        trader._pool = [e1, e2]
        trader.stop_all()
        assert e1.stopped is True
        assert e2.stopped is False

        # 6) signal.signal raising ValueError and running from a worker thread (non-main-thread branch)
        monkeypatch.setattr(signal, "signal", lambda s, h: (_ for _ in ()).throw(ValueError("not main thread")))
        strat_sig = _make_strategy("SigStrat", is_backtest=False)
        assert Trader(backtest=False, strategies=[strat_sig]).run_all() == {"SigStrat": {"sharpe": 1.5}}

        worker_result = {}

        def run_in_worker():
            worker_result["res"] = Trader(backtest=False, strategies=[_make_strategy("WorkerStrat", False)]).run_all()

        wt = threading.Thread(target=run_in_worker)
        wt.start()
        wt.join(timeout=2.0)
        assert worker_result["res"] == {"WorkerStrat": {"sharpe": 1.5}}

    def test_backtest_run_all_analysis_cache_summaries_and_yappi_profiling(self, tmp_path, monkeypatch):
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_startup_tip", lambda lg: None)
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_backtest_finished_tip", lambda lg: None)
        monkeypatch.setattr(signal, "signal", lambda sig, handler: None)
        monkeypatch.setattr("lumibot.tools.lumibot_logger.set_log_level", lambda lvl: None)
        monkeypatch.setattr("lumibot.tools.lumibot_logger.add_file_handler", lambda *a, **kw: None)

        # Fake yappi module
        yappi_calls = []

        class _FakeYappiMod:
            @staticmethod
            def set_clock_type(clock):
                yappi_calls.append(("clock", clock))

            @staticmethod
            def clear_stats():
                yappi_calls.append(("clear",))

            @staticmethod
            def start():
                yappi_calls.append(("start",))

            @staticmethod
            def stop():
                yappi_calls.append(("stop",))

            @staticmethod
            def get_func_stats(filter_callback=None):
                filter_callback(
                    types.SimpleNamespace(full_name="f:1 x", module="f", lineno=1, name="x", ncall=1, nactualcall=1, ttot=0.5, tsub=0.5)
                )

        monkeypatch.setitem(sys.modules, "yappi", _FakeYappiMod)
        monkeypatch.setenv("BACKTESTING_PROFILE", "yappi")

        strat = _make_strategy("BTStrat", is_backtest=True, analyze=True)
        trader = Trader(logfile=str(tmp_path / "bt.log"), backtest=True, quiet_logs=True, strategies=[strat])
        result = trader.run_all(base_filename="my_run")
        assert result == {"BTStrat": {"sharpe": 1.5}}
        strat.verify_backtest_inputs.assert_called_once()
        strat.backtest_analysis.assert_called_once()
        assert (tmp_path / "my_run_profile_yappi.csv").exists()
        assert ("clock", "wall") in yappi_calls
        assert ("start",) in yappi_calls
        assert ("stop",) in yappi_calls

        # Test cache summary exceptions swallowed + _analyze_backtest=False + yappi stop/clear failures
        class _FailingStopYappi(_FakeYappiMod):
            @staticmethod
            def stop():
                raise RuntimeError("stop failed")

            @staticmethod
            def clear_stats():
                if ("stop_err",) in yappi_calls:
                    raise RuntimeError("clear failed")
                yappi_calls.append(("stop_err",))

        monkeypatch.setitem(sys.modules, "yappi", _FailingStopYappi)
        monkeypatch.setattr("lumibot.tools.backtest_cache.get_backtest_cache", lambda: (_ for _ in ()).throw(RuntimeError("cache err")))
        monkeypatch.setattr("lumibot.tools.shared_bar_cache.log_run_summary", lambda: (_ for _ in ()).throw(RuntimeError("shared err")))

        strat2 = _make_strategy("BT2", is_backtest=True, analyze=False)
        trader2 = Trader(logfile=str(tmp_path / "bt2.log"), backtest=True, quiet_logs=False, strategies=[strat2])
        assert trader2.run_all() == {"BT2": {"sharpe": 1.5}}
        strat2.backtest_analysis.assert_not_called()

        # Test yappi start() failing -> sets _yappi=None and still completes
        class _FailingStartYappi(_FakeYappiMod):
            @staticmethod
            def start():
                raise RuntimeError("start failed")

        monkeypatch.setitem(sys.modules, "yappi", _FailingStartYappi)
        strat3 = _make_strategy("BT3", is_backtest=True, analyze=False)
        assert Trader(backtest=True, strategies=[strat3]).run_all() == {"BT3": {"sharpe": 1.5}}

        # Test _get_backtest_profiling_config with slotted strat where setattr fails
        class _SlottedStrat:
            __slots__ = ("broker", "_name")

            def __init__(self):
                self.broker = MagicMock()
                self.broker.is_backtesting_broker.return_value = True
                self._name = "Slotted"

        slotted = _SlottedStrat()
        t_slot = Trader(logfile=str(tmp_path / "slot.log"), backtest=True, strategies=[slotted])
        cfg = t_slot._get_backtest_profiling_config(strat=slotted, base_filename=None)
        assert cfg is not None and cfg.enabled is True and cfg.output_path.name == "Slotted_profile_yappi.csv"

        # Live broker returns None even with BACKTESTING_PROFILE=yappi
        t_live_prof = Trader(backtest=False, strategies=[_make_strategy("Live", is_backtest=False)])
        assert t_live_prof._get_backtest_profiling_config(strat=t_live_prof._strategies[0], base_filename=None) is None

        # Backtest broker without BACKTESTING_PROFILE=yappi returns None
        monkeypatch.delenv("BACKTESTING_PROFILE", raising=False)
        assert trader._get_backtest_profiling_config(strat=strat, base_filename=None) is None

    def test_set_logger_levels_file_handler_and_ibapi_suppression(self, tmp_path, monkeypatch):
        levels = []
        file_handlers = []
        monkeypatch.setattr("lumibot.tools.lumibot_logger.set_log_level", lambda lvl: levels.append(lvl))
        monkeypatch.setattr(
            "lumibot.tools.lumibot_logger.add_file_handler",
            lambda path, level=None, is_backtest=False: file_handlers.append((path, level, is_backtest)),
        )

        # Register an ibapi logger to verify suppression loop
        ib_logger = logging.getLogger("ibapi.test_cov_dummy")
        ib_logger.disabled = False
        ib_logger.setLevel(logging.INFO)
        try:
            # 1) debug=True + logfile
            t_dbg = Trader(logfile=str(tmp_path / "d.log"), backtest=True, debug=True, strategies=[_make_strategy(is_backtest=True)])
            t_dbg._set_logger()
            assert levels[-1] == "DEBUG"
            assert file_handlers[-1] == (str(tmp_path / "d.log"), "DEBUG", True)
            assert ib_logger.disabled is True
            assert ib_logger.level == logging.CRITICAL

            # 2) backtest + quiet_logs=True
            t_q = Trader(backtest=True, debug=False, quiet_logs=True, strategies=[_make_strategy(is_backtest=True)])
            t_q._set_logger()
            assert levels[-1] == "ERROR"

            # 3) backtest + quiet_logs=False
            t_bt = Trader(backtest=True, debug=False, quiet_logs=False, strategies=[_make_strategy(is_backtest=True)])
            t_bt._set_logger()
            assert levels[-1] == "INFO"

            # 4) live + debug=False + logfile
            t_live = Trader(logfile=str(tmp_path / "l.log"), backtest=False, debug=False, strategies=[_make_strategy(is_backtest=False)])
            t_live._set_logger()
            assert levels[-1] == "INFO"
            assert file_handlers[-1] == (str(tmp_path / "l.log"), "INFO", False)
        finally:
            ib_logger.disabled = False
            ib_logger.setLevel(logging.NOTSET)
