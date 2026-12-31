"""Regression tests for CCXT multi-asset balance batching, 429 retry, and stream bounds."""

import asyncio
import threading
import time
from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import ccxt
import pytest

from lumibot.entities import Asset
from lumibot.trading_builtins.ccxt_stream import CcxtStream
from tests.test_ccxt_unified_spot import make_broker  # noqa: F401


def _spot_market(template, base, quote="USD"):
    symbol = f"{base}/{quote}"
    market = deepcopy(template)
    market.update(
        id=f"{base}-{quote}",
        symbol=symbol,
        base=base,
        quote=quote,
        baseId=base,
        quoteId=quote,
        active=True,
        spot=True,
        contract=False,
        swap=False,
        future=False,
        option=False,
        type="spot",
    )
    return market


def test_multi_asset_balance_valuation_batches_with_fetch_tickers(make_broker):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    coins = [f"COIN{i}" for i in range(120)]
    broker.api.set_markets([_spot_market(template, coin, "USD") for coin in coins])
    totals = {"USD": 100.0, **{coin: 2.0 for coin in coins}}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})
    broker.api.fetch_ticker = Mock(side_effect=AssertionError("sequential fetch_ticker should not be called"))

    def fake_fetch_tickers(symbols=None, params=None):
        assert symbols is not None
        return {sym: {"symbol": sym, "last": 3.0} for sym in symbols}

    broker.api.fetch_tickers = Mock(side_effect=fake_fetch_tickers)

    cash, positions_value, portfolio_value = broker._get_balances_at_broker(Asset("USD", "forex"), None)

    assert cash == pytest.approx(100.0)
    assert positions_value == pytest.approx(120 * 2.0 * 3.0)
    assert portfolio_value == pytest.approx(100.0 + 720.0)
    assert broker.api.fetch_tickers.call_count == 1
    assert broker.api.fetch_ticker.call_count == 0


def test_large_symbol_set_chunks_fetch_tickers_calls(make_broker):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    coins = [f"TOK{i}" for i in range(250)]
    broker.api.set_markets([_spot_market(template, coin, "USD") for coin in coins])
    totals = {"USD": 50.0, **{coin: 1.0 for coin in coins}}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})
    broker.api.fetch_ticker = Mock(side_effect=AssertionError("sequential fetch_ticker should not be called"))
    broker.api.fetch_tickers = Mock(
        side_effect=lambda symbols=None, params=None: {sym: {"symbol": sym, "last": 2.0} for sym in symbols}
    )

    cash, positions_value, portfolio_value = broker._get_balances_at_broker(Asset("USD", "forex"), None)

    assert (cash, positions_value, portfolio_value) == (50.0, 500.0, 550.0)
    assert broker.api.fetch_tickers.call_count == 2
    chunk_sizes = [len(call.args[0]) for call in broker.api.fetch_tickers.call_args_list]
    assert chunk_sizes == [200, 50]


def test_concurrent_multi_asset_balance_calls_coalesce_via_short_cache(make_broker):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    coins = [f"ASSET{i}" for i in range(20)]
    broker.api.set_markets([_spot_market(template, coin, "USD") for coin in coins])
    totals = {"USD": 10.0, **{coin: 1.0 for coin in coins}}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})
    broker.api.fetch_ticker = Mock(side_effect=AssertionError("sequential fetch_ticker should not be called"))

    call_count = 0
    call_lock = threading.Lock()

    def slow_fetch_tickers(symbols=None, params=None):
        nonlocal call_count
        time.sleep(0.05)
        with call_lock:
            call_count += 1
        return {sym: {"symbol": sym, "last": 5.0} for sym in symbols}

    broker.api.fetch_tickers = Mock(side_effect=slow_fetch_tickers)

    results = []
    threads = [
        threading.Thread(target=lambda: results.append(broker._get_balances_at_broker(Asset("USD", "forex"), None)))
        for _ in range(3)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(results) == 3
    for res in results:
        assert res == (10.0, 100.0, 110.0)
    assert call_count == 1


def test_partial_batch_coverage_falls_back_only_for_missing_symbols(make_broker):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    broker.api.set_markets([
        _spot_market(template, "AAA", "USD"),
        _spot_market(template, "BBB", "USD"),
        _spot_market(template, "CCC", "USD"),
    ])
    totals = {"USD": 0.0, "AAA": 2.0, "BBB": 3.0, "CCC": 4.0}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})
    broker.api.fetch_tickers = Mock(return_value={
        "AAA/USD": {"last": 10.0},
        "BBB/USD": {"last": None},  # Missing usable last price
    })
    broker.api.fetch_ticker = Mock(side_effect=lambda sym: {"last": {"BBB/USD": 20.0, "CCC/USD": 30.0}[sym]})

    cash, positions_value, portfolio_value = broker._get_balances_at_broker(Asset("USD", "forex"), None)

    assert (cash, positions_value, portfolio_value) == (0.0, 200.0, 200.0)
    assert broker.api.fetch_tickers.call_count == 1
    assert {call.args[0] for call in broker.api.fetch_ticker.call_args_list} == {"BBB/USD", "CCC/USD"}


def test_fetch_tickers_rate_limit_retries_with_backoff(make_broker, monkeypatch):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    broker.api.set_markets([
        _spot_market(template, "AAA", "USD"),
        _spot_market(template, "BBB", "USD"),
    ])
    totals = {"USD": 0.0, "AAA": 1.0, "BBB": 1.0}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})
    broker.api.fetch_ticker = Mock(side_effect=AssertionError("should succeed via retried fetch_tickers"))

    attempts = {"n": 0}

    def flaky_batch(symbols=None, params=None):
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise ccxt.RateLimitExceeded("429 Too Many Requests")
        return {sym: {"last": 15.0} for sym in symbols}

    sleeps = []
    monkeypatch.setattr("lumibot.data_sources.ccxt_data.time.sleep", lambda s: sleeps.append(s))
    broker.api.fetch_tickers = Mock(side_effect=flaky_batch)

    cash, positions_value, portfolio_value = broker._get_balances_at_broker(Asset("USD", "forex"), None)

    assert (cash, positions_value, portfolio_value) == (0.0, 30.0, 30.0)
    assert attempts["n"] == 3
    assert len(sleeps) == 2
    assert sleeps[0] > 0 and sleeps[1] >= sleeps[0]


def test_ccxt_data_get_last_price_retries_rate_limit_on_rest_fallback(make_broker, monkeypatch):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    broker.api.set_markets([_spot_market(template, "ETH", "USD")])
    # Restore real get_last_price on data_source
    from lumibot.data_sources.ccxt_data import CcxtData

    broker.data_source.get_last_price = CcxtData.get_last_price.__get__(broker.data_source, CcxtData)
    attempts = {"n": 0}

    def flaky_ticker(symbol):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise ccxt.RateLimitExceeded("coinbase GET .../ETH-USD/ticker?limit=1 429 Too Many Requests")
        return {"symbol": symbol, "last": 2500.0}

    sleeps = []
    monkeypatch.setattr("lumibot.data_sources.ccxt_data.time.sleep", lambda s: sleeps.append(s))
    broker.api.fetch_ticker = Mock(side_effect=flaky_ticker)

    price = broker.data_source.get_last_price(Asset("ETH", "crypto"), quote=Asset("USD", "forex"))

    assert price == 2500.0
    assert attempts["n"] == 2
    assert len(sleeps) == 1


def test_ccxt_stream_bounds_market_subscriptions_and_preserves_private_orders():
    watched_symbols = []

    class FakeWsClient:
        def __init__(self):
            self.closed = False

        def set_sandbox_mode(self, enabled):
            self.sandbox = enabled

        def set_markets(self, markets, currencies):
            self.markets = markets

        async def watch_orders(self, **kwargs):
            await asyncio.Event().wait()

        async def watch_balance(self, **kwargs):
            await asyncio.Event().wait()

        async def watch_ohlcv(self, **kwargs):
            raise ccxt.NotSupported("ohlcv stream unsupported")

        async def watch_ticker(self, **kwargs):
            sym = kwargs["symbol"]
            watched_symbols.append(sym)
            await asyncio.sleep(0.005)
            return {"symbol": sym, "last": 1.0}

        async def close(self):
            self.closed = True

    client = FakeWsClient()
    stream = CcxtStream(
        SimpleNamespace(id="coinbase", markets={}, currencies={}),
        {"sandbox": False},
        client_factory=lambda: client,
        max_market_subscriptions=5,
    )
    try:
        orders_key = stream.subscribe("watch_orders")
        # Unsupported watch_ohlcv records a terminal error and releases its market slot
        with pytest.raises(ccxt.NotSupported):
            stream.snapshot("watch_ohlcv", symbol="COIN_BAD/USD", timeout=2)
        # First 5 distinct market symbols are still admitted on WS (slot was released)
        for i in range(5):
            snap = stream.snapshot("watch_ticker", symbol=f"COIN{i}/USD", timeout=2)
            assert snap["last"] == 1.0
        # Already-admitted symbols continue to reuse their WS subscription
        assert stream.snapshot("watch_ticker", symbol="COIN0/USD", timeout=2)["last"] == 1.0
        # Additional market symbols past cap fail fast with TimeoutError for immediate REST fallback
        for i in range(5, 15):
            with pytest.raises(TimeoutError, match="subscription capacity reached"):
                stream.snapshot("watch_ticker", symbol=f"COIN{i}/USD", timeout=2)
            assert f"COIN{i}/USD" not in watched_symbols
        # Private account channels are NEVER blocked by the market-data cap
        balance_key = stream.subscribe("watch_balance")
        time.sleep(0.05)
        with stream._condition:
            market_keys = [k for k in stream._market_keys if k[0] == "watch_ticker"]
            assert orders_key in stream._states
            assert balance_key in stream._states
            assert not stream._states[balance_key].get("terminal_error")
            assert len(market_keys) == 5
            assert len(stream._tasks) <= 8  # 5 ticker + watch_orders + watch_balance (+ done ohlcv)
    finally:
        stream.stop()


def test_ccxt_data_falls_back_immediately_to_rest_past_ws_cap(make_broker):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    coins = [f"SYM{i}" for i in range(6)]
    broker.api.set_markets([_spot_market(template, c, "USD") for c in coins])
    from lumibot.data_sources.ccxt_data import CcxtData

    broker.data_source.get_last_price = CcxtData.get_last_price.__get__(broker.data_source, CcxtData)
    broker.api.fetch_ticker = Mock(side_effect=lambda sym: {"symbol": sym, "last": 99.0})

    class FakeWsClient:
        def set_sandbox_mode(self, enabled):
            pass

        def set_markets(self, markets, currencies):
            pass

        async def watch_ticker(self, **kwargs):
            await asyncio.sleep(0.005)
            return {"symbol": kwargs["symbol"], "last": 10.0}

        async def close(self):
            pass

    stream = CcxtStream(
        broker.api,
        {"sandbox": False},
        client_factory=lambda: FakeWsClient(),
        max_market_subscriptions=3,
    )
    broker.data_source._stream = stream
    try:
        for i in range(3):
            assert broker.data_source.get_last_price(Asset(f"SYM{i}", "crypto"), quote=Asset("USD", "forex")) == 10.0
        # 4th symbol hits bounded admission and falls back to REST immediately (< 0.5s, NOT 10s!)
        t0 = time.monotonic()
        assert broker.data_source.get_last_price(Asset("SYM3", "crypto"), quote=Asset("USD", "forex")) == 99.0
        assert (time.monotonic() - t0) < 1.0
        broker.api.fetch_ticker.assert_called_once_with("SYM3/USD")
    finally:
        stream.stop()


def test_ccxt_stream_rate_limit_error_uses_extended_backoff(monkeypatch):
    sleep_delays = []
    real_sleep = asyncio.sleep

    async def recording_sleep(delay):
        sleep_delays.append(delay)
        await real_sleep(0.005)

    monkeypatch.setattr("lumibot.trading_builtins.ccxt_stream.asyncio.sleep", recording_sleep)

    class RateLimitedClient:
        def __init__(self):
            self.calls = 0

        def set_sandbox_mode(self, enabled):
            pass

        def set_markets(self, markets, currencies):
            pass

        async def watch_ticker(self, **kwargs):
            self.calls += 1
            if self.calls <= 2:
                raise ccxt.ExchangeError("rate limit exceeded")
            return {"symbol": kwargs["symbol"], "last": 42.0}

        async def close(self):
            pass

    stream = CcxtStream(
        SimpleNamespace(id="coinbase", markets={}, currencies={}),
        {"sandbox": False},
        client_factory=lambda: RateLimitedClient(),
    )
    try:
        snap = stream.snapshot("watch_ticker", symbol="BTC/USD", timeout=5)
        assert snap["last"] == 42.0
    finally:
        stream.stop()

    assert len(sleep_delays) >= 2
    assert sleep_delays[0] >= 2.0
    assert sleep_delays[1] >= 4.0


def test_fetch_tickers_unsupported_or_error_falls_back_with_shared_hop_dedup(make_broker):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    broker.api.set_markets([
        _spot_market(template, "AAA", "BTC"),
        _spot_market(template, "BBB", "BTC"),
        _spot_market(template, "BTC", "USD"),
    ])
    totals = {"USD": 0.0, "AAA": 2.0, "BBB": 3.0}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})
    broker.api.fetch_tickers = Mock(side_effect=ccxt.NotSupported("no batch"))
    prices = {"AAA/BTC": 0.01, "BBB/BTC": 0.02, "BTC/USD": 10000.0}
    broker.api.fetch_ticker = Mock(side_effect=lambda sym: {"last": prices[sym]})

    cash, positions_value, portfolio_value = broker._get_balances_at_broker(Asset("USD", "forex"), None)

    assert (cash, positions_value, portfolio_value) == (0.0, 2.0 * 100.0 + 3.0 * 200.0, 800.0)
    # BTC/USD is shared across both AAA and BBB and must only be fetched once
    called = [call.args[0] for call in broker.api.fetch_ticker.call_args_list]
    assert called.count("BTC/USD") == 1
    assert set(called) == set(prices)


def test_valuation_cache_refreshes_after_ttl_expiry(make_broker, monkeypatch):
    broker = make_broker("coinbase")
    template = broker.api.markets["BTC/USDT"]
    broker.api.set_markets([
        _spot_market(template, "AAA", "USD"),
        _spot_market(template, "BBB", "USD"),
    ])
    totals = {"USD": 0.0, "AAA": 1.0, "BBB": 1.0}
    broker._fetch_balance = Mock(return_value={"total": totals, "free": totals, "used": {k: 0.0 for k in totals}})

    now = {"t": 1000.0}
    monkeypatch.setattr("lumibot.brokers.ccxt.time.monotonic", lambda: now["t"])
    price_val = {"v": 10.0}
    broker.api.fetch_tickers = Mock(
        side_effect=lambda syms=None, params=None: {s: {"last": price_val["v"]} for s in syms}
    )

    assert broker._get_balances_at_broker(Asset("USD", "forex"), None) == (0.0, 20.0, 20.0)
    price_val["v"] = 25.0
    now["t"] = 1005.0  # Still inside 15s TTL
    assert broker._get_balances_at_broker(Asset("USD", "forex"), None) == (0.0, 20.0, 20.0)
    assert broker.api.fetch_tickers.call_count == 1

    now["t"] = 1020.0  # Past 15s TTL
    assert broker._get_balances_at_broker(Asset("USD", "forex"), None) == (0.0, 50.0, 50.0)
    assert broker.api.fetch_tickers.call_count == 2


def test_rate_limit_retry_helper_does_not_retry_non_rate_limit_and_reraises_on_exhaustion(monkeypatch):
    from lumibot.data_sources.ccxt_data import call_with_ccxt_rate_limit_retry

    sleeps = []
    monkeypatch.setattr("lumibot.data_sources.ccxt_data.time.sleep", lambda s: sleeps.append(s))

    auth_calls = {"n": 0}

    def auth_fail():
        auth_calls["n"] += 1
        # Even if the URL contains "429" (e.g. COIN429), AuthenticationError must never retry
        raise ccxt.AuthenticationError("GET https://api.coinbase.com/products/COIN429-USD/ticker 401")

    with pytest.raises(ccxt.AuthenticationError):
        call_with_ccxt_rate_limit_retry(auth_fail, max_attempts=3)
    assert auth_calls["n"] == 1
    assert sleeps == []

    rl_calls = {"n": 0}

    def always_rl():
        rl_calls["n"] += 1
        raise ccxt.RateLimitExceeded("429 Too Many Requests")

    with pytest.raises(ccxt.RateLimitExceeded):
        call_with_ccxt_rate_limit_retry(always_rl, max_attempts=3, base_delay=0.25)
    assert rl_calls["n"] == 3
    assert sleeps == [0.25, 0.5]


def test_extract_usable_ticker_price_rejects_invalid_values():
    from lumibot.brokers.ccxt import Ccxt

    assert Ccxt._extract_usable_ticker_price(None) is None
    assert Ccxt._extract_usable_ticker_price({"last": None}) is None
    assert Ccxt._extract_usable_ticker_price({"last": 0}) is None
    assert Ccxt._extract_usable_ticker_price({"last": -5}) is None
    assert Ccxt._extract_usable_ticker_price({"last": "not-a-number"}) is None
    assert Ccxt._extract_usable_ticker_price({"last": float("nan")}) is None
    assert Ccxt._extract_usable_ticker_price({"last": "NaN"}) is None
    assert Ccxt._extract_usable_ticker_price({"last": float("inf")}) is None
    assert Ccxt._extract_usable_ticker_price({"last": "-Infinity"}) is None
    assert Ccxt._extract_usable_ticker_price({"last": "12.34"}) == Decimal("12.34")

