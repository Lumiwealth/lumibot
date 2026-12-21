"""Consolidated regression tests for PR/issue bugfix sweep (4.6.136).

Covers:
- PR #1420: inverse perpetuals sized in base units avg_fill_price
- PR #1209: SEC date-only filingDate point-in-time gating in get_filings / get_filing_document / filters
- PR #1177 / #1145: live trading session crash backoff (interruptible stop_event.wait)
- PR #1014: tearsheet benchmark series name preserved (not 'BENCHMARK')
- PR #962: Bars.get_last_price / get_last_dividend / get_last_stock_split use .iloc[-1]
- PR #806: Discord account summary 24h minus 5m buffer
- PR #785 / #764: BacktestingBroker wait_for_order_registration does not deadlock
- Issue #247: Broker.get_time_to_open uses UTC-aware datetime.now(timezone.utc)
- Issue #915: CCXT _pull_broker_all_orders uses .id (not .exchangeId) and KuCoin-only MARGIN_TRADE
- Issue #788: Asset.AssetType and Order.OrderSide share single fast StrEnum from lumibot.tools.types
- PR #1156 / #554 / #576: legacy IB tickType==9 + TIF/GTD + Order advanced children inherit TIF/GTD
- PR #1149 / #992: YahooHelper auto_adjust keeps modern yfinance OHLC + get_symbols_data no recursion
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import pytz

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.broker import Broker
from lumibot.brokers.ccxt import Ccxt
from lumibot.brokers.interactive_brokers import IBApp, IBWrapper
from lumibot.entities import Asset, Bars, Order
from lumibot.fundamentals.sec import SECFundamentals
from lumibot.strategies import strategy_executor as executor_module
from lumibot.strategies._strategy import _Strategy
from lumibot.strategies.strategy_executor import StrategyExecutor
from lumibot.tools.indicators import create_tearsheet
from lumibot.tools.types import StrEnum
from lumibot.tools.yahoo_helper import YahooHelper


def test_strenum_is_deduplicated_and_preserves_fast_equality():
    assert issubclass(Asset.AssetType, StrEnum)
    assert issubclass(Order.OrderSide, StrEnum)
    assert Asset.AssetType.STOCK == "stock"
    assert str(Asset.AssetType.STOCK) == "stock"
    assert Order.OrderSide.BUY == "buy"
    assert Asset.AssetType.STOCK != Order.OrderSide.BUY


def test_bars_last_accessors_use_iloc_on_integer_indexed_dataframe():
    df = pd.DataFrame(
        {
            "open": [10.0, 11.0],
            "high": [12.0, 13.0],
            "low": [9.0, 10.0],
            "close": [11.5, 12.5],
            "volume": [100, 200],
            "dividend": [0.0, 0.25],
            "stock_splits": [0.0, 2.0],
        },
        index=[10, 20],
    )
    bars = Bars.__new__(Bars)
    bars._return_polars = False
    bars._df = df
    bars._polars_cache = None
    bars._pandas_cache = None
    assert bars.get_last_price() == 12.5
    assert bars.get_last_dividend() == 0.25
    assert bars.get_last_stock_split() == 2.0


def test_bars_last_accessors_preserve_polars_support():
    pl = pytest.importorskip("polars")
    pl_df = pl.DataFrame(
        {
            "open": [10.0, 11.0],
            "high": [12.0, 13.0],
            "low": [9.0, 10.0],
            "close": [11.5, 12.5],
            "volume": [100, 200],
            "dividend": [0.0, 0.25],
            "stock_splits": [0.0, 2.0],
        }
    )
    bars = Bars.__new__(Bars)
    bars._return_polars = True
    bars._df = pl_df
    bars._polars_cache = None
    bars._pandas_cache = None
    assert bars.get_last_price() == 12.5
    assert bars.get_last_dividend() == 0.25
    assert bars.get_last_stock_split() == 2.0


def test_discord_account_summary_allows_five_minute_jitter():
    strat = _Strategy.__new__(_Strategy)
    strat.logger = MagicMock()
    strat.is_backtesting = False
    strat.db_connection_str = "sqlite://"
    strat.discord_webhook_url = "https://example.invalid/webhook"
    strat.should_send_summary_to_discord = True
    strat.last_account_summary_dt = datetime.now() - timedelta(hours=23, minutes=56)
    with patch("time.sleep"):
        assert strat.should_send_account_summary_to_discord() is True

    strat.last_account_summary_dt = datetime.now() - timedelta(hours=23, minutes=50)
    with patch("time.sleep"):
        assert strat.should_send_account_summary_to_discord() is False


def test_broker_wait_for_order_registration_is_noop_in_backtesting():
    broker = Alpaca.__new__(Alpaca)
    broker.IS_BACKTESTING_BROKER = True
    order = MagicMock()
    broker.wait_for_order_registration(order)
    broker.wait_for_orders_registration([order])
    broker.wait_for_order_execution(order)
    broker.wait_for_orders_execution([order])
    order.wait_to_be_registered.assert_not_called()
    order.wait_to_be_closed.assert_not_called()


def test_broker_get_time_to_open_passes_utc_aware_now_to_utc_to_local():
    broker = Alpaca.__new__(Alpaca)
    seen = []

    def fake_utc_to_local(dt):
        seen.append(dt)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt

    base = datetime(2026, 12, 21, 14, 30, tzinfo=timezone.utc)
    broker.utc_to_local = fake_utc_to_local
    broker.market_hours = lambda close=False, **kw: base + timedelta(days=1 if kw.get("next") else 0)
    broker.is_market_open = lambda: False

    Broker.get_time_to_open(broker)
    # The third call is utc_to_local(datetime.now(timezone.utc))
    assert seen[2].tzinfo is not None


def test_ccxt_pull_broker_all_orders_uses_api_id_not_exchangeId_and_kucoin_only_margin():
    broker = Ccxt.__new__(Ccxt)
    broker.stream = None
    broker.api = SimpleNamespace(id="krakenfutures", apiKey="", options={})
    broker.is_margin_enabled = lambda: True
    captured = {}

    def fake_fetch(params):
        captured["params"] = dict(params)
        return []

    broker._fetch_generic_open_orders = fake_fetch
    broker._pull_broker_all_orders()
    assert captured["params"] == {}

    broker.api = SimpleNamespace(id="kucoin", apiKey="", options={})
    broker._pull_broker_all_orders()
    assert captured["params"] == {"tradeType": "MARGIN_TRADE"}


def test_live_crash_backoff_waits_on_stop_event():
    broker = MagicMock()
    broker.IS_BACKTESTING_BROKER = False
    broker.market = "NYSE"
    calls = {"n": 0}

    def should_continue():
        calls["n"] += 1
        return calls["n"] <= 3

    broker.should_continue.side_effect = should_continue
    strategy = MagicMock()
    strategy.is_backtesting = False
    strategy._analysis = {}
    strategy.broker = broker

    executor = StrategyExecutor(strategy)
    executor._initialize = MagicMock()
    executor._on_bot_crash = MagicMock()
    executor._advance_to_next_trading_day = MagicMock(return_value=True)
    executor._on_strategy_end = MagicMock()
    executor._run_trading_session = MagicMock(side_effect=[RuntimeError("net"), RuntimeError("net"), None])
    executor.stop_event = MagicMock()
    executor.stop_event.is_set.return_value = False

    with patch.object(executor_module, "get_trading_days", return_value=[]):
        executor.run()

    assert executor._on_bot_crash.call_count == 2
    assert executor.stop_event.wait.call_count >= 2

    # Issue #1145: early return when _setup_market_session returns False in live mode must also sleep
    executor2 = StrategyExecutor(strategy)
    executor2._setup_market_session = MagicMock(return_value=False)
    executor2._is_pandas_daily_data_source = MagicMock(return_value=False)
    executor2.stop_event = MagicMock()
    executor2._run_trading_session()
    executor2.stop_event.wait.assert_called_once_with(1)


def test_tearsheet_benchmark_series_name_preserved(monkeypatch, tmp_path):
    import quantstats_lumi as qs

    idx = pd.date_range(datetime(2025, 12, 8), periods=5, freq="1D")
    strategy_df = pd.DataFrame({"portfolio_value": [100, 101, 99, 102, 103]}, index=idx)
    benchmark_df = pd.DataFrame({"symbol_cumprod": [1.0, 1.005, 1.002, 1.01, 1.011]}, index=idx)
    out = tmp_path / "tearsheet.html"
    captured = {}

    def fake_html(returns, benchmark=None, **kwargs):
        captured["name"] = getattr(benchmark, "name", None)
        with open(kwargs["output"], "w", encoding="utf-8") as fh:
            fh.write("<html><body>ok</body></html>")
        return pd.DataFrame({"Metric": ["Total Return"], "Strategy": ["1.00%"]})

    monkeypatch.setattr(qs.reports, "html", fake_html)
    create_tearsheet(
        strategy_df=strategy_df,
        benchmark_df=benchmark_df,
        strat_name="TestStrategy",
        tearsheet_file=str(out),
        benchmark_asset="SPY",
        show_tearsheet=False,
        save_tearsheet=True,
        risk_free_rate=0.0,
        strategy_parameters={},
        lumibot_version="dev",
        backtesting_data_source="yahoo",
        backtesting_data_sources="yahoo",
        backtest_time_seconds=1.0,
    )
    assert captured["name"] == "SPY"


def test_sec_date_only_filing_date_waits_until_next_session(monkeypatch, tmp_path):
    class _Resp:
        def __init__(self, payload):
            self._payload = payload
            self.status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    def fake_get(url, **kwargs):
        if url.endswith("company_tickers.json"):
            return _Resp({"0": {"ticker": "MSFT", "cik_str": 789019, "title": "MICROSOFT CORP"}})
        if "/submissions/" in url:
            return _Resp(
                {
                    "cik": "789019",
                    "filings": {
                        "recent": {
                            "accessionNumber": ["0001193125-26-323660"],
                            "form": ["10-K"],
                            "filingDate": ["2026-07-29"],
                            "reportDate": ["2026-06-30"],
                            "acceptanceDateTime": [""],
                            "primaryDocument": ["msft-10k.htm"],
                            "primaryDocDescription": ["10-K"],
                        }
                    },
                }
            )
        raise AssertionError(url)

    monkeypatch.setattr("lumibot.fundamentals.sec.requests.get", fake_get)
    sec = SECFundamentals(cache_dir=tmp_path, min_request_interval_seconds=0)
    et = ZoneInfo("America/New_York")
    # Same-day intraday must not see a date-only filing
    assert sec.get_filings("MSFT", as_of=datetime(2026, 7, 29, 15, 0, tzinfo=et))["filings"] == []
    with pytest.raises(ValueError, match="was not public"):
        sec.get_filing_document(
            "MSFT",
            accession_number="0001193125-26-323660",
            primary_document="msft-10k.htm",
            as_of=datetime(2026, 7, 29, 15, 0, tzinfo=et),
        )
    # Next day 09:30 ET must see it (both aware ET and naive NY convention)
    later = sec.get_filings("MSFT", as_of=datetime(2026, 7, 30, 9, 30, tzinfo=et))["filings"]
    assert [row["accession_number"] for row in later] == ["0001193125-26-323660"]
    later_naive = sec.get_filings("MSFT", as_of=datetime(2026, 7, 30, 10, 0))["filings"]
    assert [row["accession_number"] for row in later_naive] == ["0001193125-26-323660"]
    same_day_naive = sec.get_filings("MSFT", as_of=datetime(2026, 7, 29, 15, 0))["filings"]
    assert same_day_naive == []


def test_legacy_ib_tick_type_9_and_advanced_order_gtd_propagation():
    wrapper = IBWrapper.__new__(IBWrapper)
    wrapper.should_use_last_close = True
    wrapper.price = None
    wrapper.tick_type_used = None
    # Unavailable last-price sentinels (-1 and 0) must NOT block fallback to close tick (tickType=9)
    wrapper.tickPrice(reqId=1, tickType=4, price=-1.0, attrib=None)
    wrapper.tickPrice(reqId=1, tickType=4, price=0.0, attrib=None)
    wrapper.tickPrice(reqId=1, tickType=9, price=123.45, attrib=None)
    assert wrapper.price == 123.45
    wrapper.tickPrice(reqId=1, tickType=4, price=125.00, attrib=None)
    wrapper.tickPrice(reqId=1, tickType=9, price=123.45, attrib=None)
    assert wrapper.price == 125.00

    app = IBApp.__new__(IBApp)
    ids = iter(range(1000, 1100))
    app.nextOrderId = lambda: next(ids)
    # Naive GTD (2026-09-01 15:30) is localized to LumiBot default NY time (EDT, UTC-4) -> 19:30 UTC
    gtd = datetime(2026, 9, 1, 15, 30)
    for order_class, expected_count in (("", 1), ("bracket", 3), ("oto", 2), ("oco", 2)):
        ord_ns = SimpleNamespace(
            order_class=order_class,
            identifier=999,
            side="buy",
            quantity=1,
            order_type="limit",
            limit_price=100.0,
            stop_price=95.0,
            trail_price=None,
            trail_percent=None,
            time_in_force="gtd",
            good_till_date=gtd,
        )
        native = app.create_order(ord_ns)
        assert len(native) == expected_count
        assert all(o.tif == "GTD" for o in native)
        assert all(o.goodTillDate == "20260901 19:30:00 UTC" for o in native)

    # Ambiguous fall-back DST hour must match backtesting's safe_tz_localize policy (earlier EDT instant)
    dst_ord = SimpleNamespace(
        order_class="",
        identifier=999,
        side="buy",
        quantity=1,
        order_type="limit",
        limit_price=100.0,
        stop_price=None,
        trail_price=None,
        trail_percent=None,
        time_in_force="gtd",
        good_till_date=datetime(2026, 11, 1, 1, 30),
    )
    assert app.create_order(dst_ord)[0].goodTillDate == "20261101 05:30:00 UTC"

    # Aware GTD datetimes must preserve exact UTC instant across Gateway timezones
    aware_gtd = datetime(2026, 9, 1, 11, 30, tzinfo=ZoneInfo("America/New_York"))
    ord_aware = SimpleNamespace(
        order_class="bracket",
        identifier=999,
        side="buy",
        quantity=1,
        order_type="limit",
        limit_price=100.0,
        stop_price=95.0,
        trail_price=None,
        trail_percent=None,
        time_in_force="gtd",
        good_till_date=aware_gtd,
    )
    native_aware = app.create_order(ord_aware)
    assert all(o.goodTillDate == "20260901 15:30:00 UTC" for o in native_aware)

    # BacktestingBroker GTD expiry must handle naive good_till_date on advanced children without TypeError
    from lumibot.backtesting.backtesting_broker import BacktestingBroker

    bt_broker = BacktestingBroker.__new__(BacktestingBroker)
    current_dt = {"now": datetime(2026, 9, 1, 15, 0, tzinfo=ZoneInfo("America/New_York"))}
    bt_broker.data_source = SimpleNamespace(get_datetime=lambda: current_dt["now"])
    naive_parent = Order(
        strategy="s",
        asset=Asset("SPY"),
        quantity=1,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        order_class=Order.OrderClass.BRACKET,
        limit_price=100.0,
        secondary_limit_price=110.0,
        secondary_stop_price=95.0,
        time_in_force="gtd",
        good_till_date=datetime(2026, 9, 1, 15, 30),
    )
    assert bt_broker._order_time_in_force_elapsed(naive_parent.child_orders[0]) is False
    current_dt["now"] = datetime(2026, 9, 1, 16, 0, tzinfo=ZoneInfo("America/New_York"))
    assert bt_broker._order_time_in_force_elapsed(naive_parent.child_orders[0]) is True

    parent = Order(
        strategy="s",
        asset=Asset("SPY"),
        quantity=1,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        order_class=Order.OrderClass.BRACKET,
        limit_price=100.0,
        secondary_limit_price=110.0,
        secondary_stop_price=95.0,
        time_in_force="gtd",
        good_till_date=gtd.replace(tzinfo=timezone.utc),
    )
    assert len(parent.child_orders) == 2
    assert all(c.time_in_force == "gtd" for c in parent.child_orders)
    assert all(c.good_till_date == gtd.replace(tzinfo=timezone.utc) for c in parent.child_orders)


def test_yahoo_helper_auto_adjust_preserves_ohlc_and_no_get_symbols_recursion(monkeypatch, tmp_path):
    idx = pd.DatetimeIndex(["2025-01-01 16:00:00-05:00", "2025-01-02 16:00:00-05:00"])
    adj_frame = pd.DataFrame(
        {
            "Open": [101.0, 102.0],
            "High": [103.0, 104.0],
            "Low": [99.0, 100.0],
            "Close": [102.0, 103.0],
            "Volume": [1000, 1100],
            "Dividends": [0.0, 0.0],
            "Stock Splits": [0.0, 0.0],
        },
        index=idx,
    )
    formatted = YahooHelper.format_df(adj_frame, auto_adjust=True)
    assert list(formatted[["Open", "High", "Low", "Close"]].columns) == ["Open", "High", "Low", "Close"]
    assert formatted["Open"].tolist() == [101.0, 102.0]

    monkeypatch.setattr(
        YahooHelper,
        "fetch_symbols_data",
        staticmethod(lambda symbols, interval, caching=True, auto_adjust=False: {"SPY": adj_frame}),
    )
    res = YahooHelper.get_symbols_data(["SPY"], interval="1d", auto_adjust=True, caching=False)
    assert res["SPY"]["Close"].tolist() == [102.0, 103.0]


def test_yahoo_download_symbols_data_matches_lowercase_requests(monkeypatch):
    idx = pd.DatetimeIndex(["2025-01-01 16:00:00-05:00", "2025-01-02 16:00:00-05:00"])
    cols = pd.MultiIndex.from_product(
        [["SPY", "QQQ"], ["Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits"]]
    )
    data = [
        [100.0, 102.0, 99.0, 101.0, 1000, 0.0, 0.0, 200.0, 202.0, 199.0, 201.0, 2000, 0.0, 0.0],
        [101.0, 103.0, 100.0, 102.0, 1100, 0.0, 0.0, 201.0, 203.0, 200.0, 202.0, 2100, 0.0, 0.0],
    ]
    multi_df = pd.DataFrame(data, index=idx, columns=cols)

    class _FakeTickers:
        def __init__(self, _spec):
            pass

        def history(self, **kwargs):
            return multi_df

    monkeypatch.setattr("lumibot.tools.yahoo_helper.YahooHelper.sleep_and_get_proxy", staticmethod(lambda: None))
    monkeypatch.setattr("lumibot.tools.yahoo_helper.yf.Tickers", _FakeTickers)
    out = YahooHelper.download_symbols_data(["spy", "qqq"], interval="1d", auto_adjust=True)
    assert out["spy"] is not None and out["spy"]["Close"].tolist() == [101.0, 102.0]
    assert out["qqq"] is not None and out["qqq"]["Close"].tolist() == [201.0, 202.0]
