"""Legacy TWS adapter tests using synchronous callbacks at the ibapi socket boundary."""

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, call

import pandas as pd
import pytest

from lumibot.brokers import interactive_brokers as ib
from lumibot.brokers.broker import Broker
from lumibot.data_sources import interactive_brokers_data as ib_data
from lumibot.entities import Asset, Order

CONFIG = dict(IP="localhost", SOCKET_PORT=7497, CLIENT_ID=11)
STOCK = Asset("ABC")
USD = Asset("USD", "forex")
EXPIRY = date(2027, 6, 18)


@pytest.fixture(autouse=True)
def isolate_tws(monkeypatch):
    for method in ("_start_orders_thread", "_start_runtime_telemetry", "_launch_stream"):
        monkeypatch.setattr(Broker, method, Mock())
    monkeypatch.setattr(ib, "Thread", Mock())
    monkeypatch.setattr(ib, "time", SimpleNamespace(sleep=Mock()))
    monkeypatch.setattr(ib, "random", SimpleNamespace(randint=Mock(return_value=123)))
    for method in (
        "connect",
        "disconnect",
        "reqAutoOpenOrders",
        "reqCurrentTime",
        "reqMktData",
        "reqHistoricalData",
        "reqRealTimeBars",
        "cancelRealTimeBars",
        "reqPositions",
        "reqAccountSummary",
        "cancelAccountSummary",
        "reqAllOpenOrders",
        "reqOpenOrders",
        "cancelOrder",
        "reqContractDetails",
        "reqSecDefOptParams",
        "placeOrder",
    ):
        monkeypatch.setattr(ib.EClient, method, Mock())


@pytest.fixture
def broker():
    broker = ib.InteractiveBrokers(CONFIG, connect_stream=False)
    broker.ib.max_wait_time = 0
    broker.ib.nextValidId(100)
    return broker


@pytest.fixture
def app(broker):
    return broker.ib


def contract(kind="STK", symbol="ABC", **extra):
    obj = ib.Contract()
    obj.symbol = obj.localSymbol = symbol
    obj.secType = kind
    obj.currency = "USD"
    obj.exchange = "SMART"
    for key, value in extra.items():
        setattr(obj, key, value)
    return obj


def test_tws_connection_identity_and_reconnect(broker, app):
    app.connect.assert_called_once_with("localhost", 7497, 11)
    app.reqAutoOpenOrders.assert_called_once_with(True)
    ib.Thread.return_value.start.assert_called_once()
    assert broker.get_historical_account_value() is None
    assert broker._get_stream_object() is None
    broker._register_stream_events()
    broker._run_stream()
    broker.start_ib()
    assert app is broker.data_source.ib
    assert broker._order_checkpoint_account_identity() is None
    app.accounts = [{"Account": " A "}, {"Account": "A"}, None]
    assert broker._order_checkpoint_account_identity() == {"account_id": "A", "socket_port": 7497}
    app.accounts.append({"Account": "B"})
    assert broker._order_checkpoint_account_identity() is None
    broker.subaccount = "B"
    assert broker._order_checkpoint_account_identity()["account_id"] == "B"
    assert broker._reconnect_if_not_connected()
    assert broker.ib is broker.data_source.ib and broker.ib is not app
    broker._close_connection()
    app.disconnect.assert_called_once()
    random_client = ib.InteractiveBrokers(dict(CONFIG, CLIENT_ID=None), connect_stream=False)
    assert random_client.client_id == 123
    with pytest.raises(SystemExit):
        ib.InteractiveBrokers(dict(CONFIG, CLIENT_ID=None, IB_SUBACCOUNT="A"), connect_stream=False)


def test_tws_clock_and_queue_timeouts(broker, app):
    wrapper = ib.IBWrapper()
    wrapper.error(12, 101, "bad request")
    assert wrapper.is_error() and "101" in wrapper.get_error(timeout=0)
    assert wrapper.get_error(timeout=0) is None
    wrapper.historicalData(3, SimpleNamespace(close=98))
    wrapper.historicalDataEnd(3, "", "")
    assert wrapper.my_historical_queue.get_nowait() == [{"close": 98}]
    wrapper.currentTime(123)
    assert wrapper.my_time_queue.get_nowait() == 123
    app.reqCurrentTime.side_effect = lambda: app.currentTime(1700000000)
    assert broker.get_timestamp() == 1700000000
    app.reqCurrentTime.side_effect = None
    assert broker.get_timestamp() is None
    del app.nextValidOrderId
    ib.time.sleep.side_effect = lambda _: app.nextValidId(7)
    assert (app.nextOrderId(), app.nextOrderId()) == (7, 8)

    for fetch, args in [
        (app.get_historical_data, (0, STOCK)),
        (app.get_positions, ()),
        (app.get_account_summary, ()),
        (app.get_open_orders, ()),
        (app.get_contract_details_for_contract, (contract(),)),
        (app.get_contract_details, (STOCK,)),
        (app.option_params, (STOCK,)),
    ]:
        app.error(1, 504, "offline")
        assert fetch(*args) is None
        assert not app.is_error()
    assert app.get_historical_account_value() == {"hourly": None, "daily": None}


def test_tws_snapshot_callbacks_and_option_greeks(app):
    def snapshot(req_id, contract, fields, *args):
        assert contract.secType == "STK" and fields == ""
        for kind, price in [(1, 99), (2, 101), (4, -1), (9, 98), (4, 100), (9, 97)]:
            app.tickPrice(req_id, kind, price, None)
        app.tickSize(req_id, 0, 7)
        app.tickSize(req_id, 3, 9)
        app.tickSnapshotEnd(req_id)

    app.reqMktData.side_effect = snapshot
    assert app.get_tick(STOCK, only_price=False) == dict(price=100, bid=99, ask=101, bid_size=7, ask_size=9)
    assert app.get_tick(STOCK) == 100

    def close_only(req_id, *args):
        app.tickPrice(req_id, 9, 88, None)
        app.tickSnapshotEnd(req_id)

    app.reqMktData.side_effect = close_only
    assert app.get_tick(STOCK) == 88
    assert app.get_tick(STOCK, should_use_last_close=False) is None
    app.reqMktData.side_effect = None
    app.error(2, 100, "missing ticker")
    assert app.get_tick(STOCK, only_price=False) is None
    assert not app.is_error()

    wrapper = ib.IBWrapper()
    wrapper.tickPrice(4, 1, 45, None)
    wrapper.tickOptionComputation(4, 12, 0, 0.2, 0.5, 2, 0, 0.01, 0.1, -0.2, 100)
    wrapper.tickSnapshotEnd(4)
    assert wrapper.my_tick_queue.get_nowait()["bid"] == 45
    assert wrapper.my_greek_queue.get_nowait() == []

    def compute(req_id, contract, fields, *args):
        assert fields == "13" and contract.secType == "OPT"
        app.tickOptionComputation(req_id, 13, 0, 0.2, 0.5, 2, 0, 0.01, 0.1, -0.2, 100)
        app.tickSnapshotEnd(req_id)

    app.reqMktData.side_effect = compute
    option = Asset("ABC", "option", expiration=EXPIRY, strike=100, right="CALL")
    assert app.get_tick(option, greek=True) == dict(
        implied_volatility=0.2,
        delta=0.5,
        option_price=2,
        pv_dividend=0,
        gamma=0.01,
        vega=0.1,
        theta=-0.2,
        underlying_price=100,
    )


def test_legacy_quote_retries_and_unavailable_ticks(broker, app):
    source = broker.data_source
    tick = dict(price=100, bid=-1, ask=102, volume=150)
    app.get_tick = Mock(
        side_effect=[
            TimeoutError(),
            tick,
            None,
            None,
            tick,
            None,
            tick,
            {},
            TimeoutError(),
            dict(tick, bid=98, ask=-1),
        ]
    )
    assert source.get_last_price(STOCK, exchange="NYSE", should_use_last_close=False) == 100
    app.get_tick.assert_called_with(STOCK, exchange="NYSE", should_use_last_close=False, only_price=False)
    assert source.get_last_price(STOCK) is None
    assert source._get_tick(STOCK) == tick
    quote = source.get_quote(STOCK)
    assert (quote.price, quote.bid, quote.ask, quote.volume) == (100, None, 102, 150)
    assert source.get_quote(STOCK).price is None
    assert source.get_quote(STOCK, exchange="NYSE").ask is None
    assert source.get_yesterday_dividend(STOCK) == 0
    assert source.get_yesterday_dividends([STOCK]) is None
    with pytest.raises(NotImplementedError):
        source.get_chains(STOCK)


def test_legacy_history_duration_and_formatted_timestamps():
    source = ib_data.InteractiveBrokersData({}, max_workers=500, chunk_size=500)
    assert (source.max_workers, source.chunk_size) == (200, 100)
    for size, unit, expected in [
        (90000, "second", "86400 S"),
        (100, "15 minutes", "3 D"),
        (10, "2 hours", "2 D"),
        (2, "day", "2 D"),
    ]:
        assert source._parse_duration(size, unit) == expected
    with pytest.raises(ValueError):
        source._parse_duration(1, "week")
    assert source._format_datetime(EXPIRY) == "2027-06-18T00:00:00"
    assert source._format_ib_datetime(EXPIRY) == "20270618 00:00:00"


def bar(stamp, close):
    return dict(date=stamp, open=95, high=120, low=90, close=close, volume=20, barCount=2, average=99)


def test_legacy_intraday_and_daily_history(broker, app, monkeypatch):
    def history(req_id, contract, *args):
        assert contract.symbol == "ABC" and contract.exchange == "NYSE"
        assert args[:5] == ("", "1 D", "1 min", "TRADES", 1)
        for i, price in enumerate([95, 100, 110]):
            app.historicalData(req_id, SimpleNamespace(**bar(1700000000 + 60 * i, price)))
        app.historicalDataEnd(req_id, "", "")

    app.reqHistoricalData.side_effect = history
    bars = broker.data_source.get_historical_prices("ABC", 2, exchange="NYSE", include_after_hours=False)
    assert bars.df.close.tolist() == [100, 110]
    assert bars.df.index[0].timestamp() == 1700000060
    assert bars.df["return"].iloc[-1] == pytest.approx(0.1)
    assert bars.df.dividend.sum() == 0
    # Daily requests use a date string and widen their window on a missing response.
    source = broker.data_source
    clock = Mock(wraps=datetime)
    clock.now.return_value = datetime(2024, 1, 5, 16, tzinfo=timezone.utc)
    monkeypatch.setattr(ib_data, "datetime", SimpleNamespace(datetime=clock, timezone=timezone))
    app.get_historical_data = Mock(
        side_effect=[[], [bar("20240103", 99)], None, None, pd.DataFrame(columns=bar("", 0).keys())]
    )
    result = source.get_historical_prices(STOCK, 1, "day", timeshift=timedelta(days=1))
    assert result.df.index[0].date() == date(2024, 1, 3)
    assert [c.args[3] for c in app.get_historical_data.call_args_list] == ["1 D", "1340 D"]
    assert app.get_historical_data.call_args.args[2] == source._format_ib_datetime(
        source.to_default_timezone(clock.now.return_value - timedelta(days=1))
    )
    assert source.get_historical_prices(STOCK, 1) is None
    assert source._pull_source_symbol_bars(STOCK, 1).close.tolist() == [0]
    empty = pd.DataFrame(
        columns=["open", "high", "low", "close", "volume"], index=pd.DatetimeIndex([], tz="UTC")
    )
    assert source._parse_source_symbol_bars(empty, STOCK).df.empty
    app.get_historical_data = Mock(return_value=[bar(1700000000, 97)])
    second = source._pull_source_symbol_bars(STOCK, 1, timestep="second")
    assert app.get_historical_data.call_args.args[3:5] == ("1 S", "1 secs")
    assert second.close.tolist() == [97]
    source._pull_source_symbol_bars = Mock(return_value=99.5)
    assert source.get_historical_prices(STOCK, 1) == 99.5


def test_tws_realtime_bar_buffer_and_cancel(broker, app):
    source = broker.data_source
    source._start_realtime_bars(STOCK, keep_bars=2)
    req_id = app.reqRealTimeBars.call_args.args[0]
    assert source._get_realtime_bars(STOCK) is None
    for i in range(3):
        app.realtimeBar(req_id, 1700000000 + i * 5, 90, 105, 89, 100 + i, 12, 99, 3)
    bars = source._get_realtime_bars(STOCK)
    assert [b["close"] for b in bars] == [101, 102]
    assert (bars[-1]["datetime"].timestamp(), bars[-1]["vwap"]) == (1700000010, 99)
    assert source._cancel_realtime_bars(STOCK) == 0
    app.cancelRealTimeBars.assert_called_once_with(req_id)
    assert STOCK not in app.realtime_bars


def test_tws_portfolio_callbacks_and_subaccount_filter(broker, app):
    wrapper = ib.IBWrapper()
    wrapper.position("A", contract(), 4, 120)
    wrapper.positionEnd()
    assert wrapper.my_positions_queue.get_nowait()[0]["cost"] == 120
    app.subaccount = "A"

    def positions():
        app.position("B", contract(), 100, 7)
        app.position("A", contract(), 0, 4)
        app.position("A", contract(), 2, 10)
        app.position("A", contract("CASH", "EUR"), -5, 1.1)
        app.position(
            "A", contract("FUT", "ES", lastTradeDateOrContractMonth="20270618", multiplier=50), 3, 5010
        )
        for right in ("C", "P"):
            app.position(
                "A",
                contract(
                    "OPT", right=right, lastTradeDateOrContractMonth="20270618", multiplier=100, strike=105
                ),
                -1,
                2,
            )
        app.positionEnd()

    app.reqPositions.side_effect = positions
    result = broker._pull_positions(SimpleNamespace(name="algo"))
    assert [(p.asset.asset_type, p.quantity) for p in result] == [
        ("stock", 2),
        ("forex", -5),
        ("future", 3),
        ("option", -1),
        ("option", -1),
    ]
    assert result[2].asset.expiration == EXPIRY and result[2].asset.multiplier == 50
    assert [p.asset.right for p in result[3:]] == ["CALL", "PUT"]
    with pytest.raises(ValueError, match="asset type"):
        broker._parse_broker_position({"asset_type": "unknown"}, "algo")
    app.reqPositions.side_effect = app.positionEnd
    assert broker._pull_broker_positions() == []


def test_tws_account_ledger_uses_base_currency_and_reconnects(broker, app, monkeypatch):
    def ledger(req_id, group, tags):
        assert (group, tags) == ("All", "$LEDGER")
        app.accountSummary(req_id, "B", "TotalCashBalance", "1", "BASE")
        app.accountSummary(req_id, "A", "TotalCashBalance", "99", "USD")
        app.accountSummary(req_id, "A", "TotalCashBalance", "90", "BASE")
        app.accountSummary(req_id, "A", "NetLiquidationByCurrency", "150", "BASE")
        app.accountSummaryEnd(req_id)

    app.subaccount = "A"
    app.reqAccountSummary.side_effect = ledger
    monkeypatch.setattr(ib, "IBApp", Mock(return_value=app))
    cash, _, equity = broker._get_balances_at_broker(USD, None)
    assert (cash, equity) == (90, 150)
    ib.time.sleep.assert_called_once_with(5)
    app.cancelAccountSummary.assert_called_once_with(app.reqId)
    app.isConnected = Mock(return_value=True)
    app.get_account_summary = Mock(side_effect=[None, TimeoutError()])
    assert broker._get_balances_at_broker(USD, None) is None
    assert broker._get_balances_at_broker(USD, None) is None


def test_tws_option_chains_sort_expiries_and_prefer_smart(broker, app):
    def details(req_id, request):
        app.contractDetails(req_id, SimpleNamespace(contract=contract(conId=42)))
        app.contractDetailsEnd(req_id)

    def params(req_id, symbol, exchange, security, underlying):
        assert (symbol, security, underlying) == ("ABC", "STK", 42)
        for name in venues:
            app.securityDefinitionOptionParameter(
                req_id, name, 42, name, "100", ["20270618", "2027-05-21"], [110, 100, 110]
            )
        app.securityDefinitionOptionParameterEnd(req_id)

    app.reqContractDetails.side_effect = details
    app.reqSecDefOptParams.side_effect = params
    venues = ["CBOE", "SMART"]
    chain = broker.get_chains(STOCK)
    assert chain["TradingClass"] == "SMART"
    for right in ("CALL", "PUT"):
        assert chain["Chains"][right] == {"2027-05-21": [100, 110], "2027-06-18": [100, 110]}
    venues.pop()
    assert broker.get_chains(STOCK)["TradingClass"] == "CBOE"
    venues.clear()
    with pytest.raises(AssertionError, match="No option chain"):
        broker.get_chains(STOCK)


def test_tws_contract_resolution(app):
    stock = app.create_contract(STOCK)
    assert (stock.secType, stock.currency, stock.exchange, stock.primaryExchange) == (
        "STK",
        "USD",
        "SMART",
        "ISLAND",
    )
    option = app.create_contract(Asset("ABC", "option", expiration=EXPIRY, right="PUT", strike=105))
    assert (option.secType, option.right, option.multiplier, float(option.strike)) == ("OPT", "PUT", 100, 105)
    assert (option.lastTradeDateOrContractMonth, option.primaryExchange) == ("20270618", "CBOE")
    future = Asset("ES", "future", expiration=EXPIRY)
    fut = app.create_contract(future)
    assert (fut.secType, fut.lastTradeDateOrContractMonth, fut.exchange, fut.includeExpired) == (
        "FUT",
        "20270618",
        "CME",
        True,
    )
    assert app.create_contract(future, exchange="GLOBEX").exchange == "GLOBEX"
    forex = app.create_contract(Asset("EUR", "forex"), currency="GBP")
    assert (forex.secType, forex.exchange, forex.currency) == ("CASH", "IDEALPRO", "GBP")
    assert app.create_contract(Asset("SPX", "index")).secType == "IND"
    with pytest.raises(ValueError):
        app.create_contract(SimpleNamespace(symbol="combo", asset_type="multileg"))


def open_order(number, asset_contract, status="Submitted"):
    order = ib.Order()
    order.orderId = number
    order.action, order.totalQuantity = "SELL", 2
    order.tif, order.goodTillDate = "GTC", None
    order.lmtPrice, order.auxPrice = 105, 0
    order.contract, order.orderState = asset_contract, SimpleNamespace(status=status)
    return order


def test_tws_open_orders_and_derivative_parsing(broker, app):
    opt = contract("OPT", lastTradeDateOrContractMonth="20270618", right="P", strike=100, multiplier=100)
    raw = open_order(15, opt, "PreSubmitted")

    def opened():
        app.openOrder(15, opt, raw, raw.orderState)
        app.openOrderEnd()

    app.reqAllOpenOrders.side_effect = opened
    assert broker._pull_broker_order(15) is raw
    assert app.my_new_orders_queue.get_nowait() is raw
    wrapper = ib.IBWrapper()
    wrapper.openOrder(15, opt, raw, SimpleNamespace(status="Submitted"))
    assert wrapper.orders == [raw] and wrapper.my_new_orders_queue.empty()
    assert broker._pull_broker_order(16) is None
    parsed = broker._parse_broker_order(raw, "algo")
    assert parsed.identifier == 15 and parsed._raw is raw
    assert (parsed.side, parsed.quantity, parsed.limit_price, parsed.stop_price) == ("sell", 2, 105, None)
    assert (parsed.asset.right, parsed.asset.strike, parsed.asset.expiration) == ("PUT", 100, EXPIRY)
    assert parsed.quote.symbol == "USD"
    app.subaccount = "A"
    app.reqOpenOrders.side_effect = lambda: app.my_orders_queue.put(raw)
    assert broker._pull_broker_all_orders() == [raw]
    future = contract("FUT", "ES", lastTradeDateOrContractMonth="20270618", multiplier=50)
    order = broker._parse_order_object("algo", future, 3, "BUY", 0, 99)
    assert (order.asset.multiplier, order.asset.expiration, order.side, order.stop_price) == (
        50,
        EXPIRY,
        "buy",
        99,
    )


def test_tws_combo_resolution_and_round_trip(broker, app):
    by_id = {41: contract(conId=41), 42: contract(symbol="XYZ", conId=42)}

    def resolve(req_id, query):
        match = (
            by_id[query.conId] if query.conId else next(c for c in by_id.values() if c.symbol == query.symbol)
        )
        app.contractDetails(req_id, SimpleNamespace(contract=match))
        app.contractDetailsEnd(req_id)

    app.reqContractDetails.side_effect = resolve
    legs = [Order("algo", STOCK, 6, "buy", quote=USD), Order("algo", Asset("XYZ"), 4, "sell", quote=USD)]
    assert broker._submit_orders(legs) is broker._orders_queue.get_nowait() is legs
    assert broker._flatten_order(legs) == legs
    for kind, price, expected in [
        ("debit", -3, 3),
        ("even", None, 0),
        ("market", None, None),
        ("credit", 3, -3),
    ]:
        parent = broker._submit_orders(legs, is_multileg=True, order_type=kind, price=price)
        assert broker._orders_queue.get_nowait() is parent
        assert parent.limit_price == expected
        assert parent.order_type == ("market" if expected is None else "limit")
    app.execute_order(parent)
    order_id, bag, wire = app.placeOrder.call_args.args
    assert (bag.symbol, bag.secType, bag.currency) == ("ABC,XYZ", "BAG", "USD")
    assert [(leg.conId, leg.action, leg.ratio) for leg in bag.comboLegs] == [(41, "BUY", 3), (42, "SELL", 2)]
    assert (wire.action, wire.orderType, wire.totalQuantity, wire.lmtPrice) == ("BUY", "LMT", 2, -3)
    raw = open_order(order_id, bag)
    parsed = broker._parse_broker_order(raw, "algo")
    assert parsed.order_class == Order.OrderClass.MULTILEG
    assert [(o.asset.symbol, o.side, o.quantity) for o in parsed.child_orders] == [
        ("ABC", "buy", 6),
        ("XYZ", "sell", 4),
    ]
    parent.child_orders = [legs[0], Order("algo", STOCK, 2, "sell", quote=USD)]
    parent.order_type = Order.OrderType.MARKET
    combo, market = app._create_multileg_order(parent, exchange="NYSE")
    assert combo.symbol == "ABC" and combo.exchange == "NYSE" and market.orderType == "MKT"


def test_tws_submit_cancel_and_modify(broker, app):
    broker.subaccount = "A"
    order = Order("algo", STOCK, 5, "buy", quote=USD, limit_price=101, exchange="NYSE")
    assert broker._submit_order(order) is order
    assert (order.account, order.identifier, order.status) == ("A", 100, "submitted")
    assert order in broker._unprocessed_orders
    number, stock, wire = app.placeOrder.call_args.args
    assert number == wire.orderId == 100
    assert (stock.symbol, stock.exchange, wire.action, wire.totalQuantity, wire.lmtPrice) == (
        "ABC",
        "NYSE",
        "BUY",
        5,
        101,
    )
    assert not wire.eTradeOnly and not wire.firmQuoteOnly
    app.error(7, 201, "unavailable")
    broker.cancel_order(order)
    app.cancelOrder.assert_called_once_with(100)
    assert not app.is_error()
    order.identifier = "not-an-integer"
    broker.cancel_order(order)
    app.cancelOrder.assert_called_once()
    with pytest.raises(NotImplementedError):
        broker._modify_order(order, limit_price=102)


def test_tws_simple_order_types_and_good_till_date(app):
    assert app.get_safe_action("buy_to_close") == "BUY"
    assert app.get_safe_action("sell_short") == "SELL"
    with pytest.raises(ValueError, match="Unknown"):
        app.get_safe_action("hold")
    for params, kind, aux in [
        ({}, "MKT", ""),
        ({"stop_price": 95}, "STP", 95),
        ({"stop_price": 95, "stop_limit_price": 94}, "STP LMT", 95),
        ({"trail_price": 5}, "TRAIL", 5),
    ]:
        order = Order("algo", STOCK, 2, "sell", quote=USD, **params)
        order.identifier = None
        (wire,) = app.create_order(order)
        if kind == "STP LMT":
            assert wire.lmtPrice == 94
        assert (wire.action, wire.orderType, wire.auxPrice, wire.tif, wire.goodTillDate) == (
            "SELL",
            kind,
            aux,
            "DAY",
            "",
        )
    order = Order(
        "algo",
        STOCK,
        2,
        "buy",
        time_in_force="gtd",
        good_till_date=datetime(2027, 1, 2, 9, 30, tzinfo=timezone(timedelta(hours=-5))),
    )
    (wire,) = app.create_order(order)
    assert (wire.tif, wire.goodTillDate) == ("GTD", "20270102 14:30:00 UTC")
    order.good_till_date = datetime(2027, 1, 2, 9, 30)
    assert app.create_order(order)[0].goodTillDate == "20270102 14:30:00 UTC"


def test_tws_linked_orders_transmit_last_and_share_parent(broker, app):
    bracket = Order(
        "algo",
        STOCK,
        2,
        "buy",
        quote=USD,
        order_class="bracket",
        limit_price=100,
        secondary_limit_price=110,
        secondary_stop_price=90,
        secondary_stop_limit_price=89,
    )
    broker._submit_order(bracket)
    parent, target, stop = [c.args[2] for c in app.placeOrder.call_args_list]
    assert (parent.orderId, target.parentId, stop.parentId) == (100, 100, 100)
    assert (parent.action, target.action, stop.action) == ("BUY", "SELL", "SELL")
    assert (parent.transmit, target.transmit, stop.transmit) == (False, False, True)
    assert [o.orderId for o in (parent, target, stop)] == [100, 101, 102]
    oto = Order(
        "algo", STOCK, 2, "sell", quote=USD, order_class="oto", limit_price=110, secondary_limit_price=100
    )
    parent, exit_order = app.create_order(oto)
    assert exit_order.parentId == parent.orderId and exit_order.action == "BUY"
    assert not parent.transmit and exit_order.transmit
    oco = Order(
        "algo", STOCK, 2, "sell", quote=USD, order_class="oco", limit_price=110, stop_price=90, identifier=115
    )
    target, stop = app.create_order(oco)
    assert target.ocaGroup == stop.ocaGroup == "oco_115"
    assert (target.lmtPrice, stop.auxPrice, target.ocaType, stop.ocaType) == (110, 90, 1, 1)
    assert not target.transmit and stop.transmit
    app.placeOrder.reset_mock()
    bracket.limit_price = oto.limit_price = None
    app.execute_order([bracket, oto])
    app.placeOrder.assert_not_called()


def test_tws_status_deduplication_and_incremental_executions(broker, app):
    order = Order("algo", STOCK, 2, "buy", identifier=10)
    broker.get_tracked_order = Mock(side_effect=lambda oid: order if oid == 10 else None)
    broker._process_trade_event = Mock()
    for number, status in [
        (11, "Submitted"),
        (10, "PendingSubmit"),
        (10, "Submitted"),
        (10, "Submitted"),
        (10, "Filled"),
        (10, "Inactive"),
        (10, "other"),
    ]:
        app.orderStatus(number, status, 0, 2, 0, 12, 0, 0, 11, "", 0)
    assert broker._process_trade_event.call_args_list == [
        call(order, broker.NEW_ORDER, price=None, filled_quantity=None),
        call(order, broker.CANCELED_ORDER, price=None, filled_quantity=None),
    ]
    # Only execution reports carry incremental fills, including the contract multiplier.
    option = Asset("ABC", "option", expiration=EXPIRY, strike=100, right="CALL")
    order = Order("algo", option, 3, "buy", identifier=8)
    broker.get_tracked_order = Mock(side_effect=lambda oid: order if oid == 8 else None)
    broker._process_trade_event = Mock()
    execution = SimpleNamespace(orderId=7, execId="e1", shares=2, cumQty=2, price=2.50, lastLiquidity=1)
    assert app.execDetails(1, contract("OPT"), execution) is False
    execution.orderId = 8
    assert app.execDetails(1, contract("OPT"), execution)
    execution.execId, execution.shares, execution.cumQty, execution.price = "e2", 1, 3, 2.75
    assert app.execDetails(1, contract("OPT"), execution)
    assert broker._process_trade_event.call_args_list == [
        call(order, broker.PARTIALLY_FILLED_ORDER, price=2.50, filled_quantity=2, multiplier=100),
        call(order, broker.FILLED_ORDER, price=2.75, filled_quantity=1, multiplier=100),
    ]
    execution.cumQty = 4
    with pytest.raises(ValueError):
        app.execDetails(1, contract("OPT"), execution)


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="TWS bracket copies entry prices into the exit legs"
)
def test_tws_bracket_prices(broker, app):
    broker._submit_order(
        Order(
            "algo",
            STOCK,
            2,
            "buy",
            quote=USD,
            order_class="bracket",
            limit_price=100,
            secondary_limit_price=110,
            secondary_stop_price=90,
        )
    )
    parent, target, stop = [c.args[2] for c in app.placeOrder.call_args_list]
    assert (parent.lmtPrice, target.lmtPrice, stop.auxPrice) == (100, 110, 90)


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="TWS sends a limit exit instead of the requested OTO stop"
)
def test_tws_oto_stop(broker, app):
    broker._submit_order(
        Order("algo", STOCK, 2, "buy", quote=USD, order_class="oto", limit_price=100, secondary_stop_price=90)
    )
    parent, stop = [c.args[2] for c in app.placeOrder.call_args_list]
    assert (parent.lmtPrice, stop.orderType, stop.auxPrice) == (100, "STP", 90)


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="TWS uses net liquidation for both positions and equity"
)
def test_tws_positions_balance(broker, app):
    app.isConnected = Mock(return_value=True)
    app.get_account_summary = Mock(
        return_value=[
            dict(Tag="TotalCashBalance", Currency="BASE", Value="90"),
            dict(Tag="NetLiquidationByCurrency", Currency="BASE", Value="150"),
        ]
    )
    assert broker._get_balances_at_broker(USD, None) == (90, 60, 150)


@pytest.mark.xfail(
    strict=True, raises=TypeError, reason="TWS single position lookup indexes a list as a DataFrame"
)
def test_tws_single_position(broker, app):
    app.get_positions = Mock(return_value=[dict(asset_type="stock", symbol="ABC", position=2)])
    assert broker._pull_position("algo", STOCK).quantity == 2


@pytest.mark.xfail(strict=True, raises=TypeError, reason="TWS price-only timeout indexes a missing snapshot")
def test_tws_timeout(app):
    assert app.get_tick(STOCK) is None
