"""Offline unit tests covering classic example strategies and example indicators."""

from __future__ import annotations

import datetime as dt
import os
import runpy
import sys
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from lumibot.entities import Asset
from lumibot.strategies._strategy import Vars
from lumibot.strategies.strategy import Strategy

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES_DIR = ROOT / "lumibot" / "example_strategies"
INDICATORS_DIR = ROOT / "lumibot" / "example_indicators"

pytestmark = pytest.mark.filterwarnings("ignore:.*found in sys.modules:RuntimeWarning")


@pytest.fixture(autouse=True)
def _restore_example_env():
    """Prevent example scripts that mutate os.environ at import/run time from leaking across tests."""
    tracked = ("BACKTESTING_DATA_SOURCE", "IS_BACKTESTING")
    saved = {k: os.environ.get(k) for k in tracked}
    try:
        yield
    finally:
        for k, val in saved.items():
            if val is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = val


def _make_stub(cls, parameters=None):
    """Instantiate a Strategy subclass without invoking Strategy.__init__."""
    strat = cls.__new__(cls)
    strat.parameters = dict(getattr(cls, "parameters", {}))
    if parameters:
        strat.parameters.update(parameters)
    strat.vars = Vars()
    strat.logger = MagicMock()
    strat.log_message = MagicMock()
    strat.set_market = MagicMock()
    strat.register_cron_callback = MagicMock()
    strat.submit_order = MagicMock(side_effect=lambda o, **kw: o)
    strat.submit_orders = MagicMock(side_effect=lambda o, **kw: o)
    strat.cancel_orders = MagicMock()
    strat.cancel_open_orders = MagicMock()
    strat.sell_all = MagicMock()
    strat.await_market_to_close = MagicMock()
    strat.add_line = MagicMock()
    strat.create_asset = MagicMock(
        side_effect=lambda symbol, asset_type="stock", **kw: Asset(symbol=symbol, asset_type=asset_type, **kw)
    )
    strat.create_order = MagicMock(
        side_effect=lambda asset, quantity, side, **kw: SimpleNamespace(
            asset=asset, quantity=quantity, side=side, kwargs=kw
        )
    )
    strat._first_iteration = True
    strat._cash = 100_000.0
    return strat


# ---------------------------------------------------------------------------
# 1. strangle.py
# ---------------------------------------------------------------------------


def test_strangle_lifecycle_and_helpers(monkeypatch):
    import lumibot.example_strategies.strangle as mod

    strat = _make_stub(mod.Strangle)
    strat.initialize()
    assert strat.sleeptime == 5
    assert len(strat.trading_pairs) == len(strat.symbols_universe)

    # Reduce trading_pairs to 4 controlled assets to hit every branch of before_starting_trading
    strat.trading_pairs = {}
    for sym in ["ERR_CHAIN", "BAD_PRICE", "NO_STRIKE", "GOOD", "PREFILLED"]:
        strat.create_trading_pair(sym)

    assets = {a.symbol: a for a in strat.trading_pairs}
    strat.trading_pairs[assets["PREFILLED"]]["chains"] = {"Chains": {"CALL": {}}}

    def fake_get_chains(asset):
        if asset.symbol == "ERR_CHAIN":
            raise RuntimeError("chain fetch failed")
        return {"Chains": {"CALL": {}}}

    def fake_get_last_price(asset):
        if asset.symbol == "BAD_PRICE":
            return 0
        return 100.0

    today = dt.datetime.now().date()
    exp_near = today + dt.timedelta(days=7)
    exp_far = today + dt.timedelta(days=45)

    strat.get_chains = MagicMock(side_effect=fake_get_chains)
    strat.get_last_price = MagicMock(side_effect=fake_get_last_price)
    strat.get_expiration = MagicMock(return_value=[exp_near, exp_far])
    strat.get_multiplier = MagicMock(return_value=100)

    def fake_get_strikes(opt_asset):
        if opt_asset.symbol == "NO_STRIKE":
            return []
        return [90.0, 95.0, 100.0, 105.0, 110.0]

    strat.get_strikes = MagicMock(side_effect=fake_get_strikes)

    strat.before_starting_trading()

    assert strat.trading_pairs[assets["BAD_PRICE"]]["price_underlying"] == 0
    assert strat.trading_pairs[assets["NO_STRIKE"]]["call"] is None
    assert strat.trading_pairs[assets["GOOD"]]["call"] is not None
    assert strat.trading_pairs[assets["GOOD"]]["buy_call_strike"] == 105.0
    assert strat.trading_pairs[assets["GOOD"]]["buy_put_strike"] == 95.0
    assert strat.trading_pairs[assets["PREFILLED"]]["call"] is not None

    # Helper edge cases: get_expiration_date with none matching
    assert strat.get_expiration_date([exp_far]) is None
    assert strat.get_expiration_date([exp_near, exp_far]) == exp_near

    # Helper: call_put_strike with only strikes above/below
    strat.get_strikes = MagicMock(return_value=[95.0, 105.0, 110.0])
    assert strat.call_put_strike(100.0, "GOOD", exp_near) == (105.0, 95.0)
    strat.get_strikes = MagicMock(return_value=[105.0])
    assert strat.call_put_strike(100.0, "GOOD", exp_near) == (105.0, 0)

    # Set up on_trading_iteration for sell & buy branches
    strat.trading_pairs = {}
    syms = [
        "SELL_TRIGGER",
        "SELL_STATUS2",
        "SELL_PRICE0",
        "SELL_NO_MOVE",
        "SKIP_STATUS1",
        "SKIP_IN_POS",
        "SKIP_FILLED_OPT",
        "FAIL_PRICES",
        "NO_CALENDAR",
        "FAR_EARNINGS",
        "TOO_EXPENSIVE",
        "BUY_OK",
        "EXTRA_CAP",
    ]
    for s in syms:
        strat.create_trading_pair(s)
    amap = {a.symbol: a for a in strat.trading_pairs}
    for s, a in amap.items():
        opts = strat.trading_pairs[a]
        opts["call"] = Asset(s, asset_type="option", expiration=exp_near, strike=105.0, right="CALL", multiplier=100)
        opts["put"] = Asset(s, asset_type="option", expiration=exp_near, strike=95.0, right="PUT", multiplier=100)
        opts["price_underlying"] = 100.0
        opts["call_order"] = SimpleNamespace(quantity=2)
        opts["put_order"] = SimpleNamespace(quantity=2)

    strat.trading_pairs[amap["SELL_TRIGGER"]]["status"] = 1
    strat.trading_pairs[amap["SELL_STATUS2"]]["status"] = 2
    strat.trading_pairs[amap["SELL_PRICE0"]]["status"] = 1
    strat.trading_pairs[amap["SELL_NO_MOVE"]]["status"] = 1
    strat.trading_pairs[amap["SKIP_STATUS1"]]["status"] = 1

    positions = [
        SimpleNamespace(asset=strat.trading_pairs[amap["SELL_TRIGGER"]]["call"], symbol="SELL_TRIGGER"),
        SimpleNamespace(asset=strat.trading_pairs[amap["SELL_STATUS2"]]["call"], symbol="SELL_STATUS2"),
        SimpleNamespace(asset=strat.trading_pairs[amap["SELL_PRICE0"]]["put"], symbol="SELL_PRICE0"),
        SimpleNamespace(asset=strat.trading_pairs[amap["SELL_NO_MOVE"]]["call"], symbol="SELL_NO_MOVE"),
        SimpleNamespace(asset=amap["SKIP_IN_POS"], symbol="SKIP_IN_POS"),
        SimpleNamespace(asset=strat.trading_pairs[amap["SKIP_FILLED_OPT"]]["call"], symbol="OTHER_SYM"),
    ]

    strat.asset_gen = strat.asset_cycle(list(strat.trading_pairs.keys()))
    strat.total_trades = 1
    strat.max_trades = 1  # will become 0 after SELL_TRIGGER sells, then allow 1 buy then hit break
    strat.get_portfolio_value = MagicMock(return_value=10_000.0)
    strat.get_tracked_positions = MagicMock(return_value=positions)
    monkeypatch.setattr(mod.Strangle, "cash", property(lambda self: 50_000.0), raising=False)

    def iter_last_price(asset):
        if asset.symbol == "SELL_TRIGGER":
            return 120.0
        if asset.symbol == "SELL_PRICE0":
            return 0
        return 100.0

    strat.get_last_price = MagicMock(side_effect=iter_last_price)

    def fake_get_last_prices(asset_list):
        base = asset_list[0]
        if base.symbol == "FAIL_PRICES":
            raise RuntimeError("no prices")
        if base.symbol == "TOO_EXPENSIVE":
            return {asset_list[0]: 100.0, asset_list[1]: 500.0, asset_list[2]: 500.0}
        return {asset_list[0]: 100.0, asset_list[1]: 2.0, asset_list[2]: 2.0}

    strat.get_last_prices = MagicMock(side_effect=fake_get_last_prices)

    class FakeTicker:
        def __init__(self, symbol):
            if symbol == "NO_CALENDAR":
                self.calendar = None
            elif symbol == "FAR_EARNINGS":
                far_dt = pd.Timestamp(today + dt.timedelta(days=200))
                self.calendar = pd.DataFrame({0: [far_dt]})
            else:
                near_dt = pd.Timestamp(today + dt.timedelta(days=5))
                self.calendar = pd.DataFrame({0: [near_dt]})

    monkeypatch.setattr(mod, "Ticker", FakeTicker)

    strat.on_trading_iteration()
    assert strat.trading_pairs[amap["SELL_TRIGGER"]]["status"] == 2
    assert strat.trading_pairs[amap["TOO_EXPENSIVE"]]["status"] == 2
    assert strat.trading_pairs[amap["BUY_OK"]]["status"] == 1
    assert strat.total_trades == 1

    # Hit early return when total_trades >= max_trades before create loop
    strat.get_tracked_positions = MagicMock(return_value=[])
    strat.total_trades = strat.max_trades
    strat.on_trading_iteration()

    # Lifecycle closing hooks
    strat.before_market_closes()
    assert strat.trading_pairs == {}
    strat.on_abrupt_closing()
    assert strat.sell_all.call_count == 2


# ---------------------------------------------------------------------------
# 2. stock_momentum.py
# ---------------------------------------------------------------------------


def test_stock_momentum_all_paths(monkeypatch):
    import lumibot.example_strategies.stock_momentum as mod

    strat = _make_stub(mod.Momentum)
    strat.initialize()
    assert strat.symbols == ["SPY", "VEU", "AGG"]

    strat.initialize(symbols=["SPY", "QQQ"])
    assert strat.symbols == ["SPY", "QQQ"]

    def fake_bars(returns_map):
        out = {}
        for sym, (ret, price) in returns_map.items():
            b = MagicMock()
            b.get_momentum.return_value = ret
            b.get_last_price.return_value = price
            out[Asset(sym)] = b
        return out

    strat.get_portfolio_value = MagicMock(return_value=10_000.0)

    # First iteration (counter == 0): buys SPY (higher return)
    strat.get_bars = MagicMock(return_value=fake_bars({"SPY": (0.05, 100.0), "QQQ": (0.01, 200.0)}))
    strat.on_trading_iteration()
    assert strat.asset == "SPY"
    assert strat.quantity == 100
    assert strat.counter == 1

    # Second iteration (counter == 1 < period=2): skips rebalance
    strat.on_trading_iteration()
    assert strat.counter == 2

    # Third iteration (counter == period=2): tie/higher current asset -> keep SPY
    strat.get_bars = MagicMock(return_value=fake_bars({"SPY": (0.03, 100.0), "QQQ": (0.03, 200.0)}))
    strat.on_trading_iteration()
    assert strat.asset == "SPY"
    assert strat.counter == 1

    # Force counter == period and QQQ outperforms -> swap SPY for QQQ
    strat.counter = strat.period
    strat.get_bars = MagicMock(return_value=fake_bars({"SPY": (0.01, 100.0), "QQQ": (0.09, 200.0)}))
    strat.on_trading_iteration()
    assert strat.asset == "QQQ"
    assert strat.quantity == 50

    # on_abrupt_closing & trace_stats (empty and non-empty momentums)
    strat.on_abrupt_closing()
    strat.sell_all.assert_called_once()

    snap = {"asset": "SPY", "quantity": 100, "cash": 500.0}
    row_empty = strat.trace_stats({"momentums": []}, snap)
    assert row_empty["new_best_asset"] == "QQQ"
    row_full = strat.trace_stats({"momentums": [{"symbol": "QQQ", "price": 200.0, "return": 0.09}]}, snap)
    assert row_full["QQQ_price"] == 200.0
    assert row_full["QQQ_return"] == 0.09

    # __main__ backtest branch
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))
    runpy.run_module("lumibot.example_strategies.stock_momentum", run_name="__main__")


# ---------------------------------------------------------------------------
# 3. test_broker_functions.py
# ---------------------------------------------------------------------------


def test_broker_functions_example(monkeypatch):
    import lumibot.example_strategies.test_broker_functions as mod

    strat = _make_stub(mod.BrokerTest)
    strat.initialize()
    assert strat.sleeptime == "20S"
    assert strat.strike == 520

    strat.get_historical_prices = MagicMock(return_value=None)
    strat.get_positions = MagicMock(return_value=[])
    strat.get_orders = MagicMock(return_value=[])
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 6, 10, 0))
    strat.get_next_trading_day = MagicMock(return_value=dt.date(2025, 1, 7))
    strat.get_quote = MagicMock(return_value={"bid": 1.0, "ask": 1.1})

    strat._first_iteration = True
    strat.on_trading_iteration()
    strat.submit_orders.assert_called_once()
    strat.submit_order.assert_called_once()
    strat.cancel_orders.assert_called_once()

    strat._first_iteration = False
    strat.on_trading_iteration()
    assert strat.submit_orders.call_count == 1

    strat.on_filled_order("pos", "ord", 10.0, 2, 100)
    strat.on_new_order("ord")
    assert strat.log_message.call_count == 2

    # __main__
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    runpy.run_path(str(EXAMPLES_DIR / "test_broker_functions.py"), run_name="__main__")


# ---------------------------------------------------------------------------
# 4. options_hold_to_expiry.py
# ---------------------------------------------------------------------------


def test_options_hold_to_expiry(monkeypatch):
    import lumibot.example_strategies.options_hold_to_expiry as mod

    strat = _make_stub(mod.OptionsHoldToExpiry)
    strat.initialize()
    assert strat.sleeptime == "1D"

    # Case 1: bars is None
    strat.get_historical_prices = MagicMock(return_value=None)
    strat.on_trading_iteration()
    strat.submit_order.assert_not_called()

    # Case 2: empty df
    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame()))
    strat.on_trading_iteration()
    strat.submit_order.assert_not_called()

    # Case 3: close_value is None
    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame({"close": [None]})))
    strat.on_trading_iteration()
    strat.submit_order.assert_not_called()

    # Case 4: NaN close_value
    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame({"close": [float("nan")]})))
    strat.on_trading_iteration()
    strat.submit_order.assert_not_called()

    # Case 5: unparseable close_value
    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame({"close": ["bad"]})))
    strat.on_trading_iteration()
    strat.submit_order.assert_not_called()

    # Case 6: valid close_value, first_iteration=True
    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=pd.DataFrame({"close": [432.6]})))
    strat._first_iteration = True
    strat.on_trading_iteration()
    strat.submit_order.assert_called_once()

    # Case 7: valid close_value, first_iteration=False
    strat._first_iteration = False
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 1

    # __main__
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))
    runpy.run_module("lumibot.example_strategies.options_hold_to_expiry", run_name="__main__")


# ---------------------------------------------------------------------------
# 5. classic_60_40.py, crypto_50_50.py, crypto_50_50_config.py, drift_rebalancer.py
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mod_name", [
    "lumibot.example_strategies.classic_60_40",
    "lumibot.example_strategies.crypto_50_50",
])
def test_rebalancer_main_scripts_all_guards_and_happy_path(monkeypatch, mod_name):
    import importlib
    import lumibot.credentials as creds
    import lumibot.example_strategies.classic_60_40_config as c60
    import lumibot.example_strategies.crypto_50_50_config as c50
    from lumibot.example_strategies.drift_rebalancer import DriftRebalancer

    assert c60.parameters["market"] == "NYSE"
    assert c50.parameters["market"] == "24/7"
    importlib.import_module(mod_name)

    # Guard 1: IS_BACKTESTING False
    monkeypatch.setattr(creds, "IS_BACKTESTING", False)
    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"PAPER": True})
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    # Guard 2: ALPACA_TEST_CONFIG missing
    monkeypatch.setattr(creds, "IS_BACKTESTING", True)
    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", None)
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    # Guard 3: PAPER False
    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"PAPER": False})
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    # Happy path
    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"API_KEY": "k", "API_SECRET": "s", "PAPER": True})
    fake_df = pd.DataFrame(
        [
            {
                "time": "2024-01-02",
                "symbol": "SPY",
                "type": "market",
                "side": "buy",
                "status": "fill",
                "price": 100.0,
                "filled_quantity": 10,
                "trade_cost": 1000.0,
            }
        ]
    )
    fake_strat = SimpleNamespace(broker=SimpleNamespace(_trade_event_log_df=fake_df))
    monkeypatch.setattr(
        DriftRebalancer, "run_backtest", classmethod(lambda cls, *a, **kw: ({"cagr": 0.1}, fake_strat))
    )
    runpy.run_module(mod_name, run_name="__main__")


def test_drift_rebalancer_negative_cash_branch(monkeypatch):
    from lumibot.example_strategies.drift_rebalancer import DriftRebalancer

    strat = _make_stub(DriftRebalancer)
    strat.initialize()
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2))
    strat.drift_rebalancer_logic = MagicMock()
    strat.drift_rebalancer_logic.calculate.return_value = pd.DataFrame()
    monkeypatch.setattr(DriftRebalancer, "cash", property(lambda self: -50.0), raising=False)
    strat.on_trading_iteration()
    strat.logger.error.assert_called_once()


# ---------------------------------------------------------------------------
# 6. schedule_function.py
# ---------------------------------------------------------------------------


def test_schedule_function_and_main(monkeypatch):
    import lumibot.brokers as brokers_mod
    import lumibot.credentials as creds
    import lumibot.example_strategies.schedule_function as mod

    strat = _make_stub(mod.ScheduledFunctionStrategy)
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2, 23, 55))
    strat.initialize()
    strat.register_cron_callback.assert_called_once_with("55 23 * * *", strat.midnight_update)
    strat.on_trading_iteration()
    strat.midnight_update()
    assert strat.log_message.call_count >= 7

    mod_name = "lumibot.example_strategies.schedule_function"
    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", None)
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"PAPER": False})
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"API_KEY": "k", "API_SECRET": "s", "PAPER": True})
    monkeypatch.setattr(brokers_mod, "Alpaca", lambda cfg: SimpleNamespace(name="alpaca"))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    runpy.run_module(mod_name, run_name="__main__")


# ---------------------------------------------------------------------------
# 7. stock_buy_and_hold.py, futures_hold_to_expiry.py, forex_hold_to_expiry.py
# ---------------------------------------------------------------------------


def test_stock_buy_and_hold(monkeypatch):
    import lumibot.credentials as creds
    import lumibot.example_strategies.stock_buy_and_hold as mod

    strat = _make_stub(mod.BuyAndHold)
    strat.initialize()
    assert strat.sleeptime == "1D"
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2))
    strat.get_last_price = MagicMock(return_value=400.0)
    strat.get_portfolio_value = MagicMock(return_value=10_000.0)

    strat.get_positions = MagicMock(return_value=[])
    strat.on_trading_iteration()
    strat.submit_order.assert_called_once()

    strat.get_positions = MagicMock(return_value=[SimpleNamespace(symbol="QQQ")])
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 1

    mod_name = "lumibot.example_strategies.stock_buy_and_hold"
    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", None)
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"PAPER": False})
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    monkeypatch.setattr(creds, "ALPACA_TEST_CONFIG", {"API_KEY": "k", "API_SECRET": "s", "PAPER": True})
    monkeypatch.setattr(
        Strategy, "run_backtest", classmethod(lambda cls, *a, **kw: ({"ok": True}, SimpleNamespace()))
    )
    runpy.run_module(mod_name, run_name="__main__")


def test_futures_and_forex_hold_to_expiry(monkeypatch):
    import lumibot.credentials as creds
    import lumibot.example_strategies.forex_hold_to_expiry as fx_mod
    import lumibot.example_strategies.futures_hold_to_expiry as fut_mod

    fut = _make_stub(fut_mod.FuturesHoldToExpiry)
    fut.initialize()
    assert fut.sleeptime == "1D"
    fut._first_iteration = True
    fut.on_trading_iteration()
    fut.submit_order.assert_called_once()
    fut._first_iteration = False
    fut.on_trading_iteration()
    assert fut.submit_order.call_count == 1

    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)

    monkeypatch.setattr(creds, "IS_BACKTESTING", True)
    runpy.run_module("lumibot.example_strategies.futures_hold_to_expiry", run_name="__main__")
    monkeypatch.setattr(creds, "IS_BACKTESTING", False)
    runpy.run_module("lumibot.example_strategies.futures_hold_to_expiry", run_name="__main__")

    fx = _make_stub(fx_mod.FuturesHoldToExpiry)
    fx.initialize()
    fx._first_iteration = True
    fx.on_trading_iteration()
    fx.submit_order.assert_called_once()
    fx._first_iteration = False
    fx.on_trading_iteration()
    assert fx.submit_order.call_count == 1

    runpy.run_module("lumibot.example_strategies.forex_hold_to_expiry", run_name="__main__")


# ---------------------------------------------------------------------------
# 8. stock_diversified_leverage.py, simple_start_single_file.py, lifecycle_logger.py
# ---------------------------------------------------------------------------


def test_stock_diversified_leverage(monkeypatch):
    import lumibot.example_strategies.stock_diversified_leverage as mod

    strat = _make_stub(
        mod.DiversifiedLeverage,
        parameters={
            "portfolio": [
                {"symbol": "BUY_NEW", "weight": 0.4},
                {"symbol": "SELL_DOWN", "weight": 0.4},
                {"symbol": "HOLD_EXACT", "weight": 0.2},
            ],
            "rebalance_period": 2,
        },
    )
    strat.initialize()
    strat.get_portfolio_value = MagicMock(return_value=10_000.0)
    strat.get_last_price = MagicMock(return_value=100.0)
    positions = {
        "BUY_NEW": None,
        "SELL_DOWN": SimpleNamespace(quantity=60),
        "HOLD_EXACT": SimpleNamespace(quantity=20),
    }
    strat.get_position = MagicMock(side_effect=lambda sym: positions[sym])

    # counter == None -> rebalances
    strat.on_trading_iteration()
    assert strat.counter == 1
    submitted = strat.submit_orders.call_args[0][0]
    assert [(o.asset, o.side, o.quantity) for o in submitted] == [
        ("BUY_NEW", "buy", 40.0),
        ("SELL_DOWN", "sell", 20.0),
    ]

    # counter == 1 -> no rebalance
    strat.on_trading_iteration()
    assert strat.counter == 2
    assert strat.submit_orders.call_count == 1

    # counter == 2 == rebalance_period -> rebalances again
    strat.on_trading_iteration()
    assert strat.counter == 1
    assert strat.submit_orders.call_count == 2

    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))
    runpy.run_module("lumibot.example_strategies.stock_diversified_leverage", run_name="__main__")


def test_simple_start_single_file(monkeypatch):
    import lumibot.brokers as brokers_mod

    fake_creds = types.ModuleType("credentials")
    fake_creds.AlpacaConfig = {"API_KEY": "k", "API_SECRET": "s", "PAPER": True}
    monkeypatch.setitem(sys.modules, "credentials", fake_creds)

    import lumibot.example_strategies.simple_start_single_file as mod

    strat = _make_stub(mod.MyStrategy)
    strat.initialize(symbol="SPY")
    assert strat.symbol == "SPY"
    strat.on_trading_iteration()
    strat.submit_order.assert_called_once()

    monkeypatch.setattr(brokers_mod, "Alpaca", lambda cfg: SimpleNamespace(name="alpaca"))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    runpy.run_module("lumibot.example_strategies.simple_start_single_file", run_name="__main__")


def test_lifecycle_logger(monkeypatch):
    import lumibot.example_strategies.lifecycle_logger as mod

    strat = _make_stub(mod.LifecycleLogger)
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2, 9, 30))
    strat.initialize()
    strat.before_market_opens()
    strat.before_starting_trading()
    strat.on_trading_iteration()
    strat.before_market_closes()
    strat.after_market_closes()
    assert strat.get_datetime.call_count == 5

    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))
    runpy.run_module("lumibot.example_strategies.lifecycle_logger", run_name="__main__")


# ---------------------------------------------------------------------------
# 9. stock_oco.py, stock_limit_and_trailing_stops.py, stock_bracket.py
# ---------------------------------------------------------------------------


def test_stock_oco_limit_trailing_and_bracket(monkeypatch):
    import lumibot.example_strategies.stock_bracket as brk_mod
    import lumibot.example_strategies.stock_limit_and_trailing_stops as lim_mod
    import lumibot.example_strategies.stock_oco as oco_mod

    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))

    for mod, cls, mod_name, expected_orders in [
        (oco_mod, oco_mod.StockOco, "lumibot.example_strategies.stock_oco", 2),
        (lim_mod, lim_mod.LimitAndTrailingStop, "lumibot.example_strategies.stock_limit_and_trailing_stops", 4),
        (brk_mod, brk_mod.StockBracket, "lumibot.example_strategies.stock_bracket", 1),
    ]:
        strat = _make_stub(cls)
        strat.initialize()
        strat.get_last_price = MagicMock(return_value=400.0)
        strat._first_iteration = True
        strat.on_trading_iteration()
        assert strat.submit_order.call_count == expected_orders
        strat._first_iteration = False
        strat.on_trading_iteration()
        assert strat.submit_order.call_count == expected_orders
        runpy.run_module(mod_name, run_name="__main__")


# ---------------------------------------------------------------------------
# 10. stock_top_market_cap.py, stock_revenue_growth_low_debt.py, first_backtest.py
# ---------------------------------------------------------------------------


def test_fundamental_screeners_edge_branches_and_main(monkeypatch):
    import lumibot.example_strategies.stock_revenue_growth_low_debt as rev_mod
    import lumibot.example_strategies.stock_top_market_cap as cap_mod

    # TopMarketCap: empty targets + same month skip
    top = _make_stub(cap_mod.TopMarketCap)
    top.initialize()
    top.get_datetime = MagicMock(return_value=dt.datetime(2025, 3, 1))
    top.fundamentals = SimpleNamespace(
        get_metrics_table=MagicMock(return_value=pd.DataFrame({"market_cap": [None], "cik": [1]}, index=["AAA"]))
    )
    top.on_trading_iteration()
    top.on_trading_iteration()  # same month early return

    # rebalance_equal_weight edge branches: missing price, zero change, sell excess, non-stock ignored
    strat = _make_stub(cap_mod.TopMarketCap)
    strat.get_positions = MagicMock(
        return_value=[
            SimpleNamespace(asset=Asset("USD", asset_type="forex"), quantity=1000),
            SimpleNamespace(asset=Asset("OLD", asset_type="stock"), quantity=5),
            SimpleNamespace(asset=Asset("ZERO", asset_type="stock"), quantity=0),
            SimpleNamespace(asset=Asset("SELL_PART", asset_type="stock"), quantity=50),
        ]
    )
    strat.get_portfolio_value = MagicMock(return_value=3000.0)
    prices = {"NO_PRICE": None, "HOLD": 100.0, "SELL_PART": 100.0}
    held = {
        "NO_PRICE": None,
        "HOLD": SimpleNamespace(quantity=10),
        "SELL_PART": SimpleNamespace(quantity=50),
    }
    strat.get_last_price = MagicMock(side_effect=lambda s: prices[s])
    strat.get_position = MagicMock(side_effect=lambda s: held[s])
    cap_mod.rebalance_equal_weight(strat, ["NO_PRICE", "HOLD", "SELL_PART"])
    sides = [(o.asset, o.side, o.quantity) for o in [c.args[0] for c in strat.submit_order.call_args_list]]
    assert ("OLD", "sell", 5) in sides
    assert ("SELL_PART", "sell", 40) in sides

    # RevenueGrowthLowDebt: empty passing -> sell_all
    rev = _make_stub(rev_mod.RevenueGrowthLowDebt)
    rev.initialize()
    rev.get_datetime = MagicMock(return_value=dt.datetime(2025, 3, 1))
    rev.fundamentals = SimpleNamespace(
        get_metrics_table=MagicMock(
            return_value=pd.DataFrame({"revenue_growth_yoy": [0.05], "debt_to_equity": [2.0]}, index=["AAA"])
        )
    )
    rev.on_trading_iteration()
    rev.sell_all.assert_called_once()
    rev.on_trading_iteration()  # same month early return

    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {"ok": True}))
    runpy.run_module("lumibot.example_strategies.stock_top_market_cap", run_name="__main__")
    runpy.run_module("lumibot.example_strategies.stock_revenue_growth_low_debt", run_name="__main__")


def test_first_backtest_override_guard_and_main(monkeypatch):
    import lumibot.example_strategies.first_backtest as fb

    strat = _make_stub(fb.FirstBacktest)
    strat.initialize()
    strat._first_iteration = True
    strat.on_trading_iteration()
    strat.submit_order.assert_called_once()
    strat._first_iteration = False
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 1

    monkeypatch.setenv("BACKTESTING_DATA_SOURCE", "yahoo")
    with pytest.raises(ValueError, match="BACKTESTING_DATA_SOURCE=none"):
        fb.run_example()

    monkeypatch.setenv("BACKTESTING_DATA_SOURCE", "none")
    fake_strat = SimpleNamespace(
        portfolio_value=10_005.0,
        broker=SimpleNamespace(_trade_event_log_df=pd.DataFrame([{"symbol": "DEMO", "status": "fill"}])),
    )
    monkeypatch.setattr(Strategy, "run_backtest", classmethod(lambda cls, *a, **kw: ({}, fake_strat)))
    runpy.run_module("lumibot.example_strategies.first_backtest", run_name="__main__")


# ---------------------------------------------------------------------------
# 11. lumibot/example_indicators/ remaining misses
# ---------------------------------------------------------------------------


def test_example_indicators_remaining_gaps(monkeypatch):
    import lumibot.example_indicators.funding_rate as fr_mod
    import lumibot.example_indicators.funding_rate_demo as fr_demo
    import lumibot.example_indicators.indicator_strategy as ind_strat_mod
    import lumibot.example_indicators.live_crypto_stream as lcs_mod
    import lumibot.example_indicators.ml_direction as ml_mod
    import lumibot.example_indicators.volume_weighted_trend as vwt_mod
    from lumibot.indicators import registry

    # live_crypto_stream.stream: build=True (1m -> 5m) + multiple polls + empty fresh + empty initial
    class FakeExchange:
        def __init__(self, timeframes, responses):
            self.timeframes = timeframes
            self._responses = list(responses)

        def fetch_ohlcv(self, symbol, tf, limit=10):
            return self._responses.pop(0) if self._responses else []

    base_ms = 1_700_000_100_000  # aligned nicely
    base_ms -= base_ms % 300_000
    rows_1m = [[base_ms + i * 60_000, 100.0 + i, 101.0 + i, 99.0 + i, 100.5 + i, 10.0] for i in range(6)]
    fresh_1m = [
        rows_1m[-1],
        [base_ms + 6 * 60_000, 106.0, 107.0, 105.0, 106.5, 12.0],
    ]
    ex_build = FakeExchange({"1m": "1m"}, [rows_1m, fresh_1m, []])
    inds = {"ema": registry.create("ema", length=2)}
    slept = []
    out = list(lcs_mod.stream(ex_build, "BTC/USD", "5m", inds, history=1, polls=3, poll_seconds=0.1, sleep=slept.append))
    assert len(out) >= 2
    assert len(slept) == 2

    # live_crypto_stream.stream with empty history and exchange.timeframes=None
    ex_empty = FakeExchange(None, [[], []])
    out_empty = list(lcs_mod.stream(ex_empty, "BTC/USD", "15m", {"ema": registry.create("ema", length=2)}, history=1, polls=2, sleep=lambda s: None))
    assert out_empty == []

    # indicator_strategy.CustomIndicatorStrategy branches
    cs = _make_stub(ind_strat_mod.CustomIndicatorStrategy)
    cs.initialize()
    cs.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2))
    cs.get_last_price = MagicMock(return_value=100.0)
    cs.get_cash = MagicMock(return_value=50.0)  # quantity == 0 branch
    cs.get_position = MagicMock(return_value=None)

    # Warming up
    cs.indicators = SimpleNamespace(get=MagicMock(return_value={"mid": None, "ratio": None}))
    cs.on_trading_iteration()
    cs.submit_order.assert_not_called()

    # First valid bar sets previous_mid (rising=False)
    cs.indicators = SimpleNamespace(get=MagicMock(side_effect=[{"mid": 100.0}, {"ratio": 60.0}]))
    cs.on_trading_iteration()
    cs.submit_order.assert_not_called()

    # Second bar: rising & ratio > 50, but cash too small -> quantity == 0
    cs.indicators = SimpleNamespace(get=MagicMock(side_effect=[{"mid": 105.0}, {"ratio": 65.0}]))
    cs.on_trading_iteration()
    cs.submit_order.assert_not_called()

    # Third bar: rising & ratio > 50, sufficient cash -> buy
    cs.get_cash = MagicMock(return_value=500.0)
    cs.indicators = SimpleNamespace(get=MagicMock(side_effect=[{"mid": 110.0}, {"ratio": 70.0}]))
    cs.on_trading_iteration()
    assert cs.submit_order.call_count == 1

    # Fourth bar: ratio < 50 & position held -> sell
    cs.get_position = MagicMock(return_value=SimpleNamespace(quantity=5))
    cs.indicators = SimpleNamespace(get=MagicMock(side_effect=[{"mid": 108.0}, {"ratio": 40.0}]))
    cs.on_trading_iteration()
    assert cs.submit_order.call_count == 2

    # Fifth bar: ratio < 50 & position None -> nothing
    cs.get_position = MagicMock(return_value=None)
    cs.indicators = SimpleNamespace(get=MagicMock(side_effect=[{"mid": 107.0}, {"ratio": 40.0}]))
    cs.on_trading_iteration()
    assert cs.submit_order.call_count == 2

    # funding_rate.py: error code, empty page break, pagination cursor, blank rate skipped, bar.time=None, refresh
    class FakeResp:
        def __init__(self, payload):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    err_session = SimpleNamespace(get=MagicMock(return_value=FakeResp({"code": "50000", "msg": "bad req"})))
    with pytest.raises(RuntimeError, match="OKX funding history error"):
        fr_mod.fetch_okx_funding_history("BTC-USDT-SWAP", pages=1, session=err_session)

    paged_session = SimpleNamespace(
        get=MagicMock(
            side_effect=[
                FakeResp(
                    {
                        "code": "0",
                        "data": [
                            {"fundingTime": "2000", "realizedRate": "0.0001"},
                            {"fundingTime": "1000", "realizedRate": "", "fundingRate": None},
                        ],
                    }
                ),
                FakeResp({"code": "0", "data": []}),
            ]
        )
    )
    rows = fr_mod.fetch_okx_funding_history("BTC-USDT-SWAP", pages=3, session=paged_session)
    assert rows == [(2000, 0.0001)]
    assert paged_session.get.call_count == 2

    fr_ind = fr_mod.FundingRate(inst_id="BTC-USDT-SWAP", pages=1)
    fr_ind.loader = MagicMock(return_value=[(1_700_000_000_000, 0.0002)])
    assert fr_ind.step({}, SimpleNamespace(time=None)) == {"rate_pct": None}
    ts1 = pd.Timestamp("2023-11-14T22:13:20Z")
    assert fr_ind.step({}, SimpleNamespace(time=ts1))["rate_pct"] == pytest.approx(0.02)
    # Trigger refresh branch when stale
    fr_ind._fetched_at = 0.0
    fr_ind.refresh_seconds = 0
    ts2 = ts1 + pd.Timedelta(hours=12)
    fr_ind.step({}, SimpleNamespace(time=ts2))
    assert fr_ind.loader.call_count == 2

    # funding_rate_demo.py with mocked indicator returning both None and float
    class DummyFR:
        def __init__(self, inst_id):
            self.inst_id = inst_id

        def compute(self, bars):
            return {"rate_pct": [None if i % 2 == 0 else 0.01 for i in range(len(bars))]}

    res_rates = fr_demo.main("BTC-USDT-SWAP", hours=6, indicator_cls=DummyFR)
    assert len(res_rates) == 6

    # volume_weighted_trend.py: None volume & zero volume/sma
    vwt = vwt_mod.VolumeWeightedTrend(length=2)
    st = vwt.init_state()
    assert vwt.step(st, SimpleNamespace(close=10.0, volume=None)) == {"trend": None}
    assert vwt.step(st, SimpleNamespace(close=10.0, volume=0.0)) == {"trend": None}
    assert vwt.step(st, SimpleNamespace(close=10.0, volume=0.0)) == {"trend": None}

    # quickstart.py import + __main__
    import lumibot.example_indicators.quickstart as _qs  # noqa: F401
    runpy.run_module("lumibot.example_indicators.quickstart", run_name="__main__")

    # ml_direction.py: strictly monotonic closes -> y.mean() == 1.0 -> skips fit -> model stays None
    ml = ml_mod.MLDirection(lookback=2, train_window=20, retrain_every=5)
    idx = pd.date_range("2025-01-01", periods=30, freq="1D", tz="UTC")
    closes = [100.0 + i for i in range(30)]
    df_mono = pd.DataFrame({"open": closes, "high": closes, "low": closes, "close": closes, "volume": 100.0}, index=idx)
    res_ml = ml.compute(df_mono)
    assert all(v is None for v in res_ml["prob_up"])
