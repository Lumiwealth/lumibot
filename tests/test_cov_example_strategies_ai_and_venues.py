"""Offline unit tests covering AI, agent, crypto, futures, and prediction-market example strategies."""

from __future__ import annotations

import datetime as dt
import importlib
import inspect
import os
import runpy
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from lumibot.entities import Asset, Order
from lumibot.strategies._strategy import Vars
from lumibot.strategies.strategy import Strategy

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
    strat._name = cls.__name__
    strat.logger = MagicMock()
    strat.log_message = MagicMock()
    strat.set_market = MagicMock()
    strat.submit_order = MagicMock(side_effect=lambda o, **kw: o)
    strat.submit_orders = MagicMock(side_effect=lambda o, **kw: o)
    strat.close_position = MagicMock()
    strat.add_line = MagicMock()
    strat.add_marker = MagicMock()
    strat.create_order = MagicMock(
        side_effect=lambda asset, quantity, side, **kw: SimpleNamespace(
            asset=asset,
            quantity=quantity,
            side=side,
            identifier=kw.get("identifier", "ord-1"),
            status="submitted",
            kwargs=kw,
        )
    )
    strat._first_iteration = True
    strat._is_backtesting = False
    strat.broker = SimpleNamespace(quote_assets=set(), get_time_to_close=MagicMock(return_value=3600))
    strat._quote_asset = Asset("USD", Asset.AssetType.FOREX)
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 2, 12, 0, tzinfo=dt.timezone.utc))
    strat.get_cash = MagicMock(return_value=100_000.0)
    strat.get_portfolio_value = MagicMock(return_value=100_000.0)
    return strat


class _FakeAgents:
    """Offline stand-in for Strategy.agents supporting create, indexing, decide, and attention."""

    def __init__(self, decide_fn=None):
        self.created = {}
        self._decide_fn = decide_fn
        self.attention = SimpleNamespace(
            watch=MagicMock(),
            poll=MagicMock(),
            dispatch_team=MagicMock(),
            join=MagicMock(),
        )

    def create(self, *, name, **kwargs):
        agent = SimpleNamespace(
            name=name,
            kwargs=kwargs,
            run=MagicMock(return_value=SimpleNamespace(summary=f"{name}-summary")),
        )
        self.created[name] = agent
        return agent

    def __getitem__(self, name):
        if name not in self.created:
            self.create(name=name)
        return self.created[name]

    def decide(self, **kwargs):
        if self._decide_fn is not None:
            return self._decide_fn(**kwargs)
        return _FakeDecision()

    def run_together(self, tasks):
        return {name: self[name].run(task_prompt=prompt, context=ctx) for name, prompt, ctx in tasks}


class _FakeDecision:
    def __init__(self, choices=None, probs=None, scores=None, has_refusal=False):
        self._choices = choices or {}
        self._probs = probs or {}
        self._scores = scores or {}
        self.has_refusal = has_refusal

    def choice(self, name):
        return self._choices.get(name, "HOLD")

    def probability(self, name):
        return self._probs.get(name, 0.5)

    def score(self, name):
        return self._scores.get(name, 1.0)


def _bars(closes, include_hl=True):
    idx = pd.date_range("2025-01-01", periods=len(closes), freq="1D", tz="UTC")
    data = {"open": closes, "close": closes, "volume": [1000.0] * len(closes)}
    if include_hl:
        data["high"] = [c + 1.0 for c in closes]
        data["low"] = [c - 1.0 for c in closes]
    return SimpleNamespace(df=pd.DataFrame(data, index=idx))


# ---------------------------------------------------------------------------
# 1. crypto_important_functions.py
# ---------------------------------------------------------------------------


def test_crypto_important_functions(monkeypatch):
    import lumibot.example_strategies.crypto_important_functions as mod

    strat = _make_stub(mod.ImportantFunctions)
    strat.initialize()
    assert strat.sleeptime == "30S"

    class _FakeTA:
        def rsi(self, length=20):
            return pd.Series([55.0])

        def macd(self):
            return pd.Series([0.5])

        def ema(self, length=55):
            return pd.Series([50_000.0])

    class _FakeDF:
        def __init__(self):
            self.ta = _FakeTA()

        def __getitem__(self, key):
            return pd.Series([49_000.0, 51_000.0])

    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=_FakeDF()))
    strat.get_positions = MagicMock(
        return_value=[SimpleNamespace(asset=Asset("BTC", asset_type="crypto"), quantity=0.25)]
    )
    strat.get_position = MagicMock(return_value=None)
    strat.get_orders = MagicMock(return_value=[SimpleNamespace(identifier="o1")])
    strat.get_order = MagicMock(return_value=SimpleNamespace(identifier="o1"))
    strat.get_last_price = MagicMock(return_value=50_000.0)
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2, 10, 0))
    monkeypatch.setattr(mod.ImportantFunctions, "portfolio_value", property(lambda self: 100_000.0), raising=False)
    monkeypatch.setattr(mod.ImportantFunctions, "cash", property(lambda self: 80_000.0), raising=False)

    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 2

    # bars=None and dt.time() <= 9:30 and empty positions/orders
    strat.get_historical_prices = MagicMock(return_value=None)
    strat.get_positions = MagicMock(return_value=[])
    strat.get_orders = MagicMock(return_value=[])
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 1, 2, 8, 0))
    strat.on_trading_iteration()

    # __main__ raises because KRAKEN_CONFIG has placeholder YOUR_API_KEY
    with pytest.raises(Exception, match="Please fill in your API key"):
        runpy.run_module("lumibot.example_strategies.crypto_important_functions", run_name="__main__")


# ---------------------------------------------------------------------------
# 2. metamask_perpetual.py
# ---------------------------------------------------------------------------


def _mm_order(
    identifier,
    asset,
    quote,
    side="buy",
    qty="0.005",
    reduce_only=False,
    filled=True,
    canceled=False,
    fills=None,
    outcome=None,
    order_type=Order.OrderType.MARKET,
    tif="ioc",
):
    if outcome is None:
        outcome = {"reconciliation_required": False, "broker_state_certainty": "confirmed_submitted"}
    if fills is None:
        fills = [SimpleNamespace(quantity=Decimal(qty))] if filled else []
    return SimpleNamespace(
        identifier=identifier,
        asset=asset,
        quote=quote,
        side=side,
        quantity=Decimal(qty),
        reduce_only=reduce_only,
        order_type=order_type,
        time_in_force=tif,
        submission_outcome=outcome,
        transactions=fills,
        is_filled=lambda: filled,
        is_canceled=lambda: canceled,
    )


def test_metamask_perpetual_all_branches_and_main(monkeypatch):
    import lumibot.brokers as brokers_mod
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.metamask_perpetual as mod
    import lumibot.traders as traders_mod

    usdc = Asset("USDC", asset_type="crypto")

    # initialize validation errors
    bad_q = _make_stub(mod.MetaMaskPerpetualRoundTrip)
    bad_q.quote_asset = Asset("USD", asset_type="forex")
    with pytest.raises(ValueError, match="USDC"):
        bad_q.initialize()

    bad_qty = _make_stub(mod.MetaMaskPerpetualRoundTrip, {"quantity": "0"})
    bad_qty.quote_asset = usdc
    with pytest.raises(ValueError, match="positive"):
        bad_qty.initialize()

    strat = _make_stub(mod.MetaMaskPerpetualRoundTrip)
    strat.quote_asset = usdc
    strat.initialize()
    eth = strat.asset

    # Helper errors: _filled_quantity & _validate_round_trip_order
    overfilled = _mm_order("e", eth, usdc, fills=[SimpleNamespace(quantity=Decimal("0.01"))])
    with pytest.raises(RuntimeError, match="conflicts"):
        strat._filled_quantity(overfilled)
    missing_hist = _mm_order("e", eth, usdc, filled=True, fills=[])
    with pytest.raises(RuntimeError, match="missing its complete execution history"):
        strat._filled_quantity(missing_hist)
    wrong_side = _mm_order("e", eth, usdc, side="sell")
    with pytest.raises(RuntimeError, match="conflicts"):
        strat._validate_round_trip_order(wrong_side, "buy", False)

    # Duplicate order IDs
    dup = _mm_order("dup", eth, usdc)
    strat.get_orders = MagicMock(return_value=[dup, dup])
    with pytest.raises(RuntimeError, match="duplicate"):
        strat.on_trading_iteration()

    # Pending order not yet settled -> early return
    strat.vars.pending_id = "pending-1"
    strat.get_orders = MagicMock(return_value=[])
    strat.on_trading_iteration()
    strat.vars.pending_id = None

    # entry is None: entry_requested already True -> early return
    strat.vars.entry_requested = True
    strat.get_orders = MagicMock(return_value=[])
    strat.on_trading_iteration()
    strat.vars.entry_requested = False

    # entry is None: existing unsettled order -> error
    unsettled = _mm_order("other", eth, usdc, filled=False, canceled=False)
    strat.get_orders = MagicMock(return_value=[unsettled])
    with pytest.raises(RuntimeError, match="Resolve existing orders"):
        strat.on_trading_iteration()

    # entry is None: non-flat wallet -> error
    strat.get_orders = MagicMock(return_value=[])
    strat.get_positions = MagicMock(return_value=[SimpleNamespace(asset=eth, quantity=Decimal("0.01"))])
    with pytest.raises(RuntimeError, match="flat dedicated wallet"):
        strat.on_trading_iteration()

    # entry is None: missing price/cash -> error
    strat.get_positions = MagicMock(return_value=[])
    strat.get_last_price = MagicMock(return_value=None)
    strat.get_cash = MagicMock(return_value=100.0)
    with pytest.raises(RuntimeError, match="Fresh market price"):
        strat.on_trading_iteration()

    # entry is None: insufficient cash -> error
    strat.get_last_price = MagicMock(return_value=3000.0)
    strat.get_cash = MagicMock(return_value=1.0)
    with pytest.raises(RuntimeError, match="collateral"):
        strat.on_trading_iteration()

    # entry is None: happy entry submission
    strat.get_cash = MagicMock(return_value=1000.0)
    strat.on_trading_iteration()
    assert strat.vars.entry_requested is True
    assert strat.vars.pending_id == strat.entry_id
    strat.vars.pending_id = None

    # entry exists: quantity mismatch
    bad_entry_qty = _mm_order(strat.entry_id, eth, usdc, qty="0.009")
    strat.get_orders = MagicMock(return_value=[bad_entry_qty])
    with pytest.raises(RuntimeError, match="Existing entry conflicts"):
        strat.on_trading_iteration()

    # entry exists: not settled -> early return
    unsettled_entry = _mm_order(strat.entry_id, eth, usdc, filled=False)
    strat.get_orders = MagicMock(return_value=[unsettled_entry])
    strat.on_trading_iteration()

    # entry exists: unrelated active order -> error
    good_entry = _mm_order(strat.entry_id, eth, usdc)
    strat.get_orders = MagicMock(return_value=[good_entry, unsettled])
    with pytest.raises(RuntimeError, match="unrelated active orders"):
        strat.on_trading_iteration()

    # entry exists: malformed exit id -> error
    bad_exit_id = _mm_order(f"{strat.exit_prefix}abc", eth, usdc, side="sell", reduce_only=True)
    strat.get_orders = MagicMock(return_value=[good_entry, bad_exit_id])
    with pytest.raises(RuntimeError, match="malformed"):
        strat.on_trading_iteration()

    # entry exists: non-sequential exit id -> error
    gap_exit = _mm_order(f"{strat.exit_prefix}2", eth, usdc, side="sell", reduce_only=True)
    strat.get_orders = MagicMock(return_value=[good_entry, gap_exit])
    with pytest.raises(RuntimeError, match="missing or conflicting"):
        strat.on_trading_iteration()

    # entry exists: exit exceeds remaining -> error
    big_exit = _mm_order(f"{strat.exit_prefix}1", eth, usdc, side="sell", qty="0.01", reduce_only=True)
    strat.get_orders = MagicMock(return_value=[good_entry, big_exit])
    with pytest.raises(RuntimeError, match="exceeds"):
        strat.on_trading_iteration()

    # entry exists: unsettled exit -> early return
    unsettled_exit = _mm_order(f"{strat.exit_prefix}1", eth, usdc, side="sell", reduce_only=True, filled=False)
    strat.get_orders = MagicMock(return_value=[good_entry, unsettled_exit])
    strat.on_trading_iteration()

    # entry exists: zero-fill canceled exit -> error
    zero_exit = _mm_order(
        f"{strat.exit_prefix}1", eth, usdc, side="sell", reduce_only=True, filled=False, canceled=True, fills=[]
    )
    strat.get_orders = MagicMock(return_value=[good_entry, zero_exit])
    with pytest.raises(RuntimeError, match="Exit did not execute"):
        strat.on_trading_iteration()

    # entry exists: unrelated open position -> error
    strat.get_orders = MagicMock(return_value=[good_entry])
    strat.get_positions = MagicMock(
        return_value=[SimpleNamespace(asset=Asset("BTC", asset_type="crypto_future"), quantity=Decimal("1"))]
    )
    with pytest.raises(RuntimeError, match="unrelated position"):
        strat.on_trading_iteration()

    # entry exists: residual mismatch -> error
    strat.get_positions = MagicMock(return_value=[])
    strat.get_position = MagicMock(return_value=SimpleNamespace(quantity=Decimal("0.001")))
    with pytest.raises(RuntimeError, match="exact residual fills"):
        strat.on_trading_iteration()

    # entry exists: submit closing order for remaining
    strat.get_position = MagicMock(return_value=SimpleNamespace(quantity=Decimal("0.005")))
    strat.on_trading_iteration()
    assert strat.vars.pending_id == f"{strat.exit_prefix}1"
    strat.vars.pending_id = None

    # entry + full exit settled -> completion (None cash error first, then success, then repeat)
    full_exit = _mm_order(f"{strat.exit_prefix}1", eth, usdc, side="sell", reduce_only=True)
    strat.get_orders = MagicMock(return_value=[good_entry, full_exit])
    strat.get_position = MagicMock(return_value=None)
    strat.get_cash = MagicMock(return_value=None)
    with pytest.raises(RuntimeError, match="Fresh cash"):
        strat.on_trading_iteration()

    strat.get_cash = MagicMock(return_value=995.0)
    strat.on_trading_iteration()
    assert strat.vars.completed is True
    assert strat.vars.result == "completed"
    # Second completion hits previously_completed=True
    strat.on_trading_iteration()

    # Callback hooks
    ord_obj = SimpleNamespace(identifier="x")
    strat.on_partially_filled_order(None, ord_obj, 3000.0, 0.002, 1)
    strat.on_filled_order(None, ord_obj, 3000.0, 0.005, 1)
    strat.on_canceled_order(ord_obj)

    # main() guards and happy path
    monkeypatch.delenv("TRADING_BROKER", raising=False)
    with pytest.raises(ValueError, match="TRADING_BROKER=metamask"):
        mod.main()

    monkeypatch.setenv("TRADING_BROKER", "metamask")
    monkeypatch.setenv("METAMASK_NETWORK", "testnet")
    monkeypatch.setenv("METAMASK_MODE", "perp")

    class FakeMetaMask:
        def __init__(self, open_orders=None, size_decimals=3):
            self.closed = False
            self.client = SimpleNamespace(
                verify=lambda: {"wallet": "0xabc"},
                venue=SimpleNamespace(
                    info=lambda payload: open_orders or [],
                    market=lambda sym: SimpleNamespace(size_decimals=size_decimals),
                ),
            )

        def close(self):
            self.closed = True

    monkeypatch.setattr(brokers_mod, "MetaMask", FakeMetaMask)

    # Not MetaMask
    monkeypatch.setattr(creds_mod, "get_default_broker", lambda: object())
    with pytest.raises(ValueError, match="not MetaMask"):
        mod.main()

    fake_trader = SimpleNamespace(add_strategy=MagicMock(), run_all=MagicMock(), stop_all=MagicMock())
    monkeypatch.setattr(traders_mod, "Trader", lambda: fake_trader)
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: setattr(self, "_executor", SimpleNamespace(is_alive=lambda: True, join=MagicMock())))

    # Open orders on venue
    mm_open = FakeMetaMask(open_orders=[{"id": 1}])
    monkeypatch.setattr(creds_mod, "get_default_broker", lambda: mm_open)
    with pytest.raises(RuntimeError, match="open orders"):
        mod.main()
    assert mm_open.closed

    # Bad lot precision
    mm_prec = FakeMetaMask(open_orders=[], size_decimals=1)
    monkeypatch.setattr(creds_mod, "get_default_broker", lambda: mm_prec)
    with pytest.raises(ValueError, match="lot precision"):
        mod.main()
    assert mm_prec.closed

    # Happy path via __main__
    mm_ok = FakeMetaMask(open_orders=[], size_decimals=3)
    monkeypatch.setattr(creds_mod, "get_default_broker", lambda: mm_ok)
    runpy.run_module("lumibot.example_strategies.metamask_perpetual", run_name="__main__")
    assert mm_ok.closed
    fake_trader.run_all.assert_called_once()


# ---------------------------------------------------------------------------
# 3. ccxt_backtesting_example.py & bitunix_futures_example.py
# ---------------------------------------------------------------------------


def test_ccxt_backtesting_example(monkeypatch):
    import lumibot.example_strategies.ccxt_backtesting_example as mod

    strat = _make_stub(mod.CcxtBacktestingExampleStrategy)
    with pytest.raises(ValueError, match="valid asset pair"):
        strat.initialize(asset=None)

    pair = (Asset("ETH", asset_type="crypto"), Asset("USDT", asset_type="crypto"))
    strat.initialize(asset=pair, cash_at_risk=0.25, window=5)
    assert strat.symbol == "ETH/USDT"

    # _position_sizing with None price
    strat.get_last_price = MagicMock(return_value=None)
    assert strat._position_sizing()[2] == 0.0

    # _position_sizing with real price + BUY, neutral, SELL
    strat.get_cash = MagicMock(return_value=10_000.0)
    strat.get_last_price = MagicMock(return_value=100.0)
    idx = pd.date_range("2025-01-01", periods=6, freq="1D")
    strat.get_datetime = MagicMock(return_value=idx[-1] + pd.Timedelta(days=1))

    # Drop sharply so prev_bbp < -0.13
    df_buy = pd.DataFrame({"close": [100.0, 100.0, 100.0, 100.0, 100.0, 10.0]}, index=idx)
    strat.get_historical_prices = MagicMock(return_value=SimpleNamespace(df=df_buy))
    # Patch _get_bbands return for deterministic extreme prev_bbp
    real_bbands = strat._get_bbands(df_buy)
    assert "bbp" in real_bbands.columns

    monkeypatch.setattr(
        strat, "_get_bbands", lambda df: pd.DataFrame({"bbp": [-0.5]}, index=[idx[-1]])
    )
    strat.on_trading_iteration()
    assert strat.last_trade == Order.OrderSide.BUY
    assert strat.order_quantity == 25.0

    # Neutral -> no trade
    monkeypatch.setattr(
        strat, "_get_bbands", lambda df: pd.DataFrame({"bbp": [0.5]}, index=[idx[-1]])
    )
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 1

    # Spike -> SELL
    monkeypatch.setattr(
        strat, "_get_bbands", lambda df: pd.DataFrame({"bbp": [1.5]}, index=[idx[-1]])
    )
    strat.on_trading_iteration()
    assert strat.last_trade == Order.OrderSide.SELL
    assert strat.order_quantity == 0.0

    # __main__ (restore shared CcxtBacktesting.MIN_TIMESTEP mutated by the example module)
    from lumibot.backtesting import CcxtBacktesting

    monkeypatch.setattr(CcxtBacktesting, "MIN_TIMESTEP", CcxtBacktesting.MIN_TIMESTEP)
    monkeypatch.setattr(Strategy, "run_backtest", classmethod(lambda cls, *a, **kw: ({}, SimpleNamespace())))
    runpy.run_module("lumibot.example_strategies.ccxt_backtesting_example", run_name="__main__")


def test_bitunix_futures_example(monkeypatch):
    import lumibot.brokers as brokers_mod
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.bitunix_futures_example as mod

    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    strat = _make_stub(mod.BitunixFuturesExample)
    strat.initialize()

    # iter 1: success
    strat.on_trading_iteration()
    strat.submit_order.assert_called_once()

    # iter 1 again: submit_order returns None
    strat.iter = 0
    strat.submit_order = MagicMock(return_value=None)
    strat.on_trading_iteration()

    # iter 1 again: submit_order raises
    strat.iter = 0
    strat.submit_order = MagicMock(side_effect=RuntimeError("boom"))
    strat.on_trading_iteration()

    # iter 2: close success
    strat.iter = 1
    strat.on_trading_iteration()
    assert strat.close_position.call_count == 2

    # iter 2: close raises
    strat.iter = 1
    strat.close_position = MagicMock(side_effect=RuntimeError("close fail"))
    strat.on_trading_iteration()

    # iter 3: demo complete
    strat.on_trading_iteration()

    # __main__ all 3 branches
    mod_name = "lumibot.example_strategies.bitunix_futures_example"
    monkeypatch.setattr(creds_mod, "BITUNIX_CONFIG", {})
    runpy.run_module(mod_name, run_name="__main__")

    monkeypatch.setattr(creds_mod, "BITUNIX_CONFIG", {"API_KEY": "k", "API_SECRET": "s", "TRADING_MODE": "SPOT"})
    runpy.run_module(mod_name, run_name="__main__")

    monkeypatch.setattr(creds_mod, "BITUNIX_CONFIG", {"API_KEY": "k", "API_SECRET": "s", "TRADING_MODE": "FUTURES"})
    monkeypatch.setattr(brokers_mod, "Bitunix", lambda cfg: SimpleNamespace())
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    runpy.run_module(mod_name, run_name="__main__")


# ---------------------------------------------------------------------------
# 4. kalshi_favorite_backtest.py, kalshi_account_check.py, polymarket_prediction_contract.py
# ---------------------------------------------------------------------------


def test_kalshi_favorite_backtest_and_account_check(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.data_sources as ds_mod
    import lumibot.example_strategies.kalshi_account_check as acc_mod
    import lumibot.example_strategies.kalshi_favorite_backtest as fav_mod
    import lumibot.tools.kalshi_client as kc_mod

    strat = _make_stub(
        fav_mod.KalshiFavoriteStrategy,
        parameters={"tickers": ["ALREADY", "SKIP_PRICE", "LOW_CASH", "BUY_YES"], "dollars_per_market": 10},
    )
    strat.initialize()
    strat.vars.entries["ALREADY"] = {"side": "yes", "price": 0.85, "quantity": 11}

    def fake_quote(contract):
        if contract.symbol == "SKIP_PRICE":
            return SimpleNamespace(ask=None if contract.outcome == "yes" else 0.50)
        if contract.symbol == "LOW_CASH":
            return SimpleNamespace(ask=0.90)
        return SimpleNamespace(ask=0.50 if contract.outcome == "yes" else 0.85)

    strat.get_quote = MagicMock(side_effect=fake_quote)
    cash_vals = iter([0.5, 0.5, 100.0])
    strat.get_cash = MagicMock(side_effect=lambda: next(cash_vals, 100.0))
    strat.on_trading_iteration()
    assert "BUY_YES" in strat.vars.entries
    assert strat.vars.entries["BUY_YES"]["side"] == "no"

    # settled_markets pagination & filtering
    pages = [
        {
            "markets": [
                {"ticker": "M2", "close_time": "2026-08-02T00:00:00Z", "result": "yes"},
                {"ticker": "OUT", "close_time": "2025-01-01T00:00:00Z", "result": "yes"},
                {"ticker": "VOID", "close_time": "2026-08-03T00:00:00Z", "result": "void"},
            ],
            "cursor": "c1",
        },
        {
            "markets": [{"ticker": "M1", "close_time": "2026-08-01T00:00:00Z", "result": "no"}],
            "cursor": None,
        },
        {"markets": [], "cursor": None},
    ]
    fake_client = SimpleNamespace(request=MagicMock(side_effect=pages))
    found = fav_mod.settled_markets(
        fake_client,
        "KXHIGHNY",
        dt.datetime(2026, 7, 1, tzinfo=dt.timezone.utc),
        dt.datetime(2026, 10, 1, tzinfo=dt.timezone.utc),
        10,
    )
    assert [m["ticker"] for m in found] == ["M1", "M2"]

    # __main__ of kalshi_favorite_backtest
    class DummyKalshiClient:
        PRODUCTION_URL = "https://kalshi.test"

        def __init__(self, cfg):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def request(self, method, path, params=None, authenticated=False):
            if path == "/historical/markets":
                return {
                    "markets": [{"ticker": "M1", "close_time": "2026-08-01T00:00:00Z", "result": "yes"}],
                    "cursor": None,
                }
            return {"markets": [], "cursor": None}

    monkeypatch.setattr(kc_mod, "KalshiClient", DummyKalshiClient)
    monkeypatch.setattr(ds_mod, "KalshiData", lambda client=None: SimpleNamespace())
    fake_run_strat = SimpleNamespace(
        vars=SimpleNamespace(entries={"M1": {"side": "yes", "price": 0.85, "quantity": 10}}),
        get_portfolio_value=lambda: 1001.5,
    )
    monkeypatch.setattr(Strategy, "run_backtest", classmethod(lambda cls, *a, **kw: ({}, fake_run_strat)))
    runpy.run_module("lumibot.example_strategies.kalshi_favorite_backtest", run_name="__main__")

    # kalshi_account_check
    ac = _make_stub(acc_mod.KalshiAccountCheck)
    ac.on_trading_iteration()

    monkeypatch.setattr(creds_mod, "BROKER", None)
    with pytest.raises(SystemExit, match="TRADING_BROKER=kalshi"):
        acc_mod.main()

    monkeypatch.setattr(creds_mod, "BROKER", SimpleNamespace(name="Alpaca"))
    with pytest.raises(SystemExit, match="TRADING_BROKER=kalshi"):
        acc_mod.main()

    kalshi_broker = SimpleNamespace(name="Kalshi", balance_updated_ts=12345, close=MagicMock())
    monkeypatch.setattr(creds_mod, "BROKER", kalshi_broker)
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "update_broker_balances", lambda self: False)
    with pytest.raises(SystemExit, match="account read failed"):
        acc_mod.main()
    assert kalshi_broker.close.call_count == 1

    monkeypatch.setattr(Strategy, "update_broker_balances", lambda self: True)
    monkeypatch.setattr(Strategy, "get_cash", lambda self: 500.0)
    monkeypatch.setattr(Strategy, "get_portfolio_value", lambda self: 650.0)
    runpy.run_module("lumibot.example_strategies.kalshi_account_check", run_name="__main__")
    assert kalshi_broker.close.call_count == 2


def test_polymarket_prediction_contract(monkeypatch):
    import lumibot.brokers as brokers_mod
    import lumibot.example_strategies.polymarket_prediction_contract as mod
    import lumibot.traders as traders_mod

    monkeypatch.delenv("POLYMARKET_TEST_TOKEN_ID", raising=False)
    strat = _make_stub(mod.PolymarketPredictionContractStrategy)
    with pytest.raises(ValueError, match="POLYMARKET_TEST_TOKEN_ID"):
        strat.initialize()

    strat.initialize(parameters={"token_id": "tok-123", "backtest_trade": "true", "live_trade": "true"})
    strat.get_quote = MagicMock(return_value=SimpleNamespace(bid=0.45, ask=0.55, mid_price=0.50))

    # Backtest trade path
    strat._is_backtesting = True
    strat._first_iteration = True
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 1

    # Live trade disabled / not first iteration -> early return
    strat._is_backtesting = False
    strat._first_iteration = False
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 1

    # Live trade enabled + first_iteration
    strat._first_iteration = True
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 2

    # __main__ missing token_id -> SystemExit
    mod_name = "lumibot.example_strategies.polymarket_prediction_contract"
    with pytest.raises(SystemExit):
        runpy.run_module(mod_name, run_name="__main__")

    # __main__ backtest path (example mutates BACKTESTING_DATA_SOURCE directly)
    monkeypatch.setenv("BACKTESTING_DATA_SOURCE", "none")
    monkeypatch.setenv("POLYMARKET_TEST_TOKEN_ID", "tok-123")
    monkeypatch.setenv("IS_BACKTESTING", "1")
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    runpy.run_module(mod_name, run_name="__main__")
    monkeypatch.setenv("BACKTESTING_DATA_SOURCE", "none")

    # __main__ live path
    monkeypatch.setenv("IS_BACKTESTING", "0")
    monkeypatch.setenv("POLYMARKET_LIVE_TRADING_ENABLED", "true")
    monkeypatch.setenv("POLYMARKET_EXAMPLE_LIVE_TRADE", "yes")
    monkeypatch.setattr(brokers_mod, "Polymarket", lambda: SimpleNamespace())
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    fake_trader = SimpleNamespace(add_strategy=MagicMock(), run_all=MagicMock())
    monkeypatch.setattr(traders_mod, "Trader", lambda: fake_trader)
    runpy.run_module(mod_name, run_name="__main__")
    fake_trader.run_all.assert_called_once()


# ---------------------------------------------------------------------------
# 5. All 7 ai_fast_decision_* bots
# ---------------------------------------------------------------------------


def test_ai_fast_decision_options_credit_spread_bot(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_fast_decision_options_credit_spread_bot as mod

    strat = _make_stub(mod.FastDecisionOptionsCreditSpreadBot)
    strat.initialize()
    strat._chart_lines_list = []
    strat._chart_markers_list = []

    # Open spread management: hold, then close on DTE <= 14
    today = dt.date(2025, 6, 2)
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 2, 12, 0))
    leg1 = SimpleNamespace(asset=Asset("SPY"), quantity=1, side="sell")
    leg2 = SimpleNamespace(asset=Asset("SPY"), quantity=1, side="buy")
    strat._open_spread = {"expiry": dt.date(2025, 7, 15), "orders": [leg1, leg2], "initial_credit": 1.0}
    strat.options_helper = MagicMock()
    strat.options_helper.check_spread_profit.return_value = 0.10
    strat.on_trading_iteration()  # hold open spread
    assert strat._open_spread is not None

    strat.options_helper.check_spread_profit.return_value = 0.60  # hit TP
    strat.on_trading_iteration()
    assert strat._open_spread is None

    # Short bars -> return
    strat.get_historical_prices = MagicMock(return_value=None)
    strat.on_trading_iteration()

    # Pre-filter fail (price below sma20 * 0.98)
    strat.get_historical_prices = MagicMock(return_value=_bars([100.0] * 24 + [90.0]))
    strat.on_trading_iteration()

    # Valid bars, missing chains -> return
    up_bars = _bars([100.0 + i * 0.1 for i in range(25)])
    strat.get_historical_prices = MagicMock(return_value=up_bars)
    strat.get_chains = MagicMock(return_value=None)
    strat.on_trading_iteration()

    # Chains present, expiry None -> return
    strat.get_chains = MagicMock(return_value={"Chains": {"PUT": {"2025-07-04": [95.0, 100.0]}}})
    strat.options_helper.get_expiration_on_or_after_date.return_value = None
    strat.on_trading_iteration()

    # Expiry present, short_strike None -> return
    strat.options_helper.get_expiration_on_or_after_date.return_value = dt.date(2025, 7, 4)
    strat.options_helper.find_strike_for_delta.return_value = None
    strat.on_trading_iteration()

    # Strike present, est_credit <= 0 -> return
    strat.options_helper.find_strike_for_delta.return_value = 95.0
    strat.options_helper.build_put_vertical_spread_orders.return_value = [leg1, leg2]
    strat.options_helper.calculate_multileg_limit_price.return_value = 0.0
    strat.on_trading_iteration()

    # Refusal -> return
    strat.options_helper.calculate_multileg_limit_price.return_value = 1.25
    strat.agents = _FakeAgents(decide_fn=lambda **kw: _FakeDecision(has_refusal=True))
    strat.on_trading_iteration()

    # SKIP -> no execute
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "SKIP"}, {"trend_safe": 0.9}, {"setup_quality": 1.5})
    )
    strat.on_trading_iteration()

    # SELL_SPREAD execute False then True
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "SELL_SPREAD"}, {"trend_safe": 0.85}, {"setup_quality": 1.5})
    )
    strat.options_helper.execute_orders.return_value = False
    strat.on_trading_iteration()
    assert strat._open_spread is None

    strat.options_helper.execute_orders.return_value = True
    strat.on_trading_iteration()
    assert strat._open_spread is not None

    # __main__ both branches
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for is_bt in (True, False):
        monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
        runpy.run_module("lumibot.example_strategies.ai_fast_decision_options_credit_spread_bot", run_name="__main__")


def test_ai_fast_decision_stock_momentum_bot(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_fast_decision_stock_momentum_bot as mod

    strat = _make_stub(mod.FastDecisionStockMomentumBot)
    strat.initialize()
    strat._chart_lines_list = []
    strat._chart_markers_list = []
    monkeypatch.setattr(mod.FastDecisionStockMomentumBot, "cash", property(lambda self: 10_000.0), raising=False)

    # _compute_rsi edge cases: zero loss with gain > 0 and gain == 0
    assert strat._compute_rsi(pd.Series([100.0 + i for i in range(20)]), 14) == 100.0
    assert strat._compute_rsi(pd.Series([100.0] * 20), 14) == 50.0

    # Short bars -> return
    strat.get_historical_prices = MagicMock(return_value=None)
    strat.on_trading_iteration()

    # Stop-loss & take-profit triggers
    strat.get_position = MagicMock(return_value=SimpleNamespace(quantity=10))
    strat._entry_price = 100.0
    strat.get_historical_prices = MagicMock(return_value=_bars([100.0] * 25 + [95.0]))
    strat.on_trading_iteration()
    assert strat._entry_price is None

    strat._entry_price = 100.0
    strat.get_historical_prices = MagicMock(return_value=_bars([100.0] * 25 + [110.0]))
    strat.on_trading_iteration()
    assert strat._entry_price is None

    # Breakout entry setup: build series with moderate RSI (~60) and breakout
    closes = [100.0, 99.0, 100.5, 99.5, 101.0, 100.0, 101.5, 100.5, 102.0, 101.0,
              102.5, 101.5, 103.0, 102.0, 103.5, 102.5, 104.0, 103.0, 104.5, 103.5,
              105.0, 104.0, 105.5, 104.5, 106.0, 107.0]
    strat.get_historical_prices = MagicMock(return_value=_bars(closes))
    strat.get_position = MagicMock(return_value=None)

    # Refusal
    strat._last_decide_bar = -999
    strat.agents = _FakeAgents(decide_fn=lambda **kw: _FakeDecision(has_refusal=True))
    strat.on_trading_iteration()

    # Cooldown skip
    strat.on_trading_iteration()

    # BUY with high score (size_factor=1.0)
    strat._last_decide_bar = -999
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "BUY"}, {"setup_valid": 0.9}, {"conviction": 1.5})
    )
    strat.on_trading_iteration()
    assert strat._entry_price == 107.0

    # BUY with moderate score (size_factor=0.5) and low cash -> qty == 0
    strat._last_decide_bar = -999
    strat._entry_price = None
    monkeypatch.setattr(mod.FastDecisionStockMomentumBot, "cash", property(lambda self: 10.0), raising=False)
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "BUY"}, {"setup_valid": 0.9}, {"conviction": 1.0})
    )
    strat.on_trading_iteration()

    # EXIT when held & last < ema9
    fade_closes = [100.0] * 25 + [98.0]
    strat.get_historical_prices = MagicMock(return_value=_bars(fade_closes))
    strat.get_position = MagicMock(return_value=SimpleNamespace(quantity=10))
    strat._entry_price = 99.0  # within stop/target band
    strat._last_decide_bar = -999
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "EXIT"}, {"setup_valid": 0.8}, {"conviction": 1.2})
    )
    strat.on_trading_iteration()
    assert strat._entry_price is None

    # __main__
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for is_bt in (True, False):
        monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
        runpy.run_module("lumibot.example_strategies.ai_fast_decision_stock_momentum_bot", run_name="__main__")


def test_ai_fast_decision_kalshi_prediction_market_bot(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_fast_decision_kalshi_prediction_market_bot as mod

    strat = _make_stub(mod.FastDecisionKalshiPredictionMarketBot, parameters={"max_markets": 2})
    strat.initialize()
    strat._chart_lines_list = []
    strat._chart_markers_list = []
    monkeypatch.setattr(mod.FastDecisionKalshiPredictionMarketBot, "cash", property(lambda self: 100.0), raising=False)

    # _active_tickers discovery via search_markets (hitting cap break)
    strat.data_source = SimpleNamespace(
        search_markets=MagicMock(return_value=[{"ticker": "T1"}, {"ticker": "T2"}]),
        get_market_metadata=MagicMock(return_value={"title": "Fed Cut", "rules_primary": "Clear", "close_time": "2026-01-01"}),
    )
    assert strat._active_tickers(strat.data_source) == ["T1", "T2"]

    # Configure explicit tickers to hit every branch
    strat.parameters["tickers"] = ["HELD", "BAD_ODDS", "COOL", "REFUSE", "SKIP", "YES_BUY", "NO_BUY", "MISMATCH"]
    strat.parameters["max_markets"] = 10
    strat._last_eval = {"COOL": {"bar": 1, "implied": 0.50}}
    strat._bar_index = 1

    strat.get_position = MagicMock(side_effect=lambda a: SimpleNamespace(quantity=1) if a.symbol == "HELD" else None)

    def fake_quote(a):
        if a.symbol == "BAD_ODDS":
            return SimpleNamespace(bid=None, ask=0.02, price=None)
        if a.symbol == "NO_BUY" and a.outcome == "no":
            return SimpleNamespace(bid=0.45, ask=0.48, price=None)
        return SimpleNamespace(bid=0.48, ask=0.52, price=0.50)

    strat.get_quote = MagicMock(side_effect=fake_quote)

    def decide_fn(**kw):
        t = kw["evidence"]["ticker"]
        if t == "REFUSE":
            return _FakeDecision(has_refusal=True)
        if t == "SKIP":
            return _FakeDecision({"action": "SKIP"}, {"yes_true_prob": 0.52}, {"resolution_clarity": 1.5})
        if t == "YES_BUY":
            return _FakeDecision({"action": "BUY_YES"}, {"yes_true_prob": 0.75}, {"resolution_clarity": 1.8})
        if t == "NO_BUY":
            return _FakeDecision({"action": "BUY_NO"}, {"yes_true_prob": 0.25}, {"resolution_clarity": 1.8})
        # MISMATCH: action=BUY_YES but negative edge -> else continue
        return _FakeDecision({"action": "BUY_YES"}, {"yes_true_prob": 0.20}, {"resolution_clarity": 1.8})

    strat.agents = _FakeAgents(decide_fn=decide_fn)
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 2

    # __main__
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for is_bt in (True, False):
        monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
        runpy.run_module("lumibot.example_strategies.ai_fast_decision_kalshi_prediction_market_bot", run_name="__main__")


def test_ai_fast_decision_crypto_futures_bot(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_fast_decision_crypto_futures_bot as mod

    monkeypatch.setattr(mod.FastDecisionCryptoFuturesBot, "cash", property(lambda self: 10_000.0), raising=False)

    for asset_type in ("crypto", "cont_future"):
        strat = _make_stub(mod.FastDecisionCryptoFuturesBot, parameters={"asset_type": asset_type})
        strat.initialize()
        strat._chart_lines_list = []
        strat._chart_markers_list = []

        # Short bars
        strat.get_historical_prices = MagicMock(return_value=None)
        strat.on_trading_iteration()

        # Entry setup bars (uptrend)
        up = _bars([100.0] * 15 + [101.0, 102.0, 103.0, 104.0, 106.0, 108.0])
        strat.get_historical_prices = MagicMock(return_value=up)
        strat.get_position = MagicMock(return_value=None)

        # Refusal
        strat._last_decide_bar = -999
        strat.agents = _FakeAgents(decide_fn=lambda **kw: _FakeDecision(has_refusal=True))
        strat.on_trading_iteration()

        # Cooldown skip
        strat.on_trading_iteration()

        # BUY
        strat._last_decide_bar = -999
        strat.agents = _FakeAgents(
            decide_fn=lambda **kw: _FakeDecision({"action": "BUY"}, {"high_conviction": 0.9})
        )
        strat.on_trading_iteration()

        # EXIT when held & down
        down = _bars([100.0] * 15 + [100.0, 99.0, 98.0, 97.0, 96.0, 90.0])
        strat.get_historical_prices = MagicMock(return_value=down)
        strat.get_position = MagicMock(return_value=SimpleNamespace(quantity=1.0))
        strat._last_decide_bar = -999
        strat.agents = _FakeAgents(
            decide_fn=lambda **kw: _FakeDecision({"action": "EXIT"}, {"high_conviction": 0.9})
        )
        strat.on_trading_iteration()
        assert strat.submit_order.call_count == 2

    # __main__
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for is_bt in (True, False):
        monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
        runpy.run_module("lumibot.example_strategies.ai_fast_decision_crypto_futures_bot", run_name="__main__")


def test_ai_fast_decision_news_catalyst_bot(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_fast_decision_news_catalyst_bot as mod

    strat = _make_stub(mod.FastDecisionNewsCatalystBot)
    strat.initialize()
    strat._chart_lines_list = []
    strat._chart_markers_list = []
    monkeypatch.setattr(mod.FastDecisionNewsCatalystBot, "cash", property(lambda self: 10_000.0), raising=False)

    now_dt = dt.datetime(2025, 6, 2, 12, 0, tzinfo=dt.timezone.utc)
    strat.get_datetime = MagicMock(return_value=now_dt)

    # _fetch_point_in_time_headlines: no keys -> []
    for k in ("ALPACA_NEWS_API_KEY", "ALPACA_API_KEY", "ALPACA_NEWS_API_SECRET", "ALPACA_API_SECRET"):
        monkeypatch.delenv(k, raising=False)
    assert strat._fetch_point_in_time_headlines("NVDA", now_dt) == []

    # HTTP error -> []
    monkeypatch.setenv("ALPACA_NEWS_API_KEY", "k")
    monkeypatch.setenv("ALPACA_NEWS_API_SECRET", "s")
    monkeypatch.setattr(mod.httpx, "get", MagicMock(return_value=SimpleNamespace(status_code=500)))
    assert strat._fetch_point_in_time_headlines("NVDA", now_dt) == []

    # Valid + future + invalid date articles
    payload = {
        "news": [
            {"id": "future", "created_at": "2025-06-03T00:00:00Z", "headline": "Future"},
            {"id": "bad", "created_at": "not-a-date", "headline": "Bad"},
            {"id": "ok1", "created_at": "2025-06-02T11:00:00Z", "headline": "Beat earnings", "summary": "Strong"},
        ]
    }
    monkeypatch.setattr(
        mod.httpx, "get", MagicMock(return_value=SimpleNamespace(status_code=200, json=lambda: payload))
    )
    arts = strat._fetch_point_in_time_headlines("NVDA", now_dt)
    assert [a["id"] for a in arts] == ["ok1"]

    # Short bars -> return
    strat.get_historical_prices = MagicMock(return_value=None)
    strat.on_trading_iteration()

    strat.get_historical_prices = MagicMock(return_value=_bars([100.0] * 15))
    strat.get_position = MagicMock(return_value=None)

    # Refusal
    strat._seen_news_ids = set()
    strat.agents = _FakeAgents(decide_fn=lambda **kw: _FakeDecision(has_refusal=True))
    strat.on_trading_iteration()

    # Duplicate news -> no fresh -> early return
    strat.on_trading_iteration()

    # BUY
    strat._seen_news_ids = set()
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "BUY"}, {"material_catalyst": 0.9}, {"catalyst_strength": 1.5})
    )
    strat.on_trading_iteration()

    # SHORT
    strat._seen_news_ids = set()
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "SHORT"}, {"material_catalyst": 0.9}, {"catalyst_strength": 1.5})
    )
    strat.on_trading_iteration()

    # EXIT long
    strat._seen_news_ids = set()
    strat.get_position = MagicMock(return_value=SimpleNamespace(quantity=10))
    strat.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "EXIT"}, {"material_catalyst": 0.9}, {"catalyst_strength": 1.5})
    )
    strat.on_trading_iteration()
    assert strat.submit_order.call_count == 3

    # __main__
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for is_bt in (True, False):
        monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
        runpy.run_module("lumibot.example_strategies.ai_fast_decision_news_catalyst_bot", run_name="__main__")


def test_ai_fast_decision_topstepx_and_hybrid_bots(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_fast_decision_hybrid_agent_gate_bot as hyb_mod
    import lumibot.example_strategies.ai_fast_decision_topstepx_futures_bot as top_mod

    # TopstepX
    top = _make_stub(top_mod.FastDecisionTopstepXFuturesBot)
    top.initialize()
    top._chart_lines_list = []
    top._chart_markers_list = []

    top.get_historical_prices = MagicMock(return_value=None)
    top.on_trading_iteration()

    # Long setup (without high/low columns to hit fallback branch too)
    up = _bars([100.0] * 15 + [101.0, 102.0, 103.0, 104.0, 106.0, 110.0], include_hl=False)
    top.get_historical_prices = MagicMock(return_value=up)
    top.get_position = MagicMock(return_value=None)

    top._last_decide_bar = -999
    top.agents = _FakeAgents(decide_fn=lambda **kw: _FakeDecision(has_refusal=True))
    top.on_trading_iteration()

    top.on_trading_iteration()  # cooldown

    top._last_decide_bar = -999
    top.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "BUY"}, {"high_conviction": 0.9}, {"trend_strength": 1.2})
    )
    top.on_trading_iteration()

    # Short setup
    down = _bars([110.0] * 15 + [109.0, 108.0, 107.0, 105.0, 103.0, 100.0], include_hl=True)
    top.get_historical_prices = MagicMock(return_value=down)
    top._last_decide_bar = -999
    top.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "SHORT"}, {"high_conviction": 0.9}, {"trend_strength": 1.2})
    )
    top.on_trading_iteration()

    # Exit long
    top.get_position = MagicMock(return_value=SimpleNamespace(quantity=1))
    top._last_decide_bar = -999
    top.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"action": "EXIT"}, {"high_conviction": 0.9}, {"trend_strength": 1.2})
    )
    top.on_trading_iteration()
    assert top.submit_order.call_count == 3

    # Hybrid gate bot
    hyb = _make_stub(hyb_mod.FastDecisionHybridAgentGateBot)
    hyb.agents = _FakeAgents()
    hyb.initialize()
    hyb._chart_lines_list = []
    hyb._chart_markers_list = []

    hyb.get_historical_prices = MagicMock(return_value=None)
    hyb.on_trading_iteration()

    # Quiet bar -> skip
    hyb.get_historical_prices = MagicMock(return_value=_bars([100.0] * 25))
    hyb.on_trading_iteration()

    # Active move bar
    hyb.get_historical_prices = MagicMock(return_value=_bars([100.0] * 20 + [100.0, 101.0, 102.0, 103.0, 105.0]))
    hyb.get_position = MagicMock(return_value=SimpleNamespace(quantity=5))

    # Refusal
    hyb.agents = _FakeAgents(decide_fn=lambda **kw: _FakeDecision(has_refusal=True))
    hyb.on_trading_iteration()

    # STAY_QUIET -> return
    hyb.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"route": "STAY_QUIET"}, {"regime_shift": 0.9}, {"urgency": 1.5})
    )
    hyb.on_trading_iteration()

    # ESCALATE_LONG -> wakes analyst & trader
    hyb.agents = _FakeAgents(
        decide_fn=lambda **kw: _FakeDecision({"route": "ESCALATE_LONG"}, {"regime_shift": 0.9}, {"urgency": 1.5})
    )
    hyb.on_trading_iteration()
    assert hyb.agents["analyst"].run.call_count == 1
    assert hyb.agents["trader"].run.call_count == 1

    # __main__ for both
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for mod_name in (
        "lumibot.example_strategies.ai_fast_decision_topstepx_futures_bot",
        "lumibot.example_strategies.ai_fast_decision_hybrid_agent_gate_bot",
    ):
        for is_bt in (True, False):
            monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
            runpy.run_module(mod_name, run_name="__main__")


# ---------------------------------------------------------------------------
# 6. ai_wheel/main.py, ai_weekly_investor_views_vidiq.py, and all remaining ai_* / agent_* strategies
# ---------------------------------------------------------------------------


def test_ai_wheel_and_weekly_vidiq(monkeypatch):
    import lumibot.credentials as creds_mod
    import lumibot.example_strategies.ai_weekly_investor_views_vidiq as vidiq_mod
    import lumibot.example_strategies.ai_wheel.main as wheel_mod

    # AIWheelStrategy
    w = _make_stub(wheel_mod.AIWheelStrategy)
    w.agents = _FakeAgents()
    w.broker = SimpleNamespace(get_time_to_close=MagicMock(return_value=3600))
    w.initialize()
    assert set(w.agents.created) == {"researcher", "trader"}
    w.before_starting_trading()
    assert w.vars.get("attention_started") is True
    w.before_starting_trading()  # second call skips watch registration
    w.before_market_closes()
    w.after_market_closes()
    w.on_strategy_end()
    w.on_abrupt_closing()
    assert w.agents.attention.join.call_count == 2

    # WeeklyInvestorViewsVidIQStrategy (with & without vidiq MCP)
    v_off = _make_stub(vidiq_mod.WeeklyInvestorViewsVidIQStrategy, parameters={"use_vidiq_mcp": False})
    v_off.agents = _FakeAgents()
    v_off.initialize()
    assert v_off.agents.created["researcher"].kwargs["mcp_servers"] == []

    v = _make_stub(vidiq_mod.WeeklyInvestorViewsVidIQStrategy, parameters={"use_vidiq_mcp": True})
    v.agents = _FakeAgents()
    v.initialize()
    assert len(v.agents.created["researcher"].kwargs["mcp_servers"]) == 1

    # First launch on Wednesday -> runs
    v.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 4, 12, 0))
    v.on_trading_iteration()
    assert v.agents["trader"].run.call_count == 1
    # Same week -> early return
    v.on_trading_iteration()
    assert v.agents["trader"].run.call_count == 1
    # Next week Tuesday (weekday=1 != 0) -> early return
    v.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 10, 12, 0))
    v.on_trading_iteration()
    assert v.agents["trader"].run.call_count == 1
    # Next week Monday (weekday=0) -> runs
    v.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 9, 12, 0))
    v.on_trading_iteration()
    assert v.agents["trader"].run.call_count == 2

    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    for mod_name in (
        "lumibot.example_strategies.ai_wheel.main",
        "lumibot.example_strategies.ai_weekly_investor_views_vidiq",
    ):
        for is_bt in (True, False):
            monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
            runpy.run_module(mod_name, run_name="__main__")


ALL_AI_AND_AGENT_MODULES = [
    "lumibot.example_strategies.agent_alpaca_news_builtin",
    "lumibot.example_strategies.agent_discretionary",
    "lumibot.example_strategies.agent_m2_liquidity",
    "lumibot.example_strategies.agent_m2_liquidity_anthropic",
    "lumibot.example_strategies.agent_m2_liquidity_grok",
    "lumibot.example_strategies.agent_m2_liquidity_openai",
    "lumibot.example_strategies.agent_macro_risk",
    "lumibot.example_strategies.agent_momentum_allocator",
    "lumibot.example_strategies.agent_news_sentiment",
    "lumibot.example_strategies.ai_0dte_options_trading_bot",
    "lumibot.example_strategies.ai_bull_call_spread",
    "lumibot.example_strategies.ai_call_stock_replacement",
    "lumibot.example_strategies.ai_credit_spread",
    "lumibot.example_strategies.ai_diamonds_in_the_rough",
    "lumibot.example_strategies.ai_fear_and_greed_trading_bot",
    "lumibot.example_strategies.ai_insider_trading_bot",
    "lumibot.example_strategies.ai_iron_condor",
    "lumibot.example_strategies.ai_kalshi_prediction_bot",
    "lumibot.example_strategies.ai_model_arena",
    "lumibot.example_strategies.ai_nancy_pelosi_copy_trading_bot",
    "lumibot.example_strategies.ai_nancy_pelosi_trading_bot",
    "lumibot.example_strategies.ai_opening_range_breakout",
    "lumibot.example_strategies.ai_researcher_trader",
    "lumibot.example_strategies.ai_trading_team_bill_ackman_concentrated",
    "lumibot.example_strategies.ai_trading_team_bull_bear_large_cap_stocks",
    "lumibot.example_strategies.ai_trading_team_bull_bear_leveraged_etf",
    "lumibot.example_strategies.ai_trading_team_citadel_sector_pods",
    "lumibot.example_strategies.ai_trading_team_citadel_sector_pods_leveraged",
    "lumibot.example_strategies.ai_trading_team_ray_dalio_idea_meritocracy",
    "lumibot.example_strategies.ai_trading_team_ray_dalio_idea_meritocracy_leveraged",
    "lumibot.example_strategies.ai_trading_team_warren_buffett_value",
    "lumibot.example_strategies.ai_vwap",
]


@pytest.mark.parametrize("mod_name", ALL_AI_AND_AGENT_MODULES)
def test_ai_and_agent_examples_lifecycle_and_main(monkeypatch, mod_name):
    import lumibot.credentials as creds_mod
    import lumibot.traders as traders_mod

    mod = importlib.import_module(mod_name)
    classes = [
        obj
        for _, obj in inspect.getmembers(mod, inspect.isclass)
        if issubclass(obj, Strategy) and obj is not Strategy and obj.__module__ == mod.__name__
    ]
    assert len(classes) == 1, f"Expected 1 Strategy subclass in {mod_name}, found {classes}"
    cls = classes[0]

    strat = _make_stub(cls)
    strat.agents = _FakeAgents()
    strat.broker = SimpleNamespace(get_time_to_close=MagicMock(return_value=3600))
    strat.initialize()
    assert len(strat.agents.created) >= 1

    # Hit early-hour guard (e.g. VWAP / ORB hour < 10) and normal hour (>= 10)
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 2, 9, 35, tzinfo=dt.timezone.utc))
    strat.on_trading_iteration()
    strat.get_datetime = MagicMock(return_value=dt.datetime(2025, 6, 2, 11, 0, tzinfo=dt.timezone.utc))
    strat.on_trading_iteration()

    for hook in ("before_starting_trading", "before_market_closes", "after_market_closes", "on_strategy_end", "on_abrupt_closing"):
        if hook in cls.__dict__:
            getattr(strat, hook)()

    # Exercise __main__ for both IS_BACKTESTING=True and False
    monkeypatch.setattr(Strategy, "backtest", classmethod(lambda cls, *a, **kw: {}))
    monkeypatch.setattr(Strategy, "__init__", lambda self, *a, **kw: None)
    monkeypatch.setattr(Strategy, "run_live", lambda self, *a, **kw: None)
    fake_trader = SimpleNamespace(add_strategy=MagicMock(), run_all=MagicMock())
    monkeypatch.setattr(traders_mod, "Trader", lambda: fake_trader)

    for is_bt in (True, False):
        monkeypatch.setattr(creds_mod, "IS_BACKTESTING", is_bt)
        runpy.run_module(mod_name, run_name="__main__")
