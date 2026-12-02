"""Regression and speed tests for OptionsHelper None-order guards, daily synthetic quotes,
batched ATM-first expiry validation, and IV-seeded/jumping delta strike selection.
"""

from datetime import date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import pytz
from alpaca.data.models import BarSet

from lumibot.backtesting import AlpacaBacktesting, BacktestingBroker, PandasDataBacktesting
from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset, AssetsMapping, Order, Quote
from lumibot.strategies.strategy import Strategy
from lumibot.tools.black_scholes import BS
from tests.test_alpaca_backtesting_multitimeframe_unit import _NY_TZ, _alpaca_source
from tests.test_options_helper import _StubBroker

NY = pytz.timezone("America/New_York")


class _RecordingOptionClient:
    """In-memory multi-symbol Alpaca option bars client recording every request."""

    def __init__(self, rows_by_occ):
        self.rows_by_occ = rows_by_occ
        self.requests = []
        self.request_windows = []

    def get_option_bars(self, request):
        symbols = request.symbol_or_symbols
        symbols = [symbols] if isinstance(symbols, str) else list(symbols)
        self.requests.append(list(symbols))
        start, end = pd.Timestamp(request.start), pd.Timestamp(request.end)
        start = start.tz_localize("UTC") if start.tzinfo is None else start
        end = end.tz_localize("UTC") if end.tzinfo is None else end
        self.request_windows.append((list(symbols), start, end))
        out = {}
        for sym in symbols:
            bars = [
                dict(t=t, o=o, h=h, l=l, c=c, v=v, n=1, vw=c)
                for (t, o, h, l, c, v) in self.rows_by_occ.get(sym, [])
                if start <= pd.Timestamp(t) <= end
            ]
            if bars:
                out[sym] = bars
        return BarSet(out)


class _RecordingStockClient:
    """In-memory Alpaca stock bars client for daily synthetic-quote tests."""

    def __init__(self, rows_by_sym):
        self.rows_by_sym = rows_by_sym
        self.requests = []

    def get_stock_bars(self, request):
        symbols = request.symbol_or_symbols
        symbols = [symbols] if isinstance(symbols, str) else list(symbols)
        self.requests.append(list(symbols))
        start, end = pd.Timestamp(request.start), pd.Timestamp(request.end)
        start = start.tz_localize("UTC") if start.tzinfo is None else start
        end = end.tz_localize("UTC") if end.tzinfo is None else end
        out = {}
        for sym in symbols:
            bars = [
                dict(t=t, o=o, h=h, l=l, c=c, v=v, n=1, vw=c)
                for (t, o, h, l, c, v) in self.rows_by_sym.get(sym, [])
                if start <= pd.Timestamp(t) <= end
            ]
            if bars:
                out[sym] = bars
        return BarSet(out)


def _make_stub_strategy():
    strat = Mock()
    strat.logs = []
    strat.log_message = Mock(side_effect=lambda msg, color=None, **kw: strat.logs.append((str(msg), color)))
    strat.submit_orders = Mock()
    strat.get_quote = Mock(return_value=None)
    strat.get_last_price = Mock(return_value=None)
    strat.broker = Mock(IS_BACKTESTING_BROKER=False, data_source=Mock(option_quote_fallback_allowed=False))
    return strat


def _sample_option_order(strike=580.0, side="sell", right="put"):
    asset = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=strike, right=right)
    return Order("test", asset, 1, side)


# ---------------------------------------------------------------------------
# Objective 1A: None / empty / invalid order hardening in OptionsHelper
# ---------------------------------------------------------------------------


def test_calculate_multileg_limit_price_rejects_none_and_invalid_orders_cleanly():
    strat = _make_stub_strategy()
    helper = OptionsHelper(strat)
    valid = _sample_option_order()
    invalid_no_asset = SimpleNamespace(quantity=1)

    for bad_orders in ([None, None], [valid, None], [invalid_no_asset], [], None):
        details = [{"stale": True}]
        result = helper.calculate_multileg_limit_price(bad_orders, "mid", price_details=details)
        assert result is None
        assert details == []

    # Invalid limit_type contract stays ValueError
    with pytest.raises(ValueError):
        helper.calculate_multileg_limit_price([None, None], "invalid_mode")


def test_execute_orders_rejects_empty_none_and_invalid_orders_cleanly():
    strat = _make_stub_strategy()
    helper = OptionsHelper(strat)
    valid = _sample_option_order()
    invalid_no_asset = SimpleNamespace(quantity=1)

    for bad_orders in ([None, None], [valid, None], [invalid_no_asset], [], None):
        for limit_type in (None, "mid"):
            assert helper.execute_orders(bad_orders, limit_type=limit_type) is False

    strat.submit_orders.assert_not_called()
    assert any("invalid" in msg.lower() or "empty" in msg.lower() or "none" in msg.lower() for msg, _ in strat.logs)


def test_check_spread_profit_rejects_none_orders_cleanly():
    strat = _make_stub_strategy()
    helper = OptionsHelper(strat)
    assert helper.check_spread_profit(-200.0, [None, None]) is None
    assert helper.check_spread_profit(-200.0, []) is None


def test_build_put_and_call_orders_keep_backward_compatible_tuple_shape():
    strat = _make_stub_strategy()
    strat.create_order = Mock(side_effect=lambda asset, qty, side: Order("test", asset, qty, side))
    helper = OptionsHelper(strat)
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)

    # Unpriced legs still return (None, None)
    short_p, long_p = helper.build_put_orders(spy, date(2025, 1, 10), 577.0, 1, 5.0)
    assert (short_p, long_p) == (None, None)
    short_c, long_c = helper.build_call_orders(spy, date(2025, 1, 10), 625.0, 1, 5.0)
    assert (short_c, long_c) == (None, None)

    # Priced legs return (sell_order, buy_order)
    strat.get_quote = Mock(side_effect=lambda a: Quote(asset=a, bid=1.20, ask=1.30, price=1.25))
    helper_priced = OptionsHelper(strat)
    short_p, long_p = helper_priced.build_put_orders(spy, date(2025, 1, 10), 577.0, 1, 5.0)
    assert short_p is not None and long_p is not None
    assert short_p.asset.strike == 577.0 and long_p.asset.strike == 572.0


# ---------------------------------------------------------------------------
# Objective 1B: Daily Alpaca synthetic quote prices untraded wings from neighbors
# ---------------------------------------------------------------------------


def _build_daily_alpaca_broker(monkeypatch, tmp_path, *, option_rows, stock_rows, history_before_start=True):
    source = _alpaca_source(
        monkeypatch,
        tmp_path,
        start=datetime(2024, 12, 2),
        end=datetime(2025, 1, 31),
        timestep="day",
    )
    source._history_before_start = history_before_start
    source._option_client = _RecordingOptionClient(option_rows)
    source._stock_client = _RecordingStockClient(stock_rows)
    # Seed listed contracts in memory for the full 90-day chain window (offline unit test)
    expiry = date(2025, 1, 10)
    strikes = [568.0, 569.0, 570.0, 571.0, 572.0, 573.0, 574.0, 575.0, 577.0]
    months = source._state("_option_contract_months", dict)
    for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
        months[("SPY", m)] = [(expiry, "PUT", s, "SPY") for s in strikes] if m == date(2025, 1, 1) else []
    source._remember_listed_contracts({
        "UnderlyingSymbol": "SPY",
        "Chains": {"PUT": {expiry.isoformat(): strikes}, "CALL": {}},
    })
    broker = BacktestingBroker(data_source=source)
    return source, broker


def test_daily_alpaca_synthetic_quote_prices_untraded_wing_from_neighbor_trade(monkeypatch, tmp_path):
    """On a <7.7yr daily Alpaca backtest, BacktestingBroker.get_quote must synthesize
    a Black-Scholes bid/ask for an untraded wing when a nearby strike has a real trade.
    """
    stock_rows = {
        "SPY": [
            ("2024-11-27T05:00:00Z", 599.0, 601.0, 598.0, 600.0, 10_000_000),
            ("2024-11-29T05:00:00Z", 601.0, 603.0, 600.0, 602.0, 10_000_000),
            ("2024-12-02T05:00:00Z", 602.97, 604.0, 602.0, 603.5, 10_000_000),
            ("2024-12-03T05:00:00Z", 603.39, 605.0, 602.5, 604.0, 10_000_000),
        ]
    }
    # Wing 572P has NO trades at all; neighbor 570P traded on 2024-11-29 at $2.14, 577P traded on 2024-12-02 at $3.10
    option_rows = {
        "SPY250110P00570000": [("2024-11-29T05:00:00Z", 2.10, 2.20, 2.05, 2.14, 50)],
        "SPY250110P00577000": [("2024-12-02T05:00:00Z", 3.10, 3.20, 3.00, 3.12, 80)],
    }
    source, broker = _build_daily_alpaca_broker(
        monkeypatch, tmp_path / "daily_synth", option_rows=option_rows, stock_rows=stock_rows, history_before_start=True
    )
    source._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))

    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    wing = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=572.0, right="put", underlying_asset=spy)

    q = broker.get_quote(wing)
    assert q is not None
    assert q.price is not None and q.price > 0.5
    assert q.bid is not None and q.ask is not None and 0 < q.bid < q.ask
    assert q.raw_data.get("synthetic_quote") is True
    assert q.raw_data.get("price_source") == "estimated"


def test_daily_alpaca_synthetic_quote_handles_short_window_without_history_before_start(monkeypatch, tmp_path):
    """Explicit-config short daily backtest (len(df) < 30, history_before_start=False) still prices via neighbors."""
    stock_rows = {
        "SPY": [
            ("2024-12-02T05:00:00Z", 602.97, 604.0, 602.0, 603.5, 10_000_000),
            ("2024-12-03T05:00:00Z", 603.39, 605.0, 602.5, 604.0, 10_000_000),
            ("2024-12-04T05:00:00Z", 605.63, 606.5, 604.5, 606.0, 10_000_000),
        ]
    }
    option_rows = {
        "SPY250110P00570000": [("2024-12-02T05:00:00Z", 2.10, 2.20, 2.05, 2.14, 50)],
    }
    source, broker = _build_daily_alpaca_broker(
        monkeypatch, tmp_path / "short_win", option_rows=option_rows, stock_rows=stock_rows, history_before_start=False
    )
    source._datetime = _NY_TZ.localize(datetime(2024, 12, 3, 9, 30))

    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    wing = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=572.0, right="put", underlying_asset=spy)

    q = broker.get_quote(wing)
    assert q is not None and q.price is not None and q.price > 0.5
    assert q.bid is not None and q.ask is not None and 0 < q.bid < q.ask


def test_daily_alpaca_synthetic_quote_stays_none_when_no_contract_or_neighbor_traded(monkeypatch, tmp_path):
    """Negative control: when neither the wing nor any neighbor ever traded, quote stays unpriced."""
    stock_rows = {
        "SPY": [
            ("2024-12-02T05:00:00Z", 602.97, 604.0, 602.0, 603.5, 10_000_000),
        ]
    }
    source, broker = _build_daily_alpaca_broker(
        monkeypatch, tmp_path / "no_trades", option_rows={}, stock_rows=stock_rows, history_before_start=True
    )
    source._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    wing = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=572.0, right="put", underlying_asset=spy)

    q = broker.get_quote(wing)
    assert q is None or (q.price is None and q.bid is None and q.ask is None)


# ---------------------------------------------------------------------------
# Objective 2A: get_expiration_on_or_after_date ATM-first & no Alpaca neighbor storm
# ---------------------------------------------------------------------------


def test_get_expiration_on_or_after_date_probes_atm_first_and_avoids_deep_otm_on_short_dte():
    """For 35-DTE SPY at $606.79, ATM ($607) must be probed first, not deep-OTM $470/$485."""
    probed = []

    class _Strat:
        is_backtesting = True

        def __init__(self):
            self.broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=None, option_source=None)

        def get_datetime(self):
            return datetime(2024, 12, 2, 10, 0)

        def get_last_price(self, asset):
            if getattr(asset, "asset_type", None) == "option":
                return None
            return 606.79

        def get_quote(self, asset, **_kwargs):
            probed.append((asset.expiration, float(asset.strike)))
            if asset.expiration == date(2025, 1, 10) and float(asset.strike) == 607.0:
                return Quote(asset=asset, price=11.50, bid=11.40, ask=11.60)
            return Quote(asset=asset, price=None)

        def log_message(self, *_a, **_kw):
            pass

    strikes = [470.0, 485.0, 575.0, 607.0, 635.0, 728.0]
    chains = {
        "Chains": {
            "PUT": {
                "2025-01-06": strikes,
                "2025-01-10": strikes,
            }
        }
    }
    helper = OptionsHelper(_Strat())
    chosen = helper.get_expiration_on_or_after_date(
        date(2025, 1, 6), chains, "put", underlying_asset=Asset("SPY")
    )
    assert chosen == date(2025, 1, 10)
    # First probe on every expiry must be ATM (607.0), then ~5% OTM (575.0), then 20% OTM fallback (485.0);
    # never arbitrary deep-OTM 470.0!
    assert probed[0] == (date(2025, 1, 6), 607.0), probed
    jan06_probes = list(dict.fromkeys(strike for exp, strike in probed if exp == date(2025, 1, 6)))
    assert jan06_probes == [607.0, 575.0, 485.0], jan06_probes
    assert all(strike != 470.0 for _, strike in probed), probed
    # On the valid expiry (2025-01-10), ATM succeeded on first probe so no second strike needed
    jan10_probes = [strike for exp, strike in probed if exp == date(2025, 1, 10)]
    assert jan10_probes == [607.0], jan10_probes


def test_get_expiration_on_or_after_date_alpaca_unlisted_expiries_stay_batched_without_neighbor_storm(
    monkeypatch, tmp_path
):
    """Unlisted daily SPY expiries on Alpaca must NOT trigger snapshot=False synthetic
    neighbor scans (which previously blew 23-32 requests & downloaded 120+ sibling strikes per expiry).
    """
    expiries = [date(2025, 1, 6), date(2025, 1, 7), date(2025, 1, 8), date(2025, 1, 9), date(2025, 1, 10)]
    strikes = [float(k) for k in range(470, 640, 5)] + [603.0]
    strikes = sorted(set(strikes))

    stock_rows = {
        "SPY": [
            ("2024-11-29T05:00:00Z", 601.0, 603.0, 600.0, 602.0, 10_000_000),
            ("2024-12-02T05:00:00Z", 602.97, 604.0, 602.0, 603.5, 10_000_000),
        ]
    }
    # Only 2025-01-10 has real trades (ATM 603P); Mon-Thu 01-06..01-09 were not listed yet on 2024-12-02
    option_rows = {
        "SPY250110P00603000": [("2024-12-02T05:00:00Z", 10.50, 11.00, 10.20, 10.80, 100)],
    }

    source = _alpaca_source(
        monkeypatch, tmp_path / "exp_batch", start=datetime(2024, 12, 2), end=datetime(2025, 1, 31), timestep="day"
    )
    source._history_before_start = True
    opt_client = _RecordingOptionClient(option_rows)
    source._option_client = opt_client
    source._stock_client = _RecordingStockClient(stock_rows)
    source._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))

    month_rows = [(exp, "PUT", s, "SPY") for exp in expiries for s in strikes]
    months = source._state("_option_contract_months", dict)
    for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
        months[("SPY", m)] = month_rows if m == date(2025, 1, 1) else []
    chains = {
        "UnderlyingSymbol": "SPY",
        "Chains": {"PUT": {exp.isoformat(): strikes for exp in expiries}, "CALL": {}},
    }
    source._remember_listed_contracts(chains)

    broker = BacktestingBroker(data_source=source)

    class _Strat(Strategy):
        is_backtesting = True

        def __init__(self, b):
            self.broker = b
            self._name = "test"
            self.logger = None
            self.parameters = {}
            self.sleeptime = "1D"
            self.quote_asset = Asset("USD", asset_type="forex")

        def get_datetime(self):
            return self.broker.data_source._datetime

        def log_message(self, *_a, **_kw):
            pass

    strat = _Strat(broker)
    helper = OptionsHelper(strat)
    chosen = helper.get_expiration_on_or_after_date(
        date(2025, 1, 6), chains, "put", underlying_asset=Asset("SPY")
    )
    assert chosen == date(2025, 1, 10)
    # 1 batched prefetch + at most 1 batched reach-back; NEVER 20+ neighbor/sibling scan requests!
    assert len(opt_client.requests) <= 2, f"Expected <=2 option bar requests, got {len(opt_client.requests)}: {opt_client.requests}"
    # Never downloaded 30+ sibling strikes for an unlisted expiry
    assert all(len(req) <= 20 for req in opt_client.requests), opt_client.requests


# ---------------------------------------------------------------------------
# Objective 2B: _delta_walk_start IV seed & _walk_strikes jump with exact parity
# ---------------------------------------------------------------------------


class _SyntheticVolStrategy:
    """Realistic BS chain strategy with configurable IV regime, optional noise, and prefetch recording."""

    get_greeks = Strategy.get_greeks
    is_backtesting = True
    risk_free_rate = 0.045

    def __init__(self, *, underlying_price=606.79, iv_pct=14.0, expiry=date(2025, 1, 10),
                 as_of=datetime(2024, 12, 2, 10, 0), strikes=None, missing=(), skew=0.0):
        self.underlying_price = underlying_price
        self.iv_pct = iv_pct
        self.expiry = expiry
        self.skew = skew
        self.strikes = strikes if strikes is not None else [float(k) for k in range(500, 701)]
        self.missing = set(missing)
        self.prefetch_calls = []
        self.loaded = set()
        self.priced = []
        self.events = []

        source = PandasDataBacktesting(
            datetime_start=NY.localize(datetime(2024, 12, 1)),
            datetime_end=NY.localize(datetime(2025, 3, 1)),
            pandas_data={},
        )
        source._datetime = NY.localize(as_of)
        source.option_quote_fallback_allowed = True

        def _prefetch(assets, until=None):
            batch = [float(a.strike) for a in assets]
            self.prefetch_calls.append((str(assets[0].right).upper(), batch))
            contracts = [(str(a.right).upper(), float(a.strike)) for a in assets]
            self.loaded.update(contracts)
            for contract in contracts:
                self.events.append(("prefetch", contract))
            return len(assets)

        source.prefetch_option_bars = _prefetch
        self.broker = _StubBroker(source)

    def log_message(self, *_a, **_kw):
        pass

    def get_datetime(self):
        return self.broker.data_source._datetime

    def get_quote(self, _asset, **_kwargs):
        return None

    def get_last_price(self, asset, **_kwargs):
        if getattr(asset, "asset_type", None) != "option":
            return self.underlying_price
        strike = float(asset.strike)
        right = str(asset.right).upper()
        contract = (right, strike)
        self.priced.append(contract)
        self.events.append(("price", contract))
        if strike in self.missing:
            return None
        days = max(1.0, (self.expiry - self.get_datetime().date()).days + 0.25)
        vol = max(5.0, self.iv_pct + self.skew * (self.underlying_price - strike) / self.underlying_price * 100.0)
        model = BS([self.underlying_price, strike, self.risk_free_rate * 100, days], volatility=vol)
        val = model.callPrice if right == "CALL" else model.putPrice
        return round(val, 2) if val >= 0.02 else None

    def get_chains(self, _asset):
        listed = {self.expiry.isoformat(): self.strikes}
        return {"Multiplier": 100, "Exchange": "SMART", "Chains": {"CALL": listed, "PUT": listed}}


def _brute_force_strike(strategy_factory, target_delta, right):
    strat = strategy_factory()
    helper = OptionsHelper(strat)
    best = None
    for s in strat.strikes:
        d = helper.get_delta_for_strike(Asset("SPY"), strat.underlying_price, s, strat.expiry, right)
        if d is None:
            continue
        key = (abs(d - target_delta), abs(d), s)
        if best is None or key < best[0]:
            best = (key, s)
    return best[1] if best is not None else None


@pytest.mark.parametrize("iv_pct,target,right", [
    (12.0, -0.20, "put"),
    (12.0, -0.16, "put"),
    (12.0, 0.16, "call"),
    (12.0, 0.20, "call"),
    (14.0, -0.16, "put"),
    (14.0, 0.16, "call"),
    (55.0, -0.16, "put"),
    (55.0, 0.16, "call"),
])
def test_find_strike_for_delta_cold_start_jump_cuts_requests_with_exact_parity(iv_pct, target, right):
    """Cold start on any volatility regime (12% calm SPY or 55% high-vol equity) must match
    brute-force closest strike 100% exactly in <= 2 batched prefetch requests (down from 5+).
    """
    factory = lambda: _SyntheticVolStrategy(iv_pct=iv_pct, skew=0.15)
    expected = _brute_force_strike(factory, target, right)
    assert expected is not None

    strat = factory()
    helper = OptionsHelper(strat)
    picked = helper.find_strike_for_delta(Asset("SPY"), strat.underlying_price, target, strat.expiry, right)

    assert picked == expected, f"Parity mismatch for iv={iv_pct} target={target} right={right}: got {picked}, expected {expected}"
    assert len(strat.prefetch_calls) <= 2, f"Expected <=2 prefetch batches on cold start, got {len(strat.prefetch_calls)}: {strat.prefetch_calls}"
    # Every price read must have been preceded by an earlier prefetch containing that contract
    prefetched_so_far = set()
    for kind, contract in strat.events:
        if kind == "prefetch":
            prefetched_so_far.add(contract)
        else:
            assert contract in prefetched_so_far, f"Contract {contract} was priced before being prefetched"


def test_find_strike_for_delta_observed_iv_seed_hits_in_one_batch_on_subsequent_legs_and_rolls():
    """After observing real IV on leg 1, leg 2 and subsequent rolls land in 1 single prefetch batch,
    and sudden IV regime shifts (13% -> 42%) still keep exact parity in <= 2 batches.
    """
    spy = Asset("SPY")
    strat = _SyntheticVolStrategy(iv_pct=13.0, skew=0.10)
    helper = OptionsHelper(strat)

    # Leg 1 (cold start PUT): <= 2 batches, exact parity
    put_expected = _brute_force_strike(lambda: _SyntheticVolStrategy(iv_pct=13.0, skew=0.10), -0.16, "put")
    put_picked = helper.find_strike_for_delta(spy, strat.underlying_price, -0.16, strat.expiry, "put")
    assert put_picked == put_expected
    assert len(strat.prefetch_calls) <= 2

    # Leg 2 (same day CALL, now IV-seeded from PUT): 1 single batch, exact parity!
    strat.prefetch_calls.clear()
    call_expected = _brute_force_strike(lambda: _SyntheticVolStrategy(iv_pct=13.0, skew=0.10), 0.16, "call")
    call_picked = helper.find_strike_for_delta(spy, strat.underlying_price, 0.16, strat.expiry, "call")
    assert call_picked == call_expected
    assert len(strat.prefetch_calls) == 1, f"Expected 1 batch on IV-seeded call leg, got {strat.prefetch_calls}"

    # Next roll 30 days later (same vol regime): 1 single batch for both legs!
    next_as_of = datetime(2025, 1, 6, 10, 0)
    next_expiry = date(2025, 2, 14)
    strat.broker.data_source._datetime = NY.localize(next_as_of)
    strat.expiry = next_expiry
    strat.underlying_price = 596.27
    strat.prefetch_calls.clear()

    roll_put_exp = _brute_force_strike(
        lambda: _SyntheticVolStrategy(underlying_price=596.27, iv_pct=13.0, skew=0.10, expiry=next_expiry, as_of=next_as_of),
        -0.16, "put",
    )
    roll_put = helper.find_strike_for_delta(spy, strat.underlying_price, -0.16, next_expiry, "put")
    assert roll_put == roll_put_exp
    assert len(strat.prefetch_calls) == 1, f"Expected 1 batch on warm roll put, got {strat.prefetch_calls}"

    # Sudden volatility spike (13% -> 42%): still exact parity in <= 2 batches!
    spike_as_of = datetime(2025, 2, 10, 10, 0)
    spike_expiry = date(2025, 3, 21)
    strat.broker.data_source._datetime = NY.localize(spike_as_of)
    strat.expiry = spike_expiry
    strat.iv_pct = 42.0
    strat.prefetch_calls.clear()

    spike_put_exp = _brute_force_strike(
        lambda: _SyntheticVolStrategy(underlying_price=596.27, iv_pct=42.0, skew=0.10, expiry=spike_expiry, as_of=spike_as_of),
        -0.16, "put",
    )
    spike_put = helper.find_strike_for_delta(spy, strat.underlying_price, -0.16, spike_expiry, "put")
    assert spike_put == spike_put_exp
    assert len(strat.prefetch_calls) <= 2, f"Expected <=2 batches on vol spike, got {strat.prefetch_calls}"


def test_find_strike_for_delta_recovers_when_cold_start_band_is_completely_unpriced():
    """If the initial deep-OTM cold-start band has no trade prices at all, the walk jumps
    toward ATM instead of crawling 6 strikes per HTTP request across dozens of empty strikes.
    """
    # Cold start at 35% IV for -0.16 put on $606.79 lands around $540; mark everything <= 565 unpriced
    unpriced = {float(k) for k in range(500, 566)}
    factory = lambda: _SyntheticVolStrategy(iv_pct=12.0, missing=unpriced)
    expected = _brute_force_strike(factory, -0.16, "put")
    assert expected is not None and expected > 565

    strat = factory()
    helper = OptionsHelper(strat)
    picked = helper.find_strike_for_delta(Asset("SPY"), strat.underlying_price, -0.16, strat.expiry, "put")
    assert picked == expected
    assert len(strat.prefetch_calls) <= 3, f"Expected <=3 prefetch calls when cold-start band is empty, got {strat.prefetch_calls}"


# ---------------------------------------------------------------------------
# CodeRabbit PR #1373 review regression tests & bulk option batching tests
# ---------------------------------------------------------------------------


def test_order_validation_rejects_malformed_quantities_and_incomplete_legs_before_quotes_or_submit():
    """Malformed quantities ('bad', 0, NaN, inf, bool) and asset-only records must be rejected
    before any quote lookup or Strategy.submit_orders call; valid numeric forms stay accepted.
    """
    strat = _make_stub_strategy()
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=580.0, right="put")
    strat.get_quote = Mock(return_value=Quote(asset=opt, bid=2.0, ask=2.2, price=2.1))
    strat.get_last_price = Mock(return_value=2.1)
    helper = OptionsHelper(strat)

    asset_only = SimpleNamespace(asset=opt)
    bad_qty_str = SimpleNamespace(asset=opt, quantity="bad", side="buy", is_buy_order=lambda: True)
    bad_qty_zero = SimpleNamespace(asset=opt, quantity=0, side="buy", is_buy_order=lambda: True)
    bad_qty_nan = SimpleNamespace(asset=opt, quantity=float("nan"), side="buy", is_buy_order=lambda: True)
    bad_qty_inf = SimpleNamespace(asset=opt, quantity=float("inf"), side="buy", is_buy_order=lambda: True)
    bad_qty_bool = SimpleNamespace(asset=opt, quantity=True, side="buy", is_buy_order=lambda: True)
    missing_side = SimpleNamespace(asset=opt, quantity=1, side=None, is_buy_order=lambda: True)

    for bad_leg in (asset_only, bad_qty_str, bad_qty_zero, bad_qty_nan, bad_qty_inf, bad_qty_bool):
        assert helper.calculate_multileg_limit_price([bad_leg], "mid") is None
        assert helper.execute_orders([bad_leg], limit_type=None) is False
        assert helper.execute_orders([bad_leg], limit_type="mid") is False

    assert helper.execute_orders([missing_side], limit_type=None) is False
    for bad_leg in (asset_only, bad_qty_str, bad_qty_nan, bad_qty_inf, bad_qty_bool):
        assert helper.check_spread_profit(-200.0, [bad_leg]) is None

    strat.get_quote.assert_not_called()
    strat.get_last_price.assert_not_called()
    strat.submit_orders.assert_not_called()

    # Valid numeric quantity forms (Decimal, numeric string, float) continue to work cleanly
    for valid_qty in (Decimal("2"), "2", 1.5):
        leg = SimpleNamespace(asset=opt, quantity=valid_qty, side="buy", is_buy_order=lambda: True)
        assert helper.calculate_multileg_limit_price([leg], "mid") == pytest.approx(2.1)
        assert helper.execute_orders([leg], limit_type=None) is True


def test_daily_underlying_lookup_anchors_to_older_option_trade_beyond_30_sessions(monkeypatch, tmp_path):
    """If an option's latest daily print was 35 underlying trading sessions ago, the anchored
    underlying fallback must resolve that trade's matching close without admitting later bars.
    """
    # Build 45 daily SPY sessions from 2024-10-01 through 2024-12-03
    trading_days = pd.bdate_range("2024-10-01", periods=45, tz="UTC")
    # Distinct close prices per day so we prove the exact pre-trade underlying close is picked
    stock_rows = {
        "SPY": [
            (
                (day + pd.Timedelta(hours=5)).isoformat().replace("+00:00", "Z"),
                550.0 + idx,
                552.0 + idx,
                549.0 + idx,
                550.5 + idx,
                10_000_000,
            )
            for idx, day in enumerate(trading_days)
        ]
    }
    trade_idx = 5  # 39 trading sessions before the final session (index 44)!
    trade_ts = (trading_days[trade_idx] + pd.Timedelta(hours=5)).isoformat().replace("+00:00", "Z")
    expected_ref_spot = 550.5 + trade_idx
    now_day = trading_days[-1]
    expiry = date(2025, 1, 17)

    # Option only traded once at trade_idx (39 sessions ago); wing has no trade at all
    option_rows = {
        "SPY250117P00540000": [(trade_ts, 4.10, 4.30, 4.00, 4.20, 25)],
    }

    source = _alpaca_source(
        monkeypatch,
        tmp_path / "anchored_daily",
        start=datetime(2024, 10, 1),
        end=datetime(2025, 1, 17),
        timestep="day",
    )
    source._history_before_start = True
    source._option_client = _RecordingOptionClient(option_rows)
    source._stock_client = _RecordingStockClient(stock_rows)
    source._datetime = _NY_TZ.localize(datetime(now_day.year, now_day.month, now_day.day, 9, 30))

    strikes = [535.0, 540.0, 545.0]
    months = source._state("_option_contract_months", dict)
    for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
        months[("SPY", m)] = [(expiry, "PUT", s, "SPY") for s in strikes] if m == date(2025, 1, 1) else []
    source._remember_listed_contracts({
        "UnderlyingSymbol": "SPY",
        "Chains": {"PUT": {expiry.isoformat(): strikes}, "CALL": {}},
    })
    broker = BacktestingBroker(data_source=source)
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)

    resolved = broker._underlying_price_at(spy, usd, pd.Timestamp(trade_ts))
    assert resolved == pytest.approx(expected_ref_spot)

    # Cutoff against later bars: a timestamp BEFORE the first underlying bar must return None
    too_early = pd.Timestamp("2024-09-01T05:00:00Z")
    assert broker._underlying_price_at(spy, usd, too_early) is None

    # End-to-end synthetic quote for untraded 545P using the 39-session-old 540P reference trade
    wing = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=545.0, right="put", underlying_asset=spy)
    q = broker.get_quote(wing)
    assert q is not None and q.price is not None and q.price > 0.0
    assert q.bid is not None and q.ask is not None and 0 < q.bid < q.ask


def test_untraded_option_estimate_is_independent_of_prior_get_quote_call(monkeypatch, tmp_path):
    """On a cold store with 6 completed neighbor trades at varying IVs, direct pricing and
    pricing after get_quote at the exact same simulated time must select the same model and price.
    """
    expiry = date(2025, 1, 17)
    spot = 600.0
    t_now = _NY_TZ.localize(datetime(2024, 12, 2, 10, 30))
    trade_utc = "2024-12-02T15:00:00Z"  # 10:00 ET (30 min before 10:30 ET)
    now_utc = "2024-12-02T15:30:00Z"

    stock_rows = {
        "SPY": [
            (trade_utc, spot, spot + 0.5, spot - 0.5, spot, 100_000),
            (now_utc, spot, spot + 0.5, spot - 0.5, spot, 100_000),
        ]
    }
    # 6 neighbors around 580P with deliberately distinct implied volatilities so smile != single neighbor
    neighbor_vols = {
        575.0: 34.0,
        577.0: 28.0,
        579.0: 14.0,  # nearest neighbor: low IV
        581.0: 32.0,
        583.0: 36.0,
        585.0: 40.0,
    }
    days_then = (expiry - date(2024, 12, 2)).days + 0.25
    option_rows = {}
    for k, vol in neighbor_vols.items():
        px = round(float(BS([spot, k, 0.0, days_then], volatility=vol).putPrice), 2)
        occ = f"SPY250117P{int(k * 1000):08d}"
        option_rows[occ] = [(trade_utc, px, px + 0.05, max(0.01, px - 0.05), px, 20)]

    strikes = sorted(list(neighbor_vols.keys()) + [580.0])
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    target_opt = Asset(
        "SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=580.0, right="put", underlying_asset=spy
    )

    def _fresh_broker(tag):
        src = _alpaca_source(
            monkeypatch, tmp_path / tag, start=datetime(2024, 12, 2), end=datetime(2024, 12, 5), timestep="minute"
        )
        src._option_client = _RecordingOptionClient(option_rows)
        src._stock_client = _RecordingStockClient(stock_rows)
        src._datetime = t_now
        months = src._state("_option_contract_months", dict)
        for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
            months[("SPY", m)] = [(expiry, "PUT", s, "SPY") for s in strikes] if m == date(2025, 1, 1) else []
        src._remember_listed_contracts({
            "UnderlyingSymbol": "SPY",
            "Chains": {"PUT": {expiry.isoformat(): strikes}, "CALL": {}},
        })
        return BacktestingBroker(data_source=src)

    # Path A: direct estimate on fresh cold broker
    broker_direct = _fresh_broker("direct")
    order_direct = Order("test", target_opt, 1, "buy")
    est_direct = broker_direct._estimate_option_price_now(order_direct)
    assert est_direct is not None and est_direct > 0

    # Path B: get_quote() first, then direct estimate at the exact same simulated time
    broker_quoted = _fresh_broker("quoted")
    q = broker_quoted.get_quote(target_opt)
    assert q is not None and q.price is not None
    order_quoted = Order("test", target_opt, 1, "buy")
    est_after_quote = broker_quoted._estimate_option_price_now(order_quoted)
    assert est_after_quote == pytest.approx(est_direct, rel=1e-12, abs=1e-12)


def test_option_reference_trade_honors_history_before_start_separately_from_current_bar_fill(monkeypatch, tmp_path):
    """When backtest starts 2024-12-02 and the only neighbor print is on 2024-11-29:
    - history_before_start=True permits _last_real_trade reference lookup to find the Nov 29 print
    - history_before_start=False does NOT reach before start
    - _leg_bar_open_now (current-bar fill read) stays _extend_history=False and never reaches before start.
    """
    stock_rows = {
        "SPY": [
            ("2024-11-29T05:00:00Z", 601.0, 603.0, 600.0, 602.0, 10_000_000),
            ("2024-12-02T05:00:00Z", 602.97, 604.0, 602.0, 603.5, 10_000_000),
        ]
    }
    option_rows = {
        "SPY250110P00570000": [("2024-11-29T05:00:00Z", 2.10, 2.20, 2.05, 2.14, 50)],
    }
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    wing = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=572.0, right="put", underlying_asset=spy)
    neighbor = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=570.0, right="put", underlying_asset=spy)

    # 1. With history_before_start=True: reference lookup finds Nov 29 print, current-bar fill stays None
    src_on, broker_on = _build_daily_alpaca_broker(
        monkeypatch, tmp_path / "hbs_on", option_rows=option_rows, stock_rows=stock_rows, history_before_start=True
    )
    src_on._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))
    # Direct current-bar fill read on neighbor must NOT reach before start
    nov29_ts = pd.Timestamp("2024-11-29T05:00:00Z")
    assert broker_on._leg_bar_open_now(Order("test", neighbor, 1, "buy")) is None
    assert src_on._option_client.requests == [["SPY250110P00570000"]]  # window-only read, no pre-start reach-back!
    assert len(src_on._option_client.request_windows) == 1
    _syms, fill_start, _fill_end = src_on._option_client.request_windows[0]
    assert fill_start > nov29_ts, f"Fill request must exclude pre-start Nov 29 print, got start={fill_start}"

    # Reference trade lookup via get_quote DOES reach back to Nov 29 when configured
    q_on = broker_on.get_quote(wing)
    assert q_on is not None and q_on.price is not None and q_on.price > 0.5
    assert any(
        "SPY250110P00570000" in syms and req_start <= nov29_ts <= req_end
        for syms, req_start, req_end in src_on._option_client.request_windows[1:]
    ), src_on._option_client.request_windows

    # 2. With history_before_start=False: Nov 29 pre-start print is NOT fetched
    src_off, broker_off = _build_daily_alpaca_broker(
        monkeypatch, tmp_path / "hbs_off", option_rows=option_rows, stock_rows=stock_rows, history_before_start=False
    )
    src_off._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))
    q_off = broker_off.get_quote(wing)
    assert q_off is None or (q_off.price is None and q_off.bid is None and q_off.ask is None)


def test_find_strike_for_delta_does_not_skip_closest_strike_via_blind_secant_jump():
    """Exact non-monotone counterexample without IV: spot=100, 1y expiry, target=0.20 call.
    Start near 143 (delta 0.50), edge 149 (0.45), strike 160 has exact 0.20, strikes 176-179
    have 0.24, 0.23, 0.22, 0.19. Must NOT blindly secant-leap past 160 to 179.
    """
    strikes = [float(k) for k in range(100, 191)]
    expiry = date(2026, 1, 16)
    as_of = datetime(2025, 1, 16, 10, 0)

    def _delta_for(k: float) -> float:
        if k == 160.0:
            return 0.20
        if k == 176.0:
            return 0.24
        if k == 177.0:
            return 0.23
        if k == 178.0:
            return 0.22
        if k == 179.0:
            return 0.19
        if k < 160.0:
            return max(0.25, 0.50 - (k - 143.0) * (0.05 / 6.0))
        if k < 176.0:
            return 0.26
        return max(0.01, 0.19 - (k - 179.0) * 0.02)

    class _NoIvNonMonotoneStrategy:
        is_backtesting = True
        risk_free_rate = 0.0

        def __init__(self):
            src = PandasDataBacktesting(
                datetime_start=NY.localize(datetime(2025, 1, 1)),
                datetime_end=NY.localize(datetime(2025, 2, 1)),
                pandas_data={},
            )
            src._datetime = NY.localize(as_of)
            src.option_quote_fallback_allowed = True
            self.broker = _StubBroker(src)

        def log_message(self, *_a, **_kw):
            pass

        def get_datetime(self):
            return self.broker.data_source._datetime

        def get_quote(self, _asset, **_kwargs):
            return None

        def get_last_price(self, asset, **_kwargs):
            if getattr(asset, "asset_type", None) != "option":
                return 100.0
            return 2.0

        def get_greeks(self, asset, **_kwargs):
            # Explicitly no implied_volatility field (mock/broker delta-only response)
            return {"delta": _delta_for(float(asset.strike))}

        def get_chains(self, _asset):
            return {"Multiplier": 100, "Exchange": "SMART", "Chains": {"CALL": {expiry.isoformat(): strikes}, "PUT": {}}}

    helper = OptionsHelper(_NoIvNonMonotoneStrategy())
    picked = helper.find_strike_for_delta(Asset("TEST"), 100.0, 0.20, expiry, "call")
    assert picked == 160.0


def test_get_expiration_on_or_after_date_retains_20pct_otm_fallback_on_short_dte_miss():
    """With spot 100, 35-DTE call chain [100, 105, 120] and quote ONLY at 120,
    ATM (100) and 5%-OTM (105) are tried first, then 20%-OTM (120) validates the expiry.
    """
    probed = []

    class _Strat:
        is_backtesting = True

        def __init__(self):
            self.broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=None, option_source=None)

        def get_datetime(self):
            return datetime(2024, 12, 2, 10, 0)

        def get_last_price(self, asset):
            if getattr(asset, "asset_type", None) == "option":
                return None
            return 100.0

        def get_quote(self, asset, **_kwargs):
            probed.append(float(asset.strike))
            if float(asset.strike) == 120.0:
                return Quote(asset=asset, price=0.80, bid=0.75, ask=0.85)
            return Quote(asset=asset, price=None)

        def log_message(self, *_a, **_kw):
            pass

    chains = {"Chains": {"CALL": {"2025-01-06": [100.0, 105.0, 120.0]}}}
    helper = OptionsHelper(_Strat())
    chosen = helper.get_expiration_on_or_after_date(
        date(2025, 1, 6), chains, "call", underlying_asset=Asset("TEST")
    )
    assert chosen == date(2025, 1, 6)
    assert list(dict.fromkeys(probed)) == [100.0, 105.0, 120.0]


def test_get_expiration_on_or_after_date_preserves_otm_probe_for_one_probe_thetadata_equity():
    """Minute-cadence ThetaData equity backtest (max_strike_probes=1) on 120-DTE expiry with
    spot 100 and snapshot only at 120 call must still validate the expiry in 1 probe.
    """
    probed = []

    class ThetaDataBacktestingPandas:
        SOURCE = "THETADATA"
        _timestep = "minute"

        def get_quote(self, asset, **kwargs):
            probed.append((float(asset.strike), kwargs.get("snapshot_only")))
            if float(asset.strike) == 120.0:
                return Quote(asset=asset, price=2.50, bid=2.40, ask=2.60)
            return Quote(asset=asset, price=None)

    class _Strat:
        is_backtesting = True
        sleeptime = "1M"

        def __init__(self):
            self.broker = SimpleNamespace(
                IS_BACKTESTING_BROKER=True, data_source=ThetaDataBacktestingPandas(), option_source=None
            )

        def get_datetime(self):
            return datetime(2024, 12, 2, 10, 0)

        def get_last_price(self, asset):
            if getattr(asset, "asset_type", None) == "option":
                return None
            return 100.0

        def get_quote(self, asset, **_kwargs):
            raise AssertionError(f"Regular Strategy.get_quote route must not be invoked during snapshot validation ({asset})")

        def log_message(self, *_a, **_kw):
            pass

    chains = {"Chains": {"CALL": {"2025-04-04": [100.0, 120.0]}}}
    helper = OptionsHelper(_Strat())
    chosen = helper.get_expiration_on_or_after_date(
        date(2025, 4, 1), chains, "call", underlying_asset=Asset("AAPL")
    )
    assert chosen == date(2025, 4, 4)
    assert probed == [(120.0, True)]


def test_alpaca_get_last_prices_batches_multiple_options_in_one_request_with_exact_parity(monkeypatch, tmp_path):
    """Calling AlpacaBacktesting.get_last_prices([opt1..opt20]) must batch-prefetch all 20
    options in 1 request BEFORE reading individual prices and return identical AssetsMapping prices.
    """
    expiry = date(2025, 1, 17)
    strikes = [float(550 + 5 * i) for i in range(20)]
    trade_utc = "2024-12-02T14:30:00Z"
    option_rows = {
        f"SPY250117P{int(k * 1000):08d}": [(trade_utc, round(0.5 + 0.2 * i, 2), round(0.6 + 0.2 * i, 2), round(0.4 + 0.2 * i, 2), round(0.55 + 0.2 * i, 2), 10)]
        for i, k in enumerate(strikes)
    }
    options = [
        Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=k, right="put")
        for k in strikes
    ]

    def _make_source(tag):
        src = _alpaca_source(
            monkeypatch, tmp_path / tag, start=datetime(2024, 12, 2), end=datetime(2024, 12, 5), timestep="minute"
        )
        src._option_client = _RecordingOptionClient(option_rows)
        src._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 10, 0))
        src._remember_listed_contracts({
            "UnderlyingSymbol": "SPY",
            "Chains": {"PUT": {expiry.isoformat(): strikes}, "CALL": {}},
        })
        return src

    # Baseline: 1-by-1 get_last_price
    src_serial = _make_source("serial_prices")
    expected = {opt: src_serial.get_last_price(opt) for opt in options}

    # Batched: get_last_prices(options)
    src_batch = _make_source("batch_prices")
    events = []
    orig_prefetch = src_batch.prefetch_option_bars
    orig_get_one = src_batch.get_last_price

    def _rec_prefetch(assets, *args, **kwargs):
        events.append(("prefetch", len(list(assets))))
        return orig_prefetch(assets, *args, **kwargs)

    def _rec_get_one(asset, *args, **kwargs):
        events.append(("price", float(asset.strike)))
        return orig_get_one(asset, *args, **kwargs)

    monkeypatch.setattr(src_batch, "prefetch_option_bars", _rec_prefetch)
    monkeypatch.setattr(src_batch, "get_last_price", _rec_get_one)

    got = src_batch.get_last_prices(options)
    assert isinstance(got, AssetsMapping)
    assert {opt: got[opt] for opt in options} == expected
    assert len(src_batch._option_client.requests) == 1, src_batch._option_client.requests
    assert len(src_batch._option_client.requests[0]) == 20
    # Prefetch MUST happen before the first individual price read
    assert events[0] == ("prefetch", 20)
    assert events[1][0] == "price"


def test_strategy_get_quotes_batches_option_prefetch_on_alpaca_and_preserves_synthetic_quotes(monkeypatch, tmp_path):
    """Strategy.get_quotes([opt1..opt20]) on AlpacaBacktesting prefetches all 20 contracts
    in 1 batch request while still routing each option through BacktestingBroker.get_quote().
    """
    expiry = date(2025, 1, 17)
    strikes = [float(550 + 5 * i) for i in range(20)]
    trade_utc = "2024-12-02T05:00:00Z"
    stock_rows = {
        "SPY": [
            ("2024-11-29T05:00:00Z", 600.0, 602.0, 599.0, 601.0, 10_000_000),
            (trade_utc, 602.0, 604.0, 601.0, 603.0, 10_000_000),
        ]
    }
    option_rows = {
        f"SPY250117P{int(k * 1000):08d}": [(trade_utc, round(0.5 + 0.2 * i, 2), round(0.6 + 0.2 * i, 2), round(0.4 + 0.2 * i, 2), round(0.55 + 0.2 * i, 2), 10)]
        for i, k in enumerate(strikes)
    }
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    options = [
        Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=k, right="put", underlying_asset=spy)
        for k in strikes
    ]

    src = _alpaca_source(
        monkeypatch, tmp_path / "batch_quotes", start=datetime(2024, 12, 2), end=datetime(2024, 12, 5), timestep="day"
    )
    src._option_client = _RecordingOptionClient(option_rows)
    src._stock_client = _RecordingStockClient(stock_rows)
    src._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))
    src._remember_listed_contracts({
        "UnderlyingSymbol": "SPY",
        "Chains": {"PUT": {expiry.isoformat(): strikes}, "CALL": {}},
    })
    broker = BacktestingBroker(data_source=src)

    class _Strat(Strategy):
        is_backtesting = True

        def __init__(self, b):
            self.broker = b
            self._name = "test"
            self.logger = None
            self.parameters = {}
            self.sleeptime = "1D"
            self.quote_asset = Asset("USD", asset_type="forex")

        def get_datetime(self):
            return self.broker.data_source._datetime

        def log_message(self, *_a, **_kw):
            pass

    strat = _Strat(broker)
    quotes = strat.get_quotes(options)
    assert len(quotes) == 20
    assert len(src._option_client.requests) == 1, src._option_client.requests
    assert len(src._option_client.requests[0]) == 20
    # Synthetic calibrated bid/ask from BacktestingBroker.get_quote() is preserved
    for opt in options:
        q = quotes[opt]
        assert q is not None and q.price is not None and q.price > 0
        assert q.bid is not None and q.ask is not None and 0 < q.bid < q.ask


def test_alpaca_mixed_expiry_prefetch_and_get_last_prices_do_not_truncate_later_expiry(monkeypatch, tmp_path):
    """In a Dec 2-20 2024 window, requesting a Dec 6 option followed by a Jan 17 option on Dec 20
    (final day where covered_until is None) must preserve Jan 17's Dec 20 prints in BOTH
    get_last_prices() and direct mixed-expiry prefetch_option_bars().
    """
    dec6 = date(2024, 12, 6)
    jan17 = date(2025, 1, 17)
    dec6_opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=dec6, strike=600.0, right="call")
    jan17_opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=jan17, strike=600.0, right="call")
    option_rows = {
        "SPY241206C00600000": [("2024-12-05T15:00:00Z", 4.10, 4.30, 4.00, 4.20, 50)],
        "SPY250117C00600000": [
            ("2024-12-05T15:00:00Z", 12.10, 12.30, 12.00, 12.20, 50),
            ("2024-12-20T15:00:00Z", 14.50, 14.80, 14.40, 14.75, 80),
        ],
    }

    def _make_src(tag):
        src = _alpaca_source(
            monkeypatch, tmp_path / tag, start=datetime(2024, 12, 2), end=datetime(2024, 12, 20), timestep="minute"
        )
        src._option_client = _RecordingOptionClient(option_rows)
        src._datetime = _NY_TZ.localize(datetime(2024, 12, 20, 11, 0))
        src._remember_listed_contracts({
            "UnderlyingSymbol": "SPY",
            "Chains": {"CALL": {dec6.isoformat(): [600.0], jan17.isoformat(): [600.0]}, "PUT": {}},
        })
        return src

    # Serial reference
    serial_src = _make_src("serial_mixed")
    expected_dec6 = serial_src.get_last_price(dec6_opt)
    expected_jan17 = serial_src.get_last_price(jan17_opt)
    assert expected_jan17 == pytest.approx(14.75)

    # 1. Mixed-expiry get_last_prices()
    batch_src = _make_src("batch_mixed_prices")
    prices = batch_src.get_last_prices([dec6_opt, jan17_opt])
    assert prices[dec6_opt] == pytest.approx(expected_dec6)
    assert prices[jan17_opt] == pytest.approx(14.75)

    # 2. Direct mixed-expiry prefetch_option_bars() with Dec 6 first and Jan 17 second
    direct_src = _make_src("direct_mixed_prefetch")
    direct_src.prefetch_option_bars([dec6_opt, jan17_opt], until=direct_src._datetime)
    assert direct_src.get_last_price(dec6_opt) == pytest.approx(expected_dec6)
    assert direct_src.get_last_price(jan17_opt) == pytest.approx(14.75)


def test_strategy_get_quotes_excludes_routed_options_from_alpaca_prefetch():
    """When default=alpaca and option=ibkr, Strategy.get_quotes() must exclude options routed
    through _other_source_for from Alpaca prefetch_option_bars and resolve them via get_quote().
    """
    expiry = date(2025, 1, 17)
    opts = [
        Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=k, right="put")
        for k in (580.0, 585.0, 590.0)
    ]
    prefetch_called = []

    class _RoutedAlpacaStub:
        def _other_source_for(self, asset):
            return object() if getattr(asset, "asset_type", None) == Asset.AssetType.OPTION else None

        def prefetch_option_bars(self, assets, **_kwargs):
            prefetch_called.append(list(assets))
            raise RuntimeError("Alpaca options data plan not available for routed IBKR options")

    class _Strat(Strategy):
        is_backtesting = True

        def __init__(self):
            self.broker = SimpleNamespace(
                IS_BACKTESTING_BROKER=True,
                data_source=_RoutedAlpacaStub(),
                option_source=None,
                quote_assets=set(),
            )
            self._name = "test"
            self.logger = None
            self.parameters = {}
            self.quote_asset = Asset("USD", asset_type="forex")

        def get_datetime(self):
            return datetime(2024, 12, 2, 10, 0)

        def get_quote(self, asset, **_kwargs):
            return Quote(asset=asset, price=3.0, bid=2.95, ask=3.05)

        def log_message(self, *_a, **_kw):
            pass

    strat = _Strat()
    quotes = strat.get_quotes(opts)
    assert prefetch_called == []
    assert set(quotes.keys()) == set(opts)
    assert all(quotes[o].bid == 2.95 and quotes[o].ask == 3.05 for o in opts)


def test_order_validation_rejects_missing_or_unrecognized_side_before_pricing_or_marking():
    """Orders with side=None or unrecognized side must be rejected by calculate_multileg_limit_price,
    check_spread_profit, and execute_orders before any quote lookup (never silently treated as sells).
    Valid open/close sides remain accepted.
    """
    strat = _make_stub_strategy()
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=580.0, right="put")
    strat.get_quote = Mock(return_value=Quote(asset=opt, bid=2.0, ask=2.2, price=2.1))
    strat.get_last_price = Mock(return_value=2.1)
    helper = OptionsHelper(strat)

    real_none_side = Order("test", opt, 1, None)
    assert real_none_side.is_buy_order() is False
    stub_none_side = SimpleNamespace(asset=opt, quantity=1, side=None, is_buy_order=lambda: False)
    stub_blank_side = SimpleNamespace(asset=opt, quantity=1, side="   ", is_buy_order=lambda: False)
    stub_bad_side = SimpleNamespace(asset=opt, quantity=1, side="hold", is_buy_order=lambda: False)

    for bad_order in (real_none_side, stub_none_side, stub_blank_side, stub_bad_side):
        assert helper.calculate_multileg_limit_price([bad_order], "mid") is None
        assert helper.check_spread_profit(-200.0, [bad_order]) is None
        assert helper.execute_orders([bad_order], limit_type=None) is False
        assert helper.execute_orders([bad_order], limit_type="mid") is False

    strat.get_quote.assert_not_called()
    strat.get_last_price.assert_not_called()
    strat.submit_orders.assert_not_called()

    # Valid open/close sides keep working cleanly
    for side, expected_sign in (
        ("buy_to_open", 2.1),
        ("sell_to_open", -2.1),
        ("buy_to_close", 2.1),
        ("sell_to_close", -2.1),
    ):
        valid = Order("test", opt, 1, side)
        assert helper.calculate_multileg_limit_price([valid], "mid") == pytest.approx(expected_sign)
        assert helper.check_spread_profit(-200.0 if expected_sign < 0 else 200.0, [valid]) is not None


def test_get_expiration_on_or_after_date_falls_back_to_broker_quote_for_sparse_listed_expiry(monkeypatch, tmp_path):
    """Daily Alpaca backtest with spot 100 and a single 35-DTE call expiry [100, 101, 105, 120]
    where ONLY strike 101 traded: direct trade probes at 100/105/120 miss, then bounded ATM
    broker-quote fallback synthesizes a quote from neighbor 101 and validates the expiry.
    """
    expiry = date(2025, 1, 6)
    strikes = [100.0, 101.0, 105.0, 120.0]
    stock_rows = {
        "TEST": [
            ("2024-11-29T05:00:00Z", 99.5, 100.5, 99.0, 100.0, 1_000_000),
            ("2024-12-02T05:00:00Z", 100.0, 101.0, 99.5, 100.2, 1_000_000),
        ]
    }
    option_rows = {
        "TEST250106C00101000": [("2024-11-29T05:00:00Z", 3.10, 3.30, 3.00, 3.20, 15)],
    }
    source = _alpaca_source(
        monkeypatch, tmp_path / "sparse_expiry", start=datetime(2024, 12, 2), end=datetime(2025, 1, 10), timestep="day"
    )
    source._history_before_start = True
    source._option_client = _RecordingOptionClient(option_rows)
    source._stock_client = _RecordingStockClient(stock_rows)
    source._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))

    months = source._state("_option_contract_months", dict)
    for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
        months[("TEST", m)] = [(expiry, "CALL", s, "TEST") for s in strikes] if m == date(2025, 1, 1) else []
    chains = {
        "UnderlyingSymbol": "TEST",
        "Chains": {"CALL": {expiry.isoformat(): strikes}, "PUT": {}},
    }
    source._remember_listed_contracts(chains)
    broker = BacktestingBroker(data_source=source)

    class _Strat(Strategy):
        is_backtesting = True

        def __init__(self, b):
            self.broker = b
            self._name = "test"
            self.logger = None
            self.parameters = {}
            self.sleeptime = "1D"
            self.quote_asset = Asset("USD", asset_type="forex")

        def get_datetime(self):
            return self.broker.data_source._datetime

        def log_message(self, *_a, **_kw):
            pass

    helper = OptionsHelper(_Strat(broker))
    chosen = helper.get_expiration_on_or_after_date(
        date(2025, 1, 6), chains, "call", underlying_asset=Asset("TEST")
    )
    assert chosen == expiry


def test_cached_iv_from_short_dte_does_not_pollute_leaps_delta_walk():
    """Observing high 53% IV on a short-DTE option (7 DTE) must not override the cold-start
    seed of a 1-year LEAPS search on the same symbol and right.
    """
    as_of = datetime(2025, 1, 16, 10, 0)
    short_exp = date(2025, 1, 23)  # 7 DTE
    leaps_exp = date(2026, 1, 16)  # 365 DTE
    strikes = [float(k) for k in range(100, 191)]

    strat = _SyntheticVolStrategy(underlying_price=100.0, iv_pct=35.0, expiry=leaps_exp, as_of=as_of, strikes=strikes)
    helper = OptionsHelper(strat)
    asset = Asset("TEST")

    # Seed high 53% IV on the 7-DTE expiry
    helper._record_observed_iv(
        asset, "call", {"implied_volatility": 0.53},
        underlying_price=100.0, strike=105.0, expiry=short_exp, observed_delta=0.30,
    )
    # Cold-start LEAPS (365 DTE) seed should NOT be pulled to 0.53 (strike ~180); it stays at equity default 0.35 (~143)
    leaps_seed_sigma = helper._seed_sigma_for_delta_walk(asset, is_call=True, expiry=leaps_exp)
    assert leaps_seed_sigma == pytest.approx(0.35)
    # Same short-DTE bucket still benefits from the cached 0.53 IV
    short_seed_sigma = helper._seed_sigma_for_delta_walk(asset, is_call=True, expiry=short_exp)
    assert short_seed_sigma == pytest.approx(0.53)


def test_deferred_expiry_fallback_does_not_cache_untried_candidates_as_disabled(monkeypatch, tmp_path):
    """When all direct probes miss across 5 expiries, only the first 3 fallback-checked expiries
    may be cached as disabled; untried candidates beyond the 3-check limit stay uncached.
    """
    expiries = [date(2025, 1, 6), date(2025, 1, 7), date(2025, 1, 8), date(2025, 1, 9), date(2025, 1, 10)]
    strikes = [100.0, 105.0, 120.0]
    stock_rows = {
        "TEST": [
            ("2024-11-29T05:00:00Z", 99.5, 100.5, 99.0, 100.0, 1_000_000),
            ("2024-12-02T05:00:00Z", 100.0, 101.0, 99.5, 100.2, 1_000_000),
        ]
    }
    source = _alpaca_source(
        monkeypatch, tmp_path / "untried_cache", start=datetime(2024, 12, 2), end=datetime(2025, 1, 15), timestep="day"
    )
    source._option_client = _RecordingOptionClient({})
    source._stock_client = _RecordingStockClient(stock_rows)
    source._datetime = _NY_TZ.localize(datetime(2024, 12, 2, 9, 30))

    months = source._state("_option_contract_months", dict)
    for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
        months[("TEST", m)] = [(e, "CALL", s, "TEST") for e in expiries for s in strikes] if m == date(2025, 1, 1) else []
    chains = {
        "UnderlyingSymbol": "TEST",
        "Chains": {"CALL": {e.isoformat(): strikes for e in expiries}, "PUT": {}},
    }
    source._remember_listed_contracts(chains)
    broker = BacktestingBroker(data_source=source)

    class _Strat(Strategy):
        is_backtesting = True

        def __init__(self, b):
            self.broker = b
            self._name = "test"
            self.logger = None
            self.parameters = {}
            self.sleeptime = "1D"
            self.quote_asset = Asset("USD", asset_type="forex")

        def get_datetime(self):
            return self.broker.data_source._datetime

        def log_message(self, *_a, **_kw):
            pass

    helper = OptionsHelper(_Strat(broker))
    chosen = helper.get_expiration_on_or_after_date(
        date(2025, 1, 6), chains, "call", underlying_asset=Asset("TEST")
    )
    assert chosen is None
    cache = helper._expiration_quote_validation_cache
    for exp in expiries[:3]:
        assert ("TEST", exp, "CALL") in cache and "disabled_until" in cache[("TEST", exp, "CALL")]
    for exp in expiries[3:]:
        assert ("TEST", exp, "CALL") not in cache, f"Untried fallback expiry {exp} must not be cached as disabled"


def test_strategy_get_quotes_batch_matches_serial_get_quote_for_untraded_option_with_traded_siblings(
    monkeypatch, tmp_path
):
    """Batch prefetch in Strategy.get_quotes() must mark prefetched contracts speculative so
    an untraded option's synthetic quote matches serial get_quote() instead of switching to the
    volatility smile because sibling strikes were preloaded in the same call.
    """
    expiry = date(2025, 1, 17)
    spot = 600.0
    t_now = _NY_TZ.localize(datetime(2024, 12, 2, 10, 30))
    trade_utc = "2024-12-02T15:00:00Z"
    now_utc = "2024-12-02T15:30:00Z"
    stock_rows = {
        "SPY": [
            (trade_utc, spot, spot + 0.5, spot - 0.5, spot, 100_000),
            (now_utc, spot, spot + 0.5, spot - 0.5, spot, 100_000),
        ]
    }
    neighbor_vols = {
        575.0: 34.0,
        577.0: 28.0,
        579.0: 14.0,  # nearest neighbor: low IV
        581.0: 32.0,
        583.0: 36.0,
        585.0: 40.0,
    }
    days_then = (expiry - date(2024, 12, 2)).days + 0.25
    option_rows = {}
    for k, vol in neighbor_vols.items():
        px = round(float(BS([spot, k, 0.0, days_then], volatility=vol).putPrice), 2)
        option_rows[f"SPY250117P{int(k * 1000):08d}"] = [(trade_utc, px, px + 0.05, max(0.01, px - 0.05), px, 20)]

    strikes = sorted(list(neighbor_vols.keys()) + [580.0])
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    untraded = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=580.0, right="put", underlying_asset=spy)
    siblings = [
        Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=k, right="put", underlying_asset=spy)
        for k in sorted(neighbor_vols.keys())
    ]

    class _Strat(Strategy):
        is_backtesting = True

        def __init__(self, b):
            self.broker = b
            self._name = "test"
            self.logger = None
            self.parameters = {}
            self.sleeptime = "1M"
            self.quote_asset = Asset("USD", asset_type="forex")

        def get_datetime(self):
            return self.broker.data_source._datetime

        def log_message(self, *_a, **_kw):
            pass

    def _fresh_strat(tag):
        src = _alpaca_source(
            monkeypatch, tmp_path / tag, start=datetime(2024, 12, 2), end=datetime(2024, 12, 5), timestep="minute"
        )
        src._option_client = _RecordingOptionClient(option_rows)
        src._stock_client = _RecordingStockClient(stock_rows)
        src._datetime = t_now
        months = src._state("_option_contract_months", dict)
        for m in (date(2024, 12, 1), date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1)):
            months[("SPY", m)] = [(expiry, "PUT", s, "SPY") for s in strikes] if m == date(2025, 1, 1) else []
        src._remember_listed_contracts({
            "UnderlyingSymbol": "SPY",
            "Chains": {"PUT": {expiry.isoformat(): strikes}, "CALL": {}},
        })
        return _Strat(BacktestingBroker(data_source=src)), src

    serial_strat, _ = _fresh_strat("serial_quote")
    serial_q = serial_strat.get_quote(untraded)
    assert serial_q is not None and serial_q.price is not None

    batch_strat, batch_src = _fresh_strat("batch_quote")
    batch_quotes = batch_strat.get_quotes([untraded] + siblings)
    batch_q = batch_quotes[untraded]
    assert batch_q is not None and batch_q.price is not None
    assert batch_q.price == pytest.approx(serial_q.price, rel=1e-12, abs=1e-12)
    assert batch_q.bid == pytest.approx(serial_q.bid, rel=1e-12, abs=1e-12)
    assert batch_q.ask == pytest.approx(serial_q.ask, rel=1e-12, abs=1e-12)
    assert len(batch_src._option_client.requests) == 1, batch_src._option_client.requests



