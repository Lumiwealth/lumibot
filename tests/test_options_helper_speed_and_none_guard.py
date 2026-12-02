"""Regression and speed tests for OptionsHelper None-order guards, daily synthetic quotes,
batched ATM-first expiry validation, and IV-seeded/jumping delta strike selection.
"""

from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import pytz
from alpaca.data.models import BarSet

from lumibot.backtesting import AlpacaBacktesting, BacktestingBroker, PandasDataBacktesting
from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset, Order, Quote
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

    def get_option_bars(self, request):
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
    # First probe on every expiry must be ATM (607.0), never deep-OTM 485.0 / 470.0!
    assert probed[0] == (date(2025, 1, 6), 607.0), probed
    assert all(strike != 485.0 and strike != 470.0 for _, strike in probed), probed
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
            self.loaded.update((str(a.right).upper(), float(a.strike)) for a in assets)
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
        self.priced.append((right, strike))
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
    # Every priced strike was prefetched first
    assert set(strat.priced) <= strat.loaded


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
