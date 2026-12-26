"""Targeted offline unit tests closing coverage gaps in lumibot/components/options_helper.py."""

from __future__ import annotations

import logging
import warnings
from datetime import date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting
from lumibot.brokers.broker import Broker
from lumibot.components.options_helper import OptionMarketEvaluation, OptionsHelper
from lumibot.entities import Asset, Order, Quote
from lumibot.strategies.strategy import Strategy


# ---------------------------------------------------------------------------
# Reusable offline fakes
# ---------------------------------------------------------------------------

class _ThetaDataBacktestingPandas:
    """Fake class whose __name__ triggers ThetaData backtesting paths."""

    def __init__(self, *, timestep="minute", prefetch_fn=None, quote_fn=None):
        self._timestep = timestep
        self._quote_fn = quote_fn
        self.option_quote_fallback_allowed = False
        if prefetch_fn is not None:
            self.prefetch_option_bars = prefetch_fn

    def get_quote(self, asset, quote=None, exchange=None, snapshot_only=False):
        if self._quote_fn is not None:
            return self._quote_fn(asset, snapshot_only=snapshot_only)
        return None


_ThetaDataBacktestingPandas.__name__ = "ThetaDataBacktestingPandas"


def _make_strategy(
    *,
    is_backtesting: bool = False,
    data_source=None,
    option_source=None,
    now=None,
    sleeptime=None,
    parameters=None,
    last_price_fn=None,
    quote_fn=None,
    greeks_fn=None,
    chains_fn=None,
):
    strat = SimpleNamespace()
    strat.is_backtesting = is_backtesting
    strat.sleeptime = sleeptime
    strat.parameters = parameters if parameters is not None else {}
    strat.vars = SimpleNamespace()
    strat.risk_free_rate = 0.04
    strat.logger = logging.getLogger("test_options_helper_gaps")
    strat.messages = []
    strat.log_message = Mock(side_effect=lambda msg, color=None: strat.messages.append((msg, color)))
    strat.get_datetime = Mock(return_value=now)
    strat.get_last_price = Mock(side_effect=last_price_fn) if last_price_fn else Mock(return_value=None)
    strat.get_quote = Mock(side_effect=quote_fn) if quote_fn else Mock(return_value=None)
    strat.get_greeks = Mock(side_effect=greeks_fn) if greeks_fn else Mock(return_value=None)
    strat.get_chains = Mock(side_effect=chains_fn) if chains_fn else Mock(return_value={})
    strat.create_order = Mock(
        side_effect=lambda asset, qty, side, **kw: Order("test_strat", asset, qty, side)
    )
    strat.submit_orders = Mock(return_value=[])

    if data_source is None:
        data_source = SimpleNamespace(option_quote_fallback_allowed=False)
    broker = SimpleNamespace(
        IS_BACKTESTING_BROKER=is_backtesting,
        data_source=data_source,
        option_source=option_source,
    )
    strat.broker = broker
    return strat


def _make_direct_alpaca_helper(*, last_price_fn=None, now=datetime(2025, 6, 2, 10, 0)):
    """Build an OptionsHelper wired to an un-overridden Strategy + AlpacaBacktesting instance."""
    strat = object.__new__(Strategy)
    strat._name = "direct_alpaca_test"
    strat.is_backtesting = True
    strat._risk_free_rate = 0.05
    strat.parameters = {}
    strat.vars = SimpleNamespace()
    strat.logger = logging.getLogger("test_direct_alpaca")
    strat.log_message = Mock()
    strat.get_datetime = Mock(return_value=now)

    src = object.__new__(AlpacaBacktesting)
    src.option_quote_fallback_allowed = False
    if last_price_fn is not None:
        src.get_last_price = last_price_fn

    broker = SimpleNamespace(
        IS_BACKTESTING_BROKER=True,
        data_source=src,
        option_source=src,
    )
    strat.broker = broker
    return OptionsHelper(strat), strat, src, broker


def _make_batch_greeks_helper(calculate_greeks_many_fn):
    """Build an OptionsHelper eligible for _batch_greeks_for_snapshot."""
    class _CleanStrategy(Strategy):
        pass

    class _CleanBroker(Broker):
        IS_BACKTESTING_BROKER = True
        _get_balances_at_broker = lambda self, *a, **kw: (0, 0, 0)
        _get_stream_object = lambda self: None
        _modify_order = lambda self, *a, **kw: None
        _parse_broker_order = lambda self, *a, **kw: None
        _pull_broker_all_orders = lambda self: []
        _pull_broker_order = lambda self, *a, **kw: None
        _pull_position = lambda self, *a, **kw: None
        _pull_positions = lambda self, *a, **kw: []
        _register_stream_events = lambda self: None
        _run_stream = lambda self: None
        _submit_order = lambda self, *a, **kw: None
        cancel_order = lambda self, *a, **kw: None
        get_historical_account_value = lambda self: {}

    strat = object.__new__(_CleanStrategy)
    strat.is_backtesting = True
    strat._risk_free_rate = 0.03
    strat.log_message = Mock()
    strat.get_datetime = Mock(return_value=datetime(2025, 6, 2, 10, 0))

    broker = object.__new__(_CleanBroker)
    broker.data_source = SimpleNamespace(calculate_greeks_many=calculate_greeks_many_fn)
    broker.option_source = None
    strat.broker = broker
    return OptionsHelper(strat), strat, broker


# ---------------------------------------------------------------------------
# 1. Logging, Prefetching, Option Contract Cache, Live Quote Batching
# ---------------------------------------------------------------------------

def test_detail_handles_logger_exception():
    strat = _make_strategy()
    bad_logger = Mock()
    bad_logger.isEnabledFor.side_effect = RuntimeError("logger boom")
    strat.logger = bad_logger
    helper = OptionsHelper(strat)
    # Must swallow logger exceptions without raising
    helper._detail(False, "quiet message")


def test_prefetch_option_contracts_exception_paths():
    prefetch = Mock(side_effect=RuntimeError("prefetch boom"))
    ds = SimpleNamespace(prefetch_option_bars=prefetch)
    strat = _make_strategy(is_backtesting=True, data_source=ds)
    strat.get_datetime.side_effect = RuntimeError("clock boom")
    helper = OptionsHelper(strat)
    underlying = Asset("AAPL", asset_type="stock")

    helper._prefetch_option_contracts(underlying, date(2025, 7, 18), "call", [100.0, 105.0])
    prefetch.assert_called_once()


def test_option_contract_unhashable_and_cache_eviction():
    strat = _make_strategy()
    helper = OptionsHelper(strat)
    helper._OPTION_CONTRACT_CACHE_LIMIT = 1
    underlying = Asset("AAPL", asset_type="stock")
    exp = date(2025, 7, 18)

    # First cached entry
    opt1 = helper._option_contract(underlying, exp, 100.0, "call")
    # Second triggers cache clear because len(cache) >= 1
    opt2 = helper._option_contract(underlying, exp, 105.0, "call")
    assert opt1.strike == 100.0
    assert opt2.strike == 105.0
    assert len(helper._option_contracts) == 1

    # Unhashable key element triggers TypeError path (still constructs option via unhashable proxy)
    class _UnhashableAsset:
        __hash__ = None
        symbol = "AAPL"
        asset_type = Asset.AssetType.STOCK

    bad_underlying = _UnhashableAsset()
    opt3 = helper._option_contract(bad_underlying, exp, 110.0, "call")
    assert opt3.strike == 110.0


def test_prefetch_option_quotes_non_rate_limit_error():
    class _LiveStrategy(Strategy):
        pass

    strat = object.__new__(_LiveStrategy)
    strat.log_message = Mock()
    ds = SimpleNamespace(get_quotes=Mock(side_effect=RuntimeError("network blip")))
    strat.broker = SimpleNamespace(IS_BACKTESTING_BROKER=False, option_source=ds, data_source=ds)

    helper = OptionsHelper(strat)
    helper._prefetch_option_quotes(Asset("SPY", asset_type="stock"), date(2025, 7, 18), "call", [500.0])
    assert helper._quote_batch is None


# ---------------------------------------------------------------------------
# 2. _coerce_price, has_actionable_price, Direct Alpaca Path, _mark_from_quote
# ---------------------------------------------------------------------------

def test_coerce_price_and_has_actionable_price_edge_cases():
    flags, notes = [], []
    assert OptionsHelper._coerce_price(None, "bid", flags, notes) is None
    assert "bid_missing" in flags

    assert OptionsHelper._coerce_price(Decimal("2.25"), "ask", flags, notes) == pytest.approx(2.25)

    assert OptionsHelper._coerce_price(0.0, "bid", flags, notes) is None
    assert "bid_non_positive" in flags
    assert OptionsHelper._coerce_price(-1.5, "ask", flags, notes) is None
    assert "ask_non_positive" in flags

    assert OptionsHelper.has_actionable_price(None) is False
    bad_eval = OptionMarketEvaluation(
        bid=None,
        ask=None,
        last_price=None,
        spread_pct=None,
        has_bid_ask=False,
        spread_too_wide=False,
        missing_bid_ask=True,
        missing_last_price=True,
        buy_price="bad",  # type: ignore[arg-type]
        sell_price="bad",  # type: ignore[arg-type]
        used_last_price_fallback=False,
        max_spread_pct=None,
        data_quality_flags=[],
    )
    assert OptionsHelper.has_actionable_price(bad_eval) is False


def test_direct_alpaca_source_and_mark_edge_cases():
    # Exception during broker property access
    class _BrokenBroker:
        data_source = SimpleNamespace()
        option_source = None

        @property
        def IS_BACKTESTING_BROKER(self):
            raise RuntimeError("boom")

    strat_bad = _make_strategy()
    strat_bad.broker = _BrokenBroker()
    helper_bad = OptionsHelper(strat_bad)
    assert helper_bad._direct_alpaca_last_price_source() is None

    # Eligible direct Alpaca path
    calls = {"n": 0}

    def _alpaca_last_price(opt, quote=None, exchange=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("read error")
        if calls["n"] == 2:
            return "not-a-number"
        return 3.5

    helper, strat, src, _ = _make_direct_alpaca_helper(last_price_fn=_alpaca_last_price)
    assert helper._quote_already_checked_last_price(cache_key=None) is True

    opt_a = Asset("AAPL", asset_type="option", expiration=date(2025, 7, 18), strike=150.0, right="call")
    # 1) source.get_last_price raises
    assert helper._get_option_mark_from_quote(opt_a, snapshot=True) == (None, None, None)

    # 2) non-numeric raw price + missing checked set re-initialized
    helper.__dict__["_per_bar_option_mark_checked_last_price"] = None
    assert helper._get_option_mark_from_quote(opt_a, snapshot=True) == (None, None, None)
    assert (opt_a, True) in helper._per_bar_option_mark_checked_last_price

    # 3) valid numeric price on a different strike
    opt_b = Asset("AAPL", asset_type="option", expiration=date(2025, 7, 18), strike=155.0, right="call")
    assert helper._get_option_mark_from_quote(opt_b, snapshot=True) == (3.5, None, None)

    # 4) instance-level get_quote override disables direct Alpaca path
    src.get_quote = lambda *a, **kw: None
    assert helper._direct_alpaca_last_price_source() is None

    # 5) _mark_from_quote with bid-only quote
    bid_only = Quote(asset=opt_b, bid=1.75, ask=None, price=None)
    assert helper._mark_from_quote(("bid_only", False), bid_only) == (1.75, 1.75, None)


# ---------------------------------------------------------------------------
# 3. find_next_valid_option
# ---------------------------------------------------------------------------

def test_find_next_valid_option_cooldowns_chains_and_empty_strikes():
    underlying = Asset("NVDA", asset_type="stock")
    exp = date(2025, 7, 18)
    now = datetime(2025, 6, 2, 10, 0)

    # 1) get_datetime raises + empty chains returns None
    strat = _make_strategy(is_backtesting=False)
    strat.get_datetime.side_effect = RuntimeError("clock fail")
    helper = OptionsHelper(strat)
    assert helper.find_next_valid_option(underlying, 100.0, exp, "call", chains={}) is None

    # 2) Active cooldown on search_key returns None immediately
    strat2 = _make_strategy(is_backtesting=True, now=now)
    helper2 = OptionsHelper(strat2)
    helper2._valid_option_search_cooldown = {("NVDA", exp, "CALL"): now + timedelta(days=3)}
    assert helper2.find_next_valid_option(underlying, 100.0, exp, "call") is None

    # 3) invalid_expiries + per-expiry cooldown + non-dict chains object + empty strikes non-theta fallback
    exp2 = date(2025, 7, 25)
    exp3 = date(2025, 8, 1)

    class _WeirdChains:
        def strikes(self, _e, _s):
            raise RuntimeError("no strikes method")

        def get(self, key, default=None):
            if key == "Chains":
                return {
                    "CALL": {
                        exp.strftime("%Y-%m-%d"): [],
                        exp2.strftime("%Y-%m-%d"): [],
                        exp3.strftime("%Y-%m-%d"): [],
                    }
                }
            return default

    strat3 = _make_strategy(
        is_backtesting=True,
        now=now,
        sleeptime="1D",
        parameters={"max_option_spread_pct": "not-a-float"},
    )
    helper3 = OptionsHelper(strat3)
    helper3.non_existing_expiry_dates = [{"underlying_asset_symbol": "NVDA", "expiry": exp}]
    helper3._valid_option_search_cooldown = {("NVDA", exp2, "CALL"): now + timedelta(days=2)}
    helper3._default_chain_max_expiration_date = Mock(side_effect=RuntimeError("hint fail"))

    # Non-theta fallback returns requested strike option for exp3
    opt = helper3.find_next_valid_option(underlying, 120.0, exp, "call", chains=_WeirdChains())
    assert opt is not None
    assert opt.expiration == exp3
    assert opt.strike == 120.0

    # Non-numeric rounded_underlying_price with empty strikes appends non_existing_expiry_dates
    helper3._valid_option_search_cooldown.clear()
    helper3.non_existing_expiry_dates.clear()
    chains_empty = {"Chains": {"CALL": {exp.strftime("%Y-%m-%d"): []}}}
    res = helper3.find_next_valid_option(underlying, "bad", exp, "call", chains=chains_empty)  # type: ignore[arg-type]
    assert res is None
    assert {"underlying_asset_symbol": "NVDA", "expiry": exp} in helper3.non_existing_expiry_dates

    # Strikes containing only None triggers `if not strikes_sorted`
    helper3._valid_option_search_cooldown.clear()
    helper3.non_existing_expiry_dates.clear()
    chains_none = {"Chains": {"CALL": {exp.strftime("%Y-%m-%d"): [None]}}}
    res2 = helper3.find_next_valid_option(underlying, 100.0, exp, "call", chains=chains_none)
    assert res2 is None
    assert {"underlying_asset_symbol": "NVDA", "expiry": exp} in helper3.non_existing_expiry_dates


def test_find_next_valid_option_theta_empty_strikes_and_daily_cadence():
    underlying = Asset("AAPL", asset_type="stock")
    exp = date(2025, 7, 18)
    now = datetime(2025, 6, 2, 10, 0)

    # A) Theta backtest + empty strikes: snapshot=True misses, snapshot=False returns valid bid/ask
    ds = _ThetaDataBacktestingPandas(timestep="day")
    strat = _make_strategy(
        is_backtesting=True,
        data_source=ds,
        now=now,
        parameters={"max_option_spread_pct": 0.2},
    )
    helper = OptionsHelper(strat)
    # 1st attempt: snapshot=True -> None, snapshot=False -> mark only (no bid/ask) -> rejected by max_spread_pct
    helper._get_option_mark_from_quote = Mock(
        side_effect=[(None, None, None), (2.0, None, None)]
    )
    chains_empty = {"Chains": {"CALL": {exp.strftime("%Y-%m-%d"): []}}}
    assert helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains_empty) is None

    # 2nd attempt: snapshot=True -> None, snapshot=False -> None -> rejected
    helper._valid_option_search_cooldown.clear()
    helper.non_existing_expiry_dates.clear()
    helper._get_option_mark_from_quote = Mock(side_effect=[(None, None, None), (None, None, None)])
    assert helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains_empty) is None

    # 3rd attempt: snapshot=True -> None, snapshot=False -> good bid/ask -> returns option
    helper._valid_option_search_cooldown.clear()
    helper.non_existing_expiry_dates.clear()
    helper._get_option_mark_from_quote = Mock(side_effect=[(None, None, None), (2.0, 1.95, 2.05)])
    opt = helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains_empty)
    assert opt is not None and opt.strike == 150.0

    # B) Theta daily cadence with strikes list exercising every filter branch
    chains = {"Chains": {"CALL": {exp.strftime("%Y-%m-%d"): [150.0, 151.0, 152.0, 153.0, 154.0]}}}
    helper._valid_option_search_cooldown.clear()
    helper.non_existing_expiry_dates.clear()
    # Strike 150: both snapshots None -> skip
    # Strike 151: snapshot=True returns mark without bid/ask -> skip (max_spread_pct set)
    # Strike 152: mid <= 0 (-1.0, 1.0) -> skip
    # Strike 153: wide spread (1.0, 2.0) -> skip
    # Strike 154: tight spread (2.0, 2.1) -> win!
    helper._get_option_mark_from_quote = Mock(
        side_effect=[
            (None, None, None), (None, None, None),  # 150
            (2.0, None, None),                        # 151
            (1.0, -1.0, 1.0),                         # 152
            (1.5, 1.0, 2.0),                          # 153
            (2.05, 2.0, 2.1),                         # 154
        ]
    )
    opt_daily = helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains)
    assert opt_daily is not None and opt_daily.strike == 154.0

    # C) Daily cadence with max_spread_pct=None accepts mark-only strike immediately
    strat.parameters = {}
    helper._valid_option_search_cooldown.clear()
    helper._get_option_mark_from_quote = Mock(return_value=(1.2, None, None))
    opt_nospread = helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains)
    assert opt_nospread is not None and opt_nospread.strike == 150.0

    # D) Daily cadence all strikes fail -> sets per-expiry cooldown and search_key cooldown
    helper._valid_option_search_cooldown.clear()
    helper._get_option_mark_from_quote = Mock(return_value=(None, None, None))
    assert helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains) is None
    assert ("AAPL", exp, "CALL") in helper._valid_option_search_cooldown

    # E) Daily cadence with current_dt=None (no cooldown written)
    strat.get_datetime = Mock(return_value=None)
    helper._valid_option_search_cooldown.clear()
    assert helper.find_next_valid_option(underlying, 150.0, exp, "call", chains=chains) is None
    assert helper._valid_option_search_cooldown == {}


def test_find_next_valid_option_index_fastpath_and_theta_intraday_edges():
    spx = Asset("SPX", asset_type="index")
    exp = date(2025, 7, 18)
    now = datetime(2025, 6, 2, 10, 0)
    chains = {"Chains": {"CALL": {exp.strftime("%Y-%m-%d"): [5000.0, 5010.0, 5020.0]}}}

    # Index fast-path edge branches: None price, <= 0 price, far distance > 5%, raising get_last_price
    ds = _ThetaDataBacktestingPandas(timestep="minute")

    class _BadSleepStrategy:
        is_backtesting = True
        parameters = {"max_spread_pct": 0.1}
        broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=ds, option_source=None)
        logger = logging.getLogger("test_bad_sleep")

        @property
        def sleeptime(self):
            raise RuntimeError("bad sleeptime")

        def get_datetime(self):
            return now

        def log_message(self, msg, color=None):
            pass

        def get_last_price(self, asset):
            return self._price_fn(asset)

    strat = _BadSleepStrategy()
    for price_fn in [
        lambda _: None,
        lambda _: 0.0,
        lambda _: 2000.0,  # >5% away from 5000
        Mock(side_effect=RuntimeError("price boom")),
    ]:
        strat._price_fn = price_fn
        helper = OptionsHelper(strat)
        # Exercise intraday theta scan with bid=None, mid<=0, and wide spread (saw_any_mark_price=True)
        helper._get_option_mark_from_quote = Mock(
            side_effect=[
                (1.5, None, None),   # bid/ask missing
                (1.0, -1.0, 1.0),    # mid <= 0
                (1.5, 1.0, 2.0),     # wide spread
            ]
        )
        assert helper.find_next_valid_option(spx, 5000.0, exp, "call", chains=chains) is None

    # _is_index_like_underlying raising in max_expirations_to_try (612) and intraday max_strikes_to_try (807)
    strat._price_fn = lambda _: 5000.0
    helper_err = OptionsHelper(strat)
    # Calls: 1) _default_chain_max_expiration_date (578) -> raise, 2) max_expirations_to_try (612) -> raise,
    # 3) index fast-path check (718) -> False, 4) intraday max_strikes_to_try (807) -> raise
    helper_err._is_index_like_underlying = Mock(
        side_effect=[RuntimeError("e1"), RuntimeError("e2"), False, RuntimeError("e4")]
    )
    helper_err._get_option_mark_from_quote = Mock(return_value=(None, None, None))
    assert helper_err.find_next_valid_option(spx, 5000.0, exp, "call", chains=chains) is None


# ---------------------------------------------------------------------------
# 4. Expiry normalization, Chain expirations, Snapshots, Batch Greeks
# ---------------------------------------------------------------------------

def test_normalize_to_trading_expiry_and_get_chain_expirations(monkeypatch):
    # datetime -> Friday, Saturday -> Friday, Sunday -> Friday, invalid -> unchanged
    assert OptionsHelper._normalize_to_trading_expiry(datetime(2025, 7, 18, 12, 0)) == date(2025, 7, 18)
    assert OptionsHelper._normalize_to_trading_expiry(date(2025, 7, 19)) == date(2025, 7, 18)  # Sat
    assert OptionsHelper._normalize_to_trading_expiry(date(2025, 7, 20)) == date(2025, 7, 18)  # Sun
    assert OptionsHelper._normalize_to_trading_expiry("not-a-date") == "not-a-date"  # type: ignore[arg-type]

    # Put side & unrecognized side & invalid date key
    chains = {"Chains": {"PUT": {"2025-07-18": [100], "bad-date": [100]}, "OTHER": {"2025-07-25": [100]}}}
    assert OptionsHelper._get_chain_expirations(chains=chains, side="put") == [date(2025, 7, 18)]
    assert OptionsHelper._get_chain_expirations(chains=chains, side="other") == [date(2025, 7, 25)]

    # chains.get raises
    class _BrokenGet:
        def get(self, *a, **kw):
            raise RuntimeError("get failed")

    assert OptionsHelper._get_chain_expirations(chains=_BrokenGet(), side="call") == []

    # Fallback strptime when _normalise_expiry cannot be imported
    import lumibot.entities.chains as chains_mod

    monkeypatch.delattr(chains_mod, "_normalise_expiry", raising=False)
    res = OptionsHelper._get_chain_expirations(
        chains={"Chains": {"CALL": {"2025-08-15": [100], "invalid": [100]}}},
        side="call",
    )
    assert res == [date(2025, 8, 15)]


def test_option_chain_snapshot_price_strikes_and_batch_greeks():
    underlying = Asset("SPY", asset_type="stock")
    exp = date(2025, 7, 18)

    # Empty chains -> []
    strat = _make_strategy()
    helper = OptionsHelper(strat)
    assert helper.get_option_chain_snapshot(underlying, exp, "call", chains={}) == []
    assert helper._price_strikes(underlying, exp, "call", [], 500.0) == []

    # _price_strikes with quote mark present, get_last_price raising, and non-dict cached greeks
    opt_500 = helper._option_contract(underlying, exp, 500.0, "call")
    opt_505 = helper._option_contract(underlying, exp, 505.0, "call")
    helper._get_option_mark_from_quote = Mock(
        side_effect=[(5.0, 4.9, 5.1), (None, None, None)]
    )
    strat.get_last_price = Mock(side_effect=RuntimeError("no last price"))
    helper._per_bar_greeks_cache[(opt_500, 500.0, 5.0)] = None  # non-dict cached entry
    helper.get_delta_for_strike = Mock(return_value=0.5)
    rows = helper._price_strikes(underlying, exp, "call", [500.0, 505.0], 500.0)
    assert len(rows) == 2
    assert rows[0]["price"] == 5.0 and rows[0]["implied_volatility"] is None
    assert rows[1]["price"] is None

    # _batch_greeks_for_snapshot: happy path, empty todo, exception, empty response
    many_mock = Mock(return_value=[{"delta": 0.52, "implied_volatility": 0.25}])
    b_helper, _, _ = _make_batch_greeks_helper(many_mock)
    b_helper._batch_greeks_for_snapshot([(500.0, opt_500, 5.0, 4.9, 5.1)], 500.0)
    assert b_helper._per_bar_greeks_cache[(opt_500, 500.0, 5.0)]["delta"] == 0.52

    # Second call has todo empty (already cached) -> does not invoke many again
    b_helper._batch_greeks_for_snapshot([(500.0, opt_500, 5.0, 4.9, 5.1)], 500.0)
    assert many_mock.call_count == 1

    # Exception in calculate_greeks_many swallowed
    many_err = Mock(side_effect=RuntimeError("vec greeks boom"))
    b_helper2, _, _ = _make_batch_greeks_helper(many_err)
    b_helper2._batch_greeks_for_snapshot([(505.0, opt_505, 3.0, None, None)], 500.0)
    assert (opt_505, 500.0, 3.0) not in b_helper2._per_bar_greeks_cache

    # Empty list returned from calculate_greeks_many
    many_empty = Mock(return_value=[])
    b_helper3, _, _ = _make_batch_greeks_helper(many_empty)
    b_helper3._batch_greeks_for_snapshot([(505.0, opt_505, 3.0, None, None)], 500.0)
    assert (opt_505, 500.0, 3.0) not in b_helper3._per_bar_greeks_cache


# ---------------------------------------------------------------------------
# 5. get_strike_deltas (fast-path BS seed, binary-walk fallback, legacy full scan)
# ---------------------------------------------------------------------------

def test_get_strike_deltas_validation_and_fastpath_variants():
    underlying = Asset("SPY", asset_type="stock")
    exp = date(2025, 7, 18)
    strikes_100 = [float(100 + i) for i in range(100)]

    # 1) underlying_price is None -> {}
    strat = _make_strategy(last_price_fn=lambda _: None)
    helper = OptionsHelper(strat)
    assert helper.get_strike_deltas(underlying, exp, strikes_100, "call") == {}

    # 2) Large strike list: bad right, bad vars -> falls back to parameters; out-of-range target_delta
    strat2 = _make_strategy(
        last_price_fn=lambda a: 150.0 if a == underlying else 2.0,
        greeks_fn=lambda opt, underlying_price=None, asset_price=None: {"delta": 0.4},
    )
    strat2.vars = SimpleNamespace(target_call_delta="bad-float", target_put_delta="bad-float")
    strat2.parameters = {"target_call_delta": "bad-param", "target_put_delta": 1.5}
    helper2 = OptionsHelper(strat2)
    # right="weird" with >=80 strikes hits var_name="" (1116->1119, 1121->1136) before Asset validates right
    with pytest.raises(ValueError):
        helper2.get_strike_deltas(underlying, exp, strikes_100, "weird")

    # Out-of-range put target_delta (1.5) and bad param for call -> target_delta stays None -> full scan
    res_bad_call = helper2.get_strike_deltas(underlying, exp, strikes_100, "call")
    assert len(res_bad_call) == 100
    res_bad_put = helper2.get_strike_deltas(underlying, exp, strikes_100, "put")
    assert len(res_bad_put) == 100

    # 3) parameters supplies valid target_call_delta:
    #    (a) single unique strike falls through to legacy scan (1148->1335)
    #    (b) list with non-numeric item skips bad value (1144-1145)
    strat3 = _make_strategy(
        last_price_fn=lambda a: 150.0 if a == underlying else 2.0,
        greeks_fn=lambda opt, underlying_price=None, asset_price=None: {"delta": 0.3},
    )
    strat3.parameters = {"target_call_delta": 0.3}
    helper3 = OptionsHelper(strat3)
    res_single = helper3.get_strike_deltas(underlying, exp, [150.0] * 85, "call")
    assert 150.0 in res_single
    res_mixed = helper3.get_strike_deltas(underlying, exp, ["bad"] + strikes_100, "call")  # type: ignore[arg-type]
    assert len(res_mixed) > 0


def test_get_strike_deltas_bs_seed_and_binary_walk_paths():
    underlying = Asset("SPY", asset_type="stock")
    exp = date(2025, 7, 18)
    strikes_100 = [float(100 + i) for i in range(100)]

    def _mono_delta(strike):
        # Strictly decreasing from 0.99 at 100 to 0.00 at 199
        return max(0.0, min(1.0, (199.0 - strike) / 100.0))

    # A) BS seed with get_datetime returning date, some None deltas, start_idx == 0
    strat = _make_strategy(
        last_price_fn=lambda _: 100.0,
        now=date(2025, 6, 18),
    )
    strat.parameters = {"target_call_delta": 0.98}  # pushes estimate below 100 -> start_idx == 0
    helper = OptionsHelper(strat)
    helper._is_index_like_underlying = Mock(side_effect=RuntimeError("idx fail"))

    def _delta_some_none(_u, _p, s, _e, _r):
        if s == 100.0:
            return None
        return _mono_delta(s)

    helper.get_delta_for_strike = Mock(side_effect=_delta_some_none)
    out = helper.get_strike_deltas(underlying, exp, strikes_100, "call")
    assert out[100.0] is None
    assert 101.0 in out

    # B) get_datetime raises (uses date.today()) + BS neighborhood all None -> falls through to binary walk
    future_exp = date.today() + timedelta(days=30)
    strat2 = _make_strategy(last_price_fn=lambda _: 150.0)
    strat2.get_datetime = Mock(side_effect=RuntimeError("no clock"))
    strat2.parameters = {"target_call_delta": 0.30}
    helper2 = OptionsHelper(strat2)
    # First 9 calls (neighborhood around estimate ~156) return None, then binary walk resolves;
    # midpoint 149 also returns None so offset scan resolves at 148 and walks to target strike.
    call_count = {"n": 0}

    def _walk_delta(_u, _p, s, _e, _r):
        call_count["n"] += 1
        if call_count["n"] <= 9:
            return None
        if s == 149.0:
            return None
        # Make target 0.30 live at strike 175 (outside BS neighborhood around ~156)
        return max(0.0, min(1.0, (205.0 - s) / 100.0))

    helper2.get_delta_for_strike = Mock(side_effect=_walk_delta)
    out2 = helper2.get_strike_deltas(underlying, future_exp, strikes_100, "call")
    assert any(v is not None and abs(v - 0.30) <= 0.02 for v in out2.values())

    # C) target_delta outside (0.01, 0.99) skips BS seed -> direct binary walk hitting exact delta & lo > hi
    strat3 = _make_strategy(last_price_fn=lambda _: 150.0, now=datetime(2025, 6, 18, 10, 0))
    strat3.parameters = {"target_call_delta": 0.005}
    helper3 = OptionsHelper(strat3)
    # Exact match at midpoint strike 196.0 (delta=0.005 -> hits break at line 1315)
    helper3.get_delta_for_strike = Mock(
        side_effect=lambda _u, _p, s, _e, _r: 0.005 if s == 196.0 else _mono_delta(s)
    )
    out3 = helper3.get_strike_deltas(underlying, exp, strikes_100, "call")
    assert out3[196.0] == 0.005

    # D) Binary walk where midpoint AND all +/-5 offsets are None -> breaks with best_idx=None
    strat4 = _make_strategy(last_price_fn=lambda _: 150.0, now=datetime(2025, 6, 18, 10, 0))
    strat4.parameters = {"target_call_delta": 0.005}
    helper4 = OptionsHelper(strat4)
    helper4.get_delta_for_strike = Mock(return_value=None)
    out4 = helper4.get_strike_deltas(underlying, exp, strikes_100, "call")
    assert all(v is None for v in out4.values())

    # E) Exception inside BS estimate calc (bad expiry type) + exception inside BS neighborhood block
    strat5 = _make_strategy(last_price_fn=lambda _: 150.0, now=datetime(2025, 6, 18, 10, 0))
    strat5.parameters = {"target_call_delta": 0.50}
    helper5 = OptionsHelper(strat5)
    helper5.get_delta_for_strike = Mock(side_effect=lambda _u, _p, s, _e, _r: _mono_delta(s))
    # Expiry string causes (expiry - as_of) to fail -> strike_estimate=None -> binary walk runs & finishes lo>hi
    out5 = helper5.get_strike_deltas(underlying, "2025-07-18", strikes_100, "call")  # type: ignore[arg-type]
    assert len(out5) > 0

    # Exception inside neighborhood try block falls back to binary walk
    strat6 = _make_strategy(last_price_fn=lambda _: 150.0, now=datetime(2025, 6, 18, 10, 0))
    strat6.parameters = {"target_call_delta": 0.50}
    helper6 = OptionsHelper(strat6)
    flaky_n = {"n": 0}

    def _flaky_delta(_u, _p, s, _e, _r):
        flaky_n["n"] += 1
        if flaky_n["n"] == 1:
            raise RuntimeError("neighborhood boom")
        return _mono_delta(s)

    helper6.get_delta_for_strike = Mock(side_effect=_flaky_delta)
    out6 = helper6.get_strike_deltas(underlying, exp, strikes_100, "call")
    assert len(out6) > 0


def test_get_strike_deltas_legacy_full_scan_all_branches(caplog):
    underlying = Asset("AAPL", asset_type="stock")
    exp = date(2025, 7, 18)

    # Empty strikes
    strat = _make_strategy(last_price_fn=lambda _: 150.0)
    helper = OptionsHelper(strat)
    assert helper.get_strike_deltas(underlying, exp, [], "call") == {}

    # Full scan covering: quote price present, last_price fallback, last_price raising,
    # get_greeks TypeError fallback (2-arg), greeks None, DEBUG logging, stop_greater_than, stop_less_than
    def _quote_mark(opt, snapshot=False):
        if opt.strike == 140.0:
            return (12.0, 11.9, 12.1)
        return (None, None, None)

    def _last_price(asset):
        if asset == underlying:
            return 150.0
        if asset.strike == 145.0:
            raise RuntimeError("no last price")
        return 5.0

    def _two_arg_greeks(option, underlying_price=None):
        if option.strike == 150.0:
            return None
        return {"delta": {140.0: 0.75, 155.0: 0.45, 160.0: 0.20}[option.strike]}

    strat2 = _make_strategy(last_price_fn=_last_price, greeks_fn=_two_arg_greeks)
    helper2 = OptionsHelper(strat2)
    helper2._get_option_mark_from_quote = Mock(side_effect=_quote_mark)

    with caplog.at_level(logging.DEBUG, logger="lumibot.components.options_helper"):
        # stop_greater_than hits on strike 140 (delta 0.75 >= 0.7)
        d_gt = helper2.get_strike_deltas(
            underlying, exp, [140.0, 145.0, 150.0, 155.0, 160.0], "call", stop_greater_than=0.70
        )
        assert d_gt == {140.0: 0.75}

        # stop_less_than skips 145 (price fail) and 150 (greeks None), stops at 160 (delta 0.20 <= 0.25)
        d_lt = helper2.get_strike_deltas(
            underlying, exp, [145.0, 150.0, 155.0, 160.0], "call", stop_less_than=0.25
        )
        assert d_lt == {155.0: 0.45, 160.0: 0.20}


# ---------------------------------------------------------------------------
# 6. get_delta_for_strike, Theta daily check, Model/IV/BS helpers, _walk_strikes, find_strike_for_delta
# ---------------------------------------------------------------------------

def test_get_delta_for_strike_and_theta_daily_and_model_iv_helpers(caplog):
    underlying = Asset("AAPL", asset_type="stock")
    exp = date(2025, 7, 18)

    # get_delta_for_strike edge cases: bad underlying_price string, negative last_price, raising last_price,
    # DEBUG logs, cached greeks hit, non-dict greeks mapping
    class _GreeksMapping:
        def get(self, key, default=None):
            return 0.42 if key == "delta" else default

    strat = _make_strategy(
        last_price_fn=Mock(side_effect=[-2.0, RuntimeError("boom"), 3.0]),
        greeks_fn=lambda opt, underlying_price=None, asset_price=None: _GreeksMapping(),
    )
    helper = OptionsHelper(strat)
    with caplog.at_level(logging.DEBUG, logger="lumibot.components.options_helper"):
        assert helper.get_delta_for_strike(underlying, "bad", 150.0, exp, "call") is None  # type: ignore[arg-type]
        helper._per_bar_delta_cache.clear()
        assert helper.get_delta_for_strike(underlying, 150.0, 150.0, exp, "call") is None
        helper._per_bar_delta_cache.clear()
        assert helper.get_delta_for_strike(underlying, 150.0, 150.0, exp, "call") == pytest.approx(0.42)

        # Pre-populated greeks cache hit skips get_greeks
        opt_cached = helper._option_contract(underlying, exp, 155.0, "call")
        helper._per_bar_option_mark_cache[(opt_cached, True)] = (2.5, 2.4, 2.6)
        helper._per_bar_greeks_cache[(opt_cached, 150.0, 2.5)] = {"delta": 0.33, "implied_volatility": 0.25}
        assert helper.get_delta_for_strike(underlying, 150.0, 155.0, exp, "call") == pytest.approx(0.33)

    # _is_theta_option_backtest with None data_source
    strat_no_ds = _make_strategy(is_backtesting=True)
    strat_no_ds.broker.data_source = None
    assert OptionsHelper(strat_no_ds)._is_theta_option_backtest() is False

    # _is_theta_option_daily_backtest: all branches
    assert OptionsHelper(_make_strategy(is_backtesting=False))._is_theta_option_daily_backtest() is False

    theta_min = _ThetaDataBacktestingPandas(timestep="minute")
    strat_th_d = _make_strategy(is_backtesting=True, data_source=theta_min, sleeptime="1D")
    assert OptionsHelper(strat_th_d)._is_theta_option_daily_backtest() is True

    theta_day = _ThetaDataBacktestingPandas(timestep="day")
    strat_th_ts = _make_strategy(is_backtesting=True, data_source=theta_day, sleeptime="1M")
    assert OptionsHelper(strat_th_ts)._is_theta_option_daily_backtest() is True

    class _ExplodingTheta:
        @property
        def _timestep(self):
            raise RuntimeError("ts fail")

    _ExplodingTheta.__name__ = "ThetaDataBacktestingPandas"

    class _ExplodingSleepStrat:
        is_backtesting = True
        broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=_ExplodingTheta(), option_source=None)

        @property
        def sleeptime(self):
            raise RuntimeError("sleep fail")

        def log_message(self, *a, **kw):
            pass

    assert OptionsHelper(_ExplodingSleepStrat())._is_theta_option_daily_backtest() is False

    # _normalize_target_delta_for_right: negative CALL delta
    assert helper._normalize_target_delta_for_right(-0.35, "CALL") == pytest.approx(0.35)

    # _model_delta_for_strike: invalid inputs and overflow exception
    assert OptionsHelper._model_delta_for_strike(
        underlying_price=0.0, strike=100.0, t_years=0.1, sigma=0.2, is_call=True
    ) is None
    assert OptionsHelper._model_delta_for_strike(
        underlying_price=100.0, strike=100.0, t_years=1e-320, sigma=1e-320, is_call=True
    ) is None
    class _ExplodingFloat(float):
        def __truediv__(self, other):
            raise ZeroDivisionError("boom")

    assert OptionsHelper._model_delta_for_strike(
        underlying_price=_ExplodingFloat(100.0), strike=100.0, t_years=0.1, sigma=0.2, is_call=True
    ) is None

    # _select_strike_by_model_delta: empty list, _is_index_like_underlying error, all invalid strikes
    assert (
        helper._select_strike_by_model_delta(
            underlying_asset=underlying,
            underlying_price=150.0,
            expiry=exp,
            option_type="CALL",
            target_delta=0.3,
            candidate_strikes=[],
            as_of=None,
        )
        is None
    )
    helper._is_index_like_underlying = Mock(side_effect=RuntimeError("boom"))
    assert (
        helper._select_strike_by_model_delta(
            underlying_asset=underlying,
            underlying_price=150.0,
            expiry=exp,
            option_type="CALL",
            target_delta=0.3,
            candidate_strikes=[-10.0, 0.0],
            as_of=None,
        )
        is None
    )

    # _as_of_date exception fallback
    strat.get_datetime = Mock(side_effect=RuntimeError("no dt"))
    assert helper._as_of_date() == date.today()

    # _normalize_observed_iv: all branches
    assert helper._normalize_observed_iv(0.0) is None
    assert helper._normalize_observed_iv(float("nan")) is None
    assert helper._normalize_observed_iv(350.0) is None
    assert helper._normalize_observed_iv(0.01) is None  # < 0.05
    # Disambiguation in [1.0, 3.0]: iv=2.5 (could be 250% decimal or 2.5% pct)
    # Near-ITM call with observed delta ~0.99 matches low vol (2.5% -> 0.025, then rejected < 0.05)
    assert (
        helper._normalize_observed_iv(
            2.5,
            underlying_price=110.0,
            strike=100.0,
            t_years=0.25,
            is_call=True,
            observed_delta=0.9999,
        )
        is None
    )
    # High vol case where d_dec matches better (sigma stays 1.5)
    assert helper._normalize_observed_iv(
        1.5,
        underlying_price=100.0,
        strike=150.0,
        t_years=0.5,
        is_call=True,
        observed_delta=0.45,
    ) == pytest.approx(1.5)
    # Disambiguation exception (bad observed_delta)
    assert helper._normalize_observed_iv(
        1.5,
        underlying_price=100.0,
        strike=100.0,
        t_years=0.5,
        is_call=True,
        observed_delta="bad",
    ) == pytest.approx(1.5)

    # _iv_dte_bucket: None expiry and non-positive years
    assert helper._iv_dte_bucket(None) is None
    helper._years_to_expiry = Mock(return_value=0.0)
    assert helper._iv_dte_bucket(exp) is None

    # _record_observed_iv: bad observed_delta, invalid sigma, bucket=None, empty symbol
    assert helper._record_observed_iv(underlying, "call", {"implied_volatility": 0.0}, observed_delta="bad") is None
    assert helper._record_observed_iv(underlying, "call", {"implied_volatility": 0.30}, expiry=None, observed_delta="bad") == pytest.approx(0.30)
    assert helper._last_observed_iv[("AAPL", "CALL")] == pytest.approx(0.30)
    assert helper._record_observed_iv("", "call", {"implied_volatility": 0.30}, expiry=None) == pytest.approx(0.30)

    # _risk_free_rate_decimal out of bounds
    strat.risk_free_rate = 5.0
    assert helper._risk_free_rate_decimal() == 0.0

    # _bs_strike_for_delta invalid inputs & exception
    assert OptionsHelper._bs_strike_for_delta(100.0, 0.25, 0.0, True, 0.5) is None
    assert OptionsHelper._bs_strike_for_delta(100.0, 1e-320, 1e-320, True, 0.5) is None
    assert OptionsHelper._bs_strike_for_delta(100.0, 10000.0, 100.0, True, 0.5) is None  # OverflowError

    # _seed_sigma_for_delta_walk: bucket=None (right hit & None fallback), empty sym, _is_index_like error
    assert helper._seed_sigma_for_delta_walk(underlying, None, True) == pytest.approx(0.30)
    helper._last_observed_iv.pop(("AAPL", "CALL"), None)
    assert helper._seed_sigma_for_delta_walk(underlying, None, True) == pytest.approx(0.30)
    helper._last_observed_iv.clear()
    assert helper._seed_sigma_for_delta_walk(Asset("", asset_type="stock"), None, True) == pytest.approx(0.35)

    # _delta_walk_start when _bs_strike_for_delta returns None (target_delta=0.0)
    idx = helper._delta_walk_start(underlying, 150.0, exp, True, 0.0, [100.0, 150.0, 200.0])
    assert idx == 1

    # _closest_delta_strike with empty strikes
    assert helper._closest_delta_strike(underlying, 150.0, exp, "call", [], 0.3) == (None, None)


def test_walk_strikes_adaptive_hop_and_sparse_expiry_paths():
    underlying = Asset("SPY", asset_type="stock")
    exp = date(2025, 9, 19)
    now = datetime(2025, 6, 2, 10, 0)
    strikes = [float(50 + 5 * i) for i in range(40)]  # 50..245

    # 1) Unpriced deep-OTM center -> hops toward ATM -> lands on ATM band and finds valid strike
    strat = _make_strategy(now=now)
    helper = OptionsHelper(strat)
    # Non-float delta on one strike, None on deep OTM, valid only around ATM (150)
    def _sparse_delta(_u, _p, s, _e, _r):
        if s == 200.0:
            return "not-a-float"
        if 145.0 <= s <= 155.0:
            return {145.0: 0.60, 150.0: 0.50, 155.0: 0.40}[s]
        return None

    helper.get_delta_for_strike = Mock(side_effect=_sparse_delta)
    # Seed start at index 35 (far OTM, strike 225) so hop moves toward ATM (strike 150)
    helper._delta_walk_start = Mock(return_value=35)
    best_strike, best_delta = helper._walk_strikes(
        underlying, 150.0, exp, "call", strikes, 0.45, loud=True, is_call=True
    )
    assert best_strike == 150.0 or best_strike == 155.0

    # 2) Extreme tail ref_delta (< 0.0005) triggers band-edge IV jump (line 2051-2063)
    helper2 = OptionsHelper(_make_strategy(now=now))
    helper2._delta_walk_start = Mock(return_value=30)  # strike 200
    # At center=30 (200), delta=0.0001 (too tiny -> skips ref_delta IV jump, goes to edge_idx=b_lo)
    # At edge_idx=b_lo, delta=0.05 with observed IV=0.25 -> BS jump computes strike ~165 (< b_lo)
    def _tail_delta(_u, _p, s, _e, _r):
        if s >= 200.0:
            return 0.0001
        if s == strikes[30 - helper2._DELTA_WALK_BAND]:
            return 0.05
        # True linear-ish curve near target 0.30 around strike 160
        return max(0.01, min(0.99, (210.0 - s) / 150.0))

    helper2.get_delta_for_strike = Mock(side_effect=_tail_delta)
    helper2._observed_iv_for_option = Mock(return_value=0.25)
    best_s2, _ = helper2._walk_strikes(
        underlying, 150.0, exp, "call", strikes, 0.30, loud=False, is_call=True
    )
    assert best_s2 is not None

    # 3) Band-edge returns None (2047->2065) and extreme tail d_edge (2051->2065) and k_iv None (2035->2043, 2060->2065)
    helper3 = OptionsHelper(_make_strategy(now=now))
    helper3._delta_walk_start = Mock(return_value=30)
    helper3.get_delta_for_strike = Mock(side_effect=lambda _u, _p, s, _e, _r: 0.0001 if s == 200.0 else None)
    helper3._walk_strikes(underlying, 150.0, exp, "call", strikes, 0.30, loud=False, is_call=True)

    # k_iv returns None on ref_delta and edge_idx
    helper4 = OptionsHelper(_make_strategy(now=now))
    helper4._delta_walk_start = Mock(return_value=30)
    helper4.get_delta_for_strike = Mock(side_effect=lambda _u, _p, s, _e, _r: 0.02 if s == 200.0 else 0.04)
    helper4._observed_iv_for_option = Mock(return_value=0.25)
    helper4._bs_strike_for_delta = Mock(return_value=None)
    helper4._walk_strikes(underlying, 150.0, exp, "call", strikes, 0.30, loud=False, is_call=True)

    # 4) All strikes unpriced on small chain (remaining_unloaded empty -> 2088->2096)
    helper5 = OptionsHelper(_make_strategy(now=now))
    helper5.get_delta_for_strike = Mock(return_value=None)
    assert helper5._walk_strikes(
        underlying, 150.0, exp, "call", [145.0, 150.0, 155.0], 0.30, loud=False, is_call=True
    ) == (None, None)

    # 5) Unpriced band where next_center is already in loaded (line 2010-2011)
    helper6 = OptionsHelper(_make_strategy(now=now))
    helper6._DELTA_WALK_BAND = 3
    helper6._delta_walk_start = Mock(return_value=0)
    helper6.get_delta_for_strike = Mock(return_value=None)
    # 10 strikes, atm at index 4 (just above b_hi=3), next_center would clamp to 4, then on hop 2 already loaded
    assert helper6._walk_strikes(
        underlying, 70.0, exp, "call", strikes[:10], 0.30, loud=False, is_call=True
    ) == (None, None)


def test_find_strike_for_delta_edge_cases():
    underlying = Asset("AAPL", asset_type="stock")
    exp = date(2025, 7, 18)

    # target_delta=None
    strat = _make_strategy()
    helper = OptionsHelper(strat)
    assert helper.find_strike_for_delta(underlying, 150.0, None, exp, "call") is None  # type: ignore[arg-type]

    # get_chains raises initially, right="other" hits branch 2182->2185, get_datetime raises (now=None)
    strat2 = _make_strategy(
        chains_fn=Mock(side_effect=RuntimeError("chains down")),
        greeks_fn=lambda opt, underlying_price=None, asset_price=None: {"delta": 0.3},
        last_price_fn=lambda _: 2.0,
    )
    strat2.get_datetime = Mock(side_effect=RuntimeError("no dt"))
    helper2 = OptionsHelper(strat2)
    with pytest.raises(ValueError):
        helper2.find_strike_for_delta(underlying, 150.0, 0.3, exp, "other")
    res = helper2.find_strike_for_delta(underlying, 150.0, 0.3, exp, "call")
    assert res is not None

    # chains supplied without expiry -> refreshed get_chains raises, then returns empty strikes
    strat3 = _make_strategy(
        chains_fn=Mock(side_effect=[RuntimeError("refresh err"), {"Chains": {"CALL": {}}}]),
        now=date(2025, 6, 2),
        greeks_fn=lambda opt, underlying_price=None, asset_price=None: {"delta": 0.3},
        last_price_fn=lambda _: 2.0,
    )
    helper3 = OptionsHelper(strat3)
    empty_chains = {"Chains": {"CALL": {"2025-06-20": [150.0]}}}
    assert helper3.find_strike_for_delta(underlying, 150.0, 0.3, exp, "call", chains=empty_chains) is not None
    assert helper3.find_strike_for_delta(underlying, 150.0, 0.3, exp, "call", chains=empty_chains) is not None

    # ThetaData backtest where _select_strike_by_model_delta returns None -> falls back to walk
    # Also triggers warning when underlying_price > 50 and best_strike < 10, and now=None
    theta_ds = _ThetaDataBacktestingPandas(timestep="minute")
    strat4 = _make_strategy(is_backtesting=True, data_source=theta_ds, now=None)
    helper4 = OptionsHelper(strat4)
    helper4._select_strike_by_model_delta = Mock(return_value=None)
    helper4._closest_delta_strike = Mock(return_value=(5.0, 0.30))
    chains_low = {"Chains": {"CALL": {exp.strftime("%Y-%m-%d"): [5.0, 10.0]}}}
    low_strike = helper4.find_strike_for_delta(underlying, 150.0, 0.30, exp, "call", chains=chains_low)
    assert low_strike == 5.0
    assert any("seems too low" in m for m, _ in strat4.messages)


# ---------------------------------------------------------------------------
# 7. _validate_order_list & calculate_multileg_limit_price
# ---------------------------------------------------------------------------

def test_validate_order_list_and_multileg_limit_price_gaps(monkeypatch):
    strat = _make_strategy()
    helper = OptionsHelper(strat)

    # Non-iterable orders
    assert helper._validate_order_list(123, context="ctx") is None  # type: ignore[arg-type]

    # is_buy_order raising exception
    opt = Asset("AAPL", asset_type="option", expiration=date(2025, 7, 18), strike=150.0, right="call")
    bad_side_order = SimpleNamespace(
        asset=opt,
        quantity=1,
        side="buy",
        is_buy_order=Mock(side_effect=RuntimeError("boom")),
        is_sell_order=Mock(return_value=False),
    )
    assert helper._validate_order_list([bad_side_order], context="ctx", require_pricing_attrs=True) is None

    # require_pricing_attrs=False + require_submission_attrs=True with blank side
    blank_side_order = SimpleNamespace(asset=opt, quantity=1, side="   ")
    assert (
        helper._validate_order_list(
            [blank_side_order], context="ctx", require_pricing_attrs=False, require_submission_attrs=True
        )
        is None
    )

    # require_multiplier=True with bad / NaN multiplier
    bad_mult_asset = SimpleNamespace(symbol="AAPL", multiplier="not-num")
    bad_mult_order = SimpleNamespace(
        asset=bad_mult_asset,
        quantity=1,
        side="buy",
        is_buy_order=lambda: True,
        is_sell_order=lambda: False,
    )
    assert helper._validate_order_list([bad_mult_order], context="ctx", require_multiplier=True) is None

    # require_nonzero_quantity with get_multileg_quantity_units raising ValueError
    import lumibot.components.options_helper as oh_mod

    good_order = Order("s", opt, 1, "buy")
    monkeypatch.setattr(oh_mod, "get_multileg_quantity_units", Mock(side_effect=ValueError("bad units")))
    assert (
        helper._validate_order_list([good_order], context="ctx", require_nonzero_quantity=True) is None
    )
    monkeypatch.undo()

    # calculate_multileg_limit_price: non-option asset returns None
    stock_order = Order("s", Asset("AAPL", asset_type="stock"), 1, "buy")
    assert helper.calculate_multileg_limit_price([stock_order], "mid") is None

    # Non-numeric bid/ask quote returns None
    bad_quote = SimpleNamespace(bid="bad", ask="bad")
    strat.get_quote = Mock(return_value=bad_quote)
    assert helper.calculate_multileg_limit_price([good_order], "mid") is None


# ---------------------------------------------------------------------------
# 8. evaluate_option_market, check_option_liquidity, get_order_details
# ---------------------------------------------------------------------------

def test_evaluate_option_market_theta_daily_intraday_and_errors():
    opt = Asset("AAPL", asset_type="option", expiration=date(2025, 7, 18), strike=150.0, right="call")

    # 1) Broken logger + broken sleeptime + broken _timestep + Theta daily fallback with partial snapshot NBBO
    class _BadAttrsStrat:
        is_backtesting = True
        parameters = {}

        @property
        def logger(self):
            raise RuntimeError("logger fail")

        @property
        def sleeptime(self):
            raise RuntimeError("sleep fail")

        def log_message(self, *a, **kw):
            pass

        def get_quote(self, _a):
            return Quote(asset=opt, bid=None, ask=2.10, price=2.0)

        def get_last_price(self, _a):
            return 2.0

    class _BadTsTheta:
        option_quote_fallback_allowed = True

        @property
        def _timestep(self):
            raise RuntimeError("ts fail")

    _BadTsTheta.__name__ = "ThetaDataBacktestingPandas"
    s_bad = _BadAttrsStrat()
    s_bad.broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=_BadTsTheta(), option_source=None)
    h_bad = OptionsHelper(s_bad)
    # Intraday path (is_daily_cadence=False) where quote omits bid and snapshot supplies partial bid
    h_bad._get_option_mark_from_quote = Mock(return_value=(1.9, 1.9, None))
    ev = h_bad.evaluate_option_market(opt)
    assert ev.bid == pytest.approx(1.9) and ev.ask == pytest.approx(2.1)

    # Intraday path where snapshot supplies both bid & ask
    s_bad.get_quote = lambda _a: Quote(asset=opt, bid=None, ask=None, price=None)
    h_bad._get_option_mark_from_quote = Mock(return_value=(2.0, 1.9, 2.1))
    ev2 = h_bad.evaluate_option_market(opt)
    assert ev2.bid == pytest.approx(1.9) and ev2.ask == pytest.approx(2.1)

    # Intraday path where snapshot supplies ask-only
    h_bad._get_option_mark_from_quote = Mock(return_value=(2.1, None, 2.1))
    ev3 = h_bad.evaluate_option_market(opt)
    assert ev3.bid is None and ev3.ask == pytest.approx(2.1)

    # 2) Theta daily cadence: snapshot returns partial (bid=1.8, ask=None), get_quote raises & succeeds
    ds_daily = _ThetaDataBacktestingPandas(timestep="day")
    ds_daily.option_quote_fallback_allowed = True
    strat_d = _make_strategy(is_backtesting=True, data_source=ds_daily, sleeptime="1D")
    strat_d.logger.setLevel(logging.INFO)
    h_d = OptionsHelper(strat_d)
    h_d._get_option_mark_from_quote = Mock(return_value=(1.8, 1.8, None))

    # get_quote raises (should_log_info=True)
    strat_d.get_quote = Mock(side_effect=RuntimeError("quote err"))
    strat_d.get_last_price = Mock(side_effect=RuntimeError("last price err"))
    ev_err = h_d.evaluate_option_market(opt)
    assert ev_err.missing_bid_ask is True

    # get_quote returns ask-only -> merged with snap_bid -> snapshot_nbbo_partial!
    strat_d.get_quote = Mock(return_value=Quote(asset=opt, bid=None, ask=2.2, price=2.0))
    ev_partial = h_d.evaluate_option_market(opt)
    assert ev_partial.bid == pytest.approx(1.8) and ev_partial.ask == pytest.approx(2.2)
    assert "snapshot_nbbo_partial" in ev_partial.data_quality_flags

    # get_quote returns bid-only -> merged with snap_ask
    h_d._get_option_mark_from_quote = Mock(return_value=(2.2, None, 2.2))
    strat_d.get_quote = Mock(return_value=Quote(asset=opt, bid=1.8, ask=None, price=2.0))
    ev_partial2 = h_d.evaluate_option_market(opt)
    assert ev_partial2.bid == pytest.approx(1.8) and ev_partial2.ask == pytest.approx(2.2)

    # Non-theta path: get_quote raises, get_last_price returns None (should_log_info=True)
    ds_fb = SimpleNamespace(option_quote_fallback_allowed=True)
    strat_fb = _make_strategy(is_backtesting=False, data_source=ds_fb)
    strat_fb.logger.setLevel(logging.INFO)
    strat_fb.get_quote = Mock(side_effect=RuntimeError("live quote err"))
    strat_fb.get_last_price = Mock(return_value=None)
    ev_fb = OptionsHelper(strat_fb).evaluate_option_market(opt)
    assert ev_fb.missing_last_price is True

    # Overflow mid=(1e308+1e308)/2 = inf -> spread_pct=None (line 2728)
    huge_quote = Quote(asset=opt, bid=1e308, ask=1e308)
    ev_huge = OptionsHelper(strat_fb).evaluate_option_market(opt, quote=huge_quote)
    assert ev_huge.spread_pct is None

    # Non-finite buy_price clearing (lines 2789-2793) via mocked _coerce_price returning NaN
    h_nan = OptionsHelper(_make_strategy())
    h_nan._coerce_price = Mock(side_effect=[float("nan"), float("nan")])
    ev_nan = h_nan.evaluate_option_market(opt, quote=Quote(asset=opt, bid=1.0, ask=2.0))
    assert ev_nan.buy_price is None and "buy_price_non_finite" in ev_nan.data_quality_flags


def test_check_option_liquidity_and_get_order_details():
    opt = Asset("AAPL", asset_type="option", expiration=date(2025, 7, 18), strike=150.0, right="call")
    stk = Asset("AAPL", asset_type="stock")
    strat = _make_strategy(quote_fn=lambda _a: Quote(asset=opt, bid=1.95, ask=2.05, price=2.0))
    helper = OptionsHelper(strat)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert helper.check_option_liquidity(opt, max_spread_pct=0.2) is True
        assert helper.check_option_liquidity(opt, max_spread_pct=0.2) is True
        assert len(caught) == 1  # warned only once

    opt_order = Order("s", opt, 1, "buy")
    details_opt = helper.get_order_details(opt_order)
    assert details_opt["symbol"] == "AAPL" and details_opt["bid"] == pytest.approx(1.95)

    stk_order = Order("s", stk, 10, "buy")
    details_stk = helper.get_order_details(stk_order)
    assert details_stk["symbol"] == "AAPL" and details_stk["mark_price"] is None


# ---------------------------------------------------------------------------
# 9. Chain helpers & _is_index_like_underlying
# ---------------------------------------------------------------------------

def test_chain_helpers_and_index_like_edge_cases():
    strat = _make_strategy()
    helper = OptionsHelper(strat)
    exp = date(2025, 7, 18)

    # _default_chain_max_expiration_date when asset.symbol raises
    class _BadSymbol:
        @property
        def symbol(self):
            raise RuntimeError("no sym")

        @property
        def asset_type(self):
            raise RuntimeError("no type")

    assert (
        helper._default_chain_max_expiration_date(underlying_asset=_BadSymbol(), min_expiration_date=exp)
        == exp + timedelta(days=60)
    )
    assert OptionsHelper._is_index_like_underlying(_BadSymbol(), None) is False
    assert OptionsHelper._is_index_like_underlying(None, "") is False

    # _chain_hint with max_dt=None and externally deleted _chain_constraints
    with helper._chain_hint(exp, None):
        assert strat.broker.data_source._chain_constraints == {"min_expiration_date": exp}
        delattr(strat.broker.data_source, "_chain_constraints")

    # _extract_strikes_from_chains: OCC +1d, -1d, missing, bad strikes, non-dict
    assert OptionsHelper._extract_strikes_from_chains(
        {"Chains": {"CALL": {"2025-07-19": [100, "bad", -5, 105]}}}, exp, "CALL"
    ) == [100.0, 105.0]
    assert OptionsHelper._extract_strikes_from_chains(
        {"Chains": {"CALL": {"2025-07-17": [95]}}}, exp, "CALL"
    ) == [95.0]
    assert OptionsHelper._extract_strikes_from_chains({"Chains": {"CALL": {}}}, exp, "CALL") == []
    assert OptionsHelper._extract_strikes_from_chains({"Chains": "not-dict"}, exp, "CALL") == []
    assert OptionsHelper._extract_strikes_from_chains(object(), exp, "CALL") == []

    # _expiry_in_chain_map: non-dict, +1d, -1d, miss, bad expiry
    assert OptionsHelper._expiry_in_chain_map(exp, "not-dict") is False
    assert OptionsHelper._expiry_in_chain_map(exp, {"2025-07-19": [100]}) is True
    assert OptionsHelper._expiry_in_chain_map(exp, {"2025-07-17": [100]}) is True
    assert OptionsHelper._expiry_in_chain_map(exp, {"2025-08-01": [100]}) is False
    assert OptionsHelper._expiry_in_chain_map("bad-date", {"2025-07-18": [100]}) is False  # type: ignore[arg-type]

    # _merge_chains_into: all edge cases
    assert OptionsHelper._merge_chains_into("bad", {}) is False
    assert OptionsHelper._merge_chains_into({}, {"Chains": "bad"}) is False
    target = {}
    source = {
        "Chains": {
            "BAD_SIDE": "not-dict",
            "CALL": {"2025-07-18": [100.0, 105.0], "2025-07-25": "not-list"},
        },
        "UnderlyingSymbol": "AAPL",
        "Multiplier": 100,
        "Exchange": "SMART",
    }
    assert OptionsHelper._merge_chains_into(target, source) is True
    assert target["UnderlyingSymbol"] == "AAPL"
    # Merge overlapping strikes (duplicate only -> merged_any False)
    assert OptionsHelper._merge_chains_into(target, {"Chains": {"CALL": {"2025-07-18": [100.0]}}}) is False
    # Merge new strike into existing + mixed unsortable type triggers TypeError fallback
    assert OptionsHelper._merge_chains_into(target, {"Chains": {"CALL": {"2025-07-18": [110.0]}}}) is True
    assert target["Chains"]["CALL"]["2025-07-18"] == [100.0, 105.0, 110.0]
    assert OptionsHelper._merge_chains_into(target, {"Chains": {"CALL": {"2025-07-18": ["weird"]}}}) is True
    assert "weird" in target["Chains"]["CALL"]["2025-07-18"]

    # _ensure_expiry_merged_into_chains: None guard, refresh & merge, hint error, get_chains error, empty refresh
    underlying = Asset("AAPL", asset_type="stock")
    helper._ensure_expiry_merged_into_chains(None, target, target["Chains"]["CALL"], underlying)
    strat.get_chains = Mock(return_value={"Chains": {"CALL": {"2025-09-19": [150.0]}}})
    helper._ensure_expiry_merged_into_chains(date(2025, 9, 19), target, target["Chains"]["CALL"], underlying)
    assert "2025-09-19" in target["Chains"]["CALL"]

    helper._default_chain_max_expiration_date = Mock(side_effect=RuntimeError("hint fail"))
    strat.get_chains = Mock(side_effect=RuntimeError("fetch fail"))
    helper._ensure_expiry_merged_into_chains(date(2025, 10, 17), target, target["Chains"]["CALL"], underlying)

    strat.get_chains = Mock(return_value={})
    helper._ensure_expiry_merged_into_chains(date(2025, 10, 17), target, target["Chains"]["CALL"], underlying)


# ---------------------------------------------------------------------------
# 10. get_expiration_on_or_after_date
# ---------------------------------------------------------------------------

def test_get_expiration_on_or_after_date_validation_caches_and_extended_chains():
    underlying = Asset("AAPL", asset_type="stock")
    strat = _make_strategy(is_backtesting=True, now=date(2025, 6, 2))
    helper = OptionsHelper(strat)

    # Invalid dt type
    with pytest.raises(TypeError):
        helper.get_expiration_on_or_after_date("2025-07-18", {}, "call")  # type: ignore[arg-type]

    # Empty specific chain
    assert helper.get_expiration_on_or_after_date(date(2025, 7, 18), {"Chains": {"CALL": {}}}, "call") is None

    # Chains object with .underlying_symbol, Sunday expiry (-2d), invalid expiry string, uncomparable keys
    class _ChainsWithSym(dict):
        underlying_symbol = "AAPL"

    chains_sym = _ChainsWithSym(
        {
            "Chains": {
                "CALL": {
                    "2025-07-20": [150.0],  # Sunday -> Friday 2025-07-18
                    "not-a-date": [150.0],
                    12345: [150.0],  # uncomparable with str -> chain_fingerprint fallback
                }
            }
        }
    )
    strat.get_quote = Mock(return_value=Quote(asset=underlying, bid=2.0, ask=2.2, price=2.1))
    strat.get_last_price = Mock(return_value=150.0)
    resolved = helper.get_expiration_on_or_after_date(date(2025, 7, 18), chains_sym, "call")
    assert resolved == date(2025, 7, 18)

    # Immediate _expiration_cache hit on identical call
    resolved_cached = helper.get_expiration_on_or_after_date(date(2025, 7, 18), chains_sym, "call")
    assert resolved_cached == date(2025, 7, 18)

    # Horizon cache paths: cached_expiry is None, fingerprint mismatch with exact/+1d/-1d/bad expiry
    chains_base = {"Chains": {"CALL": {"2025-07-18": [150.0], "2025-08-15": [150.0]}}, "UnderlyingSymbol": "AAPL"}
    h_key = ("AAPL", "CALL", 46, False)
    helper._expiration_horizon_cache = {
        h_key: {"expiry": None, "valid_until": date(2025, 6, 10), "chain_fingerprint": (99, None, None)}
    }
    assert helper.get_expiration_on_or_after_date(date(2025, 7, 18), chains_base, "call", underlying_asset=underlying) is None

    # Fingerprint mismatch, exact key present
    helper._expiration_horizon_cache[h_key] = {
        "expiry": date(2025, 7, 18),
        "valid_until": date(2025, 6, 10),
        "chain_fingerprint": (99, None, None),
        "is_fallback": False,
    }
    assert (
        helper.get_expiration_on_or_after_date(date(2025, 7, 18), chains_base, "call", underlying_asset=underlying)
        == date(2025, 7, 18)
    )

    # Fingerprint mismatch, +1d OCC Saturday key present
    chains_sat = {"Chains": {"CALL": {"2025-07-19": [150.0]}}, "UnderlyingSymbol": "AAPL"}
    assert (
        helper.get_expiration_on_or_after_date(date(2025, 7, 18), chains_sat, "call", underlying_asset=underlying)
        == date(2025, 7, 18)
    )

    # Fingerprint mismatch, -1d key present
    chains_thu = {"Chains": {"CALL": {"2025-07-17": [150.0]}}, "UnderlyingSymbol": "AAPL"}
    assert (
        helper.get_expiration_on_or_after_date(date(2025, 7, 18), chains_thu, "call", underlying_asset=underlying)
        == date(2025, 7, 18)
    )

    # Extended chain request: hint error + empty refreshed chains -> returns None
    helper2 = OptionsHelper(_make_strategy(is_backtesting=True, now=datetime(2025, 6, 2, 10, 0)))
    helper2._default_chain_max_expiration_date = Mock(side_effect=RuntimeError("hint boom"))
    helper2.strategy.get_chains = Mock(return_value={})
    chains_old = {"Chains": {"CALL": {"2025-06-20": [150.0]}}, "UnderlyingSymbol": "AAPL"}
    assert (
        helper2.get_expiration_on_or_after_date(
            date(2025, 12, 19), chains_old, "call", underlying_asset=underlying, allow_prior=False
        )
        is None
    )


def test_get_expiration_on_or_after_date_sparse_probes_prefetch_and_deferred_fallback():
    underlying = Asset("AAPL", asset_type="stock")
    now = datetime(2025, 6, 2, 10, 0)

    # 1) Backtest with >8 future expirations, prefetch_option_bars, quote_validation_cache hits,
    #    bad strikes, max_checks exceeded, disabled_until already further out
    expiries = [date(2025, 6, 20) + timedelta(days=7 * i) for i in range(15)]
    call_map = {}
    for i, d in enumerate(expiries):
        if i == 0:
            call_map[d.strftime("%Y-%m-%d")] = []  # empty strikes
        elif i == 1:
            call_map[d.strftime("%Y-%m-%d")] = ["bad"]  # non-numeric strikes
        else:
            call_map[d.strftime("%Y-%m-%d")] = (s for s in [145.0, 150.0, 155.0, 180.0])  # generator

    prefetch_mock = Mock(side_effect=RuntimeError("prefetch err"))
    ds = _ThetaDataBacktestingPandas(timestep="minute", prefetch_fn=prefetch_mock)
    strat = _make_strategy(
        is_backtesting=True,
        data_source=ds,
        now=now,
        last_price_fn=lambda _: -5.0,  # invalid underlying_price -> None
    )
    helper = OptionsHelper(strat)
    # Pre-seed quote_validation_cache: expiry[2] disabled_until
    helper._expiration_quote_validation_cache = {
        ("AAPL", expiries[2], "CALL"): {"disabled_until": date(2025, 6, 10)},
    }
    # Non-backtesting-friendly broken _expiration_cache triggers try/except around cache writes
    helper._expiration_cache = None  # type: ignore[assignment]
    helper._is_index_like_underlying = Mock(side_effect=RuntimeError("idx err"))

    # Use regular lists for chains so repeated lookups work across prefetch + validation loop
    call_map_lists = {
        k: (list(v) if not isinstance(v, list) else v) for k, v in call_map.items()
    }
    chains = {"Chains": {"CALL": call_map_lists}, "UnderlyingSymbol": "AAPL"}
    res = helper.get_expiration_on_or_after_date(
        expiries[0], chains, "call", underlying_asset=underlying
    )
    assert res is None
    prefetch_mock.assert_called_once()

    # 2) Pre-seeded available_from breaks prefetch loop early and returns immediately in validation loop
    helper._expiration_quote_validation_cache = {
        ("AAPL", expiries[2], "CALL"): {"available_from": date(2025, 6, 1)},
    }
    helper._expiration_cache = {}
    helper._expiration_horizon_cache.clear()
    helper._expiration_validation_disabled_until.clear()
    res_avail = helper.get_expiration_on_or_after_date(
        expiries[0], chains, "call", underlying_asset=underlying
    )
    assert res_avail == expiries[2]

    # 3) Index exact-date (0DTE: dt == as_of_date) fast-path with first expiry != dt and second == dt + broken _expiration_cache
    spx = Asset("SPX", asset_type="index")
    strat_idx = _make_strategy(is_backtesting=True, now=datetime(2025, 6, 27, 10, 0))
    helper_idx = OptionsHelper(strat_idx)
    helper_idx._expiration_cache = None  # type: ignore[assignment]
    spx_chains = {"Chains": {"CALL": {"2025-06-20": [5000.0], "2025-06-27": [5000.0]}}, "UnderlyingSymbol": "SPX"}
    assert helper_idx.get_expiration_on_or_after_date(date(2025, 6, 27), spx_chains, "call", underlying_asset=spx) == date(2025, 6, 27)

    # 4) Deferred broker fallback on direct Alpaca backtesting source:
    #    - Case A: expiry 1 defers, expiry 2 succeeds directly -> marks expiry 1 disabled (line 3799-3800)
    #    NOTE: do not override alp_strat.get_last_price on the instance so _direct_alpaca_last_price_source() stays eligible!
    alp_helper, alp_strat, alp_src, _ = _make_direct_alpaca_helper(now=now)
    alp_src.prefetch_option_bars = Mock()
    alp_src.get_last_price = Mock(side_effect=lambda opt, **kw: 2.5 if getattr(opt, "expiration", None) == expiries[3] else None)
    chains_two = {
        "Chains": {
            "CALL": {
                expiries[2].strftime("%Y-%m-%d"): [150.0],
                expiries[3].strftime("%Y-%m-%d"): [150.0],
            }
        },
        "UnderlyingSymbol": "AAPL",
    }
    res_alp = alp_helper.get_expiration_on_or_after_date(
        expiries[2], chains_two, "call", underlying_asset=underlying
    )
    assert res_alp == expiries[3]
    assert "disabled_until" in alp_helper._expiration_quote_validation_cache[("AAPL", expiries[2], "CALL")]

    #    - Case B: all expiries miss direct probe -> deferred broker fallback runs:
    #      expiry 1 raises in snapshot=False, expiry 2 returns quote -> marks expiry 1 disabled & returns expiry 2
    alp_helper2, alp_strat2, alp_src2, _ = _make_direct_alpaca_helper(now=now)
    alp_src2.prefetch_option_bars = Mock()
    alp_src2.get_last_price = Mock(return_value=None)

    def _alp_mark(opt, snapshot=False, _skip_reset=False):
        if snapshot:
            alp_helper2._per_bar_option_mark_checked_last_price.add((opt, True))
            return (None, None, None)
        if opt.expiration == expiries[2]:
            raise RuntimeError("fallback err")
        return (2.0, 1.9, 2.1)

    alp_helper2._get_option_mark_from_quote = Mock(side_effect=_alp_mark)
    res_alp2 = alp_helper2.get_expiration_on_or_after_date(
        expiries[2], chains_two, "call", underlying_asset=underlying
    )
    assert res_alp2 == expiries[3]
    assert "disabled_until" in alp_helper2._expiration_quote_validation_cache[("AAPL", expiries[2], "CALL")]

    # 5) Daily cadence does NOT skip quote validation even when _expiration_validation_disabled_until is set
    ds_daily = _ThetaDataBacktestingPandas(timestep="day")
    strat_d = _make_strategy(is_backtesting=True, data_source=ds_daily, sleeptime="1D", now=now)
    strat_d.get_last_price = Mock(side_effect=RuntimeError("price err"))
    h_d = OptionsHelper(strat_d)
    h_d._expiration_validation_disabled_until["AAPL"] = date(2025, 12, 31)
    # Candidate loop raises exception (3817-3818)
    h_d._get_option_mark_from_quote = Mock(side_effect=RuntimeError("mark err"))
    assert h_d.get_expiration_on_or_after_date(expiries[2], chains_two, "call", underlying_asset=underlying) is None

    # 6) Live mode exceeding max_checks breaks silently (3724->3730) + prior fallback with broken cache
    strat_live = _make_strategy(is_backtesting=False, now=now, last_price_fn=lambda _: 150.0)
    h_live = OptionsHelper(strat_live)
    many_expiries = {
        (date(2025, 6, 20) + timedelta(days=i)).strftime("%Y-%m-%d"): [150.0] for i in range(60)
    }
    assert (
        h_live.get_expiration_on_or_after_date(
            date(2025, 6, 20),
            {"Chains": {"CALL": many_expiries}, "UnderlyingSymbol": "AAPL"},
            "call",
            underlying_asset=underlying,
        )
        is None
    )


# ---------------------------------------------------------------------------
# 11. Spread Order Builders, Executors, and aggregate_portfolio_greeks
# ---------------------------------------------------------------------------

def test_all_spread_builders_executors_and_portfolio_greeks_error():
    underlying = Asset("SPY", asset_type="stock")
    near_exp = date(2025, 7, 18)
    far_exp = date(2025, 8, 15)

    def _quote_fn(asset):
        # Differentiate strikes so debit/credit/even prices can be exercised
        strike = getattr(asset, "strike", 500.0)
        base = max(1.0, (520.0 - strike) / 5.0)
        return Quote(asset=asset, bid=base - 0.1, ask=base + 0.1, price=base)

    strat = _make_strategy(quote_fn=_quote_fn)
    helper = OptionsHelper(strat)

    # build_call_orders success path
    sell_c, buy_c = helper.build_call_orders(underlying, near_exp, 500.0, 1, 5.0)
    assert sell_c is not None and buy_c is not None

    # _determine_multileg_order_type: None, debit (>0), credit (<0), even (==0)
    assert helper._determine_multileg_order_type(None) == "even"  # type: ignore[arg-type]
    assert helper._determine_multileg_order_type(1.25) == "debit"
    assert helper._determine_multileg_order_type(-0.75) == "credit"
    assert helper._determine_multileg_order_type(0.0) == "even"

    # Execute all 8 spread strategies (covering every build_* and execute_* method + execute_orders with limit_type)
    assert helper.execute_call_vertical_spread(underlying, near_exp, 500.0, 505.0, 1, limit_type="mid") is True
    assert helper.execute_put_vertical_spread(underlying, near_exp, 500.0, 495.0, 1, limit_type="best") is True
    assert helper.execute_calendar_spread(underlying, 500.0, near_exp, far_exp, 1, "call", limit_type="fastest") is True
    assert helper.execute_butterfly_spread(underlying, near_exp, 495.0, 500.0, 505.0, 1, "call", limit_type="mid") is True
    assert helper.execute_straddle(underlying, near_exp, 500.0, 1, limit_type="mid") is True
    assert helper.execute_strangle(underlying, near_exp, 495.0, 505.0, 1, limit_type="mid") is True
    assert helper.execute_diagonal_spread(underlying, near_exp, far_exp, 500.0, 505.0, 1, "call", limit_type="mid") is True
    assert helper.execute_ratio_spread(underlying, near_exp, 500.0, 505.0, 1, 2, "call", limit_type="mid") is True
    assert strat.submit_orders.call_count == 8

    # execute_orders when calculate_multileg_limit_price returns None
    strat.get_quote = Mock(return_value=None)
    orders = helper.build_straddle_orders(underlying, near_exp, 500.0, 1)
    assert helper.execute_orders(orders, limit_type="mid") is False

    # aggregate_portfolio_greeks when get_greeks raises an exception
    opt = Asset("SPY", asset_type="option", expiration=near_exp, strike=500.0, right="call", multiplier=100)
    pos = SimpleNamespace(asset=opt, quantity=2)
    strat.get_greeks = Mock(side_effect=RuntimeError("greeks down"))
    agg = helper.aggregate_portfolio_greeks([pos], underlying, include_details=True, underlying_price=500.0)
    assert agg["available"] is False
    assert agg["legs"][0]["error_type"] == "RuntimeError"
