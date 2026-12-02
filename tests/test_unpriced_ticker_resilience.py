"""Backtests survive a held symbol that stops being priceable (delisted, renamed, absent).

Generic platform behavior: no symbol is named in production code and no ticker is
mapped to another. A provider that raises for an unknown symbol must not crash
portfolio valuation, and the same failing lookup must not repeat (often over the
network, with a traceback each time) on every iteration of the same simulated day.
"""

from __future__ import annotations

import datetime
import logging
import threading
from types import SimpleNamespace

import pytest

from lumibot.entities import Asset
from lumibot.strategies.strategy import Strategy
from lumibot.tools.unpriced_lookups import UnpricedLookupCache

DAY_ONE = datetime.datetime(2025, 1, 22, 10, 0, tzinfo=datetime.timezone.utc)
DAY_ONE_LATER = datetime.datetime(2025, 1, 22, 15, 30, tzinfo=datetime.timezone.utc)
DAY_TWO = datetime.datetime(2025, 1, 23, 10, 0, tzinfo=datetime.timezone.utc)


# --- UnpricedLookupCache -----------------------------------------------------------


def test_cache_marks_an_asset_unpriced_for_the_rest_of_the_simulated_day_only():
    cache = UnpricedLookupCache()
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    assert cache.mark_unpriced(asset, DAY_ONE, "no data") is True
    assert cache.mark_unpriced(asset, DAY_ONE_LATER, "no data") is False  # already known today
    assert cache.is_unpriced(asset, DAY_ONE_LATER) is True
    assert cache.reason(asset, DAY_ONE) == "no data"
    # A new simulated day forgets every entry, so the asset is retried.
    assert cache.is_unpriced(asset, DAY_TWO) is False
    assert len(cache) == 0


def test_cache_is_bounded_and_evicts_the_oldest_entry_first():
    cache = UnpricedLookupCache(max_entries=2)
    first, second, third = (Asset(symbol, Asset.AssetType.STOCK) for symbol in ("AAA", "BBB", "CCC"))
    for asset in (first, second, third):
        cache.mark_unpriced(asset, DAY_ONE, "missing")
    assert len(cache) == 2
    assert cache.is_unpriced(first, DAY_ONE) is False
    assert cache.is_unpriced(second, DAY_ONE) is True
    assert cache.is_unpriced(third, DAY_ONE) is True


def test_cache_is_disabled_when_the_simulated_day_is_unknown():
    cache = UnpricedLookupCache()
    asset = Asset("AAA", Asset.AssetType.STOCK)
    assert cache.mark_unpriced(asset, None, "missing") is False
    assert cache.is_unpriced(asset, None) is False


def test_cache_supports_crypto_pairs_and_rejects_an_empty_bound():
    cache = UnpricedLookupCache()
    pair = (Asset("OLDCOIN", Asset.AssetType.CRYPTO), Asset("USD", Asset.AssetType.FOREX))
    cache.mark_unpriced(pair, DAY_ONE.date(), "missing")
    assert cache.is_unpriced(pair, DAY_ONE) is True
    with pytest.raises(ValueError):
        UnpricedLookupCache(max_entries=0)


# --- Strategy._get_price_from_source -----------------------------------------------


class _RaisingSource:
    """A provider that raises for a symbol it no longer knows."""

    def __init__(self, error: Exception | None = None):
        self.error = error or LookupError("no market data for symbol")
        self.calls = 0

    def get_last_price(self, asset, *args, **kwargs):
        self.calls += 1
        raise self.error


class _MissingSource:
    def __init__(self):
        self.calls = 0

    def get_last_price(self, asset, *args, **kwargs):
        self.calls += 1
        return None


def _strategy_stub(broker_datetime=DAY_ONE, *, backtesting=True):
    strategy = Strategy.__new__(Strategy)
    strategy.logger = logging.getLogger("test.unpriced_ticker_resilience")
    strategy.is_backtesting = backtesting
    strategy.broker = SimpleNamespace(datetime=broker_datetime)
    strategy._get_sleeptime_seconds = lambda: 60
    return strategy


def test_hard_lookup_failure_returns_no_price_instead_of_crashing():
    strategy = _strategy_stub()
    source = _RaisingSource()
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    assert Strategy._get_price_from_source(strategy, source, asset) is None
    assert source.calls == 1


def test_hard_lookup_failure_is_not_retried_again_the_same_simulated_day():
    strategy = _strategy_stub()
    source = _RaisingSource()
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    for _ in range(25):
        assert Strategy._get_price_from_source(strategy, source, asset) is None
    assert source.calls == 1

    strategy.broker.datetime = DAY_ONE_LATER
    assert Strategy._get_price_from_source(strategy, source, asset) is None
    assert source.calls == 1

    strategy.broker.datetime = DAY_TWO
    assert Strategy._get_price_from_source(strategy, source, asset) is None
    assert source.calls == 2  # retried on the next simulated day


def test_hard_lookup_failure_is_reported_once_per_asset_per_day(caplog):
    strategy = _strategy_stub()
    source = _RaisingSource()
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    with caplog.at_level(logging.WARNING, logger="test.unpriced_ticker_resilience"):
        for _ in range(10):
            Strategy._get_price_from_source(strategy, source, asset)
    reports = [record for record in caplog.records if "OLDCO" in record.getMessage()]
    assert len(reports) == 1
    assert "no usable price" in reports[0].getMessage()


def test_other_assets_are_still_priced_while_one_asset_is_unpriced():
    strategy = _strategy_stub()
    broken = Asset("OLDCO", Asset.AssetType.STOCK)
    healthy = Asset("LIVECO", Asset.AssetType.STOCK)

    class _MixedSource:
        calls: list[str] = []

        def get_last_price(self, asset, *args, **kwargs):
            self.calls.append(asset.symbol)
            if asset.symbol == broken.symbol:
                raise LookupError("unknown symbol")
            return 42.5

    source = _MixedSource()
    assert Strategy._get_price_from_source(strategy, source, broken) is None
    assert Strategy._get_price_from_source(strategy, source, healthy) == 42.5
    assert Strategy._get_price_from_source(strategy, source, broken) is None
    assert Strategy._get_price_from_source(strategy, source, healthy) == 42.5
    assert source.calls == ["OLDCO", "LIVECO", "LIVECO"]


def test_a_missing_price_is_not_negatively_cached_because_sparse_bars_can_arrive_later():
    strategy = _strategy_stub()
    source = _MissingSource()
    asset = Asset("THINCO", Asset.AssetType.STOCK)
    for _ in range(3):
        assert Strategy._get_price_from_source(strategy, source, asset) is None
    assert source.calls == 3


def test_live_trading_never_uses_the_backtest_negative_cache():
    strategy = _strategy_stub(backtesting=False)
    source = _RaisingSource()
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    with pytest.raises(LookupError):
        Strategy._get_price_from_source(strategy, source, asset)


# --- Strategy._update_portfolio_value ----------------------------------------------


class _PortfolioStrategy(Strategy):
    @property
    def cash(self):
        return float(self._cash)

    def update_broker_balances(self, force_update=False):
        return None


def _portfolio_strategy(source, positions, *, last_known=None):
    strategy = _PortfolioStrategy.__new__(_PortfolioStrategy)
    strategy.is_backtesting = True
    strategy._executor = SimpleNamespace(lock=threading.Lock())
    strategy._name = "unpriced"
    strategy._quote_asset = Asset("USD", Asset.AssetType.FOREX)
    strategy.broker = SimpleNamespace(
        get_tracked_positions=lambda _name: positions,
        data_source=source,
        option_source=None,
        datetime=DAY_ONE,
    )
    strategy.logger = logging.getLogger("test.unpriced_ticker_resilience.portfolio")
    strategy._cash = 1_000.0
    strategy._get_sleeptime_seconds = lambda: 60
    if last_known is not None:
        strategy._last_known_prices = dict(last_known)
    return strategy


def test_portfolio_valuation_completes_with_an_unpriced_holding_at_its_last_real_mark():
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    position = SimpleNamespace(asset=asset, quantity=10, avg_fill_price=80.0)
    source = _RaisingSource()
    strategy = _portfolio_strategy(source, [position], last_known={asset: 95.0})

    assert Strategy._update_portfolio_value(strategy) == pytest.approx(1_000.0 + 10 * 95.0)

    # Later iterations the same day reuse the negative cache instead of re-querying.
    strategy.broker.datetime = DAY_ONE_LATER
    assert Strategy._update_portfolio_value(strategy) == pytest.approx(1_950.0)
    assert source.calls == 1


def test_portfolio_valuation_falls_back_to_the_fill_price_when_no_mark_was_ever_seen():
    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    position = SimpleNamespace(asset=asset, quantity=4, avg_fill_price=50.0)
    strategy = _portfolio_strategy(_RaisingSource(), [position])

    assert Strategy._update_portfolio_value(strategy) == pytest.approx(1_000.0 + 4 * 50.0)


def test_stats_and_tearsheet_export_complete_when_holding_and_benchmark_are_unpriced(tmp_path, monkeypatch):
    """End-to-end backtest completion: an unpriced holding plus a failing benchmark lookup
    must still produce finite stats, CSV/tearsheet export, and zero unhandled exceptions."""
    import lumibot.strategies._strategy as strategy_module

    asset = Asset("OLDCO", Asset.AssetType.STOCK)
    position = SimpleNamespace(asset=asset, quantity=10, avg_fill_price=80.0)
    source = _RaisingSource()
    strategy = _portfolio_strategy(source, [position], last_known={asset: 95.0})
    strategy._stats_list = []
    strategy._stats = None
    strategy._stats_dirty = False
    strategy._stats_file = str(tmp_path / "stats.csv")
    strategy._analysis = {}
    strategy._risk_free_rate = 0.0
    strategy._benchmark_asset = "DELISTED_BENCH"
    strategy._backtesting_start = DAY_ONE
    strategy._backtesting_end = DAY_TWO + datetime.timedelta(days=2)
    strategy._strategy_returns_df = None
    strategy._benchmark_returns_df = None
    strategy.parameters = {}

    # Simulate 3 trading days where the holding stays unpriced and falls back cleanly.
    for offset in range(3):
        sim_dt = DAY_ONE + datetime.timedelta(days=offset)
        strategy.broker.datetime = sim_dt
        pv = Strategy._update_portfolio_value(strategy)
        assert pv == pytest.approx(1_950.0)
        Strategy._append_row(strategy, {"datetime": sim_dt, "portfolio_value": pv, "cash": 1_000.0})

    def _failing_benchmark(*_args, **_kwargs):
        raise LookupError("benchmark symbol delisted")

    monkeypatch.setattr(strategy_module, "get_symbol_returns", _failing_benchmark)

    # _dump_stats populates _strategy_returns_df and _analysis, then fetches benchmark gracefully.
    Strategy._dump_stats(strategy)
    assert strategy._strategy_returns_df is not None
    assert not strategy._strategy_returns_df.empty
    assert strategy._benchmark_returns_df is None
    assert (tmp_path / "stats.csv").is_file()

    # Tearsheet export succeeds gracefully with no benchmark returns.
    captured = {}

    def _fake_create_tearsheet(strategy_returns_df, strat_name, tearsheet_file, benchmark_returns_df, *_args, **_kwargs):
        captured["rows"] = len(strategy_returns_df)
        captured["benchmark"] = benchmark_returns_df
        return strategy_returns_df

    monkeypatch.setattr(strategy_module, "create_tearsheet", _fake_create_tearsheet)
    result = Strategy.tearsheet(
        strategy,
        save_tearsheet=True,
        tearsheet_file=str(tmp_path / "tearsheet.html"),
        show_tearsheet=False,
    )
    assert result is not None
    assert captured["rows"] >= 3
    assert captured["benchmark"] is None

