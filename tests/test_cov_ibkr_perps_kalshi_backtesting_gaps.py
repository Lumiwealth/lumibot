"""Targeted offline coverage tests for CCXT, Kalshi, Perpetuals, MarketInputEvidence, and IBKR REST backtesting."""

from __future__ import annotations

import builtins
import sqlite3
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

import lumibot.tools.ibkr_helper as ibkr_helper
from lumibot.backtesting import BacktestingBroker, PandasDataBacktesting
from lumibot.backtesting.ccxt_backtesting import CcxtBacktesting
from lumibot.backtesting.interactive_brokers_rest_backtesting import InteractiveBrokersRESTBacktesting
from lumibot.backtesting.kalshi_backtesting import KalshiBacktesting
from lumibot.backtesting.market_input_evidence import (
    MarketInputEvidence,
    _column_raw_values,
    _record_capture_error,
    _scalar,
    _SeenRows,
    _write_csv,
    market_input_batch,
    market_input_deferred_commits,
    write_market_input_evidence,
)
from lumibot.backtesting.perpetuals import dec
from lumibot.data_sources import CcxtBacktestingData
from lumibot.data_sources.kalshi_data import KalshiData
from lumibot.entities import Asset, Bars, ContractSpec, Data, Order, Position, Quote
from lumibot.tools.ibkr_equity_basis import EquityBasisError
from tests.test_backtesting_multileg_unit import _StubStrategy


# ---------------------------------------------------------------------------
# 1. CcxtBacktesting (100% coverage)
# ---------------------------------------------------------------------------


def test_ccxt_backtesting_init_delegates_to_data_source():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    end = datetime(2026, 1, 2, tzinfo=timezone.utc)
    with patch.object(CcxtBacktestingData, "__init__", return_value=None) as mock_init:
        obj = CcxtBacktesting(start, end, exchange_id="binance", enableRateLimit=True)
    assert isinstance(obj, CcxtBacktesting)
    mock_init.assert_called_once_with(obj, start, end, exchange_id="binance", enableRateLimit=True)


# ---------------------------------------------------------------------------
# 2. KalshiBacktesting gaps
# ---------------------------------------------------------------------------


def _kalshi_asset(symbol="KXTEST-26DEC", outcome="yes"):
    return Asset(symbol, asset_type="prediction_contract", outcome=outcome)


def _kalshi_df(timestamps, close=0.55, bid=0.54, ask=0.56, volume=100.0):
    return pd.DataFrame(
        {
            "open": [close] * len(timestamps),
            "high": [close] * len(timestamps),
            "low": [close] * len(timestamps),
            "close": [close] * len(timestamps),
            "bid": [bid] * len(timestamps),
            "ask": [ask] * len(timestamps),
            "volume": [volume] * len(timestamps),
        },
        index=pd.DatetimeIndex(timestamps, tz="UTC"),
    )


class _StubKalshiData:
    def __init__(self, frames=None, metadata=None, search_results=None, event_result=None, raise_search=False, raise_meta=False):
        self.frames = frames or {}
        self.metadata = metadata or {}
        self.search_results = search_results or []
        self.event_result = event_result
        self.raise_search = raise_search
        self.raise_meta = raise_meta
        self.shutdown_called = False
        self._client = MagicMock()

    @staticmethod
    def _validate_asset(asset, quote=None, exchange=None):
        KalshiData._validate_asset(asset, quote, exchange)

    def get_historical_prices(self, asset, length, timestep, start=None, end=None):
        df = self.frames.get(asset)
        if df is None:
            df = pd.DataFrame(columns=["open", "high", "low", "close", "volume"], index=pd.DatetimeIndex([], tz="UTC"))
        return Bars(df, "KALSHI", asset, quote=Asset("USD", "forex"))

    def get_market_metadata(self, asset):
        if self.raise_meta:
            raise RuntimeError("metadata down")
        ticker = asset.symbol if isinstance(asset, Asset) else asset
        return dict(self.metadata.get(ticker, {}))

    def search_markets(self, query=None, limit=20, **kwargs):
        if self.raise_search:
            raise RuntimeError("search down")
        return list(self.search_results)

    def get_event(self, event_id=None, slug=None, **kwargs):
        return self.event_result

    def shutdown(self):
        self.shutdown_called = True


def test_kalshi_init_variants_and_validation_errors():
    start = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
    end = datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc)
    ts = [datetime(2026, 5, 1, 10, 30, tzinfo=timezone.utc)]
    a1 = _kalshi_asset("KX-FILLED")
    a2 = _kalshi_asset("KX-EMPTY")

    stub = _StubKalshiData(
        frames={a1: _kalshi_df(ts)},
        metadata={"KX-FILLED": {"ticker": "KX-FILLED"}, "KX-EMPTY": {"ticker": "KX-EMPTY"}},
    )

    # Validation error branches: negative fee_rate and non-positive balance_precision
    with pytest.raises(ValueError, match="fee rate"):
        KalshiBacktesting(start, end, kalshi_data=stub, fee_rate="-0.01")
    with pytest.raises(ValueError, match="balance precision"):
        KalshiBacktesting(start, end, kalshi_data=stub, balance_precision="0")

    # Preloading via assets= across minute, hour, and day timesteps + empty frame skip + pre-populated metadata
    for timestep, expected_ts in (("minute", "minute"), ("hour", "hour"), ("day", "day")):
        bt = KalshiBacktesting(
            start,
            end,
            assets=[a1, a2],
            kalshi_data=stub,
            market_metadata={"KX-FILLED": {"ticker": "KX-FILLED", "settlement_ts": "2026-05-01T11:30:00Z"}},
            timestep=timestep,
        )
        assert bt._timestep == expected_ts
        assert a1 in bt._frames and a2 in bt._frames
        bt.shutdown()
        assert not stub.shutdown_called

    # Default kalshi_data=None branch with both implicit and explicit env config + owns shutdown
    with patch("lumibot.backtesting.kalshi_backtesting.KalshiData") as mock_kd_cls:
        mock_kd = _StubKalshiData()
        mock_kd_cls.return_value = mock_kd
        mock_kd_cls._history_period = KalshiData._history_period
        mock_kd_cls._utc = KalshiData._utc
        mock_kd_cls._validate_asset = KalshiData._validate_asset
        bt_default = KalshiBacktesting(start, end)
        assert bt_default._owns_kalshi_data is True
        bt_default.shutdown()
        assert mock_kd.shutdown_called is True

        bt_explicit = KalshiBacktesting(start, end, config={"IS_DEMO": True})
        bt_explicit.shutdown()
        assert mock_kd_cls.call_count == 2

    # pandas_data passed as dict with tuple asset key
    d = Data(a1, _kalshi_df(ts), timestep="minute", quote=Asset("USD", "forex"))
    d.asset = (a1, Asset("USD", "forex"))
    bt_dict = KalshiBacktesting(start, end, pandas_data={"k": d}, kalshi_data=stub)
    assert a1 in bt_dict._frames


def test_kalshi_available_ensure_loaded_and_empty_quote():
    start = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
    end = datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc)
    a_empty = _kalshi_asset("KX-NONE")
    a_none_frame = _kalshi_asset("KX-NULL")
    stub = _StubKalshiData(metadata={"KX-NONE": {"ticker": "KX-NONE"}})
    bt = KalshiBacktesting(start, end, kalshi_data=stub, market_metadata={"KX-NONE": {"ticker": "KX-NONE"}})
    bt._datetime = start

    # Empty frame cached via _ensure_loaded without adding Data object
    quote = bt.get_quote(a_empty)
    assert isinstance(quote, Quote)
    assert quote.price is None
    assert bt.get_last_price(a_empty) is None

    # Explicit None in _frames hits _available line 126
    bt._frames[a_none_frame] = None
    assert bt._available(a_none_frame).empty


def test_kalshi_static_helpers_and_filters():
    now = pd.Timestamp("2026-05-01T12:00:00Z")

    # _is_created_by
    assert KalshiBacktesting._is_created_by("not-a-dict", now) is False
    assert KalshiBacktesting._is_created_by({"ticker": "A"}, now) is True
    assert KalshiBacktesting._is_created_by({"open_time": "not-a-timestamp"}, now) is True
    assert KalshiBacktesting._is_created_by({"open_time": "2026-05-01T13:00:00Z"}, now) is False

    # _point_in_time_status
    assert KalshiBacktesting._point_in_time_status({"settlement_ts": "2026-05-01T11:00:00Z"}, now) == "settled"
    assert KalshiBacktesting._point_in_time_status({"settlement_ts": "2026-05-01T13:00:00Z"}, now) == "active"
    assert KalshiBacktesting._point_in_time_status({"settlement_ts": "bad-ts", "close_time": "2026-05-01T11:00:00Z"}, now) == "closed"
    assert KalshiBacktesting._point_in_time_status({"close_time": "bad-ts"}, now) == "active"
    assert KalshiBacktesting._point_in_time_status({"close_time": "2026-05-01T13:00:00Z"}, now) == "active"

    # _close_sort_key
    valid_key = KalshiBacktesting._close_sort_key({"ticker": "A", "close_time": "2026-05-01T13:00:00Z"})
    bad_key = KalshiBacktesting._close_sort_key({"ticker": "B", "close_time": "not-a-date"})
    missing_key = KalshiBacktesting._close_sort_key({"ticker": "C"})
    assert valid_key < bad_key < missing_key

    # _matches_local_filters
    row = {
        "ticker": "KXFED-26MAY",
        "series_ticker": "KXFED",
        "event_ticker": "KXFED-26MAY-EV",
        "category": "Economics",
        "tags": ["Fed", "Rates"],
        "title": "Fed holds steady",
        "subtitle": "May FOMC",
    }
    assert KalshiBacktesting._matches_local_filters("bad") is False
    assert KalshiBacktesting._matches_local_filters({"title": "no ticker"}) is False
    assert KalshiBacktesting._matches_local_filters(row, series_ticker="OTHER") is False
    assert KalshiBacktesting._matches_local_filters(row, event_ticker="OTHER") is False
    assert KalshiBacktesting._matches_local_filters(row, category="Sports") is False
    assert KalshiBacktesting._matches_local_filters(row, tags=["Crypto"]) is False
    assert KalshiBacktesting._matches_local_filters(row, tags="Crypto,Sports") is False
    assert KalshiBacktesting._matches_local_filters(row, tags="Fed") is True
    assert KalshiBacktesting._matches_local_filters(row, query="fed missingterm") is False
    assert KalshiBacktesting._matches_local_filters(row, series_ticker="KXFED", event_ticker="KXFED-26MAY-EV", category="economics", tags=["rates"], query="fed fomc") is True


def test_kalshi_discovery_historical_fallback_events_and_metadata():
    start = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
    end = datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc)

    # Real KalshiData with mocked client to exercise _discover_point_in_time_candidates
    mock_client = MagicMock()
    kd = KalshiData(client=mock_client)
    bt = KalshiBacktesting(
        start,
        end,
        kalshi_data=kd,
        market_metadata={
            "KX-LOCAL-MATCH": {
                "ticker": "KX-LOCAL-MATCH",
                "series_ticker": "KXSER",
                "event_ticker": "KXEV",
                "title": "Target local market",
                "open_time": "2026-04-01T00:00:00Z",
                "close_time": "2026-05-02T00:00:00Z",
            },
            "KX-LOCAL-OTHER": {
                "ticker": "KX-LOCAL-OTHER",
                "series_ticker": "OTHER",
                "title": "Unrelated",
                "open_time": "2026-04-01T00:00:00Z",
                "close_time": "2026-05-02T00:00:00Z",
            },
        },
    )
    bt._datetime = start

    # 1) search_markets raises AND /historical/markets returns a matching + non-matching + invalid row
    with patch.object(kd, "search_markets", side_effect=RuntimeError("boom")):
        mock_client.request.return_value = {
            "markets": [
                "not-a-dict",
                {"ticker": "KX-HIST-NO", "title": "Unrelated archived"},
                {
                    "ticker": "KX-HIST-YES",
                    "series_ticker": "KXSER",
                    "event_ticker": "KXEV",
                    "title": "Target archived market",
                    "open_time": "2026-04-01T00:00:00Z",
                    "close_time": "2026-05-03T00:00:00Z",
                },
            ]
        }
        rows = bt.search_markets(query="target", series_ticker="KXSER", event_ticker="KXEV", limit=10)
        tickers = [r["ticker"] for r in rows]
        assert "KX-LOCAL-MATCH" in tickers
        assert "KX-HIST-YES" in tickers
        assert "KX-HIST-NO" not in tickers

    # 2) /historical/markets raising exception is swallowed cleanly + non-active status delegates directly
    with patch.object(kd, "search_markets", return_value=[{"no_ticker": True}, {"ticker": "KX-SETTLED", "open_time": "2026-04-01T00:00:00Z"}]):
        mock_client.request.side_effect = RuntimeError("archive down")
        # Active scoped call with different cache key hits archive exception branch
        bt._discover_point_in_time_candidates("target", 5, {"series_ticker": "KXSER2"})
        # Non-active status bypasses PIT discovery
        settled = bt.search_markets(query="x", status="settled")
        assert len(settled) == 2

    # 3) get_event branches: non-dict, dict without markets list, dict with mixed/future markets
    with patch.object(kd, "get_event", return_value=None):
        assert bt.get_event(event_id="E1") == {}
    with patch.object(kd, "get_event", return_value={"event_ticker": "E2", "title": "No markets"}):
        assert bt.get_event(event_id="E2") == {"event_ticker": "E2", "title": "No markets"}
    with patch.object(
        kd,
        "get_event",
        return_value={
            "event_ticker": "E3",
            "markets": [
                "bad",
                {"ticker": "KX-FUTURE", "open_time": "2026-06-01T00:00:00Z"},
                {"ticker": "KX-NOW", "open_time": "2026-04-01T00:00:00Z", "yes_bid": 0.4},
            ],
        },
    ):
        ev = bt.get_event(event_id="E3")
        assert [m["ticker"] for m in ev["markets"]] == ["KX-NOW"]

    # 4) get_market_metadata branches: empty/non-str, fetch exception, future open_time
    assert bt.get_market_metadata(None) == {}
    assert bt.get_market_metadata("") == {}
    assert bt.get_market_metadata(123) == {}
    with patch.object(kd, "get_market_metadata", side_effect=RuntimeError("404")):
        assert bt.get_market_metadata("KX-MISSING") == {}
    assert bt.get_market_metadata("KX-FUTURE") == {}
    assert bt.get_prediction_contract_opposite(Asset("AAPL", "stock")) is None


def test_kalshi_validate_order_fill_price_and_lifecycle():
    start = datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc)
    end = datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc)
    yes_asset = _kalshi_asset("KX-VAL", "yes")
    bad_price_asset = _kalshi_asset("KX-BADPX", "yes")
    ts = [datetime(2026, 5, 1, 10, 0, tzinfo=timezone.utc), datetime(2026, 5, 1, 10, 1, tzinfo=timezone.utc)]
    stub = _StubKalshiData(
        frames={
            yes_asset: _kalshi_df(ts, close=0.50, bid=0.48, ask=0.52),
            bad_price_asset: _kalshi_df(ts, close=1.0, bid=1.0, ask=1.0),
        },
        metadata={
            "KX-VAL": {
                "ticker": "KX-VAL",
                "close_time": "2026-05-01T11:00:00Z",
                "settlement_ts": "2026-05-01T11:30:00Z",
                "result": "yes",
            },
            "KX-BADPX": {"ticker": "KX-BADPX", "close_time": "2026-05-01T11:00:00Z"},
            "KX-UNSET": {"ticker": "KX-UNSET", "settlement_ts": "2026-05-01T11:30:00Z"},
            "KX-INVALID-PAYOUT": {
                "ticker": "KX-INVALID-PAYOUT",
                "settlement_ts": "2026-05-01T11:30:00Z",
                "settlement_value_dollars": "1.5",
            },
        },
    )
    bt = KalshiBacktesting(start, end, assets=[yes_asset, bad_price_asset], kalshi_data=stub)
    bt._datetime = ts[1]

    # validate_order error branches
    o_bad_qty = Order("s", yes_asset, 0.005, "buy", order_type=Order.OrderType.MARKET)
    with pytest.raises(ValueError, match="increments of .01"):
        bt.validate_order(o_bad_qty)

    o_stop = Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.STOP, stop_price=0.5)
    with pytest.raises(ValueError, match="no native stop"):
        bt.validate_order(o_stop)

    o_bad_lim = Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.LIMIT, limit_price=1.0)
    with pytest.raises(ValueError, match="between zero and one"):
        bt.validate_order(o_bad_lim)

    o_gtd = Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.LIMIT, limit_price=0.45, time_in_force="gtd")
    with pytest.raises(ValueError, match="good_till_date"):
        bt.validate_order(o_gtd)

    o_red = Order("s", yes_asset, 1, "sell", order_type=Order.OrderType.MARKET, reduce_only=True, time_in_force="gtc")
    with pytest.raises(ValueError, match="time_in_force='ioc'"):
        bt.validate_order(o_red)

    o_post_mkt = Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.MARKET, custom_params={"post_only": True})
    with pytest.raises(ValueError, match="requires a limit order"):
        bt.validate_order(o_post_mkt)

    o_post_cross = Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.LIMIT, limit_price=0.52, custom_params={"post_only": True})
    with pytest.raises(ValueError, match="would cross"):
        bt.validate_order(o_post_cross)

    # Valid non-crossing post_only order passes validate_order
    o_post_ok = Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.LIMIT, limit_price=0.45, custom_params={"post_only": True})
    bt.validate_order(o_post_ok)

    # get_backtest_fill_price branches: invalid price (not 0 < p < 1), non-marketable limit, closed market
    assert bt.get_backtest_fill_price(Order("s", bad_price_asset, 1, "buy", order_type=Order.OrderType.MARKET)) is None
    assert bt.get_backtest_fill_price(Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.LIMIT, limit_price=0.45)) is None
    assert bt.get_backtest_fill_price(Order("s", yes_asset, 1, "sell", order_type=Order.OrderType.LIMIT, limit_price=0.60)) is None
    bt._datetime = datetime(2026, 5, 1, 11, 0, tzinfo=timezone.utc)
    assert bt.get_backtest_fill_price(Order("s", yes_asset, 1, "buy", order_type=Order.OrderType.MARKET)) is None

    # process_backtest_lifecycle: cancel closed order, skip non-prediction position, skip unsettled, skip missing payout, raise bad payout
    broker = MagicMock()
    broker.CASH_SETTLED = "cash_settled"
    strategy = MagicMock()
    strategy.name = "strat"
    strategy.cash = 100.0

    closed_order = Order("strat", yes_asset, 5, "buy", order_type=Order.OrderType.LIMIT, limit_price=0.40)
    open_order = Order("strat", _kalshi_asset("KX-OPEN"), 5, "buy", order_type=Order.OrderType.LIMIT, limit_price=0.40)
    stock_pos = Position("strat", Asset("AAPL", "stock"), 10)
    early_pos = Position("strat", yes_asset, 10)  # settlement_ts is 11:30, now is 11:00
    unset_pos = Position("strat", _kalshi_asset("KX-UNSET"), 10)
    bad_payout_pos = Position("strat", _kalshi_asset("KX-INVALID-PAYOUT"), 10)

    broker.get_active_tracked_orders.return_value = [closed_order, open_order]
    broker.get_tracked_positions.return_value = [stock_pos, early_pos]
    bt._market_metadata["KX-UNSET"] = stub.metadata["KX-UNSET"]
    bt._market_metadata["KX-INVALID-PAYOUT"] = stub.metadata["KX-INVALID-PAYOUT"]

    bt.process_backtest_lifecycle(broker, strategy)
    broker.cancel_order.assert_called_once_with(closed_order)

    # At 11:30: KX-UNSET has no settlement value or result -> skipped; KX-INVALID-PAYOUT -> raises ValueError
    bt._datetime = datetime(2026, 5, 1, 11, 30, tzinfo=timezone.utc)
    broker.get_active_tracked_orders.return_value = []
    broker.get_tracked_positions.return_value = [unset_pos]
    bt.process_backtest_lifecycle(broker, strategy)
    broker._process_trade_event.assert_not_called()

    broker.get_tracked_positions.return_value = [bad_payout_pos]
    with pytest.raises(ValueError, match="between zero and one"):
        bt.process_backtest_lifecycle(broker, strategy)


# ---------------------------------------------------------------------------
# 3. PerpetualAccount gaps
# ---------------------------------------------------------------------------


def _make_perp_env(*, inverse=False, settle="USDT", unit="contracts", budget=1000, extra_datasets=None):
    spec = ContractSpec(
        "BTC",
        "USD" if inverse else settle,
        "BTC" if inverse else settle,
        1 if inverse or unit == "base" else "0.001",
        inverse,
        unit,
    )
    asset = Asset(f"BTC/{spec.quote}:{spec.settle}", "crypto_future", leverage=10, contract_spec=spec)
    quote = Asset(spec.settle, "crypto")
    price_quote = Asset(spec.quote, "crypto")
    dates = pd.date_range("2026-01-01 00:00", periods=8, freq="min", tz="UTC")
    df = pd.DataFrame(
        {"open": 50000.0, "high": 52000.0, "low": 48000.0, "close": 50000.0, "volume": 1000.0},
        index=dates,
    )
    datasets = [Data(asset, df, quote=price_quote, timestep="minute")]
    if extra_datasets:
        datasets.extend(extra_datasets)
    source = PandasDataBacktesting(
        datetime_start=dates[0], datetime_end=dates[-1], pandas_data=datasets, show_progress_bar=False
    )
    source.load_data()
    broker = BacktestingBroker(source)
    strategy = _StubStrategy(broker=broker, quote_asset=quote, budget=budget, analyze_backtest=False)
    return strategy, broker, asset, dates


def test_perpetuals_dec_and_convert_all_branches():
    with pytest.raises(ValueError, match="finite"):
        dec(float("nan"))
    with pytest.raises(ValueError, match="finite"):
        dec("Infinity")

    strategy, broker, asset, dates = _make_perp_env()
    try:
        acct = broker._perpetuals
        # quote -> base via contract price (line 49)
        assert acct.convert(50000, "USDT", "BTC", asset, 50000) == Decimal("1")

        # 3rd currency conversion at current time (forward, reverse, missing)
        broker.data_source.get_last_price = MagicMock(side_effect=[2.5])
        assert acct.convert(10, "ETH", "SOL", asset, 50000) == Decimal("25.0")

        broker.data_source.get_last_price = MagicMock(side_effect=[None, 4.0])
        assert acct.convert(20, "ETH", "SOL", asset, 50000) == Decimal("5")

        broker.data_source.get_last_price = MagicMock(side_effect=[None, None])
        with pytest.raises(ValueError, match="Missing historical currency conversion"):
            acct.convert(20, "ETH", "SOL", asset, 50000)

        # 3rd currency conversion at historical timestamp `at != now`
        broker.data_source._datetime = dates[4]
        at_ts = dates[2]
        hist_df = pd.DataFrame({"close": [2.0, 3.0]}, index=pd.DatetimeIndex([dates[0], dates[1]], tz="UTC"))
        hist_bars = Bars(hist_df, "PANDAS", Asset("ETH", "crypto"), quote=Asset("SOL", "crypto"))

        # forward returns valid bars
        broker.data_source.get_historical_prices = MagicMock(return_value=hist_bars)
        assert acct.convert(10, "ETH", "SOL", asset, 50000, at=at_ts) == Decimal("30.0")

        # forward returns None, reverse returns bars whose bars are not closed by `at` -> raises ValueError
        future_df = pd.DataFrame({"close": [2.0]}, index=pd.DatetimeIndex([dates[3]], tz="UTC"))
        future_bars = Bars(future_df, "PANDAS", Asset("SOL", "crypto"), quote=Asset("ETH", "crypto"))
        broker.data_source.get_historical_prices = MagicMock(side_effect=[None, future_bars])
        with pytest.raises(ValueError, match="Missing historical currency conversion"):
            acct.convert(10, "ETH", "SOL", asset, 50000, at=at_ts)
    finally:
        broker.cleanup_streams()


def test_perpetuals_credit_unrealized_fill_and_reducing_order_guards():
    strategy, broker, asset, dates = _make_perp_env()
    try:
        acct = broker._perpetuals

        # credit non-quote currency: creates new position (line 87) and updates existing
        acct.credit(strategy, "ETH", Decimal("2.5"))
        eth_pos = broker.get_tracked_position(strategy.name, Asset("ETH", "crypto"))
        assert eth_pos is not None and eth_pos.quantity == Decimal("2.5")
        acct.credit(strategy, "ETH", Decimal("1.0"))
        assert broker.get_tracked_position(strategy.name, Asset("ETH", "crypto")).quantity == Decimal("3.5")

        # credit when get_tracked_position returns an object not inside _filled_positions (loop fallthrough 91->exit)
        orphan = Position(strategy.name, Asset("SOL", "crypto"), Decimal("1"))
        with patch.object(broker, "get_tracked_position", return_value=orphan):
            acct.credit(strategy, "SOL", Decimal("2"))
        assert orphan.quantity == Decimal("3")

        # unrealized with seeded position (lots is None): missing avg_fill_price vs explicit avg_fill_price
        seeded_no_avg = Position(strategy.name, asset, Decimal("10"), avg_fill_price=None)
        with pytest.raises(ValueError, match="needs avg_fill_price"):
            acct.unrealized(strategy, seeded_no_avg, 51000)
        seeded_ok = Position(strategy.name, asset, Decimal("10"), avg_fill_price=50000)
        assert acct.unrealized(strategy, seeded_ok, 51000) == Decimal("10")

        # fill with seeded position lacking avg_fill_price -> ValueError (line 138)
        o_buy = strategy.create_order(asset, Decimal("5"), "buy")
        with patch.object(broker, "_position_for_order", return_value=seeded_no_avg):
            with pytest.raises(ValueError, match="needs avg_fill_price"):
                acct.fill(strategy, o_buy, 50000, 5)

        # fill with seeded position having avg_fill_price (line 139) + quantity <= 0 (145) + leverage <= 0 (177)
        with patch.object(broker, "_position_for_order", return_value=seeded_ok):
            with pytest.raises(ValueError, match="positive"):
                acct.fill(strategy, o_buy, 50000, 0)
            o_bad_lev = strategy.create_order(asset, Decimal("5"), "buy", custom_params={"leverage": 0})
            with pytest.raises(ValueError, match="leverage must be positive"):
                acct.fill(strategy, o_bad_lev, 50000, 5)

        # fill reduce_only with no matching position (line 156)
        o_red = strategy.create_order(asset, Decimal("5"), "sell", reduce_only=True)
        with pytest.raises(ValueError, match="no matching position"):
            acct.fill(strategy, o_red, 50000, 5)

        # fill with another asset's mark returning None in cross-collateral check (branch 190->185)
        spec2 = ContractSpec("ETH", "USDT", "USDT", "0.01", False, "contracts")
        asset2 = Asset("ETH/USDT:USDT", "crypto_future", leverage=10, contract_spec=spec2)
        acct.lots[(strategy.name, asset2, None, None)] = [
            acct.lot(asset2, spec2, Decimal("5"), Decimal("3000"), Decimal("10"), "cross", dates[0])
        ]
        with patch.object(broker.data_source, "get_last_price", return_value=None):
            acct.fill(strategy, o_buy, 50000, 5)

        # is_reducing_order all guard branches (lines 229, 231, 233, 237, 240)
        stock_order = strategy.create_order(Asset("AAPL", "stock"), 1, "sell")
        assert acct.is_reducing_order(strategy, stock_order) is False

        o_sell = strategy.create_order(asset, Decimal("5"), "sell")
        o_sell.status = Order.OrderStatus.FILLED
        assert acct.is_reducing_order(strategy, o_sell) is False

        o_weird = strategy.create_order(asset, Decimal("5"), "sell")
        o_weird.status = Order.OrderStatus.OPEN
        o_weird.side = "unknown"
        assert acct.is_reducing_order(strategy, o_weird) is False

        o_no_lots = strategy.create_order(Asset("SOL/USDT:USDT", "crypto_future", contract_spec=spec2), Decimal("1"), "sell")
        o_no_lots.status = Order.OrderStatus.OPEN
        assert acct.is_reducing_order(strategy, o_no_lots) is False

        # Zero-sum lots guard (line 240)
        zero_asset = Asset("DOGE/USDT:USDT", "crypto_future", contract_spec=spec2)
        acct.lots[(strategy.name, zero_asset, None, None)] = [
            {"quantity": Decimal("0"), "price": Decimal("1"), "margin": Decimal("0"), "settle": "USDT", "mode": "cross", "opened_at": dates[0]}
        ]
        o_zero = strategy.create_order(zero_asset, Decimal("1"), "sell")
        o_zero.status = Order.OrderStatus.OPEN
        assert acct.is_reducing_order(strategy, o_zero) is False
    finally:
        broker.cleanup_streams()


def test_perpetuals_events_funding_gaps_liquidation_and_solvency_edges():
    strategy, broker, asset, dates = _make_perp_env(budget=200)
    try:
        acct = broker._perpetuals
        spec = broker.get_contract_spec(asset)
        key = (strategy.name, asset, None, None)

        # Open an isolated position at dates[1]
        broker.data_source._datetime = dates[1]
        order = strategy.create_order(asset, Decimal("20"), "buy", custom_params={"marginMode": "isolated"})
        broker._process_new_order(order)
        broker._execute_filled_order(order, 50000, Decimal("20"), strategy)
        assert key in acct.lots

        # 1) process_events: get_funding_events raises Exception (lines 262-264)
        broker.data_source._datetime = dates[2]
        with patch.object(broker.data_source, "get_funding_events", side_effect=RuntimeError("api err")):
            acct.process_events(strategy, liquidate=False)
        assert any("historical funding unavailable (RuntimeError)" in m for m in broker.backtest_assumptions)

        # 2) process_events with event missing markPrice -> causal mark (not exact) + missing mark (mark is None) + lot opened_at >= at
        broker.data_source._datetime = dates[4]
        events = [
            {"timestamp": dates[1], "fundingRate": "0.001"},  # lot opened_at == dates[1] >= at -> skip lot (line 305)
            {"timestamp": dates[2], "fundingRate": "0.001"},  # mark is None -> omit event (line 296)
            {"timestamp": dates[3], "fundingRate": "0.001"},  # non-exact causal mark (lines 291-293)
        ]
        with (
            patch.object(broker.data_source, "get_funding_events", return_value=events),
            patch.object(
                broker.data_source,
                "get_perpetual_mark",
                side_effect=lambda a, t: (None, True) if t == dates[2] else (Decimal("50000"), False),
            ),
        ):
            acct.process_events(strategy, liquidate=False)
        assert any("causal candle prices" in m for m in broker.backtest_assumptions)
        assert any("without an available historical price omitted" in m for m in broker.backtest_assumptions)

        # 3) _coverage exception (358-359) and report_funding_gaps with first=None + duplicate skip (369, 379)
        with patch.object(broker.data_source, "get_funding_coverage", side_effect=RuntimeError("cov err"), create=True):
            assert acct._coverage(asset) is None
        with patch.object(
            broker.data_source,
            "get_funding_coverage",
            return_value={"source": "stub", "first": None, "last": None, "interval": None},
            create=True,
        ):
            acct.report_funding_gaps(asset, dates[0], dates[2])
            acct.report_funding_gaps(asset, dates[0], dates[2])  # duplicate skipped (line 379)
        assert len(broker.perpetual_funding_unavailable) == 1

        # 4) liquidation_price edge cases: zero qty (line 420) and gap(breach) > 0 (line 427)
        zero_key = (strategy.name, asset, "short", "z")
        acct.lots[zero_key] = [{"quantity": Decimal("0"), "price": Decimal("50000"), "margin": Decimal("10"), "settle": "USDT", "mode": "isolated", "opened_at": dates[0]}]
        assert acct.liquidation_price(zero_key, Decimal("45000"), {}, dates[3], Decimal("10")) == Decimal("45000")
        acct.lots.pop(zero_key)
        assert acct.liquidation_price(key, Decimal("50000"), {}, dates[3], Decimal("1000")) == Decimal("50000")

        # 5) _breaching_positions skips another strategy's key (line 442)
        other_strat_key = ("other_strat", asset, None, None)
        acct.lots[other_strat_key] = [{"quantity": Decimal("1"), "price": Decimal("50000"), "margin": Decimal("10"), "settle": "USDT", "mode": "cross", "opened_at": dates[0]}]

        # 6) is_solvent_at_price: empty lots (488) and cross margin with mixed other positions (511-517)
        assert acct.is_solvent_at_price(strategy, ("missing", asset, None, None), Decimal("50000"), dates[3]) is True

        spec2 = ContractSpec("ETH", "USDT", "USDT", "0.01", False, "contracts")
        asset_cross_1 = Asset("ETH/USDT:USDT", "crypto_future", leverage=10, contract_spec=spec2)
        asset_cross_2 = Asset("SOL/USDT:USDT", "crypto_future", leverage=10, contract_spec=spec2)
        asset_cross_3 = Asset("AVAX/USDT:USDT", "crypto_future", leverage=10, contract_spec=spec2)
        k1 = (strategy.name, asset_cross_1, None, None)
        k2 = (strategy.name, asset_cross_2, None, None)
        k3 = (strategy.name, asset_cross_3, None, None)
        acct.lots[k1] = [acct.lot(asset_cross_1, spec2, Decimal("1"), Decimal("100"), Decimal("10"), "cross", dates[0])]
        acct.lots[k2] = [acct.lot(asset_cross_2, spec2, Decimal("1"), Decimal("100"), Decimal("10"), "isolated", dates[0])]
        acct.lots[k3] = [acct.lot(asset_cross_3, spec2, Decimal("1"), Decimal("100"), Decimal("10"), "cross", dates[0])]

        with patch.object(
            broker.data_source,
            "get_perpetual_mark",
            side_effect=lambda a, t: (None, True) if a == asset_cross_3 else (Decimal("100"), True),
        ):
            assert acct.is_solvent_at_price(strategy, k1, Decimal("100"), dates[3]) is True
        with patch.object(broker.data_source, "get_perpetual_mark", return_value=(Decimal("100"), True)):
            assert acct.is_solvent_at_price(strategy, k1, Decimal("100"), dates[3]) is True

        acct.lots.pop(k1)
        acct.lots.pop(k2)
        acct.lots.pop(k3)

        # 7) should_fill_before_liquidation branches: no pending times (539), non-reducing (541),
        # submitted_at > breach_at (556), TypeError on submitted_at (557-558), bar_open=None (566->571)
        o_buy = strategy.create_order(asset, Decimal("1"), "buy")
        o_buy.status = Order.OrderStatus.OPEN
        o_sell = strategy.create_order(asset, Decimal("5"), "sell")
        o_sell.status = Order.OrderStatus.OPEN

        acct._pending_liquidation_times.pop(strategy.name, None)
        assert acct.should_fill_before_liquidation(strategy, o_sell, fill_price=49000) is True

        acct._pending_liquidation_times[strategy.name] = [dates[4]]
        assert acct.should_fill_before_liquidation(strategy, o_buy, fill_price=49000) is True

        with patch.object(broker.data_source, "get_perpetual_mark", return_value=(Decimal("40000"), True)):
            o_sell._perpetual_submitted_at = dates[5]  # > breach_at
            assert acct.should_fill_before_liquidation(strategy, o_sell, fill_price=49000) is False

            o_sell._perpetual_submitted_at = "incompatible-type"  # TypeError caught
            assert acct.should_fill_before_liquidation(strategy, o_sell, fill_price=49000, bar_open=None) is True

        # 8) _cancel_orders_after_liquidation: inactive order (581), different key (583), non-reduce non-yielded active (586->579)
        o_inactive = strategy.create_order(asset, Decimal("1"), "sell", reduce_only=True)
        o_inactive.status = Order.OrderStatus.FILLED
        o_diff_key = strategy.create_order(asset_cross_1, Decimal("1"), "sell", reduce_only=True)
        o_diff_key.status = Order.OrderStatus.OPEN
        o_normal_active = strategy.create_order(asset, Decimal("1"), "buy")
        o_normal_active.status = Order.OrderStatus.OPEN
        with (
            patch.object(broker, "_between_run_pending_orders", return_value=[o_inactive, o_diff_key, o_normal_active]),
            patch.object(broker, "cancel_order") as mock_cancel,
        ):
            acct._cancel_orders_after_liquidation(strategy, key)
            mock_cancel.assert_not_called()

        # 9) liquidate: duplicate/missing key (line 593) + isolated insurance credit (line 615)
        with (
            patch.object(acct, "_breaching_positions", return_value=([(("gone", asset, None, None), Decimal("40000"), Decimal("20"), {}), (key, Decimal("30000"), Decimal("20"), {"liquidation_fee_rate": "0.05"})], {key: Decimal("44000")})),
        ):
            acct.liquidate(strategy, dates[4])
        assert any("insurance credit" in m for m in broker.backtest_assumptions)

        # 10) process_liquidations early returns (326, 328, 333)
        acct._pending_liquidation_times.pop(strategy.name, None)
        acct.process_liquidations(strategy)  # no times -> line 326

        acct._pending_liquidation_times[strategy.name] = [dates[4], dates[5]]
        acct.lots.pop(other_strat_key, None)
        acct.process_liquidations(strategy)  # no positions -> line 328

        # Position closed on first timestamp triggers break on second timestamp (line 333)
        acct.lots[key] = [acct.lot(asset, spec, Decimal("1"), Decimal("50000"), Decimal("10"), "isolated", dates[0])]
        acct._pending_liquidation_times[strategy.name] = [dates[4], dates[5]]
        with patch.object(acct, "liquidate", side_effect=lambda s, t, **kw: acct.lots.pop(key, None)):
            acct.process_liquidations(strategy)
    finally:
        broker.cleanup_streams()


# ---------------------------------------------------------------------------
# 4. MarketInputEvidence gaps
# ---------------------------------------------------------------------------


def test_market_input_evidence_helpers_and_validation(tmp_path):
    # _scalar: numpy inf (line 45) and non-primitive without .item() (branch 42->44)
    assert _scalar(np.float64(np.inf)) == "inf"
    assert _scalar(Decimal("12.34")) == "12.34"

    # _column_raw_values fallback (lines 72-74): duplicate columns + KeyError from _mgr.iget_values
    dup_df = pd.DataFrame([[1.0, 2.0]], columns=["close", "close"])
    assert len(_column_raw_values(dup_df, ["close"])) == 1

    class _BadMgrFrame:
        columns = pd.Index(["close"])

        class _mgr:
            @staticmethod
            def iget_values(_i):
                raise KeyError("boom")

        def __getitem__(self, col):
            return SimpleNamespace(_values=np.array([1.0]))

    assert len(_column_raw_values(_BadMgrFrame(), ["close"])) == 1

    # _SeenRows.row_iso malformed bytes (line 165) & overlap value mismatch (line 181)
    idx = pd.DatetimeIndex(["2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"])
    f1 = pd.DataFrame({"close": [10.0, 20.0]}, index=idx)
    f2 = pd.DataFrame({"close": [10.0, 25.0]}, index=idx)
    arr1 = [f1["close"].to_numpy()]
    arr2 = [f2["close"].to_numpy()]
    seen = _SeenRows(f1, arr1, bytearray(b"bad,bad2"), np.array([0, 4]), np.array([3, 8]), None)
    assert seen.row_iso(0) is None
    assert seen.overlap(f2, arr2) is None

    # __init__ validation errors (lines 285, 287)
    with pytest.raises(ValueError, match="nonnegative integer"):
        MarketInputEvidence(max_rows=-1)
    with pytest.raises(ValueError, match="nonnegative integer"):
        MarketInputEvidence(max_observations=True)
    with pytest.raises(ValueError, match="must be bounded"):
        MarketInputEvidence(max_cache_rows=None)

    # __init__ sqlite failure cleanup (lines 324-328)
    bad_conn = MagicMock()
    bad_conn.execute.side_effect = sqlite3.OperationalError("disk full")
    with patch("lumibot.backtesting.market_input_evidence.sqlite3.connect", return_value=bad_conn):
        with pytest.raises(sqlite3.OperationalError):
            MarketInputEvidence()
    bad_conn.close.assert_called_once()


def test_market_input_evidence_recording_edges_and_errors(tmp_path):
    ev = MarketInputEvidence(max_cache_rows=2)
    try:
        asset = Asset("AAPL", "stock")
        when = datetime(2026, 1, 2, 10, 0, tzinfo=timezone.utc)

        # _InputRows missing key (228) and _read_records bad table (466)
        with pytest.raises(KeyError):
            _ = ev.rows["missing"]
        with pytest.raises(ValueError, match="Unknown capture table"):
            list(ev._read_records("invalid_table"))

        # _Observations slicing, negative index, out-of-range, missing DB row (247, 251, 258)
        with pytest.raises(IndexError):
            _ = ev.observations[0]
        with pytest.raises(IndexError):
            _ = ev.observations[-1]
        ev._observation_count = 1
        with pytest.raises(IndexError):
            _ = ev.observations[0]
        ev._observation_count = 0

        # _encoded_identity unhashable symbol (493-494) & cache clear at 4096 (498) & _columns_cache clear at 1024 (507)
        unhashable_asset = SimpleNamespace(symbol=["AAPL"], asset_type="stock")
        assert "AAPL" in ev._encoded_identity(unhashable_asset)
        ev._identity_cache = {i: "x" for i in range(4096)}
        ev._encoded_identity(asset)
        assert len(ev._identity_cache) == 1
        ev._columns_cache = {(str(i),): "x" for i in range(1024)}
        ev._encoded_columns(("close",))
        assert len(ev._columns_cache) == 1

        # record() validation branches: non-DatetimeIndex (524-525), unsorted unique/non-unique (534), no market cols (539-540)
        ev.record(asset=asset, timestep="day", when=when, frame=pd.DataFrame({"close": [1.0]}, index=[0]), purpose="hist")
        assert "unsupported_index" in ev.incomplete
        ev.incomplete.clear()

        unsorted_dup = pd.DataFrame(
            {"close": [1.0, 2.0, 3.0]},
            index=pd.DatetimeIndex(["2026-01-03T00:00:00Z", "2026-01-01T00:00:00Z", "2026-01-03T00:00:00Z"]),
        )
        ev.record(asset=asset, timestep="day", when=when, frame=unsorted_dup, purpose="hist")
        assert "unsupported_index" in ev.incomplete
        ev.incomplete.clear()

        no_cols = pd.DataFrame({"foo": [1.0]}, index=pd.DatetimeIndex(["2026-01-01T00:00:00Z"]))
        ev.record(asset=asset, timestep="day", when=when, frame=no_cols, purpose="hist")
        assert "no_market_columns" in ev.incomplete
        ev.incomplete.clear()

        # record() with unhashable cell value in object column (lines 599-600)
        obj_df = pd.DataFrame({"close": [{"a": 1}]}, index=pd.DatetimeIndex(["2026-01-01T00:00:00Z"]))
        ev.record(asset=asset, timestep="day", when=when, frame=obj_df, purpose="hist")
        assert len(ev.observations[0:1]) == 1

        # record() with max_cache_rows=0 (branch 619->621) and max_rows existing row hit (line 638)
        ev_lim = MarketInputEvidence(max_rows=1, max_cache_rows=0)
        try:
            one_row = pd.DataFrame({"close": [10.0]}, index=pd.DatetimeIndex(["2026-01-01T00:00:00Z"]))
            ev_lim.record(asset=asset, timestep="day", when=when, frame=one_row, purpose="hist")
            ev_lim.record(asset=asset, timestep="day", when=when + timedelta(minutes=1), frame=one_row, purpose="hist")
            assert "row_limit" not in ev_lim.incomplete
        finally:
            ev_lim.close()

        # record_last_price: Decimal("NaN") (681) and unsupported scalar (687)
        ev.record_last_price(asset=asset, quote=None, exchange=None, when=when, value=Decimal("NaN"))
        ev.record_last_price(asset=asset, quote=None, exchange=None, when=when + timedelta(seconds=1), value=object())
        assert ev.observations[-2]["unavailableReason"] == "non_finite"
        assert ev.observations[-1]["unavailableReason"] == "unsupported_scalar"

        # _remember_rows: frame larger than max_prefix_rows with existing candidates (767-769, 668->exit) & exact overlap added="" (783->785)
        ev_small = MarketInputEvidence(max_cache_rows=10)
        ev_small.max_prefix_rows = 2
        try:
            f_two = pd.DataFrame(
                {"close": [1.0, 2.0]},
                index=pd.DatetimeIndex(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"]),
            )
            f_three = pd.DataFrame(
                {"close": [1.0, 2.0, 3.0]},
                index=pd.DatetimeIndex(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z"]),
            )
            ev_small.record(asset=asset, timestep="day", when=when, frame=f_two, purpose="hist")
            # Sub-slice overlap with zero new rows (added is empty, len(reused)==4, replaces=False)
            ev_small.record(asset=asset, timestep="day", when=when + timedelta(minutes=1), frame=f_two.iloc[1:], purpose="hist")
            # Larger than max_prefix_rows preserves existing candidates
            ev_small.record(asset=asset, timestep="day", when=when + timedelta(minutes=2), frame=f_three, purpose="hist")
            # Stream with no prior candidates larger than max_prefix_rows (668->exit)
            ev_small.record(asset=Asset("MSFT", "stock"), timestep="day", when=when, frame=f_three, purpose="hist")
        finally:
            ev_small.close()

        # Nested deferred_commits (400->exit), batch inside deferred_commits (438->440), nested batch (445->exit), savepoint rollback (415-418)
        with ev.deferred_commits():
            with ev.deferred_commits():
                with ev.batch():
                    with ev.batch():
                        with pytest.raises(RuntimeError):
                            with ev._transaction():
                                raise RuntimeError("rollback savepoint")

        # _flush_deferred_locked commit exception & inner query exception (lines 352-372)
        ev_err = MarketInputEvidence()
        try:
            ev_err._deferred_pending_writes = 1
            fake_conn = MagicMock()
            fake_conn.in_transaction = True
            fake_conn.commit.side_effect = sqlite3.OperationalError("commit fail")
            fake_conn.execute.side_effect = sqlite3.OperationalError("count fail")
            real_conn = ev_err._connection
            ev_err._connection = fake_conn
            ev_err._flush_deferred_locked()
            assert "capture_error" in ev_err.incomplete
            ev_err._connection = real_conn
        finally:
            ev_err.close()

        # close() while _batch_depth > 0 (branch 378->380)
        ev_close = MarketInputEvidence()
        ev_close._batch_depth = 1
        ev_close.close()

        # market_input_deferred_commits & market_input_batch enter/exit error branches (811-857)
        class _ReadOnlySource:
            __slots__ = ()

        _record_capture_error(_ReadOnlySource(), None)

        src = SimpleNamespace()
        with patch.object(MarketInputEvidence, "deferred_commits", side_effect=RuntimeError("enter fail")):
            with market_input_deferred_commits(src):
                pass

        bad_ctx = MagicMock()
        bad_ctx.__enter__.return_value = None
        bad_ctx.__exit__.side_effect = RuntimeError("exit fail")
        with patch.object(src._market_input_evidence, "deferred_commits", return_value=bad_ctx):
            with market_input_deferred_commits(src):
                pass
        assert "capture_error" in src._market_input_evidence.incomplete

        with patch.object(src._market_input_evidence, "batch", return_value=bad_ctx):
            with market_input_batch(src):
                pass
        src._market_input_evidence.close()

        # _write_csv failure before temporary assigned (898->900) & write_market_input_evidence invalid prefix / batch_depth / capture_error (910, 913, 917->919)
        with patch("lumibot.backtesting.market_input_evidence.tempfile.NamedTemporaryFile", side_effect=OSError("no tmp")):
            with pytest.raises(OSError):
                _write_csv(tmp_path / "x.csv", ["a"], [])

        src2 = SimpleNamespace(_market_input_evidence=ev, _market_input_evidence_capture_error=True)
        with pytest.raises(ValueError, match="Unsupported input artifact prefix"):
            write_market_input_evidence(src2, tmp_path, prefix="bad_")

        ev._batch_depth = 1
        write_market_input_evidence(src2, tmp_path, prefix="option_", finalize=False)
        ev._batch_depth = 0
        assert (tmp_path / "option_market_input_manifest.json").exists()
    finally:
        ev.close()


# ---------------------------------------------------------------------------
# 5. InteractiveBrokersRESTBacktesting gaps
# ---------------------------------------------------------------------------


def _ibkr_df(timestamps, price=100.0, with_split_basis=False):
    df = pd.DataFrame(
        {
            "open": [price] * len(timestamps),
            "high": [price + 1.0] * len(timestamps),
            "low": [price - 1.0] * len(timestamps),
            "close": [price] * len(timestamps),
            "volume": [1000.0] * len(timestamps),
        },
        index=pd.DatetimeIndex(timestamps, tz="UTC"),
    )
    if with_split_basis:
        df["_ibkr_split_basis"] = "fake-fp"
    return df


def _make_ibkr_bt(start=None, end=None, timestep="minute"):
    start = start or datetime(2026, 5, 1, 9, 30, tzinfo=timezone.utc)
    end = end or datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
    bt = InteractiveBrokersRESTBacktesting(datetime_start=start, datetime_end=end, show_progress_bar=False)
    bt._timestep = timestep
    bt._datetime = start + timedelta(hours=1)
    return bt


def test_ibkr_helpers_refresh_and_futures_session_open():
    bt = _make_ibkr_bt()
    stock = Asset("AAPL", "stock")

    # record_history_requirement with timeshift skips availability requirement (39->44)
    with patch("lumibot.tools.ibkr_history_health.record_required_history") as mock_req, patch(
        "lumibot.tools.ibkr_history_health.record_backtest_availability_requirement"
    ) as mock_avail:
        bt.record_history_requirement(asset=stock, timestep="day", requested_bars=5, bars=None, timeshift=timedelta(days=1))
        mock_avail.assert_not_called()
        mock_req.assert_called_once()

    # symbol_not_found (56-58) & _normalize_lookup_asset (108)
    with patch("lumibot.tools.ibkr_helper.symbol_not_found", return_value=True) as mock_snf:
        assert bt.symbol_not_found(stock) is True
        mock_snf.assert_called_once_with(stock)
    assert bt._normalize_lookup_asset("MSFT") == Asset("MSFT", "stock")

    # _series_covers_requested_window (168-178)
    with patch.object(ibkr_helper, "frame_covers_requested_window", return_value=True):
        assert bt._series_covers_requested_window(None, asset=stock, timestep="day", start_dt=bt.datetime_start, end_dt=bt.datetime_end) is True
    with patch.object(ibkr_helper, "frame_covers_requested_window", side_effect=RuntimeError("bad")):
        assert bt._series_covers_requested_window(None, asset=stock, timestep="day", start_dt=bt.datetime_start, end_dt=bt.datetime_end) is False

    # _refresh_window_around_datetime: tz mismatch fallbacks (198-199, 202-203) & start_dt >= end_dt (205)
    bt_naive = _make_ibkr_bt()
    naive_dt = datetime(2026, 5, 2, 10, 0)
    with patch.object(bt_naive, "_update_pandas_data") as mock_upd, patch.object(
        ibkr_helper, "frame_covers_requested_window", return_value=True
    ):
        bt_naive._refresh_window_around_datetime(
            asset=stock, quote=None, dataset_key="day", dt=naive_dt, exchange=None, include_after_hours=False
        )
        assert mock_upd.called

    # start_dt >= end_dt clamp (dt earlier than datetime_start by > 1 day)
    early_dt = bt.datetime_start - timedelta(days=5)
    with patch.object(bt, "_update_pandas_data") as mock_upd, patch.object(
        ibkr_helper, "frame_covers_requested_window", return_value=False
    ):
        bt._refresh_window_around_datetime(
            asset=stock, quote=None, dataset_key="day", dt=early_dt, exchange=None, include_after_hours=False
        )
        assert mock_upd.call_args.kwargs["end_dt"] == early_dt

    # _previous_us_futures_session_open branches (238-261)
    real_import = builtins.__import__

    def _fail_mcal(name, *args, **kwargs):
        if name == "pandas_market_calendars":
            raise ImportError("no mcal")
        return real_import(name, *args, **kwargs)

    with patch("builtins.__import__", side_effect=_fail_mcal):
        assert InteractiveBrokersRESTBacktesting._previous_us_futures_session_open(datetime(2026, 5, 4, 0, 0)) is None

    fake_cal = MagicMock()
    fake_cal.schedule.return_value = pd.DataFrame()
    with patch("pandas_market_calendars.get_calendar", return_value=fake_cal):
        assert InteractiveBrokersRESTBacktesting._previous_us_futures_session_open(datetime(2026, 5, 4, 0, 0)) is None

    # Non-empty schedule with all market_open strictly after ref -> opens.empty (258)
    fake_cal.schedule.return_value = pd.DataFrame({"market_open": [pd.Timestamp("2026-05-10T22:00:00Z")]})
    with patch("pandas_market_calendars.get_calendar", return_value=fake_cal):
        assert InteractiveBrokersRESTBacktesting._previous_us_futures_session_open(datetime(2026, 5, 4, 0, 0)) is None

    # schedule raising Exception (260-261)
    fake_cal.schedule.side_effect = RuntimeError("cal error")
    with patch("pandas_market_calendars.get_calendar", return_value=fake_cal):
        assert InteractiveBrokersRESTBacktesting._previous_us_futures_session_open(datetime(2026, 5, 4, 0, 0)) is None


def test_ibkr_get_last_price_and_intraday_valuation_edges():
    bt = _make_ibkr_bt(timestep="day")
    btc = Asset("BTC", "crypto")
    usd = Asset("USD", "forex")
    opt = Asset("AAPL", "option", expiration=date(2026, 6, 19), strike=200.0, right="call")
    fut = Asset("MES", "future", expiration=date(2026, 6, 19))

    # 1) Crypto midnight path: tuple asset (278), datetime_end=None (288->293), update fails, day_data get_last_price succeeds then fails (294-315)
    bt._datetime = datetime(2026, 5, 2, 0, 0, tzinfo=timezone.utc)
    bt.datetime_end = None
    with patch.object(bt, "_update_pandas_data", side_effect=RuntimeError("dl err")):
        assert bt.get_last_price((btc, usd)) is None

    day_key = (btc, usd, "day", "AUTO")
    bad_data = MagicMock()
    bad_data.get_last_price.side_effect = RuntimeError("no bar")
    bt._data_store[day_key] = bad_data
    with patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("min err")):
        assert bt.get_last_price((btc, usd)) is None

    good_data = MagicMock()
    good_data.get_last_price.return_value = 60000.0
    bt._data_store[day_key] = good_data
    assert bt.get_last_price((btc, usd)) == 60000.0

    # 2) Option daily cadence refresh raises -> logs warning and returns None (352-355); day_data remains None -> returns None (376)
    bt.datetime_end = datetime(2026, 5, 5, 16, 0, tzinfo=timezone.utc)
    with patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("opt err")):
        assert bt.get_last_price(opt) is None
    with patch.object(bt, "_refresh_window_around_datetime", return_value=None):
        assert bt.get_last_price(opt) is None

    # 3) Futures minute path: existing minute data fails get_last_price, closed_futures_mark None, refresh raises (385->391, 401-402)
    min_key = (fut, usd, "minute", "AUTO")
    bt._data_store[min_key] = bad_data
    with (
        patch.object(ibkr_helper, "closed_futures_mark", return_value=None),
        patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("fut err")),
    ):
        assert bt.get_last_price(fut) is None

    # 4) _refresh_stale_minute_series_for_valuation: duplicate attempt (439) & >10_000 eviction (442-443)
    stock = Asset("AAPL", "stock")
    stock_min_key = (stock, usd, "minute", "AUTO")
    bt._data_store[stock_min_key] = good_data
    now = datetime(2026, 5, 2, 14, 0, tzinfo=timezone.utc)
    bt._valuation_refresh_attempts = {(stock_min_key, now)}
    assert bt._refresh_stale_minute_series_for_valuation(stock, usd, None, now) is False

    bt._valuation_refresh_attempts = {("k", i) for i in range(10_001)}
    with patch.object(bt, "_update_pandas_data", return_value=None):
        assert bt._refresh_stale_minute_series_for_valuation(stock, usd, None, now) is True
    assert len(bt._valuation_refresh_attempts) == 1

    # 5) _loaded_intraday_last_price: unparseable dataset_key (475-476), hour unit, day unit, competing ranks (494->488)
    ts_m = [datetime(2026, 5, 2, 13, 59, tzinfo=timezone.utc)]
    ts_h = [datetime(2026, 5, 2, 13, 0, tzinfo=timezone.utc)]
    bt._data_store = {
        ("short_key",): good_data,
        (stock, usd, "bad_ts!!!", "AUTO"): good_data,
        (stock, usd, "day", "AUTO"): Data(stock, _ibkr_df(ts_m, 99.0), timestep="day", quote=usd),
        (stock, usd, "hour", "AUTO"): Data(stock, _ibkr_df(ts_h, 101.0), timestep="minute", quote=usd),
        (stock, usd, "5minute", "AUTO"): Data(stock, _ibkr_df(ts_m, 102.0), timestep="minute", quote=usd),
        (stock, usd, "15minute", "AUTO"): Data(stock, _ibkr_df(ts_h, 98.0), timestep="minute", quote=usd),
    }
    assert bt._loaded_intraday_last_price(stock, usd, None, now) == 102.0

    # 6) _intraday_mark_from_series edge cases (513, 517->519, 520-521, 523, 542-543, 545)
    assert bt._intraday_mark_from_series(SimpleNamespace(df=pd.DataFrame()), now, 1) is None
    naive_df = pd.DataFrame({"open": [10.0], "close": [10.0]}, index=pd.DatetimeIndex([datetime(2026, 5, 2, 13, 59)]))
    assert bt._intraday_mark_from_series(SimpleNamespace(df=naive_df), datetime(2026, 5, 2, 14, 0), 1) == (pd.Timestamp("2026-05-02 13:59:00"), 10.0)
    assert bt._intraday_mark_from_series(SimpleNamespace(df=naive_df), "not-a-timestamp", 1) is None
    assert bt._intraday_mark_from_series(SimpleNamespace(df=naive_df), datetime(2026, 5, 1, 10, 0), 1) is None
    bad_val_df = pd.DataFrame({"open": ["bad"], "close": ["bad"]}, index=pd.DatetimeIndex([datetime(2026, 5, 2, 13, 59)]))
    assert bt._intraday_mark_from_series(SimpleNamespace(df=bad_val_df), datetime(2026, 5, 2, 14, 0), 1) is None
    zero_val_df = pd.DataFrame({"open": [0.0], "close": [0.0]}, index=pd.DatetimeIndex([datetime(2026, 5, 2, 13, 59)]))
    assert bt._intraday_mark_from_series(SimpleNamespace(df=zero_val_df), datetime(2026, 5, 2, 14, 0), 1) is None


def test_ibkr_get_quote_all_fallback_branches():
    bt = _make_ibkr_bt(timestep="day")
    btc = Asset("BTC", "crypto")
    usd = Asset("USD", "forex")
    stock = Asset("AAPL", "stock")
    opt = Asset("AAPL", "option", expiration=date(2026, 6, 19), strike=200.0, right="call")
    fut = Asset("MES", "future", expiration=date(2026, 6, 19))

    # 1) Crypto midnight tuple (563), update error (584-585), day_data None (589->608), day_data.get_quote error (603-604)
    bt._datetime = datetime(2026, 5, 2, 0, 0, tzinfo=timezone.utc)
    with (
        patch.object(bt, "_update_pandas_data", side_effect=RuntimeError("err")),
        patch.object(bt, "_refresh_window_around_datetime", return_value=None),
    ):
        q = bt.get_quote((btc, usd))
        assert q.price is None

    day_key = (btc, usd, "day", "AUTO")
    bad_data = MagicMock()
    bad_data.get_quote.side_effect = RuntimeError("bad quote")
    bt._data_store[day_key] = bad_data
    with patch.object(bt, "_refresh_window_around_datetime", return_value=None):
        assert bt.get_quote((btc, usd)).price is None

    # 2) Stock/option daily quote: initial refresh error (622-625), retry error (664-666), day_data None (666)
    with patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("opt q err")):
        assert bt.get_quote(opt).price is None
    with patch.object(bt, "_refresh_window_around_datetime", return_value=None):
        assert bt.get_quote(stock).price is None

    bt._data_store[(stock, usd, "day", "AUTO")] = bad_data
    with patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("retry err")):
        assert bt.get_quote(stock).price is None

    # 3) Minute quote path (futures):
    # (a) minute_data is None & refresh raises (682-683)
    with patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("min q err")):
        assert bt.get_quote(fut).price is None

    # (b) minute_data is None & already in _fully_loaded_series -> empty Quote (671->684, 686)
    fut_min_key = (fut, usd, "minute", "AUTO")
    bt._fully_loaded_series.add(fut_min_key)
    assert bt.get_quote(fut).price is None

    # (c) minute_data.get_quote raises & already in _fully_loaded_series -> empty Quote (709)
    bt._data_store[fut_min_key] = bad_data
    assert bt.get_quote(fut).price is None

    # (d) minute_data.get_quote raises & NOT in _fully_loaded_series:
    #     - refresh replaces with good data (690-703)
    bt._fully_loaded_series.discard(fut_min_key)
    good_quote_data = MagicMock()
    good_quote_data.get_quote.return_value = {"close": 5000.0, "bid": 4999.0, "ask": 5001.0, "volume": 10.0}

    def _fix_store(**kwargs):
        bt._data_store[fut_min_key] = good_quote_data

    with patch.object(bt, "_refresh_window_around_datetime", side_effect=_fix_store):
        q = bt.get_quote(fut)
        assert q.price == 5000.0

    #     - refresh leaves data None (705)
    bt._data_store[fut_min_key] = bad_data

    def _clear_store(**kwargs):
        bt._data_store.pop(fut_min_key, None)

    with patch.object(bt, "_refresh_window_around_datetime", side_effect=_clear_store):
        assert bt.get_quote(fut).price is None

    #     - refresh raises (706-707)
    bt._data_store[fut_min_key] = bad_data
    with patch.object(bt, "_refresh_window_around_datetime", side_effect=RuntimeError("retry fail")):
        assert bt.get_quote(fut).price is None


def test_ibkr_update_pandas_data_pull_bars_and_between_dates():
    bt = _make_ibkr_bt()
    stock = Asset("AAPL", "stock")
    usd = Asset("USD", "forex")
    fut_dated = Asset("MES", "future", expiration=datetime(2026, 6, 19, 16, 0, tzinfo=timezone.utc))
    crypto = Asset("BTC", "crypto")
    fx = Asset("EUR", "forex")

    # _update_pandas_data validation errors (738, 740)
    with pytest.raises(TypeError, match="dataset_key"):
        bt._update_pandas_data(stock, usd, None, bt.datetime_start, bt.datetime_end, exchange=None, include_after_hours=True)
    with pytest.raises(TypeError, match="start_dt"):
        bt._update_pandas_data(stock, usd, "day", None, bt.datetime_end, exchange=None, include_after_hours=True)

    # _update_pandas_data: stock with _ibkr_split_basis column but no equity_basis ledger -> EquityBasisError (773)
    ts = [datetime(2026, 5, 1, 14, 0, tzinfo=timezone.utc), datetime(2026, 5, 1, 14, 1, tzinfo=timezone.utc)]
    bad_basis_df = _ibkr_df(ts, with_split_basis=True)
    with patch.object(ibkr_helper, "get_price_data", return_value=bad_basis_df):
        with pytest.raises(EquityBasisError):
            bt._update_pandas_data(stock, usd, "day", bt.datetime_start, bt.datetime_end, exchange=None, include_after_hours=False)

    # _update_pandas_data: pd.to_datetime fails (789-790) & repair_times_and_fill raises (819-821)
    good_df = _ibkr_df(ts, price=150.0)
    real_to_dt = pd.to_datetime
    failed_once = {"done": False}

    def _fail_first_utc(*args, **kwargs):
        if kwargs.get("utc") and not failed_once["done"]:
            failed_once["done"] = True
            raise ValueError("tz fail")
        return real_to_dt(*args, **kwargs)

    with (
        patch.object(ibkr_helper, "get_price_data", return_value=good_df),
        patch("lumibot.backtesting.interactive_brokers_rest_backtesting.pd.to_datetime", side_effect=_fail_first_utc),
        patch.object(Data, "repair_times_and_fill", side_effect=RuntimeError("repair fail")),
    ):
        bt._update_pandas_data(crypto, usd, "minute", bt.datetime_start, bt.datetime_end, exchange=None, include_after_hours=True)
    assert (crypto, usd, "minute", "AUTO") in bt._data_store

    # _explicit_future_history_end with datetime expiration (line 854)
    clamped = bt._explicit_future_history_end(fut_dated, datetime(2026, 7, 1, 0, 0, tzinfo=timezone.utc))
    assert clamped.date() == date(2026, 6, 20)

    # _pull_source_symbol_bars fast-path edges (876, 878, 896, 898, 909-912, 914->941, 921, 928->931, 936-937)
    # 1) tuple asset + string asset, legacy key fallback (896) and data is None (898)
    aapl_key = (stock, usd, "minute", "AUTO")
    bt._fully_loaded_series.add(aapl_key)
    bt._data_store.pop(aapl_key, None)
    assert bt._pull_source_symbol_bars(("AAPL", usd), 2, timestep="minute") is None  # 876, 878, 898

    # Legacy key fallback (896) + get_bars ValueError with negative timeshift (909-911)
    failing_data = MagicMock()
    failing_data.get_bars.side_effect = ValueError("no bars")
    bt._data_store[(stock, usd, "AUTO")] = failing_data
    assert bt._pull_source_symbol_bars(stock, 2, timestep="minute", timeshift=timedelta(minutes=-1)) is None

    # Positive timeshift ValueError (912) with loaded_start=None (914->941) discards from _fully_loaded_series
    bt._prefetch_start_by_series.pop(aapl_key, None)
    with patch.object(bt, "_update_pandas_data", return_value=None), patch.object(
        ibkr_helper, "frame_covers_requested_window", return_value=False
    ):
        assert bt._pull_source_symbol_bars(stock, 2, timestep="minute") is None

    # Fast-path with future day req_unit (921), naive loaded_start (928->931), bad loaded_start (936-937)
    fut_day_key = (fut_dated, usd, "day", "AUTO")
    bt._fully_loaded_series.add(fut_day_key)
    bt._data_store[fut_day_key] = failing_data
    bt._prefetch_start_by_series[fut_day_key] = datetime(2026, 1, 1)  # naive -> branch 928->931 / TypeError caught 936-937
    with patch.object(bt, "_update_pandas_data", return_value=None), patch.object(
        bt, "_previous_us_futures_session_open", return_value=None
    ), patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False):
        assert bt._pull_source_symbol_bars(fut_dated, 2, timestep="day") is None

    # Prefetch branches:
    # - stock day with non-int length (1054-1055) + tz mismatch (1059, 1061) + uncovered (1088->1149)
    with (
        patch.object(bt, "_update_pandas_data", return_value=None),
        patch.object(bt, "get_start_datetime_and_ts_unit", return_value=(datetime(2026, 4, 20), "day")),
        patch.object(ibkr_helper, "_equity_history_start_for_bars", return_value=datetime(2026, 4, 20, tzinfo=timezone.utc)),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False),
    ):
        bt._fully_loaded_series.clear()
        bt._data_store.clear()
        bt._pull_source_symbol_bars(stock, "bad_len", timestep="day")

    # tz-aware req_start vs tz-naive datetime_start (1061)
    bt_naive_start = _make_ibkr_bt(start=datetime(2026, 5, 1, 9, 30), end=datetime(2026, 5, 5, 16, 0))
    bt_naive_start._datetime = datetime(2026, 5, 2, 10, 0, tzinfo=timezone.utc)
    with (
        patch.object(bt_naive_start, "_update_pandas_data", return_value=None),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False),
    ):
        bt_naive_start._pull_source_symbol_bars(stock, 5, timestep="day")

    # crypto day & minute uncovered (1102->1149, 1116->1149) + else branch for forex (1138) + final get_bars ValueError (1159-1160)
    with (
        patch.object(bt, "_update_pandas_data", return_value=None),
        patch.object(ibkr_helper, "frame_covers_requested_window", return_value=False),
    ):
        bt._pull_source_symbol_bars(crypto, 5, timestep="day")
        bt._pull_source_symbol_bars(crypto, 5, timestep="minute")
        bt._data_store[(fx, usd, "day", "AUTO")] = failing_data
        assert bt._pull_source_symbol_bars(fx, 5, timestep="day") is None

    # get_historical_prices_between_dates edges (1174->1177, 1178, 1180, 1201, 1203, 1207-1210)
    assert bt.get_historical_prices_between_dates(("AAPL", usd), start_date=None, end_date=bt.datetime_end) is None
    with patch.object(bt, "_update_pandas_data", return_value=None):
        bt._data_store.clear()
        assert bt.get_historical_prices_between_dates("AAPL", timestep="minute", start_date=bt.datetime_start, end_date=bt.datetime_end) is None

        # Legacy key fallback + get_bars_between_dates raises ValueError (1201, 1207-1210)
        bad_between = MagicMock()
        bad_between.get_bars_between_dates.side_effect = ValueError("no range")
        bt._data_store[(Asset("AAPL", "stock"), usd, "AUTO")] = bad_between
        assert bt.get_historical_prices_between_dates(
            ("AAPL", usd), timestep="minute", start_date=bt.datetime_start, end_date=bt.datetime_end
        ) is None
