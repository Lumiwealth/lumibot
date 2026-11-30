"""TDD tests for v4.6.110 hardening & reliability fixes:

1. IBKR advancing-tail empty-response backoff (prevents 4.5-hour downloader storms like XAU/USD 0b6f414b).
2. Live Broker._lookup_order_in_bucket resilience when order.identifier is mutated in-place (Alpaca _modify_order).
3. MarketInputEvidence._last_frame_obs eviction cleanup when prefix states are evicted.
4. Option bar bundle missing-coverage guard on bounded requests.
5. CLS/OPG auction orders never bypassed by the fast bid/ask market-fill path.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock

import pandas as pd
import pytest

from lumibot.backtesting.backtesting_broker import BacktestingBroker
from lumibot.backtesting.market_input_evidence import MarketInputEvidence
from lumibot.brokers.broker import Broker
from lumibot.entities import Asset, Order, Quote
from lumibot.tools import ibkr_helper, option_bar_bundle


def test_ibkr_advancing_tail_empty_responses_back_off_instead_of_looping_every_bar(monkeypatch, tmp_path):
    """Reproduces prod backtest 0b6f414b: advancing 1-hour windows on empty IBKR data must back off exponentially."""
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_HISTORY_NO_DATA_WINDOWS", {})
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_ATTEMPTED_HISTORY_SEGMENTS", {})
    if hasattr(ibkr_helper, "_RUNTIME_EMPTY_TAIL_STREAK"):
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_EMPTY_TAIL_STREAK", {})

    asset = Asset(symbol="XAU", asset_type=Asset.AssetType.FOREX)
    quote = Asset(symbol="USD", asset_type=Asset.AssetType.FOREX)

    fetches: list[tuple[datetime, datetime]] = []

    def _empty_fetch(**kwargs):
        fetches.append((kwargs["start_dt"], kwargs["end_dt"]))
        return pd.DataFrame()

    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", _empty_fetch)

    base = datetime(2026, 3, 1, 0, 0, tzinfo=timezone.utc)
    # Simulate 200 consecutive hourly iterations advancing end_dt by 1 hour each bar
    for hour in range(200):
        end_dt = base + timedelta(hours=hour + 1)
        start_dt = end_dt - timedelta(hours=24)
        df = ibkr_helper.get_price_data(
            asset=asset,
            quote=quote,
            timestep="hour",
            start_dt=start_dt,
            end_dt=end_dt,
            exchange="SMART",
            include_after_hours=True,
            source="Midpoint",
        )
        assert df.empty

    # Without backoff this makes 200 downloader round-trips; with exponential backoff it makes <= 10.
    assert len(fetches) <= 10, f"Expected <= 10 bounded probes over 200 empty hours, got {len(fetches)}"


def test_ibkr_empty_tail_backoff_resets_when_bars_resume(monkeypatch, tmp_path):
    """Once IBKR returns real bars again, the empty-tail backoff streak resets cleanly."""
    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_HISTORY_NO_DATA_WINDOWS", {})
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_ATTEMPTED_HISTORY_SEGMENTS", {})
    if hasattr(ibkr_helper, "_RUNTIME_EMPTY_TAIL_STREAK"):
        monkeypatch.setattr(ibkr_helper, "_RUNTIME_EMPTY_TAIL_STREAK", {})

    asset = Asset(symbol="XAU", asset_type=Asset.AssetType.FOREX)
    quote = Asset(symbol="USD", asset_type=Asset.AssetType.FOREX)

    base = datetime(2026, 3, 1, 0, 0, tzinfo=timezone.utc)
    call_num = {"n": 0}

    def _eventual_bars(**kwargs):
        call_num["n"] += 1
        if call_num["n"] <= 2:
            return pd.DataFrame()
        idx = pd.DatetimeIndex([kwargs["end_dt"]]).tz_convert("America/New_York")
        return pd.DataFrame(
            {"open": [2500.0], "high": [2505.0], "low": [2495.0], "close": [2502.0], "volume": [100]},
            index=idx,
        )

    monkeypatch.setattr(ibkr_helper, "_fetch_history_between_dates", _eventual_bars)

    for hour in (1, 2, 10):
        end_dt = base + timedelta(hours=hour)
        df = ibkr_helper.get_price_data(
            asset=asset,
            quote=quote,
            timestep="hour",
            start_dt=end_dt - timedelta(hours=2),
            end_dt=end_dt,
            exchange="SMART",
            include_after_hours=True,
            source="Midpoint",
        )
    assert not df.empty
    assert call_num["n"] == 3


def test_live_broker_lookup_finds_order_after_in_place_identifier_mutation():
    """Live brokers like Alpaca mutate order.identifier in-place during _modify_order."""
    import threading

    broker = BacktestingBroker.__new__(BacktestingBroker)
    broker.IS_BACKTESTING_BROKER = False
    broker._lock = threading.RLock()
    from lumibot.trading_builtins import SafeList

    bucket = SafeList(broker._lock)
    order = Order("Strat", Asset("SPY"), Decimal("1"), Order.OrderSide.BUY)
    order.identifier = "orig-id-1"
    bucket.append(order)

    assert broker._lookup_order_in_bucket(bucket, "orig-id-1") is order
    # Mutate identifier in-place without changing SafeList revision or length
    order.identifier = "replaced-id-2"
    assert broker._lookup_order_in_bucket(bucket, "replaced-id-2") is order
    assert broker._lookup_order_in_bucket(bucket, "orig-id-1") is None


def test_market_input_evidence_evicts_last_frame_obs_when_prefix_states_evict():
    """Evicting a stream from _prefix_states must also drop its _last_frame_obs entry."""
    ev = MarketInputEvidence()
    ev.max_prefix_states = 2
    idx = pd.date_range("2025-01-02", periods=3, freq="D", tz="America/New_York")
    frame = pd.DataFrame({"open": [1.0, 2.0, 3.0], "close": [1.5, 2.5, 3.5]}, index=idx)
    when = idx[-1]
    for sym in ("AAA", "BBB", "CCC"):
        ev.record(asset=Asset(sym), timestep="day", when=when, frame=frame, purpose="test")
    assert len(ev._prefix_states) <= 2
    assert len(ev._last_frame_obs) <= 2
    ev.close()


def test_option_bar_bundle_treats_missing_coverage_as_cache_miss_for_bounded_requests(tmp_path):
    """A bundle without per-symbol coverage bounds must not satisfy bounded start/end queries."""
    sym = "O:SPY250321C00550000"
    idx = pd.DatetimeIndex([pd.Timestamp("2025-03-10 14:00:00", tz="UTC")])
    df = pd.DataFrame(
        {"open": [10.0], "high": [11.0], "low": [9.5], "close": [10.5], "volume": [50]},
        index=idx,
    )
    option_bar_bundle.write_bundle(
        root="SPY",
        expiry_month="2025-03",
        timestep="1minute",
        frames={sym: df},
        coverage_start=None,
        coverage_end=None,
        cache_root=tmp_path,
        publish_remote=False,
    )
    hits, confirmed_empty = option_bar_bundle.read_bundle_symbols(
        root="SPY",
        expiry_month="2025-03",
        timestep="1minute",
        symbols=[sym],
        start=pd.Timestamp("2025-03-01", tz="UTC"),
        end=pd.Timestamp("2025-03-10 16:00:00", tz="UTC"),
        cache_root=tmp_path,
    )
    assert hits == {}
    assert confirmed_empty == set()


def test_cls_market_order_does_not_bypass_closing_auction_via_fast_bid_ask():
    """A CLS market order submitted mid-session with live bid/ask must NOT fill early via fast_bid/fast_ask."""
    broker = BacktestingBroker.__new__(BacktestingBroker)
    now = datetime(2025, 1, 6, 10, 0, tzinfo=timezone.utc)

    class _StubDS:
        SOURCE = "PANDAS"
        _timestep = "minute"
        def get_datetime(self):
            return now
        def get_historical_prices(self, *a, **k):
            return None

    broker.data_source = _StubDS()
    broker.hybrid_prefetcher = None
    broker.prefetcher = None
    broker._trade_event_log_df = None
    broker.is_market_open = MagicMock(return_value=True)
    broker.get_time_to_close = MagicMock(return_value=21600)  # 6 hours before close
    broker._fast_get_bid_ask_for_fill = MagicMock(return_value=(99.9, 100.1))
    broker.get_quote = MagicMock(return_value=Quote(asset=Asset("SPY"), bid=99.9, ask=100.1, timestamp=now))
    broker._execute_filled_order = MagicMock()
    broker.process_expired_option_contracts = MagicMock()

    order = Order("Strat", Asset("SPY"), Decimal("10"), Order.OrderSide.BUY, time_in_force="cls")
    order.quote = Asset("USD", asset_type=Asset.AssetType.FOREX)
    order._date_created = now

    class _W:
        def __init__(self, items):
            self._items = items
        def get_list(self):
            return list(self._items)

    broker._unprocessed_orders = _W([])
    broker._new_orders = _W([order])

    strat = MagicMock()
    strat.name = "Strat"
    strat.parameters = {}
    broker.process_pending_orders(strat)

    broker._execute_filled_order.assert_not_called()
