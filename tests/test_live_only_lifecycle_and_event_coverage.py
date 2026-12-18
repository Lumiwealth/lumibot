"""Live-only lifecycle, notification, sync, and broker event coverage.

Backtests run with ``IS_BACKTESTING_BROKER = True``, which short-circuits live
Discord reporting, ``calculate_returns``, ``sync_broker``, live broker option
lifecycle paths, and live scheduler trigger calculations. This module exercises
those live-only code paths directly across order classes, missing/Decimal
payloads, and failing external dependencies so live-only crashes cannot slip
past backtest-heavy suites.
"""

from __future__ import annotations

import logging
from queue import Queue
import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import matplotlib.pyplot as plt
import pandas as pd
import pytest
import pytz
import requests

from lumibot.brokers.broker import Broker
from lumibot.entities import Asset, Order, Position
from lumibot.strategies._strategy import _Strategy
from lumibot.strategies.strategy_executor import StrategyExecutor


# ---------------------------------------------------------------------------
# Lightweight live test doubles (no network, no real broker, IS_BACKTESTING=False)
# ---------------------------------------------------------------------------


class _FakeLiveBroker(Broker):
    NAME = "FakeLiveBroker"
    IS_BACKTESTING_BROKER = False

    def __init__(self, *, balances=(10_000.0, 5_000.0, 15_000.0), positions=None, orders=None):
        fake_ds = SimpleNamespace(
            SOURCE="FAKE",
            market="NASDAQ",
            is_backtesting=False,
            IS_BACKTESTING_DATA_SOURCE=False,
        )
        super().__init__(
            name="FakeLiveBroker",
            connect_stream=False,
            data_source=fake_ds,
            start_orders_thread=False,
        )
        self.logger = logging.getLogger("test_live_only_broker")
        self._strategy_name = "LiveLifecycleStrategy"
        self.market = "NASDAQ"
        self._trade_event_log_enabled = False
        self._balances = balances
        self._fixture_positions = list(positions or [])
        self._fixture_orders = list(orders or [])
        self._crypto_quote_calls = []
        self._foreign_callback_count = 0
        self._fill_proof_calls = []
        self._fill_callback_entries = 0
        self._closed = False
        self._close_error = None
        self._market_open = False
        self._open_time_utc = datetime(2026, 6, 15, 13, 30, 57, tzinfo=timezone.utc)

    def _get_balances_at_broker(self, quote_asset, strategy):
        return self._balances

    def _pull_positions(self, strategy):
        return list(self._fixture_positions)

    def _pull_orders(self, strategy):
        return list(self._fixture_orders)

    def _parse_broker_position(self, broker_position, strategy, orders=None):
        return broker_position

    def _parse_broker_order(self, response, strategy_name, strategy_object=None):
        return response

    def _pull_position(self, strategy, asset):
        return None

    def _pull_order(self, identifier, strategy):
        return None

    def _pull_broker_order(self, identifier):
        return None

    def _pull_broker_all_orders(self):
        return []

    def _modify_order(self, order, limit_price=None, stop_price=None):
        return order

    def get_historical_account_value(self):
        return {}

    def _submit_order(self, order):
        return order

    def cancel_order(self, order):
        return None

    def _get_stream_object(self):
        return None

    def _register_stream_events(self):
        return None

    def _run_stream(self):
        return None

    def _process_crypto_quote(self, order, quantity, price):
        self._crypto_quote_calls.append((order, quantity, price))

    def _record_foreign_callback(self):
        self._foreign_callback_count += 1

    def _record_fill_proof(self, order, quantity):
        self._fill_proof_calls.append((order, quantity))

    def _record_fill_callback_entry(self):
        self._fill_callback_entries += 1

    def _speed_summary(self):
        return MagicMock()

    def _close_connection(self):
        self._closed = True
        if self._close_error is not None:
            raise self._close_error

    def is_market_open(self):
        return self._market_open

    def market_hours(self, close=False, next=False):
        return self._open_time_utc

    def utc_to_local(self, dt):
        return dt.astimezone(pytz.timezone("America/New_York"))

    def order_belongs_to_local_strategy(self, order, local_strategy_name):
        order_strat = getattr(order, "strategy", None)
        if not order_strat:
            return True
        return order_strat == local_strategy_name


class _SimpleSafeList(list):
    def remove(self, value, key=None):
        if key is None:
            if value in self:
                super().remove(value)
            return
        for idx, item in enumerate(list(self)):
            if getattr(item, key, None) == value:
                del self[idx]
                return

    def get_list(self):
        return list(self)


class _DummyLiveStrategy:
    """Minimal live strategy double exercising StrategyExecutor and _Strategy helpers."""

    def __init__(self, broker: _FakeLiveBroker | None = None, *, portfolio_value=10_000.0, cash=5_000.0):
        self.name = "LiveLifecycleStrategy"
        self._name = self.name
        self.strategy_id = "live-lifecycle-strategy"
        self.is_backtesting = False
        self._first_iteration = False
        self.broker = broker or _FakeLiveBroker()
        self.quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
        self._quote_asset = self.quote_asset
        self.portfolio_value = portfolio_value
        self._portfolio_value = portfolio_value
        self._cash = cash
        self.hide_trades = False
        self.hide_positions = False
        self.sleeptime = "1D"
        self.force_start_immediately = False
        self.wake_iteration_on_fill = False
        self.wake_iteration_on_partial_fill = False
        self.discord_webhook_url = "https://discord.com/api/webhooks/123456/super-secret-token"
        self.discord_account_summary_footer = None
        self.should_send_summary_to_discord = True
        self.db_connection_str = "sqlite:///:memory:"
        self.logger = logging.getLogger("test_live_only_strategy")
        self.discord_messages: list[tuple[str, object, bool]] = []
        self.logged_messages: list[str] = []
        self.new_orders: list[Order] = []
        self.canceled_orders: list[Order] = []
        self.partial_fills: list[tuple] = []
        self.filled_events: list[tuple] = []
        self.callback_events: list[tuple] = []
        self.error_events: list[tuple] = []
        self.crash_events: list[Exception] = []
        self.abrupt_closing_count = 0
        self.backup_calls = 0
        self._positions: list[Position] = []
        self._prices: dict[Asset, object] = {}

    def get_portfolio_value(self):
        return self._portfolio_value

    def get_cash(self):
        return self._cash

    def get_positions(self):
        return list(self._positions)

    def get_last_price(self, asset, **kwargs):
        return self._prices.get(asset)

    def _set_cash_position(self, value):
        self._cash = value

    def _set_portfolio_value(self, value):
        self._portfolio_value = value
        self.portfolio_value = value

    def log_message(self, message, color=None, broadcast=False):
        self.logged_messages.append(str(message))

    def send_discord_message(self, message, image_buf=None, silent=True):
        self.discord_messages.append((message, image_buf, silent))

    def on_trading_iteration(self):
        return None

    def on_new_order(self, order):
        self.new_orders.append(order)

    def on_canceled_order(self, order):
        self.canceled_orders.append(order)

    def on_partially_filled_order(self, position, order, price, quantity, multiplier):
        self.partial_fills.append((position, order, price, quantity, multiplier))

    def on_filled_order(self, position, order, price, quantity, multiplier):
        self.filled_events.append((position, order, price, quantity, multiplier))

    def _filled_order_callback(self, executor, position, order, price, quantity, multiplier):
        self.callback_events.append((position, order, price, quantity, multiplier))

    def on_error_order(self, order, error):
        self.error_events.append((order, error))

    def on_bot_crash(self, error):
        self.crash_events.append(error)

    def on_abrupt_closing(self):
        self.abrupt_closing_count += 1

    def backup_variables_to_db(self):
        self.backup_calls += 1


# ===========================================================================
# 1. Live Discord messaging, spark chart, result text, and account summary
# ===========================================================================


def test_send_discord_message_uses_timeout_and_never_raises_or_leaks_webhook_url(caplog):
    strategy = _DummyLiveStrategy()
    secret_url = "https://discord.com/api/webhooks/999999/secret-webhook-token-xyz"
    strategy.discord_webhook_url = secret_url

    with patch(
        "lumibot.strategies._strategy.requests.post",
        side_effect=requests.exceptions.Timeout(f"POST {secret_url} timed out"),
    ) as mock_post:
        with caplog.at_level(logging.WARNING):
            _Strategy.send_discord_message(strategy, "  Hello live world\n  Line 2", silent=True)

    assert mock_post.call_count == 1
    _, kwargs = mock_post.call_args
    assert kwargs.get("timeout") is not None and kwargs["timeout"] > 0
    assert kwargs["data"]["flags"] == [4096]
    assert kwargs["data"]["content"] == "Hello live world\nLine 2"
    combined_logs = " ".join(record.getMessage() for record in caplog.records)
    assert "secret-webhook-token-xyz" not in combined_logs
    assert "Timeout" in combined_logs


def test_send_discord_message_handles_success_attachment_non_200_and_noops():
    strategy = _DummyLiveStrategy()
    buf = SimpleNamespace(read=lambda: b"png")

    ok_resp = SimpleNamespace(status_code=204, text="")
    err_resp = SimpleNamespace(status_code=500, text="server error")
    with patch("lumibot.strategies._strategy.requests.post", side_effect=[ok_resp, err_resp]) as mock_post:
        _Strategy.send_discord_message(strategy, "With chart", image_buf=buf, silent=False)
        _Strategy.send_discord_message(strategy, "Second try", image_buf=None, silent=True)
        # Empty message and empty webhook short-circuit without HTTP calls
        _Strategy.send_discord_message(strategy, "")
        strategy.discord_webhook_url = ""
        _Strategy.send_discord_message(strategy, "Ignored")

    assert mock_post.call_count == 2
    assert "files" in mock_post.call_args_list[0].kwargs
    assert mock_post.call_args_list[0].kwargs.get("timeout") is not None
    assert "files" not in mock_post.call_args_list[1].kwargs


def test_send_result_text_to_discord_tolerates_decimal_quantity_none_portfolio_and_none_asset():
    strategy = _DummyLiveStrategy()
    stock = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    opt = Asset(
        "SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2027, 6, 18),
        strike=500.0,
        right="call",
    )
    strategy._prices = {stock: Decimal("520.50"), opt: Decimal("12.25")}
    decimal_pos = SimpleNamespace(asset=stock, quantity=Decimal("3"))
    opt_pos = SimpleNamespace(asset=opt, quantity=Decimal("-2"))
    quote_pos = SimpleNamespace(asset=strategy._quote_asset, quantity=Decimal("1000"))
    missing_asset_pos = SimpleNamespace(asset=None, quantity=Decimal("1"))
    strategy._positions = [decimal_pos, opt_pos, quote_pos, missing_asset_pos, None]
    strategy.discord_account_summary_footer = "Custom Footer"

    # Must not raise TypeError when portfolio_value is None or quantities are Decimal.
    _Strategy.send_result_text_to_discord(strategy, "**24 hour Return:** +1.00%\n", portfolio_value=None, cash=None)

    assert len(strategy.discord_messages) == 1
    msg, img, _ = strategy.discord_messages[0]
    assert img is None
    assert "**Account Value:** $N/A" in msg
    assert "**Cash:** $N/A" in msg
    assert "SPY" in msg
    assert "Custom Footer" in msg

    # Non-finite NaN/inf balances must display N/A, never "$nan".
    _Strategy.send_result_text_to_discord(strategy, "", portfolio_value=float("nan"), cash=float("inf"))
    nan_msg = strategy.discord_messages[-1][0]
    assert "**Account Value:** $N/A" in nan_msg
    assert "**Cash:** $N/A" in nan_msg
    assert "$nan" not in nan_msg.lower()


def test_send_result_text_to_discord_hide_positions_and_non_numeric_price():
    strategy = _DummyLiveStrategy()
    strategy.hide_positions = True
    _Strategy.send_result_text_to_discord(strategy, "", portfolio_value=Decimal("12500.00"), cash=Decimal("2500.00"))
    assert "Positions are hidden" in strategy.discord_messages[-1][0]

    strategy.hide_positions = False
    bad = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    strategy._prices = {bad: None}
    strategy._positions = [Position(strategy, bad, 10, avg_fill_price=180.0)]
    _Strategy.send_result_text_to_discord(strategy, "", portfolio_value=12_500.0, cash=2_500.0)
    assert "AAPL" not in strategy.discord_messages[-1][0]


@pytest.mark.parametrize(
    "stats_df,portfolio_value",
    [
        # Missing 'cash' column previously raised KeyError
        (
            pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-06-01", periods=3, freq="D", tz="America/New_York"),
                    "portfolio_value": [10_000.0, 10_200.0, 10_500.0],
                }
            ),
            10_500.0,
        ),
        # All-NaN after dropna previously raised IndexError on iloc[0]
        (
            pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-06-01", periods=2, freq="D", tz="America/New_York"),
                    "portfolio_value": [float("nan"), float("nan")],
                    "cash": [1000.0, 1000.0],
                }
            ),
            10_000.0,
        ),
        # Zero starting portfolio previously raised ZeroDivisionError
        (
            pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-06-01", periods=2, freq="D", tz="America/New_York"),
                    "portfolio_value": [0.0, 10_000.0],
                    "cash": [0.0, 10_000.0],
                }
            ),
            10_000.0,
        ),
        # None / Decimal portfolio_value previously raised TypeError
        (
            pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-06-01", periods=2, freq="D", tz="America/New_York"),
                    "portfolio_value": [10_000.0, 9_500.0],
                    "cash": [5_000.0, 4_500.0],
                }
            ),
            None,
        ),
        (
            pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-06-01", periods=2, freq="D", tz="America/New_York"),
                    "portfolio_value": [10_000.0, Decimal("9500.00")],
                    "cash": [5_000.0, 4_500.0],
                }
            ),
            Decimal("9500.00"),
        ),
    ],
)
def test_send_spark_chart_to_discord_handles_edge_cases_and_closes_figures(stats_df, portfolio_value):
    plt.close("all")
    strategy = _DummyLiveStrategy()
    now = pd.Timestamp("2026-06-05", tz="America/New_York")

    _Strategy.send_spark_chart_to_discord(strategy, stats_df, portfolio_value, now)

    # Every call must close its matplotlib figure so long-running live bots do not leak RAM.
    assert plt.get_fignums() == []


def test_send_account_summary_to_discord_catches_errors_and_never_crashes_live_iteration(caplog):
    strategy = _DummyLiveStrategy()
    strategy.should_send_account_summary_to_discord = lambda: True
    secret_url = "https://discord.com/api/webhooks/777777/do-not-log-this-secret"
    strategy.calculate_returns = MagicMock(side_effect=RuntimeError(f"failed talking to {secret_url}"))

    with caplog.at_level(logging.WARNING):
        _Strategy.send_account_summary_to_discord(strategy)

    combined = " ".join(r.getMessage() for r in caplog.records)
    assert "do-not-log-this-secret" not in combined
    assert "RuntimeError" in combined

    # Chart rendering failure must still allow the text summary to be delivered.
    text_sent = []
    strategy.calculate_returns = lambda: ("**24 hour Return:** +1.00%\n", pd.DataFrame())
    strategy.send_spark_chart_to_discord = MagicMock(side_effect=ValueError("chart boom"))
    strategy.send_result_text_to_discord = lambda txt, pv, cash: text_sent.append((txt, pv, cash))
    _Strategy.send_account_summary_to_discord(strategy)
    assert len(text_sent) == 1


def test_should_send_account_summary_to_discord_gates_and_24h_throttle():
    strategy = _DummyLiveStrategy()

    strategy.db_connection_str = ""
    assert _Strategy.should_send_account_summary_to_discord(strategy) is False

    strategy.db_connection_str = "sqlite:///:memory:"
    strategy.discord_webhook_url = ""
    assert _Strategy.should_send_account_summary_to_discord(strategy) is False

    strategy.discord_webhook_url = "https://discord.com/api/webhooks/1/tok"
    strategy.should_send_summary_to_discord = False
    assert _Strategy.should_send_account_summary_to_discord(strategy) is False

    strategy.should_send_summary_to_discord = True
    strategy.last_account_summary_dt = None
    with patch("lumibot.strategies._strategy.time.sleep") as mock_sleep:
        assert _Strategy.should_send_account_summary_to_discord(strategy) is True
        mock_sleep.assert_called_once_with(5)
        # Immediately calling again within 24h returns False
        assert _Strategy.should_send_account_summary_to_discord(strategy) is False


# ===========================================================================
# 2. Live calculate_returns (zero inception, None/Decimal, full 24h/7d/30d)
# ===========================================================================


def test_calculate_returns_survives_zero_inception_and_missing_id_and_none_portfolio():
    strategy = _DummyLiveStrategy(portfolio_value=10_500.0, cash=2_000.0)
    ny = pytz.timezone("America/New_York")
    now = datetime.now(ny)

    # Fresh stats table seeded with portfolio_value=0.0 previously crashed with ZeroDivisionError!
    seeded_df = pd.DataFrame(
        {
            "datetime": [now - timedelta(days=40), now - timedelta(days=10), now - timedelta(hours=12)],
            "portfolio_value": [0.0, 0.0, 0.0],
            "cash": [0.0, 0.0, 0.0],
            "strategy_id": [strategy.strategy_id] * 3,
        }
    )
    strategy.get_stats_from_database = lambda table: seeded_df.copy()
    strategy.to_sql = lambda df, table, if_exists="append", index=True: None

    returns_text, stats_df = _Strategy.calculate_returns(strategy)
    assert isinstance(returns_text, str)
    assert len(stats_df) >= 3

    # Also must not crash when portfolio_value is None
    strategy._portfolio_value = None
    returns_text_none, _ = _Strategy.calculate_returns(strategy)
    assert isinstance(returns_text_none, str)


def test_calculate_returns_computes_24h_7d_30d_and_inception_and_sends_up_alert():
    strategy = _DummyLiveStrategy(portfolio_value=Decimal("12000.00"), cash=Decimal("2000.00"))
    ny = pytz.timezone("America/New_York")
    now = datetime.now(ny)

    history_df = pd.DataFrame(
        {
            "id": ["row-1", "row-2", "row-3", "row-4"],
            "datetime": [
                now - timedelta(days=45),
                now - timedelta(days=20),
                now - timedelta(days=5),
                now - timedelta(hours=10),
            ],
            "portfolio_value": [10_000.0, 10_500.0, 11_000.0, 11_500.0],
            "cash": [5_000.0, 4_000.0, 3_000.0, 2_500.0],
            "strategy_id": [strategy.strategy_id] * 4,
        }
    )
    strategy.get_stats_from_database = lambda table: history_df.copy()
    strategy.to_sql = lambda df, table, if_exists="append", index=True: None

    returns_text, stats_df = _Strategy.calculate_returns(strategy)
    assert "**24 hour Return:**" in returns_text
    assert "**7 day Return:**" in returns_text
    assert "**30 day Return:**" in returns_text
    assert "**Since Inception" in returns_text
    # 7-day return is +9.09% (> 3% threshold), triggering the Discord rocket message
    assert any("is up" in msg for msg, _, _ in strategy.discord_messages)
    assert len(stats_df) == 5


# ===========================================================================
# 3. Live StrategyExecutor.sync_broker, trigger calculation, and graceful exit
# ===========================================================================


@pytest.mark.parametrize(
    "balances",
    [
        (None, 0.0, None),
        (5_000.0, 1_000.0, None),
        (None, 1_000.0, 10_000.0),
        (Decimal("5000.25"), Decimal("5000.00"), Decimal("10000.25")),
    ],
)
def test_live_sync_broker_tolerates_none_and_decimal_balances(balances):
    broker = _FakeLiveBroker(balances=balances)
    strategy = _DummyLiveStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    # Must never crash with TypeError on debug string formatting for None balances.
    executor.sync_broker()

    if balances[0] is not None:
        assert strategy._cash == balances[0]
    if balances[2] is not None:
        assert strategy.portfolio_value == balances[2]


def test_live_calculate_strategy_trigger_handles_second_rollover_and_all_units():
    broker = _FakeLiveBroker()
    # 13:30:57 UTC -> 09:30:57 EDT; adding 5s previously produced second="62" -> ValueError!
    broker._open_time_utc = datetime(2026, 6, 15, 13, 30, 57, tzinfo=timezone.utc)
    broker._market_open = False
    strategy = _DummyLiveStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    for sleeptime, force_imm, mkt_open in [
        ("1D", False, False),
        ("1D", True, False),
        ("1D", False, True),
        ("1H", True, True),
        ("1H", False, True),
        ("5M", False, True),
        ("30S", False, True),
    ]:
        broker._market_open = mkt_open
        strategy.sleeptime = sleeptime
        trigger = executor.calculate_strategy_trigger(force_start_immediately=force_imm)
        assert trigger is not None


def test_gracefully_exit_still_stops_queue_and_backs_up_vars_when_broker_close_raises():
    broker = _FakeLiveBroker()
    broker._close_error = RuntimeError("broker socket already closed")
    strategy = _DummyLiveStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    # Start a real background queue thread waiting on check_queue_stop_event
    worker_done = threading.Event()

    def _queue_worker():
        executor.check_queue_stop_event.wait(timeout=2.0)
        worker_done.set()

    executor.check_queue_thread = threading.Thread(target=_queue_worker, daemon=True)
    executor.check_queue_thread.start()

    # Must not raise and must still shut down check_queue_thread, back up vars, and set stop_event.
    executor.gracefully_exit()

    assert broker._closed is True
    assert executor.check_queue_stop_event.is_set() is True
    assert worker_done.is_set() is True
    assert strategy.backup_calls == 1
    assert executor.stop_event.is_set() is True

    # Conversely, if the final DB checkpoint itself fails, stop_event still signals
    # in finally while the failure propagates so Trader does not report clean exit.
    executor2 = StrategyExecutor(strategy)
    strategy.backup_variables_to_db = MagicMock(side_effect=RuntimeError("checkpoint write failed"))
    with pytest.raises(RuntimeError, match="checkpoint write failed"):
        executor2.gracefully_exit()
    assert executor2.stop_event.is_set() is True


# ===========================================================================
# 4. Live Broker order processing, option lifecycle, and subscriber edge cases
# ===========================================================================


def test_live_broker_option_lifecycle_events_tolerate_none_asset_and_update_positions():
    broker = _FakeLiveBroker()
    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2027, 6, 18), strike=500.0, right="call")

    # 1) order.asset is None -> must not crash with AttributeError on order.asset.symbol
    none_asset_order = MagicMock()
    none_asset_order.identifier = "opt-none-asset"
    none_asset_order.strategy = "LiveLifecycleStrategy"
    none_asset_order.side = "sell"
    none_asset_order.asset = None
    broker._process_cash_settlement(none_asset_order, price=0.0, quantity=2)
    assert none_asset_order.status == broker.CASH_SETTLED

    # 2) Valid option with existing position across all 4 option lifecycle events
    pos = Position("LiveLifecycleStrategy", opt, 2, avg_fill_price=10.0)
    broker._filled_positions.append(pos)
    for fn, expected_status in [
        (broker._process_assigned_option, broker.ASSIGNED),
        (broker._process_exercised_option, broker.EXERCISED),
        (broker._process_cash_settlement, broker.CASH_SETTLED),
    ]:
        o = Order("LiveLifecycleStrategy", opt, 2, Order.OrderSide.SELL)
        o.identifier = f"opt-{expected_status}"
        fn(o, price=0.0, quantity=2)
        assert o.status == expected_status
        assert o in pos.orders


def test_live_broker_partial_and_full_fill_handle_none_asset_and_multileg():
    broker = _FakeLiveBroker()

    # Partially filled order with asset=None must not crash on order.asset.asset_type
    bare_order = MagicMock()
    bare_order.identifier = "partial-none-asset"
    bare_order.order_class = Order.OrderClass.SIMPLE
    bare_order.asset = None
    bare_order.strategy = "LiveLifecycleStrategy"
    bare_order.to_position.return_value = None
    res_order, res_pos = broker._process_partially_filled_order(bare_order, price=10.0, quantity=1)
    assert res_order is bare_order
    assert res_pos is None

    # MULTILEG partial fill returns (order, None); full fill returns None
    ml = Order("LiveLifecycleStrategy", Asset("SPY"), 2, Order.OrderSide.BUY, order_class=Order.OrderClass.MULTILEG)
    ml.identifier = "ml-1"
    o_out, p_out = broker._process_partially_filled_order(ml, price=45.0, quantity=1)
    assert o_out is ml and p_out is None
    assert broker._process_filled_order(ml, price=46.0, quantity=2) is None

    # Crypto partial & full fills invoke _process_crypto_quote
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usdt = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    c_order = Order("LiveLifecycleStrategy", btc, 1, Order.OrderSide.BUY, quote=usdt)
    c_order.identifier = "btc-1"
    broker._process_partially_filled_order(c_order, price=60_000.0, quantity=0.5)
    broker._process_filled_order(c_order, price=60_100.0, quantity=0.5)
    assert len(broker._crypto_quote_calls) == 2

    # Non-multileg filled order where order.to_position returns None logs error and returns None
    bad_fill = MagicMock()
    bad_fill.identifier = "fill-invalid-pos"
    bad_fill.order_class = Order.OrderClass.SIMPLE
    bad_fill.asset = None
    bad_fill.strategy = "LiveLifecycleStrategy"
    bad_fill.to_position.return_value = None
    assert broker._process_filled_order(bad_fill, price=10.0, quantity=1) is None


def test_live_broker_on_new_and_canceled_order_tolerate_subscriber_without_name_attr():
    broker = _FakeLiveBroker()
    received_events = []

    class _SubscriberWithUnderscoreNameOnly:
        NEW_ORDER = "new_order"
        CANCELED_ORDER = "canceled_order"
        _name = "LiveLifecycleStrategy"

        def __init__(self):
            self.strategy = _DummyLiveStrategy(broker=broker)

        def add_event(self, event_name, payload):
            received_events.append((event_name, payload))

    sub = _SubscriberWithUnderscoreNameOnly()
    broker._subscribers.append(sub)
    broker._get_subscriber = lambda strategy_name: sub

    order = Order("LiveLifecycleStrategy", Asset("SPY"), 1, Order.OrderSide.BUY)
    order.identifier = "sub-no-name-1"

    # Previously crashed with AttributeError: no attribute 'name' on live brokers!
    broker._on_new_order(order)
    broker._on_canceled_order(order)
    assert [ev for ev, _ in received_events] == ["new_order", "canceled_order"]


# ===========================================================================
# 5. Live StrategyExecutor full order-class & event lifecycle matrix
# ===========================================================================


@pytest.mark.parametrize(
    "order_class",
    [
        Order.OrderClass.SIMPLE,
        Order.OrderClass.MULTILEG,
        Order.OrderClass.BRACKET,
        Order.OrderClass.OCO,
        Order.OrderClass.OTO,
    ],
)
def test_live_strategy_executor_event_matrix_across_all_order_classes(order_class):
    broker = _FakeLiveBroker()
    strategy = _DummyLiveStrategy(broker=broker, portfolio_value=0.0)
    executor = StrategyExecutor(strategy)

    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2027, 6, 18), strike=500.0, right="call")
    child_limit = Order(
        strategy.name, opt, 2, Order.OrderSide.SELL_TO_CLOSE, order_type=Order.OrderType.LIMIT, limit_price=15.0
    )
    child_stop = Order(
        strategy.name, opt, 2, Order.OrderSide.SELL_TO_CLOSE, order_type=Order.OrderType.STOP, stop_price=5.0
    )
    order_kwargs = dict(
        strategy=strategy.name,
        asset=Asset("SPY", asset_type=Asset.AssetType.STOCK),
        quantity=1,
        side=Order.OrderSide.BUY,
        order_class=order_class,
        order_type=Order.OrderType.LIMIT,
        limit_price=500.0,
    )
    if order_class == Order.OrderClass.OCO:
        order_kwargs["child_orders"] = [child_limit, child_stop]
    elif order_class != Order.OrderClass.SIMPLE:
        order_kwargs["child_orders"] = [child_limit]
    order = Order(**order_kwargs)
    order.identifier = f"matrix-{order_class.value}"

    pos = None if order_class == Order.OrderClass.MULTILEG else Position(strategy.name, order.asset, 1, avg_fill_price=500.0)

    executor._on_new_order(order)
    executor._on_partially_filled_order(pos, order, price=500.0, quantity=0.5, multiplier=1)
    executor._on_filled_order(pos, order, price=500.0, quantity=1.0, multiplier=1)
    executor._on_canceled_order(order)
    executor._on_error_order(order, "simulated error")

    assert len(strategy.new_orders) == 1
    assert len(strategy.partial_fills) == 1
    assert len(strategy.filled_events) == 1
    assert len(strategy.callback_events) == 1
    assert len(strategy.canceled_orders) == 1
    assert len(strategy.error_events) == 1
    assert len(strategy.discord_messages) == 1


def test_live_executor_error_order_variants_wake_on_fill_persist_error_and_abrupt_closing():
    broker = _FakeLiveBroker()
    strategy = _DummyLiveStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    # 1) _on_error_order falls back to 1-arg signature when user overrides on_error_order(self, order)
    one_arg_seen = []
    strategy.on_error_order = lambda order: one_arg_seen.append(order)
    order = Order(strategy.name, Asset("SPY"), 1, Order.OrderSide.BUY)
    executor._on_error_order(order, "err-msg")
    assert one_arg_seen == [order]

    # 2) _on_error_order handles strategy without on_error_order attribute
    delattr(strategy, "on_error_order")
    executor._on_error_order(order, "unhandled-err")

    # 3) _persist_variables_after_order_event isolates DB backup exceptions
    strategy.backup_variables_to_db = MagicMock(side_effect=RuntimeError("db blip"))
    executor._persist_variables_after_order_event()

    # 4) _wake_iteration_after_fill wakes APScheduler job on fill + respects debounce and partial flag
    fake_job = MagicMock()
    fake_scheduler = MagicMock()
    fake_scheduler.running = True
    fake_scheduler.get_job.return_value = fake_job
    executor.scheduler = fake_scheduler
    executor.cron_count_target = 5
    strategy.wake_iteration_on_fill = True
    strategy.wake_iteration_on_partial_fill = False

    # Partial ignored when wake_iteration_on_partial_fill is False
    executor._wake_iteration_after_fill(partial=True)
    assert fake_job.modify.call_count == 0

    # Full fill wakes job immediately
    executor._wake_iteration_after_fill(partial=False)
    assert fake_job.modify.call_count == 1
    assert executor.cron_count == 4

    # Second immediate call within 0.25s is debounced
    executor._wake_iteration_after_fill(partial=False)
    assert fake_job.modify.call_count == 1

    # 5) _on_abrupt_closing runs once and is idempotent on second signal
    strategy.backup_variables_to_db = MagicMock()
    executor.scheduler = None
    executor._on_abrupt_closing(KeyboardInterrupt())
    executor._on_abrupt_closing(KeyboardInterrupt())
    assert strategy.abrupt_closing_count == 1


def test_live_account_summary_full_end_to_end_pipeline():
    """Exercises send_account_summary_to_discord -> calculate_returns -> spark chart -> result text -> HTTP POST."""
    plt.close("all")
    strategy = _DummyLiveStrategy(portfolio_value=11_000.0, cash=3_000.0)
    ny = pytz.timezone("America/New_York")
    now = datetime.now(ny)
    history_df = pd.DataFrame(
        {
            "id": ["s1", "s2"],
            "datetime": [now - timedelta(days=10), now - timedelta(hours=6)],
            "portfolio_value": [10_000.0, 10_500.0],
            "cash": [5_000.0, 3_500.0],
            "strategy_id": [strategy.strategy_id, strategy.strategy_id],
        }
    )
    strategy.get_stats_from_database = lambda table: history_df.copy()
    strategy.to_sql = lambda df, table, if_exists="append", index=True: None
    strategy.calculate_returns = lambda: _Strategy.calculate_returns(strategy)
    strategy.send_spark_chart_to_discord = lambda df, pv, ts: _Strategy.send_spark_chart_to_discord(strategy, df, pv, ts)
    strategy.send_result_text_to_discord = lambda txt, pv, cash: _Strategy.send_result_text_to_discord(strategy, txt, pv, cash)
    strategy.send_discord_message = lambda msg, image_buf=None, silent=True: _Strategy.send_discord_message(
        strategy, msg, image_buf=image_buf, silent=silent
    )
    strategy.should_send_account_summary_to_discord = lambda: _Strategy.should_send_account_summary_to_discord(strategy)

    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    strategy._prices = {spy: 500.0}
    strategy._positions = [Position(strategy, spy, 16, avg_fill_price=480.0)]

    ok_resp = SimpleNamespace(status_code=204, text="")
    with patch("lumibot.strategies._strategy.time.sleep"), patch(
        "lumibot.strategies._strategy.requests.post", return_value=ok_resp
    ) as mock_post:
        _Strategy.send_account_summary_to_discord(strategy)

    # Spark chart + 7-day >3% rocket alert + account summary text = 3 Discord posts
    assert mock_post.call_count == 3
    assert plt.get_fignums() == []


def test_live_sync_broker_retries_balance_failure_and_processes_held_trades_and_positions():
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    pos = Position("LiveLifecycleStrategy", spy, 10, avg_fill_price=500.0)
    broker = _FakeLiveBroker(balances=(5_000.0, 5_000.0, 10_000.0), positions=[pos])
    strategy = _DummyLiveStrategy(broker=broker)
    executor = StrategyExecutor(strategy)

    attempts = {"n": 0}

    def _flaky_balances(quote_asset, strat):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("transient balance timeout")
        return (5_000.0, 5_000.0, 10_000.0)

    broker._get_balances_at_broker = _flaky_balances
    held_processed = []
    broker._held_trades.append(("dummy",))
    broker.process_held_trades = lambda: (held_processed.append(True), broker._held_trades.clear())

    executor.sync_broker()

    # 1st attempt raises, 2nd succeeds and drains held trade, 3rd re-syncs balances after drain.
    assert attempts["n"] == 3
    assert len(held_processed) >= 1
    assert broker._held_trades == []
    assert strategy._cash == 5_000.0
    assert strategy.portfolio_value == 10_000.0
    assert any(p.asset == spy for p in broker._filled_positions.get_list())


def test_live_broker_foreign_order_filtering_and_missing_subscriber_paths():
    broker = _FakeLiveBroker()
    strategy = _DummyLiveStrategy(broker=broker)
    executor = StrategyExecutor(strategy)
    broker._subscribers.append(executor)
    broker._get_subscriber = lambda name: executor if name in ("LiveLifecycleStrategy", "OtherStrategy") else None

    foreign = Order("OtherStrategy", Asset("SPY"), 1, Order.OrderSide.BUY)
    foreign.identifier = "foreign-1"
    broker._on_new_order(foreign)
    broker._on_canceled_order(foreign)
    broker._on_partially_filled_order(None, foreign, 500.0, 1, 1)
    broker._on_filled_order(None, foreign, 500.0, 1, 1)
    assert broker._foreign_callback_count == 4
    assert strategy.new_orders == []
    assert strategy.canceled_orders == []
    assert strategy.partial_fills == []
    assert strategy.filled_events == []

    # Missing subscriber logs error cleanly without raising
    orphan = Order("UnknownStrategy", Asset("SPY"), 1, Order.OrderSide.BUY)
    orphan.identifier = "orphan-1"
    broker._on_partially_filled_order(None, orphan, 500.0, 1, 1)
    broker._on_filled_order(None, orphan, 500.0, 1, 1)

