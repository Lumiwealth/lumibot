from __future__ import annotations

import logging
from datetime import date
from decimal import Decimal
from unittest.mock import MagicMock

from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset, Order, SmartLimitConfig, SmartLimitPreset
from lumibot.strategies.strategy_executor import StrategyExecutor


class _DummyLiveBroker:
    IS_BACKTESTING_BROKER = False

    def order_belongs_to_local_strategy(self, order, strategy_name):
        return True

    def _record_fill_callback_entry(self):
        return None

    def _record_foreign_callback(self):
        return None

    def _speed_summary(self):
        recorder = MagicMock()
        return recorder


class _DummyLiveStrategy:
    def __init__(self, *, portfolio_value: float = 10_000.0, hide_trades: bool = False):
        self.name = "TestMultilegStrategy"
        self._name = self.name
        self._first_iteration = False
        self.broker = _DummyLiveBroker()
        self.hide_trades = hide_trades
        self.portfolio_value = portfolio_value
        self.logger = logging.getLogger("test_strategy_executor_multileg_fill")
        self.discord_messages: list[tuple[str, bool]] = []
        self.filled_events: list[tuple] = []
        self.callback_events: list[tuple] = []
        self.logged_messages: list[str] = []
        self.submitted_orders: list[tuple] = []

    def on_trading_iteration(self):
        return None

    def on_filled_order(self, position, order, price, quantity, multiplier):
        self.filled_events.append((position, order, price, quantity, multiplier))

    def _filled_order_callback(self, executor, position, order, price, quantity, multiplier):
        self.callback_events.append((position, order, price, quantity, multiplier))

    def send_discord_message(self, message, silent=False):
        self.discord_messages.append((message, silent))

    def log_message(self, message, color=None, broadcast=False):
        self.logged_messages.append(str(message))

    def submit_orders(self, orders, **kwargs):
        self.submitted_orders.append((orders, kwargs))
        return orders


def _make_multileg_option_parent_order() -> Order:
    expiry = date(2027, 6, 18)
    long_call = Asset(
        "SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=expiry,
        strike=500.0,
        right=Asset.OptionRight.CALL,
    )
    short_call = Asset(
        "SPY",
        asset_type=Asset.AssetType.OPTION,
        expiration=expiry,
        strike=530.0,
        right=Asset.OptionRight.CALL,
    )
    leg1 = Order(
        strategy="TestMultilegStrategy",
        asset=long_call,
        quantity=4,
        side=Order.OrderSide.BUY_TO_OPEN,
        order_type=Order.OrderType.SMART_LIMIT,
    )
    leg2 = Order(
        strategy="TestMultilegStrategy",
        asset=short_call,
        quantity=2,
        side=Order.OrderSide.SELL_TO_OPEN,
        order_type=Order.OrderType.SMART_LIMIT,
    )
    parent = Order(
        strategy="TestMultilegStrategy",
        asset=Asset("SPY", asset_type=Asset.AssetType.STOCK),
        quantity=2,
        side=Order.OrderSide.BUY_TO_OPEN,
        order_class=Order.OrderClass.MULTILEG,
        order_type=Order.OrderType.LIMIT,
        limit_price=46.0,
        child_orders=[leg1, leg2],
    )
    return parent


def test_live_multileg_filled_order_with_none_position_does_not_crash():
    """Live multileg fills pass position=None from Broker._process_filled_order.

    StrategyExecutor._on_filled_order must not raise AttributeError on position.asset,
    must apply the option leg multiplier to the Discord trade total, and must still
    invoke strategy.on_filled_order and _filled_order_callback.
    """
    strategy = _DummyLiveStrategy(portfolio_value=10_000.0, hide_trades=False)
    executor = StrategyExecutor(strategy)
    parent_order = _make_multileg_option_parent_order()

    executor._on_filled_order(
        position=None,
        order=parent_order,
        price=46.0,
        quantity=2.0,
        multiplier=1,
    )

    assert len(strategy.filled_events) == 1
    assert strategy.filled_events[0][0] is None
    assert len(strategy.callback_events) == 1
    assert len(strategy.discord_messages) == 1

    msg, silent = strategy.discord_messages[0]
    assert silent is False
    assert "SPY" in msg
    assert "multileg (2 legs)" in msg
    assert "Trade Total = $9,200.00" in msg
    assert "92% of the account" in msg


def test_live_filled_order_handles_none_fields_and_decimal_price():
    """Live fill notifications tolerate None asset/side/price/quantity and Decimal inputs."""
    strategy = _DummyLiveStrategy(portfolio_value=25_000.0, hide_trades=False)
    executor = StrategyExecutor(strategy)

    bare_order = MagicMock()
    bare_order.identifier = "ord-bare-1"
    bare_order.strategy = strategy.name
    bare_order.tag = None
    bare_order.asset = None
    bare_order.side = None
    bare_order.order_class = Order.OrderClass.MULTILEG
    bare_order.child_orders = []
    bare_order.is_buy_order.return_value = False

    executor._on_filled_order(
        position=None,
        order=bare_order,
        price=None,
        quantity=None,
        multiplier=None,
    )

    assert len(strategy.callback_events) == 1
    assert len(strategy.discord_messages) == 1
    assert "unknown asset" in strategy.discord_messages[0][0]

    # Decimal price * Decimal quantity must not raise TypeError
    decimal_order = _make_multileg_option_parent_order()
    executor._on_filled_order(
        position=None,
        order=decimal_order,
        price=Decimal("12.50"),
        quantity=Decimal("2"),
        multiplier=100,
    )

    assert len(strategy.callback_events) == 2
    assert "Trade Total = $2,500.00" in strategy.discord_messages[1][0]


def test_live_filled_order_discord_failure_never_crashes_strategy(caplog):
    """Errors inside Discord notification delivery must not crash or leak webhook URLs."""
    strategy = _DummyLiveStrategy(portfolio_value=10_000.0, hide_trades=False)
    secret_url = "https://discord.com/api/webhooks/123456/secret-token-value"
    strategy.send_discord_message = MagicMock(side_effect=RuntimeError(f"POST {secret_url} failed"))
    executor = StrategyExecutor(strategy)
    parent_order = _make_multileg_option_parent_order()

    with caplog.at_level(logging.WARNING, logger="test_strategy_executor_multileg_fill"):
        executor._on_filled_order(
            position=None,
            order=parent_order,
            price=46.0,
            quantity=2.0,
            multiplier=1,
        )

    assert len(strategy.filled_events) == 1
    assert len(strategy.callback_events) == 1
    assert "RuntimeError" in caplog.text
    assert secret_url not in caplog.text
    assert "secret-token-value" not in caplog.text


def test_live_mixed_stock_option_multileg_does_not_apply_option_multiplier():
    """Mixed stock + option combos must not scale the whole combo price by 100."""
    strategy = _DummyLiveStrategy(portfolio_value=50_000.0, hide_trades=False)
    executor = StrategyExecutor(strategy)

    stock_leg = Order(
        strategy=strategy.name,
        asset=Asset("SPY", asset_type=Asset.AssetType.STOCK),
        quantity=100,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
    )
    opt_leg = Order(
        strategy=strategy.name,
        asset=Asset(
            "SPY",
            asset_type=Asset.AssetType.OPTION,
            expiration=date(2027, 6, 18),
            strike=530.0,
            right=Asset.OptionRight.CALL,
        ),
        quantity=1,
        side=Order.OrderSide.SELL_TO_OPEN,
        order_type=Order.OrderType.LIMIT,
    )
    combo = Order(
        strategy=strategy.name,
        asset=Asset("SPY", asset_type=Asset.AssetType.STOCK),
        quantity=1,
        side=Order.OrderSide.BUY,
        order_class=Order.OrderClass.MULTILEG,
        order_type=Order.OrderType.LIMIT,
        child_orders=[stock_leg, opt_leg],
    )

    executor._on_filled_order(position=None, order=combo, price=480.0, quantity=1.0, multiplier=1)
    assert len(strategy.discord_messages) == 1
    assert "Trade Total = $480.00" in strategy.discord_messages[0][0]


def test_options_helper_execute_orders_logs_smart_limit_accurately():
    """OptionsHelper.execute_orders should not log 'without a limit price' for SMART_LIMIT or limit legs."""
    strategy = _DummyLiveStrategy()
    helper = OptionsHelper(strategy)

    expiry = date(2027, 6, 18)
    call_a = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=500.0, right=Asset.OptionRight.CALL)
    call_b = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=520.0, right=Asset.OptionRight.CALL)

    smart_orders = [
        Order(
            strategy=strategy.name,
            asset=call_a,
            quantity=2,
            side=Order.OrderSide.BUY_TO_OPEN,
            smart_limit=SmartLimitConfig(preset=SmartLimitPreset.NORMAL),
        ),
        Order(
            strategy=strategy.name,
            asset=call_b,
            quantity=1,
            side=Order.OrderSide.SELL_TO_OPEN,
            smart_limit=SmartLimitConfig(preset=SmartLimitPreset.NORMAL),
        ),
    ]
    assert helper.execute_orders(smart_orders) is True
    assert any("SMART_LIMIT" in m for m in strategy.logged_messages)
    assert not any("without a limit price" in m for m in strategy.logged_messages)

    strategy.logged_messages.clear()
    limit_orders = [
        Order(
            strategy=strategy.name,
            asset=call_a,
            quantity=2,
            side=Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
            limit_price=25.0,
        ),
        Order(
            strategy=strategy.name,
            asset=call_b,
            quantity=1,
            side=Order.OrderSide.SELL_TO_OPEN,
            order_type=Order.OrderType.LIMIT,
            limit_price=12.0,
        ),
    ]
    assert helper.execute_orders(limit_orders) is True
    assert any("without a limit price" in m for m in strategy.logged_messages)

    strategy.logged_messages.clear()
    market_orders = [
        Order(
            strategy=strategy.name,
            asset=call_a,
            quantity=2,
            side=Order.OrderSide.BUY_TO_OPEN,
            order_type=Order.OrderType.MARKET,
        ),
        Order(
            strategy=strategy.name,
            asset=call_b,
            quantity=1,
            side=Order.OrderSide.SELL_TO_OPEN,
            order_type=Order.OrderType.MARKET,
        ),
    ]
    assert helper.execute_orders(market_orders) is True
    assert any("without a limit price" in m for m in strategy.logged_messages)


def test_live_single_leg_and_hide_trades_preserve_notification_format():
    """Single-leg fills keep using position.asset and hide_trades keeps hiding trade details."""
    strategy = _DummyLiveStrategy(portfolio_value=20_000.0, hide_trades=False)
    executor = StrategyExecutor(strategy)

    stock_asset = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
    position = MagicMock()
    position.asset = stock_asset
    order = Order(
        strategy=strategy.name,
        asset=stock_asset,
        quantity=10,
        side=Order.OrderSide.BUY,
        order_type=Order.OrderType.LIMIT,
        limit_price=200.0,
    )

    executor._on_filled_order(position=position, order=order, price=200.0, quantity=10.0, multiplier=1)
    assert len(strategy.discord_messages) == 1
    msg, _ = strategy.discord_messages[0]
    assert "AAPL" in msg
    assert "Trade Total = $2,000.00" in msg
    assert "10% of the account" in msg

    hidden_strategy = _DummyLiveStrategy(portfolio_value=20_000.0, hide_trades=True)
    hidden_executor = StrategyExecutor(hidden_strategy)
    parent_order = _make_multileg_option_parent_order()
    hidden_executor._on_filled_order(position=None, order=parent_order, price=46.0, quantity=2.0, multiplier=1)
    assert len(hidden_strategy.discord_messages) == 1
    assert "Trade executed but hidden" in hidden_strategy.discord_messages[0][0]
    assert len(hidden_strategy.callback_events) == 1


def test_broker_live_multileg_fill_end_to_end_dispatch():
    """Real Broker._process_trade_event -> StrategyExecutor.process_queue multileg fill path."""
    from lumibot.brokers.broker import Broker

    class _MinimalLiveBroker(Broker):
        IS_BACKTESTING_BROKER = False
        NAME = "MinimalLiveBroker"

        def __init__(self):
            super().__init__(name="MinimalLiveBroker", connect_stream=False, data_source=MagicMock())

        def cancel_order(self, order):
            return None

        def _modify_order(self, order, limit_price=None, stop_price=None):
            return None

        def _submit_order(self, order):
            return order

        def _get_balances_at_broker(self, quote_asset, strategy):
            return (10_000.0, 0.0, 10_000.0)

        def get_historical_account_value(self):
            return {}

        def _get_stream_object(self):
            return None

        def _register_stream_events(self):
            return None

        def _run_stream(self):
            return None

        def _pull_positions(self, strategy):
            return []

        def _pull_position(self, strategy, asset):
            return None

        def _parse_broker_order(self, response, strategy_name, strategy_object=None):
            return None

        def _pull_broker_order(self, identifier):
            return None

        def _pull_broker_all_orders(self):
            return []

        def get_timestamp(self):
            return 0.0

        def is_market_open(self):
            return True

        def get_time_to_open(self):
            return 0.0

        def get_time_to_close(self):
            return 3600.0

    broker = _MinimalLiveBroker()
    broker._first_iteration = False
    strategy = _DummyLiveStrategy(portfolio_value=10_000.0, hide_trades=False)
    strategy.broker = broker
    strategy._update_cash = MagicMock()
    executor = StrategyExecutor(strategy)
    broker._add_subscriber(executor)

    parent_order = _make_multileg_option_parent_order()
    parent_order.identifier = "live-ml-order-1"
    broker._unprocessed_orders.append(parent_order)

    broker._process_trade_event(
        parent_order,
        broker.FILLED_ORDER,
        price=46.0,
        filled_quantity=2.0,
        multiplier=1,
    )
    executor.process_queue()

    assert len(strategy.filled_events) == 1
    assert strategy.filled_events[0][0] is None
    assert len(strategy.callback_events) == 1
    assert len(strategy.discord_messages) == 1
    assert "Trade Total = $9,200.00" in strategy.discord_messages[0][0]
