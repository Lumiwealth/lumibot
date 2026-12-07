"""Regression tests for persistent always-on state file & SIGTERM graceful flush."""

from __future__ import annotations

import json
import signal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lumibot.strategies._strategy import _Strategy
from lumibot.traders.trader import Trader


class _MinimalLiveStrategy:
    """Minimal harness bound to _Strategy state-file methods."""

    is_backtesting = False

    def __init__(self):
        self.logger = MagicMock()
        self._last_backup_state = None
        self.vars = MagicMock()
        self._vars_data: dict = {}
        self.vars.all.side_effect = lambda: dict(self._vars_data)
        self.vars.set.side_effect = lambda k, v: self._vars_data.__setitem__(k, v)
        self.broker = None
        self._name = "AlwaysOnTest"
        self.should_backup_variables_to_database = False
        self.db_connection_str = None

    _scheduled_state_enabled = _Strategy._scheduled_state_enabled
    _encode_variable_for_backup = staticmethod(_Strategy._encode_variable_for_backup)
    _decode_variable_from_backup = staticmethod(_Strategy._decode_variable_from_backup)
    _serialize_variables_for_backup = _Strategy._serialize_variables_for_backup
    _deserialize_variables_from_backup = _Strategy._deserialize_variables_from_backup
    _backup_variables_to_scheduled_state_file = _Strategy._backup_variables_to_scheduled_state_file
    _load_variables_from_scheduled_state_file = _Strategy._load_variables_from_scheduled_state_file
    _checkpoint_order_ownership = lambda self: None
    _restore_order_ownership = lambda self: None
    _restore_legacy_assets = staticmethod(lambda decoded, _existing: decoded)
    backup_variables_to_db = _Strategy.backup_variables_to_db
    load_variables_from_db = _Strategy.load_variables_from_db


def test_persistent_state_enabled_for_always_on_live_bot(monkeypatch, tmp_path):
    state_file = tmp_path / "state.json"
    monkeypatch.delenv("LUMIBOT_SCHEDULED_EXECUTION", raising=False)
    monkeypatch.setenv("LUMIBOT_PERSISTENT_STATE_ENABLED", "true")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_BACKEND", "s3")

    strat = _MinimalLiveStrategy()
    assert strat._scheduled_state_enabled() is True

    strat._vars_data["open_spreads"] = [{"symbol": "SPY", "qty": 2}]
    strat.backup_variables_to_db()
    assert state_file.exists()
    saved = json.loads(state_file.read_text(encoding="utf-8"))
    assert saved["open_spreads"] == [{"symbol": "SPY", "qty": 2}]

    # Reload into a fresh strategy instance (simulates restart after AWS retirement)
    restarted = _MinimalLiveStrategy()
    restarted.load_variables_from_db()
    assert restarted._vars_data["open_spreads"] == [{"symbol": "SPY", "qty": 2}]


def test_persistent_state_disabled_when_backtesting_or_backend_none(monkeypatch, tmp_path):
    state_file = tmp_path / "state.json"
    monkeypatch.setenv("LUMIBOT_PERSISTENT_STATE_ENABLED", "true")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_BACKEND", "none")

    strat = _MinimalLiveStrategy()
    assert strat._scheduled_state_enabled() is False

    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_BACKEND", "s3")
    strat.is_backtesting = True
    assert strat._scheduled_state_enabled() is False


def test_trader_registers_sigterm_handler_to_stop_pool(monkeypatch):
    registered: dict[int, object] = {}
    orig_signal = signal.signal

    def fake_signal(sig, handler):
        registered[sig] = handler
        return orig_signal(sig, signal.SIG_DFL) if sig == signal.SIGINT else None

    monkeypatch.setattr(signal, "signal", fake_signal)

    trader = Trader(backtest=False)
    mock_strat = SimpleNamespace(
        _name="AlwaysOnSigterm",
        is_backtesting=False,
        broker=SimpleNamespace(
            IS_BACKTESTING_BROKER=False,
            is_backtesting_broker=lambda: False,
            _close_connection=lambda: None,
        ),
        backup_variables_to_db=MagicMock(),
    )
    trader._strategies = [mock_strat]
    monkeypatch.setattr(trader, "_set_logger", lambda: None)
    monkeypatch.setattr(trader, "_init_pool", lambda: None)
    monkeypatch.setattr(trader, "_start_pool", lambda: None)
    monkeypatch.setattr(trader, "_join_pool", lambda: None)
    monkeypatch.setattr(trader, "_collect_analysis", lambda: {})
    monkeypatch.setattr(trader, "_get_backtest_profiling_config", lambda **_kw: None)

    trader.run_all(async_=False)

    assert signal.SIGINT in registered
    assert registered[signal.SIGINT] == trader._stop_pool
    assert signal.SIGTERM in registered
    assert registered[signal.SIGTERM] == trader._stop_pool


def test_resident_live_bot_does_not_rewind_callback_vars_on_next_iteration(monkeypatch, tmp_path):
    """Regression: resident always-on live bots must not overwrite live self.vars from disk on iteration 2+.

    Between iteration 1 and iteration 2, on_filled_order records a hedge in self.vars.
    Reloading scheduled_state.json on iteration 2 previously rewound self.vars back to
    iteration 1's snapshot, causing duplicate hedge orders for the same fill.
    """
    state_file = tmp_path / "state.json"
    monkeypatch.delenv("LUMIBOT_SCHEDULED_EXECUTION", raising=False)
    monkeypatch.setenv("LUMIBOT_PERSISTENT_STATE_ENABLED", "true")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_BACKEND", "s3")

    strat = _MinimalLiveStrategy()
    # Iteration 1 start: no file yet -> first load runs
    strat.load_variables_from_db()
    strat._vars_data["hedged"] = False
    strat._vars_data["hedged_order_ids"] = set()
    # Iteration 1 end: persists hedged=False to disk
    strat.backup_variables_to_db()

    # Between iterations: on_filled_order mutates live in-memory self.vars
    strat._vars_data["hedged"] = True
    strat._vars_data["hedged_order_ids"].add("1008913431478")

    # Iteration 2 start: load_variables_from_db must NOT rewind in-memory state from disk
    strat.load_variables_from_db()
    assert strat._vars_data["hedged"] is True
    assert isinstance(strat._vars_data["hedged_order_ids"], set)
    assert "1008913431478" in strat._vars_data["hedged_order_ids"]
    strat._vars_data["hedged_order_ids"].add("1008913431499")
    assert "1008913431499" in strat._vars_data["hedged_order_ids"]


def test_scheduled_state_preserves_set_and_chains_types_and_heals_legacy_sets(monkeypatch, tmp_path):
    """Regression: set and Chains survive backup/restore without degrading to list/dict."""
    from lumibot.entities import Chains

    state_file = tmp_path / "state.json"
    monkeypatch.delenv("LUMIBOT_SCHEDULED_EXECUTION", raising=False)
    monkeypatch.setenv("LUMIBOT_PERSISTENT_STATE_ENABLED", "true")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_BACKEND", "s3")

    strat = _MinimalLiveStrategy()
    strat._restore_legacy_assets = _Strategy._restore_legacy_assets
    strat._vars_data["seen_ids"] = {"ord-1", "ord-2"}
    strat._vars_data["chain_cache"] = {
        "LW": Chains({"Multiplier": 100, "Exchange": "SMART", "Chains": {"CALL": {"2026-12-18": [50.0]}, "PUT": {}}})
    }
    strat.backup_variables_to_db()

    restarted = _MinimalLiveStrategy()
    restarted._restore_legacy_assets = _Strategy._restore_legacy_assets
    restarted.load_variables_from_db()
    assert isinstance(restarted._vars_data["seen_ids"], set)
    assert restarted._vars_data["seen_ids"] == {"ord-1", "ord-2"}
    restarted._vars_data["seen_ids"].add("ord-3")
    assert "ord-3" in restarted._vars_data["seen_ids"]

    restored_chain = restarted._vars_data["chain_cache"]["LW"]
    assert isinstance(restored_chain, Chains)
    assert restored_chain.calls() == {"2026-12-18": [50.0]}
    assert restored_chain.puts() == {}

    # Legacy file written by older LumiBot versions stored sets as plain JSON lists.
    legacy_file = tmp_path / "legacy_state.json"
    legacy_file.write_text(json.dumps({"seen_ids": ["legacy-1", "legacy-2"]}), encoding="utf-8")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(legacy_file))
    healed = _MinimalLiveStrategy()
    healed._restore_legacy_assets = _Strategy._restore_legacy_assets
    healed._vars_data["seen_ids"] = set()
    healed.load_variables_from_db()
    assert isinstance(healed._vars_data["seen_ids"], set)
    assert healed._vars_data["seen_ids"] == {"legacy-1", "legacy-2"}


def test_order_lifecycle_callbacks_persist_vars_to_scheduled_state(monkeypatch, tmp_path):
    """Regression: order fill/partial/cancel/error callbacks immediately flush self.vars to persistent state."""
    from lumibot.entities import Asset, Order, Position
    from lumibot.strategies.strategy_executor import StrategyExecutor

    state_file = tmp_path / "callback_state.json"
    monkeypatch.delenv("LUMIBOT_SCHEDULED_EXECUTION", raising=False)
    monkeypatch.setenv("LUMIBOT_PERSISTENT_STATE_ENABLED", "true")
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_BACKEND", "s3")

    strat = _MinimalLiveStrategy()
    strat.name = "AlwaysOnTest"
    strat.portfolio_value = 10000.0
    strat.hide_trades = False
    strat.send_discord_message = MagicMock()
    strat.log_message = MagicMock()
    strat.wake_iteration_on_fill = False
    strat.broker = SimpleNamespace(
        IS_BACKTESTING_BROKER=False,
        order_belongs_to_local_strategy=lambda order, name: True,
        _record_fill_callback_entry=lambda: None,
        _speed_summary=lambda: SimpleNamespace(fill_callback=lambda *a, **k: None, maybe_emit=lambda *a, **k: None),
    )

    def _on_filled(position, order, price, quantity, multiplier):
        strat._vars_data["hedged_ids"] = {str(order.identifier)}

    def _on_partial(position, order, price, quantity, multiplier):
        strat._vars_data["partial_qty"] = float(quantity)

    def _on_canceled(order):
        strat._vars_data["canceled_id"] = str(order.identifier)

    def _on_error(order, error=None):
        strat._vars_data["error_id"] = str(order.identifier)

    strat.on_trading_iteration = lambda: None
    strat.on_filled_order = _on_filled
    strat.on_partially_filled_order = _on_partial
    strat.on_canceled_order = _on_canceled
    strat.on_error_order = _on_error

    executor = StrategyExecutor(strat)
    asset = Asset("LW")
    order = Order(strategy="AlwaysOnTest", asset=asset, quantity=100, side=Order.OrderSide.BUY)
    order.identifier = "ord-live-fill-1"
    pos = Position(strategy="AlwaysOnTest", asset=asset, quantity=100)

    executor._on_filled_order(pos, order, 10.0, 100, 1)
    assert state_file.exists(), "on_filled_order must persist self.vars immediately"
    restarted = _MinimalLiveStrategy()
    restarted.load_variables_from_db()
    assert restarted._vars_data["hedged_ids"] == {"ord-live-fill-1"}

    executor._on_partially_filled_order(pos, order, 10.0, 50, 1)
    restarted2 = _MinimalLiveStrategy()
    restarted2.load_variables_from_db()
    assert restarted2._vars_data["partial_qty"] == 50.0

    executor._on_canceled_order(order)
    restarted3 = _MinimalLiveStrategy()
    restarted3.load_variables_from_db()
    assert restarted3._vars_data["canceled_id"] == "ord-live-fill-1"

    executor._on_error_order(order, "rejected")
    restarted4 = _MinimalLiveStrategy()
    restarted4.load_variables_from_db()
    assert restarted4._vars_data["error_id"] == "ord-live-fill-1"
