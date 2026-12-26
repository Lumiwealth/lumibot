"""Offline deterministic coverage tests for agents/builtins.py and agents/manager.py gaps."""

from __future__ import annotations

import json
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from lumibot.components.agents import builtins as bi_mod
from lumibot.components.agents import manager as mgr_mod
from lumibot.components.agents.manager import AgentManager, _AgentDetailSpool
from lumibot.components.agents.runtime import BoundTool, StubAgentRuntime, agent_tool_context
from lumibot.components.agents.schemas import AgentRunResult, AgentTraceEvent


@pytest.fixture(autouse=True)
def _isolate_hosted_research_env(monkeypatch):
    """Prevent inherited BotSpot hosted research MCP config from making live calls."""
    for key in (
        "BOTSPOT_RESEARCH_MCP_URL",
        "BOTSPOT_RESEARCH_MCP_TOKEN",
        "BOTSPOT_RESEARCH_MCP_TOKEN_RENEWAL_URL",
    ):
        monkeypatch.delenv(key, raising=False)


class _Vars(dict):
    def set(self, key, value):
        self[key] = value


def _make_strategy(*, is_backtesting: bool = True, dt: datetime | None = None):
    now = dt or datetime(2026, 6, 15, 14, 30, tzinfo=timezone.utc)
    logs: list[tuple[str, str | None]] = []
    return SimpleNamespace(
        _name="CovTestStrat",
        name="CovTestStrat",
        is_backtesting=is_backtesting,
        parameters={},
        vars=_Vars(),
        broker=SimpleNamespace(datetime=now, market="NYSE"),
        get_datetime=lambda: now,
        get_positions=lambda include_cash_positions=False: [],
        get_orders=lambda: [],
        get_order=lambda oid: None,
        get_cash=lambda: 50000.0,
        get_portfolio_value=lambda: 100000.0,
        get_last_price=lambda asset, quote=None, exchange=None: 100.0,
        log_message=lambda msg, color=None: logs.append((msg, color)),
        _logs=logs,
    )


# ============================================================================
# PART 1: builtins.py gaps
# ============================================================================


def test_builtins_lazy_module_and_basic_validators():
    lm = bi_mod._LazyModule("types")
    lm._test_custom_attr = 123
    assert lm._test_custom_attr == 123
    del lm._test_custom_attr
    lm._module = lm._module
    del lm._module
    lm._module = None
    assert lm._load() is types

    assert bi_mod._parse_datetime_value("") is None
    assert bi_mod._parse_datetime_value("not-a-date") is None
    dt_utc = bi_mod._parse_datetime_value("2026-06-15T10:00:00Z")
    assert dt_utc is not None and dt_utc.tzinfo is not None

    naive = datetime(2026, 6, 15, 10, 0)
    aware = datetime(2026, 6, 15, 10, 0, tzinfo=timezone.utc)
    assert bi_mod._coerce_same_timezone(naive, aware).tzinfo == timezone.utc
    assert bi_mod._coerce_same_timezone(aware, naive).tzinfo is None
    assert bi_mod._coerce_same_timezone(naive, naive) == naive
    assert bi_mod._coerce_expiration("bad-date") == "bad-date"
    assert bi_mod._coerce_expiration(None) is None

    with pytest.raises(ValueError, match="comma-separated"):
        bi_mod._require_single_symbol_text("symbol", "AAPL,MSFT")
    with pytest.raises(ValueError, match="positive integer"):
        bi_mod._require_positive_int("n", "abc")
    with pytest.raises(ValueError, match="greater than 0"):
        bi_mod._require_positive_int("n", 0)
    with pytest.raises(ValueError, match="positive number"):
        bi_mod._require_positive_number("x", "abc")
    with pytest.raises(ValueError, match="finite number greater than 0"):
        bi_mod._require_positive_number("x", float("nan"))
    with pytest.raises(ValueError, match="nonnegative number"):
        bi_mod._require_nonnegative_number("x", "abc")
    with pytest.raises(ValueError, match="greater than or equal to 0"):
        bi_mod._require_nonnegative_number("x", -1.0)


def test_builtins_pagination_symbols_merge_and_parse_symbol_list():
    # _has_complete_unfiltered_pagination_after edge cases
    calls = [
        {"tool_name": "account_positions", "ok": True, "coverage": {"filters": {"symbol": "SPY"}}},
        {"tool_name": "account_positions", "ok": True, "coverage": {"offset": "bad", "returned": 1, "total": 2}},
        {"tool_name": "account_positions", "ok": True, "coverage": {"offset": 0, "returned": 1, "total": 2, "snapshot_id": ""}},
        {"tool_name": "account_positions", "ok": True, "coverage": {"offset": 0, "returned": 1, "total": 2, "snapshot_id": "s1"}},
        # snapshot_id changed -> resets contiguous_end
        {"tool_name": "account_positions", "ok": True, "coverage": {"offset": 5, "returned": 1, "total": 3, "snapshot_id": "s2"}},
        {"tool_name": "account_positions", "ok": True, "coverage": {"offset": 0, "returned": 2, "total": 2, "complete": True, "snapshot_id": "s3"}},
    ]
    with agent_tool_context({"tool_calls": calls}):
        assert bi_mod._has_complete_unfiltered_pagination_after("account_positions", -1) is True

    # _symbols_from_tool_argument
    assert bi_mod._symbols_from_tool_argument(None) == set()
    assert bi_mod._symbols_from_tool_argument("   ") == set()
    assert bi_mod._symbols_from_tool_argument('["aapl", "msft", ""]') == {"AAPL", "MSFT"}
    assert bi_mod._symbols_from_tool_argument("[bad-json") == {"[BAD-JSON"}
    assert bi_mod._symbols_from_tool_argument("spy, qqq, ") == {"SPY", "QQQ"}
    assert bi_mod._symbols_from_tool_argument(("nvda", "", "amd")) == {"NVDA", "AMD"}
    assert bi_mod._symbols_from_tool_argument(123) == set()

    # _merge_single_symbol
    assert bi_mod._merge_single_symbol(None, "SPY") == ["SPY"]
    assert bi_mod._merge_single_symbol("   ", "SPY") == ["SPY"]
    assert bi_mod._merge_single_symbol(["AAPL"], "SPY") == ["AAPL", "SPY"]
    assert bi_mod._merge_single_symbol("AAPL", "SPY") == "AAPL,SPY"

    # _parse_symbol_list
    assert bi_mod._parse_symbol_list(symbols='["aapl","msft"]') == ["AAPL", "MSFT"]
    assert bi_mod._parse_symbol_list(symbols="[bad,ok") == ["[BAD", "OK"]
    assert bi_mod._parse_symbol_list(symbols_json='"spy"') == ["SPY"]
    assert bi_mod._parse_symbol_list(symbols=["aapl", "AAPL"]) == ["AAPL"]
    with pytest.raises(ValueError, match="Invalid symbol at index 0"):
        bi_mod._parse_symbol_list(symbols=["   "])
    with pytest.raises(ValueError, match="list of symbols or a comma-separated string"):
        bi_mod._parse_symbol_list(symbols=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="valid JSON"):
        bi_mod._parse_symbol_list(symbols_json="{bad")
    with pytest.raises(ValueError, match="non-empty list"):
        bi_mod._parse_symbol_list(symbols_json="[]")
    with pytest.raises(ValueError, match="Invalid symbol at index 0"):
        bi_mod._parse_symbol_list(symbols_json='[""]')
    with pytest.raises(ValueError, match="at least one symbol"):
        bi_mod._parse_symbol_list(symbols=" , ")
    with pytest.raises(ValueError, match="At most 2 symbols"):
        bi_mod._parse_symbol_list(symbols=["A", "B", "C"], max_symbols=2)


def test_builtins_bars_asset_position_and_filters():
    # _bars_to_records edge cases
    assert bi_mod._bars_to_records(None) == []
    assert bi_mod._bars_to_records(SimpleNamespace()) == []

    class _BadCopyDF:
        def copy(self):
            raise RuntimeError("boom")

    assert bi_mod._bars_to_records(SimpleNamespace(df=_BadCopyDF())) == []
    assert bi_mod._bars_to_records(SimpleNamespace(df=pd.DataFrame())) == []

    idx = pd.DatetimeIndex([pd.Timestamp("2026-06-15 10:00", tz="UTC")], name="Date")
    df = pd.DataFrame({"open": [100.0], "close": [float("nan")], "volume": ["non_num"], "bid": [None]}, index=idx)
    recs = bi_mod._bars_to_records(SimpleNamespace(pandas_df=df))
    assert len(recs) == 1
    assert recs[0]["close"] is None and recs[0]["volume"] == "non_num" and recs[0]["bid"] is None

    # _bars_coarser_than_requested
    assert bi_mod._bars_coarser_than_requested(None, "invalid_ts_xyz") is False
    assert bi_mod._bars_coarser_than_requested(SimpleNamespace(timestep="day"), "minute") is True
    idx_same = pd.DatetimeIndex([pd.Timestamp("2026-06-15 10:00"), pd.Timestamp("2026-06-15 10:00")])
    assert bi_mod._bars_coarser_than_requested(SimpleNamespace(df=pd.DataFrame({"c": [1, 2]}, index=idx_same)), "minute") is False
    idx_daily = pd.DatetimeIndex([pd.Timestamp("2026-06-15"), pd.Timestamp("2026-06-16")])
    assert bi_mod._bars_coarser_than_requested(SimpleNamespace(df=pd.DataFrame({"c": [1, 2]}, index=idx_daily)), "minute") is True
    assert bi_mod._bars_coarser_than_requested(SimpleNamespace(df=pd.DataFrame({"c": [1, 2]}, index=["bad", "idx"])), "minute") is False

    # _asset_to_dict edge cases
    assert bi_mod._asset_to_dict(None) == {"symbol": "None", "type": "unknown"}

    class _WeirdAsset:
        symbol = "SPY"
        asset_type = "option"
        expiration = date(2026, 7, 17)
        strike = "not-float"
        right = "call"
        multiplier = 100
        outcome = "YES"

        def to_minimal_dict(self):
            raise RuntimeError("fail")

    ad = bi_mod._asset_to_dict(_WeirdAsset())
    assert ad["exp"] == "2026-07-17" and ad["strike"] == "not-float" and ad["mult"] == 100 and ad["outcome"] == "yes"

    # _position_to_dict edge cases
    opt_asset = SimpleNamespace(symbol="SPY", asset_type="option")
    p_bad = bi_mod._position_to_dict(SimpleNamespace(asset=opt_asset, quantity="bad"))
    assert p_bad["quantity"] == "bad"
    p_flat = bi_mod._position_to_dict(SimpleNamespace(asset=opt_asset, quantity=0))
    assert p_flat["position_side"] == "flat"
    p_short = bi_mod._position_to_dict(SimpleNamespace(asset=opt_asset, quantity=-2))
    assert p_short["closing_side"] == "buy_to_close"
    p_long = bi_mod._position_to_dict(SimpleNamespace(asset=opt_asset, quantity=2))
    assert p_long["closing_side"] == "sell_to_close"

    # _normalized_asset_filters
    assert bi_mod._normalized_asset_filters(expiration="2026-07-17", strike=500, right="call") == {
        "expiration": "2026-07-17",
        "strike": 500.0,
        "right": "CALL",
    }
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        bi_mod._normalized_asset_filters(expiration="not-a-date")
    with pytest.raises(ValueError, match="finite number"):
        bi_mod._normalized_asset_filters(strike=float("nan"))
    with pytest.raises(ValueError, match="CALL or PUT"):
        bi_mod._normalized_asset_filters(right="STRADDLE")


def test_builtins_option_legs_last_prices_delta_expiration_and_multileg(monkeypatch):
    strat = _make_strategy(is_backtesting=True)
    strat.create_order = lambda asset, qty, side, **kw: SimpleNamespace(
        asset=asset,
        quantity=qty,
        side=side,
        identifier=f"ord-{side}-{getattr(asset, 'strike', '')}",
        is_buy_order=lambda s=side: str(s).startswith("buy"),
        status="new",
    )

    # _parse_option_legs errors
    with pytest.raises(ValueError, match="valid JSON"):
        bi_mod._parse_option_legs(strat, "{bad")
    with pytest.raises(ValueError, match="at least two option legs"):
        bi_mod._parse_option_legs(strat, '[{"symbol":"SPY"}]')
    with pytest.raises(ValueError, match="must be a JSON object"):
        bi_mod._parse_option_legs(strat, '[1, 2]')
    with pytest.raises(ValueError, match="Invalid option leg at index 0"):
        bi_mod._parse_option_legs(strat, '[{"symbol":"SPY","expiration":"2026-07-17","strike":-5,"right":"call","side":"buy","quantity":1},{"symbol":"SPY","expiration":"2026-07-17","strike":500,"right":"call","side":"sell","quantity":1}]')
    with pytest.raises(ValueError, match="right must be 'call' or 'put'"):
        bi_mod._parse_option_legs(strat, '[{"symbol":"SPY","expiration":"2026-07-17","strike":500,"right":"other","side":"buy","quantity":1},{"symbol":"SPY","expiration":"2026-07-17","strike":510,"right":"call","side":"sell","quantity":1}]')
    with pytest.raises(ValueError, match="side must describe"):
        bi_mod._parse_option_legs(strat, '[{"symbol":"SPY","expiration":"2026-07-17","strike":500,"right":"call","side":"hold","quantity":1},{"symbol":"SPY","expiration":"2026-07-17","strike":510,"right":"call","side":"sell","quantity":1}]')

    # _parse_closing_option_legs errors & happy path
    with pytest.raises(ValueError, match="valid JSON"):
        bi_mod._parse_closing_option_legs(strat, "{bad")
    with pytest.raises(ValueError, match="at least two option legs"):
        bi_mod._parse_closing_option_legs(strat, '[{"symbol":"SPY"}]')
    with pytest.raises(ValueError, match="must be a JSON object"):
        bi_mod._parse_closing_option_legs(strat, '[1, 2]')
    with pytest.raises(ValueError, match="Invalid option leg at index 0"):
        bi_mod._parse_closing_option_legs(strat, '[{"symbol":"","expiration":"2026-07-17","strike":500,"right":"call"},{"symbol":"SPY","expiration":"2026-07-17","strike":510,"right":"call"}]')
    with pytest.raises(ValueError, match="right must be 'call' or 'put'"):
        bi_mod._parse_closing_option_legs(strat, '[{"symbol":"SPY","expiration":"2026-07-17","strike":500,"right":"x"},{"symbol":"SPY","expiration":"2026-07-17","strike":510,"right":"call"}]')
    with pytest.raises(ValueError, match="no open position to close"):
        bi_mod._parse_closing_option_legs(strat, '[{"symbol":"SPY","expiration":"2026-07-17","strike":500,"right":"call"},{"symbol":"SPY","expiration":"2026-07-17","strike":510,"right":"call"}]')

    from lumibot.entities import Asset

    opt_long = Asset("SPY", Asset.AssetType.OPTION, expiration=date(2026, 7, 17), strike=500.0, right="call")
    opt_short = Asset("SPY", Asset.AssetType.OPTION, expiration=date(2026, 7, 17), strike=510.0, right="call")
    strat.get_positions = lambda include_cash_positions=False: [
        SimpleNamespace(asset=opt_long, quantity=2),
        SimpleNamespace(asset=opt_short, quantity=-2),
    ]
    with pytest.raises(ValueError, match="exceeds the current position"):
        bi_mod._parse_closing_option_legs(
            strat,
            json.dumps([
                {"symbol": "SPY", "expiration": "2026-07-17", "strike": 500, "right": "call", "quantity": 5},
                {"symbol": "SPY", "expiration": "2026-07-17", "strike": 510, "right": "call", "quantity": 1},
            ]),
        )
    closing = bi_mod._parse_closing_option_legs(
        strat,
        json.dumps([
            {"symbol": "SPY", "expiration": "2026-07-17", "strike": 500, "right": "call"},
            {"symbol": "SPY", "expiration": "2026-07-17", "strike": 510, "right": "call", "quantity": 1},
        ]),
    )
    assert closing[0].side == "sell_to_close" and closing[1].side == "buy_to_close"

    # _bind_last_prices: batch with Asset key, bad float, and batch failure fallback
    class _AssetKey:
        symbol = "AAPL"

    lp_tool = bi_mod._bind_last_prices(strat, None).function
    strat.get_last_prices = lambda syms, quote=None, exchange=None: {
        _AssetKey(): 200.5,
        "BAD": "not-a-float",
        "NAN": float("nan"),
    }
    res_batch = lp_tool(symbols=["AAPL", "BAD", "NAN"])
    assert res_batch["prices"]["AAPL"] == 200.5
    assert res_batch["prices"]["BAD"] is None and res_batch["prices"]["NAN"] is None

    def fail_batch(*a, **kw):
        raise RuntimeError("no batch")

    strat.get_last_prices = fail_batch

    def per_sym_price(asset, quote=None, exchange=None):
        if asset.symbol == "FAIL":
            raise RuntimeError("err")
        if asset.symbol == "NAN":
            return float("nan")
        return 50.0

    strat.get_last_price = per_sym_price
    res_fb = lp_tool(symbols=["OK", "NAN", "FAIL"])
    assert res_fb["prices"] == {"OK": 50.0, "NAN": None, "FAIL": None}

    # _bind_options_find_strike_for_delta
    fsd = bi_mod._bind_options_find_strike_for_delta(strat, None).function
    with pytest.raises(ValueError, match="target_delta"):
        fsd(symbol="SPY", expiration="2026-07-17", right="call", target_delta=1.5)
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        fsd(symbol="SPY", expiration="bad", right="call", target_delta=0.3)

    strat.get_last_price = lambda a, **kw: None
    with pytest.raises(ValueError, match="No underlying price"):
        fsd(symbol="SPY", expiration="2026-07-17", right="call", target_delta=0.3)

    strat.get_last_price = lambda a, **kw: 500.0
    strat.get_chains = lambda u: {"Chains": {"CALL": {}}}
    fake_helper = SimpleNamespace(
        find_strike_for_delta=lambda *a, **kw: 505.0,
        get_expiration_on_or_after_date=lambda *a, **kw: date(2026, 7, 17),
        evaluate_option_market=lambda asset: SimpleNamespace(
            has_bid_ask=False, bid=None, ask=None, used_last_price_fallback=True, last_price=2.5, spread_pct=None
        ),
    )
    strat._agent_options_helper = fake_helper
    res_delta = fsd(symbol="SPY", expiration="2026-07-17", right="call", target_delta=0.3)
    assert res_delta["strike"] == 505.0 and res_delta["available"] is True

    # _backtest_last_trade_multileg_price
    strat_live = _make_strategy(is_backtesting=False)
    assert bi_mod._backtest_last_trade_multileg_price(strat_live, closing) is None
    assert bi_mod._backtest_last_trade_multileg_price(strat, []) is None

    details: list[dict] = []
    net_px = bi_mod._backtest_last_trade_multileg_price(strat, closing, price_details=details)
    assert net_px is not None and len(details) == 2

    strat._agent_options_helper.evaluate_option_market = lambda asset: SimpleNamespace(
        has_bid_ask=True, bid=1.0, ask=2.0, used_last_price_fallback=False, last_price=None, spread_pct=0.5
    )
    assert bi_mod._backtest_last_trade_multileg_price(strat, closing) is not None

    strat._agent_options_helper.evaluate_option_market = lambda asset: SimpleNamespace(
        has_bid_ask=False, bid=None, ask=None, used_last_price_fallback=False, last_price=None
    )
    assert bi_mod._backtest_last_trade_multileg_price(strat, closing) is None

    strat._agent_options_helper.evaluate_option_market = lambda asset: SimpleNamespace(
        has_bid_ask=False, bid=None, ask=None, used_last_price_fallback=True, last_price=-1.0
    )
    assert bi_mod._backtest_last_trade_multileg_price(strat, closing) is None

    # _bind_options_find_expiration
    fexp = bi_mod._bind_options_find_expiration(strat, None).function
    with pytest.raises(ValueError, match="min_days and/or target_date"):
        fexp(symbol="SPY")
    with pytest.raises(ValueError, match="min_days must be >= 0"):
        fexp(symbol="SPY", min_days=-1)
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        fexp(symbol="SPY", target_date="bad")
    res_exp = fexp(symbol="SPY", min_days=30, target_date="2026-06-16")
    assert res_exp["expiration"] == "2026-07-17" and res_exp["days_to_expiration"] == 32


def test_builtins_order_identifiers_wait_for_terminal_and_prepare_order(monkeypatch):
    # _parse_order_identifiers
    with pytest.raises(ValueError, match="valid JSON"):
        bi_mod._parse_order_identifiers(identifiers_json="{bad")
    assert bi_mod._parse_order_identifiers(identifiers_json='"id1"') == ["id1"]
    with pytest.raises(ValueError, match="non-empty list"):
        bi_mod._parse_order_identifiers(identifiers_json="[]")
    with pytest.raises(ValueError, match="Invalid identifier at index 0"):
        bi_mod._parse_order_identifiers(identifiers_json='[""]')
    with pytest.raises(ValueError, match="at least one order identifier"):
        bi_mod._parse_order_identifiers()
    assert bi_mod._parse_order_identifiers(identifier="a", identifiers_json='["a","b"]') == ["a", "b"]

    # _bind_orders_wait_for_terminal validation & backtest without sleep + live timeout
    strat = _make_strategy(is_backtesting=True)
    wft = bi_mod._bind_orders_wait_for_terminal(strat, None).function
    with pytest.raises(ValueError, match="must be numbers"):
        wft(identifier="o1", timeout_seconds="bad")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="timeout_seconds must be a finite number"):
        wft(identifier="o1", timeout_seconds=0)
    with pytest.raises(ValueError, match="poll_interval_seconds must be a finite number"):
        wft(identifier="o1", poll_interval_seconds=-1)

    state = {"polls": 0, "updated": 0, "applied": 0}

    def fake_get_order(oid):
        state["polls"] += 1
        filled = state["polls"] >= 2
        return SimpleNamespace(
            identifier=oid,
            asset=SimpleNamespace(symbol="SPY", asset_type="stock"),
            quantity=10,
            side="buy",
            status="filled" if filled else "new",
            is_filled=lambda: filled,
            is_canceled=lambda: False,
            is_active=lambda: not filled,
        )

    def proc_only_positional(s):
        pass

    strat.get_order = fake_get_order
    strat.broker.process_pending_orders = proc_only_positional
    strat.broker._update_datetime = lambda sec: state.__setitem__("updated", state["updated"] + 1)
    strat._apply_pending_backtest_trade_events = lambda: state.__setitem__("applied", state["applied"] + 1)

    class _BadActiveOrder:
        identifier = "bad_o"
        asset = SimpleNamespace(symbol="QQQ", asset_type="stock")
        quantity = 1
        side = "buy"
        status = "open"

        def is_active(self):
            raise RuntimeError("boom")

    strat.get_orders = lambda: [
        _BadActiveOrder(),
        SimpleNamespace(identifier="done", asset=SimpleNamespace(symbol="IWM", asset_type="stock"), quantity=1, side="buy", status="filled"),
        SimpleNamespace(identifier="act2", asset=SimpleNamespace(symbol="DIA", asset_type="stock"), quantity=1, side="buy", status="open"),
    ]
    res_bt = wft(identifier="o1", timeout_seconds=60.0, poll_interval_seconds=1.0)
    assert res_bt["all_terminal"] is True
    assert state["updated"] == 1 and state["applied"] == 1
    assert res_bt["account_snapshot"]["complete"] is True

    # Live mode wait_for_terminal timeout path (mocked time.monotonic & time.sleep)
    strat_live = _make_strategy(is_backtesting=False)
    strat_live.get_order = lambda oid: SimpleNamespace(
        identifier=oid,
        asset=SimpleNamespace(symbol="SPY", asset_type="stock"),
        quantity=1,
        side="buy",
        status="new",
        is_filled=lambda: False,
        is_canceled=lambda: False,
        is_active=lambda: True,
    )
    t_clock = {"t": 0.0}
    monkeypatch.setattr("time.monotonic", lambda: t_clock["t"])
    monkeypatch.setattr("time.sleep", lambda s: t_clock.__setitem__("t", t_clock["t"] + s + 1.0))
    wft_live = bi_mod._bind_orders_wait_for_terminal(strat_live, None).function
    res_live = wft_live(identifier="o1", timeout_seconds=1.0, poll_interval_seconds=0.5)
    assert res_live["timed_out"] is True

    # _prepare_agent_order order_type validation & _bind_submit_multileg_order validation
    valid_reason = "R" * 220
    with agent_tool_context({"enforce_order_readiness": False}):
        with pytest.raises(ValueError, match="requires limit_price"):
            bi_mod._prepare_agent_order(strat, symbol="SPY", quantity=1, side="buy", reason=valid_reason, order_type="limit")
        with pytest.raises(ValueError, match="requires stop_price"):
            bi_mod._prepare_agent_order(strat, symbol="SPY", quantity=1, side="buy", reason=valid_reason, order_type="stop")
        with pytest.raises(ValueError, match="requires stop_limit_price or limit_price"):
            bi_mod._prepare_agent_order(strat, symbol="SPY", quantity=1, side="buy", reason=valid_reason, order_type="stop_limit", stop_price=100.0)
        with pytest.raises(ValueError, match="requires trail_price or trail_percent"):
            bi_mod._prepare_agent_order(strat, symbol="SPY", quantity=1, side="buy", reason=valid_reason, order_type="trailing_stop")

        strat.create_order = lambda asset, qty, side, **kw: SimpleNamespace(
            asset=asset, quantity=qty, side=side, identifier="m1", is_buy_order=lambda: side.startswith("buy")
        )
        strat.submit_order = lambda orders, **kw: orders
        ml = bi_mod._bind_submit_multileg_order(strat, None).function
        legs = json.dumps([
            {"symbol": "SPY", "expiration": "2026-07-17", "strike": 500, "right": "call", "side": "buy_to_open", "quantity": 1},
            {"symbol": "SPY", "expiration": "2026-07-17", "strike": 510, "right": "call", "side": "sell_to_open", "quantity": 1},
        ])
        with pytest.raises(ValueError, match="net_limit_price cannot be used"):
            ml(legs_json=legs, reason=valid_reason, price_style="market", net_limit_price=1.0)
        with pytest.raises(ValueError, match="must be finite"):
            ml(legs_json=legs, reason=valid_reason, price_style="mid", net_limit_price=float("nan"))
        res_ml = ml(legs_json=legs, reason=valid_reason, price_style="mid", net_limit_price=-1.5, public_reason="pub")
        assert res_ml["order_type"] == "credit"


def test_builtins_web_read_document_browser_alpaca_news_indicators_fred(tmp_path: Path, monkeypatch):
    # _web_client_for_strategy
    from lumibot.components.agents.web_tools import CredentialProfile, WebClient

    strat = _make_strategy(is_backtesting=True)
    strat.http_credential_profiles = {
        "p1": CredentialProfile(name="p1", allowed_hosts=("example.com",), headers={"X-Test": "1"}),
        "p2": {"allowed_hosts": ["example.org"], "headers": {"X-Test": "2"}},
    }
    wc = bi_mod._web_client_for_strategy(strat)
    assert isinstance(wc, WebClient)
    assert bi_mod._web_client_for_strategy(strat) is wc

    strat_bad_wc = _make_strategy(is_backtesting=True)
    strat_bad_wc.http_credential_profiles = {"bad": 123}
    with pytest.raises(ValueError, match="CredentialProfile or mapping"):
        bi_mod._web_client_for_strategy(strat_bad_wc)

    # _bind_read_document error branches, PIT disk cache hit/miss, find, links>12, files/unsupported/table_error
    strat_naive = _make_strategy(is_backtesting=True, dt=datetime(2026, 6, 15, 10, 0))
    rd_naive = bi_mod._bind_read_document(strat_naive, None).function
    assert rd_naive(url="https://example.com/a.txt")["error"]["type"] == "InvalidHistoricalClock"

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    mgr = AgentManager(strat)
    rd = bi_mod._bind_read_document(strat, mgr).function
    assert rd(url="https://example.com/a.txt", available_at=123)["error"]["code"] == "invalid_document_availability"  # type: ignore[arg-type]
    assert rd(url="https://example.com/a.txt", available_at="2026-06-15T10:00:00")["error"]["code"] == "invalid_document_availability"
    assert rd(url="https://example.com/a.txt", available_at="2026-06-16T00:00:00Z")["error"]["code"] == "document_after_cutoff"
    assert rd(url="https://example.com/a.txt", expected_sha256="short")["error"]["code"] == "invalid_document_hash"

    # Mock web client response + read_document_bytes to exercise PIT cache miss->put->hit, mismatch, links/files/unsupported/table_error
    body_bytes = b"line1 alpha\nline2 beta\n"
    wc_mock = MagicMock(spec=WebClient)
    wc_mock.request.return_value = {
        "ok": True,
        "status_code": 200,
        "url": "https://example.com/doc.html",
        "content": body_bytes,
        "content_type": "text/html",
    }
    strat._agent_web_client = wc_mock
    res_mismatch = rd(url="https://example.com/doc.html", expected_sha256="0" * 64)
    assert res_mismatch["error"]["code"] == "document_version_mismatch"

    fake_doc = {
        "kind": "html",
        "text": "line1 alpha\nline2 beta",
        "links": [{"text": f"alpha link {i}", "url": f"https://example.com/{i}"} for i in range(15)],
        "files": [{"name": "a.csv", "kind": "csv"}],
        "unsupported": ["img.bmp"],
        "table_error": "no tables parsed",
        "tables": [],
    }
    strat._agent_read_document_cache = None
    with patch("lumibot.components.agents.documents.read_document_bytes", return_value=fake_doc):
        r_doc1 = rd(url="https://example.com/doc2.html", find="alpha")
        assert r_doc1["matched_lines"] == 1
        assert "links_note" in r_doc1
        assert r_doc1["files_total"] == 1
        assert r_doc1["unsupported"] == ["img.bmp"]
        assert r_doc1["table_error"] == "no tables parsed"

        # Clear in-memory cache so second call hits PIT disk cache
        strat._agent_read_document_cache.clear()
        r_doc2 = rd(url="https://example.com/doc2.html")
        assert r_doc2["cache_hit"] is True

    # _browser_manager_for_strategy + browser bindings
    from lumibot.components.agents.browser_tools import BrowserCredentialProfile, BrowserSessionManager

    strat_br = _make_strategy(is_backtesting=False)
    strat_br.browser_credential_profiles = {
        "b1": BrowserCredentialProfile(name="b1", allowed_hosts=("example.com",), username="u", password="p"),
        "b2": {"allowed_hosts": ["example.org"], "username": "u2", "password": "p2"},
    }
    bm = bi_mod._browser_manager_for_strategy(strat_br)
    assert isinstance(bm, BrowserSessionManager)
    assert bi_mod._browser_manager_for_strategy(strat_br) is bm

    strat_bad_br = _make_strategy(is_backtesting=False)
    strat_bad_br.browser_credential_profiles = {"bad": 42}
    with pytest.raises(ValueError, match="BrowserCredentialProfile or mapping"):
        bi_mod._browser_manager_for_strategy(strat_bad_br)

    fake_bm = MagicMock(spec=BrowserSessionManager)
    fake_bm.open.return_value = {"ok": True, "session_id": "s1"}
    fake_bm.close.return_value = {"ok": True}
    fake_bm.recover.return_value = {"ok": True}
    fake_bm.navigate.return_value = {"ok": True}
    fake_bm.observe.return_value = {"ok": True}
    fake_bm.act.return_value = {"ok": True}
    strat_br._agent_browser_manager = fake_bm
    assert bi_mod._bind_browser_session_open(strat_br, None).function()["session_id"] == "s1"
    assert bi_mod._bind_browser_session_close(strat_br, None).function("s1")["ok"] is True
    assert bi_mod._bind_browser_session_recover(strat_br, None).function("s1")["ok"] is True
    assert bi_mod._bind_browser_navigate(strat_br, None).function("s1", "https://example.com")["ok"] is True
    assert bi_mod._bind_browser_observe(strat_br, None).function("s1")["ok"] is True
    assert bi_mod._bind_browser_act(strat_br, None).function("s1", "click")["ok"] is True

    # _bind_alpaca_news unavailable warning + error branches
    monkeypatch.delenv("ALPACA_NEWS_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_NEWS_API_SECRET", raising=False)
    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_API_SECRET", raising=False)
    strat_warn = _make_strategy(is_backtesting=True)
    strat_warn.log_message = lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("log broken"))
    warn_mgr = SimpleNamespace(warning=MagicMock())
    t_unavail = bi_mod._bind_alpaca_news(strat_warn, warn_mgr)
    assert t_unavail.metadata["disabled"] is True
    assert t_unavail.function()["error"]["type"] == "MissingCredentials"
    warn_mgr.warning.assert_called_once()
    # Second bind hits dedup early return
    bi_mod._bind_alpaca_news(strat_warn, warn_mgr)
    assert warn_mgr.warning.call_count == 1

    monkeypatch.setenv("ALPACA_NEWS_API_KEY", "k")
    monkeypatch.setenv("ALPACA_NEWS_API_SECRET", "s")
    t_news = bi_mod._bind_alpaca_news(strat_naive, None).function
    assert t_news()["error"]["type"] == "InvalidHistoricalClock"
    t_news_ok = bi_mod._bind_alpaca_news(strat, None).function
    with pytest.raises(ValueError, match="integer"):
        t_news_ok(content_max_chars="bad")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="greater than 0"):
        t_news_ok(content_max_chars=0)
    assert t_news_ok(end="not-a-date")["error"]["type"] == "InvalidHistoricalWindow"
    monkeypatch.delenv("ALPACA_NEWS_API_KEY", raising=False)
    assert t_news_ok()["error"]["type"] == "MissingCredentials"

    # _jsonable edge cases
    class _AsDict:
        def as_dict(self):
            return {"d": date(2026, 6, 15)}

    class _ItemOk:
        def item(self):
            return 7

    class _ItemBad:
        def item(self):
            raise RuntimeError("nope")

        def __str__(self):
            return "item-bad"

    assert bi_mod._jsonable(float("inf")) is None
    assert bi_mod._jsonable(_AsDict()) == {"d": "2026-06-15"}
    assert bi_mod._jsonable(_ItemOk()) == 7
    assert bi_mod._jsonable(_ItemBad()) == "item-bad"

    # _bind_get_indicator & _bind_get_indicators
    strat.indicators = SimpleNamespace(
        validate_window=lambda s, e: (datetime(2026, 6, 1, tzinfo=timezone.utc), datetime(2026, 6, 15, tzinfo=timezone.utc)),
        calculate_window=lambda *a, **kw: 55.0,
        calculate=lambda asset, name, **kw: (_ for _ in ()).throw(RuntimeError("calc err")) if name == "fail_ind" else 42.0,
    )
    gi = bi_mod._bind_get_indicator(strat, None).function
    assert gi(symbol="SPY", indicator="rsi", parameters_json="{bad")["tool_error"] is True
    assert gi(symbol="SPY", indicator="rsi", parameters_json="[1,2]")["tool_error"] is True
    with pytest.raises(ValueError, match="both start and end"):
        gi(symbol="SPY", indicator="rsi", start="2026-06-01")
    res_win = gi(symbol="SPY", indicator="rsi", start="2026-06-01", end="2026-06-15")
    assert res_win["value"] == 55.0 and res_win["window"]["inclusive"] is True

    gis = bi_mod._bind_get_indicators(strat, None).function
    with pytest.raises(ValueError, match="not both"):
        gis(symbol="SPY", indicators=["rsi"], requests_json='[{"id":"1","indicator":"rsi"}]')
    with pytest.raises(ValueError, match="JSON array"):
        gis(symbol="SPY", requests_json="{bad")
    with pytest.raises(ValueError, match="nonempty string"):
        gis(symbol="SPY", requests_json='[{"id":"1","indicator":"rsi","exchange":""}]')
    with pytest.raises(ValueError, match="must be an object"):
        gis(symbol="SPY", requests_json='[{"id":"1","indicator":"rsi","parameters":[]}]')
    res_batch_ind = gis(symbol="SPY", indicators=["rsi", "fail_ind"])
    assert res_batch_ind["complete"] is False

    # _disabled_fred_tool_if_needed
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    fred_mgr = SimpleNamespace(warning=MagicMock())
    strat_no_log = SimpleNamespace(is_backtesting=True)
    ft = bi_mod._disabled_fred_tool_if_needed(strat_no_log, fred_mgr, "get_fred_series")
    assert ft is not None and ft.function()["error"]["type"] == "MissingCredentials"
    fred_mgr.warning.assert_called_once()
    strat_bad_log = SimpleNamespace(is_backtesting=True, log_message=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("x")))
    fred_mgr2 = SimpleNamespace(warning=MagicMock())
    assert bi_mod._disabled_fred_tool_if_needed(strat_bad_log, fred_mgr2, "get_fred_series") is not None
    fred_mgr2.warning.assert_called_once()


def test_builtins_prediction_market_tools():
    class _FakePredDS:
        def _visible_market_row(self, row):
            return {k: v for k, v in row.items() if k != "secret"}

        def get_market_rules(self, ticker):
            if ticker == "NONE_RULES":
                return None
            return {"primary": "Resolves YES if X", "raw": {"ticker": ticker, "secret": "hide"}}

        def get_event(self, event_ticker):
            return {"event_ticker": event_ticker, "title": "Ev", "markets": [{"ticker": "M1", "secret": "x"}]}

        def search_markets(self, **kw):
            if kw.get("query") == "CRASH":
                raise RuntimeError("search boom")
            return [{"ticker": "M1"}]

        def get_market_metadata(self, ticker):
            if ticker == "CRASH":
                raise RuntimeError("meta boom")
            return {"ticker": ticker, "title": "Market 1"}

        def get_quote(self, asset, quote=None):
            if asset.symbol == "CRASH":
                raise RuntimeError("quote boom")
            return SimpleNamespace(
                bid=0.45,
                ask=0.55,
                price=0.50,
                bid_size=10,
                ask_size=15,
                volume=100,
                timestamp=datetime(2026, 6, 15, tzinfo=timezone.utc),
                raw_data={"liquidity_model": "book", "orderbook_fp": {"yes": [[0.45, 10]]}},
            )

    ds = _FakePredDS()
    strat = _make_strategy(is_backtesting=False)
    strat.broker = SimpleNamespace(data_source=ds, name="kalshi")
    strat.get_quote = lambda asset: ds.get_quote(asset)  # triggers TypeError fallback in _prediction_quote_for_outcome

    # _prediction_get_rules & _prediction_quote_for_outcome
    assert bi_mod._prediction_get_rules(SimpleNamespace(), "M1") is None
    assert bi_mod._prediction_get_rules(ds, "NONE_RULES") is None
    rules = bi_mod._prediction_get_rules(ds, "M1")
    assert rules is not None and "secret" not in rules["raw"]
    q_row = bi_mod._prediction_quote_for_outcome(strat, ds, "M1", "yes")
    assert q_row["mid"] == pytest.approx(0.5) and q_row["liquidity_model"] == "book"

    # prediction_discover_markets
    p_disc = bi_mod._bind_prediction_discover_markets(strat, None).function
    r_ev = p_disc(event_ticker="EV1", include_rules=True)
    assert r_ev["ok"] is True and r_ev["markets"][0]["rules"]["primary"].startswith("Resolves")
    r_srch = p_disc(query="fed", category="econ", series_ticker="FED")
    assert r_srch["ok"] is True
    assert p_disc(query="CRASH")["tool_error"] is True

    # No get_event on data_source -> falls back to search_markets
    ds_no_ev = SimpleNamespace(
        search_markets=lambda **kw: [{"ticker": "M2"}],
        get_market_metadata=lambda t: {},
        kalshi_data=SimpleNamespace(get_market_metadata=lambda t: {"ticker": t}, get_market_rules=lambda t: {"r": 1}),
    )
    strat_no_ev = _make_strategy(is_backtesting=False)
    strat_no_ev.broker = SimpleNamespace(data_source=ds_no_ev, name="kalshi")
    assert bi_mod._bind_prediction_discover_markets(strat_no_ev, None).function(event_ticker="EV2")["count"] == 1
    assert bi_mod._bind_prediction_get_market(strat_no_ev, None).function("M2")["market"]["ticker"] == "M2"

    # prediction_get_market errors & happy path
    p_get = bi_mod._bind_prediction_get_market(strat, None).function
    assert p_get(ticker="  ")["tool_error"] is True
    assert p_get(ticker="CRASH")["tool_error"] is True
    r_gm = p_get(ticker="M1", include_rules=True, include_orderbook=True)
    assert r_gm["ok"] is True and r_gm["orderbook"] == {"yes": [[0.45, 10]]}

    # prediction_quote errors & single vs both
    p_q = bi_mod._bind_prediction_quote(strat, None).function
    assert p_q(ticker="")["tool_error"] is True
    assert p_q(ticker="M1", outcome="maybe")["tool_error"] is True  # type: ignore[arg-type]
    assert p_q(ticker="CRASH", outcome="yes")["tool_error"] is True
    assert p_q(ticker="M1", outcome="yes")["outcome"] == "yes"
    assert "yes" in p_q(ticker="M1", outcome="both")

    # prediction_submit_order validations & execution paths
    p_sub = bi_mod._bind_prediction_submit_order(strat, None).function
    assert p_sub(ticker="", outcome="yes", side="buy", quantity=1, reason="r")["tool_error"] is True
    assert p_sub(ticker="M1", outcome="bad", side="buy", quantity=1, reason="r")["tool_error"] is True  # type: ignore[arg-type]
    assert p_sub(ticker="M1", outcome="yes", side="hold", quantity=1, reason="r")["tool_error"] is True  # type: ignore[arg-type]
    assert p_sub(ticker="M1", outcome="yes", side="buy", quantity=1, reason="r", order_type="stop")["tool_error"] is True  # type: ignore[arg-type]
    assert p_sub(ticker="M1", outcome="yes", side="buy", quantity="bad", reason="r")["tool_error"] is True  # type: ignore[arg-type]
    assert p_sub(ticker="M1", outcome="yes", side="buy", quantity=1, reason="r", order_type="limit", limit_price=None)["tool_error"] is True
    assert p_sub(ticker="M1", outcome="yes", side="buy", quantity=1, reason="r", order_type="limit", limit_price=1.5)["tool_error"] is True

    strat.create_order = lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("broker fail"))
    assert p_sub(ticker="M1", outcome="yes", side="buy", quantity=2, reason="r", order_type="market")["tool_error"] is True

    strat.create_order = lambda asset, qty, side, **kw: SimpleNamespace(asset=asset, quantity=qty, side=side, identifier="p1")
    strat.submit_order = lambda order, **kw: order
    strat.memory = SimpleNamespace(record_order_submitted=lambda **kw: (_ for _ in ()).throw(RuntimeError("mem err")))
    r_ok = p_sub(ticker="M1", outcome="yes", side="buy", quantity=2, reason="r", order_type="market", public_reason="pub")
    assert r_ok["ok"] is True

    # Data source removed after binding -> UnsupportedBroker
    strat.broker = SimpleNamespace(name="other")
    assert p_disc()["error"]["type"] == "UnsupportedBroker"
    assert p_get(ticker="M1")["error"]["type"] == "UnsupportedBroker"
    assert p_q(ticker="M1")["error"]["type"] == "UnsupportedBroker"


# ============================================================================
# PART 2: manager.py gaps
# ============================================================================


def test_manager_schema_spool_datetime_and_payload_helpers(tmp_path: Path, monkeypatch):
    # _python_annotation_for_json_schema & _signature_from_json_schema
    assert mgr_mod._python_annotation_for_json_schema("not-dict") is mgr_mod.Any
    assert mgr_mod._python_annotation_for_json_schema({"type": ["null", "integer"]}) is int
    assert mgr_mod._signature_from_json_schema({"type": "array"}) is None
    assert mgr_mod._signature_from_json_schema({"type": "object", "properties": "bad"}) is None
    assert mgr_mod._signature_from_json_schema({"type": "object", "properties": {"not-valid-id": {"type": "string"}}}) is None

    # _AgentDetailSpool combine with mismatched schemas & missing columns & finalize
    import pyarrow as pa

    spool = _AgentDetailSpool(tmp_path / "detail.parquet")
    spool.combine()  # no-op when empty
    s1 = pa.schema([pa.field("a", pa.int64()), pa.field("b", pa.null()), pa.field("c", pa.bool_()), pa.field("d", pa.int64())])
    s2 = pa.schema([pa.field("a", pa.float64()), pa.field("b", pa.null()), pa.field("c", pa.bool_()), pa.field("d", pa.string())])
    combined = _AgentDetailSpool._combined_schema([s1, s2])
    assert combined.field("a").type == pa.float64()
    assert combined.field("b").type == pa.null()
    assert combined.field("c").type == pa.bool_()
    assert combined.field("d").type == pa.string()

    # Append 2 parts with differing columns to exercise missing-column nulls branch in combine()
    df1 = pd.DataFrame([{"col1": 1, "only1": "x"}])
    df2 = pd.DataFrame([{"col1": 2.5, "only2": "y"}])
    spool.append(df1, artifact="a", logger=MagicMock())
    spool.append(df2, artifact="a", logger=MagicMock())
    spool.finalize()
    assert (tmp_path / "detail.parquet").exists()
    assert not spool.parts_dir.exists()

    # _iso_or_none, _strategy_timezone_name, _parse_datetime_like, _agent_model_call_limit
    class _BadIso:
        def isoformat(self):
            raise RuntimeError("nope")

    assert mgr_mod._iso_or_none(None) is None
    assert mgr_mod._iso_or_none(_BadIso()) is None
    assert mgr_mod._iso_or_none(42) == "42"

    assert mgr_mod._strategy_timezone_name(SimpleNamespace(timezone="US/Eastern"), None) == "US/Eastern"
    assert mgr_mod._strategy_timezone_name(SimpleNamespace(pytz="UTC"), None) == "UTC"
    assert mgr_mod._strategy_timezone_name(SimpleNamespace(), None) is None
    assert mgr_mod._strategy_timezone_name(SimpleNamespace(), datetime(2026, 6, 15, tzinfo=timezone.utc)) == "UTC"

    assert mgr_mod._parse_datetime_like("   ") is None
    assert mgr_mod._parse_datetime_like("bad") is None
    assert mgr_mod._parse_datetime_like(12345) is None
    assert mgr_mod._parse_datetime_like(datetime(2026, 6, 15)).tzinfo == timezone.utc

    monkeypatch.setenv("LUMIBOT_AGENT_MAX_MODEL_CALLS", "not-int")
    assert mgr_mod._agent_model_call_limit(SimpleNamespace(parameters={})) is None
    monkeypatch.delenv("LUMIBOT_AGENT_MAX_MODEL_CALLS", raising=False)

    # _serialize_recent_trade_events
    strat_te = SimpleNamespace(
        broker=SimpleNamespace(
            _trade_event_log_rows=[
                {"symbol": "SPY", "empty": "", "decision.hash": "drop", "decision.decision_id": "keep", "time": datetime(2026, 6, 15, tzinfo=timezone.utc)},
                "skip-me",
            ],
            _trade_event_log_columns=[],
            expand_trade_event_rows=lambda rows: rows,
        )
    )
    te = mgr_mod._serialize_recent_trade_events(strat_te)
    assert len(te) == 1 and "decision.hash" not in te[0] and te[0]["decision.decision_id"] == "keep"

    # _held_position_symbols, _memory_retrieval_ids, _structured_operation_outcomes, _summarize_tool_payload
    held = mgr_mod._held_position_symbols(
        {
            "positions": [
                "skip",
                {"symbol": "ZERO", "quantity": 0},
                {"symbol": "USD", "quantity": 100},
                {"symbol": "BADQ", "quantity": "not-float"},
                {"symbol": "AAPL", "quantity": 5},
            ]
        }
    )
    assert held == {"BADQ", "AAPL"}

    res_meta = AgentRunResult(
        summary="done",
        model="m",
        events=[
            AgentTraceEvent(kind="tool_result", tool_name="search_memory", payload="not-dict"),
            AgentTraceEvent(kind="tool_result", tool_name="search_memory", payload={"retrieval_id": "ret_1"}),
            AgentTraceEvent(kind="tool_result", tool_name="web_search", payload={"tool_error": True, "error": {"type": "Err"}}),
            AgentTraceEvent(kind="tool_result", tool_name="market_quote", payload={"price": 100}),
        ],
    )
    assert mgr_mod._memory_retrieval_ids(res_meta) == ["ret_1"]
    assert len(mgr_mod._structured_operation_outcomes(res_meta)) == 3

    assert "plain" in mgr_mod._summarize_tool_payload("t", "plain")
    assert "headlines=" in mgr_mod._summarize_tool_payload("t", {"articles": ["skip", {"headline": "H", "symbols": ["SPY"]}]})
    assert "table=" in mgr_mod._summarize_tool_payload("t", {"table_name": "t1", "row_count": 3})
    assert "rows=" in mgr_mod._summarize_tool_payload("t", {"rows": [{"a": 1}], "row_count": 1})
    assert "positions=" in mgr_mod._summarize_tool_payload("t", {"positions": ["skip", {"asset": {"symbol": "SPY"}, "quantity": 2}]})
    assert "cash=" in mgr_mod._summarize_tool_payload("t", {"cash": 10, "portfolio_value": 20})
    assert "identifier=" in mgr_mod._summarize_tool_payload("t", {"identifier": "o1", "status": "open"})


def test_manager_handle_serializers_logging_warnings_replay_and_run(tmp_path: Path, monkeypatch, capsys):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _make_strategy(is_backtesting=True)
    strat.benchmark_asset = "SPY"
    mgr = AgentManager(strat)

    # AgentManager.create validation, cadence log, parameters exception
    h1 = mgr.create(
        name="a1",
        system_prompt="sys",
        model="gemini-2.5-flash",
        cadence="daily",
        exclude_tool_groups=["options"],
        _runtime=StubAgentRuntime(),
    )
    assert any("cadence='daily'" in msg for msg, _ in strat._logs)
    with pytest.raises(ValueError, match="already exists"):
        mgr.create(name="a1")
    with pytest.raises(ValueError, match="not both with different values"):
        mgr.create(name="a2", model="m1", default_model="m2")

    # _serialize_open_orders error & status fallback branches
    strat_no_ord = _make_strategy(is_backtesting=True)
    delattr(strat_no_ord, "get_orders")
    h_no = AgentManager(strat_no_ord).create(name="no", _runtime=StubAgentRuntime())
    assert h_no._serialize_open_orders() == ([], 0, False)

    strat.get_orders = lambda: (_ for _ in ()).throw(RuntimeError("ord err"))
    assert h1._serialize_open_orders() == ([], 0, False)

    class _BadActive:
        identifier = "1"
        asset = SimpleNamespace(symbol="SPY", asset_type="stock")
        quantity = 1
        side = "buy"
        status = "open"

        def is_active(self):
            raise RuntimeError("boom")

    strat.get_orders = lambda: [
        _BadActive(),
        SimpleNamespace(identifier="2", asset=SimpleNamespace(symbol="QQQ", asset_type="stock"), quantity=1, side="buy", status="filled"),
        SimpleNamespace(identifier="3", asset=SimpleNamespace(symbol="DIA", asset_type="stock"), quantity=1, side="buy", status="open"),
    ]
    open_list, open_cnt, open_comp = h1._serialize_open_orders()
    assert open_cnt == 2 and open_comp is True

    # _serialize_benchmark_snapshot edge cases
    strat.benchmark_asset = "   "
    assert h1._serialize_benchmark_snapshot() is None
    strat.benchmark_asset = "SPY"
    strat.get_last_price = lambda a: True
    assert h1._serialize_benchmark_snapshot() is None
    strat.get_last_price = lambda a: -5.0
    assert h1._serialize_benchmark_snapshot() is None
    strat.get_last_price = lambda a: (_ for _ in ()).throw(RuntimeError("px err"))
    assert h1._serialize_benchmark_snapshot() is None
    strat.get_last_price = lambda a: 512.3456
    assert h1._serialize_benchmark_snapshot() == {"symbol": "SPY", "price": 512.3456}

    # _compact_scoped_system_prompt across live/backtest, non-trading, options, research
    p_live = h1._compact_scoped_system_prompt(
        mode="live",
        omitted_warnings=[],
        available_tool_names={"search_memory"},
        has_options_tools=True,
        has_research_or_web_tools=True,
    )
    assert "Live snapshot" in p_live and "Options:" in p_live
    h1.allow_trading = False
    p_bt_nt = h1._compact_scoped_system_prompt(
        mode="backtesting",
        omitted_warnings=[],
        available_tool_names=set(),
        has_options_tools=False,
        has_research_or_web_tools=True,
    )
    assert "cannot place orders" in p_bt_nt and "Filter document index" in p_bt_nt
    h1.allow_trading = True

    # _append_memory with legacy run summary & non-list runs & archive failure
    state = h1._state_bucket()
    state["runs"] = [{"summary": "old run", "model": "m1"}, {"model": "m2"}]
    h1._append_memory(AgentRunResult(summary="new", model="m1", events=[]))
    assert "summary" not in h1._state_bucket()["runs"][0]

    state["runs"] = "corrupted"
    h1._append_memory(AgentRunResult(summary="new2", model="m1", events=[]))
    assert isinstance(h1._state_bucket()["runs"], list)

    state["runs"] = [{"summary": "fail archive"}]
    monkeypatch.setattr(h1, "_append_legacy_run_artifact_summary", lambda r: (_ for _ in ()).throw(RuntimeError("disk")))
    h1._append_memory(AgentRunResult(summary="new3", model="m1", events=[]))

    # _log_fatal_backtest_error across all provider prefixes & categories
    for model_id in (
        "openai/gpt-5",
        "xai/grok-4",
        "anthropic/claude-opus",
        "deepseek/deepseek-v4",
        "together_ai/llama",
        "cerebras/llama",
        "chatgpt/gpt-6-luna",
        "gemini-2.5-flash",
    ):
        for cat in ("auth", "billing", "config"):
            h1._log_fatal_backtest_error(RuntimeError("fail"), cat, model_id)
    captured_err = capsys.readouterr().err
    assert "AI AGENT BACKTEST CRASHED" in captured_err

    # _derive_warnings: order_without_data, position_order_without_memory_thesis, tool_error, future_timestamp cap
    strat.memory = SimpleNamespace(record_warning=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("warn err")))
    future_ts = (datetime(2026, 6, 15, 14, 30, tzinfo=timezone.utc) + timedelta(days=5)).isoformat()
    warn_res = AgentRunResult(
        summary="done",
        model="m",
        events=[
            AgentTraceEvent(kind="tool_call", tool_name="orders_submit_order", payload={"symbol": "AAPL"}),
            AgentTraceEvent(kind="tool_result", tool_name="orders_submit_order", payload={"tool_error": True, "error": "plain fail"}),
            AgentTraceEvent(kind="tool_result", tool_name="get_filings", payload={"report_date": future_ts}),
            *[
                AgentTraceEvent(kind="tool_result", tool_name="web_search", payload={"published_at": future_ts})
                for _ in range(12)
            ],
        ],
    )
    rc_warn = {
        "mode": "backtesting",
        "current_datetime": datetime(2026, 6, 15, 14, 30, tzinfo=timezone.utc).isoformat(),
        "positions": [{"symbol": "AAPL", "quantity": 10}],
    }
    warns = h1._derive_warnings(warn_res, rc_warn)
    kinds = {w["kind"] for w in warns}
    assert "order_without_data" in kinds
    assert "position_order_without_memory_thesis" in kinds
    assert "tool_error" in kinds
    assert "future_timestamp" in kinds
    assert len(warns) == 10

    # _replay_cached_side_effects edge cases
    called_side: list[str] = []
    replay_tool = BoundTool(
        name="custom_replay",
        description="r",
        function=lambda x=1: called_side.append(f"ok:{x}") or {"ok": True},
        metadata={"replay_on_cache": True},
    )
    failing_tool = BoundTool(
        name="custom_fail",
        description="f",
        function=lambda: {"tool_error": True},
        metadata={"replay_on_cache": True},
    )
    mcp_tool = BoundTool(name="remote_t", description="m", function=lambda: {}, source="mcp", metadata={"replay_on_cache": True})
    h1._bound_tools = [replay_tool, failing_tool, mcp_tool]
    strat.broker.process_pending_orders = lambda s: called_side.append("proc")
    strat._apply_pending_backtest_trade_events = lambda: called_side.append("apply")

    res_replay = AgentRunResult(
        summary="ok",
        model="m",
        payload={},
        events=[
            AgentTraceEvent(kind="tool_call", tool_name="custom_replay", call_id="c_fail", payload={"x": 99}),
            AgentTraceEvent(kind="tool_result", tool_name="custom_replay", call_id="c_fail", payload={"tool_error": True}),
            AgentTraceEvent(kind="tool_call", tool_name="orders_wait_for_terminal", payload={}),
            AgentTraceEvent(kind="tool_call", tool_name="missing_tool", payload={}),
            AgentTraceEvent(kind="tool_call", tool_name="remote_t", payload={}),
            AgentTraceEvent(kind="tool_call", tool_name="custom_replay", payload={"x": 2}),
        ],
    )
    h1._replay_cached_side_effects(res_replay)
    assert "proc" in called_side and "apply" in called_side and "ok:2" in called_side and "ok:99" not in called_side

    # private-purpose-audit-v1 missing purpose raises, tool_error raises
    res_missing_purpose = AgentRunResult(
        summary="ok",
        model="m",
        payload={"agent_tool_contract": "private-purpose-audit-v1"},
        events=[AgentTraceEvent(kind="tool_call", tool_name="custom_replay", payload={"x": 1})],
    )
    with pytest.raises(RuntimeError, match="missing its private purpose"):
        h1._replay_cached_side_effects(res_missing_purpose)

    res_tool_err = AgentRunResult(
        summary="ok",
        model="m",
        payload={"agent_tool_contract": "private-purpose-audit-v1"},
        events=[AgentTraceEvent(kind="tool_call", tool_name="custom_fail", payload={"agent_purpose": "check"})],
    )
    with pytest.raises(RuntimeError, match="completion was not confirmed"):
        h1._replay_cached_side_effects(res_tool_err)

    # AgentHandle.run: task/timeout aliases, invalid reasoning_effort, skill_dirs, fatal backtest error, KeyboardInterrupt
    with pytest.raises(ValueError, match="Unsupported agent reasoning_effort"):
        h1.run(task="check", reasoning_effort="bogus")

    skill_dir = tmp_path / "skills"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text("---\nname: cov-skill\ndescription: test skill\n---\nInstructions.\n", encoding="utf-8")
    h_sk = mgr.create(
        name="a_sk",
        skill_dirs=[skill_dir],
        include_builtin_tools=False,
        _runtime=StubAgentRuntime(),
    )
    r_sk = h_sk.run(task="  do work  ", model_request_timeout=10.0, run_timeout=20.0)
    assert r_sk.summary == "Stub agent completed run."

    class _AuthFailRuntime:
        def run(self, req):
            e = RuntimeError("bad api key")
            e.status_code = 401  # type: ignore[attr-defined]
            raise e

    h_fail = mgr.create(name="a_fail", include_builtin_tools=False, include_builtin_skills=False, _runtime=_AuthFailRuntime())
    with pytest.raises(RuntimeError, match="bad api key"):
        h_fail.run(task="go")

    class _KbRuntime:
        def run(self, req):
            raise KeyboardInterrupt()

    h_kb = mgr.create(name="a_kb", include_builtin_tools=False, include_builtin_skills=False, _runtime=_KbRuntime())
    with pytest.raises(KeyboardInterrupt):
        h_kb.run(task="go")


def test_manager_run_together_locks_cache_logging_and_observability(tmp_path: Path, monkeypatch, capsys):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _make_strategy(is_backtesting=True)
    mgr = AgentManager(strat)
    mgr.create(name="j1", include_builtin_tools=False, include_builtin_skills=False, _runtime=StubAgentRuntime())
    mgr.create(name="j2", include_builtin_tools=False, include_builtin_skills=False, _runtime=StubAgentRuntime())

    # run_together all job shapes
    assert mgr.run_together([]) == {}
    assert "j1" in mgr.run_together([{"name": "j1", "task_prompt": "t", "context": {"a": 1}}])
    out_multi = mgr.run_together([("j1", "prompt", {"a": 1}), ("j2", {"b": 2})])
    assert set(out_multi.keys()) == {"j1", "j2"}
    assert "j1" in mgr.run_together([("j1", "prompt_only")])
    assert "j1" in mgr.run_together([("j1",)])
    with pytest.raises(ValueError, match="Unsupported run_together job shape"):
        mgr.run_together([("j1", "a", {}, "extra")])

    # _with_shared_state_lock for market_historical_prices, http_request, and locked tool
    mhp = mgr._with_shared_state_lock(
        BoundTool(name="market_historical_prices", description="d", function=lambda table_name=None: {"t": table_name}, metadata={"concurrent_safe": True})
    )
    assert mhp.function(table_name="bars") == {"t": "bars"}
    assert mhp.function() == {"t": None}

    http_t = mgr._with_shared_state_lock(
        BoundTool(name="http_request", description="d", function=lambda method="GET": {"m": method}, metadata={"concurrent_safe": True})
    )
    assert http_t.function(method="GET") == {"m": "GET"}
    assert http_t.function(method="POST") == {"m": "POST"}

    locked_t = mgr._with_shared_state_lock(
        BoundTool(name="orders_submit_order", description="d", function=lambda: {"ok": True})
    )
    assert locked_t.function() == {"ok": True}

    # _with_tool_result_cache non-dict hit + backtest_bar table_name bypass + overflow clear
    calls = {"n": 0}

    def list_fn(x=1):
        calls["n"] += 1
        return [1, 2, x]

    cached_list = mgr._with_tool_result_cache(
        BoundTool(name="custom_day_tool", description="d", function=list_fn, metadata={"cache_scope": "strategy_day"})
    )
    assert cached_list.function(x=5) == [1, 2, 5]
    hit = cached_list.function(x=5)
    assert hit["value"] == [1, 2, 5] and hit["_lumibot_tool_cache"]["hit"] is True

    bar_tool = mgr._with_tool_result_cache(
        BoundTool(name="market_historical_prices", description="d", function=lambda i=0, table_name=None: {"i": i})
    )
    assert bar_tool.function(i=1, table_name="t")["i"] == 1
    mgr._bar_tool_cache_ts = mgr_mod._iso_or_none(strat.get_datetime())
    mgr._bar_tool_cache = {f"k{i}": {"v": i} for i in range(512)}
    assert bar_tool.function(i=999)["i"] == 999
    assert len(mgr._bar_tool_cache) == 1

    # AgentManager.info / warning / error with working logger, failing logger, and no logger
    ok_logger = MagicMock()
    strat.logger = ok_logger
    mgr.info("hello %s", "world")
    mgr.warning("warn %s", "x")
    mgr.warning("bad %s %s", "only_one")
    mgr.error("err %s", "y")
    mgr.error("bad %s %s", "only_one")
    assert ok_logger.info.called and ok_logger.warning.called and ok_logger.error.called

    bad_logger = SimpleNamespace(
        info=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("i")),
        warning=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("w")),
        error=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("e")),
    )
    strat.logger = bad_logger
    mgr.info("ignored")
    mgr.error("fallback stderr")
    assert "fallback stderr" in capsys.readouterr().err

    # _record_agent_observability with memory.export_artifacts raising
    strat.logger = ok_logger
    strat.memory = SimpleNamespace(export_artifacts=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("exp err")))
    mgr._record_agent_observability(
        handle=mgr._agents["j1"],
        result=AgentRunResult(summary="s", model="m", events=[]),
        runtime_context={"mode": "backtesting"},
        cache_payload={},
    )
    mgr.finalize_artifacts()
