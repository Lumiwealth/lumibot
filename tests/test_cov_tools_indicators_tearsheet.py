"""Comprehensive offline unit tests for lumibot.tools.indicators."""

from __future__ import annotations

import json
import math
import webbrowser
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lumibot.tools import indicators


# ---------------------------------------------------------------------------
# Helpers for deterministic synthetic frames
# ---------------------------------------------------------------------------


def _make_return_df(returns, start="2024-01-01", freq="D", tz=None):
    idx = pd.date_range(start=start, periods=len(returns), freq=freq, tz=tz)
    return pd.DataFrame({"return": returns}, index=idx)


def _make_strategy_and_benchmark(n=12, start="2024-01-02", include_ohlc=True):
    idx = pd.date_range(start=start, periods=n, freq="D", tz="America/New_York")
    strat_returns = np.array(
        [0.0, 0.012, -0.008, 0.015, 0.005, -0.011, 0.018, 0.004, -0.006, 0.010, 0.007, -0.003][:n]
    )
    bench_returns = np.array(
        [0.0, 0.006, -0.004, 0.009, 0.002, -0.005, 0.008, 0.003, -0.002, 0.005, 0.004, -0.001][:n]
    )
    strat_vals = 100000.0 * np.cumprod(1.0 + strat_returns)
    bench_cumprod = np.cumprod(1.0 + bench_returns)
    positions_col = []
    for i in range(n):
        if i % 3 == 0:
            positions_col.append([{"asset": "SPY", "quantity": 100 + i}, {"asset": "QQQ", "quantity": 50}])
        elif i % 3 == 1:
            positions_col.append({"asset": "SPY", "quantity": 100})
        else:
            positions_col.append(None)

    strategy_df = pd.DataFrame(
        {
            "portfolio_value": strat_vals,
            "cash_adjusted_portfolio_value": strat_vals,
            "return": strat_returns,
            "cash": np.linspace(20000.0, 35000.0, n),
            "positions": positions_col,
        },
        index=idx,
    )
    bench_data = {
        "return": bench_returns,
        "symbol_cumprod": bench_cumprod,
    }
    if include_ohlc:
        close = 400.0 * bench_cumprod
        bench_data.update(
            {
                "open": close * 0.998,
                "high": close * 1.005,
                "low": close * 0.995,
                "close": close,
            }
        )
    benchmark_df = pd.DataFrame(bench_data, index=idx)
    return strategy_df, benchmark_df


# ---------------------------------------------------------------------------
# Low-level helpers: plotly x values, datetime coercion, colors, env flags
# ---------------------------------------------------------------------------


def test_plotly_x_values_and_fallbacks(monkeypatch):
    idx_tz = pd.date_range("2024-01-01", periods=3, freq="D", tz="America/New_York")
    encoded = indicators._plotly_x_values(idx_tz)
    assert isinstance(encoded, np.ndarray)
    assert len(encoded) == 3
    assert all(isinstance(v, str) for v in encoded)

    import plotly.io as pio

    # Non-list / wrong length fallback
    monkeypatch.setattr(pio.json, "to_json_plotly", lambda _arr: json.dumps({"not": "list"}))
    assert indicators._plotly_x_values(idx_tz) is idx_tz

    monkeypatch.setattr(pio.json, "to_json_plotly", lambda _arr: json.dumps(["only_one"]))
    assert indicators._plotly_x_values(idx_tz) is idx_tz

    # Non-string element fallback
    monkeypatch.setattr(pio.json, "to_json_plotly", lambda _arr: json.dumps([1, 2, 3]))
    assert indicators._plotly_x_values(idx_tz) is idx_tz

    # Exception fallback
    def _boom(_arr):
        raise RuntimeError("encoder boom")

    monkeypatch.setattr(pio.json, "to_json_plotly", _boom)
    assert indicators._plotly_x_values(idx_tz) is idx_tz


def test_datetime_coercion_helpers():
    assert indicators._coerce_datetime_index_to_utc_naive(None) is None

    df_tz = pd.DataFrame(
        {"val": [1, 2]},
        index=pd.date_range("2024-06-01 09:30", periods=2, freq="h", tz="America/New_York"),
    )
    out = indicators._coerce_datetime_index_to_utc_naive(df_tz)
    assert out.index.tz is None
    assert out.index[0] == pd.Timestamp("2024-06-01 13:30:00")

    df_col = pd.DataFrame(
        {"datetime": ["2024-06-01T09:30:00-04:00", "2024-06-01T14:30:00+00:00"], "x": [1, 2]}
    )
    coerced = indicators._coerce_datetime_column_to_utc_naive(df_col)
    assert coerced["datetime"].dt.tz is None
    assert coerced["datetime"].iloc[0] == pd.Timestamp("2024-06-01 13:30:00")

    df_no_col = pd.DataFrame({"other": [1, 2]})
    unchanged = indicators._coerce_datetime_column_to_utc_naive(df_no_col)
    assert list(unchanged.columns) == ["other"]


def test_format_indicator_plotly_text():
    assert indicators._format_indicator_plotly_text(42.5, None) == "Value: 42.5"
    assert indicators._format_indicator_plotly_text(42.5, float("nan")) == "Value: 42.5"
    assert indicators._format_indicator_plotly_text(42.5, pd.NA) == "Value: 42.5"
    assert indicators._format_indicator_plotly_text(42.5, "   ") == "Value: 42.5"
    assert indicators._format_indicator_plotly_text(42.5, "RSI Cross") == "Value: 42.5<br>RSI Cross"
    # List causes pd.isna(list) to return an ndarray whose bool() raises
    assert indicators._format_indicator_plotly_text(10, ["a", "b"]) == "Value: 10<br>['a', 'b']"


def test_safe_color_env_flag_and_vertical_spacing(monkeypatch):
    assert indicators._safe_color("cyan", "k") == "cyan"
    assert indicators._safe_color("#123456", "k") == "#123456"
    assert indicators._safe_color(123, "k") == 123
    for black in ("black", "#000", "#000000", "rgb(0,0,0)", "rgba(0,0,0,1)", "", "  ", None):
        chosen = indicators._safe_color(black, "hint_key")
        assert chosen in indicators.SAFE_COLOR_CYCLE

    monkeypatch.delenv("TEST_IND_FLAG", raising=False)
    assert indicators._env_flag_enabled("TEST_IND_FLAG", default=True) is True
    assert indicators._env_flag_enabled("TEST_IND_FLAG", default=False) is False
    for truthy in ("1", "true", "YES", "on"):
        monkeypatch.setenv("TEST_IND_FLAG", truthy)
        assert indicators._env_flag_enabled("TEST_IND_FLAG", default=False) is True
    for falsy in ("0", "false", "NO", "off"):
        monkeypatch.setenv("TEST_IND_FLAG", falsy)
        assert indicators._env_flag_enabled("TEST_IND_FLAG", default=True) is False
    monkeypatch.setenv("TEST_IND_FLAG", "maybe")
    assert indicators._env_flag_enabled("TEST_IND_FLAG", default=True) is True

    assert indicators._safe_subplot_vertical_spacing(1) == 0.0
    assert indicators._safe_subplot_vertical_spacing(2) == 0.15
    assert indicators._safe_subplot_vertical_spacing(10) == pytest.approx(1.0 / 9.0 - 1e-6)
    assert indicators._safe_subplot_vertical_spacing(2, epsilon=2.0) == 0.0


# ---------------------------------------------------------------------------
# Trade & cash-event tooltip builders
# ---------------------------------------------------------------------------


def test_build_trade_marker_tooltip_stock_option_and_edge_cases():
    # Missing/empty/non-terminal status
    assert indicators._build_trade_marker_tooltip(pd.Series({"status": None})) is None
    assert indicators._build_trade_marker_tooltip(pd.Series({"status": "   "})) is None
    assert indicators._build_trade_marker_tooltip(pd.Series({"status": "submitted"})) is None

    # Missing qty or price
    assert indicators._build_trade_marker_tooltip(
        pd.Series({"status": "fill", "filled_quantity": np.nan, "price": 100.0})
    ) is None
    assert indicators._build_trade_marker_tooltip(
        pd.Series({"status": "fill", "filled_quantity": 10, "price": np.nan})
    ) is None

    # Invalid decimal conversion
    assert indicators._build_trade_marker_tooltip(
        pd.Series({"status": "fill", "filled_quantity": "bad", "price": 100.0, "asset.multiplier": 1})
    ) is None

    # Missing/empty/invalid multiplier
    assert indicators._build_trade_marker_tooltip(
        pd.Series({"status": "fill", "filled_quantity": 10, "price": 100.0, "asset.multiplier": ""})
    ) is None
    assert indicators._build_trade_marker_tooltip(
        pd.Series({"status": "fill", "filled_quantity": 10, "price": 100.0, "asset.multiplier": "oops"})
    ) is None

    # Stock multiplier == 0 -> None
    assert indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "filled",
                "filled_quantity": 10,
                "price": 100.0,
                "asset.multiplier": 0,
                "asset.asset_type": "stock",
            }
        )
    ) is None

    # Non-finite Decimal causing InvalidOperation on multiply (0 * Infinity)
    assert indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "filled",
                "filled_quantity": "0",
                "price": "Infinity",
                "asset.multiplier": "1",
                "asset.asset_type": "stock",
            }
        )
    ) is None

    # Stock with valid fields, trade_cost and slippage
    stock_tip = indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "fill",
                "filled_quantity": 10,
                "price": 150.25,
                "symbol": "AAPL",
                "type": "market",
                "asset.asset_type": "stock",
                "asset.multiplier": 1,
                "trade_cost": 1503.50,
                "trade_slippage": 1.00,
            }
        )
    )
    assert "fill" in stock_tip
    assert "10.00 AAPL" in stock_tip
    assert "Price: 150.2500" in stock_tip
    assert "Amount Transacted: 1,502.50" in stock_tip
    assert "Trade Cost: 1,503.50" in stock_tip
    assert "Slippage: 1.00" in stock_tip

    # Stock with invalid trade_cost / slippage -> falls back to amount_transacted and 0.00
    stock_fallback = indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "partial_fill",
                "filled_quantity": 5,
                "price": 20.0,
                "symbol": "MSFT",
                "type": "limit",
                "asset.asset_type": "stock",
                "asset.multiplier": 1,
                "trade_cost": "not_a_num",
                "trade_slippage": "not_a_num",
            }
        )
    )
    assert "Trade Cost: 100.00" in stock_fallback
    assert "Slippage: 0.00" in stock_fallback

    # Stock with huge Decimal triggering quantize InvalidOperation
    assert indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "fill",
                "filled_quantity": "1e50",
                "price": "10",
                "asset.asset_type": "stock",
                "asset.multiplier": "1",
            }
        )
    ) is None

    # Option tooltip (multiplier 0 falls back to 1, and normal multiplier 100)
    opt_tip = indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "assigned",
                "filled_quantity": 2,
                "price": 3.5,
                "symbol": "SPY",
                "type": "limit",
                "asset.asset_type": "option",
                "asset.right": "CALL",
                "asset.strike": 500,
                "asset.expiration": "2024-06-21",
                "asset.multiplier": 100,
                "trade_cost": "",
                "trade_slippage": 0.25,
            }
        )
    )
    assert "2.00 SPY CALL Option" in opt_tip
    assert "Strike: 500" in opt_tip
    assert "Amount Transacted: 700.00" in opt_tip
    assert "Slippage: 0.25" in opt_tip

    opt_zero_mult = indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "fill",
                "filled_quantity": 2,
                "price": 3.5,
                "symbol": "SPY",
                "type": "market",
                "asset.asset_type": "option",
                "asset.right": "PUT",
                "asset.strike": 450,
                "asset.expiration": "2024-06-21",
                "asset.multiplier": 0,
            }
        )
    )
    assert "Amount Transacted: 7.00" in opt_zero_mult
    assert "Slippage: 0.00" in opt_zero_mult

    # Option quantize failure -> None
    assert indicators._build_trade_marker_tooltip(
        pd.Series(
            {
                "status": "fill",
                "filled_quantity": "1e50",
                "price": "3.5",
                "symbol": "SPY",
                "asset.asset_type": "option",
                "asset.multiplier": 100,
            }
        )
    ) is None


def test_cash_event_classification_and_tooltip():
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "interest", "cash_event_raw_type": "cash_financing_credit"})
    ) == "financing_credit"
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "interest", "cash_event_direction": "in"})
    ) == "financing_credit"
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "interest", "cash_event_raw_type": "cash_financing_debit"})
    ) == "financing_debit"
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "interest", "cash_event_direction": "out"})
    ) == "financing_debit"
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "interest", "cash_event_direction": "neutral"})
    ) == "interest"
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "dividend"})
    ) == "dividend"
    assert indicators._classify_cash_event_marker(
        pd.Series({"cash_event_type": "mystery_type"})
    ) == "other_cash"

    assert indicators._build_cash_event_marker_tooltip(pd.Series({"cash_event_type": ""})) is None

    tip = indicators._build_cash_event_marker_tooltip(
        pd.Series(
            {
                "cash_event_type": "deposit",
                "cash_event_amount": 5000.25,
                "cash_event_currency": "USD",
                "cash_event_description": "Wire transfer",
                "cash_event_reason": "funding",
                "cash_event_direction": "in",
                "cash_event_raw_type": "ACH",
                "is_external_cash_flow": True,
            }
        )
    )
    assert "Deposit" in tip
    assert "5,000.25 USD" in tip
    assert "External Cash Flow: True" in tip
    assert "Wire transfer" in tip

    # Fallback/invalid values
    tip_bad_amt = indicators._build_cash_event_marker_tooltip(
        pd.Series(
            {
                "cash_event_type": "fee",
                "cash_event_amount": "non-numeric",
                "cash_event_currency": None,
                "cash_event_description": "   ",
                "cash_event_reason": None,
                "cash_event_direction": None,
                "cash_event_raw_type": None,
                "is_external_cash_flow": np.nan,
            }
        )
    )
    assert "Amount: non-numeric USD" in tip_bad_amt
    assert "Description: No description" in tip_bad_amt
    assert "External Cash Flow: False" in tip_bad_amt


# ---------------------------------------------------------------------------
# Financial metrics & cash flow adjusted returns
# ---------------------------------------------------------------------------


def test_total_return_cagr_volatility_sharpe_mdd_romad_stats_summary_performance(capsys):
    # 1 year exact growth: 366 days from 2024-01-01 to 2025-01-01 (366/365.25 yrs)
    # Build deterministic series with a known drawdown
    idx = pd.date_range("2024-01-01", "2025-01-01", freq="D")
    returns = np.zeros(len(idx))
    returns[1] = 0.20  # cum = 1.20
    returns[2] = -0.25  # cum = 0.90 -> 25% drawdown from 1.20
    returns[3] = 0.50  # cum = 1.35
    df = pd.DataFrame({"return": returns}, index=idx)
    # Shuffle index to verify sort_index works
    df_shuffled = df.iloc[::-1]

    expected_total = (1.20 * 0.75 * 1.50) - 1.0  # 0.35
    assert indicators.total_return(df_shuffled) == pytest.approx(expected_total, rel=1e-9)

    period_years = (idx[-1] - idx[0]).days / 365.25
    expected_cagr = (1.0 + expected_total) ** (1.0 / period_years) - 1.0
    assert indicators.cagr(df_shuffled) == pytest.approx(expected_cagr, rel=1e-9)

    expected_vol = df["return"].std() * math.sqrt(len(df) / period_years)
    assert indicators.volatility(df) == pytest.approx(expected_vol, rel=1e-9)

    rf = 0.04
    expected_sharpe = (expected_cagr - rf) / expected_vol
    assert indicators.sharpe(df, rf) == pytest.approx(expected_sharpe, rel=1e-9)

    mdd = indicators.max_drawdown(df_shuffled)
    assert mdd["drawdown"] == pytest.approx(0.25, rel=1e-9)
    assert mdd["date"] == idx[2]

    assert indicators.romad(df_shuffled) == pytest.approx(expected_cagr / 0.25, rel=1e-9)

    summary = indicators.stats_summary(df, rf)
    assert set(summary.keys()) == {"cagr", "volatility", "sharpe", "max_drawdown", "romad", "total_return"}
    assert summary["total_return"] == pytest.approx(expected_total, rel=1e-9)

    indicators.performance(df, rf, prefix="STRAT")
    captured = capsys.readouterr().out
    assert "STRAT CAGR" in captured
    assert "STRAT Volatility" in captured
    assert "STRAT Sharpe" in captured
    assert "STRAT Max Drawdown" in captured
    assert "STRAT RoMaD" in captured


def test_metrics_edge_cases_tz_aware_zero_period_initial_loss_and_nan():
    # Timezone-aware index
    df_tz = _make_return_df([0.0, 0.05, -0.02, 0.03], tz="America/New_York")
    assert indicators.cagr(df_tz) != 0
    assert indicators.volatility(df_tz) > 0

    # Zero-day period (single day)
    df_same_day = pd.DataFrame(
        {"return": [0.01, 0.02]},
        index=[pd.Timestamp("2024-01-01 09:30"), pd.Timestamp("2024-01-01 16:00")],
    )
    assert indicators.cagr(df_same_day) == 0
    assert indicators.volatility(df_same_day) == 0
    assert indicators.sharpe(df_same_day, 0.02) == 0

    # Unparseable index -> exception caught and returns 0
    df_bad_idx = pd.DataFrame({"return": [0.01, 0.02]}, index=["not-a-date", "also-bad"])
    assert indicators.cagr(df_bad_idx) == 0
    assert indicators.volatility(df_bad_idx) == 0

    # Initial loss immediately below 1.0 -> clip(lower=1.0) treats 1.0 as HWM
    df_initial_loss = _make_return_df([-0.10, 0.0, 0.0])
    mdd_init = indicators.max_drawdown(df_initial_loss)
    assert mdd_init["drawdown"] == pytest.approx(0.10, rel=1e-9)
    assert mdd_init["date"] == df_initial_loss.index[0]

    # Monotonic positive returns -> drawdown == 0, romad == 0
    df_up = _make_return_df([0.01, 0.02, 0.03])
    assert indicators.max_drawdown(df_up)["drawdown"] == pytest.approx(0.0)
    assert indicators.romad(df_up) == 0

    # All-NaN returns -> safe fallback
    df_nan = _make_return_df([np.nan, np.nan])
    mdd_nan = indicators.max_drawdown(df_nan)
    assert mdd_nan["drawdown"] == 0
    assert mdd_nan["date"] == df_nan.index[0]


def test_cumulative_to_period_flows_and_cash_flow_adjusted_returns():
    assert indicators.cumulative_to_period_flows(None).empty
    empty_s = pd.Series(dtype=float, index=pd.DatetimeIndex([]))
    assert indicators.cumulative_to_period_flows(empty_s).empty

    idx = pd.date_range("2024-01-01", periods=4, freq="D")
    cum_flows = pd.Series([0.0, 50000.0, np.nan, 40000.0], index=idx)
    period_flows = indicators.cumulative_to_period_flows(cum_flows)
    assert list(period_flows) == [0.0, 50000.0, 0.0, -10000.0]

    assert indicators.cash_flow_adjusted_returns(None).empty
    assert indicators.cash_flow_adjusted_returns(empty_s).empty

    # Without external flows -> simple pct change
    vals = pd.Series([100000.0, 110000.0, 99000.0, 108900.0], index=idx)
    r_plain = indicators.cash_flow_adjusted_returns(vals)
    assert pd.isna(r_plain.iloc[0])
    assert r_plain.iloc[1] == pytest.approx(0.10)
    assert r_plain.iloc[2] == pytest.approx(-0.10)
    assert r_plain.iloc[3] == pytest.approx(0.10)

    # With $50k deposit on day 1 and $10k withdrawal on day 3
    vals_cf = pd.Series([100000.0, 165000.0, 165000.0, 171500.0], index=idx)
    r_adj = indicators.cash_flow_adjusted_returns(vals_cf, cum_flows)
    assert pd.isna(r_adj.iloc[0])
    # (165000 - 100000 - 50000) / 100000 = 0.15
    assert r_adj.iloc[1] == pytest.approx(0.15)
    assert r_adj.iloc[2] == pytest.approx(0.0)
    # (171500 - 165000 - (-10000)) / 165000 = 16500 / 165000 = 0.10
    assert r_adj.iloc[3] == pytest.approx(0.10)


# ---------------------------------------------------------------------------
# benchmark_returns_from_bars, get_symbol_returns, calculate_returns, rf rate
# ---------------------------------------------------------------------------


def test_benchmark_returns_from_bars_full_coverage():
    # Regular NYSE trading week: Mon 2024-06-03 to Fri 2024-06-07
    idx = pd.date_range("2024-06-03", "2024-06-07", freq="B", tz="America/New_York")
    bars = pd.DataFrame(
        {
            "open": [100.0, 102.0, 104.0, 103.0, 105.0],
            "close": [102.0, 104.0, 103.0, 105.0, 107.0],
            "dividend": [5.0, 1.0, 0.0, 0.0, 0.0],  # day 0 dividend MUST be excluded
        },
        index=idx,
    )
    res = indicators.benchmark_returns_from_bars(
        bars,
        market="NYSE",
        start_date="2024-06-03",
        end_date="2024-06-07 16:00",  # intraday end_date includes June 7
    )
    assert res.attrs["entry_basis"] == "first_available_open"
    assert res.attrs["benchmark_calendar"] == "NYSE"
    assert len(res) == 6  # anchor + 5 bars
    assert res["return"].iloc[0] == 0.0
    assert res["symbol_cumprod"].iloc[0] == 1.0
    # Entry session return ignores entry dividend: 102 / 100 - 1 = 0.02
    assert res["return"].iloc[1] == pytest.approx(0.02)
    # Day 2 includes dividend: (104 + 1) / 102 - 1
    assert res["return"].iloc[2] == pytest.approx((104.0 + 1.0) / 102.0 - 1.0)

    # Without open column (naive index) -> entry_basis == first_available_close
    naive_bars = pd.DataFrame(
        {"close": [100.0, 110.0]},
        index=pd.date_range("2024-06-03", periods=2, freq="D"),
    )
    res_no_open = indicators.benchmark_returns_from_bars(naive_bars, end_date="2024-06-05")
    assert res_no_open.attrs["entry_basis"] == "first_available_close"
    assert res_no_open["return"].iloc[1] == pytest.approx(0.0)
    assert res_no_open["return"].iloc[2] == pytest.approx(0.10)

    # Missing NYSE session raises
    missing_wed = bars.drop(idx[2])
    with pytest.raises(ValueError, match="missing observed trading sessions"):
        indicators.benchmark_returns_from_bars(missing_wed, market="NYSE")

    # Bad close price raises
    bad_close = bars.copy()
    bad_close.iloc[1, bad_close.columns.get_loc("close")] = -1.0
    with pytest.raises(ValueError, match="closing price is unavailable"):
        indicators.benchmark_returns_from_bars(bad_close)

    # Bad first open raises
    bad_open = bars.copy()
    bad_open.iloc[0, bad_open.columns.get_loc("open")] = 0.0
    with pytest.raises(ValueError, match="initial observed price is unavailable"):
        indicators.benchmark_returns_from_bars(bad_open)


def test_get_symbol_returns_calculate_returns_and_risk_free_rate(monkeypatch, capsys):
    # None returned from YahooHelper
    monkeypatch.setattr(indicators.yh, "get_symbol_data", lambda _sym: None)
    assert indicators.get_symbol_returns("SPY") is None

    # Valid symbol data
    idx = pd.date_range("2024-01-01", periods=5, freq="D")
    yh_df = pd.DataFrame(
        {"Close": [100.0, 105.0, 102.0, 108.0, 110.0], "Dividends": [0.0, 0.0, 1.0, 0.0, 0.0]},
        index=idx,
    )
    monkeypatch.setattr(indicators.yh, "get_symbol_data", lambda _sym: yh_df)

    # Out-of-range filter -> empty
    empty_res = indicators.get_symbol_returns("SPY", start=datetime(2025, 1, 1), end=datetime(2025, 1, 5))
    assert empty_res.empty

    # Valid range
    res = indicators.get_symbol_returns("SPY", start=datetime(2024, 1, 1), end=datetime(2024, 1, 5))
    assert res["symbol_cumprod"].iloc[0] == 1.0
    assert res["div_yield"].iloc[2] == pytest.approx(1.0 / 102.0)

    # Risk free rate: lazy prefetch initialization, normal return, None -> 0, Exception -> 0
    monkeypatch.setattr(indicators, "_WAIT_FOR_RISK_FREE_PREFETCH", None)
    from lumibot.tools import report_speedups

    monkeypatch.setattr(report_speedups, "wait_for_risk_free_prefetch", lambda: None)
    monkeypatch.setattr(indicators.yh, "get_risk_free_rate", lambda dt=None: 0.045)
    assert indicators.get_risk_free_rate() == pytest.approx(0.045)

    monkeypatch.setattr(indicators.yh, "get_risk_free_rate", lambda dt=None: None)
    assert indicators.get_risk_free_rate() == 0

    def _rf_err(dt=None):
        raise RuntimeError("network blocked")

    monkeypatch.setattr(indicators.yh, "get_risk_free_rate", _rf_err)
    assert indicators.get_risk_free_rate() == 0

    # calculate_returns prints summary
    monkeypatch.setattr(indicators.yh, "get_risk_free_rate", lambda dt=None: 0.03)
    indicators.calculate_returns("SPY", start=datetime(2024, 1, 1), end=datetime(2024, 1, 5))
    out = capsys.readouterr().out
    assert "SPY CAGR" in out


# ---------------------------------------------------------------------------
# plot_indicators
# ---------------------------------------------------------------------------


def test_plot_indicators_empty_and_show_false(tmp_path, monkeypatch):
    # 1. show_indicators=False with empty data -> CSV & parquet only
    html1 = tmp_path / "ind_false_empty.html"
    indicators.plot_indicators(plot_file_html=str(html1), show_indicators=False)
    assert not html1.exists()
    assert (tmp_path / "ind_false_empty.csv").exists()

    # 2. show_indicators=False with markers, lines, ohlc -> combined sorted CSV
    ts = pd.date_range("2024-01-01", periods=2, freq="D", tz="UTC")
    markers = pd.DataFrame(
        {"datetime": ts, "name": ["m1", "m1"], "value": [1.0, 2.0], "symbol": ["circle", "circle"]}
    )
    lines = pd.DataFrame({"datetime": ts, "name": ["l1", "l1"], "value": [10.0, 11.0]})
    ohlc = pd.DataFrame(
        {"datetime": ts, "name": ["o1", "o1"], "open": [1, 2], "high": [3, 4], "low": [0.5, 1.5], "close": [2, 3]}
    )
    html2 = tmp_path / "ind_false_data.html"
    indicators.plot_indicators(
        plot_file_html=str(html2),
        chart_markers_df=markers,
        chart_lines_df=lines,
        chart_ohlc_df=ohlc,
        show_indicators=False,
    )
    assert not html2.exists()
    csv_df = pd.read_csv(tmp_path / "ind_false_data.csv")
    assert set(csv_df["type"]) == {"marker", "line", "ohlc"}
    assert len(csv_df) == 6

    # 3. show_indicators=True with empty data + HTML enabled + webbrowser open mocked
    opened_urls = []
    monkeypatch.setattr(webbrowser, "open", lambda url: opened_urls.append(url))
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.delenv("LUMIBOT_DISABLE_UI", raising=False)
    monkeypatch.setenv("LUMIBOT_WRITE_INDICATORS_HTML", "1")
    html3 = tmp_path / "ind_empty_open.html"
    indicators.plot_indicators(plot_file_html=str(html3), strategy_name="MyStrat", show_indicators=True)
    assert html3.exists()
    assert "Indicators for MyStrat (no indicator data)" in html3.read_text(encoding="utf-8")
    assert len(opened_urls) == 1
    assert (tmp_path / "ind_empty_open.csv").exists()

    # 4. show_indicators=True with empty data + LUMIBOT_WRITE_INDICATORS_HTML=0
    monkeypatch.setenv("LUMIBOT_WRITE_INDICATORS_HTML", "0")
    html4 = tmp_path / "ind_empty_nohtml.html"
    indicators.plot_indicators(plot_file_html=str(html4), strategy_name=None, show_indicators=True)
    assert not html4.exists()
    assert (tmp_path / "ind_empty_nohtml.csv").exists()


def test_plot_indicators_full_traces_and_error_paths(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_DISABLE_UI", "1")
    monkeypatch.setenv("LUMIBOT_WRITE_INDICATORS_HTML", "1")

    ts = pd.date_range("2024-03-01", periods=3, freq="D", tz="America/New_York")

    # Markers covering: missing plot_name, varying sizes, uniform size, NaN size, missing color, black color, detail_text
    markers = pd.DataFrame(
        {
            "datetime": list(ts) * 3,
            "name": ["m_vary"] * 3 + ["m_same"] * 3 + ["m_default"] * 3,
            "plot_name": ["p1", "p1", "p1", "p2", "p2", "p2", np.nan, np.nan, np.nan],
            "value": [1, 2, 3, 4, 5, 6, 7, 8, 9],
            "symbol": ["triangle-up"] * 9,
            "size": [10, 20, np.nan, 15, 15, 15, "bad", -5, None],
            "color": ["black", "green", None, "#ff0000", "#ff0000", "#ff0000", None, None, None],
            "detail_text": ["d1", None, np.nan, "d4", "", "d6", "d7", "d8", "d9"],
        }
    )
    # Create >= 8 unique subplots to exercise vertical_spacing < 0.15 info log!
    extra_lines_rows = []
    for i in range(6):
        extra_lines_rows.append(
            {"datetime": ts[0], "name": f"line_{i}", "plot_name": f"extra_{i}", "value": float(i), "detail_text": None}
        )
    lines = pd.DataFrame(extra_lines_rows)  # intentionally omits 'color' column

    # OHLC with both bullish (close>=open), bearish (close<open), explicit color, and detail_text None/str
    ohlc = pd.DataFrame(
        {
            "datetime": ts,
            "name": ["candles", "candles", "candles"],
            "plot_name": ["p1", "p1", "p1"],
            "open": [100.0, 105.0, 103.0],
            "high": [106.0, 107.0, 108.0],
            "low": [99.0, 101.0, 100.0],
            "close": [105.0, 102.0, 107.0],
            "detail_text": ["bull", None, "custom"],
        }
    )  # intentionally omits 'color' column so default bullish/bearish colors kick in

    html_full = tmp_path / "ind_full.html"
    indicators.plot_indicators(
        plot_file_html=str(html_full),
        chart_markers_df=markers,
        chart_lines_df=lines,
        chart_ohlc_df=ohlc,
        strategy_name="FullStrat",
        show_indicators=True,
    )
    assert html_full.exists()
    assert (tmp_path / "ind_full.csv").exists()

    # Markers without plot_name or color columns, and OHLC missing a required column ('high')
    markers_min = pd.DataFrame(
        {"datetime": ts[:2], "name": ["sig", "sig"], "value": [1.0, 2.0], "symbol": ["circle", "circle"]}
    )
    lines_min = pd.DataFrame({"datetime": ts[:2], "name": ["ema", "ema"], "value": [10.0, 11.0]})
    ohlc_bad = pd.DataFrame({"datetime": ts[:2], "name": ["bad", "bad"], "open": [1, 2], "low": [0, 1], "close": [2, 3]})
    html_min = tmp_path / "ind_min.html"
    monkeypatch.setenv("LUMIBOT_WRITE_INDICATORS_HTML", "0")
    indicators.plot_indicators(
        plot_file_html=str(html_min),
        chart_markers_df=markers_min,
        chart_lines_df=lines_min,
        chart_ohlc_df=ohlc_bad,
        show_indicators=True,
    )
    assert not html_min.exists()  # skipped HTML due to env flag
    assert (tmp_path / "ind_min.csv").exists()

    # OHLC-only bad columns -> has_chart_data stays False -> adds "(no indicator data)" title
    monkeypatch.setenv("LUMIBOT_WRITE_INDICATORS_HTML", "1")
    html_ohlc_bad = tmp_path / "ind_ohlc_bad.html"
    indicators.plot_indicators(
        plot_file_html=str(html_ohlc_bad),
        chart_ohlc_df=ohlc_bad,
        strategy_name="BadOHLC",
        show_indicators=True,
    )
    assert html_ohlc_bad.exists()
    assert "no indicator data" in html_ohlc_bad.read_text(encoding="utf-8")

    # Exception in make_subplots -> caught cleanly, CSV still written
    monkeypatch.setattr(indicators, "make_subplots", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("plotly fail")))
    html_err = tmp_path / "ind_err.html"
    indicators.plot_indicators(
        plot_file_html=str(html_err),
        chart_lines_df=lines_min,
        show_indicators=True,
    )
    assert (tmp_path / "ind_err.csv").exists()


# ---------------------------------------------------------------------------
# plot_returns
# ---------------------------------------------------------------------------


def test_plot_returns_show_false_empty_missing_time_and_full(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_DISABLE_UI", "1")
    strategy_df, benchmark_df = _make_strategy_and_benchmark(n=6, include_ohlc=True)

    # 1. show_plot=False with no trades
    html1 = tmp_path / "ret_false_empty.html"
    indicators.plot_returns(
        strategy_df=strategy_df,
        strategy_name="StratA",
        benchmark_df=benchmark_df,
        benchmark_name="SPY",
        plot_file_html=str(html1),
        show_plot=False,
    )
    assert not html1.exists()
    assert (tmp_path / "ret_false_empty.csv").exists()

    # 2. show_plot=False with trades (subset of columns + extra column)
    trades_small = pd.DataFrame(
        {
            "time": [strategy_df.index[1]],
            "side": ["buy"],
            "status": ["fill"],
            "filled_quantity": [10],
            "symbol": ["SPY"],
            "price": [400.0],
            "extra_col": ["ignored"],
        }
    )
    html2 = tmp_path / "ret_false_trades.html"
    indicators.plot_returns(
        strategy_df=strategy_df,
        strategy_name="StratA",
        benchmark_df=benchmark_df,
        benchmark_name="SPY",
        plot_file_html=str(html2),
        trades_df=trades_small,
        show_plot=False,
    )
    assert not html2.exists()
    exported = pd.read_csv(tmp_path / "ret_false_trades.csv")
    assert "extra_col" not in exported.columns
    assert list(exported.columns) == indicators.TRADE_EXPORT_COLUMNS

    # 3. show_plot=True with NO trades and NO cash_adjusted_portfolio_value column (auto-computed)
    strat_no_adj = strategy_df.drop(columns=["cash_adjusted_portfolio_value"])
    html3 = tmp_path / "ret_notrades.html"
    indicators.plot_returns(
        strategy_df=strat_no_adj,
        strategy_name="StratNoAdj",
        benchmark_df=benchmark_df.copy(),
        benchmark_name="SPY",
        plot_file_html=str(html3),
        trades_df=None,
        show_plot=True,
        initial_budget=100000,
    )
    assert html3.exists()

    # 4. show_plot=True with trades missing 'time' column -> warning fallback
    trades_no_time = pd.DataFrame({"side": ["buy"], "status": ["fill"], "symbol": ["SPY"]})
    html4 = tmp_path / "ret_notime.html"
    indicators.plot_returns(
        strategy_df=strategy_df,
        strategy_name="StratNoTime",
        benchmark_df=benchmark_df.drop(columns=["open", "high", "low", "close"]).copy(),
        benchmark_name="SPY",
        plot_file_html=str(html4),
        trades_df=trades_no_time,
        show_plot=True,
        initial_budget=100000,
    )
    assert html4.exists()

    # 5. show_plot=True with full buys, sells, options, non-terminal rows, AND cash events!
    t1, t2, t3, t4 = strategy_df.index[1], strategy_df.index[2], strategy_df.index[3], strategy_df.index[4]
    rich_trades = pd.DataFrame(
        [
            {
                "time": t1,
                "side": "buy",
                "status": "fill",
                "filled_quantity": 10,
                "symbol": "SPY",
                "asset.asset_type": "stock",
                "asset.multiplier": 1,
                "price": 400.0,
                "type": "market",
                "trade_cost": 4000.0,
                "trade_slippage": 0.5,
            },
            {
                "time": t1,
                "side": "buy_to_open",
                "status": "filled",
                "filled_quantity": 2,
                "symbol": "SPY",
                "asset.asset_type": "option",
                "asset.right": "CALL",
                "asset.strike": 410,
                "asset.expiration": "2024-06-21",
                "asset.multiplier": 100,
                "price": 2.5,
                "type": "limit",
            },
            {
                "time": t2,
                "side": "buy",
                "status": "submitted",  # filtered out by tooltip returning None
                "filled_quantity": 1,
                "symbol": "SPY",
                "asset.asset_type": "stock",
                "asset.multiplier": 1,
                "price": 401.0,
            },
            {
                "time": t3,
                "side": "sell_to_close",
                "status": "fill",
                "filled_quantity": 10,
                "symbol": "SPY",
                "asset.asset_type": "stock",
                "asset.multiplier": 1,
                "price": 412.0,
                "type": "market",
            },
            {
                "time": t2,
                "event_kind": "cash_event",
                "cash_event_type": "deposit",
                "cash_event_amount": 5000.0,
                "cash_event_currency": "USD",
                "cash_event_description": "Deposit",
                "cash_event_direction": "in",
                "is_external_cash_flow": True,
            },
            {
                "time": t4,
                "event_kind": "cash_event",
                "cash_event_type": "interest",
                "cash_event_raw_type": "cash_financing_credit",
                "cash_event_amount": 12.5,
                "cash_event_currency": "USD",
                "cash_event_direction": "in",
            },
        ]
    )
    html5 = tmp_path / "ret_full.html"
    indicators.plot_returns(
        strategy_df=strategy_df,
        strategy_name="StratFull",
        benchmark_df=benchmark_df.copy(),
        benchmark_name="SPY",
        plot_file_html=str(html5),
        trades_df=rich_trades,
        show_plot=True,
        initial_budget=100000,
    )
    assert html5.exists()
    content = html5.read_text(encoding="utf-8")
    assert "StratFull Compared With SPY" in content
    assert "Deposit" in content
    assert "Financing Credit" in content


# ---------------------------------------------------------------------------
# _prepare_tearsheet_returns, _total_return_with_two_decimals, footer
# ---------------------------------------------------------------------------


def test_prepare_tearsheet_returns_all_branches():
    idx = pd.date_range("2024-02-01", periods=5, freq="D", tz="America/New_York")
    strat_df = pd.DataFrame(
        {
            "cash_adjusted_portfolio_value": [100000.0, 102000.0, 101000.0, 104000.0, 105000.0],
            "cash_adjustments_net_total": [0.0, 0.0, 0.0, 0.0, 0.0],
        },
        index=idx,
    )
    bench_df = pd.DataFrame({"symbol_cumprod": [1.0, 1.01, 1.005, 1.02, 1.03]}, index=idx)

    # None / empty strategy
    assert indicators._prepare_tearsheet_returns(None, bench_df) is None
    assert indicators._prepare_tearsheet_returns(pd.DataFrame(), bench_df) is None

    # None / empty benchmark
    assert indicators._prepare_tearsheet_returns(strat_df, None, benchmark_optional=False) is None
    res_no_bm = indicators._prepare_tearsheet_returns(strat_df, None, benchmark_optional=True)
    assert res_no_bm is not None
    assert "benchmark" not in res_no_bm.columns
    assert res_no_bm.attrs["benchmark_unavailable_reason"] == "no_benchmark"

    # Strategy missing all required columns
    assert indicators._prepare_tearsheet_returns(pd.DataFrame({"foo": [1, 2]}, index=idx[:2]), bench_df) is None

    # Strategy with ONLY 'return' column (first day non-zero -> triggers day-0 anchor prepend!)
    strat_ret_only = pd.DataFrame({"return": [-0.04, 0.02, 0.03, -0.01, 0.02]}, index=idx)
    res_ret = indicators._prepare_tearsheet_returns(strat_ret_only, bench_df)
    assert res_ret is not None
    assert res_ret["strategy"].iloc[0] == 0.0
    assert res_ret["benchmark"].iloc[0] == 0.0
    assert len(res_ret) == 6  # anchor + 5 days

    # Strategy with all-NaN portfolio_value -> None
    strat_nan = pd.DataFrame({"portfolio_value": [np.nan, np.nan]}, index=idx[:2])
    assert indicators._prepare_tearsheet_returns(strat_nan, bench_df) is None

    # Benchmark missing symbol_cumprod column -> defaults to flat 1
    bench_no_col = pd.DataFrame({"other": [1, 2, 3, 4, 5]}, index=idx)
    res_flat_bm = indicators._prepare_tearsheet_returns(strat_df, bench_no_col)
    assert (res_flat_bm["benchmark"] == 0.0).all()

    # Benchmark with all-NaN symbol_cumprod
    bench_nan = pd.DataFrame({"symbol_cumprod": [np.nan] * 5}, index=idx)
    assert indicators._prepare_tearsheet_returns(strat_df, bench_nan, benchmark_optional=False) is None
    res_nan_bm = indicators._prepare_tearsheet_returns(strat_df, bench_nan, benchmark_optional=True)
    assert res_nan_bm.attrs["benchmark_unavailable_reason"] == "no_benchmark"

    # Benchmark doesn't cover full strategy window
    short_bench = bench_df.iloc[2:]
    assert indicators._prepare_tearsheet_returns(strat_df, short_bench, benchmark_optional=False) is None
    res_short = indicators._prepare_tearsheet_returns(strat_df, short_bench, benchmark_optional=True)
    assert "benchmark" not in res_short.columns
    assert res_short.attrs["benchmark_unavailable_reason"] == "benchmark_does_not_cover_window"

    # Strategy with portfolio_value only (no cash_adjustments_net_total) and full benchmark
    strat_pv = pd.DataFrame({"portfolio_value": [100.0, 105.0, 103.0, 108.0, 110.0]}, index=idx)
    res_pv = indicators._prepare_tearsheet_returns(strat_pv, bench_df)
    assert res_pv is not None
    assert list(res_pv.columns) == ["strategy", "benchmark"]


def test_total_return_with_two_decimals_and_botspot_footer(tmp_path, monkeypatch):
    # Non-string / None returns / already has decimals / non-percent
    assert indicators._total_return_with_two_decimals(12, [0.12]) == 12
    assert indicators._total_return_with_two_decimals("2%", None) == "2%"
    assert indicators._total_return_with_two_decimals("2.15%", [0.0215]) == "2.15%"
    assert indicators._total_return_with_two_decimals("2.0", [0.02]) == "2.0"
    assert indicators._total_return_with_two_decimals("abc%", [0.02]) == "abc%"
    assert indicators._total_return_with_two_decimals("2%", [np.nan]) == "2%"

    # Exact refinement: 1.67% rounds to 2%
    assert indicators._total_return_with_two_decimals("2%", [0.0167]) == "1.67%"
    # Mismatch: 5% != 2%
    assert indicators._total_return_with_two_decimals("2%", [0.05]) == "2%"
    # Large comma-formatted return: 1,234.56% rounds to 1,235%
    assert indicators._total_return_with_two_decimals("1,235%", [12.3456]) == "1,234.56%"

    # Footer helper
    indicators._append_botspot_footer_to_tearsheet_html(None)
    indicators._append_botspot_footer_to_tearsheet_html(tmp_path / "missing.html")

    from lumibot.components.agents import botspot_hint

    monkeypatch.setattr(botspot_hint, "tearsheet_footer_html", lambda: '<div class="botspot-tip">Run on BotSpot</div>')
    f1 = tmp_path / "ts1.html"
    f1.write_text("<html><body><p>Report</p></body></html>", encoding="utf-8")
    indicators._append_botspot_footer_to_tearsheet_html(f1)
    content1 = f1.read_text(encoding="utf-8")
    assert content1.count('class="botspot-tip"') == 1
    assert content1.index("botspot-tip") < content1.index("</body>")

    # Idempotent on second call
    indicators._append_botspot_footer_to_tearsheet_html(f1)
    assert f1.read_text(encoding="utf-8").count('class="botspot-tip"') == 1

    # Without </body> tag -> appends at end
    f2 = tmp_path / "ts2.html"
    f2.write_text("<p>Fragment</p>", encoding="utf-8")
    indicators._append_botspot_footer_to_tearsheet_html(f2)
    assert f2.read_text(encoding="utf-8").endswith('<div class="botspot-tip">Run on BotSpot</div>')

    # Exception swallowed cleanly
    monkeypatch.setattr(botspot_hint, "tearsheet_footer_html", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    indicators._append_botspot_footer_to_tearsheet_html(f2)


# ---------------------------------------------------------------------------
# create_tearsheet / _create_tearsheet_impl (fast mocked QuantStats)
# ---------------------------------------------------------------------------


def test_create_tearsheet_skip_placeholder_and_flat(tmp_path, monkeypatch):
    from lumibot.tools import report_speedups

    monkeypatch.setattr(report_speedups, "wait_for_report_imports", lambda: None)

    strat_df, bench_df = _make_strategy_and_benchmark(n=6)

    # 1. save_tearsheet=False -> early return
    ts_skip = tmp_path / "skip.html"
    indicators.create_tearsheet(strat_df, "S", str(ts_skip), bench_df, "SPY", False, False, 0.02)
    assert not ts_skip.exists()

    # 2. Insufficient data (empty strategy_df) -> placeholder HTML + metrics JSON
    ts_insuff = tmp_path / "insuff.html"
    m_insuff = tmp_path / "insuff.json"
    indicators.create_tearsheet(
        pd.DataFrame(), "S", str(ts_insuff), bench_df, "SPY", False, True, 0.02,
        tearsheet_metrics_file=str(m_insuff),
    )
    assert "Tearsheet not generated" in ts_insuff.read_text(encoding="utf-8")
    assert json.loads(m_insuff.read_text(encoding="utf-8"))["metadata"]["reason"] == "insufficient_data"

    # 3. Degenerate / flat strategy returns -> placeholder HTML + metrics JSON
    flat_strat = strat_df.copy()
    flat_strat["portfolio_value"] = 100000.0
    flat_strat["cash_adjusted_portfolio_value"] = 100000.0
    flat_strat["return"] = 0.0
    ts_flat = tmp_path / "flat.html"
    m_flat = tmp_path / "flat.json"
    indicators.create_tearsheet(
        flat_strat, "S", str(ts_flat), bench_df, "SPY", False, True, 0.02,
        tearsheet_metrics_file=str(m_flat),
    )
    assert "flat/degenerate" in ts_flat.read_text(encoding="utf-8")
    assert json.loads(m_flat.read_text(encoding="utf-8"))["metadata"]["reason"] == "degenerate_returns"


def test_create_tearsheet_happy_path_total_return_refinement_and_custom_metrics(tmp_path, monkeypatch):
    from lumibot.tools import report_speedups

    monkeypatch.setattr(report_speedups, "wait_for_report_imports", lambda: None)

    strat_df, bench_df = _make_strategy_and_benchmark(n=6)
    # Compute exact compounded total returns so our mocked rounded strings match!
    prepared = indicators._prepare_tearsheet_returns(strat_df, bench_df, benchmark_optional=True)
    strat_total = float((1.0 + prepared["strategy"]).prod() - 1.0) * 100.0
    bench_total = float((1.0 + prepared["benchmark"]).prod() - 1.0) * 100.0
    strat_whole = f"{strat_total:,.0f}%"
    bench_whole = f"{bench_total:,.0f}%"
    strat_exact = f"{strat_total:,.2f}%"
    bench_exact = f"{bench_total:,.2f}%"

    def fake_qs_html(returns, benchmark, output, **kwargs):
        html_doc = f"""<!doctype html>
<html><body>
<div class="metric-title">Total Return</div><h2>{strat_whole}</h2>
<table>
  <thead><tr><th>Metric</th><th>Benchmark</th><th>Strategy</th></tr></thead>
  <tbody>
    <tr><td>Total Return</td><td>{bench_whole}</td><td>{strat_whole}</td></tr>
    <tr><td>Sharpe</td><td>1.10</td><td>1.50</td></tr>
  </tbody>
</table>
</body></html>"""
        with open(output, "w", encoding="utf-8") as fh:
            fh.write(html_doc)
        return pd.DataFrame(
            {"Benchmark": [bench_whole, "1.10"], "Strategy": [strat_whole, "1.50"]},
            index=["Total Return", "Sharpe"],
        )

    def fake_metrics_json(returns, benchmark, output, **kwargs):
        payload = {
            "metadata": {"status": "ok"},
            "scalar_metrics": {"Total Return": strat_whole},
            "benchmark_scalar_metrics": {"Total Return": bench_whole},
        }
        with open(output, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)

    fake_reports = SimpleNamespace(html=fake_qs_html, metrics_json=fake_metrics_json)
    monkeypatch.setattr(indicators, "qs", SimpleNamespace(reports=fake_reports))

    opened = []
    monkeypatch.setattr(webbrowser, "open", lambda url: opened.append(url))
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.delenv("LUMIBOT_DISABLE_UI", raising=False)

    ts_file = tmp_path / "happy.html"
    metrics_file = tmp_path / "happy_metrics.json"
    result = indicators.create_tearsheet(
        strat_df,
        "HappyStrat",
        str(ts_file),
        bench_df,
        "SPY",
        show_tearsheet=True,
        save_tearsheet=True,
        risk_free_rate=0.04,
        tearsheet_metrics_file=str(metrics_file),
        custom_metrics={
            "Win Rate": Decimal("0.65"),
            "Trade Count": np.int64(42),
            "Missing": None,
            "NaNVal": float("nan"),
        },
    )

    assert result.loc["Total Return", "Strategy"] == strat_exact
    assert result.loc["Total Return", "Benchmark"] == bench_exact
    html_text = ts_file.read_text(encoding="utf-8")
    assert f"<h2>{strat_exact}</h2>" in html_text
    assert f"<td>{bench_exact}</td><td>{strat_exact}</td>" in html_text
    assert "Custom Metrics" in html_text
    assert "Win Rate" in html_text
    assert "0.65" in html_text
    assert "42" in html_text

    metrics_data = json.loads(metrics_file.read_text(encoding="utf-8"))
    assert metrics_data["scalar_metrics"]["Total Return"] == strat_exact
    assert metrics_data["benchmark_scalar_metrics"]["Total Return"] == bench_exact
    assert len(opened) == 1


def test_create_tearsheet_flat_benchmark_strategy_first_header_and_metrics_fallback(tmp_path, monkeypatch):
    from lumibot.tools import report_speedups

    monkeypatch.setattr(report_speedups, "wait_for_report_imports", lambda: None)
    monkeypatch.setenv("LUMIBOT_DISABLE_UI", "1")

    strat_df, bench_df = _make_strategy_and_benchmark(n=6)
    flat_bench = bench_df.copy()
    flat_bench["symbol_cumprod"] = 1.0  # triggers benchmark_is_flat!

    prepared = indicators._prepare_tearsheet_returns(strat_df, None, benchmark_optional=True)
    strat_total = float((1.0 + prepared["strategy"]).prod() - 1.0) * 100.0
    strat_whole = f"{strat_total:,.0f}%"
    strat_exact = f"{strat_total:,.2f}%"

    # 1. Flat benchmark -> 2-column table, metrics_json is None -> triggers _write_tearsheet_metrics_json_fallback!
    def fake_html_no_bm(returns, benchmark, output, **kwargs):
        assert benchmark is None
        with open(output, "w", encoding="utf-8") as fh:
            fh.write(
                f"<table><thead><tr><th>Metric</th><th>Strategy</th></tr></thead>"
                f"<tbody><tr><td>Total Return</td><td>{strat_whole}</td></tr></tbody></table>"
            )
        return None  # forces Total Return refinement to read from metrics JSON!

    def fake_metrics_df(returns, benchmark, **kwargs):
        return pd.DataFrame(
            {"Metric": ["Total Return", "", "Sharpe"], "Strategy": [strat_whole, "skip", 1.25]}
        )

    fake_reports = SimpleNamespace(html=fake_html_no_bm, metrics_json=None, metrics=fake_metrics_df)
    monkeypatch.setattr(indicators, "qs", SimpleNamespace(reports=fake_reports))

    ts_file = tmp_path / "flat_bm.html"
    metrics_file = tmp_path / "flat_bm.json"
    indicators.create_tearsheet(
        strat_df,
        "NoBM",
        str(ts_file),
        flat_bench,
        "SPY",
        show_tearsheet=False,
        save_tearsheet=True,
        risk_free_rate=0.02,
        tearsheet_metrics_file=str(metrics_file),
        custom_metrics={"Alpha": 0.12},
    )
    written_json = json.loads(metrics_file.read_text(encoding="utf-8"))
    assert written_json["metadata"]["source"] == "metrics_fallback"
    assert written_json["metadata"]["benchmark"] == {"status": "unavailable", "reason": "benchmark_is_flat"}
    assert written_json["scalar_metrics"]["Total Return"] == strat_exact
    assert written_json["scalar_metrics"]["Alpha"] == 0.12
    assert f"<td>{strat_exact}</td>" in ts_file.read_text(encoding="utf-8")
    assert "Custom Metrics" in ts_file.read_text(encoding="utf-8")

    # 2. Reversed header order (Metric | Strategy | Benchmark) + fallback error handling
    def fake_html_reversed(returns, benchmark, output, **kwargs):
        with open(output, "w", encoding="utf-8") as fh:
            fh.write(
                f"<table><thead><tr><th>Metric</th><th>Strategy</th><th>Benchmark</th></tr></thead>"
                f"<tbody><tr><td>Total Return</td><td>{strat_whole}</td><td>1%</td></tr></tbody></table>"
            )
        return pd.DataFrame({"Strategy": [strat_whole], "Benchmark": ["1%"]}, index=["Total Return"])

    def fake_metrics_empty(returns, benchmark, **kwargs):
        return pd.DataFrame()  # triggers ValueError -> placeholder error JSON

    monkeypatch.setattr(
        indicators,
        "qs",
        SimpleNamespace(reports=SimpleNamespace(html=fake_html_reversed, metrics_json=None, metrics=fake_metrics_empty)),
    )
    ts_rev = tmp_path / "rev.html"
    m_rev = tmp_path / "rev.json"
    indicators.create_tearsheet(
        strat_df, "Rev", str(ts_rev), bench_df, "SPY", False, True, 0.02, tearsheet_metrics_file=str(m_rev)
    )
    assert f"<td>{strat_exact}</td>" in ts_rev.read_text(encoding="utf-8")
    assert "metrics_json_error" in json.loads(m_rev.read_text(encoding="utf-8"))["metadata"]["reason"]

    # 3. Fallback with Benchmark column, metrics_json non-dict metadata, whitespace/existing custom_metrics,
    #    and Total Return refinement from benchmark_scalar_metrics + <2 td cells + no-op replacement + exception path
    prepared_bm = indicators._prepare_tearsheet_returns(strat_df, bench_df, benchmark_optional=True)
    bm_total = float((1.0 + prepared_bm["benchmark"]).prod() - 1.0) * 100.0
    bm_whole = f"{bm_total:,.0f}%"
    bm_exact = f"{bm_total:,.2f}%"

    def fake_html_with_bm_already_has_custom(returns, benchmark, output, **kwargs):
        with open(output, "w", encoding="utf-8") as fh:
            fh.write(
                f"<html><body>AlreadyHere "
                f"<table><thead><tr><th>Metric</th><th>Benchmark</th><th>Strategy</th></tr></thead>"
                f"<tbody><tr><td>Total Return</td><td>{bm_whole}</td><td>{strat_whole}</td></tr></tbody></table>"
                f"</body></html>"
            )
        return None  # forces refinement to read both strategy & benchmark from metrics JSON

    def fake_metrics_with_bm(returns, benchmark, **kwargs):
        return pd.DataFrame(
            {
                "Metric": ["Total Return", "Sharpe"],
                "Benchmark": [bm_whole, 0.85],
                "Strategy": [strat_whole, 1.40],
            }
        )

    monkeypatch.setattr(
        indicators,
        "qs",
        SimpleNamespace(reports=SimpleNamespace(html=fake_html_with_bm_already_has_custom, metrics_json=None, metrics=fake_metrics_with_bm)),
    )
    ts_bm_fb = tmp_path / "bm_fb.html"
    m_bm_fb = tmp_path / "bm_fb.json"
    indicators.create_tearsheet(
        strat_df, "BmFb", str(ts_bm_fb), bench_df, "SPY", False, True, 0.02,
        tearsheet_metrics_file=str(m_bm_fb),
        custom_metrics={"AlreadyHere": 1},
    )
    bm_fb_json = json.loads(m_bm_fb.read_text(encoding="utf-8"))
    assert bm_fb_json["benchmark_scalar_metrics"]["Total Return"] == bm_exact
    assert bm_fb_json["scalar_metrics"]["Total Return"] == strat_exact
    assert "Custom Metrics" not in ts_bm_fb.read_text(encoding="utf-8")  # already present -> skipped

    # 4. Edge cases: metrics_df without value columns, non-dict metadata in metrics_json,
    #    missing tearsheet html file on custom_metrics, whitespace-only custom_metrics, and <2 td cells
    def fake_metrics_no_val_cols(returns, benchmark, **kwargs):
        return pd.DataFrame({"Metric": ["Total Return"]})

    monkeypatch.setattr(
        indicators,
        "qs",
        SimpleNamespace(reports=SimpleNamespace(html=lambda *a, **k: None, metrics_json=None, metrics=fake_metrics_no_val_cols)),
    )
    ts_missing = tmp_path / "never_written.html"
    m_noval = tmp_path / "noval.json"
    indicators.create_tearsheet(
        strat_df, "NoVal", str(ts_missing), bench_df, "SPY", False, True, 0.02,
        tearsheet_metrics_file=str(m_noval),
        custom_metrics={"X": 1},
    )
    assert "metrics_json_error" in json.loads(m_noval.read_text(encoding="utf-8"))["metadata"]["reason"]

    def fake_html_one_td(returns, benchmark, output, **kwargs):
        with open(output, "w", encoding="utf-8") as fh:
            fh.write("<table><tbody><tr><td>Total Return</td></tr></tbody></table>")
        return pd.DataFrame({"Strategy": [strat_whole]}, index=["Total Return"])

    def fake_metrics_json_bad_meta(returns, benchmark, output, **kwargs):
        with open(output, "w", encoding="utf-8") as fh:
            json.dump({"metadata": "not-a-dict", "scalar_metrics": {}}, fh)

    monkeypatch.setattr(
        indicators,
        "qs",
        SimpleNamespace(reports=SimpleNamespace(html=fake_html_one_td, metrics_json=fake_metrics_json_bad_meta)),
    )
    ts_1td = tmp_path / "one_td.html"
    m_badmeta = tmp_path / "badmeta.json"
    indicators.create_tearsheet(
        strat_df, "OneTD", str(ts_1td), flat_bench, "SPY", False, True, 0.02,
        tearsheet_metrics_file=str(m_badmeta),
        custom_metrics={"   ": 1},
    )
    badmeta_written = json.loads(m_badmeta.read_text(encoding="utf-8"))
    assert badmeta_written["metadata"]["benchmark"]["reason"] == "benchmark_is_flat"

    # 5. Exception in Total Return refinement caught cleanly (corrupt JSON)
    def fake_metrics_json_corrupt(returns, benchmark, output, **kwargs):
        with open(output, "w", encoding="utf-8") as fh:
            fh.write("{corrupt json")

    monkeypatch.setattr(
        indicators,
        "qs",
        SimpleNamespace(reports=SimpleNamespace(html=fake_html_one_td, metrics_json=fake_metrics_json_corrupt)),
    )
    ts_corrupt = tmp_path / "corrupt.html"
    m_corrupt = tmp_path / "corrupt.json"
    indicators.create_tearsheet(
        strat_df, "Corrupt", str(ts_corrupt), bench_df, "SPY", False, True, 0.02,
        tearsheet_metrics_file=str(m_corrupt),
    )
    assert ts_corrupt.exists()


def test_create_tearsheet_kde_retry_success_and_failure(tmp_path, monkeypatch):
    from lumibot.tools import report_speedups
    import quantstats_lumi._plotting.core as _qs_core
    import quantstats_lumi.plots as _qs_plots
    import quantstats_lumi.utils as _qs_utils

    monkeypatch.setattr(report_speedups, "wait_for_report_imports", lambda: None)
    monkeypatch.setenv("LUMIBOT_DISABLE_UI", "1")
    strat_df, bench_df = _make_strategy_and_benchmark(n=6)

    orig_histogram = _qs_plots.histogram
    try:
        # 1. KDE error -> retries and succeeds; also exercise the patched _histogram_no_kde helper
        calls = {"n": 0}
        hist_titles = []

        def fake_plot_histogram(*args, **kwargs):
            hist_titles.append((kwargs.get("title"), kwargs.get("kde")))
            return "ok"

        monkeypatch.setattr(_qs_core, "plot_histogram", fake_plot_histogram)
        monkeypatch.setattr(_qs_utils, "_prepare_returns", lambda s: s)

        def flaky_html(returns, benchmark, output, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("gaussian_kde failed: singular covariance matrix")
            # Exercise patched _qs_plots.histogram across all resample branches
            for resample in ("W", "ME", "Q", "YE", "D"):
                _qs_plots.histogram(returns, benchmark=benchmark, resample=resample, prepare_returns=True)
            with open(output, "w", encoding="utf-8") as fh:
                fh.write("<html><body>Recovered</body></html>")
            return pd.DataFrame()

        monkeypatch.setattr(
            indicators,
            "qs",
            SimpleNamespace(reports=SimpleNamespace(html=flaky_html, metrics_json=lambda *a, **k: None)),
        )
        ts_ok = tmp_path / "kde_ok.html"
        indicators.create_tearsheet(strat_df, "KDE", str(ts_ok), bench_df, "SPY", False, True, 0.02)
        assert calls["n"] == 2
        assert "Recovered" in ts_ok.read_text(encoding="utf-8")
        assert all(kde is False for _, kde in hist_titles)
        assert any("Weekly" in t for t, _ in hist_titles)
        assert any("Monthly" in t for t, _ in hist_titles)
        assert any("Quarterly" in t for t, _ in hist_titles)
        assert any("Annual" in t for t, _ in hist_titles)

        # 2. KDE retry also fails -> placeholder written
        def always_kde_fail(*args, **kwargs):
            raise RuntimeError("singular covariance matrix")

        monkeypatch.setattr(
            indicators, "qs", SimpleNamespace(reports=SimpleNamespace(html=always_kde_fail))
        )
        ts_fail = tmp_path / "kde_fail.html"
        m_fail = tmp_path / "kde_fail.json"
        indicators.create_tearsheet(
            strat_df, "KDEFail", str(ts_fail), bench_df, "SPY", False, True, 0.02,
            tearsheet_metrics_file=str(m_fail),
        )
        assert "QuantStats error" in ts_fail.read_text(encoding="utf-8")
        assert "quantstats_error" in json.loads(m_fail.read_text(encoding="utf-8"))["metadata"]["reason"]

        # 3. Non-KDE error -> no retry, immediate placeholder
        monkeypatch.setattr(
            indicators,
            "qs",
            SimpleNamespace(reports=SimpleNamespace(html=lambda *a, **k: (_ for _ in ()).throw(ValueError("unrelated")))),
        )
        ts_nonkde = tmp_path / "nonkde.html"
        indicators.create_tearsheet(strat_df, "NonKDE", str(ts_nonkde), bench_df, "SPY", False, True, 0.02)
        assert "unrelated" in ts_nonkde.read_text(encoding="utf-8")
    finally:
        _qs_plots.histogram = orig_histogram
