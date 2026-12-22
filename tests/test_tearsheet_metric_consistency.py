from types import SimpleNamespace

import pandas as pd

from lumibot.tools import indicators
from lumibot.tools.indicators import _prepare_tearsheet_returns


def test_create_tearsheet_uses_same_match_dates_for_html_and_metrics_json(monkeypatch, tmp_path):
    import quantstats_lumi

    captured = {}

    def fake_html(returns, benchmark, **kwargs):
        captured["html_match_dates"] = kwargs.get("match_dates")
        output = kwargs["output"]
        with open(output, "w", encoding="utf-8") as handle:
            handle.write("<html></html>")
        return pd.DataFrame(
            {"QQQ": ["10.00%"], "Strategy": ["20.00%"]},
            index=["Total Return"],
        )

    def fake_metrics_json(returns, benchmark, **kwargs):
        captured["json_match_dates"] = kwargs.get("match_dates")
        output = kwargs["output"]
        with open(output, "w", encoding="utf-8") as handle:
            handle.write('{"metadata": {}, "scalar_metrics": {}}')
        return {"metadata": {}, "scalar_metrics": {}}

    monkeypatch.setattr(
        # Patch the concrete module: pytest 9 inspects a module's __dict__
        # when restoring attributes, while the lazy proxy forwards writes.
        # Patching the proxy would delete the real reports module on teardown.
        quantstats_lumi,
        "reports",
        SimpleNamespace(html=fake_html, metrics_json=fake_metrics_json),
    )

    index = pd.date_range("2026-04-07", periods=5, freq="D")
    strategy_df = pd.DataFrame(
        {
            "return": [0.0, 0.04, -0.02, 0.03, 0.01],
            "portfolio_value": [100, 104, 101.92, 104.9776, 106.027376],
        },
        index=index,
    )
    benchmark_df = pd.DataFrame(
        {"symbol_cumprod": [1.0, 1.01, 1.005, 1.02, 1.03]},
        index=index,
    )

    result = indicators.create_tearsheet(
        strategy_df=strategy_df,
        strat_name="Example",
        tearsheet_file=str(tmp_path / "tearsheet.html"),
        benchmark_df=benchmark_df,
        benchmark_asset="QQQ",
        show_tearsheet=False,
        save_tearsheet=True,
        risk_free_rate=0.0,
        tearsheet_metrics_file=str(tmp_path / "tearsheet_metrics.json"),
    )

    assert captured["html_match_dates"] is False
    assert captured["json_match_dates"] is False
    assert result.loc["Total Return", "Strategy"] == "20.00%"


def test_prepare_tearsheet_returns_prefers_account_value_over_return_column():
    index = pd.date_range("2026-04-07", periods=3, freq="D")
    strategy_df = pd.DataFrame(
        {
            "cash_adjusted_portfolio_value": [100.0, 110.0, 121.0],
            "portfolio_value": [100.0, 110.0, 121.0],
            "return": [0.0, 0.50, 0.50],
        },
        index=index,
    )
    benchmark_df = pd.DataFrame({"symbol_cumprod": [1.0, 1.0, 1.0]}, index=index)

    result = _prepare_tearsheet_returns(strategy_df, benchmark_df)

    assert result.loc[pd.Timestamp("2026-04-08"), "strategy"] == 0.10
    assert result.loc[pd.Timestamp("2026-04-09"), "strategy"] == 0.10


def test_prepare_tearsheet_returns_does_not_let_benchmark_rows_erase_strategy_move():
    strategy_df = pd.DataFrame(
        {
            "portfolio_value": [100.0, 120.0, 144.0],
            "return": [0.0, 0.20, 0.20],
        },
        index=pd.to_datetime(
            [
                "2026-04-10 09:30",
                "2026-04-13 09:30",
                "2026-04-14 09:30",
            ]
        ),
    )
    benchmark_df = pd.DataFrame(
        {"symbol_cumprod": [1.0, 1.01, 1.02]},
        index=pd.to_datetime(
            [
                "2026-04-10 16:00",
                "2026-04-13 16:00",
                "2026-04-14 16:00",
            ]
        ),
    )

    result = _prepare_tearsheet_returns(strategy_df, benchmark_df)

    assert result.loc[pd.Timestamp("2026-04-13"), "strategy"] == 0.20
    assert round((1 + result["strategy"]).prod() - 1, 10) == 0.44


def _total_return_tearsheet(monkeypatch, tmp_path, shown):
    """Run create_tearsheet with a report library that shows Total Return as ``shown``."""
    import json

    import quantstats_lumi

    def fake_html(returns, benchmark, **kwargs):
        with open(kwargs["output"], "w", encoding="utf-8") as handle:
            handle.write(
                "<html><body>"
                f'<div class="metric-sub"><div class="metric-title">Total Return <span>&#9432;</span></div><h2>{shown}</h2></div>'
                f"<table><tr><td>Total Return</td><td>{shown}</td></tr>"
                f"<tr><td>CAGR% (Annual Return)</td><td>6.81%</td></tr></table>"
                "</body></html>"
            )
        return pd.DataFrame(
            {"Strategy": [shown, "6.81%"]},
            index=["Total Return", "CAGR% (Annual Return)"],
        )

    def fake_metrics_json(returns, benchmark, **kwargs):
        with open(kwargs["output"], "w", encoding="utf-8") as handle:
            json.dump({"metadata": {}, "scalar_metrics": {"Total Return": shown}}, handle)

    monkeypatch.setattr(quantstats_lumi, "reports", SimpleNamespace(html=fake_html, metrics_json=fake_metrics_json))
    index = pd.date_range("2026-04-07", periods=4, freq="D")
    strategy_df = pd.DataFrame(
        {"return": [0.0, 0.01, 0.004, 0.00266], "portfolio_value": [100000, 101000, 101404, 101673]},
        index=index,
    )
    tearsheet_file = tmp_path / "tearsheet.html"
    metrics_file = tmp_path / "tearsheet_metrics.json"
    result = indicators.create_tearsheet(
        strategy_df=strategy_df,
        strat_name="Example",
        tearsheet_file=str(tearsheet_file),
        benchmark_df=None,
        benchmark_asset=None,
        show_tearsheet=False,
        save_tearsheet=True,
        risk_free_rate=0.0,
        tearsheet_metrics_file=str(metrics_file),
    )
    return result, json.loads(metrics_file.read_text()), tearsheet_file.read_text(encoding="utf-8")


def test_total_return_keeps_two_decimals_like_the_other_rows(monkeypatch, tmp_path):
    # An account that went from 100,000 to 101,673 made 1.67%, not "2%".
    result, written, html_text = _total_return_tearsheet(monkeypatch, tmp_path, "2%")

    assert result.loc["Total Return", "Strategy"] == "1.67%"
    assert result.loc["CAGR% (Annual Return)", "Strategy"] == "6.81%"
    assert written["scalar_metrics"]["Total Return"] == "1.67%"
    assert "<h2>1.67%</h2>" in html_text
    assert "<td>Total Return</td><td>1.67%</td>" in html_text


def test_total_return_that_does_not_match_the_account_is_left_alone(monkeypatch, tmp_path):
    # The whole-percent figure is only refined when it is the same number rounded.
    result, written, html_text = _total_return_tearsheet(monkeypatch, tmp_path, "9%")

    assert result.loc["Total Return", "Strategy"] == "9%"
    assert written["scalar_metrics"]["Total Return"] == "9%"
    assert "<h2>9%</h2>" in html_text
    assert "<td>Total Return</td><td>9%</td>" in html_text


def test_total_return_keeps_benchmark_and_strategy_columns_separate_when_both_round_identically(monkeypatch, tmp_path):
    import json

    import quantstats_lumi

    def fake_html(returns, benchmark, **kwargs):
        with open(kwargs["output"], "w", encoding="utf-8") as handle:
            handle.write(
                "<html><body>"
                '<div class="metric-sub"><div class="metric-title">Total Return <span>&#9432;</span></div><h2>2%</h2></div>'
                "<table><thead><tr><th>Metric</th><th>Benchmark</th><th>Strategy</th></tr></thead>"
                "<tbody><tr><td>Total Return</td><td>2%</td><td>2%</td></tr></tbody></table>"
                "</body></html>"
            )
        return pd.DataFrame(
            {"Benchmark": ["2%"], "Strategy": ["2%"]},
            index=["Total Return"],
        )

    def fake_metrics_json(returns, benchmark, **kwargs):
        with open(kwargs["output"], "w", encoding="utf-8") as handle:
            json.dump(
                {
                    "metadata": {},
                    "scalar_metrics": {"Total Return": "2%"},
                    "benchmark_scalar_metrics": {"Total Return": "2%"},
                },
                handle,
            )

    monkeypatch.setattr(quantstats_lumi, "reports", SimpleNamespace(html=fake_html, metrics_json=fake_metrics_json))
    index = pd.date_range("2026-04-07", periods=4, freq="D")
    strategy_df = pd.DataFrame(
        {"return": [0.0, 0.01, 0.004, 0.00266], "portfolio_value": [100000, 101000, 101404, 101673]},
        index=index,
    )
    benchmark_df = pd.DataFrame(
        {"return": [0.0, 0.01, 0.008, 0.005], "symbol_cumprod": [1.0, 1.01, 1.01808, 1.02317]},
        index=index,
    )
    tearsheet_file = tmp_path / "tearsheet.html"
    metrics_file = tmp_path / "tearsheet_metrics.json"
    indicators.create_tearsheet(
        strategy_df=strategy_df,
        strat_name="Example",
        tearsheet_file=str(tearsheet_file),
        benchmark_df=benchmark_df,
        benchmark_asset="SPY",
        show_tearsheet=False,
        save_tearsheet=True,
        risk_free_rate=0.0,
        tearsheet_metrics_file=str(metrics_file),
    )
    html_text = tearsheet_file.read_text(encoding="utf-8")
    assert "<h2>1.67%</h2>" in html_text
    assert "<tr><td>Total Return</td><td>2.32%</td><td>1.67%</td></tr>" in html_text

