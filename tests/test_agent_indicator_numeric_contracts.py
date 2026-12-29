"""Actual indicator tools with independently computed numerical expectations.

These are deterministic contracts, not real-model eval passes. Market data is
synthetic; no provider, broker, or inference network calls are required.
"""

import json
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lumibot.components.agents.builtins import _bind_get_indicators
from lumibot.entities import Asset
from lumibot.indicators import Indicators


def _fixture(future_price=900.0):
    daily_index = pd.date_range("2024-01-02", periods=260, freq="B", tz="America/New_York")
    close = 100 + np.arange(260) * 0.3 + np.sin(np.arange(260)) * 2
    daily = pd.DataFrame(
        {"open": close - 0.2, "high": close + 1, "low": close - 1, "close": close, "volume": 1000},
        index=daily_index,
    )
    now = daily_index[-2] + pd.Timedelta(hours=16)
    daily.iloc[-1] = future_price
    minutes = pd.date_range(now.normalize() + pd.Timedelta(hours=9, minutes=30), periods=20, freq="min")
    minute_close = np.arange(20) + 200.0
    minute = pd.DataFrame(
        {
            "open": minute_close - 0.5,
            "high": minute_close + 1,
            "low": minute_close - 2,
            "close": minute_close,
            "volume": np.arange(20) + 1,
        },
        index=minutes,
    )
    asset = Asset("SPY")
    strategy = SimpleNamespace(
        broker=SimpleNamespace(
            data_source=SimpleNamespace(
                _data_store={
                    (asset, "day"): SimpleNamespace(df=daily, timestep="day"),
                    (asset, "minute"): SimpleNamespace(df=minute, timestep="minute"),
                }
            )
        ),
        get_datetime=lambda: now,
    )
    strategy.indicators = Indicators(strategy)
    return strategy, daily.iloc[:-1], minute


def _batch(strategy, requests):
    response = _bind_get_indicators(strategy, None).function("SPY", requests_json=json.dumps(requests))
    assert response["complete"] is True
    assert all(row["ok"] for row in response["results"])
    json.dumps(response, allow_nan=False)
    return {row["id"]: row["value"] for row in response["results"]}


def test_indicator_tool_preserves_crypto_quote_and_exchange_identity():
    now = pd.Timestamp("2026-09-08T16:00:00Z")
    stock = Asset("BTC", asset_type="stock")
    crypto = Asset("BTC", asset_type="crypto")
    quote = Asset("USD", asset_type="crypto")
    stock_frame = pd.DataFrame(
        {"close": [10.0, 11.0, 12.0]},
        index=pd.date_range("2026-09-06", periods=3, freq="D", tz="UTC"),
    )
    crypto_frame = pd.DataFrame(
        {"close": [100_000.0, 101_000.0, 102_000.0]},
        index=pd.date_range("2026-09-06", periods=3, freq="D", tz="UTC"),
    )
    strategy = SimpleNamespace(
        broker=SimpleNamespace(
            data_source=SimpleNamespace(
                _data_store={
                    (stock, "day"): SimpleNamespace(df=stock_frame, timestep="day"),
                    ((crypto, quote), "day"): SimpleNamespace(df=crypto_frame, timestep="day"),
                }
            )
        ),
        get_datetime=lambda: now,
    )
    strategy.indicators = Indicators(strategy)

    response = _bind_get_indicators(strategy, None).function(
        "BTC",
        asset_type="crypto",
        quote_symbol="USD",
        exchange="COINBASE",
        requests_json=json.dumps(
            [{"id": "crypto-sma", "indicator": "sma", "parameters": {"length": 2, "talib": False}}]
        ),
    )

    row = response["results"][0]
    assert row["asset_type"] == "crypto"
    assert row["quote_symbol"] == "USD"
    assert row["exchange"] == "COINBASE"
    assert row["value"] == pytest.approx(101_500.0)


def test_indicator_batch_can_calculate_the_same_indicator_for_multiple_symbols():
    now = pd.Timestamp("2026-09-08T16:00:00Z")
    spy = Asset("SPY")
    aapl = Asset("AAPL")
    spy_frame = pd.DataFrame(
        {"close": [10.0, 11.0, 12.0]},
        index=pd.date_range("2026-09-06", periods=3, freq="D", tz="UTC"),
    )
    aapl_frame = pd.DataFrame(
        {"close": [100.0, 101.0, 102.0]},
        index=pd.date_range("2026-09-06", periods=3, freq="D", tz="UTC"),
    )
    strategy = SimpleNamespace(
        broker=SimpleNamespace(
            data_source=SimpleNamespace(
                _data_store={
                    (spy, "day"): SimpleNamespace(df=spy_frame, timestep="day"),
                    (aapl, "day"): SimpleNamespace(df=aapl_frame, timestep="day"),
                }
            )
        ),
        get_datetime=lambda: now,
    )
    strategy.indicators = Indicators(strategy)

    response = _bind_get_indicators(strategy, None).function(
        "SPY",
        requests_json=json.dumps(
            [
                {"id": "spy-sma", "symbol": "SPY", "indicator": "sma", "parameters": {"length": 2}},
                {"id": "aapl-sma", "symbol": "AAPL", "indicator": "sma", "parameters": {"length": 2}},
            ]
        ),
    )

    assert response["complete"] is True
    assert [(row["symbol"], row["value"]) for row in response["results"]] == [
        ("SPY", pytest.approx(11.5)),
        ("AAPL", pytest.approx(101.5)),
    ]


def test_malformed_requests_json_error_tells_the_model_how_to_fix_it():
    strategy, _, _ = _fixture()
    malformed = '[{"id": "rsi", "indicator": "rsi", "parameters": {"length": 14}}],'

    with pytest.raises(ValueError) as error:
        _bind_get_indicators(strategy, None).function("SPY", requests_json=malformed)

    message = str(error.value)
    assert "requests_json must be exactly one JSON array" in message
    assert "Extra data" in message


def _adjusted_average(values, alpha):
    # Independent scalar recurrence, not pandas-ta or the production calculation.
    weighted = denominator = 0.0
    output = []
    for value in values:
        weighted = value + (1 - alpha) * weighted
        denominator = 1 + (1 - alpha) * denominator
        output.append(weighted / denominator)
    return output


def _seeded_ema(values, length):
    average = sum(values[:length]) / length
    output = [average]
    for value in values[length:]:
        average += 2 / (length + 1) * (value - average)
        output.append(average)
    return output


@pytest.mark.parametrize("future_price", [900.0, 9_000_000.0])
def test_rsi_vwap_sma50_sma200_one_batch_matches_independent_values(future_price):
    strategy, daily, minute = _fixture(future_price)
    result = _batch(
        strategy,
        [
            {"id": "sma50", "indicator": "sma", "parameters": {"length": 50, "talib": False}},
            {"id": "sma200", "indicator": "sma", "parameters": {"length": 200, "talib": False}},
            {"id": "rsi", "indicator": "rsi", "parameters": {"length": 14, "talib": False}},
            {"id": "vwap", "indicator": "vwap", "timestep": "minute"},
        ],
    )
    assert result["sma50"] == pytest.approx(sum(daily.close[-50:]) / 50)
    assert result["sma200"] == pytest.approx(sum(daily.close[-200:]) / 200)
    changes = np.diff(daily.close)
    gains = _adjusted_average([max(value, 0) for value in changes], 1 / 14)[-1]
    losses = _adjusted_average([max(-value, 0) for value in changes], 1 / 14)[-1]
    assert result["rsi"] == pytest.approx(100 * gains / (gains + losses))
    typical = (minute.high + minute.low + minute.close) / 3
    assert result["vwap"] == pytest.approx(sum(typical * minute.volume) / sum(minute.volume))


def test_bollinger_atr_and_macd_are_finite_and_future_invariant():
    values = []
    for future in (900.0, 9_000_000.0):
        strategy, daily, _ = _fixture(future)
        response = _batch(
            strategy,
            [
                {"id": "bands", "indicator": "bbands", "parameters": {"length": 20, "std": 2, "talib": False}},
                {"id": "atr", "indicator": "atr", "parameters": {"length": 14, "talib": False}},
                {
                    "id": "macd",
                    "indicator": "macd",
                    "parameters": {"fast": 12, "slow": 26, "signal": 9, "talib": False},
                },
            ],
        )
        bands = response["bands"]
        mean, deviation = np.mean(daily.close[-20:]), np.std(daily.close[-20:], ddof=0)
        assert bands["BBM_20_2.0"] == pytest.approx(mean)
        assert bands["BBU_20_2.0"] == pytest.approx(mean + 2 * deviation)
        assert bands["BBL_20_2.0"] == pytest.approx(mean - 2 * deviation)
        true_ranges = [
            max(high - low, abs(high - previous), abs(low - previous))
            for high, low, previous in zip(daily.high[1:], daily.low[1:], daily.close[:-1])
        ]
        assert response["atr"] == pytest.approx(_adjusted_average(true_ranges, 1 / 14)[-1])
        closes = daily.close.tolist()
        fast, slow = _seeded_ema(closes, 12), _seeded_ema(closes, 26)
        macd = [short - long for short, long in zip(fast[14:], slow)]
        signal = _seeded_ema(macd, 9)[-1]
        assert response["macd"]["MACD_12_26_9"] == pytest.approx(macd[-1])
        assert response["macd"]["MACDs_12_26_9"] == pytest.approx(signal)
        assert response["macd"]["MACDh_12_26_9"] == pytest.approx(macd[-1] - signal)
        values.append(response)
    assert values[0] == values[1]


def test_missing_long_window_warmup_does_not_borrow_earlier_rows():
    strategy, daily, _ = _fixture()
    result = _batch(
        strategy,
        [
            {"id": "full", "indicator": "sma", "parameters": {"length": 200}},
            {
                "id": "bounded",
                "indicator": "sma",
                "parameters": {"length": 200},
                "start": daily.index[-50].isoformat(),
                "end": daily.index[-1].isoformat(),
            },
        ],
    )
    assert result["full"] is not None
    assert result["bounded"] is None


def test_monthly_and_annual_fibonacci_windows_are_independent():
    strategy, daily, _ = _fixture()
    windows = [(f"month-{month}", group) for month, group in daily.groupby(daily.index.month)]
    windows.append(("annual", daily))
    result = _batch(
        strategy,
        [
            {
                "id": name,
                "indicator": "fibonacci",
                "parameters": {"direction": "up"},
                "start": frame.index[0].isoformat(),
                "end": frame.index[-1].isoformat(),
            }
            for name, frame in windows
        ],
    )
    for name, frame in windows:
        high, low = max(frame.high), min(frame.low)
        assert result[name]["high"] == high
        assert result[name]["low"] == low
        for ratio in (0, 0.236, 0.382, 0.5, 0.618, 0.786, 1):
            assert result[name][f"retracement_{ratio:g}"] == pytest.approx(high - (high - low) * ratio)


@pytest.mark.parametrize(
    "parameters",
    [
        {"direction": "sideways"},
        {"length": 0},
        {"length": 1.5},
        {"length": True},
        {"offset": 1},
    ],
)
def test_fibonacci_rejects_ambiguous_or_unsupported_parameters(parameters):
    strategy, _, _ = _fixture()
    with pytest.raises(ValueError):
        strategy.indicators.fibonacci(Asset("SPY"), **parameters)


def test_fibonacci_down_flat_range_and_missing_warmup():
    strategy, daily, _ = _fixture()
    values = strategy.indicators.fibonacci(Asset("SPY"), direction="down", length=20)
    high, low = max(daily.high[-20:]), min(daily.low[-20:])
    assert values["retracement_0.618"] == pytest.approx(low + (high - low) * 0.618)
    assert strategy.indicators.fibonacci(Asset("SPY"), length=500) is None
    frame = pd.DataFrame({"high": [100.0], "low": [100.0]}, index=daily.index[:1])
    assert set(Indicators._fibonacci_range(frame).iloc[0]) == {100.0}


@pytest.mark.parametrize("high,low", [(float("nan"), 1), (float("inf"), 1), (1, 2)])
def test_fibonacci_rejects_corrupt_ohlc(high, low):
    frame = pd.DataFrame({"high": [high], "low": [low]}, index=pd.date_range("2024-01-01", periods=1))
    with pytest.raises(ValueError, match="finite"):
        Indicators._fibonacci_range(frame)


def test_resolve_asset_and_quote_ignores_non_asset_timestep_tuple_key():
    from lumibot.components.agents.asset_resolution import resolve_asset_and_quote

    spy = Asset("SPY")
    strategy = SimpleNamespace(
        broker=SimpleNamespace(
            data_source=SimpleNamespace(
                _data_store={(spy, "day"): SimpleNamespace(df=pd.DataFrame({"close": [10.0]}), timestep="day")}
            )
        )
    )
    resolved_asset, resolved_quote = resolve_asset_and_quote(strategy, symbol="SPY", asset_type="stock")
    assert resolved_asset == spy
    assert resolved_quote is None


def test_get_indicators_autogenerates_deterministic_unique_ids_when_omitted_or_null():
    strategy, daily, minute = _fixture()
    tool = _bind_get_indicators(strategy, None).function
    payload = [
        {"indicator": "sma", "parameters": {"length": 50, "talib": False}},
        {"id": None, "indicator": "rsi", "parameters": {"length": 14, "talib": False}},
        {"symbol": "SPY", "indicator": "vwap", "timestep": "minute"},
    ]

    first = tool("SPY", requests_json=json.dumps(payload))
    second = tool("SPY", requests_json=json.dumps(payload))

    assert first["complete"] is True
    assert all(row["ok"] for row in first["results"])
    first_ids = [row["id"] for row in first["results"]]
    second_ids = [row["id"] for row in second["results"]]
    assert first_ids == second_ids
    assert len(set(first_ids)) == 3
    assert all(isinstance(item_id, str) and item_id.strip() and len(item_id) <= 128 for item_id in first_ids)
    assert first["results"][0]["value"] == pytest.approx(sum(daily.close[-50:]) / 50)
    typical = (minute.high + minute.low + minute.close) / 3
    assert first["results"][2]["value"] == pytest.approx(sum(typical * minute.volume) / sum(minute.volume))


def test_get_indicators_accepts_integer_ids_and_rejects_duplicate_coerced_ids():
    strategy, daily, _ = _fixture()
    tool = _bind_get_indicators(strategy, None).function

    response = tool(
        "SPY",
        requests_json=json.dumps(
            [
                {"id": 0, "indicator": "sma", "parameters": {"length": 50, "talib": False}},
                {"id": 1, "indicator": "sma", "parameters": {"length": 200, "talib": False}},
            ]
        ),
    )

    assert response["complete"] is True
    assert [row["id"] for row in response["results"]] == ["0", "1"]
    assert response["results"][0]["value"] == pytest.approx(sum(daily.close[-50:]) / 50)
    assert response["results"][1]["value"] == pytest.approx(sum(daily.close[-200:]) / 200)

    fresh_strategy, _, _ = _fixture()
    fresh_tool = _bind_get_indicators(fresh_strategy, None).function
    for duplicate_payload in (
        [{"id": 1, "indicator": "sma"}, {"id": "1", "indicator": "rsi"}],
        [{"id": 1, "indicator": "sma"}, {"id": 1, "indicator": "rsi"}],
    ):
        with pytest.raises(ValueError, match="unique"):
            fresh_tool("SPY", requests_json=json.dumps(duplicate_payload))
    assert fresh_strategy.indicators.cache_size == 0


def test_get_indicators_autogenerated_ids_avoid_explicit_id_collisions_and_stay_bounded():
    strategy, _, _ = _fixture()
    tool = _bind_get_indicators(strategy, None).function

    # Explicit id matching the default auto-generated id appears AFTER the omitted-id item.
    mixed = tool(
        "SPY",
        requests_json=json.dumps(
            [
                {"indicator": "sma", "parameters": {"length": 20, "talib": False}},
                {"id": "SPY_sma_day_0", "indicator": "sma", "parameters": {"length": 50, "talib": False}},
            ]
        ),
    )
    assert mixed["complete"] is True
    ids = [row["id"] for row in mixed["results"]]
    assert ids[1] == "SPY_sma_day_0"
    assert ids[0] != ids[1]
    assert all(isinstance(item_id, str) and item_id.strip() and len(item_id) <= 128 for item_id in ids)

    # Combined long symbol + indicator + timestep must still stay bounded to <= 128 chars.
    bounded = tool(
        "S" * 100,
        requests_json=json.dumps(
            [
                {"symbol": "A" * 100, "indicator": "b" * 100, "timestep": "day"},
            ]
        ),
    )
    assert bounded["ok"] is True
    generated_id = bounded["results"][0]["id"]
    assert isinstance(generated_id, str) and generated_id.strip()
    assert len(generated_id) <= 128


@pytest.mark.parametrize(
    "bad_id",
    [
        "",
        "   ",
        "x" * 129,
        True,
        False,
        1.5,
        ["x"],
        {"id": "x"},
        10**128,
    ],
)
def test_get_indicators_still_rejects_explicit_invalid_ids_before_calculation(bad_id):
    strategy, _, _ = _fixture()
    tool = _bind_get_indicators(strategy, None).function

    with pytest.raises(ValueError, match="Indicator request id must be a nonempty string of at most 128 characters"):
        tool("SPY", requests_json=json.dumps([{"id": bad_id, "indicator": "sma"}]))
    assert strategy.indicators.cache_size == 0


def test_get_indicators_null_optional_fields_fallback_to_defaults_while_blank_strings_fail():
    strategy, daily, _ = _fixture()
    tool = _bind_get_indicators(strategy, None).function

    response = tool(
        "SPY",
        requests_json=json.dumps(
            [
                {
                    "id": None,
                    "symbol": None,
                    "indicator": "sma",
                    "timestep": None,
                    "asset_type": None,
                    "quote_symbol": None,
                    "exchange": None,
                    "parameters": None,
                    "start": None,
                    "end": None,
                }
            ]
        ),
    )
    assert response["complete"] is True
    assert response["results"][0]["ok"] is True
    assert response["results"][0]["value"] == pytest.approx(sum(daily.close[-10:]) / 10)

    for invalid_item in (
        {"indicator": "sma", "symbol": ""},
        {"indicator": "sma", "timestep": "   "},
        {"indicator": "sma", "start": "2024-01-02T00:00:00Z", "end": None},
    ):
        with pytest.raises(ValueError):
            tool("SPY", requests_json=json.dumps([invalid_item]))


def test_get_indicators_omitted_and_int_ids_never_trip_runtime_circuit_breaker():
    from lumibot.components.agents.runtime import _wrap_tool_callable

    strategy, _, _ = _fixture()
    bound = _bind_get_indicators(strategy, None)
    tool_context: dict = {"tool_calls": []}
    wrapped = _wrap_tool_callable(bound, tool_context)

    payloads = [
        [{"indicator": "sma", "parameters": {"length": 20, "talib": False}}],
        [{"indicator": "rsi", "parameters": {"length": 14, "talib": False}}],
        [{"id": 1, "indicator": "sma", "parameters": {"length": 50, "talib": False}}],
        [{"id": 2, "indicator": "ema", "parameters": {"length": 12, "talib": False}}],
        [{"symbol": "SPY", "indicator": "sma", "parameters": {"length": 10, "talib": False}}],
        [{"id": None, "indicator": "atr", "parameters": {"length": 14, "talib": False}}],
    ]
    for payload in payloads:
        res = wrapped(symbol="SPY", requests_json=json.dumps(payload))
        assert res["ok"] is True
        assert res["complete"] is True
        assert res.get("tool_error") is not True
        assert res.get("circuit_breaker_open") is not True

    breakers = tool_context.get("_tool_circuit_breakers") or {}
    assert all(not state.get("open") for state in breakers.values())


def test_get_indicators_description_documents_requests_json_schema():
    strategy, _, _ = _fixture()
    bound = _bind_get_indicators(strategy, None)
    assert "requests_json" in bound.description
    assert "indicator" in bound.description
    assert "parameters" in bound.description
    assert "id" in bound.description


def test_get_indicators_strips_padded_explicit_id_and_rejects_blank_window_bounds():
    strategy, _, _ = _fixture()
    tool = _bind_get_indicators(strategy, None).function

    response = tool(
        "SPY",
        requests_json=json.dumps(
            [
                {"id": "  SPY_sma_day_1  ", "indicator": "sma", "parameters": {"length": 20, "talib": False}},
                {"indicator": "sma", "parameters": {"length": 50, "talib": False}},
            ]
        ),
    )
    assert response["complete"] is True
    ids = [row["id"] for row in response["results"]]
    assert ids[0] == "SPY_sma_day_1"
    assert ids[1] != ids[0]

    with pytest.raises(ValueError, match="window"):
        tool("SPY", requests_json=json.dumps([{"indicator": "sma", "start": "   ", "end": "2024-01-05"}]))
