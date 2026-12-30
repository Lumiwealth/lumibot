import json
import math
from datetime import datetime, timezone
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lumibot.components.agents.builtins import (
    _bind_get_indicator,
    _bind_get_indicators,
    _bind_historical_prices,
)
from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.schemas import AgentRunResult, AgentTraceEvent
from lumibot.entities import Asset, Bars
from lumibot.indicators.indicators import Indicators


class _Vars:
    def __init__(self):
        self._data = {}

    def get(self, key, default=None):
        return self._data.get(key, default)

    def set(self, key, value):
        self._data[key] = value


class _DummyStrategy:
    def __init__(self, *, is_backtesting=True, now=None, bars_df=None):
        self.name = "DummySpeedupStrategy"
        self.is_backtesting = is_backtesting
        self.vars = _Vars()
        self.parameters = {}
        self.market = "NYSE"
        self.benchmark_asset = None
        self.quote_asset = Asset("USD", asset_type=Asset.AssetType.FOREX)
        self._now = now or datetime(2026, 6, 15, 14, 30, tzinfo=timezone.utc)
        self._bars_df = bars_df
        self.history_calls = 0
        self.broker = SimpleNamespace(data_source=None, market="NYSE")
        self.indicators = Indicators(self)

    def get_datetime(self):
        return self._now

    def get_cash(self):
        return 10_000.0

    def get_portfolio_value(self):
        return 10_000.0

    def get_positions(self):
        return []

    def get_orders(self):
        return []

    def log_message(self, *args, **kwargs):
        pass

    def get_historical_prices(self, asset, length=10, timestep="day", quote=None, exchange=None, include_after_hours=True):
        self.history_calls += 1
        if self._bars_df is None:
            ds = getattr(self.broker, "data_source", None)
            if ds is not None and getattr(ds, "_data_store", None):
                data_obj = self.indicators._find_in_store(ds, asset, timestep, quote=quote, exchange=exchange)
                if data_obj is not None and hasattr(data_obj, "df") and data_obj.df is not None and not data_obj.df.empty:
                    if hasattr(data_obj, "get_bars"):
                        sliced = data_obj.get_bars(self._now, length=length, timestep=timestep)
                    else:
                        sliced = data_obj.df.loc[data_obj.df.index <= pd.Timestamp(self._now)]
                        if length and len(sliced) > length:
                            sliced = sliced.iloc[-length:]
                    if sliced is not None and not sliced.empty:
                        return Bars(sliced.copy(), source="test", asset=asset, raw=sliced.copy(), quote=quote)
            return None
        df = self._bars_df
        visible = df.loc[df.index <= pd.Timestamp(self._now)]
        if length and len(visible) > length:
            visible = visible.iloc[-length:]
        return Bars(visible.copy(), source="test", asset=asset, raw=visible.copy())


def _sample_ohlcv(periods=60, start="2026-04-01 14:30:00+00:00", freq="1D", seed=7):
    rng = np.random.default_rng(seed)
    idx = pd.date_range(start=start, periods=periods, freq=freq, tz="UTC")
    closes = 100.0 + np.cumsum(rng.normal(0.1, 1.2, size=periods))
    opens = np.concatenate([[closes[0]], closes[:-1]])
    highs = np.maximum(opens, closes) + np.abs(rng.normal(0.5, 0.3, size=periods))
    lows = np.minimum(opens, closes) - np.abs(rng.normal(0.5, 0.3, size=periods))
    volumes = rng.integers(100_000, 500_000, size=periods)
    return pd.DataFrame(
        {"open": opens, "high": highs, "low": lows, "close": closes, "volume": volumes},
        index=idx,
    )


class _RecordingRuntime:
    agent_tool_contract = "test-v1"

    def __init__(self, events_by_call):
        self._events_by_call = list(events_by_call)
        self.requests = []

    def run(self, request):
        self.requests.append(request)
        idx = min(len(self.requests) - 1, len(self._events_by_call) - 1)
        events = list(self._events_by_call[idx])
        return AgentRunResult(summary="RESULT: ok", model=request.model, events=events)


def test_sticky_skills_keep_run1_unchanged_and_pin_loaded_skills_and_resources_on_run2(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)

    run1_events = [
        AgentTraceEvent(
            kind="tool_call",
            tool_name="load_skill",
            call_id="c1",
            payload={"name": "stock-trading"},
        ),
        AgentTraceEvent(
            kind="tool_result",
            tool_name="load_skill",
            call_id="c1",
            payload={"skill_name": "stock-trading", "instructions": "# Stock Trading"},
        ),
        AgentTraceEvent(
            kind="tool_call",
            tool_name="load_skill_resource",
            call_id="c2",
            payload={"skill_name": "indicators-and-signals", "file_path": "references/standard-indicators.md"},
        ),
        AgentTraceEvent(
            kind="tool_result",
            tool_name="load_skill_resource",
            call_id="c2",
            payload={"content": "# Standard Indicators"},
        ),
        # Failed load and path traversal attempt must NEVER be pinned
        AgentTraceEvent(
            kind="tool_call",
            tool_name="load_skill",
            call_id="c3",
            payload={"name": "options-trading"},
        ),
        AgentTraceEvent(
            kind="tool_result",
            tool_name="load_skill",
            call_id="c3",
            payload={"tool_error": True, "error": "boom"},
        ),
        AgentTraceEvent(
            kind="tool_call",
            tool_name="load_skill_resource",
            call_id="c4",
            payload={"skill_name": "stock-trading", "file_path": "../../secret.txt"},
        ),
        AgentTraceEvent(
            kind="tool_result",
            tool_name="load_skill_resource",
            call_id="c4",
            payload={"content": "should never pin"},
        ),
    ]
    rt = _RecordingRuntime([run1_events, [], []])
    handle = mgr.create(
        name="researcher",
        system_prompt="Research equities.",
        allow_trading=False,
        _runtime=rt,
    )

    # Run 1: byte-identical Turn-1 prompt without PRELOADED SKILLS
    handle.run(task_prompt="Bar 1")
    req1 = rt.requests[0]
    assert "PRELOADED SKILLS" not in req1.system_prompt

    # Advance clock -> Run 2 pins loaded stock-trading + indicators-and-signals reference
    strat._now = datetime(2026, 6, 15, 15, 30, tzinfo=timezone.utc)
    handle.run(task_prompt="Bar 2")
    req2 = rt.requests[1]
    assert "PRELOADED SKILLS" in req2.system_prompt
    assert "stock-trading" in req2.system_prompt
    assert "references/standard-indicators.md" in req2.system_prompt
    assert "# Stock Trading" in req2.system_prompt
    assert "options-trading" not in req2.system_prompt.split("PRELOADED SKILLS", 1)[1]
    assert "secret.txt" not in req2.system_prompt

    # Advance clock -> Run 3 stabilizes with IDENTICAL static prompt & provider prompt cache key!
    strat._now = datetime(2026, 6, 15, 16, 30, tzinfo=timezone.utc)
    handle.run(task_prompt="Bar 3")
    req3 = rt.requests[2]
    assert req3.system_prompt == req2.system_prompt
    assert req3.provider_prompt_cache_key == req2.provider_prompt_cache_key
    assert req2.provider_prompt_cache_key != req1.provider_prompt_cache_key


def test_sticky_skills_opt_out_and_explicit_preload_skills(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)

    rt_off = _RecordingRuntime([
        [
            AgentTraceEvent(kind="tool_call", tool_name="load_skill", call_id="c1", payload={"name": "stock-trading"}),
            AgentTraceEvent(kind="tool_result", tool_name="load_skill", call_id="c1", payload={"ok": True}),
        ],
        [],
    ])
    h_off = mgr.create(name="no_sticky", system_prompt="Prompt", sticky_skills=False, _runtime=rt_off)
    h_off.run(task_prompt="Bar 1")
    strat._now = datetime(2026, 6, 15, 15, 30, tzinfo=timezone.utc)
    h_off.run(task_prompt="Bar 2")
    assert "PRELOADED SKILLS" not in rt_off.requests[1].system_prompt

    # Explicit preload_skills pins immediately on Run 1
    rt_pre = _RecordingRuntime([[]])
    h_pre = mgr.create(
        name="preloaded",
        system_prompt="Prompt",
        preload_skills=("stock-trading", "indicators-and-signals"),
        _runtime=rt_pre,
    )
    h_pre.run(task_prompt="Bar 1")
    assert "PRELOADED SKILLS" in rt_pre.requests[0].system_prompt
    assert "# Stock Trading" in rt_pre.requests[0].system_prompt
    assert "# Indicators and Signals" in rt_pre.requests[0].system_prompt

    # Unknown skill raises immediately at create()
    with pytest.raises(ValueError, match="Unknown preload_skills"):
        mgr.create(name="bad_preload", system_prompt="Prompt", preload_skills=("does-not-exist",))


def test_include_tool_groups_allowlist_scopes_tools_and_conflicts_with_exclude(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)

    handle = mgr.create(
        name="focused_researcher",
        system_prompt="Analyze QQQ indicators.",
        allow_trading=False,
        include_tool_groups=("indicators", "duckdb"),
    )
    names = {t.name for t in handle._ensure_bound_tools()}
    assert "market_historical_prices" in names
    assert "get_indicators" in names
    assert "duckdb_query" in names
    assert "options_get_expirations" not in names
    assert "orders_submit_multileg" not in names
    assert "get_filings" not in names
    assert "get_fred_series" not in names
    assert "prediction_search_markets" not in names
    assert "alpaca_news" not in names
    assert "remember" not in names
    assert bool(handle.exclude_tool_groups)

    with pytest.raises(ValueError, match="either include_tool_groups or exclude_tool_groups"):
        mgr.create(
            name="conflict",
            system_prompt="Conflict",
            include_tool_groups=("indicators",),
            exclude_tool_groups=("options",),
        )

    with pytest.raises(ValueError, match="Unknown include_tool_groups"):
        mgr.create(name="unknown_inc", system_prompt="Bad", include_tool_groups=("bogus_group",))

    # Explicitly preloaded built-in skills (e.g. futures/forex/crypto safeguards) must stay in both
    # the prompt and runtime skill catalog even when include_tool_groups narrows tool groups
    for safeguard_skill in ("futures-trading", "forex-trading", "spot-crypto-trading", "crypto-futures-trading"):
        rt_safe = _RecordingRuntime([[]])
        h_safe = mgr.create(
            name=f"safe_{safeguard_skill.replace('-', '_')}",
            system_prompt="Trade carefully.",
            include_tool_groups=("indicators",),
            preload_skills=(safeguard_skill,),
            _runtime=rt_safe,
        )
        assert safeguard_skill in (h_safe._builtin_skill_names() or ())
        h_safe.run(task_prompt="Check bar")
        assert f"### Skill: {safeguard_skill}" in rt_safe.requests[0].system_prompt


def test_historical_prices_bar_cache_reuses_fetch_for_table_name_and_resets_next_bar():
    df = _sample_ohlcv(periods=30, start="2026-05-01 14:30:00+00:00", freq="1D")
    strat = _DummyStrategy(
        is_backtesting=True,
        now=datetime(2026, 5, 25, 14, 30, tzinfo=timezone.utc),
        bars_df=df,
    )
    mgr = AgentManager(strat)
    tool = _bind_historical_prices(strat, mgr).function

    res1 = tool(symbol="QQQ", length=10, timestep="day", table_name="qqq_bar1")
    assert res1["row_count"] == 10
    assert strat.history_calls == 1

    # Same timestamp, different table_name -> 0 extra history fetches, still registers DuckDB table!
    res2 = tool(symbol="QQQ", length=10, timestep="day", table_name="qqq_bar1_copy")
    assert res2["table_name"] == "qqq_bar1_copy"
    assert res2["row_count"] == 10
    assert strat.history_calls == 1

    # Same timestamp, raw bars (no table_name) -> 0 extra history fetches!
    res3 = tool(symbol="QQQ", length=10, timestep="day")
    assert len(res3["bars_by_symbol"]["QQQ"]) == 10
    assert strat.history_calls == 1

    # Next bar timestamp -> cache resets and fetches freshly!
    strat._now = datetime(2026, 5, 26, 14, 30, tzinfo=timezone.utc)
    res4 = tool(symbol="QQQ", length=10, timestep="day", table_name="qqq_bar2")
    assert res4["row_count"] == 10
    assert strat.history_calls == 2

    # Live mode never uses bar fetch cache
    live_strat = _DummyStrategy(
        is_backtesting=False,
        now=datetime(2026, 5, 25, 14, 30, tzinfo=timezone.utc),
        bars_df=df,
    )
    live_mgr = AgentManager(live_strat)
    live_tool = _bind_historical_prices(live_strat, live_mgr).function
    live_tool(symbol="QQQ", length=10, timestep="day", table_name="live_a")
    live_tool(symbol="QQQ", length=10, timestep="day", table_name="live_b")
    assert live_strat.history_calls == 2


def test_indicator_tail_is_causal_and_supports_multidim_stoch_in_single_call():
    df = _sample_ohlcv(periods=50, start="2026-04-01 14:30:00+00:00", freq="1D")
    now = df.index[35].to_pydatetime()
    strat = _DummyStrategy(is_backtesting=True, now=now, bars_df=df)

    # Single indicator with tail=4 on multi-column STOCH(14,3,3)
    single = _bind_get_indicator(strat, None).function
    res_default = single(symbol="QQQ", indicator="stoch", timestep="day", parameters_json='{"k": 14, "d": 3, "smooth_k": 3}')
    assert res_default["ok"] is True
    assert "tail" not in res_default

    res_tail = single(symbol="QQQ", indicator="stoch", timestep="day", parameters_json='{"k": 14, "d": 3, "smooth_k": 3}', tail=4)
    assert res_tail["ok"] is True
    assert len(res_tail["tail"]) == 4
    # Chronological and no bar after now
    timestamps = [pd.Timestamp(row["datetime"]) for row in res_tail["tail"]]
    assert timestamps == sorted(timestamps)
    assert timestamps[-1] <= pd.Timestamp(now)
    # Latest tail entry matches scalar/row value
    assert res_tail["tail"][-1]["value"] == res_tail["value"]
    assert isinstance(res_tail["tail"][-1]["value"], dict)

    # Anti-lookahead proof: mutating future bars after `now` must NOT change tail!
    df_mutated = df.copy()
    df_mutated.iloc[36:, df_mutated.columns.get_loc("close")] = 9999.0
    df_mutated.iloc[36:, df_mutated.columns.get_loc("high")] = 10000.0
    strat_future = _DummyStrategy(is_backtesting=True, now=now, bars_df=df_mutated)
    res_tail_future = _bind_get_indicator(strat_future, None).function(
        symbol="QQQ", indicator="stoch", timestep="day", parameters_json='{"k": 14, "d": 3, "smooth_k": 3}', tail=4
    )
    assert res_tail_future["tail"] == res_tail["tail"]

    # Batch get_indicators with tail per item
    batch = _bind_get_indicators(strat, None).function
    batch_res = batch(
        symbol="QQQ",
        timestep="day",
        requests_json=json.dumps([
            {"indicator": "stoch", "parameters": {"k": 14, "d": 3, "smooth_k": 3}, "tail": 3},
            {"indicator": "rsi", "parameters": {"length": 14}, "tail": 2},
        ]),
    )
    assert batch_res["ok"] is True
    assert batch_res["complete"] is True
    assert len(batch_res["results"][0]["tail"]) == 3
    assert len(batch_res["results"][1]["tail"]) == 2

    # Invalid tail rejected cleanly
    for bad_tail in (0, -2, 51, True):
        err = single(symbol="QQQ", indicator="rsi", timestep="day", tail=bad_tail)
        assert err.get("ok") is False or err.get("tool_error") is True
        with pytest.raises(ValueError, match="tail must be an integer between 1 and 50"):
            batch(symbol="QQQ", timestep="day", requests_json=json.dumps([{"indicator": "rsi", "tail": bad_tail}]))

    # Windowed causal tail (start + end + tail)
    win_start = df.index[10].isoformat()
    win_end = df.index[30].isoformat()
    res_win = single(symbol="QQQ", indicator="rsi", timestep="day", parameters_json='{"length": 5}', start=win_start, end=win_end, tail=3)
    assert res_win["ok"] is True
    assert len(res_win["tail"]) == 3
    assert pd.Timestamp(res_win["tail"][-1]["datetime"]) <= pd.Timestamp(win_end)


def test_sticky_skills_replay_cache_hit_and_char_budget_cap(tmp_path, monkeypatch):
    from lumibot.components.agents.skills import render_preloaded_skills_section

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)

    run1_events = [
        AgentTraceEvent(kind="tool_call", tool_name="load_skill", call_id="c1", payload={"name": "stock-trading"}),
        AgentTraceEvent(kind="tool_result", tool_name="load_skill", call_id="c1", payload={"ok": True}),
    ]
    rt1 = _RecordingRuntime([run1_events])
    h1 = mgr.create(name="agent_a", system_prompt="Prompt", _runtime=rt1)
    h1.run(task_prompt="Bar 1")
    assert len(rt1.requests) == 1

    # Fresh strategy, manager & handle on same timestamp hits replay cache AND propagates sticky skills for Bar 2!
    strat2 = _DummyStrategy(is_backtesting=True)
    mgr2 = AgentManager(strat2)
    rt2 = _RecordingRuntime([[]])
    h2 = mgr2.create(name="agent_a", system_prompt="Prompt", _runtime=rt2)
    r1_cached = h2.run(task_prompt="Bar 1")
    assert r1_cached.cache_hit is True
    assert len(rt2.requests) == 0

    strat2._now = datetime(2026, 6, 15, 15, 30, tzinfo=timezone.utc)
    h2.run(task_prompt="Bar 2")
    assert len(rt2.requests) == 1
    assert "PRELOADED SKILLS" in rt2.requests[0].system_prompt
    assert "# Stock Trading" in rt2.requests[0].system_prompt

    # Verify char budget cap never truncates a pinned skill (skips skills that do not fit completely)
    assert (
        render_preloaded_skills_section(
            skill_names=("stock-trading", "indicators-and-signals"),
            max_chars=500,
        )
        == ""
    )
    from lumibot.components.agents.skills import load_skill_body

    ind_body = load_skill_body("indicators-and-signals") or ""
    stk_body = load_skill_body("stock-trading") or ""
    smaller_name, smaller_body = (
        ("indicators-and-signals", ind_body)
        if len(ind_body) <= len(stk_body)
        else ("stock-trading", stk_body)
    )
    larger_name = "stock-trading" if smaller_name == "indicators-and-signals" else "indicators-and-signals"
    one_skill_rendered = render_preloaded_skills_section(skill_names=(smaller_name,))
    one_skill_budget = len(one_skill_rendered) + 10
    capped = render_preloaded_skills_section(
        skill_names=("stock-trading", "indicators-and-signals"),
        max_chars=one_skill_budget,
    )
    assert "PRELOADED SKILLS" in capped
    assert len(capped) <= one_skill_budget
    assert f"`{smaller_name}`" in capped
    assert f"`{larger_name}`" not in capped
    assert "[truncated]" not in capped
    # Budget smaller than the rendered section (including header) must skip the optional skill cleanly
    assert render_preloaded_skills_section(skill_names=(smaller_name,), max_chars=len(one_skill_rendered) - 1) == ""


def test_sticky_skills_reject_unconfirmed_calls_and_symlink_skill_md(tmp_path, monkeypatch):
    from lumibot.components.agents.skills import load_skill_body

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path))
    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)

    # Unconfirmed load_skill (no matching tool_result) OR unrelated tool sharing call_id must NOT be pinned
    unconfirmed = [
        AgentTraceEvent(kind="tool_call", tool_name="load_skill", call_id="c_unconfirmed", payload={"skill_name": "stock-trading"}),
        AgentTraceEvent(kind="tool_call", tool_name="load_skill", call_id="c_shared", payload={"skill_name": "indicators-and-signals"}),
        AgentTraceEvent(kind="tool_result", tool_name="market_quote", call_id="c_shared", payload={"ok": True}),
    ]
    rt = _RecordingRuntime([unconfirmed, []])
    h = mgr.create(name="unconfirmed_agent", system_prompt="Prompt", _runtime=rt)
    h.run(task_prompt="Bar 1")
    strat._now = datetime(2026, 6, 15, 15, 30, tzinfo=timezone.utc)
    h.run(task_prompt="Bar 2")
    assert "PRELOADED SKILLS" not in rt.requests[1].system_prompt

    # Symlinked SKILL.md pointing outside skill_dir must be rejected
    outside = tmp_path / "outside_secret.md"
    outside.write_text("# TOP SECRET", encoding="utf-8")
    evil_dir = tmp_path / "evil-skill"
    evil_dir.mkdir()
    (evil_dir / "SKILL.md").symlink_to(outside)
    assert load_skill_body("evil-skill", skill_dirs=(evil_dir,), include_builtin=False) is None


def test_sma_scalar_then_tail_cache_isolation_and_causal_parameter_guards():
    df = _sample_ohlcv(periods=40, start="2026-04-01 14:30:00+00:00", freq="1D")
    now = df.index[30].to_pydatetime()
    strat = _DummyStrategy(is_backtesting=True, now=now, bars_df=df)
    asset = Asset("QQQ", asset_type=Asset.AssetType.STOCK)

    # Calling scalar calculate("sma") before calculate_tail("sma", tail=4) must still return all 4 rows
    scalar_val = strat.indicators.calculate(asset, "sma", timestep="day", parameters={"length": 5})
    assert scalar_val is not None
    tail_rows = strat.indicators.calculate_tail(asset, "sma", tail=4, timestep="day", parameters={"length": 5})
    assert len(tail_rows) == 4
    assert tail_rows[-1]["value"] == pytest.approx(float(scalar_val))

    # Reject non-causal fill_method (bfill/backfill), negative drift, and virgin_cpr=True
    with pytest.raises(ValueError, match="backward fill_method"):
        strat.indicators.calculate_tail(asset, "rsi", tail=3, timestep="day", parameters={"length": 5, "fill_method": "bfill"})
    with pytest.raises(ValueError, match="backward fill_method"):
        strat.indicators.calculate(asset, "rsi", timestep="day", parameters={"length": 5, "fill_method": "backfill"})
    with pytest.raises(ValueError, match="drift"):
        strat.indicators.calculate_tail(asset, "roc", tail=3, timestep="day", parameters={"length": 5, "drift": -1})
    with pytest.raises(ValueError, match="virgin_cpr"):
        strat.indicators.calculate_tail(asset, "cpr", tail=3, timestep="day", parameters={"virgin_cpr": True})

    # Strict prefix causality: changing ONLY the final visible candle must NEVER alter earlier tail entries
    # even for whole-window/non-prefix-stable indicators like supertrend, tos_stdevall, or increasing!
    df_altered_last = df.copy()
    df_altered_last.iloc[30, df_altered_last.columns.get_loc("close")] = 999.0
    df_altered_last.iloc[30, df_altered_last.columns.get_loc("high")] = 1005.0
    strat_alt = _DummyStrategy(is_backtesting=True, now=now, bars_df=df_altered_last)
    for ind_name, ind_params in (
        ("supertrend", {"length": 7, "multiplier": 3.0}),
        ("tos_stdevall", {}),
        ("increasing", {"strict": True, "length": 3, "drift": 3}),
    ):
        t_orig = _bind_get_indicator(strat, None).function(
            symbol="QQQ", indicator=ind_name, timestep="day", parameters_json=json.dumps(ind_params), tail=4
        )["tail"]
        t_alt = _bind_get_indicator(strat_alt, None).function(
            symbol="QQQ", indicator=ind_name, timestep="day", parameters_json=json.dumps(ind_params), tail=4
        )["tail"]
        assert len(t_orig) == 4 and len(t_alt) == 4
        assert t_orig[:-1] == t_alt[:-1], f"Earlier tail rows for {ind_name} leaked final candle!"

    # Distinct futures expirations (Sep vs Dec MES) must NEVER collide in indicator/store caches
    from datetime import date
    from lumibot.entities import Data

    sep_mes = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18), multiplier=5)
    dec_mes = Asset("MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 18), multiplier=5)
    idx_mes = pd.date_range("2026-06-01 14:00:00+00:00", periods=10, freq="1D", tz="UTC")
    df_sep = pd.DataFrame({"open": 5800.0, "high": 5801.0, "low": 5799.0, "close": 5800.5, "volume": 100}, index=idx_mes)
    df_dec = pd.DataFrame({"open": 5850.0, "high": 5851.0, "low": 5849.0, "close": 5850.5, "volume": 100}, index=idx_mes)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    data_sep = Data(sep_mes, df_sep, timestep="day", quote=usd)
    data_dec = Data(dec_mes, df_dec, timestep="day", quote=usd)
    data_sep.repair_times_and_fill(idx_mes)
    data_dec.repair_times_and_fill(idx_mes)
    mes_ds = SimpleNamespace(_data_store={(sep_mes, usd): data_sep, (dec_mes, usd): data_dec})
    mes_strat = _DummyStrategy(is_backtesting=True, now=idx_mes[-1].to_pydatetime())
    mes_strat.broker = SimpleNamespace(data_source=mes_ds, market="CME")
    assert mes_strat.indicators.calculate(sep_mes, "sma", timestep="day", parameters={"length": 3}) == pytest.approx(5800.5)
    assert mes_strat.indicators.calculate(dec_mes, "sma", timestep="day", parameters={"length": 3}) == pytest.approx(5850.5)
    assert mes_strat.indicators.calculate_tail(dec_mes, "sma", tail=3, timestep="day", parameters={"length": 3})[-1]["value"] == pytest.approx(5850.5)
    assert mes_strat.indicators.calculate_tail(sep_mes, "sma", tail=3, timestep="day", parameters={"length": 3})[-1]["value"] == pytest.approx(5800.5)

    # Per-asset invalidate(asset) must evict both scalar and series cache entries for that asset only
    other_asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    strat.indicators.calculate(other_asset, "rsi", timestep="day", parameters={"length": 5})
    assert strat.indicators.cache_size >= 2
    strat.indicators.invalidate(asset)
    assert all(k[0][0] != "QQQ" for k in strat.indicators._cache)
    assert any(k[0][0] == "SPY" for k in strat.indicators._cache)


def test_backtest_bar_caches_never_cache_timeouts_or_incomplete_results():
    df = _sample_ohlcv(periods=6, start="2026-05-01 14:30:00+00:00", freq="1D")
    now = df.index[-1].to_pydatetime()
    strat = _DummyStrategy(is_backtesting=True, now=now, bars_df=df)
    mgr = AgentManager(strat)

    # 1. Incomplete history (requested 10, only 6 available) must NOT be cached in builtins or manager bar cache
    cached_tool = mgr._with_tool_result_cache(_bind_historical_prices(strat, mgr)).function
    r1 = cached_tool(symbol="QQQ", length=10, timestep="day")
    r2 = cached_tool(symbol="QQQ", length=10, timestep="day")
    assert r1["symbols_incomplete"] == ["QQQ"]
    assert r2["symbols_incomplete"] == ["QQQ"]
    assert strat.history_calls == 2

    # 2. Transient timeout exception followed by recovery must NOT serve cached empty response
    calls = {"n": 0}
    orig_get = strat.get_historical_prices

    def flaky_get(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise TimeoutError("simulated timeout")
        return orig_get(*args, **kwargs)

    strat.get_historical_prices = flaky_get
    r_timeout = cached_tool(symbol="QQQ", length=5, timestep="day")
    assert r_timeout["symbols_missing"] == ["QQQ"]
    r_recovered = cached_tool(symbol="QQQ", length=5, timestep="day")
    assert len(r_recovered["bars_by_symbol"]["QQQ"]) == 5
    assert calls["n"] == 2

    # 3. Failed batch quotes (available=False inside quotes[]) and empty indicators marked complete=True must NOT be cached
    from lumibot.components.agents.schemas import BoundTool

    q_calls = {"n": 0}

    def flaky_quotes(symbols):
        q_calls["n"] += 1
        if q_calls["n"] == 1:
            return {"ok": True, "quotes": [{"symbol": "QQQ", "available": False, "error": "timeout"}]}
        return {"ok": True, "quotes": [{"symbol": "QQQ", "available": True, "price": 500.0}]}

    wrapped_quotes = mgr._with_tool_result_cache(
        BoundTool(name="market_quotes", description="quotes", function=flaky_quotes, source="builtin")
    ).function
    assert wrapped_quotes(symbols=["QQQ"])["quotes"][0]["available"] is False
    assert wrapped_quotes(symbols=["QQQ"])["quotes"][0]["available"] is True
    assert q_calls["n"] == 2

    ind_calls = {"n": 0}

    def flaky_indicators(symbol):
        ind_calls["n"] += 1
        if ind_calls["n"] == 1:
            return {"ok": True, "complete": True, "results": [{"id": "0", "ok": True, "indicator": "rsi", "value": None}]}
        return {"ok": True, "complete": True, "results": [{"id": "0", "ok": True, "indicator": "rsi", "value": 55.2}]}

    wrapped_inds = mgr._with_tool_result_cache(
        BoundTool(name="get_indicators", description="inds", function=flaky_indicators, source="builtin")
    ).function
    assert wrapped_inds(symbol="QQQ")["results"][0]["value"] is None
    assert wrapped_inds(symbol="QQQ")["results"][0]["value"] == pytest.approx(55.2)
    assert ind_calls["n"] == 2

    # 4. All-null multi-column indicator dicts (e.g. BBands/MACD during timeout/warmup) must NOT be cached
    bb_calls = {"n": 0}

    def flaky_bbands(symbol):
        bb_calls["n"] += 1
        if bb_calls["n"] == 1:
            return {"ok": True, "indicator": "bbands", "value": {"BBL_20_2.0": None, "BBM_20_2.0": None, "BBU_20_2.0": None}}
        return {"ok": True, "indicator": "bbands", "value": {"BBL_20_2.0": 490.0, "BBM_20_2.0": 500.0, "BBU_20_2.0": 510.0}}

    wrapped_bb = mgr._with_tool_result_cache(
        BoundTool(name="get_indicator", description="ind", function=flaky_bbands, source="builtin")
    ).function
    assert wrapped_bb(symbol="QQQ")["value"]["BBM_20_2.0"] is None
    assert wrapped_bb(symbol="QQQ")["value"]["BBM_20_2.0"] == pytest.approx(500.0)
    assert bb_calls["n"] == 2

    macd_batch_calls = {"n": 0}

    def flaky_macd_batch(symbol):
        macd_batch_calls["n"] += 1
        if macd_batch_calls["n"] == 1:
            return {
                "ok": True,
                "complete": True,
                "results": [{"id": "0", "ok": True, "indicator": "macd", "value": {"MACD_12_26_9": None, "MACDs_12_26_9": None}}],
            }
        return {
            "ok": True,
            "complete": True,
            "results": [{"id": "0", "ok": True, "indicator": "macd", "value": {"MACD_12_26_9": 1.5, "MACDs_12_26_9": 1.1}}],
        }

    wrapped_macd = mgr._with_tool_result_cache(
        BoundTool(name="get_indicators", description="inds", function=flaky_macd_batch, source="builtin")
    ).function
    assert wrapped_macd(symbol="SPY")["results"][0]["value"]["MACD_12_26_9"] is None
    assert wrapped_macd(symbol="SPY")["results"][0]["value"]["MACD_12_26_9"] == pytest.approx(1.5)
    assert macd_batch_calls["n"] == 2


def test_historical_prices_bar_cache_handles_lockless_manager_and_never_caches_errors(monkeypatch):
    from lumibot.tools.ibkr_history_health import IncompleteResearchHistoryError

    df = _sample_ohlcv(periods=20, start="2026-05-01 14:30:00+00:00", freq="1D")
    strat = _DummyStrategy(
        is_backtesting=True,
        now=datetime(2026, 5, 18, 14, 30, tzinfo=timezone.utc),
        bars_df=df,
    )
    # Minimal lockless manager double
    lockless_mgr = SimpleNamespace(
        duckdb=AgentManager(strat).duckdb,
        _bar_history_fetch_cache_ts=None,
        _bar_history_fetch_cache={},
    )
    tool = _bind_historical_prices(strat, lockless_mgr).function
    res1 = tool(symbol="QQQ", length=5, timestep="day", table_name="t1")
    res2 = tool(symbol="QQQ", length=5, timestep="day", table_name="t2")
    assert res1["row_count"] == 5 and res2["row_count"] == 5
    assert strat.history_calls == 1

    # Errored history fetches must NEVER be cached
    strat2 = _DummyStrategy(
        is_backtesting=True,
        now=datetime(2026, 5, 18, 14, 30, tzinfo=timezone.utc),
        bars_df=df,
    )
    mgr2 = AgentManager(strat2)
    monkeypatch.setattr(
        "lumibot.components.agents.builtins.record_required_history",
        lambda **kwargs: (_ for _ in ()).throw(IncompleteResearchHistoryError("gap")),
    )
    tool2 = _bind_historical_prices(strat2, mgr2).function
    r_err1 = tool2(symbol="QQQ", length=5, timestep="day")
    r_err2 = tool2(symbol="QQQ", length=5, timestep="day")
    assert r_err1["symbols_data_errors"]["QQQ"] == "gap"
    assert r_err2["symbols_data_errors"]["QQQ"] == "gap"
    assert strat2.history_calls == 2


def test_whole_series_supertrend_bbands_kama_never_leak_future_zero_range_bars():
    """Forming/future zero-range bars must not perturb scalar Supertrend/BBands/KAMA via non_zero_range."""
    from lumibot.entities import Data

    idx = pd.date_range("2025-01-01 00:00:00+00:00", periods=50, freq="1D")
    df_open_range = pd.DataFrame(
        {
            "open": [1.05] * 49 + [1.06],
            "high": [1.06] * 49 + [1.07],
            "low": [1.05] * 49 + [1.06],
            "close": [1.05] * 49 + [1.06],
            "volume": [1000.0] * 50,
        },
        index=idx,
    )
    df_zero_range_forming = df_open_range.copy()
    df_zero_range_forming.iloc[-1, df_zero_range_forming.columns.get_loc("high")] = 1.06

    asset = Asset("TEST", asset_type=Asset.AssetType.STOCK)
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    now = (idx[48] + pd.Timedelta(hours=12)).to_pydatetime()  # bar 49 is future/forming; Data exposes bars 0..48

    def _run_scalar_and_tools(frame):
        data_obj = Data(asset, frame, timestep="day", quote=usd)
        data_obj.repair_times_and_fill(idx)
        ds = SimpleNamespace(_data_store={(asset, usd): data_obj})
        strat = _DummyStrategy(is_backtesting=True, now=now)
        strat.broker = SimpleNamespace(data_source=ds, market="NYSE")
        mgr = AgentManager(strat)
        scalar = strat.indicators.supertrend(asset, timestep="day", length=7, multiplier=0.5)
        tail = strat.indicators.calculate_tail(asset, "supertrend", tail=3, timestep="day", parameters={"length": 7, "multiplier": 0.5})
        single = _bind_get_indicator(strat, mgr).function(
            symbol="TEST", indicator="supertrend", timestep="day", parameters_json=json.dumps({"length": 7, "multiplier": 0.5})
        )
        batch = _bind_get_indicators(strat, mgr).function(
            symbol="TEST",
            timestep="day",
            requests_json=json.dumps([{"id": "st", "indicator": "supertrend", "parameters": {"length": 7, "multiplier": 0.5}}]),
        )
        return (
            float(scalar["SUPERTd_7_0.5"]),
            float(tail[-1]["value"]["SUPERTd_7_0.5"]),
            float(single["value"]["SUPERTd_7_0.5"]),
            float(batch["results"][0]["value"]["SUPERTd_7_0.5"]),
        )

    prefix_data = Data(asset, df_open_range.iloc[:49].copy(), timestep="day", quote=usd)
    prefix_data.repair_times_and_fill(idx[:49])
    prefix_strat = _DummyStrategy(is_backtesting=True, now=idx[48].to_pydatetime())
    prefix_strat.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(asset, usd): prefix_data}), market="NYSE")
    expected_dir = float(prefix_strat.indicators.supertrend(asset, timestep="day", length=7, multiplier=0.5)["SUPERTd_7_0.5"])

    assert expected_dir == -1.0
    assert _run_scalar_and_tools(df_open_range) == (-1.0, -1.0, -1.0, -1.0)
    assert _run_scalar_and_tools(df_zero_range_forming) == (-1.0, -1.0, -1.0, -1.0)

    # Also test intraday forming bar (minute bars where bar 49 opens at now -> _get_bars_row_bounds excludes forming bar 49)
    idx_min = pd.date_range("2025-01-02 14:30:00+00:00", periods=50, freq="1min")
    df_min_open = df_open_range.copy()
    df_min_open.index = idx_min
    df_min_zero = df_zero_range_forming.copy()
    df_min_zero.index = idx_min
    for frame_min in (df_min_open, df_min_zero):
        d_min = Data(asset, frame_min, timestep="minute", quote=usd)
        d_min.repair_times_and_fill(idx_min)
        s_min = _DummyStrategy(is_backtesting=True, now=idx_min[49].to_pydatetime())
        s_min.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(asset, usd): d_min}), market="NYSE")
        assert float(s_min.indicators.supertrend(asset, timestep="minute", length=7, multiplier=0.5)["SUPERTd_7_0.5"]) == -1.0

    # Also verify BBands and KAMA do not leak future flat closes into bar 48
    rng = np.random.default_rng(7)
    base_c = 100.0 + np.cumsum(rng.normal(0, 1.0, 60))
    idx60 = pd.date_range("2025-01-01 00:00:00+00:00", periods=60, freq="1D")
    df_varied = pd.DataFrame(
        {"open": base_c - 0.5, "high": base_c + 1.0, "low": base_c - 1.0, "close": base_c, "volume": [1000.0] * 60},
        index=idx60,
    )
    df_flat_future = df_varied.copy()
    df_flat_future.loc[idx60[50:], "close"] = 1e7
    df_flat_future.loc[idx60[50:], "high"] = 1e7
    df_flat_future.loc[idx60[50:], "low"] = 1e7
    df_flat_future.loc[idx60[50:], "open"] = 1e7

    def _run_bb_kama(frame):
        d = Data(asset, frame, timestep="day", quote=usd)
        d.repair_times_and_fill(idx60)
        s = _DummyStrategy(is_backtesting=True, now=idx60[48].to_pydatetime())
        s.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(asset, usd): d}), market="NYSE")
        bb = s.indicators.bbands(asset, timestep="day", length=5, std=2.0)
        km = s.indicators.kama(asset, timestep="day", length=10)
        return dict(bb.as_dict()), float(km)

    assert _run_bb_kama(df_varied) == _run_bb_kama(df_flat_future)

    # KAMA length=5 with 20 completed bars (< default slow=30) must return missing (None/NaN) regardless of forming bar
    def _is_missing_scalar(v) -> bool:
        if v is None:
            return True
        try:
            return math.isnan(float(v))
        except (TypeError, ValueError):
            return False

    idx40 = pd.date_range("2025-01-01 00:00:00+00:00", periods=40, freq="1D")
    closes_k = [1.0 + 0.001 * i for i in range(40)]
    df_k1 = pd.DataFrame(
        {"open": closes_k, "high": [c + 0.01 for c in closes_k], "low": [c - 0.01 for c in closes_k], "close": closes_k, "volume": [1000.0] * 40},
        index=idx40,
    )
    df_k2 = df_k1.copy()
    df_k2.iloc[20, df_k2.columns.get_loc("close")] = df_k2.iloc[19, df_k2.columns.get_loc("close")]
    for frame_k in (df_k1, df_k2):
        dk = Data(asset, frame_k, timestep="day", quote=usd)
        dk.repair_times_and_fill(idx40)
        sk = _DummyStrategy(is_backtesting=True, now=idx40[19].to_pydatetime())
        sk.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(asset, usd): dk}), market="NYSE")
        assert _is_missing_scalar(sk.indicators.kama(asset, timestep="day", length=5))
        tail_k = sk.indicators.calculate_tail(asset, "kama", tail=2, timestep="day", parameters={"length": 5})
        assert _is_missing_scalar(tail_k[-1]["value"])

    # BBands with fillna=0 must never enter whole-series path or leak forming close
    df_bb1 = df_varied.copy()
    df_bb2 = df_varied.copy()
    df_bb2.loc[idx60[50:], "close"] = 1e7
    def _run_bb_fillna_zero(frame):
        d = Data(asset, frame, timestep="day", quote=usd)
        d.repair_times_and_fill(idx60)
        s = _DummyStrategy(is_backtesting=True, now=idx60[48].to_pydatetime())
        s.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(asset, usd): d}), market="NYSE")
        return dict(s.indicators.bbands(asset, timestep="day", length=5, std=2.0, fillna=0).as_dict())

    assert _run_bb_fillna_zero(df_bb1) == _run_bb_fillna_zero(df_bb2)


def test_indicator_cache_and_store_isolate_asset_identities_and_quote_currencies():
    """Cache keys and store lookups must isolate auto_expiry, futures option underliers, outcomes, EVM tokens, and quotes."""
    from datetime import date
    from lumibot.entities import Data

    idx = pd.date_range("2026-01-01 00:00:00+00:00", periods=10, freq="1D")
    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    eur = Asset("EUR", asset_type=Asset.AssetType.FOREX)

    def _const_df(val: float) -> pd.DataFrame:
        return pd.DataFrame({"open": val, "high": val + 1.0, "low": val - 1.0, "close": val, "volume": 100.0}, index=idx)

    # 1. Front-month vs next-quarter futures
    front_mes = Asset("MES", asset_type=Asset.AssetType.FUTURE, auto_expiry=Asset.AutoExpiry.FRONT_MONTH)
    nextq_mes = Asset("MES", asset_type=Asset.AssetType.FUTURE, auto_expiry=Asset.AutoExpiry.NEXT_QUARTER)
    # 2. Futures options with different underliers
    opt_jun = Asset(
        "ES", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 6, 19), strike=6000.0, right="CALL",
        underlying_asset=Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 6, 19)),
    )
    opt_sep = Asset(
        "ES", asset_type=Asset.AssetType.OPTION, expiration=date(2026, 6, 19), strike=6000.0, right="CALL",
        underlying_asset=Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 9, 18)),
    )
    # 3. Prediction outcomes
    pred_yes = Asset("KXFED-26", asset_type=Asset.AssetType.STOCK, outcome="yes")
    pred_no = Asset("KXFED-26", asset_type=Asset.AssetType.STOCK, outcome="no")
    # 4. Same-symbol blockchain tokens on different chains
    usdc_eth = Asset(
        "USDC", asset_type=Asset.AssetType.CRYPTO, chain_id=1,
        token_address="0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", decimals=6,
    )
    usdc_pol = Asset(
        "USDC", asset_type=Asset.AssetType.CRYPTO, chain_id=137,
        token_address="0x3c499c542cef5e3811e1192ce70d8cc03d5c3359", decimals=6,
    )
    # 5. Same base forex asset with different quote currencies (GBP/USD vs GBP/EUR)
    gbp = Asset("GBP", asset_type=Asset.AssetType.FOREX)

    pairs = [
        (front_mes, usd, 5800.0),
        (nextq_mes, usd, 5860.0),
        (opt_jun, usd, 42.0),
        (opt_sep, usd, 75.0),
        (pred_yes, usd, 0.65),
        (pred_no, usd, 0.35),
        (usdc_eth, usd, 1.001),
        (usdc_pol, usd, 0.998),
        (gbp, usd, 1.25),
        (gbp, eur, 1.125),
    ]

    store = {}
    for asset_obj, quote_obj, price in pairs:
        d = Data(asset_obj, _const_df(price), timestep="day", quote=quote_obj)
        d.repair_times_and_fill(idx)
        store[(asset_obj, quote_obj)] = d

    class _MockStoreDS:
        def __init__(self, data_store):
            self._data_store = data_store

        def find_asset_in_data_store(self, asset, quote=None, timestep=None):
            if (asset, quote) in self._data_store:
                return (asset, quote)
            for k in self._data_store:
                if k[0] == asset and (quote is None or k[1] == quote):
                    return k
            return None

    # Test forward and reverse lookup order for both scalar calculate() and calculate_tail()
    for ordered_pairs in (pairs, list(reversed(pairs))):
        strat = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
        strat.broker = SimpleNamespace(data_source=_MockStoreDS(store), market="24/7")
        for asset_obj, quote_obj, expected_price in ordered_pairs:
            got_scalar = strat.indicators.calculate(
                asset_obj, "sma", timestep="day", parameters={"length": 3}, quote=quote_obj
            )
            got_tail = strat.indicators.calculate_tail(
                asset_obj, "sma", tail=3, timestep="day", parameters={"length": 3}, quote=quote_obj
            )
            assert got_scalar == pytest.approx(expected_price)
            assert got_tail[-1]["value"] == pytest.approx(expected_price)

    # Also verify a legacy find_asset_in_data_store ignoring quote still falls back to matching quote in store
    class _QuoteIgnoringDS:
        def __init__(self, data_store):
            self._data_store = data_store

        def find_asset_in_data_store(self, asset):
            # Always returns GBP/USD even when GBP/EUR is requested
            return (gbp, usd) if asset == gbp else None

    strat_legacy = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    strat_legacy.broker = SimpleNamespace(data_source=_QuoteIgnoringDS(store), market="24/7")
    assert strat_legacy.indicators.calculate(gbp, "sma", timestep="day", parameters={"length": 3}, quote=eur) == pytest.approx(1.125)
    assert strat_legacy.indicators.calculate(gbp, "sma", timestep="day", parameters={"length": 3}, quote=usd) == pytest.approx(1.25)

    # Real PandasData: missing GBP/EUR must return None (NEVER substitute GBP/USD labeled EUR!)
    from lumibot.data_sources.pandas_data import PandasData

    gbp_usd_only_data = Data(gbp, _const_df(1.25), timestep="day", quote=usd)
    gbp_usd_only_data.repair_times_and_fill(idx)
    pd_ds = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(gbp, usd): gbp_usd_only_data},
    )
    pd_ds._datetime = idx[-1].to_pydatetime()
    assert pd_ds.find_asset_in_data_store(gbp, quote=usd, timestep="day") == (gbp, usd)
    assert pd_ds.find_asset_in_data_store(gbp, quote=eur, timestep="day") is None
    assert pd_ds.get_historical_prices(gbp, length=3, timestep="day", quote=eur) is None

    # Also test 3-tuple (asset, quote, timestep) store key directly
    pd_ds._data_store = {(gbp, usd, "day"): gbp_usd_only_data}
    pd_ds._find_asset_in_data_store_cache.clear()
    assert pd_ds.find_asset_in_data_store(gbp, quote=usd, timestep="day") == (gbp, usd, "day")
    assert pd_ds.find_asset_in_data_store(gbp, quote=eur, timestep="day") is None
    assert pd_ds.get_historical_prices(gbp, length=3, timestep="day", quote=eur) is None

    strat_missing_eur = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    strat_missing_eur.broker = SimpleNamespace(data_source=pd_ds, market="24/7")
    strat_missing_eur.get_historical_prices = lambda a, length=10, timestep="day", quote=None, **kw: pd_ds.get_historical_prices(
        a, length=length, timestep=timestep, quote=quote
    )
    assert strat_missing_eur.indicators.calculate(gbp, "sma", timestep="day", parameters={"length": 3}, quote=usd) == pytest.approx(1.25)
    assert strat_missing_eur.indicators.calculate(gbp, "sma", timestep="day", parameters={"length": 3}, quote=eur) is None

    # BTC/USD 3-tuple stored with forex USD must match crypto USD quote (as built by asset_resolution.py)
    # while still rejecting genuinely different currencies (EUR / USDT)
    btc = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usd_crypto = Asset("USD", asset_type=Asset.AssetType.CRYPTO)
    usdt_crypto = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    btc_data = Data(btc, _const_df(95000.0), timestep="minute", quote=usd)
    btc_data.repair_times_and_fill(idx)
    pd_btc = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
    )
    pd_btc._data_store = {(btc, usd, "minute"): btc_data}
    pd_btc._datetime = idx[-1].to_pydatetime()
    assert pd_btc.find_asset_in_data_store(btc, quote=usd_crypto, timestep="minute") == (btc, usd, "minute")
    assert pd_btc.find_asset_in_data_store(btc, quote=eur, timestep="minute") is None
    assert pd_btc.find_asset_in_data_store(btc, quote=usdt_crypto, timestep="minute") is None
    strat_btc = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    strat_btc.broker = SimpleNamespace(data_source=pd_btc, market="24/7")
    strat_btc.get_historical_prices = lambda a, length=10, timestep="minute", quote=None, **kw: pd_btc.get_historical_prices(
        a, length=length, timestep=timestep, quote=quote
    )
    assert strat_btc.indicators.calculate(btc, "sma", timestep="minute", parameters={"length": 3}, quote=usd_crypto) == pytest.approx(95000.0)
    assert strat_btc.indicators.calculate(btc, "sma", timestep="minute", parameters={"length": 3}, quote=eur) is None

    # Reverse USD equivalence: crypto USD stored, forex USD requested (both 3-tuple and 2-tuple)
    btc_data_crypto_usd = Data(btc, _const_df(96000.0), timestep="minute", quote=usd_crypto)
    btc_data_crypto_usd.repair_times_and_fill(idx)
    pd_btc_rev = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={},
    )
    pd_btc_rev._data_store = {(btc, usd_crypto, "minute"): btc_data_crypto_usd}
    pd_btc_rev._datetime = idx[-1].to_pydatetime()
    assert pd_btc_rev.find_asset_in_data_store(btc, quote=usd, timestep="minute") == (btc, usd_crypto, "minute")
    assert pd_btc_rev.find_asset_in_data_store(btc, quote=eur, timestep="minute") is None
    pd_btc_rev._data_store = {(btc, usd_crypto): btc_data_crypto_usd}
    pd_btc_rev._find_asset_in_data_store_cache.clear()
    assert pd_btc_rev.find_asset_in_data_store(btc, quote=usd, timestep="minute") == (btc, usd_crypto)

    # KAMA after 80 completed bars must never leak forming bar close and must match independent
    # prefix reference across pandas-ta-classic>=0.6.52 (including 0.9.0+).
    import pandas_ta_classic as pta

    idx85 = pd.date_range("2025-01-01 00:00:00+00:00", periods=85, freq="1D")
    closes85 = [100.0 + 0.2 * i for i in range(85)]
    df_kd1 = pd.DataFrame(
        {"open": closes85, "high": [c + 1.0 for c in closes85], "low": [c - 1.0 for c in closes85], "close": closes85, "volume": [1000.0] * 85},
        index=idx85,
    )
    df_kd2 = df_kd1.copy()
    df_kd2.iloc[80, df_kd2.columns.get_loc("close")] = df_kd2.iloc[79, df_kd2.columns.get_loc("close")]
    a_kd = Asset("KAMA", asset_type=Asset.AssetType.STOCK)

    # 1. Verified-finite parity & causality check across all supported pandas-ta-classic versions
    ref_finite_series = pta.kama(df_kd1.iloc[:80]["close"], length=5, fast=2, slow=30)
    ref_finite = float(ref_finite_series.iloc[-1])
    assert math.isfinite(ref_finite)
    vals_finite = []
    for f_kd in (df_kd1, df_kd2):
        d_kd = Data(a_kd, f_kd, timestep="day", quote=usd)
        d_kd.repair_times_and_fill(idx85)
        s_kd = _DummyStrategy(is_backtesting=True, now=idx85[79].to_pydatetime())
        s_kd.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(a_kd, usd): d_kd}), market="NYSE")
        vals_finite.append(float(s_kd.indicators.kama(a_kd, timestep="day", length=5, fast=2, slow=30)))
    assert vals_finite[0] == pytest.approx(ref_finite)
    assert vals_finite[1] == pytest.approx(ref_finite)

    # 2. Edge-parameter check (fast=1, drift=2.0): match independent prefix reference (finite on 0.6.52, missing on 0.9.0)
    ref_edge_series = pta.kama(df_kd1.iloc[:80]["close"], length=5, fast=1, drift=2.0)
    ref_edge_raw = ref_edge_series.iloc[-1] if ref_edge_series is not None and len(ref_edge_series) else None
    ref_edge_missing = ref_edge_raw is None or (isinstance(ref_edge_raw, float) and math.isnan(ref_edge_raw)) or pd.isna(ref_edge_raw)
    for f_kd in (df_kd1, df_kd2):
        d_kd = Data(a_kd, f_kd, timestep="day", quote=usd)
        d_kd.repair_times_and_fill(idx85)
        s_kd = _DummyStrategy(is_backtesting=True, now=idx85[79].to_pydatetime())
        s_kd.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(a_kd, usd): d_kd}), market="NYSE")
        got = s_kd.indicators.kama(a_kd, timestep="day", length=5, fast=1, drift=2.0)
        if ref_edge_missing:
            assert got is None or (isinstance(got, float) and math.isnan(got))
        else:
            assert float(got) == pytest.approx(float(ref_edge_raw))

    # IBKR native cadence (5minute vs 1minute) and exchange (ARCA vs NYSE vs AUTO) isolation regardless of insertion order
    idx_m = pd.date_range("2026-01-02 14:30:00+00:00", periods=10, freq="1min")
    a_ib = Asset("AAPL", asset_type=Asset.AssetType.STOCK)

    def _ib_data(val: float, qty: int) -> Data:
        df_i = pd.DataFrame({"open": val, "high": val + 0.5, "low": val - 0.5, "close": val, "volume": 100.0}, index=idx_m)
        d_i = Data(a_ib, df_i, timestep="minute", quote=usd)
        d_i._native_timestep_quantity = qty
        d_i._native_timestep_unit = "minute"
        d_i.repair_times_and_fill(idx_m)
        return d_i

    d_5m = _ib_data(184.0, 5)
    d_1m_auto = _ib_data(188.0, 1)
    d_1m_arca = _ib_data(201.0, 1)
    d_1m_nyse = _ib_data(202.0, 1)
    for ordered_entries in (
        [
            ((a_ib, usd, "5minute", "AUTO"), d_5m),
            ((a_ib, usd, "minute", "ARCA"), d_1m_arca),
            ((a_ib, usd, "minute", "NYSE"), d_1m_nyse),
            ((a_ib, usd, "minute", "AUTO"), d_1m_auto),
        ],
        [
            ((a_ib, usd, "minute", "NYSE"), d_1m_nyse),
            ((a_ib, usd, "minute", "AUTO"), d_1m_auto),
            ((a_ib, usd, "5minute", "AUTO"), d_5m),
            ((a_ib, usd, "minute", "ARCA"), d_1m_arca),
        ],
    ):
        ib_ds = SimpleNamespace(_data_store=dict(ordered_entries))
        s_ib = _DummyStrategy(is_backtesting=True, now=idx_m[-1].to_pydatetime())
        s_ib.broker = SimpleNamespace(data_source=ib_ds, market="NYSE")
        assert s_ib.indicators.calculate(a_ib, "sma", timestep="minute", parameters={"length": 3}) == pytest.approx(188.0)
        assert s_ib.indicators.calculate(a_ib, "sma", timestep="5minute", parameters={"length": 3}) == pytest.approx(184.0)
        assert s_ib.indicators.calculate(a_ib, "sma", timestep="minute", parameters={"length": 3}, exchange="ARCA") == pytest.approx(201.0)
        assert s_ib.indicators.calculate(a_ib, "sma", timestep="minute", parameters={"length": 3}, exchange="NYSE") == pytest.approx(202.0)

    # Sparse native 5-minute bars must hide unfinished 09:30 candle at 09:32 (no future-price leakage)
    sparse_idx = pd.DatetimeIndex(
        [
            pd.Timestamp("2026-01-05 09:00:00-05:00"),
            pd.Timestamp("2026-01-05 09:15:00-05:00"),
            pd.Timestamp("2026-01-05 09:30:00-05:00"),
        ]
    )
    now_932 = pd.Timestamp("2026-01-05 09:32:00-05:00").to_pydatetime()
    a_sp = Asset("SP5M", asset_type=Asset.AssetType.STOCK)
    for unfinished_close in (105.0, 143.0):
        df_sp = pd.DataFrame(
            {
                "open": [100.0, 105.0, 105.0],
                "high": [101.0, 106.0, unfinished_close],
                "low": [99.0, 104.0, 104.0],
                "close": [100.0, 105.0, unfinished_close],
                "volume": [100.0, 100.0, 100.0],
            },
            index=sparse_idx,
        )
        d_sp = Data(a_sp, df_sp, timestep="minute", quote=usd)
        d_sp._native_timestep_quantity = 5
        d_sp._native_timestep_unit = "minute"
        d_sp.repair_times_and_fill(sparse_idx)
        s_sp = _DummyStrategy(is_backtesting=True, now=now_932)
        s_sp.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(a_sp, usd, "5minute", "AUTO"): d_sp}), market="NYSE")
        mgr_sp = AgentManager(s_sp)
        assert s_sp.indicators.calculate(a_sp, "sma", timestep="5minute", parameters={"length": 2}) == pytest.approx(102.5)
        res_single = _bind_get_indicator(s_sp, mgr_sp).function(
            symbol="SP5M", indicator="sma", timestep="5minute", parameters_json='{"length": 2}'
        )
        res_batch = _bind_get_indicators(s_sp, mgr_sp).function(
            symbol="SP5M", timestep="5minute", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 2}}]'
        )
        assert res_single["value"] == pytest.approx(102.5)
        assert res_batch["results"][0]["value"] == pytest.approx(102.5)

    # Explicit native 5-minute cadence must take precedence over inferred spacing from future timestamps
    now_935 = pd.Timestamp("2026-01-05 09:35:00-05:00").to_pydatetime()
    idx_dense_future = pd.DatetimeIndex(
        [
            pd.Timestamp("2026-01-05 09:00:00-05:00"),
            pd.Timestamp("2026-01-05 09:15:00-05:00"),
            pd.Timestamp("2026-01-05 09:30:00-05:00"),
            pd.Timestamp("2026-01-05 09:45:00-05:00"),
            pd.Timestamp("2026-01-05 09:50:00-05:00"),
            pd.Timestamp("2026-01-05 09:55:00-05:00"),
            pd.Timestamp("2026-01-05 10:00:00-05:00"),
        ]
    )
    idx_sparse_future = pd.DatetimeIndex(
        [
            pd.Timestamp("2026-01-05 09:00:00-05:00"),
            pd.Timestamp("2026-01-05 09:15:00-05:00"),
            pd.Timestamp("2026-01-05 09:30:00-05:00"),
            pd.Timestamp("2026-01-05 09:45:00-05:00"),
            pd.Timestamp("2026-01-05 10:00:00-05:00"),
            pd.Timestamp("2026-01-05 10:15:00-05:00"),
            pd.Timestamp("2026-01-05 10:30:00-05:00"),
        ]
    )
    for future_idx in (idx_dense_future, idx_sparse_future):
        closes_f = [100.0, 105.0, 143.0, 150.0, 155.0, 160.0, 165.0]
        df_f = pd.DataFrame(
            {"open": closes_f, "high": closes_f, "low": closes_f, "close": closes_f, "volume": [100.0] * 7},
            index=future_idx,
        )
        d_f = Data(a_sp, df_f, timestep="minute", quote=usd)
        d_f._native_timestep_quantity = 5
        d_f._native_timestep_unit = "minute"
        d_f.repair_times_and_fill(future_idx)
        s_f = _DummyStrategy(is_backtesting=True, now=now_935)
        s_f.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(a_sp, usd, "5minute", "AUTO"): d_f}), market="NYSE")
        mgr_f = AgentManager(s_f)
        # 09:30 5-minute bar closed at 09:35, so SMA(2) over [09:15=105, 09:30=143] == 124.0 regardless of future gaps
        assert s_f.indicators.calculate(a_sp, "sma", timestep="5minute", parameters={"length": 2}) == pytest.approx(124.0)
        assert s_f.indicators.calculate_tail(a_sp, "sma", tail=1, timestep="5minute", parameters={"length": 2})[-1]["value"] == pytest.approx(124.0)
        assert _bind_get_indicator(s_f, mgr_f).function(
            symbol="SP5M", indicator="sma", timestep="5minute", parameters_json='{"length": 2}'
        )["value"] == pytest.approx(124.0)
        assert _bind_get_indicators(s_f, mgr_f).function(
            symbol="SP5M", timestep="5minute", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 2}}]'
        )["results"][0]["value"] == pytest.approx(124.0)

    # NYSE half-hour opening hourly candle (09:30-10:00 ET) must be treated as completed at 10:00 ET
    idx_hr = pd.DatetimeIndex(
        [
            pd.Timestamp("2026-01-02 15:00:00-05:00"),
            pd.Timestamp("2026-01-05 09:30:00-05:00"),
            pd.Timestamp("2026-01-05 10:00:00-05:00"),
            pd.Timestamp("2026-01-05 11:00:00-05:00"),
        ]
    )
    a_hr = Asset("NYHR", asset_type=Asset.AssetType.STOCK)
    df_hr = pd.DataFrame(
        {
            "open": [100.0, 105.0, 143.0, 150.0],
            "high": [100.0, 143.0, 150.0, 155.0],
            "low": [100.0, 105.0, 143.0, 150.0],
            "close": [105.0, 143.0, 150.0, 155.0],
            "volume": [100.0] * 4,
        },
        index=idx_hr,
    )
    d_hr = Data(a_hr, df_hr, timestep="hour", quote=usd)
    d_hr.repair_times_and_fill(idx_hr)
    now_1000 = pd.Timestamp("2026-01-05 10:00:00-05:00").to_pydatetime()
    s_hr = _DummyStrategy(is_backtesting=True, now=now_1000)
    s_hr.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store={(a_hr, usd): d_hr}), market="NYSE")
    mgr_hr = AgentManager(s_hr)
    assert s_hr.indicators.calculate(a_hr, "sma", timestep="hour", parameters={"length": 2}) == pytest.approx(124.0)
    assert s_hr.indicators.calculate_tail(a_hr, "sma", tail=1, timestep="hour", parameters={"length": 2})[-1]["value"] == pytest.approx(124.0)
    assert _bind_get_indicator(s_hr, mgr_hr).function(
        symbol="NYHR", indicator="sma", timestep="hour", parameters_json='{"length": 2}'
    )["value"] == pytest.approx(124.0)
    assert _bind_get_indicators(s_hr, mgr_hr).function(
        symbol="NYHR", timestep="hour", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 2}}]'
    )["results"][0]["value"] == pytest.approx(124.0)

    # IBKR native hour / 2hour stored under Data.timestep="minute" must flow through Data.get_bars() for exact parity
    idx_ib_hr = pd.date_range("2026-01-05 09:00:00-05:00", periods=8, freq="1h")
    c_ib_hr = [100.0, 102.0, 104.0, 106.0, 108.0, 110.0, 112.0, 114.0]
    df_ib_hr = pd.DataFrame(
        {"open": c_ib_hr, "high": c_ib_hr, "low": c_ib_hr, "close": c_ib_hr, "volume": [100.0] * 8},
        index=idx_ib_hr,
    )
    a_ib_hr = Asset("IBHR", asset_type=Asset.AssetType.STOCK)
    for ts_label, native_q in (("hour", 1), ("2hour", 2)):
        d_ib_hr = Data(a_ib_hr, df_ib_hr, timestep="minute", quote=usd)
        d_ib_hr._native_timestep_quantity = native_q
        d_ib_hr._native_timestep_unit = "hour"
        d_ib_hr.repair_times_and_fill(idx_ib_hr)
        now_ib_hr = idx_ib_hr[6].to_pydatetime()
        expected_bars_df = d_ib_hr.get_bars(now_ib_hr, length=10, timestep=ts_label)
        expected_sma = float(expected_bars_df["close"].iloc[-2:].mean())
        s_ib_hr = _DummyStrategy(is_backtesting=True, now=now_ib_hr)
        s_ib_hr.broker = SimpleNamespace(
            data_source=SimpleNamespace(_data_store={(a_ib_hr, usd, ts_label, "AUTO"): d_ib_hr}),
            market="NYSE",
        )
        s_ib_hr.get_historical_prices = lambda a, length=10, timestep=ts_label, _d=d_ib_hr, _n=now_ib_hr, **kw: Bars(
            _d.get_bars(_n, length=length, timestep=timestep), "IBKR", a, quote=usd
        )
        assert s_ib_hr.indicators.calculate(a_ib_hr, "sma", timestep=ts_label, parameters={"length": 2}) == pytest.approx(expected_sma)

    # Recursive EMA(20) and finite SMA(25) tails must recover full available history after a short SMA(25) fetch
    idx120 = pd.date_range("2025-01-01 00:00:00+00:00", periods=120, freq="1D")
    closes120 = [160.0] * 95 + [90.0] * 24 + [96.0]
    df_full120 = pd.DataFrame(
        {"open": closes120, "high": [c + 1.0 for c in closes120], "low": [c - 1.0 for c in closes120], "close": closes120, "volume": [1000.0] * 120},
        index=idx120,
    )
    a_ema_rec = Asset("EMAR", asset_type=Asset.AssetType.STOCK)

    def _make_lazy_pandas_strategy():
        ds_lazy = PandasData(
            datetime_start=idx120[0].to_pydatetime(),
            datetime_end=idx120[-1].to_pydatetime(),
            pandas_data={},
        )
        ds_lazy._datetime = idx120[-1].to_pydatetime()
        s_lazy = _DummyStrategy(is_backtesting=True, now=idx120[-1].to_pydatetime())
        s_lazy.broker = SimpleNamespace(data_source=ds_lazy, market="NYSE")

        def lazy_history(asset, length=10, timestep="day", quote=None, **kw):
            slice_df = df_full120.iloc[-int(length) :].copy()
            d_loaded = Data(a_ema_rec, slice_df, timestep="day", quote=usd)
            d_loaded.repair_times_and_fill(slice_df.index)
            ds_lazy._data_store[(a_ema_rec, usd)] = d_loaded
            ds_lazy._find_asset_in_data_store_cache.clear()
            return Bars(slice_df, "PANDAS", a_ema_rec, quote=usd)

        s_lazy.get_historical_prices = lazy_history
        return s_lazy

    # Cold EMA(20) vs SMA(25) followed by EMA(20) in one agent batch must produce identical EMA(20)
    s_cold = _make_lazy_pandas_strategy()
    res_cold = _bind_get_indicators(s_cold, AgentManager(s_cold)).function(
        symbol="EMAR",
        timestep="day",
        requests_json=json.dumps([{"id": "e", "indicator": "ema", "parameters": {"length": 20}}]),
    )
    s_warm = _make_lazy_pandas_strategy()
    res_warm = _bind_get_indicators(s_warm, AgentManager(s_warm)).function(
        symbol="EMAR",
        timestep="day",
        requests_json=json.dumps(
            [
                {"id": "s", "indicator": "sma", "parameters": {"length": 25}},
                {"id": "e", "indicator": "ema", "parameters": {"length": 20}},
                {"id": "et", "indicator": "ema", "parameters": {"length": 20}, "tail": 3},
                {"id": "st", "indicator": "sma", "parameters": {"length": 25}, "tail": 10},
            ]
        ),
    )
    cold_ema = res_cold["results"][0]["value"]
    warm_ema = res_warm["results"][1]["value"]
    warm_ema_tail = res_warm["results"][2]["tail"]
    warm_sma_tail = res_warm["results"][3]["tail"]
    assert warm_ema == pytest.approx(cold_ema, rel=1e-9)
    assert cold_ema > 96.0  # bearish vs close=96 (must NOT flip bullish from truncated 25-bar history)
    assert warm_ema_tail[-1]["value"] == pytest.approx(cold_ema, rel=1e-9)
    assert len(warm_sma_tail) == 10
    assert all(pt["value"] is not None for pt in warm_sma_tail)

    # Transient timeout/empty prefetch must NOT return truncated 25-bar EMA or poison agent bar cache
    s_retry = _make_lazy_pandas_strategy()
    orig_lazy_hist = s_retry.get_historical_prices
    fail_mode = {"mode": "timeout"}

    def flaky_history(asset, length=10, timestep="day", quote=None, **kw):
        if int(length) > 25:
            if fail_mode["mode"] == "timeout":
                raise TimeoutError("transient full-history timeout")
            if fail_mode["mode"] == "empty":
                return None
        return orig_lazy_hist(asset, length=length, timestep=timestep, quote=quote, **kw)

    s_retry.get_historical_prices = flaky_history
    mgr_retry = AgentManager(s_retry)
    cached_single = mgr_retry._with_tool_result_cache(_bind_get_indicator(s_retry, mgr_retry)).function
    cached_batch = mgr_retry._with_tool_result_cache(_bind_get_indicators(s_retry, mgr_retry)).function

    assert s_retry.indicators.calculate(a_ema_rec, "sma", timestep="day", parameters={"length": 25}) is not None
    # On timeout or empty prefetch, scalar/batch/tail MUST return None/[] (never truncated 90.57) and NOT cache
    for mode in ("timeout", "empty"):
        fail_mode["mode"] = mode
        r_s = cached_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')
        r_t = cached_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}', tail=3)
        r_b = cached_batch(symbol="EMAR", timestep="day", requests_json='[{"id": "e", "indicator": "ema", "parameters": {"length": 20}}]')
        assert r_s["value"] is None
        assert r_t["tail"] == []
        assert r_b["results"][0]["value"] is None

    # Same-bar retry after recovery MUST succeed and return full cold_ema (~96.31)
    fail_mode["mode"] = "ok"
    assert cached_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')["value"] == pytest.approx(cold_ema, rel=1e-9)
    assert cached_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}', tail=3)["tail"][-1]["value"] == pytest.approx(cold_ema, rel=1e-9)
    assert cached_batch(symbol="EMAR", timestep="day", requests_json='[{"id": "e", "indicator": "ema", "parameters": {"length": 20}}]')["results"][0]["value"] == pytest.approx(cold_ema, rel=1e-9)

    # Replacing full history with a rolling 25-bar frame must trigger full-history recovery
    rolling_df = df_full120.iloc[-25:].copy()
    d_rolling = Data(a_ema_rec, rolling_df, timestep="day", quote=usd)
    d_rolling.repair_times_and_fill(rolling_df.index)
    s_retry.broker.data_source._data_store[(a_ema_rec, usd)] = d_rolling
    s_retry.broker.data_source._find_asset_in_data_store_cache.clear()
    s_retry.indicators._bar_slice_cache_now = None
    assert s_retry.indicators.calculate(a_ema_rec, "ema", timestep="day", parameters={"length": 20}) == pytest.approx(cold_ema, rel=1e-9)

    # Lazy history advancing to next bar T2 must refresh instead of reusing stale T1 frame
    idx121 = pd.date_range("2025-01-01 00:00:00+00:00", periods=121, freq="1D")
    closes121 = closes120 + [102.0]
    df_full121 = pd.DataFrame(
        {"open": closes121, "high": [c + 1.0 for c in closes121], "low": [c - 1.0 for c in closes121], "close": closes121, "volume": [1000.0] * 121},
        index=idx121,
    )
    ds_step = PandasData(datetime_start=idx121[0].to_pydatetime(), datetime_end=idx121[-1].to_pydatetime(), pandas_data={})
    s_step = _DummyStrategy(is_backtesting=True, now=idx121[119].to_pydatetime())
    s_step.broker = SimpleNamespace(data_source=ds_step, market="NYSE")

    def step_history(asset, length=10, timestep="day", quote=None, **kw):
        now_t = pd.Timestamp(s_step.get_datetime())
        avail = df_full121.loc[df_full121.index <= now_t].iloc[-int(length) :].copy()
        d_cur = Data(a_ema_rec, avail, timestep="day", quote=usd)
        d_cur.repair_times_and_fill(avail.index)
        ds_step._data_store[(a_ema_rec, usd)] = d_cur
        ds_step._find_asset_in_data_store_cache.clear()
        ds_step._datetime = s_step.get_datetime()
        return Bars(avail, "PANDAS", a_ema_rec, quote=usd)

    s_step.get_historical_prices = step_history
    ema_t1 = s_step.indicators.calculate(a_ema_rec, "ema", timestep="day", parameters={"length": 20})
    assert ema_t1 == pytest.approx(cold_ema, rel=1e-9)
    # Advance strategy clock to T2 (bar 120, close=102.0): must refresh instead of returning stale ema_t1
    s_step._now = idx121[120].to_pydatetime()
    ema_t2 = s_step.indicators.calculate(a_ema_rec, "ema", timestep="day", parameters={"length": 20})
    assert ema_t2 > ema_t1 + 0.3

    # Round 17 Regression 1: market_historical_prices(25) followed by empty EMA prefetch must
    # return None/[] across scalar, batch, and tail (never cache truncated 90.57) and recover cleanly.
    s_mhp = _make_lazy_pandas_strategy()
    orig_mhp_hist = s_mhp.get_historical_prices
    mhp_fail = {"empty": False}

    def mhp_flaky_history(asset, length=10, timestep="day", quote=None, **kw):
        if mhp_fail["empty"] and int(length) > 25:
            return None
        return orig_mhp_hist(asset, length=length, timestep=timestep, quote=quote, **kw)

    s_mhp.get_historical_prices = mhp_flaky_history
    mgr_mhp = AgentManager(s_mhp)
    hist_tool = _bind_historical_prices(s_mhp, mgr_mhp).function
    mhp_single = mgr_mhp._with_tool_result_cache(_bind_get_indicator(s_mhp, mgr_mhp)).function
    mhp_batch = mgr_mhp._with_tool_result_cache(_bind_get_indicators(s_mhp, mgr_mhp)).function

    hist_res = hist_tool(symbol="EMAR", length=25, timestep="day")
    assert len(hist_res["bars_by_symbol"]["EMAR"]) == 25
    mhp_fail["empty"] = True
    assert mhp_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')["value"] is None
    assert mhp_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}', tail=3)["tail"] == []
    assert mhp_batch(
        symbol="EMAR",
        timestep="day",
        requests_json='[{"id": "e", "indicator": "ema", "parameters": {"length": 20}}, {"id": "et", "indicator": "ema", "parameters": {"length": 20}, "tail": 3}]',
    )["results"][0]["value"] is None
    mhp_fail["empty"] = False
    assert mhp_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')["value"] == pytest.approx(cold_ema, rel=1e-9)
    assert mhp_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}', tail=3)["tail"][-1]["value"] == pytest.approx(cold_ema, rel=1e-9)
    assert mhp_batch(
        symbol="EMAR",
        timestep="day",
        requests_json='[{"id": "e", "indicator": "ema", "parameters": {"length": 20}}]',
    )["results"][0]["value"] == pytest.approx(cold_ema, rel=1e-9)

    # Round 17 Regression 2: First empty T2 prefetch must NOT clear refresh tracking; subsequent T2
    # batch and tail calls must stay None/[] during outage and recover to fresh T2 EMA afterward.
    ds_t2 = PandasData(datetime_start=idx121[0].to_pydatetime(), datetime_end=idx121[-1].to_pydatetime(), pandas_data={})
    s_t2 = _DummyStrategy(is_backtesting=True, now=idx121[119].to_pydatetime())
    s_t2.broker = SimpleNamespace(data_source=ds_t2, market="NYSE")
    t2_outage = {"empty": False}

    def t2_history(asset, length=10, timestep="day", quote=None, **kw):
        if t2_outage["empty"]:
            return None
        now_t = pd.Timestamp(s_t2.get_datetime())
        avail = df_full121.loc[df_full121.index <= now_t].iloc[-int(length) :].copy()
        d_cur = Data(a_ema_rec, avail, timestep="day", quote=usd)
        d_cur.repair_times_and_fill(avail.index)
        ds_t2._data_store[(a_ema_rec, usd)] = d_cur
        ds_t2._find_asset_in_data_store_cache.clear()
        ds_t2._datetime = s_t2.get_datetime()
        return Bars(avail, "PANDAS", a_ema_rec, quote=usd)

    s_t2.get_historical_prices = t2_history
    mgr_t2 = AgentManager(s_t2)
    t2_single = mgr_t2._with_tool_result_cache(_bind_get_indicator(s_t2, mgr_t2)).function
    t2_batch = mgr_t2._with_tool_result_cache(_bind_get_indicators(s_t2, mgr_t2)).function

    assert t2_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')["value"] == pytest.approx(cold_ema, rel=1e-9)
    # Advance to T2 during empty outage
    s_t2._now = idx121[120].to_pydatetime()
    t2_outage["empty"] = True
    assert t2_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')["value"] is None
    assert t2_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}', tail=3)["tail"] == []
    res_t2_out = t2_batch(
        symbol="EMAR",
        timestep="day",
        requests_json='[{"id": "e", "indicator": "ema", "parameters": {"length": 20}}, {"id": "et", "indicator": "ema", "parameters": {"length": 20}, "tail": 3}]',
    )
    assert res_t2_out["results"][0]["value"] is None
    assert res_t2_out["results"][1]["tail"] == []
    # Recover at T2: scalar, batch, and tail must all return fresh ema_t2 (not stale T1 cold_ema)
    t2_outage["empty"] = False
    assert t2_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}')["value"] == pytest.approx(ema_t2, rel=1e-9)
    assert t2_single(symbol="EMAR", indicator="ema", timestep="day", parameters_json='{"length": 20}', tail=3)["tail"][-1]["value"] == pytest.approx(ema_t2, rel=1e-9)
    res_t2_ok = t2_batch(
        symbol="EMAR",
        timestep="day",
        requests_json='[{"id": "e", "indicator": "ema", "parameters": {"length": 20}}, {"id": "et", "indicator": "ema", "parameters": {"length": 20}, "tail": 3}]',
    )
    assert res_t2_ok["results"][0]["value"] == pytest.approx(ema_t2, rel=1e-9)
    assert res_t2_ok["results"][1]["tail"][-1]["value"] == pytest.approx(ema_t2, rel=1e-9)

    # Round 17 Regression 3: Freshness tracking must be quote-independent (T1 quote=None vs T2
    # auto-resolved quote=USD must refresh healthy T2 SMA to fresh T2 value, not stale T1 90.24).
    ds_q = PandasData(datetime_start=idx121[0].to_pydatetime(), datetime_end=idx121[-1].to_pydatetime(), pandas_data={})
    s_q = _DummyStrategy(is_backtesting=True, now=idx121[119].to_pydatetime())
    s_q.broker = SimpleNamespace(data_source=ds_q, market="NYSE")

    def q_history(asset, length=10, timestep="day", quote=None, **kw):
        now_t = pd.Timestamp(s_q.get_datetime())
        avail = df_full121.loc[df_full121.index <= now_t].iloc[-int(length) :].copy()
        d_cur = Data(a_ema_rec, avail, timestep="day", quote=usd)
        d_cur.repair_times_and_fill(avail.index)
        ds_q._data_store[(a_ema_rec, usd)] = d_cur
        ds_q._find_asset_in_data_store_cache.clear()
        ds_q._datetime = s_q.get_datetime()
        return Bars(avail, "PANDAS", a_ema_rec, quote=usd)

    s_q.get_historical_prices = q_history
    mgr_q = AgentManager(s_q)
    q_single = mgr_q._with_tool_result_cache(_bind_get_indicator(s_q, mgr_q)).function
    sma_t1 = s_q.indicators.calculate(a_ema_rec, "sma", timestep="day", parameters={"length": 25})
    assert sma_t1 == pytest.approx(float(np.mean(closes120[-25:])), rel=1e-9)
    # Advance to T2 and call agent tool (which auto-resolves quote=USD)
    s_q._now = idx121[120].to_pydatetime()
    sma_t2_expected = float(np.mean(closes121[-25:]))
    sma_t2_got = q_single(symbol="EMAR", indicator="sma", timestep="day", parameters_json='{"length": 25}')["value"]
    assert sma_t2_got == pytest.approx(sma_t2_expected, rel=1e-9)
    assert sma_t2_got > sma_t1 + 0.4

    # Round 18 Regression 1: RoutedBacktestingPandas open-labeled UTC daily crypto bars (Binance/public)
    # must NEVER bypass _finalize_day_frame/_finished_open_labeled_day_bars across scalar, batch, and tail.
    from lumibot.backtesting.routed_backtesting import ProviderSpec, RoutedBacktestingPandas

    btc_idx = pd.date_range("2026-11-01 00:00:00+00:00", periods=8, freq="1D", tz="UTC")
    btc_asset = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
    usdt = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    now_nov8_04utc = pd.Timestamp("2026-11-08 04:00:00+00:00").to_pydatetime()
    for provider_name, ccxt_id in (("ccxt", "binance"), ("public", None)):
        spec = ProviderSpec(provider=provider_name, ccxt_exchange_id=ccxt_id)
        for unfinished_nov8_close in (100.0, 700.0):
            closes_btc = [100.0] * 7 + [unfinished_nov8_close]
            df_btc = pd.DataFrame(
                {
                    "open": closes_btc,
                    "high": [c + 1.0 for c in closes_btc],
                    "low": [c - 1.0 for c in closes_btc],
                    "close": closes_btc,
                    "volume": [1000.0] * 8,
                },
                index=btc_idx,
            )
            d_btc = Data(btc_asset, df_btc, timestep="day", quote=usdt)
            d_btc.repair_times_and_fill(btc_idx)
            router = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
            router._data_store = {(btc_asset, usdt, "day"): d_btc}
            router._find_asset_in_data_store_cache = {}
            router._data_store_revision = 0
            router._provider_spec_for_asset = lambda _a, _s=spec: _s
            router._datetime = now_nov8_04utc
            s_btc = _DummyStrategy(is_backtesting=True, now=now_nov8_04utc)
            s_btc.quote_asset = usdt
            s_btc.broker = SimpleNamespace(data_source=router, market="24/7")

            def _routed_hist(a, length=10, timestep="day", quote=None, _r=router, _d=d_btc, **kw):
                fin = _r._finalize_day_frame(_d.df, s_btc.get_datetime(), length, timeshift=None, asset=a)
                return Bars(fin, "ROUTED", a, quote=quote or usdt)

            s_btc.get_historical_prices = _routed_hist
            mgr_btc = AgentManager(s_btc)
            assert s_btc.indicators.calculate(btc_asset, "sma", timestep="day", parameters={"length": 3}, quote=usdt) == pytest.approx(100.0)
            assert s_btc.indicators.calculate_tail(btc_asset, "sma", tail=2, timestep="day", parameters={"length": 3}, quote=usdt)[-1]["value"] == pytest.approx(100.0)
            assert _bind_get_indicator(s_btc, mgr_btc).function(
                symbol="BTC", asset_type="crypto", quote_symbol="USDT", indicator="sma", timestep="day", parameters_json='{"length": 3}'
            )["value"] == pytest.approx(100.0)
            assert _bind_get_indicators(s_btc, mgr_btc).function(
                symbol="BTC", asset_type="crypto", quote_symbol="USDT", timestep="day",
                requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}, {"id": "t", "indicator": "sma", "parameters": {"length": 3}, "tail": 2}]',
            )["results"][0]["value"] == pytest.approx(100.0)

    # Round 19 Regression 1: RoutedBacktestingPandas direct get_historical_prices + Indicators with
    # "1D" / "1day" aliases must normalize to "day" so _finalize_day_frame filters unfinished Nov 8 close.
    for provider_name, ccxt_id in (("ccxt", "binance"), ("public", None)):
        spec = ProviderSpec(provider=provider_name, ccxt_exchange_id=ccxt_id)
        for ts_alias in ("1D", "1day"):
            for unfinished_close in (108.0, 908.0):
                closes_r19 = [101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0, unfinished_close]
                df_r19 = pd.DataFrame(
                    {
                        "open": closes_r19,
                        "high": [c + 1.0 for c in closes_r19],
                        "low": [c - 1.0 for c in closes_r19],
                        "close": closes_r19,
                        "volume": [1000.0] * 8,
                    },
                    index=btc_idx,
                )
                d_r19 = Data(btc_asset, df_r19, timestep="day", quote=usdt)
                d_r19.repair_times_and_fill(btc_idx)
                router_r19 = RoutedBacktestingPandas.__new__(RoutedBacktestingPandas)
                router_r19._data_store = {(btc_asset, usdt, "day"): d_r19}
                router_r19.pandas_data = router_r19._data_store
                router_r19._find_asset_in_data_store_cache = {}
                router_r19._data_store_revision = 0
                router_r19._provider_spec_for_asset = lambda _a, _s=spec: _s
                router_r19._datetime = now_nov8_04utc
                router_r19.get_datetime = lambda: now_nov8_04utc
                router_r19._update_pandas_data = lambda *a, **kw: None
                router_r19._intraday_bars_from_minutes = False
                router_r19._timestep = "day"
                router_r19.tzinfo = timezone.utc
                router_r19.to_default_timezone = lambda dt: dt
                router_r19._normalize_default_timezone = lambda dt: pd.Timestamp(dt)
                router_r19._date_start = btc_idx[0].to_pydatetime()
                router_r19._date_end = btc_idx[-1].to_pydatetime()
                router_r19.datetime_start = btc_idx[0].to_pydatetime()
                router_r19.datetime_end = btc_idx[-1].to_pydatetime()
                router_r19._use_polars = False
                s_r19 = _DummyStrategy(is_backtesting=True, now=now_nov8_04utc)
                s_r19.quote_asset = usdt
                s_r19.broker = SimpleNamespace(data_source=router_r19, market="24/7")
                s_r19.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _r=router_r19, **kw: _r.get_historical_prices(
                    a, length=length, timestep=timestep, quote=quote or usdt
                )
                mgr_r19 = AgentManager(s_r19)
                # Completed bars end Nov 7 (105, 106, 107) -> SMA(3) == 106.0 (never 373.67 from Nov 8 = 908)
                assert s_r19.indicators.calculate(btc_asset, "sma", timestep=ts_alias, parameters={"length": 3}, quote=usdt) == pytest.approx(106.0)
                assert s_r19.indicators.calculate_tail(btc_asset, "sma", tail=2, timestep=ts_alias, parameters={"length": 3}, quote=usdt)[-1]["value"] == pytest.approx(106.0)
                assert _bind_get_indicator(s_r19, mgr_r19).function(
                    symbol="BTC", asset_type="crypto", quote_symbol="USDT", indicator="sma", timestep=ts_alias, parameters_json='{"length": 3}', tail=2
                )["tail"][-1]["value"] == pytest.approx(106.0)

    # Round 18 Regression 2: resolve_asset_and_quote must prefer strategy.quote_asset (USD) over
    # earlier-inserted non-USD quotes (EUR) regardless of _data_store insertion order.
    gbp_eur_data = Data(gbp, _const_df(1.10), timestep="day", quote=eur)
    gbp_eur_data.repair_times_and_fill(idx)
    gbp_usd_data = Data(gbp, _const_df(1.30), timestep="day", quote=usd)
    gbp_usd_data.repair_times_and_fill(idx)
    for ordered_gbp in (
        [((gbp, eur, "day"), gbp_eur_data), ((gbp, usd, "day"), gbp_usd_data)],
        [((gbp, usd, "day"), gbp_usd_data), ((gbp, eur, "day"), gbp_eur_data)],
    ):
        ds_gbp = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
        ds_gbp._data_store = dict(ordered_gbp)
        ds_gbp._datetime = idx[-1].to_pydatetime()
        s_gbp = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
        s_gbp.quote_asset = usd
        s_gbp.broker = SimpleNamespace(data_source=ds_gbp, market="24/7")
        s_gbp.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_gbp, **kw: _ds.get_historical_prices(
            a, length=length, timestep=timestep, quote=quote
        )
        mgr_gbp = AgentManager(s_gbp)
        res_gbp = _bind_get_indicator(s_gbp, mgr_gbp).function(
            symbol="GBP", asset_type="forex", indicator="sma", timestep="day", parameters_json='{"length": 3}'
        )
        assert res_gbp["value"] == pytest.approx(1.30)

    # Round 19 Regression 2: With GBP/EUR (1.10) and GBP/JPY (195.0) stored (no GBP/USD), a USD
    # strategy must return None/[] across scalar, batch, and tail in BOTH insertion orders.
    jpy = Asset("JPY", asset_type=Asset.AssetType.FOREX)
    gbp_jpy_data = Data(gbp, _const_df(195.0), timestep="day", quote=jpy)
    gbp_jpy_data.repair_times_and_fill(idx)
    for ordered_no_usd in (
        [((gbp, eur, "day"), gbp_eur_data), ((gbp, jpy, "day"), gbp_jpy_data)],
        [((gbp, jpy, "day"), gbp_jpy_data), ((gbp, eur, "day"), gbp_eur_data)],
    ):
        ds_nou = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
        ds_nou._data_store = dict(ordered_no_usd)
        ds_nou._datetime = idx[-1].to_pydatetime()
        s_nou = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
        s_nou.quote_asset = usd
        s_nou.broker = SimpleNamespace(data_source=ds_nou, market="24/7")
        s_nou.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_nou, **kw: _ds.get_historical_prices(
            a, length=length, timestep=timestep, quote=quote
        )
        mgr_nou = AgentManager(s_nou)
        assert s_nou.indicators.calculate(gbp, "sma", timestep="day", parameters={"length": 3}) is None
        assert s_nou.indicators.calculate_tail(gbp, "sma", tail=2, timestep="day", parameters={"length": 3}) == []
        assert _bind_get_indicator(s_nou, mgr_nou).function(
            symbol="GBP", asset_type="forex", indicator="sma", timestep="day", parameters_json='{"length": 3}'
        )["value"] is None
        assert _bind_get_indicator(s_nou, mgr_nou).function(
            symbol="GBP", asset_type="forex", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2
        )["tail"] == []
        assert _bind_get_indicators(s_nou, mgr_nou).function(
            symbol="GBP", asset_type="forex", timestep="day",
            requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}, {"id": "t", "indicator": "sma", "parameters": {"length": 3}, "tail": 2}]',
        )["results"][0]["value"] is None
        # Explicit quotes still work cleanly
        assert _bind_get_indicator(s_nou, mgr_nou).function(
            symbol="GBP", asset_type="forex", quote_symbol="EUR", indicator="sma", timestep="day", parameters_json='{"length": 3}'
        )["value"] == pytest.approx(1.10)
        assert _bind_get_indicator(s_nou, mgr_nou).function(
            symbol="GBP", asset_type="forex", quote_symbol="JPY", indicator="sma", timestep="day", parameters_json='{"length": 3}'
        )["value"] == pytest.approx(195.0)

    # Round 20 Regression 1: Direct Indicators must inspect quotes across ALL cadences before
    # cadence filtering (GBP/EUR daily 1.10 + GBP/USD minute 1.30 on USD strategy -> 1.30 in both orders).
    idx_min_gbp = pd.date_range("2026-01-01 00:00:00+00:00", periods=10 * 24 * 60, freq="1min", tz="UTC")
    df_gbp_usd_min = pd.DataFrame(
        {"open": 1.30, "high": 1.31, "low": 1.29, "close": 1.30, "volume": 100.0},
        index=idx_min_gbp,
    )
    gbp_usd_min_data = Data(gbp, df_gbp_usd_min, timestep="minute", quote=usd)
    gbp_usd_min_data.repair_times_and_fill(idx_min_gbp)
    for ordered_mixed in (
        [((gbp, eur, "day"), gbp_eur_data), ((gbp, usd), gbp_usd_min_data)],
        [((gbp, usd), gbp_usd_min_data), ((gbp, eur, "day"), gbp_eur_data)],
    ):
        ds_mix = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
        ds_mix._data_store = dict(ordered_mixed)
        ds_mix._datetime = idx[-1].to_pydatetime()
        s_mix = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
        s_mix.quote_asset = usd
        s_mix.broker = SimpleNamespace(data_source=ds_mix, market="24/7")
        s_mix.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_mix, **kw: _ds.get_historical_prices(
            a, length=length, timestep="day" if timestep in ("1D", "1day") else timestep, quote=quote or usd
        )
        for ts_alias in ("day", "1D", "1day"):
            assert s_mix.indicators.calculate(gbp, "sma", timestep=ts_alias, parameters={"length": 3}) == pytest.approx(1.30)

    # Round 20 Regression 2: market_historical_prices backtest fetch cache must include resolved
    # quote identity and _data_store state so loading USD on the same bar invalidates prior EUR cache.
    ds_hist = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
    ds_hist._data_store = {(gbp, eur, "day"): gbp_eur_data}
    ds_hist._datetime = idx[-1].to_pydatetime()
    s_hist = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    s_hist.quote_asset = None  # Start with no strategy quote so EUR resolves cleanly on call 1
    s_hist.broker = SimpleNamespace(data_source=ds_hist, market="24/7")
    s_hist.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_hist, **kw: _ds.get_historical_prices(
        a, length=length, timestep=timestep, quote=quote
    )
    mgr_hist = AgentManager(s_hist)
    hist_fn = _bind_historical_prices(s_hist, mgr_hist).function
    res_eur_tbl = hist_fn(symbol="GBP", asset_type="forex", length=3, timestep="day", table_name="gbp_t1")
    assert res_eur_tbl["row_count"] == 3
    eur_closes = mgr_hist.duckdb.query(sql="SELECT close FROM gbp_t1")["rows"]
    assert all(r["close"] == pytest.approx(1.10) for r in eur_closes)
    # Now load GBP/USD and set strategy.quote_asset = USD on the SAME bar: new table must get 1.30!
    ds_hist._data_store[(gbp, usd, "day")] = gbp_usd_data
    ds_hist._find_asset_in_data_store_cache.clear()
    s_hist.quote_asset = usd
    res_usd_tbl = hist_fn(symbol="GBP", asset_type="forex", length=3, timestep="day", table_name="gbp_t2")
    assert res_usd_tbl["row_count"] == 3
    usd_closes = mgr_hist.duckdb.query(sql="SELECT close FROM gbp_t2")["rows"]
    assert all(r["close"] == pytest.approx(1.30) for r in usd_closes)

    # Round 21 Regression 1 & 2: Same-bar load_data() replacement (1.30 -> 1.45) and switching
    # strategy.quote_asset (USD -> EUR) must invalidate _store_df_cache and _bar_tool_cache across
    # scalar, tail, and batch indicators for day / 1D / 1day.
    gbp_usd_130 = Data(gbp, _const_df(1.30), timestep="day", quote=usd)
    gbp_usd_130.repair_times_and_fill(idx)
    gbp_eur_110 = Data(gbp, _const_df(1.10), timestep="day", quote=eur)
    gbp_eur_110.repair_times_and_fill(idx)
    ds_r21 = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(gbp, usd): gbp_usd_130, (gbp, eur): gbp_eur_110},
    )
    ds_r21.load_data()
    ds_r21._datetime = idx[-1].to_pydatetime()
    s_r21 = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    s_r21.quote_asset = usd
    s_r21.broker = SimpleNamespace(data_source=ds_r21, market="24/7")
    s_r21.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_r21, **kw: _ds.get_historical_prices(
        a, length=length, timestep="day" if timestep in ("1D", "1day") else timestep, quote=quote or s_r21.quote_asset
    )
    mgr_r21 = AgentManager(s_r21)
    r21_single = mgr_r21._with_tool_result_cache(_bind_get_indicator(s_r21, mgr_r21)).function
    r21_batch = mgr_r21._with_tool_result_cache(_bind_get_indicators(s_r21, mgr_r21)).function

    for ts_alias in ("day", "1D", "1day"):
        assert s_r21.indicators.calculate(gbp, "sma", timestep=ts_alias, parameters={"length": 3}) == pytest.approx(1.30)
        assert r21_single(symbol="GBP", asset_type="forex", indicator="sma", timestep=ts_alias, parameters_json='{"length": 3}')["value"] == pytest.approx(1.30)
        assert r21_single(symbol="GBP", asset_type="forex", indicator="sma", timestep=ts_alias, parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(1.30)
        assert r21_batch(symbol="GBP", asset_type="forex", timestep=ts_alias, requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(1.30)

    # Switch strategy currency USD -> EUR on the SAME bar: direct SMA must return 1.10, never stale 1.30
    s_r21.quote_asset = eur
    for ts_alias in ("day", "1D", "1day"):
        assert s_r21.indicators.calculate(gbp, "sma", timestep=ts_alias, parameters={"length": 3}) == pytest.approx(1.10)
    s_r21.quote_asset = usd

    # Replace GBP/USD with 1.45 and call load_data() on the SAME bar: scalar, tail, and batch must return 1.45
    gbp_usd_145 = Data(gbp, _const_df(1.45), timestep="day", quote=usd)
    ds_r21.pandas_data[(gbp, usd)] = gbp_usd_145
    ds_r21.load_data()
    ds_r21._datetime = idx[-1].to_pydatetime()
    for ts_alias in ("day", "1D", "1day"):
        assert s_r21.indicators.calculate(gbp, "sma", timestep=ts_alias, parameters={"length": 3}) == pytest.approx(1.45)
        assert s_r21.indicators.calculate_tail(gbp, "sma", tail=2, timestep=ts_alias, parameters={"length": 3})[-1]["value"] == pytest.approx(1.45)
        assert r21_single(symbol="GBP", asset_type="forex", indicator="sma", timestep=ts_alias, parameters_json='{"length": 3}')["value"] == pytest.approx(1.45)
        assert r21_single(symbol="GBP", asset_type="forex", indicator="sma", timestep=ts_alias, parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(1.45)
        assert r21_batch(symbol="GBP", asset_type="forex", timestep=ts_alias, requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(1.45)

    # Round 22 Regression: Switching ETH/USDC between Ethereum USDC (3456) and Polygon USDC (3412)
    # on the same bar must never collide in scalar, tail, batch, or DuckDB history caches.
    eth = Asset("ETH", asset_type=Asset.AssetType.CRYPTO)
    eth_usdc_eth = Data(eth, _const_df(3456.0), timestep="day", quote=usdc_eth)
    eth_usdc_eth.repair_times_and_fill(idx)
    eth_usdc_pol = Data(eth, _const_df(3412.0), timestep="day", quote=usdc_pol)
    eth_usdc_pol.repair_times_and_fill(idx)
    ds_evm = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(eth, usdc_eth): eth_usdc_eth, (eth, usdc_pol): eth_usdc_pol},
    )
    ds_evm.load_data()
    ds_evm._datetime = idx[-1].to_pydatetime()
    s_evm = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    s_evm.quote_asset = usdc_eth
    s_evm.broker = SimpleNamespace(data_source=ds_evm, market="24/7")
    s_evm.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_evm, **kw: _ds.get_historical_prices(
        a, length=length, timestep=timestep, quote=quote or s_evm.quote_asset
    )
    mgr_evm = AgentManager(s_evm)
    evm_single = mgr_evm._with_tool_result_cache(_bind_get_indicator(s_evm, mgr_evm)).function
    evm_batch = mgr_evm._with_tool_result_cache(_bind_get_indicators(s_evm, mgr_evm)).function
    evm_hist = _bind_historical_prices(s_evm, mgr_evm).function

    assert evm_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(3456.0)
    assert evm_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(3456.0)
    assert evm_batch(symbol="ETH", asset_type="crypto", timestep="day", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(3456.0)
    evm_hist(symbol="ETH", asset_type="crypto", length=3, timestep="day", table_name="eth_eth")
    assert all(r["close"] == pytest.approx(3456.0) for r in mgr_evm.duckdb.query(sql="SELECT close FROM eth_eth")["rows"])

    # Switch strategy quote to Polygon USDC on the SAME bar: all cached tools + DuckDB must return 3412.0
    # both with quote_symbol omitted AND with explicit quote_symbol="USDC" in either insertion order.
    for evm_entries in (
        [((eth, usdc_eth), eth_usdc_eth), ((eth, usdc_pol), eth_usdc_pol)],
        [((eth, usdc_pol), eth_usdc_pol), ((eth, usdc_eth), eth_usdc_eth)],
    ):
        ds_evm._data_store = dict(evm_entries)
        ds_evm._find_asset_in_data_store_cache.clear()
        s_evm.quote_asset = usdc_eth
        assert evm_single(symbol="ETH", asset_type="crypto", quote_symbol="USDC", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(3456.0)
        s_evm.quote_asset = usdc_pol
        assert s_evm.indicators.calculate(eth, "sma", timestep="day", parameters={"length": 3}) == pytest.approx(3412.0)
        for q_sym in (None, "USDC"):
            q_kw = {"quote_symbol": q_sym} if q_sym else {}
            assert evm_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', **q_kw)["value"] == pytest.approx(3412.0)
            assert evm_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2, **q_kw)["tail"][-1]["value"] == pytest.approx(3412.0)
            assert evm_batch(symbol="ETH", asset_type="crypto", timestep="day", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]', **q_kw)["results"][0]["value"] == pytest.approx(3412.0)
            tbl = f"eth_pol_{q_sym or 'none'}_{len(evm_entries)}"
            evm_hist(symbol="ETH", asset_type="crypto", length=3, timestep="day", table_name=tbl, **q_kw)
            assert all(r["close"] == pytest.approx(3412.0) for r in mgr_evm.duckdb.query(sql=f"SELECT close FROM {tbl}")["rows"])

    # Round 23 Regression: Switching quote outcome ("yes" -> "no") on the same bar must invalidate all 4 caches.
    q_yes = Asset("USD", asset_type=Asset.AssetType.FOREX, outcome="yes")
    q_no = Asset("USD", asset_type=Asset.AssetType.FOREX, outcome="no")
    eth_yes = Data(eth, _const_df(3456.0), timestep="day", quote=q_yes)
    eth_yes.repair_times_and_fill(idx)
    eth_no = Data(eth, _const_df(3412.0), timestep="day", quote=q_no)
    eth_no.repair_times_and_fill(idx)
    ds_out = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(eth, q_yes): eth_yes, (eth, q_no): eth_no},
    )
    ds_out.load_data()
    ds_out._datetime = idx[-1].to_pydatetime()
    s_out = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    s_out.quote_asset = q_yes
    s_out.broker = SimpleNamespace(data_source=ds_out, market="24/7")
    s_out.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_out, **kw: _ds.get_historical_prices(
        a, length=length, timestep=timestep, quote=quote or s_out.quote_asset
    )
    mgr_out = AgentManager(s_out)
    out_single = mgr_out._with_tool_result_cache(_bind_get_indicator(s_out, mgr_out)).function
    out_batch = mgr_out._with_tool_result_cache(_bind_get_indicators(s_out, mgr_out)).function
    out_hist = _bind_historical_prices(s_out, mgr_out).function
    assert out_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(3456.0)
    assert out_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(3456.0)
    assert out_batch(symbol="ETH", asset_type="crypto", timestep="day", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(3456.0)
    out_hist(symbol="ETH", asset_type="crypto", length=3, timestep="day", table_name="eth_yes")
    assert all(r["close"] == pytest.approx(3456.0) for r in mgr_out.duckdb.query(sql="SELECT close FROM eth_yes")["rows"])
    s_out.quote_asset = q_no
    assert out_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(3412.0)
    assert out_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(3412.0)
    assert out_batch(symbol="ETH", asset_type="crypto", timestep="day", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(3412.0)
    out_hist(symbol="ETH", asset_type="crypto", length=3, timestep="day", table_name="eth_no")
    assert all(r["close"] == pytest.approx(3412.0) for r in mgr_out.duckdb.query(sql="SELECT close FROM eth_no")["rows"])

    # Round 24 Regression 1: With ONLY Ethereum USDC cached (2468), switching strategy.quote_asset
    # to Polygon USDC (available lazily at 2573) without explicit quote_symbol must return 2573 across
    # all 4 tools (and identically for outcome switching).
    ds_lazy_evm = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(eth, usdc_eth): Data(eth, _const_df(2468.0), timestep="day", quote=usdc_eth)},
    )
    ds_lazy_evm.load_data()
    ds_lazy_evm._datetime = idx[-1].to_pydatetime()
    s_lazy_evm = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    s_lazy_evm.quote_asset = usdc_eth
    s_lazy_evm.broker = SimpleNamespace(data_source=ds_lazy_evm, market="24/7")

    def lazy_evm_hist(a, length=10, timestep="day", quote=None, **kw):
        eff_q = quote or s_lazy_evm.quote_asset
        if eff_q == usdc_pol:
            return Bars(_const_df(2573.0).iloc[-int(length) :], "LAZY", a, quote=usdc_pol)
        if eff_q == q_no:
            return Bars(_const_df(2573.0).iloc[-int(length) :], "LAZY", a, quote=q_no)
        return ds_lazy_evm.get_historical_prices(a, length=length, timestep=timestep, quote=eff_q)

    s_lazy_evm.get_historical_prices = lazy_evm_hist
    mgr_lazy_evm = AgentManager(s_lazy_evm)
    le_single = mgr_lazy_evm._with_tool_result_cache(_bind_get_indicator(s_lazy_evm, mgr_lazy_evm)).function
    le_batch = mgr_lazy_evm._with_tool_result_cache(_bind_get_indicators(s_lazy_evm, mgr_lazy_evm)).function
    le_hist = _bind_historical_prices(s_lazy_evm, mgr_lazy_evm).function
    assert le_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(2468.0)
    for target_q, tbl_name in ((usdc_pol, "lazy_pol"), (q_no, "lazy_no")):
        s_lazy_evm.quote_asset = target_q
        assert s_lazy_evm.indicators.calculate(eth, "sma", timestep="day", parameters={"length": 3}) == pytest.approx(2573.0)
        assert le_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(2573.0)
        assert le_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(2573.0)
        assert le_batch(symbol="ETH", asset_type="crypto", timestep="day", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(2573.0)
        le_hist(symbol="ETH", asset_type="crypto", length=3, timestep="day", table_name=tbl_name)
        assert all(r["close"] == pytest.approx(2573.0) for r in mgr_lazy_evm.duckdb.query(sql=f"SELECT close FROM {tbl_name}")["rows"])

    # Round 24 Regression 2: In-place interior price correction with incremented _data_store_revision
    # must invalidate _whole_series so EMA matches fresh EMA / tail instead of stale cached 100.
    idx_rev = pd.date_range("2025-01-01 00:00:00+00:00", periods=70, freq="1D", tz="UTC")
    df_rev = pd.DataFrame(
        {"open": [100.0] * 70, "high": [101.0] * 70, "low": [99.0] * 70, "close": [100.0] * 70, "volume": [1000.0] * 70},
        index=idx_rev,
    )
    a_rev = Asset("REVT", asset_type=Asset.AssetType.STOCK)
    d_rev = Data(a_rev, df_rev, timestep="day", quote=usd)
    d_rev.repair_times_and_fill(idx_rev)
    ds_rev = PandasData(datetime_start=idx_rev[0].to_pydatetime(), datetime_end=idx_rev[-1].to_pydatetime(), pandas_data={})
    ds_rev._data_store = {(a_rev, usd): d_rev}
    ds_rev._data_store_revision = 1
    ds_rev._datetime = idx_rev[-2].to_pydatetime()
    s_rev = _DummyStrategy(is_backtesting=True, now=idx_rev[-2].to_pydatetime())
    s_rev.broker = SimpleNamespace(data_source=ds_rev, market="NYSE")
    assert s_rev.indicators.ema(a_rev, timestep="day", length=10) == pytest.approx(100.0)
    # Correct interior closes (leaving final row -1 unchanged at 100.0!) and bump _data_store_revision
    d_rev.df.iloc[50:69, d_rev.df.columns.get_loc("close")] = 103.5
    ds_rev._data_store_revision += 1
    ema_after = s_rev.indicators.ema(a_rev, timestep="day", length=10)
    tail_after = s_rev.indicators.calculate_tail(a_rev, "ema", tail=2, timestep="day", parameters={"length": 10})[-1]["value"]
    assert ema_after == pytest.approx(tail_after, rel=1e-9)
    assert ema_after > 102.5

    # Round 25 Regression 1: With ONLY ETH/EUR cached (2468), switching strategy.quote_asset to plain USD
    # must fetch available ETH/USD (2573) across direct Indicators and all 4 agent tools.
    ds_eur_usd = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(eth, eur): Data(eth, _const_df(2468.0), timestep="day", quote=eur)},
    )
    ds_eur_usd.load_data()
    ds_eur_usd._datetime = idx[-1].to_pydatetime()
    s_eur_usd = _DummyStrategy(is_backtesting=True, now=idx[-1].to_pydatetime())
    s_eur_usd.quote_asset = eur
    s_eur_usd.broker = SimpleNamespace(data_source=ds_eur_usd, market="24/7")

    def eur_usd_hist(a, length=10, timestep="day", quote=None, **kw):
        eff_q = quote or s_eur_usd.quote_asset
        if eff_q == usd:
            return Bars(_const_df(2573.0).iloc[-int(length) :], "LAZY", a, quote=usd)
        return ds_eur_usd.get_historical_prices(a, length=length, timestep=timestep, quote=eff_q)

    s_eur_usd.get_historical_prices = eur_usd_hist
    mgr_eu = AgentManager(s_eur_usd)
    eu_single = mgr_eu._with_tool_result_cache(_bind_get_indicator(s_eur_usd, mgr_eu)).function
    eu_batch = mgr_eu._with_tool_result_cache(_bind_get_indicators(s_eur_usd, mgr_eu)).function
    eu_hist = _bind_historical_prices(s_eur_usd, mgr_eu).function
    assert eu_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(2468.0)
    s_eur_usd.quote_asset = usd
    assert s_eur_usd.indicators.calculate(eth, "sma", timestep="day", parameters={"length": 3}) == pytest.approx(2573.0)
    assert eu_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(2573.0)
    assert eu_single(symbol="ETH", asset_type="crypto", indicator="sma", timestep="day", parameters_json='{"length": 3}', tail=2)["tail"][-1]["value"] == pytest.approx(2573.0)
    assert eu_batch(symbol="ETH", asset_type="crypto", timestep="day", requests_json='[{"id": "s", "indicator": "sma", "parameters": {"length": 3}}]')["results"][0]["value"] == pytest.approx(2573.0)
    eu_hist(symbol="ETH", asset_type="crypto", length=3, timestep="day", table_name="eth_usd_r25")
    assert all(r["close"] == pytest.approx(2573.0) for r in mgr_eu.duckdb.query(sql="SELECT close FROM eth_usd_r25")["rows"])

    # Round 25 Regression 2: Plain USD in PandasData must NEVER match missing chain-specific or outcome-specific USD quotes.
    usd_pol_chain = Asset(
        "USD", asset_type=Asset.AssetType.CRYPTO, chain_id=137,
        token_address="0x1111111111111111111111111111111111111111", decimals=6,
    )
    usd_outcome_no = Asset("USD", asset_type=Asset.AssetType.FOREX, outcome="no")
    ds_plain_usd = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={(eth, usd): Data(eth, _const_df(2500.0), timestep="day", quote=usd)},
    )
    ds_plain_usd.load_data()
    ds_plain_usd._datetime = idx[-1].to_pydatetime()
    assert ds_plain_usd.find_asset_in_data_store(eth, quote=usd, timestep="day") == (eth, usd)
    assert ds_plain_usd.find_asset_in_data_store(eth, quote=usd_crypto, timestep="day") == (eth, usd)
    assert ds_plain_usd.find_asset_in_data_store(eth, quote=usd_pol_chain, timestep="day") is None
    assert ds_plain_usd.find_asset_in_data_store(eth, quote=usd_outcome_no, timestep="day") is None
    assert ds_plain_usd.get_historical_prices(eth, length=3, timestep="day", quote=usd_pol_chain) is None
    assert ds_plain_usd.get_historical_prices(eth, length=3, timestep="day", quote=usd_outcome_no) is None

    # Round 26 Regression: SPY and MES stored under plain USD must NEVER match missing chain-specific
    # or outcome-specific USD quotes in PandasData.
    spy_asset = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    mes_asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE, multiplier=5)
    ds_usd_iso = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={
            (spy_asset, usd): Data(spy_asset, _const_df(500.0), timestep="day", quote=usd),
            (mes_asset, usd): Data(mes_asset, _const_df(5800.0), timestep="day", quote=usd),
        },
    )
    ds_usd_iso.load_data()
    ds_usd_iso._datetime = idx[-1].to_pydatetime()
    for a_iso in (spy_asset, mes_asset):
        assert ds_usd_iso.find_asset_in_data_store(a_iso, quote=usd, timestep="day") == (a_iso, usd)
        assert ds_usd_iso.find_asset_in_data_store(a_iso, quote=usd_pol_chain, timestep="day") is None
        assert ds_usd_iso.find_asset_in_data_store(a_iso, quote=usd_outcome_no, timestep="day") is None
        assert ds_usd_iso.get_historical_prices(a_iso, length=3, timestep="day", quote=usd_pol_chain) is None
        assert ds_usd_iso.get_historical_prices(a_iso, length=3, timestep="day", quote=usd_outcome_no) is None

    # Round 27 Regression: market_historical_prices batch path (get_historical_prices_for_assets)
    # must pass resolved Asset types (e.g. VIX index) and resolved/strategy quotes (chain/outcome USD)
    # so SPY/VIX never return or cache wrong prices in memory or DuckDB.
    from lumibot.strategies.strategy import Strategy

    vix_index = Asset("VIX", asset_type=Asset.AssetType.INDEX)
    vix_stock = Asset("VIX", asset_type=Asset.AssetType.STOCK)
    ds_r27 = PandasData(
        datetime_start=idx[0].to_pydatetime(),
        datetime_end=idx[-1].to_pydatetime(),
        pandas_data={
            (spy_asset, usd): Data(spy_asset, _const_df(500.0), timestep="day", quote=usd),
            (spy_asset, q_yes): Data(spy_asset, _const_df(700.0), timestep="day", quote=q_yes),
            (vix_stock, usd): Data(vix_stock, _const_df(500.0), timestep="day", quote=usd),
            (vix_index, usd): Data(vix_index, _const_df(18.0), timestep="day", quote=usd),
        },
    )
    ds_r27.load_data()
    ds_r27._datetime = idx[-1].to_pydatetime()

    class _RealBatchStrategy(_DummyStrategy):
        def __init__(self, ds_obj, now_dt, quote_obj):
            super().__init__(is_backtesting=True, now=now_dt)
            self.quote_asset = quote_obj
            self.broker = SimpleNamespace(data_source=ds_obj, market="NYSE")
            self._logged_get_historical_prices_assets = set()
            self.logger = SimpleNamespace(info=lambda *a, **kw: None, debug=lambda *a, **kw: None, warning=lambda *a, **kw: None)

        def _sanitize_user_asset(self, a):
            return Strategy._sanitize_user_asset(self, a)

        def get_historical_prices_for_assets(self, *args, **kwargs):
            return Strategy.get_historical_prices_for_assets(self, *args, **kwargs)

    # 1. SPY with missing chain-specific USD must return missing (NOT 500)
    s_r27_chain = _RealBatchStrategy(ds_r27, idx[-1].to_pydatetime(), usd_pol_chain)
    mgr_r27_chain = AgentManager(s_r27_chain)
    res_chain = _bind_historical_prices(s_r27_chain, mgr_r27_chain).function(
        symbol="SPY", asset_type="stock", length=3, timestep="day", table_name="spy_chain_missing"
    )
    assert res_chain["row_count"] == 0
    assert "SPY" in res_chain["symbols_missing"]

    # 2. SPY with outcome-specific USD must return 700 (NOT 500)
    s_r27_out = _RealBatchStrategy(ds_r27, idx[-1].to_pydatetime(), q_yes)
    mgr_r27_out = AgentManager(s_r27_out)
    res_out = _bind_historical_prices(s_r27_out, mgr_r27_out).function(
        symbol="SPY", asset_type="stock", length=3, timestep="day", table_name="spy_out_700"
    )
    assert res_out["row_count"] == 3
    assert all(r["close"] == pytest.approx(700.0) for r in mgr_r27_out.duckdb.query(sql="SELECT close FROM spy_out_700")["rows"])

    # 3. VIX index alongside VIX stock must return 18 (NOT 500)
    s_r27_vix = _RealBatchStrategy(ds_r27, idx[-1].to_pydatetime(), usd)
    mgr_r27_vix = AgentManager(s_r27_vix)
    res_vix = _bind_historical_prices(s_r27_vix, mgr_r27_vix).function(
        symbol="VIX", asset_type="index", length=3, timestep="day", table_name="vix_idx_18"
    )
    assert res_vix["row_count"] == 3
    assert all(r["close"] == pytest.approx(18.0) for r in mgr_r27_vix.duckdb.query(sql="SELECT close FROM vix_idx_18")["rows"])

    # Round 28 Regression: On a EUR strategy requesting SPY with explicit quote_symbol="USD",
    # inserting chain-specific or outcome-specific USD before plain USD must still return plain USD
    # (500, NEVER 700) in cold and cached DuckDB history and SMA regardless of insertion order.
    for special_usd in (q_yes, usd_pol_chain):
        for ordered_r28 in (
            [((spy_asset, special_usd), Data(spy_asset, _const_df(700.0), timestep="day", quote=special_usd)),
             ((spy_asset, usd), Data(spy_asset, _const_df(500.0), timestep="day", quote=usd))],
            [((spy_asset, usd), Data(spy_asset, _const_df(500.0), timestep="day", quote=usd)),
             ((spy_asset, special_usd), Data(spy_asset, _const_df(700.0), timestep="day", quote=special_usd))],
        ):
            ds_r28 = PandasData(
                datetime_start=idx[0].to_pydatetime(),
                datetime_end=idx[-1].to_pydatetime(),
                pandas_data=dict(ordered_r28),
            )
            ds_r28.load_data()
            ds_r28._datetime = idx[-1].to_pydatetime()
            s_r28 = _RealBatchStrategy(ds_r28, idx[-1].to_pydatetime(), eur)
            s_r28.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_r28, **kw: _ds.get_historical_prices(
                a, length=length, timestep=timestep, quote=quote or eur
            )
            mgr_r28 = AgentManager(s_r28)
            h_fn = _bind_historical_prices(s_r28, mgr_r28).function
            i_fn = mgr_r28._with_tool_result_cache(_bind_get_indicator(s_r28, mgr_r28)).function
            h_fn(symbol="SPY", asset_type="stock", quote_symbol="USD", length=3, timestep="day", table_name="spy_r28_1")
            h_fn(symbol="SPY", asset_type="stock", quote_symbol="USD", length=3, timestep="day", table_name="spy_r28_2")
            assert all(r["close"] == pytest.approx(500.0) for r in mgr_r28.duckdb.query(sql="SELECT close FROM spy_r28_1")["rows"])
            assert all(r["close"] == pytest.approx(500.0) for r in mgr_r28.duckdb.query(sql="SELECT close FROM spy_r28_2")["rows"])
            assert i_fn(symbol="SPY", asset_type="stock", quote_symbol="USD", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(500.0)

    # Round 29 Regression: Base assets with chain_id/token_address (Polygon USDC 0.75) or outcome
    # (SPY outcome="yes" 700) stored under 3-tuple (asset, USD, "day") keys must NEVER shadow plain
    # base assets (USDC 1.00 / SPY 500) in cold/cached DuckDB history or SMA regardless of order.
    usdc_plain = Asset("USDC", asset_type=Asset.AssetType.CRYPTO)
    spy_outcome = Asset("SPY", asset_type=Asset.AssetType.STOCK, outcome="yes")
    for base_sym, base_type, special_base, plain_base, special_px, plain_px in (
        ("USDC", "crypto", usdc_pol, usdc_plain, 0.75, 1.00),
        ("SPY", "stock", spy_outcome, spy_asset, 700.0, 500.0),
    ):
        for ordered_r29 in (
            [((special_base, usd, "day"), Data(special_base, _const_df(special_px), timestep="day", quote=usd)),
             ((plain_base, usd, "day"), Data(plain_base, _const_df(plain_px), timestep="day", quote=usd))],
            [((plain_base, usd, "day"), Data(plain_base, _const_df(plain_px), timestep="day", quote=usd)),
             ((special_base, usd, "day"), Data(special_base, _const_df(special_px), timestep="day", quote=usd))],
        ):
            ds_r29 = PandasData(
                datetime_start=idx[0].to_pydatetime(),
                datetime_end=idx[-1].to_pydatetime(),
                pandas_data={},
            )
            ds_r29._data_store = dict(ordered_r29)
            for _d29 in ds_r29._data_store.values():
                _d29.repair_times_and_fill(idx)
            ds_r29._datetime = idx[-1].to_pydatetime()
            s_r29 = _RealBatchStrategy(ds_r29, idx[-1].to_pydatetime(), eur)
            s_r29.get_historical_prices = lambda a, length=10, timestep="day", quote=None, _ds=ds_r29, **kw: _ds.get_historical_prices(
                a, length=length, timestep=timestep, quote=quote or eur
            )
            mgr_r29 = AgentManager(s_r29)
            h29 = _bind_historical_prices(s_r29, mgr_r29).function
            i29 = mgr_r29._with_tool_result_cache(_bind_get_indicator(s_r29, mgr_r29)).function
            h29(symbol=base_sym, asset_type=base_type, quote_symbol="USD", length=3, timestep="day", table_name="r29_1")
            h29(symbol=base_sym, asset_type=base_type, quote_symbol="USD", length=3, timestep="day", table_name="r29_2")
            assert all(r["close"] == pytest.approx(plain_px) for r in mgr_r29.duckdb.query(sql="SELECT close FROM r29_1")["rows"])
            assert all(r["close"] == pytest.approx(plain_px) for r in mgr_r29.duckdb.query(sql="SELECT close FROM r29_2")["rows"])
            assert i29(symbol=base_sym, asset_type=base_type, quote_symbol="USD", indicator="sma", timestep="day", parameters_json='{"length": 3}')["value"] == pytest.approx(plain_px)

    # Round 30 Regression: auto_expiry futures (FRONT_MONTH vs NEXT_QUARTER) and futures options with
    # distinct underliers (June ES vs September ES) must NEVER produce insertion-order-dependent
    # resolution in resolve_asset_and_quote, history, SMA, or order preparation.
    from lumibot.components.agents.asset_resolution import resolve_asset_and_quote

    for ordered_fut in (
        [((front_mes, usd, "day"), Data(front_mes, _const_df(5800.0), timestep="day", quote=usd)),
         ((nextq_mes, usd, "day"), Data(nextq_mes, _const_df(5860.0), timestep="day", quote=usd))],
        [((nextq_mes, usd, "day"), Data(nextq_mes, _const_df(5860.0), timestep="day", quote=usd)),
         ((front_mes, usd, "day"), Data(front_mes, _const_df(5800.0), timestep="day", quote=usd))],
    ):
        ds_f30 = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
        ds_f30._data_store = dict(ordered_fut)
        s_f30 = SimpleNamespace(broker=SimpleNamespace(data_source=ds_f30), quote_asset=usd)
        res_f30, _ = resolve_asset_and_quote(s_f30, symbol="MES", asset_type="future")
        assert getattr(res_f30, "auto_expiry", None) is None

    for ordered_opt in (
        [((opt_jun, usd, "day"), Data(opt_jun, _const_df(42.0), timestep="day", quote=usd)),
         ((opt_sep, usd, "day"), Data(opt_sep, _const_df(75.0), timestep="day", quote=usd))],
        [((opt_sep, usd, "day"), Data(opt_sep, _const_df(75.0), timestep="day", quote=usd)),
         ((opt_jun, usd, "day"), Data(opt_jun, _const_df(42.0), timestep="day", quote=usd))],
    ):
        ds_o30 = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
        ds_o30._data_store = dict(ordered_opt)
        s_o30 = SimpleNamespace(broker=SimpleNamespace(data_source=ds_o30), quote_asset=usd)
        res_o30, _ = resolve_asset_and_quote(
            s_o30, symbol="ES", asset_type="option", expiration=date(2026, 6, 19), strike=6000.0, right="CALL"
        )
        assert getattr(res_o30, "underlying_asset", None) is None
        assert getattr(res_o30, "_futures_underlier_key", None) is None

    # Round 31 Regression: Adjusted stock/index options carrying underlying_asset (e.g. 10x multiplier
    # after reverse split) must NOT be rejected by _assets_match (only _futures_underlier_key is rejected).
    adj_opt = Asset(
        "XYZ",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2026, 6, 19),
        strike=50.0,
        right="CALL",
        multiplier=10,
        underlying_asset=Asset("XYZ", asset_type=Asset.AssetType.STOCK),
    )
    ds_adj = PandasData(datetime_start=idx[0].to_pydatetime(), datetime_end=idx[-1].to_pydatetime(), pandas_data={})
    ds_adj._data_store = {(adj_opt, usd, "day"): Data(adj_opt, _const_df(2.0), timestep="day", quote=usd)}
    s_adj = SimpleNamespace(broker=SimpleNamespace(data_source=ds_adj), quote_asset=usd)
    res_adj, _ = resolve_asset_and_quote(
        s_adj, symbol="XYZ", asset_type="option", expiration=date(2026, 6, 19), strike=50.0, right="CALL"
    )
    assert res_adj.multiplier == 10
    assert 2.0 * res_adj.multiplier == pytest.approx(20.0)

    # Whole-series lookup must never contaminate EMA across cadences with matching endpoints but different intermediates
    idx70 = pd.date_range("2026-01-05 09:30:00-05:00", periods=70, freq="1min")
    a_ema = Asset("EMAX", asset_type=Asset.AssetType.STOCK)
    c_flat = [100.0] * 70
    c_bump = [100.0] + [120.0] * 68 + [100.0]
    df_flat = pd.DataFrame({"open": c_flat, "high": c_flat, "low": c_flat, "close": c_flat, "volume": [100.0] * 70}, index=idx70)
    df_bump = pd.DataFrame({"open": c_bump, "high": c_bump, "low": c_bump, "close": c_bump, "volume": [100.0] * 70}, index=idx70)
    d_flat = Data(a_ema, df_flat, timestep="minute", quote=usd)
    d_flat._native_timestep_quantity = 1
    d_flat._native_timestep_unit = "minute"
    d_flat.repair_times_and_fill(idx70)
    d_bump = Data(a_ema, df_bump, timestep="minute", quote=usd)
    d_bump._native_timestep_quantity = 5
    d_bump._native_timestep_unit = "minute"
    d_bump.repair_times_and_fill(idx70)
    now_ema = (idx70[-1] + pd.Timedelta(minutes=10)).to_pydatetime()
    for entries in (
        [((a_ema, usd, "5minute", "AUTO"), d_bump), ((a_ema, usd, "minute", "AUTO"), d_flat)],
        [((a_ema, usd, "minute", "AUTO"), d_flat), ((a_ema, usd, "5minute", "AUTO"), d_bump)],
    ):
        s_ema = _DummyStrategy(is_backtesting=True, now=now_ema)
        s_ema.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store=dict(entries)), market="NYSE")
        assert s_ema.indicators.ema(a_ema, timestep="minute", length=10) == pytest.approx(100.0)
        assert s_ema.indicators.ema(a_ema, timestep="5minute", length=10) > 110.0


def test_preload_skills_never_truncates_and_rejects_oversized_explicit_preload(tmp_path):
    """Explicit preload_skills exceeding MAX_STICKY_SKILL_CHARS must raise ValueError; oversized sticky resources are skipped."""
    from lumibot.components.agents.skills import MAX_STICKY_SKILL_CHARS, render_preloaded_skills_section

    huge_dir = tmp_path / "huge-skill"
    huge_dir.mkdir(parents=True)
    final_rule = "FINAL_CRITICAL_RULE_MUST_NOT_BE_DROPPED"
    (huge_dir / "SKILL.md").write_text(
        "---\nname: huge-skill\ndescription: Oversized custom skill\n---\n\n"
        + ("A" * (MAX_STICKY_SKILL_CHARS + 500))
        + "\n"
        + final_rule,
        encoding="utf-8",
    )
    refs_dir = huge_dir / "references"
    refs_dir.mkdir()
    (refs_dir / "big.md").write_text("B" * (MAX_STICKY_SKILL_CHARS + 500), encoding="utf-8")

    small_dir = tmp_path / "small-skill"
    small_dir.mkdir(parents=True)
    (small_dir / "SKILL.md").write_text(
        "---\nname: small-skill\ndescription: Compact skill\n---\n\nFollow compact rule.",
        encoding="utf-8",
    )

    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)
    with pytest.raises(ValueError, match="preload budget"):
        mgr.create(
            name="oversized_preload_agent",
            system_prompt="Trade safely.",
            skill_dirs=[huge_dir, small_dir],
            preload_skills=["huge-skill"],
        )

    # Optional sticky skill/resource that exceeds budget must be skipped completely (never truncated + marked already loaded)
    rendered = render_preloaded_skills_section(
        skill_names=["huge-skill", "small-skill"],
        skill_resources=[("huge-skill", "references/big.md")],
        skill_dirs=[huge_dir, small_dir],
        include_builtin=False,
    )
    assert "`small-skill`" in rendered
    assert "`huge-skill`" not in rendered
    assert "references/big.md" not in rendered
    assert "[truncated]" not in rendered


def test_backtest_store_cache_token_survives_concurrent_store_mutation():
    """Snapshotting _data_store values must survive a concurrent RuntimeError during iteration."""
    class _FlakyValuesDict(dict):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._calls = 0

        def values(self):
            self._calls += 1
            if self._calls == 1:
                def _boom():
                    raise RuntimeError("dictionary changed size during iteration")
                    yield  # pragma: no cover
                return _boom()
            return super().values()

    strat = _DummyStrategy(is_backtesting=True)
    flaky_store = _FlakyValuesDict({("SPY", "USD"): SimpleNamespace(df=pd.DataFrame({"close": [100.0]}))})
    strat.broker = SimpleNamespace(data_source=SimpleNamespace(_data_store=flaky_store, _data_store_revision=1))
    tok = AgentManager(strat)._backtest_store_cache_token()
    assert not tok.startswith("uncached:")
    assert flaky_store._calls == 2


def test_preload_skills_rejects_unreadable_utf8_and_builtin_wins_name_collision(tmp_path):
    """Unreadable required preload_skills must raise ValueError; built-in skill wins over colliding custom dir."""
    from lumibot.components.agents.skills import load_skill_body

    bad_dir = tmp_path / "corrupt-skill"
    bad_dir.mkdir(parents=True)
    (bad_dir / "SKILL.md").write_bytes(b"\xff\xfe\x00\x80")

    strat = _DummyStrategy(is_backtesting=True)
    mgr = AgentManager(strat)
    with pytest.raises(ValueError, match="could not be read"):
        mgr.create(
            name="corrupt_preload_agent",
            system_prompt="Trade safely.",
            skill_dirs=[bad_dir],
            preload_skills=["corrupt-skill"],
        )

    # Custom dir named stock-trading must NOT shadow built-in stock-trading when include_builtin=True
    shadow_dir = tmp_path / "stock-trading"
    shadow_dir.mkdir(parents=True)
    (shadow_dir / "SKILL.md").write_text("---\nname: stock-trading\n---\nCUSTOM_SHADOW_BODY", encoding="utf-8")
    loaded = load_skill_body("stock-trading", skill_dirs=[shadow_dir], include_builtin=True)
    assert loaded is not None
    assert "CUSTOM_SHADOW_BODY" not in loaded
    assert "# Stock Trading" in loaded
