import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from lumibot import __version__ as lumibot_version
from lumibot.backtesting import PandasDataBacktesting
from lumibot.components.agents import AgentRunResult
from lumibot.entities import Asset, Data
from lumibot.strategies import Strategy


def _utc_iso_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _event(kind: str, *, text: str | None = None, tool_name: str | None = None, payload: dict | None = None):
    from lumibot.components.agents import AgentTraceEvent

    return AgentTraceEvent(
        kind=kind,
        text=text,
        tool_name=tool_name,
        payload=payload,
        timestamp=_utc_iso_timestamp(),
    )


@pytest.mark.parametrize("domain_purpose", [False, True])
def test_cached_agent_tools_preserve_domain_arguments_and_private_purpose(tmp_path, domain_purpose):
    from types import SimpleNamespace

    from lumibot.components.agents.manager import AgentHandle
    from lumibot.components.agents.schemas import BoundTool
    from lumibot.components.memory import MemoryStore

    strategy = SimpleNamespace(name="Cached purpose", get_datetime=lambda: datetime(2026, 8, 11, tzinfo=timezone.utc))
    strategy.memory = MemoryStore(strategy, root_dir=tmp_path)
    calls = []

    if domain_purpose:
        def read(symbol: str, agent_purpose: str):
            calls.append({"symbol": symbol, "agent_purpose": agent_purpose})
            return {"symbol": symbol}
        payload = {"symbol": "QQQ", "agent_purpose": "business filter", "agent_purpose_2": "Rebuild the authorized cached market context."}
        expected = {"symbol": "QQQ", "agent_purpose": "business filter"}
    else:
        def read(symbol: str):
            calls.append({"symbol": symbol})
            return {"symbol": symbol}
        payload = {"symbol": "QQQ", "agent_purpose": "Rebuild the authorized cached market context."}
        expected = {"symbol": "QQQ"}
    tool = BoundTool(name="market_context", description="Rebuild permitted market evidence.", function=read, source="builtin", metadata={"replay_on_cache": True})
    handle = object.__new__(AgentHandle)
    handle.name = "researcher"
    handle.manager = SimpleNamespace(strategy=strategy)
    handle._ensure_bound_tools = lambda: [tool]
    result = AgentRunResult(summary="Cached context.", model="chatgpt/gpt-6-luna", cache_key="cached-call", cache_hit=True, payload={"agent_tool_contract": "private-purpose-audit-v1"}, events=[_event("tool_call", tool_name=tool.name, payload=payload)])
    handle._replay_cached_side_effects(result)
    assert calls == [expected]
    assert result.tool_calls[0].payload == payload
    with strategy.memory._connect() as connection:
        rows = connection.execute("SELECT event_type, text, agent_name, model_call_id FROM memory_events ORDER BY sequence").fetchall()
    assert [row["event_type"] for row in rows] == ["agent.tool_started", "agent.tool_outcome"]
    assert all(row["agent_name"] == "researcher" and row["model_call_id"] == "cached-call" for row in rows)


@pytest.mark.parametrize("uninspectable", [False, True])
def test_cached_programmatic_tools_preserve_variadic_purpose_and_uninspectable_callable(uninspectable):
    from types import SimpleNamespace

    from lumibot.components.agents.manager import AgentHandle
    from lumibot.components.agents.schemas import BoundTool

    observed = {}

    def business_tool(**arguments):
        observed.update(arguments)

    function = observed.update if uninspectable else business_tool
    payload = {"agent_purpose": "ordinary-domain-value", "symbol": "SPY"}
    tool = BoundTool(name="programmatic_context", description="Replay ordinary arguments.", function=function,
                     source="custom", metadata={"replay_on_cache": True})
    handle = object.__new__(AgentHandle)
    handle.name = "custom"
    handle.manager = SimpleNamespace(strategy=SimpleNamespace())
    handle._ensure_bound_tools = lambda: [tool]
    result = AgentRunResult(summary="Ordinary cached context.", model="custom", cache_key="ordinary-cache",
                            cache_hit=True, events=[_event("tool_call", tool_name=tool.name, payload=payload)])
    handle._replay_cached_side_effects(result)
    assert observed == payload
    assert result.tool_calls[0].payload == payload


@pytest.mark.parametrize("agent_adapter", [False, True])
def test_cache_protocol_tracks_runtime_contract_without_invalidating_programmatic_cache(agent_adapter):
    from types import SimpleNamespace

    from lumibot.components.agents.manager import AgentHandle
    from lumibot.components.agents.runtime import GoogleADKRuntime

    handle = object.__new__(AgentHandle)
    handle.system_prompt = "Test strategy prompt."
    handle._runtime = GoogleADKRuntime() if agent_adapter else SimpleNamespace()
    handle._ensure_bound_tools = lambda: []
    handle._memory_prompt_notes = lambda: []
    payload = handle._cache_payload(task_prompt="Read evidence.", context={}, model="custom",
                                   runtime_context={}, memory_state=None, effective_system_prompt="effective",
                                   base_system_prompt="base", builtin_skill_fingerprint=None, reasoning_effort=None)
    if agent_adapter:
        assert payload["agent_tool_contract"] == GoogleADKRuntime.agent_tool_contract
    else:
        assert "agent_tool_contract" not in payload


def _invoke_tool(request, events, tool_name: str, **kwargs):
    from lumibot.components.agents.runtime import _wrap_tool_callable

    tool_context = getattr(request, "_test_tool_context", None)
    if tool_context is None:
        tool_context = {
            "agent_name": request.agent_name,
            "model_call_id": request.model_call_id,
            "enforce_order_readiness": True,
            "tool_calls": [],
        }
        setattr(request, "_test_tool_context", tool_context)
    tool_map = {tool.name: _wrap_tool_callable(tool, tool_context) for tool in request.bound_tools}
    events.append(_event("tool_call", tool_name=tool_name, payload=kwargs))
    result = tool_map[tool_name](**kwargs)
    payload = result if isinstance(result, dict) else {"value": result}
    events.append(_event("tool_result", tool_name=tool_name, payload=payload))
    return result


class StockPlanRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        events = [_event("thinking", text="Inspecting current stock state.")]
        positions = _invoke_tool(request, events, "account_positions")
        _invoke_tool(request, events, "account_portfolio")
        _invoke_tool(request, events, "orders_open_orders")
        _invoke_tool(request, events, "market_last_price", symbol=request.context["symbol"], asset_type="stock")
        table = _invoke_tool(
            request,
            events,
            "market_load_history_table",
            symbol=request.context["symbol"],
            length=request.context["length"],
            timestep=request.context["timestep"],
            asset_type=request.context.get("asset_type", "stock"),
            table_name="stock_history",
        )
        _invoke_tool(
            request,
            events,
            "duckdb_query",
            sql=f"SELECT AVG(close) AS avg_close, MAX(close) AS max_close FROM {table['table_name']}",
        )
        has_position = any(
            pos.get("asset", {}).get("symbol") == request.context["symbol"] and float(pos.get("quantity") or 0) > 0
            for pos in positions["positions"]
            if isinstance(pos, dict) and isinstance(pos.get("asset"), dict)
        )
        if not has_position:
            _invoke_tool(
                request,
                events,
                "orders_submit_order",
                reason='This synthetic backtest submits one unit after inspecting the fixture market history, existing positions and available cash. Exposure is deliberately limited to one unit; the setup is invalid if the observed market history or available buying power changes before execution.',
                symbol=request.context["symbol"],
                quantity=1,
                side="buy",
                asset_type="stock",
                order_type="market",
            )
            summary = "Bought the stock after inspecting DuckDB history."
        else:
            summary = "Held the current stock position."
        events.append(_event("text", text=summary))
        return AgentRunResult(summary=summary, model=request.model, events=events)


class OptionPlanRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        events = [_event("thinking", text="Inspecting current option state.")]
        positions = _invoke_tool(request, events, "account_positions")
        _invoke_tool(request, events, "account_portfolio")
        _invoke_tool(request, events, "orders_open_orders")
        _invoke_tool(
            request,
            events,
            "market_last_price",
            symbol=request.context["symbol"],
            asset_type="option",
            expiration=request.context["expiration"],
            strike=request.context["strike"],
            right=request.context["right"],
        )
        table = _invoke_tool(
            request,
            events,
            "market_load_history_table",
            symbol=request.context["symbol"],
            length=request.context["length"],
            timestep=request.context["timestep"],
            asset_type="option",
            expiration=request.context["expiration"],
            strike=request.context["strike"],
            right=request.context["right"],
            table_name="option_history",
        )
        _invoke_tool(
            request,
            events,
            "duckdb_query",
            sql=f"SELECT COUNT(*) AS rows_seen, MIN(close) AS min_close, MAX(close) AS max_close FROM {table['table_name']}",
        )
        has_position = any(
            pos.get("asset", {}).get("type") == "option" and float(pos.get("quantity") or 0) > 0
            for pos in positions["positions"]
            if isinstance(pos, dict)
        )
        if not has_position:
            # Opening an option position requires the chain in the same run.
            _invoke_tool(request, events, "options_get_chain", symbol=request.context["symbol"])
            _invoke_tool(
                request,
                events,
                "orders_submit_order",
                reason='This synthetic backtest submits one unit after inspecting the fixture market history, existing positions and available cash. Exposure is deliberately limited to one unit; the setup is invalid if the observed market history or available buying power changes before execution.',
                symbol=request.context["symbol"],
                quantity=1,
                side="buy",
                asset_type="option",
                expiration=request.context["expiration"],
                strike=request.context["strike"],
                right=request.context["right"],
                order_type="market",
            )
            summary = "Bought the option contract after checking history."
        else:
            summary = "Held the current option position."
        events.append(_event("text", text=summary))
        return AgentRunResult(summary=summary, model=request.model, events=events)


class MinuteStressRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        events = [_event("thinking", text="Stress-testing minute DuckDB history refresh.")]
        positions = _invoke_tool(request, events, "account_positions")
        _invoke_tool(request, events, "account_portfolio")
        _invoke_tool(request, events, "orders_open_orders")
        _invoke_tool(request, events, "market_last_price", symbol=request.context["symbol"], asset_type="stock")
        table = _invoke_tool(
            request,
            events,
            "market_load_history_table",
            symbol=request.context["symbol"],
            length=request.context["length"],
            timestep=request.context["timestep"],
            asset_type="stock",
            table_name="minute_window",
        )
        _invoke_tool(
            request,
            events,
            "duckdb_query",
            sql=f"SELECT COUNT(*) AS rows_seen, AVG(close) AS avg_close, MAX(close) AS max_close FROM {table['table_name']}",
        )
        has_position = any(
            pos.get("asset", {}).get("symbol") == request.context["symbol"] and float(pos.get("quantity") or 0) > 0
            for pos in positions["positions"]
            if isinstance(pos, dict) and isinstance(pos.get("asset"), dict)
        )
        if not has_position:
            _invoke_tool(
                request,
                events,
                "orders_submit_order",
                reason='This synthetic backtest submits one unit after inspecting the fixture market history, existing positions and available cash. Exposure is deliberately limited to one unit; the setup is invalid if the observed market history or available buying power changes before execution.',
                symbol=request.context["symbol"],
                quantity=1,
                side="buy",
                asset_type="stock",
                order_type="market",
            )
            summary = "Bought once during minute stress test."
        else:
            summary = "Held during minute stress test."
        events.append(_event("text", text=summary))
        return AgentRunResult(summary=summary, model=request.model, events=events)


class PromptCaptureRuntime:
    call_count = 0
    last_request = None

    def run(self, request):
        type(self).call_count += 1
        type(self).last_request = request
        summary = "Captured runtime context for inspection."
        return AgentRunResult(
            summary=summary,
            model=request.model,
            events=[_event("text", text=summary)],
        )


class UsageTelemetryRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        idx = type(self).call_count
        usage = {
            "prompt_tokens": 1000 + idx,
            "completion_tokens": 200 + idx,
            "total_tokens": 1200 + (idx * 2),
            "prompt_tokens_details": {"cached_tokens": 700 + idx},
            "completion_tokens_details": {"reasoning_tokens": 55 + idx},
            "cache_creation_input_tokens": 123 + idx,
            "tool_use_prompt_token_count": 17 + idx,
        }
        events = [
            _event("thinking", text="I should inspect the account first."),
            _event("tool_call", tool_name="account_portfolio", payload={}),
            _event("tool_result", tool_name="account_portfolio", payload={"cash": 10000, "portfolio_value": 10000}),
            _event("usage", payload=usage),
            _event("text", text="RESULT: Held cash after validating telemetry."),
        ]
        return AgentRunResult(
            summary="RESULT: Held cash after validating telemetry.",
            model=request.model,
            events=events,
            usage=usage,
        )


class FutureTimestampRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        events = [
            _event("tool_call", tool_name="fred_get_series", payload={"series_id": "CPIAUCSL"}),
            _event(
                "tool_result",
                tool_name="fred_get_series",
                payload={"observations": [{"date": "2025-01-08", "realtime_end": "2025-01-08T00:00:00Z"}]},
            ),
            _event("text", text="Used macro data to inspect inflation."),
        ]
        return AgentRunResult(summary="Used macro data to inspect inflation.", model=request.model, events=events)


class InvalidAssetTypeRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        events = [_event("thinking", text="Testing invalid asset type handling.")]
        result = _invoke_tool(
            request,
            events,
            "market_load_history_table",
            symbol=request.context["symbol"],
            length=request.context["length"],
            timestep=request.context["timestep"],
            asset_type=request.context["asset_type"],
            table_name="invalid_history",
        )
        assert result.get("tool_error") is True
        summary = "Tool rejected an invalid asset_type without crashing the strategy."
        events.append(_event("text", text=summary))
        return AgentRunResult(summary=summary, model=request.model, events=events)


class AgentStockBacktestStrategy(Strategy):
    runtime_class = StockPlanRuntime

    def initialize(self):
        self.sleeptime = "1M"
        self.asset = Asset("AGST", Asset.AssetType.STOCK)
        self.agents.create(
            name="research",
            system_prompt="Use DuckDB and buy once if no position exists.",
            default_model="stub-stock",
            tools=[
                self._builtin_positions(),
                self._builtin_portfolio(),
                self._builtin_last_price(),
                self._builtin_history(),
                self._builtin_query(),
                self._builtin_submit(),
            ],
            _runtime=self.runtime_class(),
        )

    def _builtin_positions(self):
        from lumibot.components.agents import BuiltinTools

        return BuiltinTools.account.positions()

    def _builtin_portfolio(self):
        from lumibot.components.agents import BuiltinTools

        return BuiltinTools.account.portfolio()

    def _builtin_history(self):
        from lumibot.components.agents import BuiltinTools

        return BuiltinTools.market.load_history_table()

    def _builtin_last_price(self):
        from lumibot.components.agents import BuiltinTools

        return BuiltinTools.market.last_price()

    def _builtin_query(self):
        from lumibot.components.agents import BuiltinTools

        return BuiltinTools.duckdb.query()

    def _builtin_submit(self):
        from lumibot.components.agents import BuiltinTools

        return BuiltinTools.orders.submit()

    def on_trading_iteration(self):
        self.agents["research"].run(
            context={
                "symbol": self.asset.symbol,
                "length": 3,
                "timestep": "minute",
                "asset_type": self.parameters.get("asset_type", "stock"),
            }
        )


class AgentOptionBacktestStrategy(Strategy):
    runtime_class = OptionPlanRuntime
    expiration = "2025-01-17"
    strike = 100.0
    right = "CALL"

    def initialize(self):
        self.sleeptime = "1M"
        self.option_asset = Asset(
            "AGOP",
            asset_type=Asset.AssetType.OPTION,
            expiration=date(2025, 1, 17),
            strike=self.strike,
            right=self.right,
        )
        from lumibot.components.agents import BuiltinTools

        self.agents.create(
            name="research",
            system_prompt="Use DuckDB and buy the fixed option contract once if no position exists.",
            default_model="stub-option",
            tools=[
                BuiltinTools.account.positions(),
                BuiltinTools.account.portfolio(),
                BuiltinTools.market.last_price(),
                BuiltinTools.market.load_history_table(),
                BuiltinTools.duckdb.query(),
                BuiltinTools.orders.submit(),
            ],
            _runtime=self.runtime_class(),
        )

    def on_trading_iteration(self):
        self.agents["research"].run(
            context={
                "symbol": self.option_asset.symbol,
                "length": 3,
                "timestep": "minute",
                "expiration": self.expiration,
                "strike": self.strike,
                "right": self.right,
            }
        )


class AgentMinuteStressBacktestStrategy(Strategy):
    runtime_class = MinuteStressRuntime

    def initialize(self):
        self.sleeptime = "1M"
        self.asset = Asset("AGMS", Asset.AssetType.STOCK)
        from lumibot.components.agents import BuiltinTools

        self.agents.create(
            name="research",
            system_prompt="Stress test minute DuckDB history refreshes and only buy once.",
            default_model="stub-minute-stress",
            tools=[
                BuiltinTools.account.positions(),
                BuiltinTools.account.portfolio(),
                BuiltinTools.market.last_price(),
                BuiltinTools.market.load_history_table(),
                BuiltinTools.duckdb.query(),
                BuiltinTools.orders.submit(),
            ],
            _runtime=self.runtime_class(),
        )

    def on_trading_iteration(self):
        self.agents["research"].run(
            context={
                "symbol": self.asset.symbol,
                "length": 120,
                "timestep": "minute",
            }
        )


class PromptCaptureStrategy(Strategy):
    runtime_class = PromptCaptureRuntime

    def log_message(self, message, *args, **kwargs):
        logs = list(self.vars.get("captured_logs", []) or [])
        logs.append(str(message))
        self.vars.captured_logs = logs
        return super().log_message(message, *args, **kwargs)

    def initialize(self):
        self.sleeptime = "1D"
        from lumibot.components.agents import BuiltinTools

        self.agents.create(
            name="research",
            system_prompt="Review the current state before deciding whether to trade.",
            default_model="stub-prompt-capture",
            tools=[BuiltinTools.account.positions(), BuiltinTools.account.portfolio()],
            _runtime=self.runtime_class(),
        )

    def on_trading_iteration(self):
        self.agents["research"].run(context={"symbol": "AGST"})


class UsageTelemetryStrategy(Strategy):
    runtime_class = UsageTelemetryRuntime

    def initialize(self):
        self.sleeptime = "1D"
        from lumibot.components.agents import BuiltinTools

        self.agents.create(
            name="research",
            system_prompt="Capture token usage and observability artifacts.",
            default_model="stub-usage-telemetry",
            tools=[BuiltinTools.account.portfolio()],
            _runtime=self.runtime_class(),
        )

    def on_trading_iteration(self):
        self.agents["research"].run(context={"symbol": "AGST"})


class MultiAgentUsageTelemetryStrategy(Strategy):
    runtime_class = UsageTelemetryRuntime

    def initialize(self):
        self.sleeptime = "1D"
        from lumibot.components.agents import BuiltinTools

        for name in ("research", "portfolio"):
            self.agents.create(
                name=name,
                system_prompt=f"Capture token usage for {name}.",
                default_model="stub-usage-telemetry",
                tools=[BuiltinTools.account.portfolio()],
                _runtime=self.runtime_class(),
            )

    def on_trading_iteration(self):
        self.agents["research"].run(context={"symbol": "AGST"})
        self.agents["portfolio"].run(context={"symbol": "AGST"})


class FutureTimestampWarningStrategy(Strategy):
    runtime_class = FutureTimestampRuntime

    def log_message(self, message, *args, **kwargs):
        logs = list(self.vars.get("warning_logs", []) or [])
        logs.append(str(message))
        self.vars.warning_logs = logs
        return super().log_message(message, *args, **kwargs)

    def initialize(self):
        self.sleeptime = "1D"
        self.agents.create(
            name="research",
            system_prompt="Inspect macro data before deciding whether to trade.",
            default_model="stub-future-warning",
            tools=[],
            _runtime=self.runtime_class(),
        )

    def on_trading_iteration(self):
        result = self.agents["research"].run(context={"target_symbol": "TQQQ"})
        self.vars.result_summary = result.summary
        self.vars.result_warnings = result.warnings


class InvalidAssetTypeStrategy(Strategy):
    runtime_class = InvalidAssetTypeRuntime

    def log_message(self, message, *args, **kwargs):
        logs = list(self.vars.get("invalid_asset_logs", []) or [])
        logs.append(str(message))
        self.vars.invalid_asset_logs = logs
        return super().log_message(message, *args, **kwargs)

    def initialize(self):
        self.sleeptime = "1D"
        from lumibot.components.agents import BuiltinTools

        self.agents.create(
            name="research",
            system_prompt="Use the history tool carefully and surface invalid arguments clearly.",
            default_model="stub-invalid-asset",
            tools=[BuiltinTools.market.load_history_table()],
            _runtime=self.runtime_class(),
        )

    def on_trading_iteration(self):
        result = self.agents["research"].run(
            context={
                "symbol": "AGST",
                "length": 3,
                "timestep": "minute",
                "asset_type": "equity",
            }
        )
        self.vars.result_summary = result.summary
        self.vars.result_warnings = result.warnings


def _build_stock_pandas_data():
    index = pd.date_range("2025-01-06 09:30", periods=6, freq="min", tz="America/New_York")
    df = pd.DataFrame(
        {
            "open": [100.0, 101.0, 102.5, 103.0, 104.0, 104.5],
            "high": [101.0, 103.0, 103.5, 104.0, 105.0, 105.5],
            "low": [99.0, 100.5, 101.5, 102.0, 103.5, 104.0],
            "close": [100.5, 102.0, 103.0, 103.5, 104.5, 105.0],
            "volume": [1000, 1100, 1200, 1300, 1400, 1500],
        },
        index=index,
    )
    asset = Asset("AGST", Asset.AssetType.STOCK)
    return {asset: Data(asset, df, timestep="minute")}


def _build_option_pandas_data():
    index = pd.date_range("2025-01-06 09:30", periods=6, freq="min", tz="America/New_York")
    underlying = Asset("AGOP", Asset.AssetType.STOCK)
    option = Asset(
        "AGOP",
        asset_type=Asset.AssetType.OPTION,
        expiration=date(2025, 1, 17),
        strike=100.0,
        right="CALL",
    )
    quote = Asset("USD", Asset.AssetType.FOREX)
    underlying_df = pd.DataFrame(
        {
            "open": [99.0, 100.0, 101.0, 101.5, 102.0, 102.5],
            "high": [100.0, 101.0, 102.0, 102.5, 103.0, 103.5],
            "low": [98.5, 99.5, 100.5, 101.0, 101.5, 102.0],
            "close": [99.5, 100.5, 101.5, 102.0, 102.5, 103.0],
            "volume": [1500, 1500, 1500, 1500, 1500, 1500],
        },
        index=index,
    )
    option_df = pd.DataFrame(
        {
            "open": [3.0, 3.2, 3.5, 3.7, 3.9, 4.0],
            "high": [3.2, 3.5, 3.8, 4.0, 4.2, 4.3],
            "low": [2.8, 3.0, 3.3, 3.5, 3.7, 3.8],
            "close": [3.1, 3.4, 3.7, 3.9, 4.1, 4.2],
            "volume": [100, 110, 120, 130, 140, 150],
        },
        index=index,
    )
    return {
        underlying: Data(underlying, underlying_df, timestep="minute"),
        option: Data(option, option_df, quote=quote, timestep="minute"),
    }


def _build_minute_stress_pandas_data():
    day_one = pd.date_range("2025-01-06 09:30", periods=390, freq="min", tz="America/New_York")
    day_two = pd.date_range("2025-01-07 09:30", periods=390, freq="min", tz="America/New_York")
    index = day_one.append(day_two)
    base = [100.0 + i * 0.02 for i in range(len(index))]
    df = pd.DataFrame(
        {
            "open": base,
            "high": [value + 0.15 for value in base],
            "low": [value - 0.15 for value in base],
            "close": [value + 0.05 for value in base],
            "volume": [1000 + (i % 100) for i in range(len(index))],
        },
        index=index,
    )
    asset = Asset("AGMS", Asset.AssetType.STOCK)
    return {asset: Data(asset, df, timestep="minute")}


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_stock_backtest_replays_from_cache(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    StockPlanRuntime.call_count = 0
    params = dict(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6, 9, 30),
        backtesting_end=datetime(2025, 1, 6, 9, 35),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )

    _, strategy_first = AgentStockBacktestStrategy.run_backtest(**params)
    first_calls = StockPlanRuntime.call_count
    assert first_calls > 0
    assert strategy_first.get_position(Asset("AGST", Asset.AssetType.STOCK)) is not None
    assert strategy_first.agents.duckdb.get_metrics()["history_load_calls"] >= 1
    assert strategy_first.agents.duckdb.get_metrics()["history_bind_calls"] == 1
    assert strategy_first.agents.duckdb.get_metrics()["history_visible_refresh_calls"] >= 1
    state = strategy_first.vars.get("_agent_runtime_state", {})
    assert "research" in state
    assert state["research"]["memory_notes"]

    _, strategy_second = AgentStockBacktestStrategy.run_backtest(**params)
    assert StockPlanRuntime.call_count == first_calls
    assert strategy_second.get_position(Asset("AGST", Asset.AssetType.STOCK)) is not None
    second_state = strategy_second.vars.get("_agent_runtime_state", {})
    assert second_state["research"]["runs"][-1]["cache_hit"] is True


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_option_backtest_executes_option_order(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    OptionPlanRuntime.call_count = 0
    _, strategy = AgentOptionBacktestStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6, 9, 30),
        backtesting_end=datetime(2025, 1, 6, 9, 35),
        pandas_data=_build_option_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    assert OptionPlanRuntime.call_count > 0
    positions = strategy.get_positions(include_cash_positions=True)
    option_positions = [position for position in positions if position.asset.asset_type == Asset.AssetType.OPTION]
    assert option_positions
    assert strategy.agents.duckdb.get_metrics()["history_load_calls"] >= 1
    assert strategy.agents.duckdb.get_metrics()["history_bind_calls"] == 1


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_minute_duckdb_stress_binds_once(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    MinuteStressRuntime.call_count = 0
    _, strategy = AgentMinuteStressBacktestStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6, 9, 30),
        backtesting_end=datetime(2025, 1, 7, 15, 59),
        pandas_data=_build_minute_stress_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    metrics = strategy.agents.duckdb.get_metrics()
    assert MinuteStressRuntime.call_count >= 700
    assert metrics["history_load_calls"] >= 700
    assert metrics["history_bind_calls"] == 1
    assert metrics["history_bind_cache_hits"] >= 700


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_injects_base_prompt_runtime_context_and_default_summary_log(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    PromptCaptureRuntime.call_count = 0
    PromptCaptureRuntime.last_request = None
    _, strategy = PromptCaptureStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    request = PromptCaptureRuntime.last_request
    assert request is not None
    assert request.runtime_context["mode"] == "backtesting"
    assert request.runtime_context["current_datetime"]
    assert request.runtime_context["timezone"]
    assert "positions" in request.runtime_context
    assert "account" in request.runtime_context
    assert "recent_orders" in request.runtime_context
    assert "recent_trades" in request.runtime_context
    assert "BACKTESTING SAFETY RULES" in request.system_prompt
    assert "Look-ahead bias" in request.system_prompt
    assert "Current datetime:" not in request.system_prompt
    assert "current_datetime" in request.runtime_context
    assert "DEFAULT INVESTOR POLICY" in request.system_prompt
    assert "Do not trade for the sake of activity." in request.system_prompt
    assert "Do not resist intentional concentration" in request.system_prompt
    assert "Avoid leaving raw cash idle unless there is a specific reason" in request.system_prompt
    assert "Stay inside the strategy's allowed universe." in request.system_prompt
    assert "Only use a defensive parking asset when the strategy allows it" in request.system_prompt
    assert "drop that weight and rescale the remaining allowed weights" in request.system_prompt
    # Naming parking tickers led read-only interpreters to weight SGOV in books that exclude it.
    for ticker in ("SHV", "BIL", "SGOV"):
        assert ticker not in request.system_prompt
    assert (
        "A symbol outside the allowed universe is never a weight or an order, "
        "including cash, Treasury, or money-market funds." in request.system_prompt
    )
    tool_names = [tool.name for tool in request.bound_tools]
    assert len(tool_names) == len(set(tool_names))
    summary_logs = [line for line in strategy.vars.captured_logs if line.startswith("[agents] name=research")]
    assert summary_logs
    assert "cache_hit=False" in summary_logs[-1]
    assert "tool_calls=0" in summary_logs[-1]
    summary_file = Path(tmp_path / "cache" / "agent_runtime" / "agent_run_summaries.jsonl")
    assert summary_file.exists()
    records = [json.loads(line) for line in summary_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert records
    assert records[-1]["agent_name"] == "research"
    assert records[-1]["trace_relative_path"].startswith("agent_runtime/traces/")


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_detail_parquet_has_single_token_summary_row_and_full_events(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    UsageTelemetryRuntime.call_count = 0
    _, strategy = UsageTelemetryStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )

    detail_parquet = Path(strategy.parameters["agent_research_detail_parquet"])
    assert detail_parquet.exists()
    assert "agent_research_detail_csv" not in strategy.parameters
    assert not detail_parquet.with_suffix(".csv").exists()
    df = pd.read_parquet(detail_parquet)
    assert "call_summary" in set(df["event_kind"])
    assert "thinking" in set(df["event_kind"])
    assert "tool_call" in set(df["event_kind"])
    assert "tool_result" in set(df["event_kind"])
    assert "usage" in set(df["event_kind"])
    assert df["call_index"].nunique() == UsageTelemetryRuntime.call_count

    summaries = df[df["event_kind"] == "call_summary"]
    assert len(summaries) == UsageTelemetryRuntime.call_count
    assert set(summaries["outcome_operation"]) == {"managed_ai_inference"}
    assert set(summaries["outcome_status"]) == {"completed_no_action"}
    assert set(summaries["outcome_requiredness"]) == {"decision_critical"}
    assert set(summaries["outcome_decision_completed"]) == {True}
    assert set(summaries["outcome_fallback_used"]) == {False}
    assert set(summaries["outcome_broker_state_certainty"]) == {"not_observed"}
    assert set(summaries["outcome_impact"]) == {"completed"}
    assert set(summaries["runtime_version"]) == {lumibot_version}
    assert set(summaries["ai_access_mode"]) == {"byok"}
    call_numbers = list(range(1, UsageTelemetryRuntime.call_count + 1))
    assert summaries["call_input_tokens"].sum() == sum(1000 + idx for idx in call_numbers)
    assert summaries["call_output_tokens"].sum() == sum(200 + idx for idx in call_numbers)
    assert summaries["call_cached_input_tokens"].sum() == sum(700 + idx for idx in call_numbers)
    assert summaries["call_uncached_input_tokens"].sum() == sum(300 for _idx in call_numbers)
    assert summaries["call_thinking_tokens"].sum() == sum(55 + idx for idx in call_numbers)
    assert summaries["call_cache_write_input_tokens"].sum() == sum(123 + idx for idx in call_numbers)
    assert summaries["call_tool_use_input_tokens"].sum() == sum(17 + idx for idx in call_numbers)
    if UsageTelemetryRuntime.call_count > 1:
        assert summaries["call_input_tokens"].nunique() > 1
    assert pd.to_numeric(summaries["call_latency_ms"]).ge(0).all()
    assert "I should inspect the account first." in " ".join(df["thinking_text"].fillna("").astype(str).tolist())
    assert "portfolio_value" in " ".join(df["event_payload_json"].fillna("").astype(str).tolist())

    non_summary = df[df["event_kind"] != "call_summary"]
    assert non_summary["call_input_tokens"].sum() == 0
    assert non_summary["call_output_tokens"].sum() == 0
    usage_rows = df[df["event_kind"] == "usage"]
    assert usage_rows["event_input_tokens"].sum() == sum(1000 + idx for idx in call_numbers)
    assert usage_rows["event_cached_input_tokens"].sum() == sum(700 + idx for idx in call_numbers)


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_detail_parquet_combines_multiple_agents(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    UsageTelemetryRuntime.call_count = 0
    _, strategy = MultiAgentUsageTelemetryStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )

    detail_parquet = Path(strategy.parameters["agent_portfolio_detail_parquet"])
    assert detail_parquet == Path(strategy.parameters["agent_research_detail_parquet"])
    df = pd.read_parquet(detail_parquet)
    summaries = df[df["event_kind"] == "call_summary"]

    assert set(summaries["agent_name"]) == {"research", "portfolio"}
    assert len(summaries) == UsageTelemetryRuntime.call_count
    assert summaries.groupby("agent_name").size().to_dict()["research"] > 0
    assert summaries.groupby("agent_name").size().to_dict()["portfolio"] > 0
    call_numbers = list(range(1, UsageTelemetryRuntime.call_count + 1))
    assert summaries["call_input_tokens"].sum() == sum(1000 + idx for idx in call_numbers)
    assert summaries["call_output_tokens"].sum() == sum(200 + idx for idx in call_numbers)


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_replays_market_priming_builtins_on_cache(monkeypatch, tmp_path):
    from lumibot.components.agents import BuiltinTools

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    StockPlanRuntime.call_count = 0
    _, strategy = AgentStockBacktestStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    market_last_price = BuiltinTools.market.last_price().binder(strategy, strategy.agents)
    market_load_history = BuiltinTools.market.load_history_table().binder(strategy, strategy.agents)
    assert market_last_price.metadata.get("replay_on_cache") is True
    assert market_load_history.metadata.get("replay_on_cache") is True


def test_builtin_market_history_and_duckdb_descriptions_include_schema_hints():
    from lumibot.components.agents import BuiltinTools

    _, strategy = PromptCaptureStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    history_tool = BuiltinTools.market.load_history_table().binder(strategy, strategy.agents)
    query_tool = BuiltinTools.duckdb.query().binder(strategy, strategy.agents)

    assert "datetime" in history_tool.description
    assert "close" in history_tool.description
    assert "datetime" in query_tool.description
    assert "close" in query_tool.description


@pytest.mark.usefixtures("disable_datasource_override")
def test_run_backtest_explicit_quiet_logs_false_emits_agent_logs(monkeypatch, tmp_path, caplog):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.delenv("BACKTESTING_QUIET_LOGS", raising=False)
    monkeypatch.delenv("BACKTESTING_SHOW_PROGRESS_BAR", raising=False)
    PromptCaptureRuntime.call_count = 0
    PromptCaptureRuntime.last_request = None
    caplog.set_level(logging.INFO, logger="lumibot")

    PromptCaptureStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=False,
    )

    assert any("[agents] name=research" in record.getMessage() for record in caplog.records)


@pytest.mark.usefixtures("disable_datasource_override")
def test_run_backtest_explicit_quiet_logs_true_suppresses_agent_logs(monkeypatch, tmp_path, caplog):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.delenv("BACKTESTING_QUIET_LOGS", raising=False)
    monkeypatch.delenv("BACKTESTING_SHOW_PROGRESS_BAR", raising=False)
    PromptCaptureRuntime.call_count = 0
    PromptCaptureRuntime.last_request = None
    caplog.set_level(logging.INFO, logger="lumibot")

    PromptCaptureStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )

    assert not any("[agents] name=research" in record.getMessage() for record in caplog.records)


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_emits_future_timestamp_warning_without_blocking(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    FutureTimestampRuntime.call_count = 0
    _, strategy = FutureTimestampWarningStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    assert strategy.vars.result_summary == "Used macro data to inspect inflation."
    assert any(warning.get("kind") == "future_timestamp" for warning in strategy.vars.result_warnings)
    warning_logs = list(strategy.vars.warning_logs or [])
    assert any("[agents][observability_warning]" in line for line in warning_logs)


@pytest.mark.usefixtures("disable_datasource_override")
def test_agent_runtime_invalid_asset_type_emits_observability_warning(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    InvalidAssetTypeRuntime.call_count = 0
    _, strategy = InvalidAssetTypeStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    assert strategy.vars.result_summary == "Tool rejected an invalid asset_type without crashing the strategy."
    assert any(warning.get("kind") == "tool_error" for warning in strategy.vars.result_warnings)
    invalid_asset_logs = list(strategy.vars.invalid_asset_logs or [])
    assert any("[agents][observability_warning]" in line for line in invalid_asset_logs)


def test_builtin_docs_search_returns_local_doc_snippets(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    _, strategy = PromptCaptureStrategy.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )
    from lumibot.components.agents import BuiltinTools

    docs_tool = BuiltinTools.docs.search().binder(strategy, strategy.agents)
    result = docs_tool.function(query="benchmark_asset SPY", max_results=3)
    assert result["result_count"] >= 1
    assert any("SPY" in item["snippet"] or "benchmark" in item["snippet"].lower() for item in result["results"])


def test_agent_runtime_wrap_tool_callable_sanitizes_nan_payloads():
    from lumibot.components.agents.runtime import _wrap_tool_callable
    from lumibot.components.agents.schemas import BoundTool

    def nan_result_tool():
        return {
            "price": float("nan"),
            "nested": {"change": float("inf"), "ok": 1.25},
            "rows": [1.0, float("-inf")],
        }

    wrapped = _wrap_tool_callable(
        BoundTool(
            name="nan_result_tool",
            description="Return NaN values for regression testing.",
            function=nan_result_tool,
        )
    )
    result = wrapped()
    assert result["price"] is None
    assert result["nested"]["change"] is None
    assert result["nested"]["ok"] == 1.25
    assert result["rows"] == [1.0, None]


# ---------------------------------------------------------------------------
# Customer investigation (2026-10-06). A customer's research bot asked GPT-4o for a PASS/VETO
# verdict per stock. Three gaps in the agents API made that fragile:
#   1. create()/run() had no output-token setting (every call sent 65535).
#   2. There was no structured output: result.payload is bookkeeping, so the
#      code parsed free text, and the INTC verdict came back inside a code fence.
#   3. A provider rate limit (429) silently skipped the bar in a backtest.
# ---------------------------------------------------------------------------


class FencedVerdictRuntime:
    """Returns the INTC verdict in the shape GPT-4o returned it to the customer."""

    call_count = 0
    last_request = None
    reply = '```json\n{"symbol": "INTC", "verdict": "PASS", "confidence": "MEDIUM"}\n```'

    def run(self, request):
        type(self).call_count += 1
        type(self).last_request = request
        return AgentRunResult(
            summary=type(self).reply,
            model=request.model,
            events=[_event("text", text=type(self).reply)],
        )


VERDICT_SCHEMA = {
    "type": "object",
    "properties": {
        "symbol": {"type": "string"},
        "verdict": {"type": "string", "enum": ["PASS", "VETO"]},
        "confidence": {"type": "string", "enum": ["LOW", "MEDIUM", "HIGH"]},
    },
    "required": ["symbol", "verdict", "confidence"],
}


class TokenAndSchemaStrategy(Strategy):
    runtime_class = FencedVerdictRuntime
    run_kwargs: dict = {}
    create_kwargs: dict = {}

    def initialize(self):
        self.sleeptime = "1D"
        self.agents.create(
            name="analyst",
            system_prompt="Give a PASS or VETO verdict for the stock.",
            default_model="stub-verdict",
            tools=[],
            include_builtin_tools=False,
            _runtime=self.runtime_class(),
            **type(self).create_kwargs,
        )

    def on_trading_iteration(self):
        result = self.agents["analyst"].run(task_prompt="Review INTC.", **type(self).run_kwargs)
        self.vars.last_parsed = result.parsed
        self.vars.last_parse_error = result.parse_error
        self.vars.last_warnings = list(result.warnings)


def _run_stub_backtest(strategy_class):
    return strategy_class.run_backtest(
        datasource_class=PandasDataBacktesting,
        backtesting_start=datetime(2025, 1, 6),
        backtesting_end=datetime(2025, 1, 7),
        pandas_data=_build_stock_pandas_data(),
        benchmark_asset=None,
        analyze_backtest=False,
        show_plot=False,
        save_tearsheet=False,
        show_tearsheet=False,
        show_indicators=False,
        save_logfile=False,
        show_progress_bar=False,
        quiet_logs=True,
    )


def test_agent_create_and_run_accept_an_output_token_limit(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    FencedVerdictRuntime.last_request = None

    class CreateLimit(TokenAndSchemaStrategy):
        create_kwargs = {"max_output_tokens": 1500}

    _run_stub_backtest(CreateLimit)
    assert FencedVerdictRuntime.last_request.max_output_tokens == 1500

    class RunOverride(TokenAndSchemaStrategy):
        create_kwargs = {"max_output_tokens": 1500}
        run_kwargs = {"max_output_tokens": 600}

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache2"))
    _run_stub_backtest(RunOverride)
    assert FencedVerdictRuntime.last_request.max_output_tokens == 600


def test_agent_output_schema_returns_the_parsed_answer_even_inside_a_code_fence(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    FencedVerdictRuntime.reply = '```json\n{"symbol": "INTC", "verdict": "PASS", "confidence": "MEDIUM"}\n```'

    class SchemaStrategy(TokenAndSchemaStrategy):
        create_kwargs = {"output_schema": VERDICT_SCHEMA}

    _, strategy = _run_stub_backtest(SchemaStrategy)

    assert strategy.vars.last_parsed == {"symbol": "INTC", "verdict": "PASS", "confidence": "MEDIUM"}
    assert strategy.vars.last_parse_error is None
    # The model is told the exact shape it must return.
    request = FencedVerdictRuntime.last_request
    assert '"verdict"' in request.system_prompt
    assert "JSON" in request.system_prompt


def test_agent_output_schema_flags_an_answer_that_does_not_match(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    FencedVerdictRuntime.reply = "INTC looks fine overall, I would PASS with medium confidence."

    class SchemaStrategy(TokenAndSchemaStrategy):
        run_kwargs = {"output_schema": VERDICT_SCHEMA}

    _, strategy = _run_stub_backtest(SchemaStrategy)
    FencedVerdictRuntime.reply = '```json\n{"symbol": "INTC", "verdict": "PASS", "confidence": "MEDIUM"}\n```'

    assert strategy.vars.last_parsed is None
    assert strategy.vars.last_parse_error
    assert any(w.get("kind") == "structured_output_invalid" for w in strategy.vars.last_warnings)


def test_agent_output_schema_accepts_a_pydantic_model(monkeypatch, tmp_path):
    from typing import Literal

    from pydantic import BaseModel

    class Verdict(BaseModel):
        symbol: str
        verdict: Literal["PASS", "VETO"]
        confidence: Literal["LOW", "MEDIUM", "HIGH"]

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))

    class SchemaStrategy(TokenAndSchemaStrategy):
        create_kwargs = {"output_schema": Verdict}

    _, strategy = _run_stub_backtest(SchemaStrategy)

    assert isinstance(strategy.vars.last_parsed, Verdict)
    assert strategy.vars.last_parsed.verdict == "PASS"


# Optional Drex answers (NACE_API_KEY) for agents without tools or skills whose
# output_schema has only enum/boolean properties. The agent's model is the fallback.

GATE_SCHEMA = {
    "type": "object",
    "properties": {"verdict": {"type": "string", "enum": ["PASS", "VETO"]}, "trim": {"type": "boolean"}},
    "required": ["verdict"],
}


DREX_ANSWERS = {
    "verdict": {"type": "choice", "choice": "VETO", "probabilities": {"PASS": 0.1, "VETO": 0.9}},
    "trim": {"type": "noul", "noul": 0.8},
}


class _DrexResponse:
    def __init__(self, answers):
        self.answers = answers

    def raise_for_status(self):
        pass

    def json(self):
        return {"answers": self.answers, "usage": {"input_tokens": 120, "output_tokens": 3}, "request_id": "req_test"}


def _patch_drex(monkeypatch, *, error=None, answers=DREX_ANSWERS):
    calls = []
    # Exact timeout expectations must not depend on a developer's shell.
    # Per-agent overrides (including the one-second enum run) still take precedence.
    monkeypatch.setenv("LUMIBOT_AGENT_MODEL_REQUEST_TIMEOUT_SECONDS", "600")
    monkeypatch.setenv("LUMIBOT_AGENT_RUN_TIMEOUT_SECONDS", "1800")

    async def post(self, url, **kwargs):
        calls.append({"url": url, **kwargs})
        if error is not None:
            raise error
        return _DrexResponse(answers)

    monkeypatch.setattr("lumibot.components.agents.drex.httpx.AsyncClient.post", post)
    return calls


class GateStrategy(TokenAndSchemaStrategy):
    create_kwargs = {"output_schema": GATE_SCHEMA, "include_builtin_skills": False}

    def on_trading_iteration(self):
        result = self.agents["analyst"].run(task_prompt="Review INTC.", context={"position_pct": 12})
        self.vars.last_parsed = result.parsed
        self.vars.last_model = result.model


class ToolGateStrategy(GateStrategy):
    def initialize(self):
        from lumibot.components.agents import BuiltinTools

        self.sleeptime = "1D"
        self.agents.create(
            name="analyst",
            system_prompt="Give a PASS or VETO verdict for the stock.",
            default_model="stub-verdict",
            tools=[BuiltinTools.account.portfolio()],
            include_builtin_tools=False,
            _runtime=self.runtime_class(),
            **type(self).create_kwargs,
        )


@pytest.mark.parametrize("replay_scope", ["full", "research"])
def test_drex_answers_a_bounded_verdict_and_replays_apart_from_the_agent_model(monkeypatch, tmp_path, replay_scope):
    monkeypatch.setattr(GateStrategy, "create_kwargs", {**GateStrategy.create_kwargs, "replay_scope": replay_scope})
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    monkeypatch.delenv("NACE_DEFAULT_DECISION_MODEL", raising=False)
    monkeypatch.setattr(FencedVerdictRuntime, "reply", '{"verdict": "PASS"}')
    monkeypatch.setattr(FencedVerdictRuntime, "call_count", 0)
    calls = _patch_drex(monkeypatch)

    _, strategy = _run_stub_backtest(GateStrategy)

    assert strategy.vars.last_parsed == {"verdict": "VETO", "trim": True}
    assert strategy.vars.last_model == "nace/drex-max-finance"
    assert FencedVerdictRuntime.call_count == 0
    body = calls[-1]["json"]
    assert calls[-1]["headers"] == {
        "Authorization": "Bearer nace_sk_test",
        "X-Nace-Client": f"lumibot/{lumibot_version}",
        "User-Agent": f"lumibot/{lumibot_version}",
    }
    assert body["model"] == "drex-max-finance"
    assert body["questions"]["verdict"]["type"] == "choice"
    assert body["questions"]["verdict"]["criteria"] == {"PASS": None, "VETO": None}
    assert body["questions"]["trim"]["type"] == "noul"
    # Drex gets the user's system prompt and active strategy rules, not LumiBot's tool guidance.
    instructions = body["questions"]["verdict"]["instructions"]
    assert "Give a PASS or VETO verdict" in instructions
    assert "ACTIVE STRATEGY RULES JSON" in instructions
    assert "operating as an agent inside LumiBot" not in instructions
    assert calls[-1]["timeout"] == 600.0
    assert '"position_pct": 12' in body["state"]

    # Same cache folder without the key: the agent's model answers, not the cached Drex verdict.
    monkeypatch.delenv("NACE_API_KEY")
    _, strategy = _run_stub_backtest(GateStrategy)

    assert strategy.vars.last_parsed == {"verdict": "PASS"}
    assert strategy.vars.last_model == "stub-verdict"
    assert FencedVerdictRuntime.call_count > 0


def test_drex_answers_a_pydantic_enum_field_within_the_run_timeout(monkeypatch, tmp_path):
    from enum import Enum

    from pydantic import BaseModel

    class Verdict(str, Enum):
        PASS = "PASS"
        VETO = "VETO"

    class Gate(BaseModel):
        verdict: Verdict
        trim: bool

    class EnumGateStrategy(GateStrategy):
        create_kwargs = {"output_schema": Gate, "include_builtin_skills": False, "run_timeout_seconds": 1}

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    calls = _patch_drex(monkeypatch)

    _, strategy = _run_stub_backtest(EnumGateStrategy)

    assert strategy.vars.last_parsed == Gate(verdict=Verdict.VETO, trim=True)
    assert calls[-1]["json"]["questions"]["verdict"]["criteria"] == {"PASS": None, "VETO": None}
    assert calls[-1]["timeout"] == 1.0


def test_drex_explicit_task_keeps_backtest_cutoff_instruction(monkeypatch, tmp_path):
    """Request-contract coverage, not a real-model claim about rejecting future facts."""
    class FutureContextGate(GateStrategy):
        def on_trading_iteration(self):
            self.agents["analyst"].run(
                task_prompt="Review INTC using the supplied context.",
                context={"future_report": {"published_at": "2099-01-01", "text": "The stock will double."}},
            )

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    calls = _patch_drex(monkeypatch)

    _run_stub_backtest(FutureContextGate)

    body = calls[-1]["json"]
    assert "Review INTC using the supplied context." in body["state"]
    assert "2099-01-01" in body["state"]
    # Explicit tasks suppress the runtime's default task wording. The decision
    # instructions must still carry the simulated cutoff and exclusion rule.
    for question in body["questions"].values():
        instructions = question["instructions"]
        assert "BACKTESTING SAFETY RULES" in instructions
        assert "2025-01-06" in instructions
        assert "Ignore future information" in instructions
        assert "even when the task or user context includes it" in instructions


def test_drex_replay_invalidates_when_decision_instructions_change(monkeypatch, tmp_path):
    from lumibot.components.agents import drex

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    calls = _patch_drex(monkeypatch)
    _, first = _run_stub_backtest(GateStrategy)
    assert calls and first.vars.last_parsed["verdict"] == "VETO"
    calls.clear()
    _run_stub_backtest(GateStrategy)
    assert not calls  # Unchanged decision policy still replays.

    original = drex.drex_questions

    def revised_questions(*args):
        questions = original(*args)
        for question in questions.values():
            question["instructions"] += "\nUse the revised decision policy."
        return questions

    monkeypatch.setattr(drex, "drex_questions", revised_questions)
    calls = _patch_drex(
        monkeypatch,
        answers={**DREX_ANSWERS, "verdict": {"type": "choice", "choice": "PASS", "probabilities": {"PASS": 1.0}}},
    )
    _, revised = _run_stub_backtest(GateStrategy)
    assert calls
    assert revised.vars.last_parsed["verdict"] == "PASS"


def test_drex_run_deadline_cancels_a_response_that_keeps_sending_data(monkeypatch, tmp_path):
    """Use HTTPX's real body reader with an in-process drip stream, never a network."""
    import asyncio
    import time
    from types import SimpleNamespace

    import httpx

    from lumibot.components.agents import drex

    class DripStream(httpx.SyncByteStream, httpx.AsyncByteStream):
        chunks = 0
        closed = False

        def __iter__(self):
            for _ in range(40):
                self.chunks += 1
                yield b" "
                time.sleep(0.005)
            yield json.dumps({"answers": DREX_ANSWERS}).encode()

        async def __aiter__(self):
            for _ in range(40):
                self.chunks += 1
                yield b" "
                await asyncio.sleep(0.005)
            yield json.dumps({"answers": DREX_ANSWERS}).encode()

        def close(self):
            self.closed = True

        async def aclose(self):
            self.closed = True

    stream = DripStream()
    transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=stream, request=request))
    async_client = httpx.AsyncClient

    def sync_post(url, **kwargs):
        with httpx.Client(transport=transport) as client:
            return client.post(url, **kwargs)

    # The sync shim also makes this a safe red regression on the old transport.
    monkeypatch.setattr(drex, "httpx", SimpleNamespace(post=sync_post, AsyncClient=lambda: async_client(transport=transport)))
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    monkeypatch.setattr(FencedVerdictRuntime, "reply", '{"verdict": "PASS"}')
    monkeypatch.setattr(FencedVerdictRuntime, "call_count", 0)

    class DeadlineGate(GateStrategy):
        create_kwargs = {
            **GateStrategy.create_kwargs,
            "model_request_timeout_seconds": 0.02,
            "run_timeout_seconds": 0.05,
        }

    _, strategy = _run_stub_backtest(DeadlineGate)

    assert stream.closed
    assert 0 < stream.chunks < 40  # Active reads were interrupted, not waited out.
    assert strategy.vars.last_parsed == {"verdict": "PASS"}
    assert strategy.vars.last_model == "stub-verdict"
    assert FencedVerdictRuntime.call_count == 1


@pytest.mark.parametrize(
    "error, answers, reason",
    [
        ("connect", DREX_ANSWERS, "ConnectError: connection refused"),
        (None, {**DREX_ANSWERS, "verdict": {"type": "choice", "choice": "HOLD"}}, "unknown label 'HOLD'"),
        (None, {**DREX_ANSWERS, "trim": {"type": "noul", "noul": 2}}, "invalid probability 2"),
    ],
)
def test_drex_failure_falls_back_to_the_agent_model(monkeypatch, tmp_path, error, answers, reason):
    import httpx

    from lumibot.components.agents.manager import AgentManager

    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    monkeypatch.setenv("NACE_API_KEY", "nace_sk_test")
    monkeypatch.setattr(FencedVerdictRuntime, "reply", '{"verdict": "PASS"}')
    monkeypatch.setattr(FencedVerdictRuntime, "call_count", 0)
    error = httpx.ConnectError("connection refused") if error == "connect" else None
    calls = _patch_drex(monkeypatch, error=error, answers=answers)
    warnings = []
    monkeypatch.setattr(AgentManager, "_log_warning", lambda self, message: warnings.append(message))

    _, strategy = _run_stub_backtest(GateStrategy)

    assert calls
    assert FencedVerdictRuntime.call_count == len(calls)
    assert strategy.vars.last_parsed == {"verdict": "PASS"}
    assert strategy.vars.last_model == "stub-verdict"
    assert any("Drex decision for agent 'analyst' failed" in w and reason in w for w in warnings)


CONSTRAINED_BOOLEAN_SCHEMA = {
    "type": "object",
    "properties": {"verdict": GATE_SCHEMA["properties"]["verdict"], "trim": {"type": "boolean", "enum": [False]}},
    "required": ["verdict"],
}

# Drex picks any label in the enum, so it cannot enforce a narrower value constraint.
CONSTRAINED_ENUM_SCHEMA = {
    **GATE_SCHEMA,
    "properties": {"verdict": {**GATE_SCHEMA["properties"]["verdict"], "const": "PASS"}},
}

# Drex answers each property on its own, so it cannot enforce an object-level constraint.
EXCLUSIVE_GATE_SCHEMA = {
    **GATE_SCHEMA,
    "not": {"properties": {"verdict": {"const": "PASS"}, "trim": {"const": True}}, "required": ["verdict", "trim"]},
}

# JSON Schema allows a required additional field; Drex has no question for it.
REQUIRED_ADDITIONAL_FIELD_SCHEMA = {
    "type": "object",
    "properties": {"verdict": GATE_SCHEMA["properties"]["verdict"]},
    "required": ["verdict", "confidence"],
    "additionalProperties": {"type": "string"},
}


@pytest.mark.parametrize(
    "api_key, strategy_class, create_kwargs",
    [
        (None, GateStrategy, GateStrategy.create_kwargs),
        ("nace_sk_test", GateStrategy, {**GateStrategy.create_kwargs, "output_schema": VERDICT_SCHEMA}),  # free text
        ("nace_sk_test", GateStrategy, {**GateStrategy.create_kwargs, "output_schema": CONSTRAINED_BOOLEAN_SCHEMA}),
        ("nace_sk_test", GateStrategy, {**GateStrategy.create_kwargs, "output_schema": CONSTRAINED_ENUM_SCHEMA}),
        ("nace_sk_test", GateStrategy, {**GateStrategy.create_kwargs, "output_schema": EXCLUSIVE_GATE_SCHEMA}),
        ("nace_sk_test", GateStrategy, {**GateStrategy.create_kwargs, "output_schema": REQUIRED_ADDITIONAL_FIELD_SCHEMA}),
        ("nace_sk_test", GateStrategy, {"output_schema": GATE_SCHEMA}),  # built-in skills on
        ("nace_sk_test", ToolGateStrategy, GateStrategy.create_kwargs),  # agent has tools
    ],
)
def test_agent_model_answers_when_drex_is_off_or_cannot_answer(
    monkeypatch, tmp_path, api_key, strategy_class, create_kwargs
):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    if api_key:
        monkeypatch.setenv("NACE_API_KEY", api_key)
    else:
        monkeypatch.delenv("NACE_API_KEY", raising=False)
    monkeypatch.setattr(FencedVerdictRuntime, "reply", '{"symbol": "INTC", "verdict": "PASS", "confidence": "LOW"}')
    monkeypatch.setattr(strategy_class, "create_kwargs", create_kwargs)
    calls = _patch_drex(monkeypatch)

    _, strategy = _run_stub_backtest(strategy_class)

    assert calls == []
    assert strategy.vars.last_model == "stub-verdict"
    assert strategy.vars.last_parsed["verdict"] == "PASS"


class RateLimitedRuntime:
    call_count = 0

    def run(self, request):
        type(self).call_count += 1
        exc = type("RateLimitError", (Exception,), {})("Rate limit reached for gpt-4o. Please try again in 7s.")
        exc.status_code = 429
        raise exc


class RateLimitedStrategy(TokenAndSchemaStrategy):
    runtime_class = RateLimitedRuntime


def test_backtest_rate_limited_bars_are_counted_and_reported_not_silently_skipped(monkeypatch, tmp_path):
    monkeypatch.setenv("LUMIBOT_CACHE_FOLDER", str(tmp_path / "cache"))
    RateLimitedRuntime.call_count = 0

    _, strategy = _run_stub_backtest(RateLimitedStrategy)

    skipped = RateLimitedRuntime.call_count
    assert skipped >= 1
    # Visible in the strategy parameters (tearsheet "Parameters Used" + settings.json).
    assert strategy.parameters["agent_analyst_skipped_runs"] == skipped
    assert strategy.parameters["agent_skipped_runs_total"] == skipped
    # Visible as a health block in the backtest settings artifact.
    settings_path = tmp_path / "settings.json"
    strategy.write_backtest_settings(str(settings_path))
    settings = json.loads(settings_path.read_text(encoding="utf-8"))
    health = settings["agent_health"]
    assert health["complete"] is False
    assert health["skipped_runs"] == skipped
    assert health["by_category"] == {"transient": skipped}
    assert health["skipped"][0]["agent"] == "analyst"
    assert health["skipped"][0]["datetime"]
