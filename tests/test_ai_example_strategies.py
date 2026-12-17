"""Guards that keep the AI example strategies short and easy to follow.

On 2026-09-23 the examples grew a shared helper, ``example_strategies/agent_cycle.py``,
and a test that forced every example through it. Every example then ran five
agents (researcher, bull, bear, interpreter, trader), hid its trading rules in
the helper, and the Pelosi bot read three hard-coded PDFs that could never show
a new trade. Rob asked for the opposite: only LumiBot imports, short files, data
from a live website or API, and agents that fit the strategy. The number of
agents is not fixed (Rob, 2026-09-29): Citadel runs pods in parallel, Pelosi can
split lookup, rebalance planning, and trading. What is never allowed is bull and
bear agents bolted onto a strategy that is not a debate.
"""

import ast
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from lumibot.strategies._strategy import Vars
from tests.test_agent_attention_lifecycle import (
    example as attention_example, start_setup as start_attention_setup, AIIronCondorStrategy,
    AIBullCallSpreadStrategy, AICallStockReplacementStrategy,
)

ATTENTION_CLASSES = {AIIronCondorStrategy, AIBullCallSpreadStrategy, AICallStockReplacementStrategy}

EXAMPLES = Path(__file__).resolve().parents[1] / "lumibot" / "example_strategies"

# file -> (class, agent names in run order, agents that may browse the web)
REBUILT = {
    "ai_nancy_pelosi_trading_bot.py": ("NancyPelosiTradingBot", ["researcher", "trader"], {"researcher"}),
    "ai_nancy_pelosi_copy_trading_bot.py": (
        "NancyPelosiCopyTradingBot", ["researcher", "trader"], {"researcher"}
    ),
    "ai_insider_trading_bot.py": ("InsiderTradingBot", ["researcher", "trader"], set()),
    "ai_fear_and_greed_trading_bot.py": ("FearAndGreedTradingBot", ["researcher", "trader"], {"researcher"}),
    "ai_iron_condor.py": ("AIIronCondorStrategy", ["researcher", "trader"], {"researcher"}),
    "ai_bull_call_spread.py": ("AIBullCallSpreadStrategy", ["researcher", "trader"], {"researcher"}),
    "ai_call_stock_replacement.py": ("AICallStockReplacementStrategy", ["researcher", "trader"], {"researcher"}),
    "ai_credit_spread.py": ("AICreditSpreadStrategy", ["researcher", "trader"], set()),
    "ai_0dte_options_trading_bot.py": ("ZeroDTEOptionsTradingBot", ["researcher", "trader"], set()),
    "ai_vwap.py": ("AIVWAPStrategy", ["researcher", "trader"], set()),
    "ai_opening_range_breakout.py": ("AIOpeningRangeBreakoutStrategy", ["researcher", "trader"], set()),
    "ai_trading_team_warren_buffett_value.py": (
        "AITradingTeamWarrenBuffettValueStrategy", ["researcher", "trader"], set()
    ),
    "ai_trading_team_bill_ackman_concentrated.py": (
        "AITradingTeamBillAckmanConcentratedStrategy", ["researcher", "trader"], set()
    ),
    "ai_trading_team_bull_bear_large_cap_stocks.py": (
        "AITradingTeamBullBearLargeCapStocksStrategy", ["researcher", "bull", "bear", "trader"], set()
    ),
    "ai_trading_team_bull_bear_leveraged_etf.py": (
        "AITradingTeamBullBearLeveragedETFStrategy", ["researcher", "bull", "bear", "trader"], set()
    ),
    "ai_diamonds_in_the_rough.py": (
        "DiamondsInTheRoughStrategy", ["researcher", "trader"], {"researcher"}
    ),
    "ai_weekly_investor_views_vidiq.py": (
        "WeeklyInvestorViewsVidIQStrategy", ["researcher", "trader"], {"researcher"}
    ),
    "ai_model_arena.py": (
        "AIModelArenaStrategy", ["researcher", "trader"], {"researcher"}
    ),
    "ai_kalshi_prediction_bot.py": (
        "KalshiAIPredictionBot", ["researcher", "trader"], {"researcher"}
    ),
}
# Older one-agent demos, rebuilt 2026-09-29 on LumiBot's generic tools (they
# used to hand-write their own FRED, price, and news tools with requests).
REBUILT.update({
    "agent_m2_liquidity.py": ("M2LiquidityStrategy", ["trader"], set()),
    "agent_m2_liquidity_openai.py": ("M2LiquidityOpenAIStrategy", ["trader"], set()),
    "agent_m2_liquidity_anthropic.py": ("M2LiquidityAnthropicStrategy", ["trader"], set()),
    "agent_m2_liquidity_grok.py": ("M2LiquidityGrokStrategy", ["trader"], set()),
    "agent_macro_risk.py": ("MacroRiskStrategy", ["trader"], set()),
    "agent_momentum_allocator.py": ("MomentumAllocatorStrategy", ["trader"], set()),
    "agent_news_sentiment.py": ("NewsSentimentStrategy", ["trader"], set()),
    "agent_alpaca_news_builtin.py": ("AlpacaNewsBuiltinStrategy", ["trader"], set()),
    "agent_discretionary.py": ("DiscretionaryTraderStrategy", ["trader"], set()),
})
BULL_BEAR_FILES = {"ai_trading_team_bull_bear_large_cap_stocks.py", "ai_trading_team_bull_bear_leveraged_etf.py"}

# Copyable Citadel and Ray Dalio sources match the published Luna revisions;
# historical paper results retain their original model attribution.
# tests/test_public_docs_community_links.py checks the saved source hashes.
MARKETPLACE_COPIES = {
    "ai_trading_team_citadel_sector_pods.py",
    "ai_trading_team_citadel_sector_pods_leveraged.py",
    "ai_trading_team_ray_dalio_idea_meritocracy.py",
    "ai_trading_team_ray_dalio_idea_meritocracy_leveraged.py",
}


def _tree(name: str) -> ast.Module:
    return ast.parse((EXAMPLES / name).read_text())


def _created_agents(name: str) -> list[dict]:
    agents = []
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "self.agents.create":
            # Only the name and permission flags matter here; prompts may be any expression.
            agents.append(
                {kw.arg: ast.literal_eval(kw.value) for kw in node.keywords
                 if kw.arg in {"name", "allow_trading", "allow_network"}}
            )
    return agents


# External remote MCP server examples use LumiBot's built-in MCPServer client
# rather than hand-written custom Python tools.
MCP_SERVER_EXAMPLES = {"ai_weekly_investor_views_vidiq.py"}


def test_no_ai_example_writes_its_own_tools():
    # Rob, 2026-09-29: examples show off LumiBot's generic tools. A tool written
    # for one example (or one website) is never allowed, in the example or in core.
    for path in [*EXAMPLES.glob("ai_*.py"), *EXAMPLES.glob("agent_*.py")]:
        source = path.read_text()
        banned_tokens = ("@agent_tool", "agent_tool(", "import requests")
        if path.name not in MCP_SERVER_EXAMPLES:
            banned_tokens = (*banned_tokens, "mcp_servers=")
        for banned in banned_tokens:
            assert banned not in source, (path.name, banned)
        # Ban custom tools=[...] keyword arguments (without colliding with MCPServer's exposed_tools=[...]).
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    assert kw.arg != "tools", (path.name, "tools=")


def test_no_ai_example_imports_example_helpers():
    for path in [*EXAMPLES.glob("ai_*.py"), *EXAMPLES.glob("agent_*.py")]:
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("lumibot.example_strategies"), path.name
            if isinstance(node, ast.Import):
                assert not any(alias.name.startswith("lumibot.example_strategies") for alias in node.names), path.name
    assert not (EXAMPLES / "agent_cycle.py").exists()
    assert not (EXAMPLES / "agent_rules").exists()


@pytest.mark.parametrize("name", sorted(REBUILT))
def test_rebuilt_example_imports_only_lumibot_and_keeps_runtime_wiring(name):
    source = (EXAMPLES / name).read_text()
    # Prompt wrapping is not Python decision-making. Ownership and lifecycle
    # behavior have separate checks; the user's line estimate is not a cap.
    modules = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom):
            modules.add(node.module)
            if node.module == "lumibot.entities":
                assert {alias.name for alias in node.names} == {"TradingFee"}, (name, node.names)
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
    allowed_modules = {
        "datetime", "lumibot.strategies", "lumibot.backtesting", "lumibot.credentials",
        "lumibot.entities",
    }
    if name in MCP_SERVER_EXAMPLES:
        allowed_modules.add("lumibot.components.agents")
    assert modules <= allowed_modules, (name, modules)
    for banned in ("rules_path", "os.environ", "budget=", "run_cycle", "interpreter"):
        assert banned not in source, (name, banned)


@pytest.mark.parametrize("name", sorted(REBUILT))
def test_rebuilt_example_has_exactly_one_trading_agent(name):
    _, _, browsing = REBUILT[name]
    agents = _created_agents(name)
    assert agents, name
    traders = [agent["name"] for agent in agents if agent["allow_trading"]]
    assert len(traders) == 1, (name, traders)
    web = {agent["name"] for agent in agents if agent.get("allow_network")}
    assert traders[0] not in web, "the trading agent never browses; it gets the research as evidence"
    assert bool(web) == bool(browsing), name


def test_only_the_two_bull_bear_bots_debate():
    for path in EXAMPLES.glob("ai_*.py"):
        if path.name in BULL_BEAR_FILES or path.name in MARKETPLACE_COPIES:
            continue
        # Any string that names a debate agent counts, however the agent is created.
        strings = {
            node.value for node in ast.walk(_tree(path.name))
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        }
        assert not strings & {"bull", "bear", "interpreter"}, path.name


# Rob, 2026-09-29: every example ends with the same main block as a BotSpot main.py.
STANDARD_MAIN = """if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import {source}

        {cls}.backtest({source})
    else:
        {cls}().run_live()
"""
STANDARD_MAIN_WITH_CONTRACT_FEES = """if __name__ == "__main__":
    from lumibot.credentials import IS_BACKTESTING

    if IS_BACKTESTING:
        from lumibot.backtesting import {source}
        from lumibot.entities import TradingFee

        fee = TradingFee(per_contract_fee={cls}.parameters["estimated_contract_fee"])
        {cls}.backtest({source}, buy_trading_fees=[fee], sell_trading_fees=[fee])
    else:
        {cls}().run_live()
"""
# Pages owned by dedicated sessions (2026-09-29); they follow the same rules and
# remove themselves from this set when their rewrite lands.
OWNED_ELSEWHERE: set[str] = set()


@pytest.mark.parametrize("name", sorted(set(REBUILT) - OWNED_ELSEWHERE))
def test_rebuilt_example_ends_with_the_standard_main_block(name):
    source = (EXAMPLES / name).read_text()
    cls = REBUILT[name][0]
    main = source[source.index('if __name__ == "__main__":'):]
    templates = (STANDARD_MAIN, STANDARD_MAIN_WITH_CONTRACT_FEES)
    assert any(main == template.format(source=ds, cls=cls)
               for template in templates
               for ds in ("YahooDataBacktesting", "AlpacaBacktesting", "KalshiBacktesting")), main


# Prompts are plain English a non-technical trader could write. LumiBot's
# skills and tools know the mechanics; the example never names them.
TECH_WORDS = ("duckdb", "sql", "skill", "multi-leg", "multileg", "get_filings", "get_filing", "http_request",
              "house_public_disclosures", "get_indicator", "rules.json", "tool")


@pytest.mark.parametrize("name", sorted(set(REBUILT) - OWNED_ELSEWHERE))
def test_prompts_are_plain_english(name):
    prompts = " ".join(
        node.value for node in ast.walk(_tree(name))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ).lower()
    for word in TECH_WORDS:
        assert word not in prompts, (name, word)


class _Agent:
    def __init__(self, name, calls):
        self.name = name
        self.calls = calls

    def run(self, task_prompt, context=None):
        self.calls.append((self.name, dict(context or {})))
        return SimpleNamespace(summary=f"{self.name} summary")


class _Agents:
    def __init__(self):
        self.calls = []

    def __getitem__(self, name):
        return _Agent(name, self.calls)

    def run_together(self, jobs):
        return {name: _Agent(name, self.calls).run(task, context) for name, task, context in jobs}


@pytest.mark.parametrize("name", sorted(REBUILT))
def test_research_is_handed_to_the_trader(name):
    class_name, _, _ = REBUILT[name]
    module = __import__(f"lumibot.example_strategies.{name[:-3]}", fromlist=[class_name])
    strategy_class = getattr(module, class_name)
    if strategy_class in ATTENTION_CLASSES:
        # Use the real monitor and its scheduled setup hook, with only the
        # model response substituted. These sources receive the same handoff
        # proof rather than the former condor-only timed exemption.
        strategy, _, calls, _ = attention_example(strategy_class)
        start_attention_setup(strategy)
        assert [role for role, _ in calls] == REBUILT[name][1]
        answers = strategy.vars.get('_agent_attention')['research_answers']
        assert calls[-1][1]['context']['dated_research'] == answers
        assert answers['researcher']['answer'] == 'Dated research answer.'
        return
    strategy = object.__new__(strategy_class)
    agents = _Agents()
    strategy._agents_for_test = agents
    strategy.vars = Vars()
    strategy.__dict__["parameters"] = dict(getattr(strategy_class, "parameters", {}) or {})
    strategy.get_datetime = lambda: datetime(2026, 1, 6, 11, 30, tzinfo=ZoneInfo("America/New_York"))
    type(strategy).agents = property(lambda self: self._agents_for_test)
    try:
        strategy.on_trading_iteration()
    finally:
        del type(strategy).agents

    trader = next(agent["name"] for agent in _created_agents(name) if agent["allow_trading"])
    called = [call[0] for call in agents.calls]
    assert called[-1] == trader, called
    if len(called) > 1:
        earlier = {f"{agent} summary" for agent in called[:-1]}
        assert earlier & set(map(str, agents.calls[-1][1].values())), "the trader must get the other agents' work"
    if name in BULL_BEAR_FILES:
        assert {"bull", "bear"} <= set(called)


@pytest.mark.parametrize("name", ["ai_vwap.py", "ai_opening_range_breakout.py"])
def test_intraday_bots_wait_for_the_first_bars(name):
    class_name, _, _ = REBUILT[name]
    module = __import__(f"lumibot.example_strategies.{name[:-3]}", fromlist=[class_name])
    strategy_class = getattr(module, class_name)
    strategy = object.__new__(strategy_class)
    agents = _Agents()
    strategy._agents_for_test = agents
    strategy.__dict__["parameters"] = dict(getattr(strategy_class, "parameters", {}) or {})
    strategy.get_datetime = lambda: datetime(2026, 1, 6, 9, 30, tzinfo=ZoneInfo("America/New_York"))
    type(strategy).agents = property(lambda self: self._agents_for_test)
    try:
        strategy.on_trading_iteration()
    finally:
        del type(strategy).agents
    assert agents.calls == []


# Quiet polling, one-time setup, exact answer handoff, management/research
# routing and incomplete-decision retention are exercised for all three
# attention-driven sources in test_agent_attention_lifecycle.py. The retired
# condor controller's Python-selected thresholds and global order gate are
# not contracts of these AI-owned strategies.


@pytest.mark.parametrize("name", ["ai_nancy_pelosi_trading_bot.py", "ai_nancy_pelosi_copy_trading_bot.py"])
def test_pelosi_bots_run_both_agents_every_day_with_no_python_gate(name):
    # Rob, 2026-10-17: AI examples use AI and AI only. One agent works out what
    # she owns today, the other trades; both run every day. An earlier version
    # parsed filing IDs in Python and skipped the AI on most days, and a later
    # one downloaded and filtered the filing list in Python. Neither is allowed.
    class_name = REBUILT[name][0]
    module = __import__(f"lumibot.example_strategies.{name[:-3]}", fromlist=[class_name])
    strategy_class = getattr(module, class_name)
    method = next(
        node for node in ast.walk(_tree(name))
        if isinstance(node, ast.FunctionDef) and node.name == "on_trading_iteration"
    )
    gates = [node for node in ast.walk(method) if isinstance(node, (ast.If, ast.Return, ast.For, ast.While))]
    assert not gates, "the agents run every day; no Python decides to skip them"
    defined = {node.name for node in ast.walk(_tree(name)) if isinstance(node, ast.FunctionDef)}
    assert defined == {"initialize", "on_trading_iteration"}, defined

    strategy = object.__new__(strategy_class)
    strategy.vars = Vars()
    # The real strategy provides its simulation clock to both agents. This
    # isolated cadence test constructs no broker, so supply that clock explicitly.
    strategy.get_datetime = lambda: datetime(2026, 1, 6, 11, 30, tzinfo=ZoneInfo("America/New_York"))
    strategy.__dict__["parameters"] = dict(getattr(strategy_class, "parameters", {}) or {})
    for answer in ("Holdings: AAPL 60%, NVDA 40%.", "Same holdings as yesterday.", "Holdings: AAPL 60%, NVDA 40%."):
        calls = []

        class _Named(_Agent):
            def run(self, task_prompt, context=None, _answer=answer, _calls=calls):
                _calls.append((self.name, dict(context or {})))
                return SimpleNamespace(summary=_answer if self.name == "researcher" else "done")

        class _Team(_Agents):
            def __getitem__(self, agent_name):
                return _Named(agent_name, [])

        strategy._agents_for_test = _Team()
        type(strategy).agents = property(lambda self: self._agents_for_test)
        try:
            strategy.on_trading_iteration()
        finally:
            del type(strategy).agents
        assert [call[0] for call in calls] == ["researcher", "trader"]
        assert answer in calls[1][1].values(), "the trader gets the research"


def test_diamonds_in_the_rough_has_zero_hardcoded_ticker_universe():
    source = (EXAMPLES / "ai_diamonds_in_the_rough.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    # No module-level or class-level hardcoded ticker lists/tuples/sets.
    for node in ast.walk(tree):
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            string_items = [
                elt.value for elt in node.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            ]
            assert not any(len(item) <= 5 and item.isupper() and item.isalpha() for item in string_items), string_items
    assert "UNIVERSE" not in source
    assert "5 to 10" in source
    assert "20%" in source


def test_fast_decision_crypto_futures_bot_uses_decide_and_supports_crypto_and_futures():
    import pandas as pd
    from lumibot.entities import Asset
    from lumibot.example_strategies.ai_fast_decision_crypto_futures_bot import FastDecisionCryptoFuturesBot

    closes = [100.0 + i * 0.5 for i in range(30)]
    fake_bars = SimpleNamespace(df=pd.DataFrame({"close": closes}))

    for asset_type, symbol, expected_type in (
        ("crypto", "BTC", Asset.AssetType.CRYPTO),
        ("cont_future", "MNQ", Asset.AssetType.CONT_FUTURE),
    ):
        strategy = object.__new__(FastDecisionCryptoFuturesBot)
        strategy.__dict__["parameters"] = {
            **FastDecisionCryptoFuturesBot.parameters,
            "symbol": symbol,
            "asset_type": asset_type,
        }
        decide_calls = []
        orders = []

        class _DecisionResult:
            def choice(self, name):
                return "BUY" if name == "action" else None

            def probability(self, name):
                return 0.82 if name == "high_conviction" else 0.0

        class _FastAgents:
            def decide(self, **kwargs):
                decide_calls.append(kwargs)
                return _DecisionResult()

        strategy._agents_for_test = _FastAgents()
        strategy.get_historical_prices = lambda asset, length, timestep, quote=None: fake_bars
        strategy.get_position = lambda asset: None
        strategy.log_message = lambda *args, **kwargs: None
        strategy.create_order = lambda asset, qty, side, **kwargs: (asset, qty, side, kwargs)
        strategy.submit_order = lambda order: orders.append(order)
        type(strategy).agents = property(lambda self: self._agents_for_test)
        type(strategy).cash = property(lambda self: 10000.0)
        try:
            strategy.on_trading_iteration()
        finally:
            del type(strategy).agents
            del type(strategy).cash

        assert len(decide_calls) == 1
        assert decide_calls[0]["model"] == "openai/gpt-6-luna"
        assert len(orders) == 1
        assert orders[0][0].symbol == symbol
        assert orders[0][0].asset_type == expected_type
        assert orders[0][2] == "buy"


def test_fast_decision_topstepx_futures_bot_uses_decide_for_es_and_nq():
    import pandas as pd
    from lumibot.entities import Asset
    from lumibot.example_strategies.ai_fast_decision_topstepx_futures_bot import FastDecisionTopstepXFuturesBot

    closes = [6000.0 + i * 1.25 for i in range(30)]
    fake_bars = SimpleNamespace(
        df=pd.DataFrame(
            {
                "close": closes,
                "high": [c + 1.0 for c in closes],
                "low": [c - 1.0 for c in closes],
            }
        )
    )

    for symbol, chosen_action, expected_side in (("ES", "BUY", "buy"), ("NQ", "SHORT", "sell")):
        strategy = object.__new__(FastDecisionTopstepXFuturesBot)
        strategy.__dict__["parameters"] = {
            **FastDecisionTopstepXFuturesBot.parameters,
            "symbol": symbol,
        }
        decide_calls = []
        orders = []

        class _DecisionResult:
            def choice(self, name):
                return chosen_action if name == "action" else None

            def probability(self, name):
                return 0.84 if name == "high_conviction" else 0.0

            def score(self, name):
                return 0.85 if name == "trend_strength" else 0.0

        class _FastAgents:
            def decide(self, **kwargs):
                decide_calls.append(kwargs)
                return _DecisionResult()

        strategy._agents_for_test = _FastAgents()
        strategy.get_historical_prices = lambda asset, length, timestep: fake_bars
        strategy.get_position = lambda asset: None
        strategy.log_message = lambda *args, **kwargs: None
        strategy.create_order = lambda asset, qty, side, **kwargs: (asset, qty, side, kwargs)
        strategy.submit_order = lambda order: orders.append(order)
        type(strategy).agents = property(lambda self: self._agents_for_test)
        try:
            strategy.on_trading_iteration()
        finally:
            del type(strategy).agents

        assert len(decide_calls) == 1
        assert decide_calls[0]["model"] == "openai/gpt-6-luna"
        assert {q["type"] for q in decide_calls[0]["questions"]} == {"choice", "predicate", "score"}
        assert len(orders) == 1
        assert orders[0][0].symbol == symbol
        assert orders[0][0].asset_type == Asset.AssetType.CONT_FUTURE
        assert orders[0][1] == 1
        assert orders[0][2] == expected_side


def test_fast_decision_crypto_and_topstepx_prefilter_skips_quiet_bars_and_enforces_cooldown():
    import pandas as pd
    from lumibot.example_strategies.ai_fast_decision_crypto_futures_bot import FastDecisionCryptoFuturesBot
    from lumibot.example_strategies.ai_fast_decision_topstepx_futures_bot import FastDecisionTopstepXFuturesBot

    flat_closes = [100.0] * 30
    flat_bars = SimpleNamespace(df=pd.DataFrame({"close": flat_closes, "high": [100.5] * 30, "low": [99.5] * 30}))

    for cls in (FastDecisionCryptoFuturesBot, FastDecisionTopstepXFuturesBot):
        strategy = object.__new__(cls)
        strategy.__dict__["parameters"] = dict(cls.parameters)
        decide_calls = []

        class _FastAgents:
            def decide(self, **kwargs):
                decide_calls.append(kwargs)
                raise AssertionError("Pre-filter should have skipped quiet flat bar")

        strategy._agents_for_test = _FastAgents()
        strategy.get_historical_prices = lambda *args, **kwargs: flat_bars
        strategy.get_position = lambda asset: None
        strategy.log_message = lambda *args, **kwargs: None
        type(strategy).agents = property(lambda self: self._agents_for_test)
        try:
            strategy.on_trading_iteration()
        finally:
            del type(strategy).agents
        assert decide_calls == []


def test_fast_decision_stock_momentum_bot_prefilter_score_sizing_and_stop_loss():
    import pandas as pd
    from lumibot.example_strategies.ai_fast_decision_stock_momentum_bot import FastDecisionStockMomentumBot

    # Realistic oscillating uptrend with a breakout close (RSI ~60-68, not 100)
    closes = [100.0 + i * 0.25 + (0.6 if i % 2 == 0 else -0.4) for i in range(39)] + [112.0]
    bars = SimpleNamespace(df=pd.DataFrame({"close": closes}))
    strategy = object.__new__(FastDecisionStockMomentumBot)
    strategy.__dict__["parameters"] = dict(FastDecisionStockMomentumBot.parameters)
    decide_calls = []
    orders = []

    class _Res:
        def choice(self, name):
            return "BUY"

        def probability(self, name):
            return 0.85

        def score(self, name):
            return 1.6

    class _FastAgents:
        def decide(self, **kwargs):
            decide_calls.append(kwargs)
            return _Res()

    strategy._agents_for_test = _FastAgents()
    strategy.get_historical_prices = lambda *args, **kwargs: bars
    strategy.get_position = lambda asset: None
    strategy.log_message = lambda *args, **kwargs: None
    strategy.create_order = lambda asset, qty, side, **kwargs: (asset, qty, side)
    strategy.submit_order = lambda order: orders.append(order)
    type(strategy).agents = property(lambda self: self._agents_for_test)
    type(strategy).cash = property(lambda self: 10000.0)
    try:
        strategy.on_trading_iteration()
        # Next bar is inside cooldown_bars=2 -> zero extra decide() calls
        strategy.on_trading_iteration()
    finally:
        del type(strategy).agents
        del type(strategy).cash

    assert len(decide_calls) == 1
    assert len(orders) == 1
    assert orders[0][0].symbol == "SPY"
    assert orders[0][2] == "buy"
    assert orders[0][1] > 0


def test_fast_decision_options_credit_spread_bot_gates_with_decide():
    from datetime import date
    import pandas as pd
    from lumibot.example_strategies.ai_fast_decision_options_credit_spread_bot import FastDecisionOptionsCreditSpreadBot

    closes = [500.0 + i * 0.5 for i in range(25)]
    bars = SimpleNamespace(df=pd.DataFrame({"close": closes}))
    strategy = object.__new__(FastDecisionOptionsCreditSpreadBot)
    strategy.__dict__["parameters"] = dict(FastDecisionOptionsCreditSpreadBot.parameters)
    decide_calls = []
    executed = []

    class _FakeHelper:
        def get_expiration_on_or_after_date(self, *args, **kwargs):
            return date(2026, 7, 17)

        def find_strike_for_delta(self, *args, **kwargs):
            return 490.0

        def build_put_vertical_spread_orders(self, underlying, expiry, short_s, long_s, qty):
            return [SimpleNamespace(asset=underlying, quantity=qty, side="sell"), SimpleNamespace(asset=underlying, quantity=qty, side="buy")]

        def calculate_multileg_limit_price(self, orders, limit_type):
            return 1.25

        def execute_orders(self, orders, limit_type=None):
            executed.append((orders, limit_type))
            return True

    class _Res:
        def choice(self, name):
            return "SELL_SPREAD"

        def probability(self, name):
            return 0.80

        def score(self, name):
            return 1.4

    class _FastAgents:
        def decide(self, **kwargs):
            decide_calls.append(kwargs)
            return _Res()

    strategy.options_helper = _FakeHelper()
    strategy._agents_for_test = _FastAgents()
    strategy.get_datetime = lambda: datetime(2026, 6, 15, 10, 0, tzinfo=ZoneInfo("America/New_York"))
    strategy.get_historical_prices = lambda *args, **kwargs: bars
    strategy.get_chains = lambda asset: {"Chains": {"PUT": {"2026-07-17": [485.0, 490.0]}}}
    strategy.log_message = lambda *args, **kwargs: None
    type(strategy).agents = property(lambda self: self._agents_for_test)
    try:
        strategy.on_trading_iteration()
    finally:
        del type(strategy).agents

    assert len(decide_calls) == 1
    assert len(executed) == 1
    assert executed[0][1] == "mid"


def test_fast_decision_news_catalyst_bot_clamps_future_news_and_deduplicates(monkeypatch):
    import httpx
    import pandas as pd
    from lumibot.example_strategies.ai_fast_decision_news_catalyst_bot import FastDecisionNewsCatalystBot

    monkeypatch.setenv("ALPACA_API_KEY", "test-key")
    monkeypatch.setenv("ALPACA_API_SECRET", "test-secret")

    def fake_get(url, headers=None, params=None, timeout=None):
        return httpx.Response(
            200,
            json={
                "news": [
                    {"id": "past-1", "created_at": "2026-06-15T13:00:00Z", "headline": "NVDA beats guidance", "summary": "Strong datacenter demand"},
                    {"id": "future-1", "created_at": "2026-06-15T20:00:00Z", "headline": "Future leak headline", "summary": "Should be clamped"},
                ]
            },
        )

    monkeypatch.setattr(httpx, "get", fake_get)
    closes = [120.0 + i * 0.5 for i in range(25)]
    bars = SimpleNamespace(df=pd.DataFrame({"close": closes}))
    strategy = object.__new__(FastDecisionNewsCatalystBot)
    strategy.__dict__["parameters"] = dict(FastDecisionNewsCatalystBot.parameters)
    decide_calls = []
    orders = []

    class _Res:
        def choice(self, name):
            return "BUY"

        def probability(self, name):
            return 0.88

        def score(self, name):
            return 1.7

    class _FastAgents:
        def decide(self, **kwargs):
            decide_calls.append(kwargs)
            return _Res()

    strategy._agents_for_test = _FastAgents()
    strategy.get_datetime = lambda: datetime(2026, 6, 15, 14, 0, tzinfo=ZoneInfo("UTC"))
    strategy.get_historical_prices = lambda *args, **kwargs: bars
    strategy.get_position = lambda asset: None
    strategy.log_message = lambda *args, **kwargs: None
    strategy.create_order = lambda asset, qty, side, **kwargs: (asset, qty, side)
    strategy.submit_order = lambda order: orders.append(order)
    type(strategy).agents = property(lambda self: self._agents_for_test)
    type(strategy).cash = property(lambda self: 10000.0)
    try:
        strategy.on_trading_iteration()
        # Second call sees only already-processed headline -> zero extra decide() calls
        strategy.on_trading_iteration()
    finally:
        del type(strategy).agents
        del type(strategy).cash

    assert len(decide_calls) == 1
    sent_headlines = decide_calls[0]["evidence"]["fresh_headlines"]
    assert [h["headline"] for h in sent_headlines] == ["NVDA beats guidance"]
    assert len(orders) == 1
    assert orders[0][2] == "buy"


def test_fast_decision_hybrid_agent_gate_bot_only_wakes_team_on_escalation():
    import pandas as pd
    from lumibot.example_strategies.ai_fast_decision_hybrid_agent_gate_bot import FastDecisionHybridAgentGateBot

    closes = [500.0 + i * 1.0 for i in range(30)]
    bars = SimpleNamespace(df=pd.DataFrame({"close": closes}))

    for route, prob, urgency, expect_team in (
        ("STAY_QUIET", 0.25, 0.2, False),
        ("ESCALATE_LONG", 0.85, 1.6, True),
    ):
        strategy = object.__new__(FastDecisionHybridAgentGateBot)
        strategy.__dict__["parameters"] = dict(FastDecisionHybridAgentGateBot.parameters)
        team_calls = []

        class _GateRes:
            def choice(self, name):
                return route

            def probability(self, name):
                return prob

            def score(self, name):
                return urgency

        class _HybridAgents:
            def decide(self, **kwargs):
                return _GateRes()

            def __getitem__(self, name):
                return SimpleNamespace(
                    run=lambda task_prompt="", context=None: (
                        team_calls.append((name, dict(context or {}))) or SimpleNamespace(summary=f"{name} brief")
                    )
                )

        strategy._agents_for_test = _HybridAgents()
        strategy.get_datetime = lambda: datetime(2026, 6, 15, 11, 0, tzinfo=ZoneInfo("America/New_York"))
        strategy.get_historical_prices = lambda *args, **kwargs: bars
        strategy.get_position = lambda asset: None
        strategy.log_message = lambda *args, **kwargs: None
        type(strategy).agents = property(lambda self: self._agents_for_test)
        try:
            strategy.on_trading_iteration()
        finally:
            del type(strategy).agents

        if expect_team:
            assert [name for name, _ in team_calls] == ["analyst", "trader"]
            assert team_calls[1][1]["analyst_brief"] == "analyst brief"
            assert team_calls[1][1]["decision_gate"]["route"] == "ESCALATE_LONG"
        else:
            assert team_calls == []


def test_fast_decision_kalshi_prediction_market_bot_evaluates_edge_clarity_and_cooldown():
    from lumibot.entities import Asset
    from lumibot.example_strategies.ai_fast_decision_kalshi_prediction_market_bot import (
        FastDecisionKalshiPredictionMarketBot,
    )

    ticker = "KXHIGHNY-26DEC08-T60"
    strategy = object.__new__(FastDecisionKalshiPredictionMarketBot)
    strategy.__dict__["parameters"] = {
        **FastDecisionKalshiPredictionMarketBot.parameters,
        "tickers": [ticker],
        "max_bet_usd": 20.0,
        "min_edge": 0.08,
        "min_clarity": 1.2,
        "min_odds_move": 0.04,
        "cooldown_bars": 4,
    }
    decide_calls = []
    orders = []
    lines = []
    markers = []
    quote_state = {"yes_bid": 0.44, "yes_ask": 0.46, "no_ask": 0.56}
    decision_state = {"prob": 0.62, "clarity": 1.8, "action": "BUY_YES"}

    class _Res:
        def probability(self, name):
            assert name == "yes_true_prob"
            return decision_state["prob"]

        def score(self, name):
            assert name == "resolution_clarity"
            return decision_state["clarity"]

        def choice(self, name):
            assert name == "action"
            return decision_state["action"]

    class _FastAgents:
        def decide(self, **kwargs):
            decide_calls.append(kwargs)
            return _Res()

    class _FakeDS:
        def get_market_metadata(self, asset):
            return {"title": "NYC high temp above 60F", "rules_primary": "NWS Central Park daily high."}

    strategy._agents_for_test = _FastAgents()
    strategy.data_source = _FakeDS()
    strategy._chart_lines_list = []
    strategy._chart_markers_list = []
    strategy.get_datetime = lambda: datetime(2026, 12, 8, 15, 0, tzinfo=ZoneInfo("UTC"))
    strategy.get_position = lambda asset: None
    quote_calls = []
    strategy.get_quote = lambda asset: (
        quote_calls.append(asset.outcome)
        or (
            SimpleNamespace(bid=quote_state["yes_bid"], ask=quote_state["yes_ask"], price=quote_state["yes_ask"])
            if asset.outcome == "yes"
            else SimpleNamespace(bid=None, ask=quote_state["no_ask"], price=quote_state["no_ask"])
        )
    )
    strategy.add_line = lambda name, value, **kwargs: lines.append((name, value, kwargs))
    strategy.add_marker = lambda name, **kwargs: markers.append((name, kwargs))
    strategy.log_message = lambda *args, **kwargs: None
    strategy.create_order = lambda asset, qty, side, **kwargs: (asset, qty, side, kwargs)
    strategy.submit_order = lambda order: orders.append(order)
    type(strategy).agents = property(lambda self: self._agents_for_test)
    type(strategy).cash = property(lambda self: 100.0)
    try:
        # Bar 1: first evaluation wakes decide(), trades BUY_YES, plots implied + model lines & marker.
        strategy.on_trading_iteration()
        # Bar 2: flat odds inside cooldown -> skips decide() completely.
        strategy.on_trading_iteration()
        # Bar 3: odds move >= min_odds_move (0.45 -> 0.65) -> wakes decide() again and buys NO.
        quote_state.update({"yes_bid": 0.64, "yes_ask": 0.66, "no_ask": 0.36})
        decision_state.update({"prob": 0.45, "clarity": 1.6, "action": "BUY_NO"})
        strategy.on_trading_iteration()
    finally:
        del type(strategy).agents
        del type(strategy).cash

    assert len(decide_calls) == 2
    assert quote_calls == ["yes", "yes", "yes", "no"]
    assert {q["type"] for q in decide_calls[0]["questions"]} == {"predicate", "score", "choice"}
    assert len(orders) == 2
    assert orders[0][0].asset_type == Asset.AssetType.PREDICTION_CONTRACT
    assert orders[0][0].outcome == "yes"
    assert orders[0][1] >= 1 and orders[0][2] == "buy"
    assert orders[1][0].asset_type == Asset.AssetType.PREDICTION_CONTRACT
    assert orders[1][0].outcome == "no"
    assert orders[1][1] >= 1 and orders[1][2] == "buy"
    assert any(name == "Implied YES Prob" for name, _, _ in lines)
    assert any(name == "Model YES Prob" for name, _, _ in lines)
    assert [name for name, _ in markers] == ["BUY_YES", "BUY_NO"]


def test_new_and_pelosi_example_docs_include_tracked_marketplace_and_courses_ctas():
    docs = Path(__file__).resolve().parents[1] / "docsrc"
    slugs = (
        "agents_example_diamonds_in_the_rough",
        "agents_example_weekly_investor_views_vidiq",
        "agents_example_model_arena",
        "agents_example_kalshi_prediction_bot",
        "agents_example_fast_decision_stock_momentum_bot",
        "agents_example_fast_decision_options_credit_spread_bot",
        "agents_example_fast_decision_news_catalyst_bot",
        "agents_example_fast_decision_hybrid_agent_gate_bot",
        "agents_example_fast_decision_kalshi_prediction_market_bot",
        "agents_example_fast_decision_crypto_futures_bot",
        "agents_example_fast_decision_topstepx_futures_bot",
        "agents_example_nancy_pelosi_copy_trading_bot",
        "agents_example_nancy_pelosi_trading_bot",
    )
    for slug in slugs:
        text = (docs / f"{slug}.rst").read_text(encoding="utf-8")
        assert (
            f"https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content={slug}"
            in text
        ), slug
        assert (
            f"https://botspot.trade/courses?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content={slug}_courses"
            in text
        ), slug
        assert (
            f"https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content={slug}_challenge"
            in text
        ), slug

