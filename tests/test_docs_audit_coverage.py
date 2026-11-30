"""Regression checks for the 2026-11-30 LumiBot public documentation audit."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCSRC = ROOT / "docsrc"


def test_fast_decisions_api_documented_with_openai_and_gemini_examples():
    page = (DOCSRC / "agents_decisions.rst").read_text(encoding="utf-8")
    agents = (DOCSRC / "agents.rst").read_text(encoding="utf-8")
    builtins = (DOCSRC / "agents_builtin_tools.rst").read_text(encoding="utf-8")

    assert "agents_decisions" in agents
    assert "self.agents.decide(" in page
    assert "POST /v1/decisions" in page
    assert "POST /v1beta/decisions" in page
    assert "openai/gpt-6-luna" in page
    assert "google/gemini-decision-1" in page
    assert "DecisionResult" in page
    assert "DecisionAnswer" in page
    assert "AgentReplayCache" in page
    assert "BOTSPOT_AI_GATEWAY_URL" in page
    assert "self.agents.decide" in builtins
    assert "\u2014" not in page and "\u2013" not in page


def test_prediction_market_and_parallel_agent_tools_documented():
    builtins = (DOCSRC / "agents_builtin_tools.rst").read_text(encoding="utf-8")
    agents = (DOCSRC / "agents.rst").read_text(encoding="utf-8")
    flows = (DOCSRC / "agents_flows.rst").read_text(encoding="utf-8")

    for tool in (
        "prediction_discover_markets",
        "prediction_get_market",
        "prediction_quote",
        "prediction_submit_order",
        "attention_watch",
        "attention_list",
        "attention_remove",
        "orders_cancel_order",
        "orders_modify_order",
        "risk_calculate_stock_quantity",
        "scan_bars",
        "web_search",
        "alpaca_news",
        "lumibot_docs_search",
        "list_filing_sections",
        "get_filing_section",
        "send_email",
        "send_slack_message",
    ):
        assert tool in builtins, f"{tool} missing from agents_builtin_tools.rst"

    for phrase in (
        "ToolThreadPoolConfig",
        "gemini-4",
        "BuiltInPlanner",
        "run_together",
        "run_batch",
        "run_if_triggered",
        "health_snapshot",
    ):
        assert phrase in agents, f"{phrase} missing from agents.rst"

    for helper in ("run_together", "run_batch", "run_if_triggered", "agents_decisions"):
        assert helper in flows, f"{helper} missing from agents_flows.rst"


def test_live_order_approval_hook_documented():
    page = (DOCSRC / "live_order_approval.rst").read_text(encoding="utf-8")
    env_vars = (DOCSRC / "environment_variables.rst").read_text(encoding="utf-8")
    orders = (DOCSRC / "strategy_methods.orders.rst").read_text(encoding="utf-8")
    methods = (DOCSRC / "strategy_methods.rst").read_text(encoding="utf-8")

    assert "live_order_approval" in methods
    assert "live_order_approval" in orders
    for token in (
        "order_approval_handler",
        "HttpOrderApprovalHandler",
        "OrderApprovalDecision",
        "serialize_order_for_approval",
        "AWAITING_APPROVAL",
        "LUMIBOT_TRADE_APPROVAL_MODE",
        "LUMIBOT_TRADE_APPROVAL_URL",
        "LUMIBOT_TRADE_APPROVAL_TOKEN",
        "LUMIBOT_TRADE_APPROVAL_API_KEY",
        "LUMIBOT_TRADE_APPROVAL_POLL_TIMEOUT_SECONDS",
    ):
        assert token in page, f"{token} missing from live_order_approval.rst"
    assert "LUMIBOT_TRADE_APPROVAL_MODE" in env_vars
    assert "\u2014" not in page and "\u2013" not in page


def test_kalshi_dedicated_guide_and_strategy_api_gaps_closed():
    kalshi = (DOCSRC / "brokers.kalshi.rst").read_text(encoding="utf-8")
    assert "KalshiBacktesting" in kalshi
    assert "prediction_discover_markets" in kalshi
    assert "KALSHI_IS_DEMO" in kalshi
    assert "\u2014" not in kalshi and "\u2013" not in kalshi

    orders = (DOCSRC / "strategy_methods.orders.rst").read_text(encoding="utf-8")
    for method in ("Strategy.modify_order", "Strategy.close_position", "Strategy.close_positions"):
        assert method in orders

    props = (DOCSRC / "strategy_properties.rst").read_text(encoding="utf-8")
    for prop in ("Strategy.positions", "Strategy.minutes_after_closing", "Strategy.stats"):
        assert prop in props

    lifecycle = (DOCSRC / "lifecycle_methods.rst").read_text(encoding="utf-8")
    assert "lifecycle_methods.on_closed_market_iteration" in lifecycle
    assert "lifecycle_methods.on_strategy_end" in lifecycle

    llms = (ROOT / "llms.txt").read_text(encoding="utf-8")
    assert "self.agents.decide" in llms
    assert "KalshiBacktesting" in llms
    assert "LUMIBOT_TRADE_APPROVAL_MODE" in llms
