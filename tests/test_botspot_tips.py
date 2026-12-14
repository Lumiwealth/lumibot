"""One-time "BotSpot tip" lines at the moments people get stuck.

Rob, 2026-12-05: messages that say something is missing should also say what
it is, why it matters and how to fix it, and point to BotSpot where that is a
real next step. People and their coding agents both read these logs.
"""

import io

import pytest

from lumibot.components.agents import botspot_hint

_QUIET_ENVS = (
    "LUMIBOT_NO_BOTSPOT_HINT",
    "LUMIBOT_HIDE_BOTSPOT_TIP",
    "DO_NOT_TRACK",
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "BUILDKITE",
    "CIRCLECI",
    "JENKINS_URL",
    "TF_BUILD",
    "BOTSPOT_DEPLOYMENT_ID",
    "BOTSPOT_RUN_ID",
    "BOTSPOT_ARTIFACT_RUN_ID",
    "DATADOWNLOADER_SKIP_LOCAL_START",
    "BACKTEST_CACHE_LAMBDA",
)


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch):
    for name in _QUIET_ENVS:
        monkeypatch.delenv(name, raising=False)
    botspot_hint._reset_for_tests()
    yield
    botspot_hint._reset_for_tests()


class _Log:
    def __init__(self, info_enabled=True):
        self.lines = []
        self.info_enabled = info_enabled

    def isEnabledFor(self, level):
        return self.info_enabled

    def info(self, message, *args, **kwargs):
        self.lines.append(message)


def test_backtest_finished_tip_says_what_botspot_adds_and_links_it():
    log = _Log()
    assert botspot_hint.show_backtest_finished_tip(log) is True
    message = log.lines[0]
    lines = message.split("\n")
    assert all(line.startswith("BotSpot tip: ") for line in lines)
    assert "cloud" in message and "paper or real-money" in message
    assert "utm_content=backtest_finished" in message
    assert "lumibot connect botspot" in message
    assert "https://botspot.trade/challenges?utm_source=lumibot_cli&utm_medium=tearsheet" in message
    assert "Free Weekly AI Trading Competition (Win $50)" in message
    assert "1-week" not in message.lower()
    assert " ".join(("live", "build")) not in message.lower()
    assert " ".join(("live", "ai", "build")) not in message.lower()
    assert "\u2014" not in message and "\u2013" not in message


def test_tip_shows_once_per_process():
    log = _Log()
    assert botspot_hint.show_backtest_finished_tip(log) is True
    assert botspot_hint.show_backtest_finished_tip(log) is False
    assert len(log.lines) == 1


def test_tip_is_printed_when_info_logs_are_hidden(capsys):
    # Quiet backtests hide INFO; the tip must still reach the person.
    log = _Log(info_enabled=False)
    assert botspot_hint.show_backtest_finished_tip(log) is True
    assert log.lines == []
    assert "utm_content=backtest_finished" in capsys.readouterr().out


def test_tip_goes_to_a_stream_for_cli_output():
    stream = io.StringIO()
    assert botspot_hint.show_backtest_finished_tip(stream=stream) is True
    assert "BotSpot tip: " in stream.getvalue()


@pytest.mark.parametrize(
    "name,value",
    [
        ("LUMIBOT_HIDE_BOTSPOT_TIP", "1"),
        ("LUMIBOT_NO_BOTSPOT_HINT", "1"),
        ("DO_NOT_TRACK", "1"),
        ("CI", "true"),
        ("BOTSPOT_DEPLOYMENT_ID", "dep-1"),
        ("BOTSPOT_RUN_ID", "run-1"),
        ("BOTSPOT_ARTIFACT_RUN_ID", "run-1"),
        # Managed BotSpot backtests always carry this from the launcher.
        ("DATADOWNLOADER_SKIP_LOCAL_START", "1"),
        ("BACKTEST_CACHE_LAMBDA", "cache-fn"),
    ],
)
def test_botspot_tips_stay_off_when_hidden_in_ci_or_on_botspot(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    log = _Log()
    assert botspot_hint.show_backtest_finished_tip(log) is False
    assert log.lines == []
    assert botspot_hint.data_tip_line("x") == ""
    assert botspot_hint.no_broker_tip_line() == ""
    assert "utm_" not in botspot_hint.missing_cloud_key_message()
    assert botspot_hint.show_live_run_tip(log) is False
    assert botspot_hint.show_bot_crash_tip(log) is False
    assert botspot_hint.tearsheet_footer_html() == ""


def test_missing_cloud_key_message_explains_what_the_key_is_and_where_to_get_it():
    message = botspot_hint.missing_cloud_key_message()
    assert "LUMIWEALTH_API_KEY" in message
    assert "botspot.trade" in message
    assert "when you add the bot" in message
    assert "utm_content=lumiwealth_api_key" in message


def test_data_and_no_broker_lines_point_to_botspot_with_tracked_links():
    data = botspot_hint.data_tip_line("polygon_rate_limit")
    assert data.startswith("BotSpot tip: ") and "no data key" in data
    assert "utm_content=polygon_rate_limit" in data
    broker = botspot_hint.no_broker_tip_line()
    assert broker.startswith("BotSpot tip: ") and "utm_content=no_broker_configured" in broker


def test_tip_never_crashes():
    class _Broken:
        def isEnabledFor(self, level):
            return True

        def info(self, *args, **kwargs):
            raise RuntimeError("logger is broken")

    assert botspot_hint.show_backtest_finished_tip(_Broken()) is False


def test_cli_backtest_summary_ends_with_the_tip(monkeypatch, capsys):
    from lumibot import cli

    monkeypatch.setattr(cli, "_latest_tearsheet", lambda: None)
    cli._report_backtest({"total_return": 0.1, "cagr": 0.05, "max_drawdown": {"drawdown": -0.02}})
    assert "utm_content=backtest_finished" in capsys.readouterr().out


def test_openai_decisions_key_error_says_how_to_fix_it(monkeypatch):
    from lumibot.components.agents import decisions

    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(RuntimeError) as error:
        decisions.execute_decision(
            model="gpt-5.4-mini",
            evidence={"note": "test"},
            questions=[{"name": "go", "type": "boolean", "instructions": "Trade?"}],
        )
    text = str(error.value)
    assert "OPENAI_API_KEY" in text
    assert "https://platform.openai.com/api-keys" in text
    assert "agents_decisions.html" in text


def test_live_run_tip_says_a_laptop_bot_stops_and_botspot_keeps_it_running():
    log = _Log()
    assert botspot_hint.show_live_run_tip(log) is True
    message = log.lines[0]
    assert all(line.startswith("BotSpot tip: ") for line in message.split("\n"))
    assert "stops trading if the computer sleeps" in message
    assert "on a schedule or around the clock" in message
    assert "utm_content=live_run_started" in message
    assert botspot_hint.show_live_run_tip(log) is False


def test_bot_crash_tip_says_botspot_restarts_and_emails():
    log = _Log()
    assert botspot_hint.show_bot_crash_tip(log) is True
    message = log.lines[0]
    assert "started again automatically" in message and "emailed" in message
    # Only always-on bots are restarted by the platform (scheduled bots are not),
    # so the tip must not promise it for every bot.
    assert "an always-on bot" in message
    assert "a bot that stops" not in message
    assert "utm_content=bot_crash" in message


def _fake_executor(is_backtesting: bool, crash_calls: list):
    from types import SimpleNamespace

    strategy = SimpleNamespace(
        logger=_Log(),
        log_message=lambda *a, **k: None,
        on_bot_crash=lambda error: crash_calls.append(error),
    )
    return SimpleNamespace(
        should_continue=True,
        broker=SimpleNamespace(IS_BACKTESTING_BROKER=is_backtesting),
        strategy=strategy,
        gracefully_exit=lambda: None,
    )


def test_live_bot_crash_shows_the_tip_and_still_runs_on_bot_crash(monkeypatch):
    from lumibot.strategies.strategy_executor import StrategyExecutor

    shown = []
    monkeypatch.setattr(botspot_hint, "show_bot_crash_tip", lambda log=None: shown.append(log) or True)
    crashes = []
    StrategyExecutor._on_bot_crash(_fake_executor(False, crashes), RuntimeError("boom"))
    assert len(shown) == 1 and len(crashes) == 1


def test_backtest_crash_shows_no_tip(monkeypatch):
    from lumibot.strategies.strategy_executor import StrategyExecutor

    shown = []
    monkeypatch.setattr(botspot_hint, "show_bot_crash_tip", lambda log=None: shown.append(log) or True)
    crashes = []
    StrategyExecutor._on_bot_crash(_fake_executor(True, crashes), RuntimeError("boom"))
    assert shown == [] and len(crashes) == 1


def test_tearsheet_footer_is_added_once_with_a_tracked_link(tmp_path):
    from lumibot.tools.indicators import _append_botspot_footer_to_tearsheet_html

    page = tmp_path / "tearsheet.html"
    page.write_text("<html><body><h1>Report</h1></body></html>", encoding="utf-8")
    _append_botspot_footer_to_tearsheet_html(page)
    _append_botspot_footer_to_tearsheet_html(page)
    html = page.read_text(encoding="utf-8")
    assert html.count('class="botspot-tip"') == 1
    assert html.index('class="botspot-tip"') < html.index("</body>")
    assert "utm_medium=tearsheet" in html and "utm_content=tearsheet_footer" in html
    assert "https://botspot.trade/challenges?utm_source=lumibot_cli&utm_medium=tearsheet" in html
    assert "Free Weekly AI Trading Competition (Win $50)" in html
    assert "1-week" not in html.lower()
    assert "Join Free" in html
    assert " ".join(("live", "build")) not in html.lower()
    assert "\u2014" not in html and "\u2013" not in html


def test_tearsheet_footer_is_never_added_on_botspot(tmp_path, monkeypatch):
    from lumibot.tools.indicators import _append_botspot_footer_to_tearsheet_html

    monkeypatch.setenv("DATADOWNLOADER_SKIP_LOCAL_START", "1")
    page = tmp_path / "tearsheet.html"
    original = "<html><body><h1>Report</h1></body></html>"
    page.write_text(original, encoding="utf-8")
    _append_botspot_footer_to_tearsheet_html(page)
    assert page.read_text(encoding="utf-8") == original


def test_trader_shows_the_live_tip_when_a_live_bot_starts(monkeypatch):
    from types import SimpleNamespace

    from lumibot.traders import Trader

    shown = []
    monkeypatch.setattr(botspot_hint, "show_live_run_tip", lambda log=None: shown.append(log) or True)
    monkeypatch.setattr(botspot_hint, "show_startup_tip", lambda *a, **k: False)
    live_strategy = SimpleNamespace(broker=SimpleNamespace(is_backtesting_broker=lambda: False))
    trader = Trader(backtest=False, strategies=[live_strategy])
    for name in ("_set_logger", "_init_pool", "_start_pool", "_join_pool"):
        monkeypatch.setattr(trader, name, lambda *a, **k: None)
    monkeypatch.setattr(trader, "_collect_analysis", lambda: {})
    trader.run_all()
    assert len(shown) == 1
