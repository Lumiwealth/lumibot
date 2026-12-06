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
