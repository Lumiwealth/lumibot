"""Keep Webull installation and the paper account workflow discoverable together."""

from pathlib import Path

DOCS = Path(__file__).resolve().parents[2] / "docsrc"


def test_webull_setup_links_installation_paper_account_and_replay():
    setup = (DOCS / "brokers.webull.rst").read_text(encoding="utf-8")
    history = (DOCS / "backtesting.webull.rst").read_text(encoding="utf-8")
    assert 'python -m pip install "lumibot[webull]"' in setup
    assert "python -m pip check" in setup
    assert "WEBULL_PAPER=true" in setup
    assert "WEBULL_ACCOUNT_ID" in setup
    assert ":doc:`backtesting.webull`" in setup
    assert ":doc:`brokers.webull`" in history
    assert "WebullHistoryBacktesting" in history
    hosted = setup.split("Can I link my Webull account to hosted BotSpot?")[-1]
    for term in ("Broker Connections", "Paper", "App Key", "App Secret", "Account ID"):
        assert term in hosted
