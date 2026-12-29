"""Regression tests for Perplexity integration header and partner docs hygiene."""

from pathlib import Path
import re
from urllib.parse import urlparse

from lumibot.components import perplexity_helper

ROOT = Path(__file__).resolve().parents[1]
RST_URL_RE = re.compile(r"<(https?://[^>\s]+)>")


def _extract_parsed_rst_urls(text: str):
    return [urlparse(url) for url in RST_URL_RE.findall(text)]


def test_perplexity_helper_sets_integration_header(monkeypatch):
    captured = {}

    class DummyOpenAI:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(perplexity_helper, "_openai_client_class", lambda: DummyOpenAI)
    helper = perplexity_helper.PerplexityHelper(api_key="test-key")
    assert isinstance(helper.client, DummyOpenAI)
    assert captured["api_key"] == "test-key"
    assert captured["base_url"] == "https://api.perplexity.ai"
    assert captured["default_headers"] == {"X-Pplx-Integration": "lumibot"}


def test_thetadata_docs_preserve_partner_callout_and_omit_legacy_warning():
    theta_doc = (ROOT / "docsrc" / "backtesting.thetadata.rst").read_text(encoding="utf-8")
    lower = theta_doc.lower()
    assert "legacy provider" not in lower
    assert "botspot no longer uses thetadata" not in lower
    assert "BotSpot10" in theta_doc
    urls = _extract_parsed_rst_urls(theta_doc)
    assert any(u.scheme == "https" and u.hostname == "www.thetadata.net" for u in urls)


def test_partner_connectors_guide_exists_and_is_linked():
    guide = (ROOT / "docsrc" / "partner_connectors.rst").read_text(encoding="utf-8")
    assert "extras_require" in guide
    assert "no github pr required" in guide.lower()
    urls = _extract_parsed_rst_urls(guide)
    assert any(
        u.scheme == "https" and u.hostname == "botspot.trade" and u.path == "/partners/apply"
        for u in urls
    )
    assert "partner_connectors" in (ROOT / "docsrc" / "index.rst").read_text(encoding="utf-8")
    assert "partner_connectors" in (ROOT / "docsrc" / "brokers.rst").read_text(encoding="utf-8")
    assert "partner_connectors" in (ROOT / "docsrc" / "PARTNERSHIPS.rst").read_text(encoding="utf-8")


def test_ecosystem_partner_links_are_present_and_disclosed():
    """Active ecosystem partner links (TradingView, Tradoshi, TradeAI News) stay live alongside ThetaData."""
    for rel_path in ("docsrc/index.rst", "README.md"):
        text = (ROOT / rel_path).read_text(encoding="utf-8")
        assert "BotSpot10" in text, f"Missing ThetaData BotSpot10 in {rel_path}"
        assert "https://www.tradingview.com/?aff_id=1178316" in text, (
            f"Missing TradingView partner link in {rel_path}"
        )
        assert "https://tradoshi.com/en/?ref=botspot" in text, (
            f"Missing Tradoshi partner link in {rel_path}"
        )
        assert "https://tradeainews.com/partners/botspot" in text, (
            f"Missing TradeAI News partner link in {rel_path}"
        )
        assert "BotSpot is a TradeAI News partner and receives a commission." in text, (
            f"Missing required TradeAI News disclosure in {rel_path}"
        )

