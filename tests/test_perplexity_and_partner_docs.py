"""Regression tests for Perplexity integration header and partner docs hygiene."""

import re
from pathlib import Path
from urllib.parse import urlparse

from lumibot.components import perplexity_helper

ROOT = Path(__file__).resolve().parents[1]
RST_URL_RE = re.compile(r"<(https?://[^>\s]+)>")
PLAIN_URL_RE = re.compile(r"https?://[^\s)>`'\"]+")


def _extract_parsed_rst_urls(text: str):
    return [urlparse(url) for url in RST_URL_RE.findall(text)]


def _extract_parsed_urls(text: str):
    return [urlparse(url) for url in PLAIN_URL_RE.findall(text)]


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


def test_faq_and_llms_txt_preserve_thetadata_partner_and_promo_code():
    faq_doc = (ROOT / "docsrc" / "faq.rst").read_text(encoding="utf-8")
    assert "ThetaData" in faq_doc
    assert "BotSpot10" in faq_doc
    assert "``thetadata``" in faq_doc
    faq_urls = _extract_parsed_rst_urls(faq_doc)
    assert any(u.scheme == "https" and u.hostname == "www.thetadata.net" for u in faq_urls)
    # Options backtesting guidance must feature ThetaData rather than omitting it.
    options_line = next(
        (line for line in faq_doc.splitlines() if line.strip().startswith("- **Options backtesting:**")),
        "",
    )
    assert "ThetaData" in options_line
    assert "BotSpot10" in options_line

    llms_txt = (ROOT / "llms.txt").read_text(encoding="utf-8")
    assert "ThetaDataBacktesting" in llms_txt
    assert "BotSpot10" in llms_txt
    llms_urls = _extract_parsed_urls(llms_txt)
    assert any(u.scheme == "https" and u.hostname == "www.thetadata.net" for u in llms_urls)
    data_source_line = next(
        (line for line in llms_txt.splitlines() if "BACKTESTING_DATA_SOURCE=" in line),
        "",
    )
    assert "thetadata" in data_source_line

    conf_py = (ROOT / "docsrc" / "conf.py").read_text(encoding="utf-8")
    assert "ThetaData" in conf_py

