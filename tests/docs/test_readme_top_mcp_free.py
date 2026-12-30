"""Regression tests for the above-the-fold BotSpot MCP callout and partner placement in READMEs."""

import re
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[2]
LOCALIZED_LANGS = ("zh-CN", "es", "fr", "de", "ja", "ko", "pt", "ru")
MARKDOWN_HREF_RE = re.compile(r"\]\((https?://[^)\s]+)\)")
EXPECTED_LOCALIZED_UTM_CONTENTS = {
    "readme_top_competition",
    "top_text_link",
    "top_mcp_link",
    "top_mcp_free",
    "readme_competition_card_cta",
    "readme_competition_terms",
    "readme_mcp_card_cta",
    "readme_hosting",
    "readme_disclaimer_terms",
}


def _extract_parsed_markdown_urls(text: str):
    return [urlparse(url) for url in MARKDOWN_HREF_RE.findall(text)]


def _has_mcp_free_link(text: str) -> bool:
    for parsed in _extract_parsed_markdown_urls(text):
        qs = parse_qs(parsed.query)
        if (
            parsed.scheme == "https"
            and parsed.hostname == "botspot.trade"
            and parsed.path == "/agents"
            and qs.get("utm_source") == ["github"]
            and qs.get("utm_medium") == ["readme"]
            and qs.get("utm_campaign") == ["lumibot"]
            and qs.get("utm_content") == ["top_mcp_free"]
        ):
            return True
    return False


def _has_mcp_why_link(text: str) -> bool:
    for parsed in _extract_parsed_markdown_urls(text):
        qs = parse_qs(parsed.query)
        if (
            parsed.scheme == "https"
            and parsed.hostname == "lumibot.lumiwealth.com"
            and parsed.path == "/botspot_mcp.html"
            and parsed.fragment == "why-botspot-mcp"
            and qs.get("utm_source") == ["github"]
            and qs.get("utm_medium") == ["readme"]
            and qs.get("utm_campaign") == ["lumibot"]
            and qs.get("utm_content") == ["top_mcp_why"]
        ):
            return True
    return False


def _has_thetadata_link(text: str) -> bool:
    return any(
        parsed.scheme == "https"
        and parsed.hostname == "www.thetadata.net"
        and parsed.path == "/"
        and parsed.query == ""
        and parsed.fragment == ""
        for parsed in _extract_parsed_markdown_urls(text)
    )


def test_readme_restores_top_mcp_free_callout_above_fold_and_preserves_thetadata():
    """Keep the above-the-fold free BotSpot MCP callout (top_mcp_free) at the top
    of README.md and all 8 localized READMEs with distinct UTM attribution per
    placement, while keeping ThetaData #1 and intact."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    top_before_langs = readme.split("Read this in", 1)[0]
    top_before_why = readme.split("## Why LumiBot?", 1)[0]

    assert _has_mcp_free_link(top_before_langs)
    assert _has_mcp_free_link(top_before_why)
    assert readme.count("utm_content=top_mcp_free") == 1
    assert _has_mcp_why_link(top_before_langs)
    assert ".. _why-botspot-mcp:" in (ROOT / "docsrc" / "botspot_mcp.rst").read_text(encoding="utf-8")

    callout_line = next(line for line in top_before_langs.splitlines() if "utm_content=top_mcp_free" in line)
    assert callout_line.index("Claude") < callout_line.index("ChatGPT")
    assert "Codex" in callout_line
    assert "Antigravity" in callout_line
    assert "lumibot connect botspot" in callout_line
    assert "\u2014" not in callout_line and "\u2013" not in callout_line

    # ThetaData remains prominently intact and #1 in market data providers.
    why_section = readme.split("## Why LumiBot?", 1)[1].split("## ", 1)[0]
    assert _has_thetadata_link(why_section)
    assert "BotSpot10" in why_section
    providers_section = readme.split("## Recommended Market Data Providers", 1)[1].split("## ", 1)[0]
    provider_bullets = [line for line in providers_section.splitlines() if line.startswith("- ")]
    assert provider_bullets and "ThetaData" in provider_bullets[0]
    assert _has_thetadata_link(provider_bullets[0])
    assert "BotSpot10" in provider_bullets[0]

    # All 8 localized READMEs expose top_mcp_free once above their first heading
    # and require complete, distinct UTM parameters on every botspot.trade link.
    for lang in LOCALIZED_LANGS:
        localized = (ROOT / f"README.{lang}.md").read_text(encoding="utf-8")
        localized_top = localized.split("\n## ", 1)[0]
        assert _has_mcp_free_link(localized_top), f"README.{lang}.md missing top_mcp_free above first heading"
        assert _has_mcp_why_link(localized_top), f"README.{lang}.md missing top_mcp_why link above first heading"
        assert localized.count("utm_content=top_mcp_free") == 1, f"README.{lang}.md reuses top_mcp_free"
        loc_line = next(line for line in localized_top.splitlines() if "utm_content=top_mcp_free" in line)
        assert "\u2014" not in loc_line and "\u2013" not in loc_line

        botspot_urls = [
            parsed
            for parsed in _extract_parsed_markdown_urls(localized)
            if parsed.scheme == "https" and parsed.hostname == "botspot.trade"
        ]
        assert botspot_urls, f"README.{lang}.md missing botspot.trade links"
        seen = []
        for parsed in botspot_urls:
            qs = parse_qs(parsed.query)
            for key in ("utm_source", "utm_medium", "utm_campaign", "utm_content"):
                assert qs.get(key) and qs[key][0], f"Missing {key} on README.{lang}.md link: {parsed.geturl()}"
            seen.append(qs["utm_content"][0])
        assert len(seen) == len(set(seen)), f"Duplicate utm_content values in README.{lang}.md: {seen}"
        assert EXPECTED_LOCALIZED_UTM_CONTENTS.issubset(set(seen)), (
            f"README.{lang}.md missing expected utm_content tags: {EXPECTED_LOCALIZED_UTM_CONTENTS - set(seen)}"
        )
