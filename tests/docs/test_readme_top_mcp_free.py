"""Regression tests for the above-the-fold BotSpot MCP callout and partner placement in READMEs."""

import re
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[2]
LOCALIZED_LANGS = ("zh-CN", "es", "fr", "de", "ja", "ko", "pt", "ru")
MCP_FREE_URL = (
    "https://botspot.trade/agents"
    "?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free"
)
MCP_WHY_URL = (
    "https://lumibot.lumiwealth.com/botspot_mcp.html"
    "?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why"
    "#why-botspot-mcp"
)


def test_readme_restores_top_mcp_free_callout_above_fold_and_preserves_thetadata():
    """Keep the above-the-fold free BotSpot MCP callout (top_mcp_free) at the top
    of README.md and all 8 localized READMEs with distinct UTM attribution per
    placement, while keeping ThetaData #1 and intact."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    top_before_langs = readme.split("Read this in", 1)[0]
    top_before_why = readme.split("## Why LumiBot?", 1)[0]

    assert MCP_FREE_URL in top_before_langs
    assert MCP_FREE_URL in top_before_why
    assert readme.count("utm_content=top_mcp_free") == 1
    assert MCP_WHY_URL in top_before_langs
    assert ".. _why-botspot-mcp:" in (ROOT / "docsrc" / "botspot_mcp.rst").read_text(encoding="utf-8")

    callout_line = next(line for line in top_before_langs.splitlines() if "utm_content=top_mcp_free" in line)
    assert callout_line.index("Claude") < callout_line.index("ChatGPT")
    assert "Codex" in callout_line
    assert "Antigravity" in callout_line
    assert "lumibot connect botspot" in callout_line
    assert "\u2014" not in callout_line and "\u2013" not in callout_line

    # ThetaData remains prominently intact and #1 in market data providers.
    why_section = readme.split("## Why LumiBot?", 1)[1].split("## ", 1)[0]
    assert "https://www.thetadata.net/" in why_section
    assert "BotSpot10" in why_section
    providers_section = readme.split("## Recommended Market Data Providers", 1)[1].split("## ", 1)[0]
    provider_bullets = [line for line in providers_section.splitlines() if line.startswith("- ")]
    assert provider_bullets and "ThetaData" in provider_bullets[0]
    assert "https://www.thetadata.net/" in provider_bullets[0]
    assert "BotSpot10" in provider_bullets[0]

    # All 8 localized READMEs expose top_mcp_free once above their first heading
    # and keep every tagged botspot.trade link's utm_content distinct across placements.
    for lang in LOCALIZED_LANGS:
        localized = (ROOT / f"README.{lang}.md").read_text(encoding="utf-8")
        localized_top = localized.split("\n## ", 1)[0]
        assert MCP_FREE_URL in localized_top, f"README.{lang}.md missing top_mcp_free above first heading"
        assert MCP_WHY_URL in localized_top, f"README.{lang}.md missing top_mcp_why link above first heading"
        assert localized.count("utm_content=top_mcp_free") == 1, f"README.{lang}.md reuses top_mcp_free"
        assert "utm_content=readme_mcp_card_cta" in localized, f"README.{lang}.md missing lower readme_mcp_card_cta"
        loc_line = next(line for line in localized_top.splitlines() if "utm_content=top_mcp_free" in line)
        assert "\u2014" not in loc_line and "\u2013" not in loc_line
        tagged_contents = [
            parse_qs(urlparse(url).query)["utm_content"][0]
            for url in re.findall(r'https://botspot\.trade[^\s<>"\)]+', localized)
            if parse_qs(urlparse(url).query).get("utm_content")
        ]
        assert len(tagged_contents) == len(set(tagged_contents)), (
            f"Duplicate utm_content values in README.{lang}.md: {tagged_contents}"
        )
