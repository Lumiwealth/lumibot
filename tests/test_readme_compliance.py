"""Compliance regression guards for LumiBot README disclosures.

Ensures competition banners carry Official Rules / eligibility / sponsor
disclosures, footer disclosures preserve GNU GPL v3 and non-investment-advice /
CFTC 17 CFR 4.41 hypothetical-performance boundaries, and README copy contains
zero prohibited hype claims.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"
LOCALIZED_LANGS = ("zh-CN", "es", "fr", "de", "ja", "ko", "pt", "ru")


def _readme_text() -> str:
    return README.read_text(encoding="utf-8")


def _extract_section(markdown: str, heading: str) -> str:
    marker = f"## {heading}"
    assert marker in markdown, f"Missing expected section heading: {marker}"
    after = markdown.split(marker, 1)[1]
    next_heading = after.find("\n## ")
    return after if next_heading == -1 else after[:next_heading]


def test_readme_competition_section_includes_official_rules_and_eligibility():
    readme = _readme_text()
    competition = _extract_section(readme, "Free Weekly AI Trading Competition (Win $50)")
    lower = competition.lower()

    assert "no purchase necessary" in lower
    assert "18+" in competition
    assert "void where prohibited" in lower
    assert "lumiwealth, inc." in lower
    assert "https://botspot.trade/terms" in competition
    assert "official rules" in lower
    assert "\u2014" not in competition and "\u2013" not in competition


def test_readme_includes_gpl_v3_non_advice_and_hypothetical_performance_disclosures():
    readme = _readme_text()
    disclaimer = _extract_section(readme, "Disclaimer")
    license_section = _extract_section(readme, "License")
    footer = f"{disclaimer}\n{license_section}"
    lower = footer.lower()

    # Open-source GPL v3 + AS IS / no warranty boundary.
    assert "gnu general public license v3" in lower or "gnu gpl v3" in lower
    assert "gpl v3" in lower
    assert "as is" in lower
    assert "no warranty" in lower

    # Non-investment-advice and non-RIA / non-BD / non-CTA boundary.
    assert "educational" in lower
    assert "not investment advice" in lower
    assert "lumiwealth, inc." in lower
    assert "not a registered investment adviser" in lower
    assert "broker-dealer" in lower
    assert "commodity trading advisor" in lower

    # Substantial risk of loss + CFTC 17 CFR 4.41 hypothetical performance warning.
    assert "substantial risk of loss" in lower
    assert "hypothetical" in lower
    assert "17 cfr 4.41" in lower
    assert "do not guarantee future performance" in lower or "does not guarantee future" in lower
    assert "\u2014" not in footer and "\u2013" not in footer


def test_readme_contains_no_prohibited_performance_hype():
    lower = _readme_text().lower()
    banned_hype = (
        "guaranteed profit",
        "guaranteed returns",
        "proven strategy",
        "winning strategy",
        "risk-free",
    )
    for phrase in banned_hype:
        assert phrase not in lower, f"README.md contains prohibited hype phrase: {phrase!r}"


def test_localized_readmes_carry_terms_and_compliance_references():
    for lang in LOCALIZED_LANGS:
        path = ROOT / f"README.{lang}.md"
        text = path.read_text(encoding="utf-8")
        # Split into ## sections (skipping top header bar) so competition-section disclosures
        # cannot be satisfied by the footer alone.
        sections = text.split("\n## ")[1:]
        comp_section = next((s for s in sections if "utm_campaign=weekly_competition" in s), "")
        assert comp_section, f"{path.name} missing competition section"
        assert "https://botspot.trade/terms" in comp_section, f"{path.name} competition section missing terms URL"
        assert "18+" in comp_section, f"{path.name} competition section missing 18+ eligibility marker"
        assert "Lumiwealth, Inc." in comp_section, f"{path.name} competition section missing sponsor Lumiwealth, Inc."

        footer_lines = [line for line in text.splitlines() if line.strip()][-3:]
        footer = "\n".join(footer_lines)
        assert "https://botspot.trade/terms" in footer, f"{path.name} footer missing terms URL"
        assert "Lumiwealth, Inc." in footer, f"{path.name} footer missing Lumiwealth, Inc."
        assert "GPL v3" in footer, f"{path.name} footer missing GPL v3 reference"
        assert "17 CFR 4.41" in footer, f"{path.name} footer missing 17 CFR 4.41 reference"
        assert "\u2014" not in text and "\u2013" not in text and " - " not in text, path.name
