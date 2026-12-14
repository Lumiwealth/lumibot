"""Docs entry points for AI coding assistants and framework comparisons.

People who land on the LumiBot docs from a search for another framework, or
who build with Claude Code, Codex or Cursor, should find a page that answers
their question and then a clear next step: install the free LumiBot trading
skills and connect the free BotSpot MCP. These tests fail if a page, its link
from the main entry pages, or its call to action disappears.
"""

import re
import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCSRC = ROOT / "docsrc"

ASSISTANT_PAGE = "claude_code_codex_cursor"
SKILLS_REPO = "https://github.com/Lumiwealth/lumibot-trading-skills"
CALLOUT = ".. include:: _snippets/botspot_mcp_callout.rst"

COMPARISONS = {
    "lumibot_vs_freqtrade": "https://github.com/freqtrade/freqtrade",
    "lumibot_vs_backtrader": "https://github.com/mementum/backtrader",
    "lumibot_vs_vectorbt": "https://github.com/polakowo/vectorbt",
    "lumibot_vs_nautilustrader": "https://github.com/nautechsystems/nautilus_trader",
    "lumibot_vs_lean": "https://github.com/QuantConnect/Lean",
    "lumibot_vs_openalice": "https://github.com/TraderAlice/OpenAlice",
    "lumibot_vs_tradingagents": "https://github.com/TauricResearch/TradingAgents",
}


def _read(name):
    return (DOCSRC / f"{name}.rst").read_text(encoding="utf-8")


def test_assistant_page_has_one_command_skill_install_and_mcp_connect():
    page = _read(ASSISTANT_PAGE)
    assert "/plugin marketplace add Lumiwealth/lumibot-trading-skills" in page
    assert "/plugin install lumibot-trading-skills@lumiwealth" in page
    assert "npx skills add Lumiwealth/lumibot-trading-skills" in page
    assert "Node 22" in page
    assert SKILLS_REPO in page
    # Setup now has one maintained destination rather than copied client instructions.
    assert "https://botspot.trade/agents" in (DOCSRC / "_snippets/botspot_mcp_connect.rst").read_text()
    assert CALLOUT in page
    assert ":description:" in page


def test_assistant_page_is_linked_from_home_getting_started_and_agents():
    for entry in ("index", "getting_started", "agents"):
        text = _read(entry)
        assert f":doc:`" in text and ASSISTANT_PAGE in text, f"{entry}.rst does not link {ASSISTANT_PAGE}"
    # Reachable from the sidebar, not only from body links.
    index = _read("index")
    toctree_entries = re.findall(r"^\s+.*<(\w+)>\s*$|^\s{3}(\w+)\s*$", index, flags=re.MULTILINE)
    flat = {a or b for a, b in toctree_entries}
    assert ASSISTANT_PAGE in flat


def test_every_comparison_page_exists_with_sources_and_cta():
    hub = _read("ai_trading_project_comparison")
    for page, repo in COMPARISONS.items():
        text = _read(page)
        assert ":description:" in text, page
        assert repo in text, f"{page} does not cite {repo}"
        assert "checked on" in text.lower(), f"{page} has no checked date"
        assert CALLOUT in text, f"{page} has no BotSpot MCP callout"
        assert ASSISTANT_PAGE in text, f"{page} does not link the coding-assistant page"
        assert SKILLS_REPO in text, f"{page} does not link the trading skills repo"
        assert re.search(rf"^\s+{page}\s*$", hub, flags=re.MULTILINE), f"hub toctree missing {page}"


def test_readme_points_to_trading_skills_once():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert readme.count("github.com/Lumiwealth/lumibot-trading-skills") == 1


def test_all_localized_entry_summaries_match_current_readme_and_homepage():
    # A change to either entry source must invalidate all old localized summaries.
    sources = (ROOT / "README.md", DOCSRC / "index.rst")
    content = b"\0".join(path.read_bytes() for path in sources)
    expected = hashlib.sha256(content).hexdigest()
    shipped = {"zh-CN", "es", "fr", "de", "ja", "ko", "pt", "ru"}
    assert {p.name.removeprefix("README.").removesuffix(".md")
            for p in ROOT.glob("README.*.md")} == shipped
    for language in shipped:
        text = (ROOT / f"README.{language}.md").read_text()
        assert f"<!-- entry-source-sha256: {expected} -->" in text, language
        for destination in (
            "https://botspot.trade/agents",
            "README.md#run-your-first-ai-backtest",
            "README.md#backtest-a-strategy",
            "README.md#build-a-hybrid-strategy",
            "https://github.com/Lumiwealth/lumibot-trading-skills",
        ):
            assert destination in text, (language, destination)
        assert "pip install lumibot" in text
        assert "lumibot demo" in text
        assert "lumibot connect botspot" in text
        assert "README.md#strategy-botspot-research" in text
        assert "botspot_mcp_superpowers.png" in text


def test_home_strategy_choices_link_to_sections_in_the_same_order():
    home = _read("index")
    labels = ("first-ai-strategy", "first-python-backtest", "first-hybrid-strategy")
    assert home.index("Native AI trading") < home.index("Three ways to build a strategy")
    assert (
        home.index("Why build with LumiBot?")
        < home.index("Three ways to build a strategy")
        < home.index("lumibot-banner-competition")
        < home.index("Connect your AI assistant\n***")
        < home.index("lumibot-banner-cloud")
        < home.index("Build an AI-native strategy")
    )
    readme = (ROOT / "README.md").read_text()
    assert (
        readme.index("## Why LumiBot?")
        < readme.index("## Three ways to build a strategy")
        < readme.index("## Connect your AI assistant")
        < readme.index("## Free Weekly AI Trading Competition")
        < readme.index("## Run your first AI backtest")
    )
    choices = home[home.index("Three ways to build a strategy"):home.index(".. _first-ai-strategy:")]
    for label in labels:
        assert f"<{label}>`" in choices
        assert home.count(f".. _{label}:") == 1
    assert [choices.index(f"<{label}>`") for label in labels] == sorted(
        choices.index(f"<{label}>`") for label in labels
    )
    assert [home.index(f".. _{label}:") for label in labels] == sorted(
        home.index(f".. _{label}:") for label in labels
    )


# Replace broken client deep links and duplicate rows with one bold setup CTA.
def test_connect_cta_has_one_destination_and_no_client_install_badges():
    snippet = (DOCSRC / "_snippets" / "botspot_mcp_connect.rst").read_text()
    assert snippet.count('<a ') == 1
    assert 'href="https://botspot.trade/agents"' in snippet
    assert "Connect Claude, ChatGPT or Codex" in snippet
    assert "<img" not in snippet
    assert not (DOCSRC / "_snippets" / "botspot_mcp_install_buttons.rst").exists()
    for source in [*_all_doc_sources(), ROOT / "README.md"]:
        text = source.read_text()
        for obsolete in ("cursor.com/en/install-mcp", "vscode.dev/redirect/mcp/install", "claude.ai/customize/connectors"):
            assert obsolete not in text, source.name


def _all_doc_sources():
    return sorted(DOCSRC.rglob("*.rst"))


def test_callout_is_compact_and_lists_every_client_and_separate_benefits():
    text = (DOCSRC / "_snippets" / "botspot_mcp_callout.rst").read_text()
    for client in ("Claude", "ChatGPT", "Codex", "Cursor", "VS Code"):
        assert client in text
    assert "**Community:**" in text and "**Marketplace:**" in text
    assert "**Broker linking:**" in text
    assert len(text.split()) < 120
    assert "Add custom connector" not in text
    assert text.count(".. include:: /_snippets/botspot_mcp_connect.rst") == 1
    page = _read(ASSISTANT_PAGE)
    assert page.count(CALLOUT) == 1
    assert page.index(CALLOUT) > page.index("Step 2:")
    assert "botspot_mcp_connect.rst" not in page


def test_home_and_readme_distinguish_strategy_types_from_coding_assistants():
    # October 26 correction: show strategy code; connection setup is its own section.
    home = _read("index")
    readme = (ROOT / "README.md").read_text()
    for text in (home, readme):
        for kind in ("Python strategies", "AI-native strategies", "Hybrid strategies"):
            assert kind in text
        for stale in ("AI is optional", "Choose your market", "Keep your strategy", "Own your code"):
            assert stale not in text
        assert "Backtest before trading" in text
        assert "Same strategy for backtesting and trading" in text
        assert "Multiple asset classes" in text
    assert "How to build an AI trading strategy" not in home
    assert home.index("Connect your AI assistant\n***") < home.index("Build an AI-native strategy")
    assert home.count("Connect your AI assistant\n***") == 1
    assert home.index(CALLOUT) > home.index("Connect your AI assistant\n***")
    assert "or another MCP-compatible" in _read("_snippets/botspot_mcp_callout")
    assert "system_prompt=" in readme
    assert "literalinclude:: _snippets/ai_strategy.py" in home
    assert home.count(".. _first-python-backtest:") == 1
    assert home.count("Why build with LumiBot?") == 1
    assert "Example: Research, Bull, Bear, and Trader Agents" not in home


def test_entry_pages_explain_botspot_research_inside_the_ai_strategy():
    home = _read("index")
    readme = (ROOT / "README.md").read_text()
    for section in (
        home.split("Build an AI-native strategy\n")[1].split(".. _first-python-backtest:")[0],
        readme.split("## Run your first AI backtest")[1].split("## Backtest a strategy")[0],
    ):
        assert "lumibot connect botspot" in section
        assert "BOTSPOT_RESEARCH_MCP_URL" in section
        assert "BOTSPOT_RESEARCH_MCP_TOKEN" in section
        assert "system_prompt" in section
        assert "automatically" in section
    assert ".. _strategy-botspot-research:" in home
    assert readme.count("## Connect your AI assistant") == 1



def test_no_paid_plan_required_wording():
    paths = (
        DOCSRC / "_snippets" / "botspot_mcp_connect.rst",
        DOCSRC / "_snippets" / "botspot_mcp_callout.rst",
        DOCSRC / f"{ASSISTANT_PAGE}.rst",
        ROOT / "README.md",
    )
    for path in paths:
        assert "paid plan required" not in path.read_text(encoding="utf-8").lower(), path.name


def test_editable_ai_example_runs_the_documented_lifecycle_and_matches_readme():
    # Exercise the published snippet's plumbing without a model call or broker action.
    # Recorder shape follows test_growth_entrypoints.test_two_roles_preserve_evidence_and_trading_ownership.
    from datetime import datetime
    from types import SimpleNamespace
    source = (DOCSRC / "_snippets/ai_strategy.py").read_text()
    namespace = {"__name__": "documentation_example"}
    exec(compile(source, "ai_strategy.py", "exec"), namespace)
    created, calls = [], []

    class Agents(dict):
        def create(self, **kwargs):
            created.append(kwargs)
            self[kwargs["name"]] = SimpleNamespace(run=lambda **args: calls.append(args))

    ctx = SimpleNamespace(agents=Agents(), get_datetime=lambda: datetime(2026, 4, 6))
    strategy = namespace["MyAIStrategy"]
    strategy.initialize(ctx)
    strategy.on_trading_iteration(ctx)
    strategy.on_trading_iteration(ctx)
    assert len(created) == 1
    assert created[0]["name"] == "trader" and created[0]["allow_trading"] is True
    assert created[0]["system_prompt"]
    assert len(calls) == 2
    assert all(c["context"] == {"as_of": "2026-04-06T00:00:00"} for c in calls)
    assert source.strip() in (ROOT / "README.md").read_text()


def test_entry_pages_keep_product_first_readme_and_clean_competition_links():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    top_line = next(line for line in readme.splitlines() if line.startswith("**Full docs:**"))
    assert "https://botspot.trade/sales" not in top_line
    assert "https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link" in top_line
    assert "https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition" in top_line
    assert "youtube.com" not in top_line.lower()

    # Product explanation comes FIRST on README.md: zero hero video image above "## Why LumiBot?".
    above_why = readme.split("Read this in", 1)[1].split("## Why LumiBot?", 1)[0]
    assert "<img" not in above_why.lower()
    assert "youtube" not in above_why.lower()
    assert "ytimg" not in above_why.lower()
    assert "watch last week" not in readme.lower()

    # Exact Rob Dec 14 README order: Why -> Three ways -> tight MCP -> prominent Competition -> AI code.
    assert (
        readme.index("## Why LumiBot?")
        < readme.index("## Three ways to build a strategy")
        < readme.index("## Connect your AI assistant")
        < readme.index("## Free Weekly AI Trading Competition (Win $50)")
        < readme.index("## Run your first AI backtest")
    )
    mcp_section = readme.split("## Connect your AI assistant", 1)[1].split("## Free Weekly AI Trading Competition", 1)[0]
    assert len([line for line in mcp_section.splitlines() if line.strip()]) <= 6
    competition = readme.split("## Free Weekly AI Trading Competition", 1)[1].split("## Run your first AI backtest", 1)[0]
    assert "https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition" in competition
    assert "Join the Free Competition" in competition
    assert "Rob Grzesik (creator of LumiBot)" in competition
    assert "free weekly AI trading competition" in competition
    assert "rollover" in competition.lower() or "roll over" in competition.lower()
    assert "1-week" not in competition.lower()
    assert "$50" in competition
    assert "<img" not in competition.lower()
    assert "youtube" not in competition.lower()
    assert "ytimg" not in competition.lower()
    assert "\u2014" not in competition and "\u2013" not in competition and " - " not in competition
    assert "self-paced" not in competition.lower() and "no pressure" not in competition.lower()

    # Every image in README.md must use an absolute https:// URL so PyPI never renders broken images.
    assert 'src="docs/assets/' not in readme
    assert "](docs/assets/readme/" not in readme
    for rel_img in (
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/ai-trading/free-challenge.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/community/reddit.svg",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/community/discord.svg",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/ai-trading/rob-bootcamp-teams.png",
    ):
        assert rel_img in readme, rel_img

    # setup.py project_urls exposes Free Weekly AI Trading Challenge on PyPI sidebar (never YouTube).
    setup_py = (ROOT / "setup.py").read_text(encoding="utf-8")
    assert '"Free Weekly AI Trading Challenge": "https://botspot.trade/challenges?utm_source=pypi&utm_medium=project_urls&utm_campaign=ai_trading_challenge"' in setup_py
    assert "youtube.com" not in setup_py.lower()

    home = _read("index")
    assert "Build Faster or Compete With AI" not in home
    assert "lumibot-two-lane-grid" not in home
    assert (
        home.index("Why build with LumiBot?")
        < home.index("Three ways to build a strategy")
        < home.index("lumibot-banner-competition")
        < home.index("Connect your AI assistant\n***")
        < home.index("lumibot-banner-cloud")
        < home.index("Build an AI-native strategy")
    )
    home_comp = home.split("lumibot-banner-competition", 1)[1].split("Connect your AI assistant\n", 1)[0]
    assert "https://botspot.trade/challenges?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_trading&amp;utm_content=home_top_challenge" in home_comp
    assert "Beat Rob in the Free Weekly AI Trading Competition" in home_comp
    assert "WIN $50" in home_comp
    assert "Rob Grzesik" in home_comp
    assert "rollover bounty" in home_comp.lower()
    assert "1-week" not in home_comp.lower()
    assert "\u2014" not in home_comp and "\u2013" not in home_comp and " - " not in home_comp
    assert "self-paced" not in home_comp.lower() and "no pressure" not in home_comp.lower()

    home_cloud = home.split("lumibot-banner-cloud", 1)[1].split("Build an AI-native strategy", 1)[0]
    assert "https://botspot.trade/agents?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot&amp;utm_content=home_top_cloud" in home_cloud
    assert "Explore BotSpot Cloud" in home_cloud
    # BotSpot Cloud card must NOT duplicate the BotSpot MCP pitch.
    assert "MCP" not in home_cloud
    assert "Claude" not in home_cloud and "ChatGPT" not in home_cloud and "Codex" not in home_cloud
    assert "\u2014" not in home_cloud and "\u2013" not in home_cloud and " - " not in home_cloud

    start_here = home.split(":caption: Start here", 1)[1].split(".. toctree::", 1)[0]
    assert "https://botspot.trade/sales" not in start_here
    assert "https://botspot.trade/agents?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot&utm_content=sidebar_build_bots" in start_here
    assert "Free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot_ai_trading&utm_content=sidebar_top_challenge>" in start_here

    conf = (DOCSRC / "conf.py").read_text(encoding="utf-8")
    note_block = conf.split("html_context = {", 1)[1].split("}", 1)[0]
    assert "#ffdd57" not in note_block
    assert "botspot.trade/sales" not in note_block
    assert "botspot.trade/agents" in note_block
    assert "https://botspot.trade/challenges?utm_source=lumibot_docs&amp;utm_medium=page_footer&amp;utm_campaign=ai_trading_challenge" in note_block
    assert 'data-footer-challenge-link="1"' in note_block
    assert "Free Weekly AI Trading Competition (Win $50)" in note_block
    assert "Explore BotSpot Cloud" in note_block
    assert "1-week" not in note_block.lower()
    assert "Join Free" in note_block
    assert "youtube" not in note_block.lower()
    assert "\u2014" not in note_block and "\u2013" not in note_block and " - " not in note_block

    # Furo page.html override renders the note on every non-homepage doc page without duplicating index.
    page_tpl = (DOCSRC / "_templates" / "page.html").read_text(encoding="utf-8")
    assert '{% extends "!page.html" %}' in page_tpl
    assert "pagename != master_doc" in page_tpl
    assert "{{ note }}" in page_tpl

    localized_one_week_tokens = (
        "1-week",
        "de 1 semana",
        "d'une semaine",
        "1-wochen",
        "1 週間",
        "1週間",
        "1주",
        "1-недельн",
        "一周 ai 交易竞赛",
    )
    for language in ("zh-CN", "es", "fr", "de", "ja", "ko", "pt", "ru"):
        text = (ROOT / f"README.{language}.md").read_text(encoding="utf-8")
        assert "https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition" in text, language
        assert "i.ytimg.com" not in text.lower(), language
        assert "youtube.com" not in text.lower(), language
        assert "<img" not in text.lower(), language
        for token in localized_one_week_tokens:
            assert token not in text.lower(), (language, token)
        assert "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png" in text, language
        assert "(docs/assets/readme/botspot_mcp_superpowers.png)" not in text, language
        assert "\u2014" not in text and "\u2013" not in text and " - " not in text, language


def test_banned_challenge_labels_are_absent_from_docs_readme_setup_and_hints():
    banned_phrases = (
        " ".join(("live", "build")),
        " ".join(("live", "ai", "build")),
        " ".join(("watch", "rob", "trade")),
        " ".join(("free", "live")),
        "watch walkthrough",
        "watch last week's",
        "i.ytimg.com",
        "youtube.com/embed",
        "youtube-nocookie.com",
        "1-week",
        "thu 8 pm",
    )
    banned_regexes = (
        re.compile(r"\bai\s+build\b", re.IGNORECASE),
    )
    files = [
        ROOT / "README.md",
        *sorted(ROOT.glob("README.*.md")),
        ROOT / "setup.py",
        ROOT / "lumibot" / "components" / "agents" / "botspot_hint.py",
        DOCSRC / "conf.py",
        DOCSRC / "_html" / "posthog.js",
        DOCSRC / "_html" / "custom.css",
        DOCSRC / "_templates" / "page.html",
        *_all_doc_sources(),
    ]
    for path in files:
        content = path.read_text(encoding="utf-8")
        lower = content.lower()
        for phrase in banned_phrases:
            assert phrase not in lower, f"{path.relative_to(ROOT)} still contains banned phrase {phrase!r}"
        for pattern in banned_regexes:
            assert not pattern.search(content), f"{path.relative_to(ROOT)} still matches banned pattern {pattern.pattern!r}"
