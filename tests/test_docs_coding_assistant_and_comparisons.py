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
        assert "banner-botspot-mcp.png" in text
        assert "botspot_mcp_superpowers.png" not in text
        assert "Antigravity" in text


def test_home_strategy_choices_link_to_sections_in_the_same_order():
    home = _read("index")
    labels = ("first-ai-strategy", "first-python-backtest", "first-hybrid-strategy")
    assert home.index("Native AI trading") < home.index("Three ways to build a strategy")
    assert (
        home.index("Why build with LumiBot?")
        < home.index("Three ways to build a strategy")
        < home.index("Build an AI-native strategy")
        < home.index("_snippets/botspot_competition_callout.rst")
        < home.index("Build a Python strategy")
        < home.index("Connect your AI assistant\n***")
        < home.index("_snippets/botspot_mcp_callout.rst")
        < home.index("Build a hybrid strategy")
        < home.index("Deploy on BotSpot Cloud or self-host 24/7")
        < home.index("_snippets/botspot_cloud_hosting_callout.rst")
        < home.index("Explore the framework")
    )
    readme = (ROOT / "README.md").read_text()
    assert (
        readme.index("## Why LumiBot?")
        < readme.index("## Three ways to build a strategy")
        < readme.index("## Run your first AI backtest")
        < readme.index("## Free Weekly AI Trading Competition (Win $50)")
        < readme.index("## Backtest a strategy")
        < readme.index("## Connect your AI assistant")
        < readme.index("## Build a hybrid strategy")
        < readme.index("## Deploy on BotSpot Cloud or self-host 24/7")
        < readme.index("## Explore LumiBot")
    )
    choices = home[home.index("Three ways to build a strategy"):home.index(".. _first-ai-strategy:")]
    for img in ("three-ways-ai-native.png", "three-ways-python.png", "three-ways-hybrid.png"):
        assert img in choices, img
    for label in labels:
        assert f'href="#{label}"' in choices
        assert home.count(f".. _{label}:") == 1
    assert [choices.index(f'href="#{label}"') for label in labels] == sorted(
        choices.index(f'href="#{label}"') for label in labels
    )
    assert [home.index(f".. _{label}:") for label in labels] == sorted(
        home.index(f".. _{label}:") for label in labels
    )


# Replace broken client deep links and duplicate rows with one bold setup CTA.
def test_connect_cta_has_one_destination_and_no_client_install_badges():
    snippet = (DOCSRC / "_snippets" / "botspot_mcp_connect.rst").read_text()
    assert snippet.count('<a ') == 1
    assert 'href="https://botspot.trade/agents"' in snippet
    assert "Connect Free MCP" in snippet
    assert 'data-ab-field="cta"' in snippet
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
    for client in ("Claude", "Codex", "Antigravity", "Cursor", "VS Code", "ChatGPT"):
        assert client in text
    assert text.index("Claude") < text.index("Codex") < text.index("Antigravity") < text.index("ChatGPT")
    assert "Marketplace &amp; Community" in text
    assert "<strong>Live Order Tracking &amp; Broker Linking:</strong>" in text
    assert len(re.findall(r"<li>", text)) == 4
    assert "banner-botspot-mcp.png" in text
    assert "What BotSpot MCP adds" not in text
    assert "Add custom connector" not in text
    assert text.count(".. include:: /_snippets/botspot_mcp_connect.rst") == 1
    page = _read(ASSISTANT_PAGE)
    assert page.count(CALLOUT) == 1
    assert page.index(CALLOUT) > page.index("Step 2:")
    assert "botspot_mcp_connect.rst" not in page
    # botspot_mcp.rst must render ONE unified MCP card with zero duplicate superpowers image stacked below it.
    mcp_page = _read("botspot_mcp")
    assert mcp_page.count(CALLOUT) == 1
    assert "botspot_mcp_superpowers.png" not in mcp_page
    assert mcp_page.index("Claude") < mcp_page.index("ChatGPT")


def test_home_and_readme_distinguish_strategy_types_from_coding_assistants():
    # Show runnable AI strategy code first; MCP connection follows naturally.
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
    assert home.index("Build an AI-native strategy") < home.index("Connect your AI assistant\n***")
    assert home.count("Connect your AI assistant\n***") == 1
    assert home.index(CALLOUT) > home.index("Connect your AI assistant\n***")
    assert "Claude, Codex &amp; Antigravity" in _read("_snippets/botspot_mcp_callout")
    assert "system_prompt=" in readme
    assert "literalinclude:: _snippets/ai_strategy.py" in home
    assert home.count(".. _first-python-backtest:") == 1
    assert home.count("Why build with LumiBot?") == 1
    assert "Example: Research, Bull, Bear, and Trader Agents" not in home


def test_entry_pages_explain_botspot_research_inside_the_ai_strategy():
    home = _read("index")
    readme = (ROOT / "README.md").read_text()
    for section in (
        home.split("Connect your AI assistant\n")[1].split(".. _first-hybrid-strategy:")[0],
        readme.split("## Connect your AI assistant")[1].split("## Build a hybrid strategy")[0],
    ):
        assert "lumibot connect botspot" in section
        assert "BOTSPOT_RESEARCH_MCP_URL" in section
        assert "BOTSPOT_RESEARCH_MCP_TOKEN" in section
        assert "system_prompt" in section
        assert "automatically" in section
    assert ".. _strategy-botspot-research:" in home
    assert "botspot_mcp_superpowers.png" not in home
    assert "botspot_mcp_superpowers.png" not in readme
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
    top_line = next(line for line in readme.splitlines() if line.startswith("**Free Weekly Competition (Win $50):**"))
    assert "https://botspot.trade/sales" not in top_line
    assert "https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link" in top_line
    assert "https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition" in top_line
    assert top_line.index("botspot.trade/challenges") < top_line.index("lumibot.lumiwealth.com")
    assert "youtube.com" not in top_line.lower()

    # Product explanation comes FIRST on README.md: zero hero video image above "## Why LumiBot?".
    above_why = readme.split("Read this in", 1)[1].split("## Why LumiBot?", 1)[0]
    assert "<img" not in above_why.lower()
    assert "youtube" not in above_why.lower()
    assert "ytimg" not in above_why.lower()
    assert "watch last week" not in readme.lower()

    # Natural v6 README order: runnable AI code first, Competition #1, Python code, ONE unified MCP #2, hybrid/broker code, Cloud Hosting #3.
    assert (
        readme.index("## Why LumiBot?")
        < readme.index("## Three ways to build a strategy")
        < readme.index("## Run your first AI backtest")
        < readme.index("## Free Weekly AI Trading Competition (Win $50)")
        < readme.index("## Backtest a strategy")
        < readme.index("## Connect your AI assistant")
        < readme.index("## Build a hybrid strategy")
        < readme.index("## Deploy on BotSpot Cloud or self-host 24/7")
        < readme.index("## Explore LumiBot")
    )
    three_ways = readme.split("## Three ways to build a strategy", 1)[1].split("## Run your first AI backtest", 1)[0]
    for item in ("1. AI-native strategies", "2. Python strategies", "3. Hybrid strategies"):
        assert item in three_ways, item
    for img in ("three-ways-ai-native.png", "three-ways-python.png", "three-ways-hybrid.png"):
        assert f"https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/{img}" in three_ways

    competition = readme.split("## Free Weekly AI Trading Competition (Win $50)", 1)[1].split("## Backtest a strategy", 1)[0]
    assert "https://botspot.trade/challenges?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=weekly_competition" in competition
    assert "Can You Beat Me at AI Trading This Week?" in competition
    assert "Join Free Competition" in competition
    assert "Rob Grzesik (creator of LumiBot)" in competition
    assert "your broker or a free practice account" in competition.lower()
    assert "prize grows by $50" in competition.lower()
    assert "bounty" not in competition.lower()
    assert "rollover" not in competition.lower()
    assert "1-week" not in competition.lower()
    assert "$50" in competition
    assert "banner-competition-trophy.png" in competition
    assert "free-challenge.png" not in readme
    assert "youtube" not in competition.lower()
    assert "ytimg" not in competition.lower()
    assert "\u2014" not in competition and "\u2013" not in competition and " - " not in competition
    assert "self-paced" not in competition.lower() and "no pressure" not in competition.lower()

    mcp_section = readme.split("## Connect your AI assistant", 1)[1].split("## Build a hybrid strategy", 1)[0]
    assert "banner-botspot-mcp.png" in mcp_section
    assert "Give your LumiBot agents superpowers" in mcp_section
    assert "Claude, Codex, Antigravity" in mcp_section
    assert "Connect Free MCP" in mcp_section

    hosting_section = readme.split("## Deploy on BotSpot Cloud or self-host 24/7", 1)[1].split("## Explore LumiBot", 1)[0]
    assert "banner-botspot-cloud.png" in hosting_section
    assert "Deploy Your LumiBot 24/7 in Seconds, Cheaper Than a Dedicated VPS" in hosting_section
    assert "Deploy My Bot" in hosting_section
    assert "https://lumibot.lumiwealth.com/deployment.html" in hosting_section

    # Every image in README.md must use an absolute https:// URL so PyPI never renders broken images.
    assert 'src="docs/assets/' not in readme
    assert "](docs/assets/readme/" not in readme
    for rel_img in (
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/three-ways-ai-native.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/three-ways-python.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/three-ways-hybrid.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-cloud.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-competition-trophy.png",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/community/reddit.svg",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/community/discord.svg",
        "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/ai-trading/rob-bootcamp-teams.png",
    ):
        assert rel_img in readme, rel_img

    # setup.py project_urls never exposes YouTube replay links on PyPI sidebar.
    setup_py = (ROOT / "setup.py").read_text(encoding="utf-8")
    assert "youtube.com" not in setup_py.lower()

    home = _read("index")
    assert "Build Faster or Compete With AI" not in home
    assert "lumibot-two-lane-grid" not in home
    assert (
        home.index("Why build with LumiBot?")
        < home.index("Three ways to build a strategy")
        < home.index("Build an AI-native strategy")
        < home.index(".. include:: _snippets/botspot_competition_callout.rst")
        < home.index("Build a Python strategy")
        < home.index(".. include:: _snippets/botspot_mcp_callout.rst")
        < home.index("Build a hybrid strategy")
        < home.index("Deploy on BotSpot Cloud or self-host 24/7")
        < home.index(".. include:: _snippets/botspot_cloud_hosting_callout.rst")
        < home.index("Explore the framework")
    )

    start_here = home.split(":caption: Start here", 1)[1].split(".. toctree::", 1)[0]
    assert "https://botspot.trade/sales" not in start_here
    assert "https://botspot.trade/agents?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot&utm_content=sidebar_build_bots" in start_here
    assert "Free AI Trading Challenge <https://botspot.trade/challenges?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot_ai_trading&utm_content=sidebar_top_challenge>" in start_here
    assert "Host & Deploy 24/7 <deployment>" in start_here

    conf = (DOCSRC / "conf.py").read_text(encoding="utf-8")
    note_block = conf.split("html_context = {", 1)[1].split("}", 1)[0]
    assert "#ffdd57" not in note_block
    assert "botspot.trade/sales" not in note_block
    assert "botspot.trade/agents" in note_block
    assert "https://botspot.trade/challenges?utm_source=lumibot_docs&amp;utm_medium=page_footer&amp;utm_campaign=ai_trading_challenge" in note_block
    assert 'data-footer-challenge-link="1"' in note_block
    assert 'data-ab-component="competition"' in note_block
    assert "WIN $50 EVERY WEEK" in note_block
    assert "Free Weekly AI Trading Competition (Win $50)" not in note_block
    assert "Can You Beat Me at AI Trading This Week?" in note_block
    assert "banner-competition-trophy.png" in note_block
    assert "Explore BotSpot Cloud" in note_block
    assert "1-week" not in note_block.lower()
    assert "Join Free Competition" in note_block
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
        assert "https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png" in text, language
        assert "(docs/assets/readme/botspot_mcp_superpowers.png)" not in text, language
        assert "chatgpt or claude" not in text.lower(), language
        assert "\u2014" not in text and "\u2013" not in text and " - " not in text, language


def test_banned_challenge_labels_are_absent_from_docs_readme_setup_and_hints():
    banned_phrases = (
        " ".join(("live", "build")),
        " ".join(("live", "ai", "build")),
        " ".join(("watch", "rob", "trade")),
        " ".join(("free", "live", "build")),
        "watch walkthrough",
        "watch last week's",
        "i.ytimg.com",
        "youtube.com/embed",
        "youtube-nocookie.com",
        "1-week",
        "thu 8 pm",
        "rollover bounty",
        "$50 bounty",
        "bounty",
        "without touching a server",
        "chatgpt or claude",
        "turn claude, chatgpt, or codex into your trading bot builder",
        "stop copy-pasting docs",
        "write, backtest, and deploy lumibot bots straight from claude",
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


def test_three_reusable_obsidian_snippets_meet_v3_copy_visual_and_asset_rules():
    expected = [
        (
            "botspot_mcp_callout.rst",
            "mcp",
            "https://botspot.trade/agents",
            "_static/images/cards/banner-botspot-mcp.png",
            "Give your LumiBot agents superpowers",
        ),
        (
            "botspot_cloud_hosting_callout.rst",
            "hosting",
            "https://botspot.trade/agents?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_cloud&amp;utm_content=hosting_card",
            "_static/images/cards/banner-botspot-cloud.png",
            "Deploy Your LumiBot 24/7 in Seconds, Cheaper Than a Dedicated VPS",
        ),
        (
            "botspot_competition_callout.rst",
            "competition",
            "https://botspot.trade/challenges?utm_source=documentation&amp;utm_medium=docs&amp;utm_campaign=lumibot_ai_trading&amp;utm_content=competition_card",
            "_static/images/cards/banner-competition-trophy.png",
            "Can You Beat Me at AI Trading This Week?",
        ),
    ]
    for filename, comp, url, img_src, headline in expected:
        text = (DOCSRC / "_snippets" / filename).read_text(encoding="utf-8")
        assert f'data-ab-component="{comp}"' in text, filename
        for field in ("eyebrow", "title", "copy"):
            assert f'data-ab-field="{field}"' in text, (filename, field)
        assert url in text, (filename, url)
        assert img_src in text, (filename, img_src)
        assert headline in text, (filename, headline)
        assert "\u2014" not in text and "\u2013" not in text, filename
        lower = text.lower()
        for banned in ("no code", "no coding", "zero-code", "what botspot mcp adds", "1-week"):
            assert banned not in lower, (filename, banned)
        img_name = img_src.rsplit("/", 1)[-1]
        assert (DOCSRC / "_html" / "images" / "cards" / img_name).is_file(), img_name
        assert (ROOT / "docs" / "assets" / "docs-cards" / img_name).is_file(), img_name

    # All 6 approved visual card PNGs exist in both static docs and raw GitHub asset paths.
    for asset in (
        "three-ways-ai-native.png",
        "three-ways-python.png",
        "three-ways-hybrid.png",
        "banner-competition-trophy.png",
        "banner-botspot-mcp.png",
        "banner-botspot-cloud.png",
    ):
        static_path = DOCSRC / "_html" / "images" / "cards" / asset
        docs_path = ROOT / "docs" / "assets" / "docs-cards" / asset
        assert static_path.is_file() and static_path.stat().st_size > 100_000, asset
        assert docs_path.is_file() and docs_path.read_bytes() == static_path.read_bytes(), asset

    # Hosting snippet stays focused on 24/7 cloud hosting (never duplicates MCP coding assistant pitch).
    hosting_text = (DOCSRC / "_snippets" / "botspot_cloud_hosting_callout.rst").read_text(encoding="utf-8")
    for assistant in ("MCP", "Claude", "ChatGPT", "Codex"):
        assert assistant not in hosting_text, assistant

    # Competition snippet allows both user broker and free practice account.
    comp_text = (DOCSRC / "_snippets" / "botspot_competition_callout.rst").read_text(encoding="utf-8")
    assert "your broker or a free practice account" in comp_text.lower()


def test_site_wide_proliferation_and_zero_back_to_back_promo_cards():
    mcp_pages = (
        "claude_code_codex_cursor", "examples", "cli", "indicators",
        "ai_trading_project_comparison", "common_mistakes", "faq",
        "MIGRATING_FROM_BACKTRADER", "deployment", "index",
    )
    hosting_pages = (
        "index", "deployment", "strategy_run_modes", "getting_started",
        "brokers.alpaca", "brokers.schwab", "environment_variables",
    )
    competition_pages = (
        "index", "getting_started", "backtesting", "backtesting.how_to_backtest",
        "examples", "agents", "agents_quickstart", "agents_examples",
        "fundamentals", "indicators", "ai_trading_project_comparison", "faq",
        "brokers", "brokers.alpaca", "brokers.schwab",
        "brokers.interactive_brokers", "brokers.tradier",
        "cli", "MIGRATING_FROM_BACKTRADER",
    )
    snippets = (
        ".. include:: _snippets/botspot_mcp_callout.rst",
        ".. include:: _snippets/botspot_cloud_hosting_callout.rst",
        ".. include:: _snippets/botspot_competition_callout.rst",
    )
    for page in mcp_pages:
        assert _read(page).count(snippets[0]) == 1, page
    for page in hosting_pages:
        assert _read(page).count(snippets[1]) == 1, page
    for page in competition_pages:
        assert _read(page).count(snippets[2]) == 1, page

    # Verify Competition comes FIRST on every page that includes both Competition and MCP,
    # zero back-to-back promo cards, and short pages (<300 lines) never carry 3 inline cards.
    checked = set(mcp_pages) | set(hosting_pages) | set(competition_pages)
    for page in sorted(checked):
        text = _read(page)
        lines = text.splitlines()
        promo_indices = [i for i, line in enumerate(lines) if line.strip() in snippets]
        if len(lines) < 300:
            assert len(promo_indices) <= 2, f"{page}.rst (<300 lines) has {len(promo_indices)} inline promo cards"
        if snippets[2] in text and snippets[0] in text:
            assert text.index(snippets[2]) < text.index(snippets[0]), f"{page}.rst: Competition must precede MCP"
        for prev, curr in zip(promo_indices, promo_indices[1:]):
            between = [ln.strip() for ln in lines[prev + 1 : curr] if ln.strip()]
            assert len(between) >= 20, f"{page}.rst has cramped promo cards at lines {prev+1} and {curr+1} ({len(between)} lines)"

    # Deployment page carries flagship title, side-by-side comparison table, and zero em/en dashes.
    dep = _read("deployment")
    assert dep.splitlines()[2] == "Host and Deploy a LumiBot Trading Strategy 24/7"
    assert ".. _secrets-configuration:" in dep
    assert "cta_deploy_on_botspot.png" not in dep
    assert "\u2014" not in dep and "\u2013" not in dep
    for row_label in (
        "BotSpot Cloud vs. Self-Hosted VPS",
        "**Monthly cost**",
        "**Setup time**",
        "**Broker token refreshes**",
        "**Market & research data**",
        "**Live tracking & kill switch**",
    ):
        assert row_label in dep, row_label
    assert dep.index(snippets[0]) < dep.index("Secrets Configuration\n---"), "MCP card should not be buried below Secrets tables"

    # Schwab page places Competition -> MCP -> Hosting naturally without burying MCP/Hosting at lines 500/890.
    schwab_lines = _read("brokers.schwab").splitlines()
    assert schwab_lines.index(snippets[2]) < schwab_lines.index(snippets[0]) < schwab_lines.index(snippets[1]) < 300

    # Zero back-to-back promo sections on README.md.
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    sections = [s.splitlines()[0].strip() for s in readme.split("\n## ")[1:]]
    promo_headings = {
        "Connect your AI assistant",
        "Deploy on BotSpot Cloud or self-host 24/7",
        "Free Weekly AI Trading Competition (Win $50)",
    }
    for first, second in zip(sections, sections[1:]):
        assert not (first in promo_headings and second in promo_headings), (first, second)


def test_footer_competition_card_suppressed_when_page_already_renders_inline_competition_card():
    import importlib.util
    import sys
    from types import SimpleNamespace

    spec = importlib.util.spec_from_file_location("lumibot_docsrc_conf_dedup", ROOT / "docsrc" / "conf.py")
    mod = importlib.util.module_from_spec(spec)
    original_modules = sys.modules.copy()
    original_path = list(sys.path)
    try:
        spec.loader.exec_module(mod)
    finally:
        for name in set(sys.modules) - set(original_modules):
            sys.modules.pop(name, None)
        sys.modules.update(original_modules)
        sys.path[:] = original_path

    app = SimpleNamespace(
        config=SimpleNamespace(root_doc="index", html_baseurl="https://lumibot.lumiwealth.com/"),
        env=SimpleNamespace(titles={"fundamentals": SimpleNamespace(astext=lambda: "Fundamentals"), "brokers.schwab": SimpleNamespace(astext=lambda: "Schwab")}),
        builder=SimpleNamespace(get_target_uri=lambda p: f"{p}.html"),
    )

    ctx_inline = {"note": mod.html_context["note"], "body": '<section class="lumibot-banner-card lumibot-banner-competition"></section>'}
    mod._prepare_page_metadata(app, "fundamentals", "page.html", ctx_inline, None)
    assert ctx_inline["note"] == ""

    ctx_other = {"note": mod.html_context["note"], "body": "<p>Regular broker guide</p>"}
    mod._prepare_page_metadata(app, "brokers.schwab", "page.html", ctx_other, None)
    assert "lumibot-site-note" in ctx_other["note"]
