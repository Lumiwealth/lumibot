# Configuration file for the Sphinx documentation builder.
#
# This file only contains a selection of the most common options. For a full
# list see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

# -- Path setup --------------------------------------------------------------

# If extensions (or modules to document with autodoc) are in another directory,
# add these directories to sys.path here. If the directory is relative to the
# documentation root, use os.path.abspath to make it absolute, like shown here.
#
import datetime
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import urljoin
from xml.sax.saxutils import escape

from docutils import nodes

# Ensure the repository root is discoverable before any installed packages so
# autodoc resolves modules from the local checkout instead of site-packages.
sys.path.insert(0, os.path.abspath('..'))
# Keep the docs directory as well for any local helpers under docsrc/.
sys.path.insert(0, os.path.abspath('.'))

# Ensure previously-imported site-packages versions of ``lumibot`` don't shadow
# the local project when Sphinx auto-imports modules during repeated builds.
for _mod in list(sys.modules):
    if _mod == "lumibot" or _mod.startswith("lumibot."):
        sys.modules.pop(_mod)

# -- Project information -----------------------------------------------------

project = "Lumibot"
copyright = "2021, Lumiwealth"
author = "Lumiwealth Inc."

html_title = "Lumibot"
html_baseurl = "https://lumibot.lumiwealth.com/"

source_paths = ["lumibot.brokers", "backtesting"]


# -- General configuration ---------------------------------------------------

# Add any Sphinx extension module names here, as strings. They can be
# extensions coming with Sphinx (named 'sphinx.ext.*') or your custom
# ones.
extensions = [
    "sphinx.ext.napoleon",
    "sphinx.ext.autosummary",
    "sphinx.ext.autodoc",
    "sphinx_llms_txt",  # Generates llms.txt and llms-full.txt for AI assistants
    "sphinxext.opengraph",  # Open Graph and Twitter cards for shared links
]

# Generate missing API pages without replacing authored examples and notes.
autosummary_generate_overwrite = False

# ============================================================================
# Open Graph / Twitter cards
# ----------------------------------------------------------------------------
# Without these, every docs link shared on X, LinkedIn, Discord or Slack
# renders as a bare URL with no title, image or description.
# ============================================================================
ogp_site_url = "https://lumibot.lumiwealth.com/"
ogp_site_name = "LumiBot"
ogp_image = "https://lumibot.lumiwealth.com/_static/lumibot-social-card.png"
ogp_image_alt = "LumiBot: AI trading agents that actually place the trade"
ogp_description_length = 200
ogp_type = "website"
ogp_enable_meta_description = False
ogp_custom_meta_tags = [
    '<meta name="twitter:card" content="summary_large_image" />',
]

# ============================================================================
# sphinx-llms-txt configuration for AI discoverability
# ============================================================================
llms_txt_summary = """Lumibot is a Python trading and backtesting framework for stocks, options, crypto, futures, forex, and prediction markets.
It supports multiple brokers (Alpaca, Interactive Brokers, Tradier, Schwab, Tradovate, ProjectX/TopstepX, Bitunix, Kalshi, Polymarket, CCXT) and data sources (Yahoo, Alpaca, Polygon, Databento, IBKR, Kalshi, Polymarket, CCXT).
Lumibot also includes built-in AI trading agents (self.agents.create, self.agents.decide, self.agents.run_together, self.agents.run_batch), parallel read-only tools, DuckDB-powered time-series analysis, replayable agent backtests, prediction-market agent tools, optional live order approval hooks, and external MCP tool support.

CRITICAL RULES FOR CODE GENERATION:
- NEVER use datetime.now() or datetime.today() - always use self.get_datetime() for backtesting compatibility
- NEVER use 'from __future__ import annotations' - it breaks Lumibot's type checking
- Use self.vars for persistent variables across lifecycle methods (e.g., self.vars.my_variable = value)
- Use self.log_message() instead of print() for proper logging
- Get current prices with self.get_last_price(asset) - returns None if unavailable
- Submit orders with self.submit_order(order) where order = self.create_order(asset, quantity, side)
- Access portfolio with self.portfolio_value, self.cash, self.positions
- Implement on_trading_iteration() for main strategy logic - runs once per bar/iteration
- For options: Use self.create_asset(symbol, asset_type=Asset.AssetType.OPTION, expiration=date, strike=price, right='call'|'put')
- AI agents live on self.agents and should be created in initialize()
- Use DuckDB for agent time-series analysis instead of passing large bar payloads in prompt text
"""

# Add any paths that contain templates here, relative to this directory.
templates_path = ["_templates"]

# List of patterns, relative to source directory, that match files and
# directories to ignore when looking for source files.
# This pattern also affects html_static_path and html_extra_path.
exclude_patterns = [
    "_build",
    "_includes",
    "_snippets",
    "Thumbs.db",
    ".DS_Store",
    "strategy_methods.*/strategies.strategy.*.rst",
    "strategy_properties/strategies.strategy.*.rst",
]


# -- Options for HTML output -------------------------------------------------

# The theme to use for HTML and HTML Help pages.  See the documentation for
# a list of builtin themes.
#
html_theme = "furo"

# ============================================================================
# Freshness signals for AI discoverability
# ============================================================================
# Show "Last updated" on all pages (helps AI know content is fresh)
html_last_updated_fmt = "%B %d, %Y"

html_theme_options = {
    "sidebar_hide_name": True,
    "light_logo": "Lumibot_Logo.webp",
    "dark_logo": "Lumibot_Logo.webp",
}

html_favicon = "_html/lumibot_favicon_transparent.png"

# Add any paths that contain custom static files (such as style sheets) here,
# relative to this directory. They are copied after the builtin static files,
# so a file named "default.css" will overwrite the builtin "default.css".
html_static_path = ["_html", "../docs/assets/community"]
html_css_files = ["custom.css"]
html_js_files = ["posthog.js"]
html_extra_path = ["_extra"]


def _canonical_url(app, pagename):
    path = "" if pagename == app.config.root_doc else app.builder.get_target_uri(pagename)
    return urljoin(app.config.html_baseurl, path)


def _prepare_page_metadata(app, pagename, templatename, context, doctree):
    """Share the authored description and canonical URL with the theme and Open Graph."""
    context["pageurl"] = _canonical_url(app, pagename)
    page_title = app.env.titles[pagename].astext() if pagename in app.env.titles else pagename
    description = next(
        (node.get("content") for node in doctree.findall(nodes.meta)
         if node.get("name") == "description"),
        None,
    ) if doctree is not None else None
    context["page_description"] = description or (
        f"{page_title}: setup, usage, and reference documentation for the LumiBot Python trading framework."
    )
    share_image = {
        "index": "benefit-hero.png",
        "agents_examples": "example-gallery.png",
        "agents_quickstart": "backtest-benefit.png",
        "standalone_components": "component-research.png",
    }.get(pagename)
    context["share_image_url"] = urljoin(
        app.config.html_baseurl, f"_images/{share_image}" if share_image else "_static/lumibot-social-card.png"
    )
    context["meta"] = dict(context.get("meta") or {})
    context["meta"].update({
        "og:url": context["pageurl"],
        "og:description": context["page_description"],
        "og:image": context["share_image_url"],
        "og:image:alt": page_title,
    })
    if pagename == app.config.root_doc:
        context["meta"]["og:title"] = "Lumibot: Python Algorithmic Trading and AI Agents"
    elif context["meta"].get("seo_title"):
        # Short on-page H1 for phones, full search title for shares (see _templates/base.html).
        context["meta"]["og:title"] = context["meta"]["seo_title"]
    if context.get("note") and "lumibot-banner-competition" in (context.get("body") or ""):
        context["note"] = ""
    elif "/" in pagename and context.get("note"):
        rel_prefix = "../" * pagename.count("/")
        context["note"] = context["note"].replace('src="_static/', f'src="{rel_prefix}_static/')


_INCLUDE_RE = re.compile(r"^\s*\.\.\s+(?:include|literalinclude)::\s+(\S+)", re.MULTILINE)
_AUTODOC_RE = re.compile(
    r"^\s*\.\.\s+(?:auto\w+|automodule|autoclass|autofunction|automethod|autosummary)::",
    re.MULTILINE,
)


def _git_commit_dates(repo_root):
    """Map repo-relative paths to their newest commit date, or None if history is unusable.

    Shallow CI clones would make every file look freshly changed, so they return None
    and the sitemap simply omits lastmod instead of inventing freshness.
    """
    try:
        shallow = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "--is-shallow-repository"],
            capture_output=True, text=True, timeout=30, check=True,
        ).stdout.strip()
        if shallow != "false":
            return None
        log = subprocess.run(
            ["git", "-C", str(repo_root), "log", "--format=@%cI", "--name-only"],
            capture_output=True, text=True, timeout=120, check=True,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    dates, current = {}, None
    for line in log.splitlines():
        if line.startswith("@"):
            current = line[1:]
        elif line and current:
            dates.setdefault(line, current)  # git log is newest first
    return dates


def _page_lastmod(source_path, srcdir, repo_root, dates):
    """Newest commit date of a page and the files it includes.

    Autodoc pages are generated from Python source, so their RST history is not an
    honest change date; they get no lastmod at all.
    """
    try:
        text = source_path.read_text(encoding="utf-8")
    except OSError:
        return None
    if _AUTODOC_RE.search(text):
        return None
    paths = [source_path]
    for target in _INCLUDE_RE.findall(text):
        base = Path(srcdir) if target.startswith("/") else source_path.parent
        paths.append((base / target.lstrip("/")).resolve())
    found = []
    for path in paths:
        try:
            key = path.resolve().relative_to(repo_root).as_posix()
        except ValueError:
            return None  # included file outside the repository: date unknown
        if key not in dates:
            return None  # uncommitted or untracked input: date unknown
        found.append(datetime.datetime.fromisoformat(dates[key]).astimezone(datetime.timezone.utc))
    return max(found).strftime("%Y-%m-%d") if found else None


def _generate_sitemap(app, exception):
    """List built documents, excluding copied redirects and Sphinx utility pages.

    lastmod is the newest commit touching the page or its include/literalinclude
    files. It is omitted for autodoc pages, untracked inputs and shallow clones.
    """
    if exception is not None or app.builder.name != "html":
        return
    srcdir = Path(app.srcdir).resolve()
    repo_root = None
    try:
        repo_root = Path(subprocess.run(
            ["git", "-C", str(srcdir), "rev-parse", "--show-toplevel"],
            capture_output=True, text=True, timeout=30, check=True,
        ).stdout.strip()).resolve()
    except (OSError, subprocess.SubprocessError):
        pass
    dates = _git_commit_dates(repo_root) if repo_root else None
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
    ]
    for pagename in sorted(app.env.found_docs):
        loc = f"<loc>{escape(_canonical_url(app, pagename))}</loc>"
        lastmod = None
        if dates:
            lastmod = _page_lastmod(Path(app.env.doc2path(pagename)), srcdir, repo_root, dates)
        if lastmod:
            loc += f"<lastmod>{lastmod}</lastmod>"
        lines.append(f"  <url>{loc}</url>")
    lines.append("</urlset>")
    (Path(app.outdir) / "sitemap.xml").write_text("\n".join(lines) + "\n", encoding="utf-8")

html_context = {
    'note': """
    <div class="important-note lumibot-site-note lumibot-ab-competition" data-ab-component="competition">
        <div class="lumibot-site-note-grid">
            <div class="lumibot-site-note-body">
                <div class="lumibot-site-note-kicker">
                    <span class="lumibot-banner-prize-tag" data-ab-field="badge">WIN $50 EVERY WEEK</span>
                    <span class="lumibot-site-note-eyebrow" data-ab-field="eyebrow">FREE WEEKLY AI TRADING COMPETITION</span>
                </div>
                <h3 class="lumibot-site-note-title" data-ab-field="title">Beat Rob in the Free Weekly AI Trading Competition</h3>
                <p class="lumibot-site-note-copy" data-ab-field="copy">Go head to head against Rob Grzesik (creator of LumiBot) using your own broker or a free practice account. Finish #1 above Rob's weekly return for a $50 cash prize, with rollover bounty whenever nobody beats him.</p>
                <p class="lumibot-site-note-copy lumibot-site-note-cloud"><strong>BotSpot Cloud:</strong> Run 24/7 managed LumiBot strategies with live deployment logs, alerts, and built-in market data.</p>
                <div class="lumibot-site-note-actions">
                    <a class="lumibot-site-note-btn-primary" data-footer-challenge-link="1" data-ab-field="cta" href="https://botspot.trade/challenges?utm_source=lumibot_docs&amp;utm_medium=page_footer&amp;utm_campaign=ai_trading_challenge&amp;utm_content=every_page_note_challenge" target="_blank" rel="noopener">Enter the Competition Free &#8594;</a>
                    <a class="lumibot-site-note-btn-secondary" href="https://botspot.trade/agents?utm_source=lumibot_docs&amp;utm_medium=page_footer&amp;utm_campaign=lumibot&amp;utm_content=every_page_note" target="_blank" rel="noopener">Explore BotSpot Cloud &#8594;</a>
                </div>
            </div>
            <div class="lumibot-site-note-media">
                <img src="_static/images/cards/banner-competition-trophy.png" alt="Gold championship trophy for the Free Weekly AI Trading Competition" class="lumibot-site-note-art" loading="lazy">
            </div>
        </div>
    </div>
    """
}

# -- Extension configuration ------------------------------------------------

# Update the mocked import list to contain only valid Python identifiers
autodoc_mock_imports = [
    "alpaca", "polygon", "ibapi", "yfinance", "quandl", "sqlalchemy",
    "bcrypt", "scipy", "quantstats", "python_dotenv", "ccxt", "pyarrow", "tqdm",
    "lumiwealth_tradier", "psycopg2_binary", "exchange_calendars", "duckdb", "tabulate",
    "thetadata", "holidays", "psutil", "openai", "schwab_py", "free_proxy", "fp",
]

# Provide light-weight stubs for symbols/modules that moved/changed names
# or to ensure critical attributes like __version__ are strings.
import sys
from types import ModuleType
from unittest.mock import MagicMock

# Custom mock for 'fp' as a package containing an 'fp' submodule
fp_package_mock = MagicMock()
fp_package_mock.__name__ = 'fp'
fp_package_mock.__path__ = ['fp']
fp_package_mock.__file__ = 'fp/__init__.py'
fp_package_mock.__version__ = '0.0.0'
fp_package_mock.__spec__ = MagicMock(name='fp')
sys.modules['fp'] = fp_package_mock

fp_submodule_mock = MagicMock()
fp_submodule_mock.__name__ = 'fp.fp'
fp_submodule_mock.__file__ = 'fp/fp.py'
fp_submodule_mock.__version__ = '0.0.0'
fp_submodule_mock.__spec__ = MagicMock(name='fp.fp')
sys.modules['fp.fp'] = fp_submodule_mock
setattr(fp_package_mock, 'fp', fp_submodule_mock)

# Setup Mocks with string __version__ and __spec__ for all autodoc_mock_imports
for mod_name in autodoc_mock_imports:
    if mod_name not in sys.modules:
        mock_obj = MagicMock()
        mock_obj.__name__ = mod_name
        mock_obj.__file__ = f'{mod_name.replace(".", "/")}.py'
        mock_obj.__version__ = "0.0.0"
        mock_obj.__spec__ = MagicMock(name=mod_name)
        sys.modules[mod_name] = mock_obj

        # Special handling for packages that need to be treated as such with submodules
        if mod_name == "scipy":
            mock_obj.__path__ = [mod_name.replace('.', '/')] 
            stats_mod_name = "scipy.stats"
            _stats_mock = MagicMock(name=stats_mod_name, __version__="0.0.0")
            _stats_mock.__file__ = f'{stats_mod_name.replace(".", "/")}.py'
            _stats_mock.__spec__ = MagicMock(name=stats_mod_name)
            setattr(mock_obj, "stats", _stats_mock)
            sys.modules[stats_mod_name] = _stats_mock
        
        elif mod_name == "sqlalchemy":
            mock_obj.__path__ = [mod_name.replace('.', '/')] 
            exc_mod_name = "sqlalchemy.exc"
            _exc_mock = MagicMock(name=exc_mod_name, __version__="0.0.0")
            _exc_mock.__file__ = f'{exc_mod_name.replace(".", "/")}.py'
            _exc_mock.__spec__ = MagicMock(name=exc_mod_name)
            setattr(mock_obj, "exc", _exc_mock)
            sys.modules[exc_mod_name] = _exc_mock

        elif mod_name == "pyarrow":
            mock_obj.__path__ = [mod_name.replace('.', '/')]
            parquet_mod_name = "pyarrow.parquet"
            _parquet_mock = MagicMock(name=parquet_mod_name, __version__="0.0.0")
            _parquet_mock.__file__ = f'{parquet_mod_name.replace(".", "/")}.py'
            _parquet_mock.__spec__ = MagicMock(name=parquet_mod_name)
            setattr(mock_obj, "parquet", _parquet_mock)
            sys.modules[parquet_mod_name] = _parquet_mock

        elif mod_name == "ibapi":
            mock_obj.__path__ = [mod_name.replace('.', '/')] 
            setattr(mock_obj, "TickerId", MagicMock(name="TickerId", __module__=mod_name))
            setattr(mock_obj, "TickType", MagicMock(name="TickType", __module__=mod_name))
            setattr(mock_obj, "OrderId", MagicMock(name="OrderId", __module__=mod_name))
            setattr(mock_obj, "SetOfString", MagicMock(name="SetOfString", __module__=mod_name))
            setattr(mock_obj, "SetOfFloat", MagicMock(name="SetOfFloat", __module__=mod_name))
            client_mod_name = "ibapi.client"
            _client_mock = MagicMock(name=client_mod_name, __version__="0.0.0")
            _client_mock.__file__ = f'{client_mod_name.replace(".", "/")}.py'
            _client_mock.__spec__ = MagicMock(name=client_mod_name)
            setattr(_client_mock, "TickerId", MagicMock(name="TickerId", __module__=client_mod_name))
            setattr(_client_mock, "TickType", MagicMock(name="TickType", __module__=client_mod_name))
            setattr(_client_mock, "OrderId", MagicMock(name="OrderId", __module__=client_mod_name))
            setattr(_client_mock, "SetOfString", MagicMock(name="SetOfString", __module__=client_mod_name))
            setattr(_client_mock, "SetOfFloat", MagicMock(name="SetOfFloat", __module__=client_mod_name))
            setattr(_client_mock, "EClient", type("EClient", (object,), {"__module__": client_mod_name}))
            setattr(mock_obj, "client", _client_mock)
            sys.modules[client_mod_name] = _client_mock
            wrapper_mod_name = "ibapi.wrapper"
            _wrapper_mock = MagicMock(name=wrapper_mod_name, __version__="0.0.0")
            _wrapper_mock.__file__ = f'{wrapper_mod_name.replace(".", "/")}.py'
            _wrapper_mock.__spec__ = MagicMock(name=wrapper_mod_name)
            setattr(_wrapper_mock, "EWrapper", type("EWrapper", (object,), {"__module__": wrapper_mod_name}))
            common_ibapi_classes = ["ebar", "ComissãoRelatório", "Contract", "ContractDetails", "DeltaNeutralContract", "Execution", "ExecutionFilter", "Order", "OrderComboLeg", "OrderState", "SoftDollarTier", "TagValue", "HistogramData", "NewsProvider", "PriceIncrement", "RealTimeBar", "ScannerSubscription", "TickAttrib", "TickAttribBidAsk", "TickAttribLast", "TickAttribMana", "TickAttribRtShortable", "FamilyCode", "MarketDataType", "SmartComponent", "FaDataType", "MarketDepthData", "HistoricalTick", "HistoricalTickBidAsk", "HistoricalTickLast", "TickData", "HistoricalSchedule", "PnL", "PnLSingle", "AccountValue", "NewsArticle", "HistoricalNews", "NewsTick", "NewsBulletin"]
            if "EClient" in common_ibapi_classes: common_ibapi_classes.remove("EClient")
            for class_name in common_ibapi_classes:
                if class_name == "EWrapper": continue
                setattr(_wrapper_mock, class_name, MagicMock(name=class_name, __module__=wrapper_mod_name))
            setattr(mock_obj, "wrapper", _wrapper_mock)
            sys.modules[wrapper_mod_name] = _wrapper_mock
            common_mod_name = "ibapi.common"
            _common_mock = MagicMock(name=common_mod_name, __version__="0.0.0")
            _common_mock.__file__ = f'{common_mod_name.replace(".", "/")}.py'
            _common_mock.__spec__ = MagicMock(name=common_mod_name)
            setattr(_common_mock, "TickerId", MagicMock(name="TickerId", __module__=common_mod_name))
            setattr(_common_mock, "OrderId", MagicMock(name="OrderId", __module__=common_mod_name))
            setattr(_common_mock, "SetOfString", MagicMock(name="SetOfString", __module__=common_mod_name))
            setattr(_common_mock, "SetOfFloat", MagicMock(name="SetOfFloat", __module__=common_mod_name))
            common_ibapi_common_types = ["BarData", "RealTimeBar", "TickAttrib", "TickAttribBidAsk", "TickAttribLast", "HistoricalTick", "HistoricalTickBidAsk", "HistoricalTickLast", "TagValue", "NewsTick", "PriceIncrement", "SmartComponent", "HistogramData", "NewsProvider", "Execution", "CommissionReport", "OrderState"]
            for type_name in common_ibapi_common_types:
                 if not hasattr(_common_mock, type_name):
                    setattr(_common_mock, type_name, MagicMock(name=type_name, __module__=common_mod_name))
            setattr(mock_obj, "common", _common_mock)
            sys.modules[common_mod_name] = _common_mock
            ticktype_mod_name = "ibapi.ticktype"
            _ticktype_mock = MagicMock(name=ticktype_mod_name, __version__="0.0.0")
            _ticktype_mock.__file__ = f'{ticktype_mod_name.replace(".", "/")}.py'
            _ticktype_mock.__spec__ = MagicMock(name=ticktype_mod_name)
            setattr(_ticktype_mock, "TickType", MagicMock(name="TickType", __module__=ticktype_mod_name))
            setattr(mock_obj, "ticktype", _ticktype_mock)
            sys.modules[ticktype_mod_name] = _ticktype_mock
            contract_mod_name = "ibapi.contract"
            _contract_mock = MagicMock(name=contract_mod_name, __version__="0.0.0")
            _contract_mock.__file__ = f'{contract_mod_name.replace(".", "/")}.py'
            _contract_mock.__spec__ = MagicMock(name=contract_mod_name)
            setattr(_contract_mock, "SetOfString", MagicMock(name="SetOfString", __module__=contract_mod_name))
            setattr(_contract_mock, "SetOfFloat", MagicMock(name="SetOfFloat", __module__=contract_mod_name))
            setattr(mock_obj, "contract", _contract_mock)
            sys.modules[contract_mod_name] = _contract_mock
        
        elif mod_name == "lumiwealth_tradier":
            mock_obj.__path__ = [mod_name.replace('.', '/')] # Mark as package
            base_mod_name = "lumiwealth_tradier.base"
            _base_mock = MagicMock(name=base_mod_name, __version__="0.0.0")
            _base_mock.__file__ = f'{base_mod_name.replace(".", "/")}.py'
            _base_mock.__spec__ = MagicMock(name=base_mod_name)
            setattr(mock_obj, "base", _base_mock)
            sys.modules[base_mod_name] = _base_mock
        
        elif mod_name == "schwab_py":
            sys.modules['schwab'] = mock_obj 
            mock_obj.__path__ = [mod_name.replace('.', '/')] 
            mock_obj.__file__ = f'{mod_name.replace(".", "/")}/__init__.py'
            auth_mod_name = "schwab.auth"
            _auth_mock = MagicMock(name=auth_mod_name, __version__="0.0.0")
            _auth_mock.__file__ = f'{auth_mod_name.replace(".", "/")}.py'
            _auth_mock.__spec__ = MagicMock(name=auth_mod_name)
            setattr(mock_obj, "auth", _auth_mock)
            sys.modules[auth_mod_name] = _auth_mock
            client_mod_name_schwab = "schwab.client"
            _client_mock_schwab = MagicMock(name=client_mod_name_schwab, __version__="0.0.0")
            _client_mock_schwab.__file__ = f'{client_mod_name_schwab.replace(".", "/")}.py'
            _client_mock_schwab.__spec__ = MagicMock(name=client_mod_name_schwab)
            setattr(mock_obj, "client", _client_mock_schwab)
            sys.modules[client_mod_name_schwab] = _client_mock_schwab
            streaming_mod_name_schwab = "schwab.streaming"
            _streaming_mock_schwab = MagicMock(name=streaming_mod_name_schwab, __version__="0.0.0")
            _streaming_mock_schwab.__file__ = f'{streaming_mod_name_schwab.replace(".", "/")}.py'
            _streaming_mock_schwab.__spec__ = MagicMock(name=streaming_mod_name_schwab)
            setattr(mock_obj, "streaming", _streaming_mock_schwab) 
            sys.modules[streaming_mod_name_schwab] = _streaming_mock_schwab
        
        elif mod_name == "polygon":
            mock_obj.__path__ = [mod_name.replace('.', '/')] # Mark as package
            exceptions_mod_name = "polygon.exceptions"
            _exceptions_mock = MagicMock(name=exceptions_mod_name, __version__="0.0.0")
            _exceptions_mock.__file__ = f'{exceptions_mod_name.replace(".", "/")}.py'
            _exceptions_mock.__spec__ = MagicMock(name=exceptions_mod_name)
            setattr(mock_obj, "exceptions", _exceptions_mock)
            sys.modules[exceptions_mod_name] = _exceptions_mock

# Custom/detailed mocking for alpaca and its submodules
alpaca_main_pkg_name = "alpaca"
alpaca_mock = sys.modules.get(alpaca_main_pkg_name)
if not isinstance(alpaca_mock, MagicMock) or not hasattr(alpaca_mock, '__path__'):
    alpaca_mock = MagicMock(name=alpaca_main_pkg_name, __version__='0.0.0')
    alpaca_mock.__path__ = [alpaca_main_pkg_name.replace('.', '/')]
    alpaca_mock.__file__ = f'{alpaca_main_pkg_name.replace(".", "/")}/__init__.py'
    alpaca_mock.__spec__ = MagicMock(name=alpaca_main_pkg_name)
    sys.modules[alpaca_main_pkg_name] = alpaca_mock

data_pkg_name = "alpaca.data"
data_mock = getattr(alpaca_mock, 'data', None)
if not isinstance(data_mock, MagicMock) or not hasattr(data_mock, '__path__'):
    data_mock = MagicMock(name=data_pkg_name, __version__='0.0.0')
    data_mock.__path__ = [data_pkg_name.replace('.', '/')]
    data_mock.__file__ = f'{data_pkg_name.replace(".", "/")}/__init__.py'
    data_mock.__spec__ = MagicMock(name=data_pkg_name)
    setattr(alpaca_mock, 'data', data_mock)
    sys.modules[data_pkg_name] = data_mock

historical_pkg_name = "alpaca.data.historical"
historical_mock = getattr(data_mock, 'historical', None)
if not isinstance(historical_mock, MagicMock) or not hasattr(historical_mock, '__path__'):
    historical_mock = MagicMock(name=historical_pkg_name, __version__='0.0.0')
    historical_mock.__path__ = [historical_pkg_name.replace('.', '/')]
    historical_mock.__file__ = f'{historical_pkg_name.replace(".", "/")}/__init__.py'
    historical_mock.__spec__ = MagicMock(name=historical_pkg_name)
    setattr(data_mock, 'historical', historical_mock)
    sys.modules[historical_pkg_name] = historical_mock

for _sym in ("OptionHistoricalDataClient", "CryptoHistoricalDataClient", "StockHistoricalDataClient"):
    if not hasattr(historical_mock, _sym):
        mock_class = MagicMock(name=_sym, __module__=historical_pkg_name)
        setattr(historical_mock, _sym, mock_class)

requests_mod_name = "alpaca.data.requests"
requests_mock = getattr(data_mock, 'requests', None)
if not isinstance(requests_mock, MagicMock):
    requests_mock = MagicMock(name=requests_mod_name, __version__='0.0.0')
    requests_mock.__file__ = f'{requests_mod_name.replace(".", "/")}.py'
    requests_mock.__spec__ = MagicMock(name=requests_mod_name)
    setattr(data_mock, 'requests', requests_mock)
    sys.modules[requests_mod_name] = requests_mock

trading_mod_name = "alpaca.trading"
trading_mock = getattr(alpaca_mock, 'trading', None)
if not isinstance(trading_mock, MagicMock):
    trading_mock = MagicMock(name=trading_mod_name, __version__='0.0.0')
    trading_mock.__file__ = f'{trading_mod_name.replace(".", "/")}.py'
    trading_mock.__spec__ = MagicMock(name=trading_mod_name)
    setattr(alpaca_mock, 'trading', trading_mock)
    sys.modules[trading_mod_name] = trading_mock

# ---------------------------------------------------------------------------


_SANITIZED_DOCSTRINGS = {
    "lumibot.strategies.strategy.Strategy.get_portfolio_value": """Query the broker for the latest portfolio value (cash plus net equity).

Notes
-----
This call requests fresh balances from the broker and is slower than
reading the cached ``self.portfolio_value`` property. Use the property
when you only need the last observed value inside a tight loop.

Returns
-------
float
    Liquidation value of the account (cash plus all open positions). For
    crypto brokers the figure is denominated in the configured quote
    asset (for example ``USDT``).""",
    "lumibot.strategies.strategy.Strategy.get_chains": """Return the option-chain information for ``asset``.

The broker returns the option chain for every exchange that trades the
asset. Each exchange entry includes the contract multiplier and nested
strike data so strategies can validate expirations and strikes before
placing orders.

Parameters
----------
:param asset: Instrument whose option chain is being fetched.
:type asset: lumibot.entities.Asset

Returns
-------
:returns: Mapping containing ``Multiplier`` (string contract multiplier),
    ``Exchange`` (source exchange identifier), and ``Chains`` (nested
    dictionaries keyed first by option side—``CALL``/``PUT``—and then
    by expiration string). Each expiration maps to a list of strikes.
:rtype: dict

Examples
--------
* Option chain lookup

  .. code-block:: python

     chains = self.get_chains("SPY")
     july_calls = chains["Chains"]["CALL"]["2023-07-31"]
     print(f"First July strike: {july_calls[0]}")""",
    "lumibot.strategies.strategy.Strategy.get_chain": """Return the portion of ``chains`` that corresponds to a single exchange.

Parameters
----------
:param chains: Payload previously produced by :meth:`get_chains`.
:type chains: dict
:param exchange: Exchange identifier (for example ``"SMART"`` or ``"CBOE"``).
:type exchange: str

Returns
-------
:returns: Mapping with the same keys as ``chains`` but narrowed to the requested
    exchange.
:rtype: dict

Examples
--------
* Filter to SMART exchange

  .. code-block:: python

     chains = self.get_chains("SPY")
     smart_only = self.get_chain(chains, "SMART")
     print(smart_only["Exchange"])""",
    "lumibot.strategies.strategy.Strategy.create_order": """Create a new order for this strategy.

Notes
-----
- Crypto venues require both a base asset and a quote asset. Supply the
  ``quote`` parameter when trading pairs such as BTC/USDT.
- Supported crypto order types are ``market``, ``limit``, and ``stop_limit``;
  compound order classes (``oco``, ``bracket``) are generally unavailable and
  orders behave as GTC.

Parameters
----------
:param asset: Asset that will be traded. Stocks may be provided as strings;
    other asset classes must use :class:`lumibot.entities.Asset`.
:type asset: str or lumibot.entities.Asset
:param quantity: Number of shares or units to trade. Accepts integers, numeric
    strings, or :class:`decimal.Decimal` values (all normalised to ``Decimal``).
:type quantity: int or str or Decimal
:param side: Whether the order is ``"buy"`` or ``"sell"``.
:type side: str
:param order_type: Concrete order flavour (``'market'``, ``'limit'``,
    ``'stop'``, ``'stop_limit'``, ``'trailing_stop'``). If omitted the broker
    integration infers a sensible default from the supplied prices.
:type order_type: lumibot.entities.Order.OrderType, optional
:param order_class: ``'simple'``, ``'bracket'``, ``'oco'``, ``'oto'``, or
    ``'multileg'``.
:type order_class: lumibot.entities.Order.OrderClass, optional
:param limit_price: Limit price for entry orders.
:type limit_price: float, optional
:param stop_price: Trigger price for stop orders.
:type stop_price: float, optional
:param stop_limit_price: Stop loss with a limit price to control the fill.
:type stop_limit_price: float, optional
:param secondary_limit_price: Profit-taking leg for advanced order classes such
    as brackets or OTO.
:type secondary_limit_price: float, optional
:param secondary_stop_price: Protective stop leg for advanced order classes.
:type secondary_stop_price: float, optional
:param secondary_stop_limit_price: Stop-limit trigger used by child legs in
    advanced orders.
:type secondary_stop_limit_price: float, optional
:param trail_price: Trailing-stop offset expressed in price units.
:type trail_price: float, optional
:param trail_percent: Trailing-stop offset expressed as a percentage.
:type trail_percent: float, optional
:param secondary_trail_price: Trailing-stop offset for child orders, in price
    units.
:type secondary_trail_price: float, optional
:param secondary_trail_percent: Trailing-stop offset for child orders, as a
    percentage.
:type secondary_trail_percent: float, optional
:param time_in_force: Time the order remains active (``'day'``, ``'gtc'``, ``'gtd'``).
:type time_in_force: str, optional
:param good_till_date: Timestamp used when ``time_in_force`` is ``'gtd'``.
:type good_till_date: datetime.datetime, optional
:param take_profit_price: Deprecated alias for ``secondary_limit_price``.
:type take_profit_price: float, optional
:param stop_loss_price: Deprecated alias for ``secondary_stop_price``.
:type stop_loss_price: float, optional
:param stop_loss_limit_price: Deprecated alias for ``secondary_stop_limit_price``.
:type stop_loss_limit_price: float, optional
:param position_filled: Used internally to track partial fills.
:type position_filled: float, optional
:param exchange: Exchange routing hint for brokers that support it (defaults to
    ``'SMART'``).
:type exchange: str, optional
:param quote: Quote asset to pair with the base asset (required for crypto trades).
:type quote: lumibot.entities.Asset, optional
:param pair: Explicit trading pair symbol for venues that expect it.
:type pair: str, optional
:param custom_params: Broker-specific parameters forwarded untouched (for example
    ``{"leverage": 3}`` for Kraken margin trades).
:type custom_params: dict, optional
:param type: Deprecated synonym for ``order_type`` maintained for backward
    compatibility.
:type type: lumibot.entities.Order.OrderType or None, optional

Returns
-------
:returns: Order object ready to be submitted for trading.
:rtype: lumibot.entities.Order

Examples
--------
* Market buy order

  .. code-block:: python

     order = self.create_order("SPY", 100, "buy")
     self.submit_order(order)

* Limit buy order

  .. code-block:: python

     limit_order = self.create_order("SPY", 1, "buy", limit_price=100)
     self.submit_order(limit_order)

* Sell 100 shares

  .. code-block:: python

     order = self.create_order("TLT", 100, "sell")
     self.submit_order(order)

* Stop loss order

  .. code-block:: python

     order = self.create_order("SPY", 100, "buy", stop_price=100.00)
     self.submit_order(order)

* Stop limit order

  .. code-block:: python

     order = self.create_order("SPY", 100, "buy", stop_price=100.00, stop_limit_price=99.95)
     self.submit_order(order)

* Market sell order

  .. code-block:: python

     order = self.create_order("SPY", 100, "sell")
     self.submit_order(order)

* Limit sell order

  .. code-block:: python

     order = self.create_order("SPY", 100, "sell", limit_price=100.00)
     self.submit_order(order)

* Order with trailing stop

  .. code-block:: python

     order = self.create_order("SPY", 100, "buy", trail_price=1.00)
     self.submit_order(order)

* OCO order

  .. code-block:: python

     order = self.create_order(
         "SPY",
         100,
         "sell",
         limit_price=limit,              # exit profit point
         stop_price=stop_loss,           # exit loss point
         stop_limit_price=stop_loss_limit,  # optional modifier
         order_class=Order.OrderClass.OCO,
     )

* Bracket order

  .. code-block:: python

     order = self.create_order(
         "SPY",
         100,
         "buy",
         limit_price=limit,                 # entry trigger
         secondary_limit_price=sec_limit,   # profit target
         secondary_stop_price=stop_loss,    # protective stop
         secondary_stop_limit_price=stop_loss_limit,  # optional modifier
         order_class=Order.OrderClass.BRACKET,
     )

* Bracket order with trailing stop

  .. code-block:: python

     order = self.create_order(
         "SPY",
         100,
         "buy",
         limit_price=limit,
         secondary_limit_price=sec_limit,
         secondary_stop_price=stop_loss,
         secondary_trail_percent=trail_percent,
         order_class=Order.OrderClass.BRACKET,
     )

* OTO order

  .. code-block:: python

     order = self.create_order(
         "SPY",
         100,
         "buy",
         limit_price=limit,
         secondary_stop_price=stop_loss,
         order_class=Order.OrderClass.OTO,
     )

* Futures order

  .. code-block:: python

     from lumibot.entities import Asset
     asset = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration="2019-01-01")
     order = self.create_order(asset, 100, "buy", limit_price=100.00)
     self.submit_order(order)

* Futures order with trailing stop

  .. code-block:: python

     from lumibot.entities import Asset
     asset = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration="2019-01-01")
     order = self.create_order(
         asset,
         100,
         "buy",
         limit_price=limit,
         secondary_stop_price=stop_loss,
         secondary_trail_percent=trail_percent,
         order_class=Order.OrderClass.OTO,
     )
     self.submit_order(order)

* Option order

  .. code-block:: python

     from lumibot.entities import Asset
     asset = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration="2019-01-01", strike=100.00)
     order = self.create_order(asset, 100, "buy", limit_price=100.00)
     self.submit_order(order)

* Option order with trailing stop (bracket)

  .. code-block:: python

     from lumibot.entities import Asset
     asset = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration="2019-01-01", strike=100.00)
     order = self.create_order(
         asset,
         100,
         "buy",
         limit_price=limit,
         secondary_stop_price=stop_loss,
         secondary_trail_percent=trail_percent,
         order_class=Order.OrderClass.BRACKET,
     )
     self.submit_order(order)

* Option order with trailing stop (OTO)

  .. code-block:: python

     from lumibot.entities import Asset
     asset = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration="2019-01-01", strike=100.00)
     order = self.create_order(
         asset,
         100,
         "buy",
         limit_price=limit,
         secondary_stop_price=stop_loss,
         secondary_trail_percent=trail_percent,
         order_class=Order.OrderClass.OTO,
     )
     self.submit_order(order)

* FOREX order

  .. code-block:: python

     from lumibot.entities import Asset
     asset = Asset(symbol="CHF", currency="EUR", asset_type=Asset.AssetType.FOREX)
     order = self.create_order(asset, 100, "buy", limit_price=100.00)
     self.submit_order(order)

* Crypto market order

  .. code-block:: python

     from lumibot.entities import Asset
     base = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
     quote = Asset("USD", asset_type=Asset.AssetType.CRYPTO)
     order = self.create_order(base, 0.05, "buy", quote=quote)
     self.submit_order(order)

* Crypto limit order with quote asset

  .. code-block:: python

     from lumibot.entities import Asset
     base = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
     quote = Asset("USD", asset_type=Asset.AssetType.CRYPTO)
     order = self.create_order(base, 0.05, "buy", limit_price=41000, quote=quote)
     self.submit_order(order)""",
}

def _normalize_strategy_docstrings(app, what, name, obj, options, lines):
    override = _SANITIZED_DOCSTRINGS.get(name)
    if override:
        lines[:] = override.splitlines()

# ============================================================================
# FAQPage structured data
# ----------------------------------------------------------------------------
# Any page with a "Frequently asked questions" section gets FAQPage JSON-LD
# built from that section, so search engines and AI crawlers can lift exact
# question and answer pairs. Two authoring styles are read:
#   * one subsection per question (the question is the subsection title), and
#   * a bold-only paragraph per question followed by its answer paragraphs
#     (the style the generated CCXT exchange pages use).
# The hand-maintained FAQ page keeps its own schema in _templates/layout.html.
# ============================================================================
_FAQ_TITLES = ("frequently asked questions", "faq")
_FAQ_SKIP_NODES = (nodes.literal_block, nodes.comment, nodes.raw, nodes.image, nodes.target)


def _plain_text(node):
    return re.sub(r"\s+", " ", node.astext()).strip()


def _answer_text(children):
    parts = [
        _plain_text(child)
        for child in children
        if not isinstance(child, (nodes.title, nodes.section, *_FAQ_SKIP_NODES))
    ]
    return " ".join(part for part in parts if part)


def _is_bold_question(node):
    if not isinstance(node, nodes.paragraph):
        return False
    meaningful = [c for c in node.children if not (isinstance(c, nodes.Text) and not c.strip())]
    return len(meaningful) == 1 and isinstance(meaningful[0], nodes.strong)


def _ancestors(node):
    node = node.parent
    while node is not None:
        yield node
        node = node.parent


def extract_faq_pairs(doctree):
    """Return [(question, answer)] from the page's FAQ section, in page order."""
    pairs = []
    if doctree is None:
        return pairs
    for section in doctree.findall(nodes.section):
        title = section.next_node(nodes.title)
        if title is None or title.parent is not section:
            continue
        if any(
            isinstance(a, nodes.section) and a.next_node(nodes.title) is not None
            and _plain_text(a.next_node(nodes.title)).lower().startswith(_FAQ_TITLES)
            for a in _ancestors(section)
        ):
            continue
        if not _plain_text(title).lower().startswith(_FAQ_TITLES):
            continue
        question, answer_nodes = None, []
        for child in section.children:
            if isinstance(child, nodes.section):
                # A question subsection, or a topic group holding question subsections
                # (the hand-written faq.rst groups its questions under topic headings).
                inner = list(child.findall(nodes.section, include_self=False))
                candidates = [child, *inner] if inner else [child]
                for sub in candidates:
                    sub_title = sub.next_node(nodes.title)
                    if sub_title is None or sub_title.parent is not sub:
                        continue
                    name, answer = _plain_text(sub_title), _answer_text(sub.children)
                    if answer and (not inner or name.endswith("?")):
                        pairs.append((name, answer))
            elif _is_bold_question(child):
                if question and _answer_text(answer_nodes):
                    pairs.append((question, _answer_text(answer_nodes)))
                question, answer_nodes = _plain_text(child), []
            elif question is not None:
                answer_nodes.append(child)
        if question and _answer_text(answer_nodes):
            pairs.append((question, _answer_text(answer_nodes)))
    return pairs


def _add_faq_schema(app, pagename, templatename, context, doctree):
    pairs = extract_faq_pairs(doctree)
    if not pairs:
        return
    import json

    schema = {
        "@context": "https://schema.org",
        "@type": "FAQPage",
        "url": _canonical_url(app, pagename),
        "mainEntity": [
            {"@type": "Question", "name": q, "acceptedAnswer": {"@type": "Answer", "text": a}}
            for q, a in pairs
        ],
    }
    # "</" would end the <script> element early; JSON allows the escaped form.
    context["faq_jsonld"] = json.dumps(schema, ensure_ascii=False, indent=1).replace("</", "<\\/")


# ============================================================================
# Broker and exchange A to Z index
# ----------------------------------------------------------------------------
# ``.. lumibot-broker-index::`` renders one filterable table of every broker
# page: the hand-written broker guides listed below plus every generated CCXT
# exchange page, read from docsrc/_data/ccxt_exchange_facts.json. New exchange
# pages appear automatically when the generator adds them.
# ============================================================================
HAND_WRITTEN_BROKERS = [
    # (name, type, markets, docname)
    ("Alpaca", "Stocks and options broker", "Stocks, ETFs, options, crypto", "brokers.alpaca"),
    ("Bitunix", "Crypto exchange", "USDT perpetual futures", "brokers.bitunix"),
    ("Crypto exchanges: how setup works (100+ exchanges)", "Crypto exchange guide", "Spot, margin, swaps or futures, by exchange", "brokers.ccxt"),
    ("Charles Schwab", "Stocks and options broker", "Stocks, ETFs, single-leg options", "brokers.schwab"),
    ("Interactive Brokers (Client Portal REST)", "Stocks, options and futures broker", "Stocks, options, futures and more, by account", "brokers.interactive_brokers"),
    ("Interactive Brokers (legacy TWS)", "Stocks, options and futures broker", "Markets your TWS account can trade", "brokers.interactive_brokers_legacy"),
    ("Kalshi", "Prediction market", "Prediction contracts", "brokers.kalshi"),
    ("MetaMask Agent Wallet (beta)", "Wallet broker", "Exact-input swaps and Hyperliquid perpetuals", "brokers.metamask"),
    ("Polymarket", "Prediction market", "Prediction contracts", "brokers.polymarket"),
    ("TopstepX (ProjectX)", "Futures broker", "CME futures", "brokers.projectx"),
    ("Tradier", "Stocks and options broker", "Stocks, ETFs, options", "brokers.tradier"),
    ("Tradovate", "Futures broker", "CME futures", "brokers.tradovate"),
    ("Webull (development)", "Broker OpenAPI", "PaperTrade equity and crypto qualification", "brokers.webull"),
]

_CCXT_MARKET_LABELS = [
    ("spot", "spot"), ("margin", "margin"), ("swap", "perpetual swaps"),
    ("future", "futures"), ("option", "options"),
]


def _ccxt_index_rows(srcdir):
    import json

    facts_path = Path(srcdir) / "_data" / "ccxt_exchange_facts.json"
    facts = {fx["id"]: fx for fx in json.loads(facts_path.read_text(encoding="utf-8"))["exchanges"]}
    notes_path = Path(srcdir) / "_data" / "ccxt_exchange_notes.json"
    retired = json.loads(notes_path.read_text(encoding="utf-8")).get("retired", {})
    rows = []
    for page in sorted(Path(srcdir).glob("brokers.ccxt.*.rst")):
        exchange_id = page.stem.split(".", 2)[2]
        fact = retired.get(exchange_id) or facts.get(exchange_id)
        if fact is None:
            raise ValueError(f"{page.name} has no entry in {facts_path.name}")
        if exchange_id in retired:
            markets = retired[exchange_id]["reason"]
        else:
            markets = ", ".join(label for key, label in _CCXT_MARKET_LABELS if fact["markets"].get(key))
        kind = CCXT_DEX if fact.get("dex") else CCXT_CENTRALIZED
        name = fact["name"]
        if name.lower() in {row[0].lower() for row in HAND_WRITTEN_BROKERS}:
            name = f"{name} (crypto)"  # e.g. Alpaca also has a direct broker guide
        rows.append((name, kind, markets or "See guide", page.stem))
    return rows


CCXT_DEX = "Crypto exchange (DEX, wallet login)"
CCXT_CENTRALIZED = "Crypto exchange"


def broker_index_rows(srcdir, only=None):
    """All broker rows A to Z. ``only`` limits the list: "ccxt-centralized" or "ccxt-dex"."""
    if only == "ccxt-centralized":
        rows = [r for r in _ccxt_index_rows(srcdir) if r[1] == CCXT_CENTRALIZED]
    elif only == "ccxt-dex":
        rows = [r for r in _ccxt_index_rows(srcdir) if r[1] == CCXT_DEX]
    elif only is None:
        rows = HAND_WRITTEN_BROKERS + _ccxt_index_rows(srcdir)
    else:
        raise ValueError(f"unknown lumibot-broker-index :only: value {only!r}")
    return sorted(rows, key=lambda row: row[0].lower())


from docutils.parsers.rst import Directive  # noqa: E402
from docutils.statemachine import StringList  # noqa: E402

_BROKER_FILTER_SCRIPT = """   <script>
   (function () {
     var input = document.getElementById("broker-index-filter");
     var table = document.querySelector("table.broker-index");
     if (!input || !table) { return; }
     input.addEventListener("input", function () {
       var term = input.value.trim().toLowerCase();
       table.querySelectorAll("tbody tr").forEach(function (row) {
         row.style.display = row.textContent.toLowerCase().indexOf(term) === -1 ? "none" : "";
       });
     });
   })();
   </script>"""


class BrokerIndexDirective(Directive):
    has_content = False
    option_spec = {"only": str}

    def run(self):
        env = self.state.document.settings.env
        only = self.options.get("only")
        rows = broker_index_rows(env.srcdir, only)
        env.note_dependency(str(Path(env.srcdir) / "_data" / "ccxt_exchange_facts.json"))
        env.note_dependency(str(Path(env.srcdir) / "_data" / "ccxt_exchange_notes.json"))
        caption = {
            None: f"All {len(rows)} LumiBot broker and exchange guides, A to Z",
            "ccxt-centralized": f"{len(rows)} centralized crypto exchanges, A to Z",
            "ccxt-dex": f"{len(rows)} decentralized exchanges (DEX), A to Z",
        }[only]
        lines = []
        if only is None:
            lines += [
                ".. raw:: html",
                "",
                '   <p class="broker-index-filter"><label for="broker-index-filter">Filter brokers and exchanges</label>',
                '   <input id="broker-index-filter" type="search" autocomplete="off"'
                ' placeholder="Type a name or market, for example futures or Binance"></p>',
                "",
            ]
        lines += [
            f".. list-table:: {caption}",
            "   :header-rows: 1",
            "   :widths: 34 26 40",
            "   :class: broker-index",
            "",
            "   * - Broker or exchange",
            "     - Type",
            "     - Markets",
        ]
        for name, kind, markets, docname in rows:
            lines += [f"   * - :doc:`{name} <{docname}>`", f"     - {kind}", f"     - {markets}"]
        if only is None:
            lines += ["", ".. raw:: html", "", *_BROKER_FILTER_SCRIPT.splitlines()]
        container = nodes.container()
        self.state.nested_parse(StringList(lines, source="lumibot-broker-index"), self.content_offset, container)
        return container.children


def exchange_menu_entries(srcdir):
    """(menu label, docname) for every per-exchange page, sorted by label.

    Rob, 2026-10-23: the sidebar lists each exchange by its plain name
    ("Binance", "KuCoin") directly under "Crypto exchanges", not nested under a
    CCXT page, and no menu label says "CCXT". URLs stay brokers.ccxt.<id>.html.
    """
    labels = {}
    # Exchange ids that are also a native LumiBot broker with its own page (for example
    # Alpaca) are left out of this menu, so the Crypto group lists that broker once (its
    # native page). The exchange page and its URL stay published and in the A to Z list.
    native_duplicates = {"brokers.ccxt.alpaca"}
    for name, _kind, _markets, docname in _ccxt_index_rows(srcdir):
        if docname in native_duplicates:
            continue
        labels[docname] = name.replace(" (crypto)", "")
    for page in Path(srcdir).glob("brokers.ccxt.*.rst"):
        if page.stem not in native_duplicates:
            labels.setdefault(page.stem, page.stem.split(".", 2)[2])
    return sorted(((label, doc) for doc, label in labels.items()), key=lambda e: e[0].lower())


class ExchangeToctreeDirective(Directive):
    """``.. lumibot-exchange-toctree::`` emits a hidden toctree of every exchange page."""

    has_content = False

    def run(self):
        env = self.state.document.settings.env
        env.note_dependency(str(Path(env.srcdir) / "_data" / "ccxt_exchange_facts.json"))
        env.note_dependency(str(Path(env.srcdir) / "_data" / "ccxt_exchange_notes.json"))
        lines = [".. toctree::", "   :maxdepth: 1", "   :hidden:", ""]
        lines += [f"   {label} <{doc}>" for label, doc in exchange_menu_entries(env.srcdir)]
        container = nodes.container()
        self.state.nested_parse(StringList(lines, source="lumibot-exchange-toctree"), self.content_offset, container)
        return container.children


def setup(app):
    app.add_directive("lumibot-broker-index", BrokerIndexDirective)
    app.add_directive("lumibot-exchange-toctree", ExchangeToctreeDirective)
    app.connect('html-page-context', _prepare_page_metadata, priority=400)
    app.connect('html-page-context', _add_faq_schema, priority=450)
    app.connect('build-finished', _generate_sitemap)
    app.connect('autodoc-process-docstring', _normalize_strategy_docstrings)
