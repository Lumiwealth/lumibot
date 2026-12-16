"""Tests for the "Run this bot in BotSpot" button A/B on LumiBot AI example pages.

PostHog flag ``lumibot_docs_run_in_botspot_v1`` has two variants:

* ``control``: the page is unchanged. The hidden placeholder stays hidden.
* ``button``: docsrc/_html/posthog.js fills the placeholder with a button that
  opens that example's own BotSpot Marketplace listing, where the reader can
  copy the bot into their account and run it.

Only pages that carry a placeholder can enter the experiment, so the flag (and
its ``$feature_flag_called`` exposure event) is read only on those pages.

The real docs script runs in a Node VM against a tiny fake DOM and a fake
PostHog client, like tests/docs/test_seo_and_destination_ab.py. No browser,
network or production events are used.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DOCSRC = ROOT / "docsrc"
POSTHOG_JS = DOCSRC / "_html" / "posthog.js"
CUSTOM_CSS = DOCSRC / "_html" / "custom.css"

RUN_FLAG = "lumibot_docs_run_in_botspot_v1"
CHALLENGE_FLAG = "lumibot_docs_challenge_ab_v1"
DESTINATION_FLAG = "lumibot_docs_destination_ab_v1"
LISTING_URL = "https://botspot.trade/marketplace/strategy/b00c5f9c-beea-46fe-bdba-fc65c1315d5f"
BUTTON_QUERY = (
    "utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_examples"
    "&utm_content=run_in_botspot_button&utm_exp_flag=lumibot_docs_run_in_botspot_v1&utm_exp_arm=button"
)
BUTTON_TEXT = "Run this bot in BotSpot"
BUTTON_NOTE = "Copy it to your free BotSpot account and run it on paper or live. No setup."
DIRECTORY_BUTTON_NOTE = "Open BotSpot Marketplace with a free account to run AI trading bots on paper or live. No setup."
SALES_URL = (
    "https://botspot.trade/sales?showLogin=1&utm_source=documentation&utm_medium=docs"
    "&utm_campaign=lumibot_ai_examples&utm_content=example"
)

# Each matched AI example page and its verified live copyable Marketplace listing
# (active, public, approved, allowClone=true, HTTP 200). Listings withdrawn by the
# September 23 tear-sheet audit (test_public_docs_community_links.py) are never linked.
EXPECTED_LISTINGS = {
    "agents_example_bill_ackman_portfolio_ai_trading_bot.rst": "54a497fe-1a96-4604-871e-29d2eb8b8e61",
    "agents_example_diamonds_in_the_rough.rst": "8963c154-7c6e-40d3-b2d6-eebef0bd05a8",
    "agents_example_fast_decision_crypto_futures_bot.rst": "6f6a3bdb-2ad4-4108-a51e-0b67d8219ea7",
    "agents_example_fast_decision_topstepx_futures_bot.rst": "bcd22107-2916-4184-84a6-735bf1738c29",
    "agents_example_kalshi_prediction_bot.rst": "69db4565-7b71-460b-bc99-80849cd3df31",
    "agents_example_model_arena.rst": "e14e0f3c-bfd0-4de4-b227-6cd48078d9e9",
    "agents_example_nancy_pelosi_copy_trading_bot.rst": "d4dd6438-6d86-471b-8a96-7c41b3c42da9",
    "agents_example_nancy_pelosi_trading_bot.rst": "d40a88b7-ea51-4075-b3a0-a08ecc9c682f",
    "agents_example_put_credit_spread_ai_trading_bot.rst": "185f9234-170c-4365-9f08-a695492e78f1",
    "agents_example_ray_dalio_idea_meritocracy.rst": "6a51fe9f-aabe-4e60-95a1-886f45fdc49e",
    "agents_example_vwap_strategy_ai_trading_bot.rst": "c3479c78-35cb-4ae5-b173-436b88d13eda",
    "agents_example_weekly_investor_views_vidiq.rst": "f7687252-9672-4a0c-a8cb-650bab095be6",
}

# AI example pages without an active public single-strategy listing point cleanly
# to the live BotSpot Marketplace directory so #708442 fires on top pages like
# agents_example_insider_trading_bot.rst and agents_example_0dte_options_ai_trading_bot.rst.
EXPECTED_DIRECTORY_PAGES = {
    "agents_example_0dte_options_ai_trading_bot.rst",
    "agents_example_bull_vs_bear_ai_stock_trading_bot.rst",
    "agents_example_citadel_sector_pods.rst",
    "agents_example_fast_decision_hybrid_agent_gate_bot.rst",
    "agents_example_fast_decision_kalshi_prediction_market_bot.rst",
    "agents_example_fast_decision_news_catalyst_bot.rst",
    "agents_example_fast_decision_options_credit_spread_bot.rst",
    "agents_example_fast_decision_stock_momentum_bot.rst",
    "agents_example_fear_and_greed_index_trading_bot.rst",
    "agents_example_insider_trading_bot.rst",
    "agents_example_iron_condor_ai_trading_bot.rst",
    "agents_example_opening_range_breakout_ai_trading_bot.rst",
    "agents_example_tqqq_strategy_ai_trading_bot.rst",
    "agents_example_warren_buffett_ai_stock_picker.rst",
}

PLACEHOLDER_RE = re.compile(r'<div class="botspot-run-in-botspot"[^>]*>\s*</div>')
UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"


HARNESS = r'''
const fs = require('fs');
const vm = require('vm');
const source = fs.readFileSync(process.argv[1], 'utf8');
const scenario = JSON.parse(process.argv[2]);

class FakeText {
  constructor(text) { this.nodeType = 3; this.parentNode = null; this.data = String(text); }
  get textContent() { return this.data; }
}

class FakeElement {
  constructor(tagName) {
    this.nodeType = 1;
    this.tagName = String(tagName).toUpperCase();
    this.attributes = {};
    this.childNodes = [];
    this.parentNode = null;
  }
  get className() { return this.getAttribute('class') || ''; }
  set className(value) { this.setAttribute('class', value); }
  get href() { return this.getAttribute('href') || ''; }
  set href(value) { this.setAttribute('href', value); }
  get textContent() { return this.childNodes.map((node) => node.textContent).join(''); }
  set textContent(value) {
    this.childNodes.slice().forEach((node) => this.removeChild(node));
    this.appendChild(new FakeText(value));
  }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  getAttribute(name) {
    return Object.prototype.hasOwnProperty.call(this.attributes, name) ? this.attributes[name] : null;
  }
  hasAttribute(name) { return Object.prototype.hasOwnProperty.call(this.attributes, name); }
  removeAttribute(name) { delete this.attributes[name]; }
  appendChild(child) {
    if (child.parentNode) child.parentNode.removeChild(child);
    this.childNodes.push(child);
    child.parentNode = this;
    return child;
  }
  removeChild(child) {
    this.childNodes.splice(this.childNodes.indexOf(child), 1);
    child.parentNode = null;
    return child;
  }
  getBoundingClientRect() { return {top: 0, bottom: 0}; }
  querySelector(selector) { return elementsIn(this).find((el) => el.matches(selector)) || null; }
  querySelectorAll(selector) { return elementsIn(this).filter((el) => el.matches(selector)); }
  matches(selector) {
    const byClass = /^\.([\w-]+)$/.exec(selector);
    if (byClass) return this.className.split(/\s+/).includes(byClass[1]);
    const byHref = /^a\[href\*="([^"]+)"\]$/.exec(selector);
    if (byHref) return this.tagName === 'A' && this.href.includes(byHref[1]);
    const byTag = /^([a-z][a-z0-9]*)$/i.exec(selector);
    if (byTag) return this.tagName === byTag[1].toUpperCase();
    throw new Error('Unsupported selector in the fake DOM: ' + selector);
  }
}

function elementsIn(root) {
  const found = [];
  (function visit(node) {
    node.childNodes.forEach((child) => {
      if (child.nodeType === 1) { found.push(child); visit(child); }
    });
  })(root);
  return found;
}

const body = new FakeElement('body');
const clickListeners = [];
const document = {
  title: 'LumiBot AI example', referrer: '', body,
  head: {appendChild: (script) => script.onload()},
  createElement: (tagName) => new FakeElement(tagName),
  createTextNode: (text) => new FakeText(text),
  querySelector: (selector) => elementsIn(body).find((el) => el.matches(selector)) || null,
  querySelectorAll: (selector) => elementsIn(body).filter((el) => el.matches(selector)),
  addEventListener: (type, callback) => { if (type === 'click') clickListeners.push(callback); },
};

const article = document.createElement('article');
article.setAttribute('role', 'main');
body.appendChild(article);
const intro = document.createElement('p');
intro.textContent = 'Intro paragraph.';
article.appendChild(intro);
let placeholder = null;
if (scenario.placeholder) {
  placeholder = document.createElement('div');
  placeholder.className = 'botspot-run-in-botspot';
  placeholder.setAttribute('data-botspot-listing-url', scenario.listingUrl);
  placeholder.setAttribute('hidden', '');
  article.appendChild(placeholder);
}
// An authored sales link a run-in-botspot experiment link must never be confused with.
const sales = document.createElement('a');
sales.href = scenario.salesUrl;
sales.textContent = 'Sales';
article.appendChild(sales);
// A pre-existing link marked as a run-in-botspot link: no other experiment may rewrite it.
let marked = null;
if (scenario.markedLinkHref) {
  marked = document.createElement('a');
  marked.href = scenario.markedLinkHref;
  marked.setAttribute('data-run-in-botspot', '1');
  marked.textContent = 'Marked';
  article.appendChild(marked);
}

const events = [];
const flagCalls = [];
const flagListeners = [];
const posthog = {
  init: (_key, config) => config.loaded(posthog),
  register: () => {},
  capture: (name, properties) => events.push({name, properties}),
  onFeatureFlags: (callback) => flagListeners.push(callback),
  getFeatureFlag: (key, options) => {
    flagCalls.push({key, options: options === undefined ? null : options});
    return Object.prototype.hasOwnProperty.call(scenario.flags, key) ? scenario.flags[key] : undefined;
  },
};
const window = {location: new URL(scenario.url), posthog, innerHeight: 800};
vm.runInContext(source, vm.createContext({window, document, URL, URLSearchParams}));
for (let i = 0; i < scenario.flagCallbacks; i++) flagListeners.forEach((listener) => listener());

function click(element) {
  const link = new URL(element.href);
  link.textContent = element.textContent;
  link.closest = () => null;
  link.getAttribute = (name) => element.getAttribute(name);
  clickListeners.forEach((listener) => listener({target: {closest: () => link}}));
}
const buttons = placeholder ? placeholder.querySelectorAll('a') : [];
buttons.forEach(click);

console.log(JSON.stringify({
  flagCalls,
  placeholder: placeholder ? {
    hidden: placeholder.hasAttribute('hidden'),
    text: placeholder.textContent,
    arm: placeholder.getAttribute('data-experiment-arm'),
    children: placeholder.childNodes.length,
  } : null,
  buttons: buttons.map((el) => ({
    href: el.href,
    text: el.textContent,
    className: el.className,
    marker: el.getAttribute('data-run-in-botspot'),
  })),
  salesHref: sales.href,
  markedHref: marked ? marked.href : null,
  events: events.map((event) => ({name: event.name, properties: event.properties})),
}));
'''


def run_page(flags, *, placeholder=True, path="/agents_example_ray_dalio_idea_meritocracy.html",
             flag_callbacks=1, marked_link_href=None, listing_url=LISTING_URL):
    node = shutil.which("node")
    assert node, "Node.js is required for the documentation JavaScript contract test"
    scenario = {
        "url": f"https://lumibot.lumiwealth.com{path}",
        "flags": flags,
        "placeholder": placeholder,
        "listingUrl": listing_url,
        "salesUrl": SALES_URL,
        "markedLinkHref": marked_link_href,
        "flagCallbacks": flag_callbacks,
    }
    result = subprocess.run(
        [node, "-e", HARNESS, str(POSTHOG_JS), json.dumps(scenario)],
        text=True, capture_output=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def run_flag_calls(result):
    return [call for call in result["flagCalls"] if call["key"] == RUN_FLAG]


def run_clicks(result):
    return [e for e in result["events"] if e["name"] == "lumibot_docs_run_in_botspot_click"]


# ---------------------------------------------------------------------------
# posthog.js behavior
# ---------------------------------------------------------------------------


def test_flag_key_constant_exists():
    js = POSTHOG_JS.read_text(encoding="utf-8")
    assert f'var RUN_IN_BOTSPOT_FLAG = "{RUN_FLAG}";' in js


def test_button_arm_shows_one_button_to_the_listing_with_exact_tracking():
    result = run_page({RUN_FLAG: "button"})
    placeholder = result["placeholder"]
    assert placeholder["hidden"] is False
    assert placeholder["arm"] == "button"
    assert len(result["buttons"]) == 1
    button = result["buttons"][0]
    assert button["href"] == f"{LISTING_URL}?{BUTTON_QUERY}"
    assert button["text"] == BUTTON_TEXT
    assert button["marker"] == "1"
    assert "course-button" in button["className"].split()
    assert "course-button-primary" in button["className"].split()
    assert BUTTON_NOTE in placeholder["text"]
    for text in (button["text"], placeholder["text"]):
        assert chr(0x2014) not in text and chr(0x2013) not in text  # no em or en dashes


def test_button_click_captures_the_run_in_botspot_event():
    result = run_page({RUN_FLAG: "button"})
    clicks = run_clicks(result)
    assert len(clicks) == 1
    props = clicks[0]["properties"]
    assert props["listing_url"] == LISTING_URL
    assert props["page_path"] == "/agents_example_ray_dalio_idea_meritocracy.html"
    assert props["arm"] == "button"


def test_button_arm_exposure_is_recorded():
    result = run_page({RUN_FLAG: "button"})
    calls = run_flag_calls(result)
    assert calls, "the flag must be read on a page that has the placeholder"
    # A default read (no send_event: false) records $feature_flag_called exposure.
    assert any(call["options"] is None for call in calls)


@pytest.mark.parametrize("value", ["control", None, "something-else"])
def test_control_and_unknown_values_leave_the_page_unchanged(value):
    flags = {} if value is None else {RUN_FLAG: value}
    result = run_page(flags)
    placeholder = result["placeholder"]
    assert placeholder["hidden"] is True
    assert placeholder["children"] == 0
    assert placeholder["text"] == ""
    assert result["buttons"] == []
    assert run_clicks(result) == []


def test_flag_is_never_read_on_pages_without_a_placeholder():
    result = run_page({RUN_FLAG: "button"}, placeholder=False, path="/brokers.ccxt.okx.html")
    assert run_flag_calls(result) == []
    assert run_clicks(result) == []


def test_flags_loading_twice_still_shows_one_button():
    result = run_page({RUN_FLAG: "button"}, flag_callbacks=3)
    assert len(result["buttons"]) == 1


def test_button_runs_alongside_the_challenge_experiment_without_being_rewritten():
    result = run_page({RUN_FLAG: "button", CHALLENGE_FLAG: "challenge"})
    assert result["buttons"][0]["href"] == f"{LISTING_URL}?{BUTTON_QUERY}"
    # The challenge experiment keeps deploy/product links honest (routing /sales to /marketplace
    # on AI example pages with the challenge experiment tag) without touching the run button.
    assert result["salesHref"].startswith("https://botspot.trade/marketplace?")
    assert "utm_exp_flag=lumibot_docs_challenge_ab_v1" in result["salesHref"]
    assert "utm_exp_arm=challenge" in result["salesHref"]


@pytest.mark.parametrize(
    "flags",
    [
        {CHALLENGE_FLAG: "challenge"},
        {CHALLENGE_FLAG: "control"},
        {DESTINATION_FLAG: "test"},
        {DESTINATION_FLAG: "control"},
    ],
)
def test_challenge_and_destination_rewriters_skip_run_in_botspot_links(flags):
    # A /sales href is something both rewriters would normally change. With the
    # data-run-in-botspot marker it must stay exactly as authored.
    result = run_page(flags, marked_link_href=SALES_URL)
    assert result["markedHref"] == SALES_URL
    assert result["salesHref"] != SALES_URL, "the unmarked sales link proves the rewriter ran"


def test_button_styles_exist_in_custom_css():
    css = CUSTOM_CSS.read_text(encoding="utf-8")
    assert re.search(r"\.botspot-run-in-botspot\s*\{", css)
    assert re.search(r"\.botspot-run-in-botspot-note\s*\{", css)
    # The placeholder must stay invisible until the button arm unhides it.
    assert re.search(r"\.botspot-run-in-botspot\[hidden\]\s*\{[^}]*display:\s*none", css)


# ---------------------------------------------------------------------------
# rst placeholders
# ---------------------------------------------------------------------------


def all_placeholders():
    found = {}
    for path in DOCSRC.rglob("*.rst"):
        if "_build" in path.parts:
            continue
        matches = PLACEHOLDER_RE.findall(path.read_text(encoding="utf-8"))
        if matches:
            found[path] = matches
    return found


def test_button_arm_supports_marketplace_directory_placeholders():
    result = run_page(
        {RUN_FLAG: "button"},
        path="/agents_example_insider_trading_bot.html",
        listing_url="https://botspot.trade/marketplace",
    )
    placeholder = result["placeholder"]
    assert placeholder["hidden"] is False
    assert placeholder["arm"] == "button"
    assert len(result["buttons"]) == 1
    assert result["buttons"][0]["href"] == f"https://botspot.trade/marketplace?{BUTTON_QUERY}"
    assert result["buttons"][0]["text"] == BUTTON_TEXT
    assert DIRECTORY_BUTTON_NOTE in placeholder["text"]
    clicks = run_clicks(result)
    assert len(clicks) == 1
    assert clicks[0]["properties"]["listing_url"] == "https://botspot.trade/marketplace"


def test_placeholders_match_the_expected_listings_exactly():
    found = {path.name: matches for path, matches in all_placeholders().items()}
    assert set(found) == set(EXPECTED_LISTINGS) | EXPECTED_DIRECTORY_PAGES
    for name, listing_id in EXPECTED_LISTINGS.items():
        assert len(found[name]) == 1, f"{name} must have exactly one placeholder"
        assert f'data-botspot-listing-url="https://botspot.trade/marketplace/strategy/{listing_id}"' in found[name][0]
    for name in EXPECTED_DIRECTORY_PAGES:
        assert len(found[name]) == 1, f"{name} must have exactly one placeholder"
        assert 'data-botspot-listing-url="https://botspot.trade/marketplace"' in found[name][0]


def test_every_placeholder_is_hidden_https_and_on_an_ai_example_page():
    placeholders = all_placeholders()
    assert placeholders, "expected run-in-botspot placeholders in docsrc"
    for path, matches in placeholders.items():
        assert path.parent == DOCSRC and path.name.startswith("agents_example_"), path
        assert len(matches) == 1, f"{path.name} has {len(matches)} placeholders"
        tag = matches[0]
        assert re.search(r"\shidden(\s|>)", tag), f"{path.name} placeholder must be hidden"
        assert re.search(
            rf'data-botspot-listing-url="https://botspot\.trade/marketplace(?:/strategy/{UUID})?"', tag
        ), f"{path.name} placeholder needs an https Marketplace URL"


def test_placeholder_sits_after_the_intro_and_before_the_first_code_or_section():
    for path in all_placeholders():
        lines = path.read_text(encoding="utf-8").splitlines()
        index = next(i for i, line in enumerate(lines) if "botspot-run-in-botspot" in line)
        before = "\n".join(lines[:index])
        # Title underline plus at least the intro paragraph come first.
        assert before.count("\n\n") >= 2, path.name
        assert ".. literalinclude::" not in before and ".. code-block::" not in before, path.name
        # Only the page title underline appears before it: no "----" section heading yet.
        section_underlines = [line for line in lines[:index] if re.fullmatch(r"-{3,}", line.strip())]
        assert section_underlines == [], path.name
        # It is a raw html directive.
        assert lines[index - 2].strip() == ".. raw:: html", path.name
