"""Tests for LumiBot multi-engine SEO links, broker titles, and PostHog destination A/B routing.

The docs run two link experiments from docsrc/_html/posthog.js. The newer
``lumibot_docs_challenge_ab_v1`` test takes over only when PostHog returns one
of its variants; otherwise ``lumibot_docs_destination_ab_v1`` runs unchanged.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DOCSRC = ROOT / "docsrc"

TOP_12_CCXT = [
    "brokers.ccxt.hyperliquid",
    "brokers.ccxt.binance",
    "brokers.ccxt.bybit",
    "brokers.ccxt.coinbase",
    "brokers.ccxt.kraken",
    "brokers.ccxt.okx",
    "brokers.ccxt.bitget",
    "brokers.ccxt.deribit",
    "brokers.ccxt.gate",
    "brokers.ccxt.kucoin",
    "brokers.ccxt.dydx",
    "brokers.ccxt.phemex",
]


def test_top_12_ccxt_exchanges_linked_from_brokers_and_index():
    brokers_rst = (DOCSRC / "brokers.rst").read_text(encoding="utf-8")
    index_rst = (DOCSRC / "index.rst").read_text(encoding="utf-8")
    for doc_name in TOP_12_CCXT:
        assert (DOCSRC / f"{doc_name}.rst").is_file(), f"Missing {doc_name}.rst"
        assert f"<{doc_name}>" in brokers_rst, f"{doc_name} missing from brokers.rst"
        assert f"<{doc_name}>" in index_rst, f"{doc_name} missing from index.rst"


def test_high_impression_broker_titles_are_search_optimized():
    schwab = (DOCSRC / "brokers.schwab.rst").read_text(encoding="utf-8")
    projectx = (DOCSRC / "brokers.projectx.rst").read_text(encoding="utf-8")
    tradier = (DOCSRC / "brokers.tradier.rst").read_text(encoding="utf-8")
    assert "Charles Schwab API Trading Bot in Python" in schwab
    assert "TopstepX / ProjectX Futures API Trading Bot in Python" in projectx
    assert "Tradier Options & Stocks API Trading Bot in Python" in tradier


def test_posthog_destination_ab_rewriting_control_vs_test():
    js_path = DOCSRC / "_html" / "posthog.js"
    js_code = js_path.read_text(encoding="utf-8")
    assert "lumibot_docs_destination_ab_v1" in js_code

    node_script = f"""
const fs = require('fs');
const vm = require('vm');
const code = fs.readFileSync({json.dumps(str(js_path))}, 'utf8');
const sandbox = {{
  URL,
  URLSearchParams,
  window: {{
    location: {{ hostname: 'lumibot.lumiwealth.com', pathname: '/brokers.ccxt.bybit.html', search: '' }}
  }},
  document: {{
    title: 'Test',
    referrer: '',
    head: {{ appendChild: () => {{}} }},
    createElement: () => ({{}}),
    addEventListener: () => {{}},
    querySelectorAll: () => []
  }}
}};
vm.runInNewContext(code, sandbox);
const fn = sandbox.window.__lumibotRewriteBotspotDestinationUrl;
const results = {{
  controlSales: fn('https://botspot.trade/sales?utm_campaign=lumibot_ccxt', '/brokers.ccxt.bybit.html', 'control'),
  testSalesCcxt: fn('https://botspot.trade/sales?utm_campaign=lumibot_ccxt', '/brokers.ccxt.bybit.html', 'test'),
  testSalesAiExample: fn('https://botspot.trade/sales?utm_campaign=lumibot_ai_examples', '/agents_example_insider_trading_bot.html', 'test'),
  testBootcampAiExample: fn('https://botspot.trade/courses/ai-trading-bootcamp?utm_campaign=lumibot_ai_trading', '/agents_example_citadel_sector_pods.html', 'test'),
  testChallengesUnchanged: fn('https://botspot.trade/challenges?utm_campaign=lumibot', '/agents_example_citadel_sector_pods.html', 'test')
}};
console.log(JSON.stringify(results));
"""
    out = subprocess.check_output(["node", "-e", node_script], text=True)
    res = json.loads(out)
    assert res["controlSales"].startswith("https://botspot.trade/sales?")
    assert "utm_campaign=lumibot_ccxt" in res["controlSales"]
    assert "utm_exp_flag=lumibot_docs_destination_ab_v1" in res["controlSales"]
    assert "utm_exp_arm=control" in res["controlSales"]
    assert res["testSalesCcxt"].startswith("https://botspot.trade/agents?")
    assert "utm_campaign=lumibot_ccxt" in res["testSalesCcxt"]
    assert "utm_exp_arm=test" in res["testSalesCcxt"]
    assert res["testSalesAiExample"].startswith("https://botspot.trade/marketplace?")
    assert res["testBootcampAiExample"].startswith("https://botspot.trade/marketplace?")
    assert res["testChallengesUnchanged"] == "https://botspot.trade/challenges?utm_campaign=lumibot"


# ---------------------------------------------------------------------------
# Challenge experiment (lumibot_docs_challenge_ab_v1)
#
# The real docs script runs in a Node VM against a tiny fake DOM and a fake
# PostHog client, like tests/test_public_docs_tracking.py. No browser, network
# or production events are used.
# ---------------------------------------------------------------------------

POSTHOG_JS = DOCSRC / "_html" / "posthog.js"
CUSTOM_CSS = DOCSRC / "_html" / "custom.css"
DESTINATION_FLAG = "lumibot_docs_destination_ab_v1"
CHALLENGE_FLAG = "lumibot_docs_challenge_ab_v1"
MCP_SETUP_URL = "https://botspot.trade/agents"
FOOTER_CHALLENGE_URL = (
    "https://botspot.trade/challenges?utm_source=lumibot_docs&utm_medium=page_footer"
    "&utm_campaign=ai_trading_challenge&utm_content=every_page_note_challenge"
)
AUTHORED_LINKS = {
    "sales": (
        "https://botspot.trade/sales?showLogin=1&utm_source=documentation&utm_medium=exchange_page"
        "&utm_campaign=lumibot_ccxt&utm_content=okx"
    ),
    "sales_sample": (
        "https://botspot.trade/sales?showLogin=1&utm_source=documentation&utm_medium=faq"
        "&utm_campaign=lumibot&utm_content=no_code_answer&sample=lumibot_deploy_sample"
    ),
    "bootcamp": (
        "https://botspot.trade/courses/ai-trading-bootcamp?utm_source=documentation&utm_medium=docs"
        "&utm_campaign=lumibot_ai_trading&utm_content=bootcamp"
    ),
    "courses": (
        "https://botspot.trade/courses?utm_source=documentation&utm_medium=docs"
        "&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_courses"
    ),
    "challenge": (
        "https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs"
        "&utm_campaign=lumibot_ai_trading&utm_content=free_challenge"
    ),
    "marketplace": (
        "https://botspot.trade/marketplace?utm_source=documentation&utm_medium=docs"
        "&utm_campaign=lumibot_ai_examples&utm_content=example"
    ),
    "lookalike": "https://botspot.trade.evil.example/sales?utm_source=documentation",
}
# Two shared BotSpot MCP callouts, so tests can prove the trailer follows the first.
DEFAULT_LAYOUT = ["callout", *AUTHORED_LINKS, "callout"]

EXPERIMENT_HARNESS = r'''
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
    this.listeners = {};
  }
  get firstChild() { return this.childNodes[0] || null; }
  addEventListener(type, callback) {
    if (!this.listeners[type]) this.listeners[type] = [];
    this.listeners[type].push(callback);
  }
  dispatchClick() {
    (this.listeners.click || []).forEach((cb) => cb({preventDefault: () => {}, stopPropagation: () => {}}));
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
  get nextSibling() { return this.sibling(1); }
  get previousSibling() { return this.sibling(-1); }
  sibling(offset) {
    if (!this.parentNode) return null;
    const siblings = this.parentNode.childNodes;
    return siblings[siblings.indexOf(this) + offset] || null;
  }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  getAttribute(name) {
    return Object.prototype.hasOwnProperty.call(this.attributes, name) ? this.attributes[name] : null;
  }
  appendChild(child) { return this.insertBefore(child, null); }
  insertBefore(child, reference) {
    if (child.parentNode) child.parentNode.removeChild(child);
    const index = reference == null ? this.childNodes.length : this.childNodes.indexOf(reference);
    if (index < 0) throw new Error('insertBefore: reference node is not a child');
    this.childNodes.splice(index, 0, child);
    child.parentNode = this;
    return child;
  }
  removeChild(child) {
    const index = this.childNodes.indexOf(child);
    if (index < 0) throw new Error('removeChild: node is not a child');
    this.childNodes.splice(index, 1);
    child.parentNode = null;
    return child;
  }
  // Layout comes from the scenario: elements without a rect sit at the very top.
  getBoundingClientRect() { return this.rect || {top: 0, bottom: 0}; }
  querySelector(selector) { return elementsIn(this).find((el) => el.matches(selector)) || null; }
  querySelectorAll(selector) { return elementsIn(this).filter((el) => el.matches(selector)); }
  matches(selector) {
    const byClass = /^\.([\w-]+)$/.exec(selector);
    if (byClass) return this.className.split(/\s+/).includes(byClass[1]);
    const byHref = /^a\[href\*="([^"]+)"\]$/.exec(selector);
    if (byHref) return this.tagName === 'A' && this.href.includes(byHref[1]);
    const byTag = /^([a-z][a-z0-9]*)$/i.exec(selector);
    if (byTag) return this.tagName === byTag[1].toUpperCase();
    const byAttribute = /^([a-z][a-z0-9]*)\[([\w-]+)="([^"]*)"\]$/i.exec(selector);
    if (byAttribute) {
      return this.tagName === byAttribute[1].toUpperCase() && this.getAttribute(byAttribute[2]) === byAttribute[3];
    }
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
  title: 'LumiBot docs page', referrer: '', body,
  head: {appendChild: (script) => script.onload()},
  createElement: (tagName) => new FakeElement(tagName),
  createTextNode: (text) => new FakeText(text),
  querySelector: (selector) => elementsIn(body).find((el) => el.matches(selector)) || null,
  querySelectorAll: (selector) => elementsIn(body).filter((el) => el.matches(selector)),
  addEventListener: (type, callback) => { if (type === 'click') clickListeners.push(callback); },
};

function anchor(href, text) {
  const link = document.createElement('a');
  link.href = href;
  link.textContent = text;
  return link;
}

// A Furo docs page: the article holds the page section with shared MCP callouts
// (each with its /agents setup button), paragraphs with authored BotSpot links
// and Sphinx-style sub-sections ({heading, text, top}); the footer with the
// previous/next links sits outside the article.
const content = document.createElement('div');
body.appendChild(content);
const article = document.createElement('article');
article.setAttribute('role', 'main');
content.appendChild(article);
const footer = document.createElement('footer');
footer.appendChild(anchor('https://lumibot.lumiwealth.com/next.html', 'Next'));
const footerChallenge = anchor(scenario.footerChallengeUrl, 'Join Free');
footerChallenge.setAttribute('data-footer-challenge-link', '1');
footer.appendChild(footerChallenge);
content.appendChild(footer);
const section = document.createElement('section');
article.appendChild(section);
const title = document.createElement('h1');
title.textContent = 'Page title';
section.appendChild(title);
const callouts = [];
const calloutLinks = [];
const authored = {};
const adjacent = {};
scenario.layout.forEach((item) => {
  const paragraph = document.createElement('p');
  if (item === 'callout') {
    const callout = document.createElement('div');
    callout.className = 'admonition tip botspot-mcp-callout';
    callout.rect = {top: scenario.calloutBottom - 300, bottom: scenario.calloutBottom};
    const setup = anchor('https://botspot.trade/agents', 'Connect your AI assistant');
    paragraph.appendChild(setup);
    callout.appendChild(paragraph);
    section.appendChild(callout);
    callouts.push(callout);
    calloutLinks.push(setup);
  } else if (item && item.adjacentPair) {
    const first = anchor(scenario.links[item.adjacentPair[0]], 'First');
    const second = anchor(scenario.links[item.adjacentPair[1]], 'Second');
    paragraph.appendChild(first);
    paragraph.appendChild(document.createTextNode(' or '));
    paragraph.appendChild(second);
    section.appendChild(paragraph);
    adjacent[item.name] = {first, second};
  } else if (typeof item === 'object') {
    const subsection = document.createElement('section');
    const heading = document.createElement(item.heading);
    heading.textContent = item.text;
    heading.rect = {top: item.top, bottom: item.top + 40};
    subsection.appendChild(heading);
    paragraph.textContent = 'Section text';
    subsection.appendChild(paragraph);
    section.appendChild(subsection);
  } else {
    authored[item] = anchor(scenario.links[item], 'Example');
    paragraph.appendChild(authored[item]);
    section.appendChild(paragraph);
  }
});

// scenario.flags is one flag map, or one map per onFeatureFlags callback.
let callbackIndex = 0;
const flagsNow = () => (Array.isArray(scenario.flags)
  ? scenario.flags[Math.min(callbackIndex, scenario.flags.length - 1)]
  : scenario.flags);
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
    const flags = flagsNow();
    return Object.prototype.hasOwnProperty.call(flags, key) ? flags[key] : undefined;
  },
  getFeatureFlagPayload: (key) => {
    const payloads = scenario.payloads || {};
    return Object.prototype.hasOwnProperty.call(payloads, key) ? payloads[key] : undefined;
  },
};
const store = {};
if (scenario.dismissedRibbon) {
  store.lumibot_challenge_ribbon_dismissed_v1 = '1';
}
const storage = {
  getItem: (key) => (Object.prototype.hasOwnProperty.call(store, key) ? store[key] : null),
  setItem: (key, val) => { store[key] = String(val); },
  removeItem: (key) => { delete store[key]; },
};
const window = {
  location: new URL(scenario.url),
  posthog,
  innerHeight: scenario.innerHeight,
  localStorage: storage,
  sessionStorage: storage,
};
vm.runInContext(source, vm.createContext({window, document, URL, URLSearchParams, localStorage: storage, sessionStorage: storage}));
const callbackCount = Array.isArray(scenario.flags) ? scenario.flags.length : scenario.flagCallbacks;
for (callbackIndex = 0; callbackIndex < callbackCount; callbackIndex++) {
  flagListeners.forEach((listener) => listener());
}

function describeRibbon(el) {
  const inside = elementsIn(el);
  const badge = inside.find((n) => n.matches('.lumibot-challenge-ribbon-badge'));
  const prize = inside.find((n) => n.matches('.lumibot-challenge-ribbon-prize'));
  const sep = inside.find((n) => n.matches('.lumibot-challenge-ribbon-sep'));
  const desktopCopy = inside.find((n) => n.matches('.lumibot-challenge-ribbon-copy-desktop'));
  const mobileCopy = inside.find((n) => n.matches('.lumibot-challenge-ribbon-copy-mobile'));
  const cta = inside.find((n) => n.matches('.lumibot-challenge-ribbon-cta'));
  const ctaDesktop = inside.find((n) => n.matches('.lumibot-challenge-ribbon-cta-desktop'));
  const ctaMobile = inside.find((n) => n.matches('.lumibot-challenge-ribbon-cta-mobile'));
  const closeBtn = inside.find((n) => n.matches('.lumibot-challenge-ribbon-close'));
  return {
    arm: el.getAttribute('data-experiment-arm'),
    copyVariant: el.getAttribute('data-ribbon-copy-variant'),
    ariaLabel: el.getAttribute('aria-label'),
    hasBadge: Boolean(badge),
    prize: prize ? prize.textContent : null,
    sep: sep ? sep.textContent : null,
    desktopCopy: desktopCopy ? desktopCopy.textContent : null,
    mobileCopy: mobileCopy ? mobileCopy.textContent : null,
    ctaHref: cta ? cta.href : null,
    ctaDesktop: ctaDesktop ? ctaDesktop.textContent : null,
    ctaMobile: ctaMobile ? ctaMobile.textContent : null,
    hasClose: Boolean(closeBtn),
    atTopOfBody: body.childNodes[0] === el,
  };
}

const ribbonsBeforeDismiss = elementsIn(body).filter((el) => el.matches('.lumibot-challenge-ribbon'));
if (scenario.dismissRibbonClick && ribbonsBeforeDismiss.length) {
  const closeBtn = elementsIn(ribbonsBeforeDismiss[0]).find((n) => n.matches('.lumibot-challenge-ribbon-close'));
  if (closeBtn) closeBtn.dispatchClick();
}
const ribbons = elementsIn(body).filter((el) => el.matches('.lumibot-challenge-ribbon'));
const trailers = elementsIn(body).filter((el) => el.matches('.lumibot-bootcamp-trailer'));
const iframes = elementsIn(body).filter((el) => el.tagName === 'IFRAME');

function click(element) {
  const link = new URL(element.href);
  link.textContent = element.textContent;
  link.closest = () => null;
  clickListeners.forEach((listener) => listener({target: {closest: () => link}}));
}
Object.values(authored).forEach(click);
calloutLinks.forEach(click);
click(footerChallenge);
ribbons.forEach((el) => elementsIn(el).filter((n) => n.tagName === 'A').forEach(click));

const links = {};
Object.keys(authored).forEach((name) => { links[name] = authored[name].href; });
const adjacentOut = {};
Object.keys(adjacent).forEach((name) => {
  adjacentOut[name] = {first: adjacent[name].first.href, second: adjacent[name].second.href};
});
console.log(JSON.stringify({
  flagCalls,
  links,
  adjacent: adjacentOut,
  calloutLinks: calloutLinks.map((link) => link.href),
  footerChallengeHref: footerChallenge.href,
  ribbons: ribbons.map(describeRibbon),
  trailersCount: trailers.length,
  iframesCount: iframes.length,
  storage: store,
  clicks: events.filter((event) => event.name === 'lumibot_docs_botspot_click').map((event) => ({
    href: event.properties.link_href,
    destination: event.properties.destination,
    utmContent: event.properties.link_utm_content,
    flag: event.properties.destination_ab_flag,
    arm: event.properties.destination_ab_arm,
  })),
}));
'''


def run_docs_experiment(flags, *, path="/brokers.ccxt.okx.html", layout=None, flag_callbacks=1,
                        callout_bottom=1400, inner_height=800, host="https://lumibot.lumiwealth.com",
                        dismissed_ribbon=False, dismiss_ribbon_click=False, payloads=None):
    """Run posthog.js on a fake docs page; ``flags`` may be a list (one map per flag callback)."""
    node = shutil.which("node")
    assert node, "Node.js is required for the documentation JavaScript contract test"
    scenario = {
        "url": f"{host}{path}",
        "flags": flags,
        "payloads": payloads or {},
        "layout": DEFAULT_LAYOUT if layout is None else layout,
        "links": AUTHORED_LINKS,
        "footerChallengeUrl": FOOTER_CHALLENGE_URL,
        "flagCallbacks": flag_callbacks,
        "calloutBottom": callout_bottom,
        "innerHeight": inner_height,
        "dismissedRibbon": dismissed_ribbon,
        "dismissRibbonClick": dismiss_ribbon_click,
    }
    result = subprocess.run(
        [node, "-e", EXPERIMENT_HARNESS, str(POSTHOG_JS), json.dumps(scenario)],
        text=True, capture_output=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def tagged(url, flag, arm):
    return f"{url}&utm_exp_flag={flag}&utm_exp_arm={arm}"


def subsection(level, text, top):
    """A Sphinx-style sub-section whose heading starts ``top`` px below the viewport top."""
    return {"heading": level, "text": text, "top": top}


@pytest.mark.parametrize(
    "challenge_value, v1_arm",
    [("missing", "test"), (False, "test"), (None, "control"), ("unexpected", "test")],
)
def test_destination_ab_v1_still_runs_when_challenge_flag_returns_nothing(challenge_value, v1_arm):
    flags = {DESTINATION_FLAG: v1_arm}
    if challenge_value != "missing":
        flags[CHALLENGE_FLAG] = challenge_value
    result = run_docs_experiment(flags, flag_callbacks=2)

    # The challenge flag is peeked first without an exposure event; then v1 is read
    # exactly as before, which records its usual exposure.
    assert result["flagCalls"] == [
        {"key": CHALLENGE_FLAG, "options": {"send_event": False}},
        {"key": DESTINATION_FLAG, "options": None},
    ] * 2

    # Today's v1 rewriting: the test arm sends sales and Bootcamp links to /agents
    # on non-AI pages, the control arm keeps them; both get the v1 exp params.
    def v1(url):
        if v1_arm == "test":
            url = url.replace("https://botspot.trade/sales?", "https://botspot.trade/agents?")
            url = url.replace("https://botspot.trade/courses/ai-trading-bootcamp?", "https://botspot.trade/agents?")
        return tagged(url, DESTINATION_FLAG, v1_arm)

    assert result["links"] == {
        "sales": v1(AUTHORED_LINKS["sales"]),
        "sales_sample": v1(AUTHORED_LINKS["sales_sample"]),
        "bootcamp": v1(AUTHORED_LINKS["bootcamp"]),
        "courses": AUTHORED_LINKS["courses"],
        "challenge": AUTHORED_LINKS["challenge"],
        "marketplace": AUTHORED_LINKS["marketplace"],
        "lookalike": AUTHORED_LINKS["lookalike"],
    }
    assert result["calloutLinks"] == [MCP_SETUP_URL, MCP_SETUP_URL]
    assert result["trailersCount"] == 0
    assert result["iframesCount"] == 0
    assert result["ribbons"] == []
    assert result["clicks"], "BotSpot clicks should still be captured"
    assert {(c["flag"], c["arm"]) for c in result["clicks"]} == {(DESTINATION_FLAG, v1_arm)}


@pytest.mark.parametrize(
    "path, expected_product_dest, expected_product_click_dest",
    [
        ("/brokers.ccxt.okx.html", "/agents", "mcp"),
        ("/agents_example_citadel_sector_pods.html", "/marketplace", "marketplace"),
    ],
)
def test_challenge_arm_keeps_deploy_links_honest_and_routes_education_to_challenge(
    path, expected_product_dest, expected_product_click_dest
):
    result = run_docs_experiment({CHALLENGE_FLAG: "challenge", DESTINATION_FLAG: "test"}, path=path)

    # v1 is never read, so it records no exposure; the challenge flag records one.
    assert result["flagCalls"] == [
        {"key": CHALLENGE_FLAG, "options": {"send_event": False}},
        {"key": CHALLENGE_FLAG, "options": None},
    ]
    # Genuine product/deploy links keep the #663530 honest destination (/agents or /marketplace).
    # Only education links (/courses/ai-trading-bootcamp, standalone /courses) route to /challenges.
    challenges = "https://botspot.trade/challenges?utm_source=documentation"

    def honest_product(url):
        return tagged(
            url.replace("https://botspot.trade/sales?", f"https://botspot.trade{expected_product_dest}?"),
            CHALLENGE_FLAG,
            "challenge",
        )

    assert result["links"] == {
        "sales": honest_product(AUTHORED_LINKS["sales"]),
        "sales_sample": honest_product(AUTHORED_LINKS["sales_sample"]),
        "bootcamp": tagged(
            f"{challenges}&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=bootcamp",
            CHALLENGE_FLAG, "challenge"),
        "courses": tagged(
            f"{challenges}&utm_medium=docs&utm_campaign=lumibot_ai_examples&utm_content=agents_example_insider_trading_bot_courses",
            CHALLENGE_FLAG, "challenge"),
        "challenge": AUTHORED_LINKS["challenge"],
        "marketplace": AUTHORED_LINKS["marketplace"],
        "lookalike": AUTHORED_LINKS["lookalike"],
    }
    assert result["calloutLinks"] == [MCP_SETUP_URL, MCP_SETUP_URL]
    assert {(c["flag"], c["arm"]) for c in result["clicks"]} == {(CHALLENGE_FLAG, "challenge")}
    sales_clicks = [c for c in result["clicks"] if c["utmContent"] in ("okx", "no_code_answer")]
    assert {c["destination"] for c in sales_clicks} == {expected_product_click_dest}
    edu_clicks = [c for c in result["clicks"] if c["utmContent"] in ("bootcamp", "agents_example_insider_trading_bot_courses")]
    assert {c["destination"] for c in edu_clicks} == {"challenge"}


def test_challenge_arm_avoids_duplicate_adjacent_challenge_links():
    layout = [
        "callout",
        {"name": "courses_next_to_challenge", "adjacentPair": ["courses", "challenge"]},
        {"name": "bootcamp_next_to_challenge", "adjacentPair": ["challenge", "bootcamp"]},
        "courses",
        "bootcamp",
    ]
    result = run_docs_experiment(
        {CHALLENGE_FLAG: "challenge"},
        path="/agents_example_nancy_pelosi_trading_bot.html",
        layout=layout,
    )
    # When a paragraph already links to /challenges, do not rewrite the sibling /courses or /bootcamp
    # link into a duplicate /challenges link in the same sentence.
    assert result["adjacent"]["courses_next_to_challenge"]["first"] == AUTHORED_LINKS["courses"]
    assert result["adjacent"]["courses_next_to_challenge"]["second"] == AUTHORED_LINKS["challenge"]
    assert result["adjacent"]["bootcamp_next_to_challenge"]["first"] == AUTHORED_LINKS["challenge"]
    assert result["adjacent"]["bootcamp_next_to_challenge"]["second"] == AUTHORED_LINKS["bootcamp"]
    # Standalone /courses and /bootcamp paragraphs still route to /challenges.
    assert result["links"]["courses"].startswith("https://botspot.trade/challenges?")
    assert result["links"]["bootcamp"].startswith("https://botspot.trade/challenges?")


def test_challenge_experiment_never_falls_back_to_v1_on_the_same_page():
    # A later flag refresh without the challenge variant must not expose v1.
    result = run_docs_experiment([
        {CHALLENGE_FLAG: "challenge", DESTINATION_FLAG: "test"},
        {DESTINATION_FLAG: "test"},
    ])
    assert DESTINATION_FLAG not in [call["key"] for call in result["flagCalls"]]
    assert result["links"]["sales"].startswith("https://botspot.trade/agents?")
    assert result["links"]["bootcamp"].startswith("https://botspot.trade/challenges?")
    assert result["trailersCount"] == 0
    assert result["iframesCount"] == 0
    assert len(result["ribbons"]) == 1


@pytest.mark.parametrize(
    "path, expected_dest",
    [
        ("/brokers.ccxt.okx.html", "/agents"),
        ("/agents_example_citadel_sector_pods.html", "/marketplace"),
    ],
)
def test_challenge_control_arm_routes_to_winning_agents_and_marketplace(path, expected_dest):
    """Control keeps the #663530 winning arm (/agents or /marketplace) so retired /sales never returns."""
    result = run_docs_experiment(
        {CHALLENGE_FLAG: "control", DESTINATION_FLAG: "test"}, path=path, flag_callbacks=2
    )

    assert DESTINATION_FLAG not in [call["key"] for call in result["flagCalls"]]
    assert {"key": CHALLENGE_FLAG, "options": None} in result["flagCalls"]

    def winner(url):
        url = url.replace("https://botspot.trade/sales?", f"https://botspot.trade{expected_dest}?")
        url = url.replace(
            "https://botspot.trade/courses/ai-trading-bootcamp?",
            f"https://botspot.trade{expected_dest}?",
        )
        return tagged(url, CHALLENGE_FLAG, "control")

    assert result["links"] == {
        "sales": winner(AUTHORED_LINKS["sales"]),
        "sales_sample": winner(AUTHORED_LINKS["sales_sample"]),
        "bootcamp": winner(AUTHORED_LINKS["bootcamp"]),
        "courses": AUTHORED_LINKS["courses"],
        "challenge": AUTHORED_LINKS["challenge"],
        "marketplace": AUTHORED_LINKS["marketplace"],
        "lookalike": AUTHORED_LINKS["lookalike"],
    }
    assert result["calloutLinks"] == [MCP_SETUP_URL, MCP_SETUP_URL]
    assert result["ribbons"] == []
    assert {(c["flag"], c["arm"]) for c in result["clicks"]} == {(CHALLENGE_FLAG, "control")}


@pytest.mark.parametrize("arm", ["control", "challenge"])
@pytest.mark.parametrize(
    "path",
    [
        "/index.html",
        "/brokers.schwab.html",
        "/botspot_mcp.html",
        "/claude_code_codex_cursor.html",
        "/brokers.ccxt.okx.html",
        "/backtesting.html",
        "/agents.html",
        "/agents_example_insider_trading_bot.html",
        "/agents_example_0dte_options_ai_trading_bot.html",
    ],
)
def test_docs_never_inject_inline_youtube_video_or_replay_cards(arm, path):
    """Rob Dec 13 rule: zero inline YouTube replay or Watch Walkthrough video boxes on docs pages."""
    result = run_docs_experiment(
        {CHALLENGE_FLAG: arm, DESTINATION_FLAG: "test"},
        path=path,
        flag_callbacks=2,
    )
    assert result["trailersCount"] == 0, f"unexpected video trailer card injected on {path} ({arm})"
    assert result["iframesCount"] == 0, f"unexpected iframe injected on {path} ({arm})"
    if arm == "challenge":
        assert len(result["ribbons"]) == 1
        assert result["footerChallengeHref"] == tagged(FOOTER_CHALLENGE_URL, CHALLENGE_FLAG, "challenge")
    else:
        assert result["ribbons"] == []
        assert result["footerChallengeHref"] == FOOTER_CHALLENGE_URL


def test_video_poster_assets_and_youtube_embeds_are_absent_from_docs_static_assets():
    removed_posters = (
        "lumibot-challenge-replay-poster.jpg",
        "lumibot-live-build-poster.jpg",
        "lumibot-video-agents.jpg",
        "lumibot-video-brokers.jpg",
        "lumibot-video-crypto.jpg",
        "lumibot-video-mcp.jpg",
        "lumibot-video-options.jpg",
        "lumibot-bootcamp-trailer-poster.webp",
    )
    for filename in removed_posters:
        assert not (DOCSRC / "_html" / filename).exists(), f"deleted poster must not exist: {filename}"

    js = POSTHOG_JS.read_text(encoding="utf-8")
    css = CUSTOM_CSS.read_text(encoding="utf-8")
    for forbidden in (
        "youtube.com/embed",
        "youtube-nocookie.com",
        "i.ytimg.com",
        "Watch Walkthrough",
        "Watch Replay",
        "Watch Last Week",
        "lumibot-bootcamp-trailer",
    ):
        assert forbidden.lower() not in js.lower(), f"posthog.js still contains {forbidden!r}"
        assert forbidden.lower() not in css.lower(), f"custom.css still contains {forbidden!r}"


def test_challenge_ribbon_shows_only_in_challenge_arm_and_is_dismissible():
    challenge = run_docs_experiment({CHALLENGE_FLAG: "challenge"}, flag_callbacks=2)
    assert len(challenge["ribbons"]) == 1
    assert challenge["trailersCount"] == 0
    assert challenge["iframesCount"] == 0
    ribbon = challenge["ribbons"][0]
    assert ribbon["arm"] == "challenge"
    assert ribbon["ariaLabel"] == "Free Weekly AI Trading Competition"
    assert ribbon["atTopOfBody"] is True
    assert ribbon["hasBadge"] is False
    assert ribbon["prize"] == "Win $50"
    assert ribbon["sep"] == "\u00b7"
    assert ribbon["desktopCopy"] == "Beat Rob in the Free Weekly AI Trading Competition"
    assert ribbon["mobileCopy"] == "Free AI Trading Competition"
    assert ribbon["ctaDesktop"] == "Join Free \u2192"
    assert ribbon["ctaMobile"] == "Join Free \u2192"
    assert ribbon["ctaHref"] == (
        "https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs_ribbon"
        "&utm_campaign=lumibot_ai_trading&utm_content=top_ribbon"
        "&utm_exp_flag=lumibot_docs_challenge_ab_v1&utm_exp_arm=challenge"
    )
    assert ribbon["hasClose"] is True
    banned_tokens = (
        " ".join(("live", "build")),
        " ".join(("free", "live")),
        "watch walkthrough",
        "1-week",
        "thu 8 pm",
    )
    for piece in (
        ribbon["ariaLabel"],
        ribbon["prize"],
        ribbon["desktopCopy"],
        ribbon["mobileCopy"],
        ribbon["ctaDesktop"],
        ribbon["ctaMobile"],
    ):
        assert chr(0x2014) not in piece and chr(0x2013) not in piece
        assert " - " not in piece
        for token in banned_tokens:
            assert token not in piece.lower()

    ribbon_clicks = [c for c in challenge["clicks"] if c["utmContent"] == "top_ribbon"]
    assert [(c["destination"], c["flag"], c["arm"]) for c in ribbon_clicks] == [
        ("challenge", CHALLENGE_FLAG, "challenge")
    ]

    footer_clicks = [c for c in challenge["clicks"] if c["utmContent"] == "every_page_note_challenge"]
    assert [(c["destination"], c["flag"], c["arm"]) for c in footer_clicks] == [
        ("challenge", CHALLENGE_FLAG, "challenge")
    ]

    # Clicking dismiss removes the ribbon and remembers dismissal in storage.
    dismissed = run_docs_experiment({CHALLENGE_FLAG: "challenge"}, dismiss_ribbon_click=True)
    assert dismissed["ribbons"] == []
    assert dismissed["storage"].get("lumibot_challenge_ribbon_dismissed_v1") == "1"

    # A return load with dismissal already stored skips the ribbon cleanly.
    reloaded = run_docs_experiment({CHALLENGE_FLAG: "challenge"}, dismissed_ribbon=True)
    assert reloaded["ribbons"] == []
    assert reloaded["trailersCount"] == 0

    # Switching from challenge to control removes the ribbon and untags the footer CTA.
    switched_back = run_docs_experiment([{CHALLENGE_FLAG: "challenge"}, {CHALLENGE_FLAG: "control"}])
    assert switched_back["ribbons"] == []
    assert switched_back["footerChallengeHref"] == FOOTER_CHALLENGE_URL


def test_local_preview_query_params_work_only_on_localhost_without_posthog():
    local = run_docs_experiment(
        {},
        host="http://127.0.0.1:8765",
        path="/brokers.schwab.html?challenge_ab=challenge",
        flag_callbacks=0,
    )
    assert local["flagCalls"] == []
    assert local["clicks"] == []
    assert len(local["ribbons"]) == 1
    assert local["trailersCount"] == 0
    assert local["iframesCount"] == 0

    # On production host, query params never override missing PostHog flags.
    prod = run_docs_experiment(
        {},
        host="https://lumibot.lumiwealth.com",
        path="/brokers.schwab.html?challenge_ab=challenge",
    )
    assert prod["ribbons"] == []
    assert prod["trailersCount"] == 0


def test_challenge_ribbon_supports_optional_payload_copy_variants_without_extra_flags():
    for variant, expected_prize, expected_cta in (
        ("curiosity_no_dollar", "Can You Beat Rob?", "Enter Free \u2192"),
        ("prize_grows", "Win $50", "Claim Your Spot \u2192"),
        ("creator_duel", "Win $50", "Compete Free \u2192"),
    ):
        res = run_docs_experiment(
            {CHALLENGE_FLAG: "challenge"},
            payloads={CHALLENGE_FLAG: {"copy_variant": variant}},
        )
        # Never calls any extra feature flag; #684550 exposures stay identical.
        assert res["flagCalls"] == [
            {"key": CHALLENGE_FLAG, "options": {"send_event": False}},
            {"key": CHALLENGE_FLAG, "options": None},
        ]
        assert len(res["ribbons"]) == 1
        ribbon = res["ribbons"][0]
        assert ribbon["copyVariant"] == variant
        assert ribbon["prize"] == expected_prize
        assert ribbon["ctaDesktop"] == expected_cta
        for text in (ribbon["prize"], ribbon["desktopCopy"], ribbon["mobileCopy"], ribbon["ctaDesktop"]):
            assert "\u2014" not in text and "\u2013" not in text and " - " not in text
            assert "1-week" not in text.lower() and "live build" not in text.lower()

    # Localhost preview supports ?ribbon_copy= without touching PostHog.
    local_var = run_docs_experiment(
        {},
        host="http://127.0.0.1:8765",
        path="/index.html?challenge_ab=challenge&ribbon_copy=creator_duel",
        flag_callbacks=0,
    )
    assert local_var["flagCalls"] == []
    assert local_var["ribbons"][0]["copyVariant"] == "creator_duel"
    assert local_var["ribbons"][0]["ctaDesktop"] == "Compete Free \u2192"


def test_challenge_ribbon_and_footer_styles_use_obsidian_design_system():
    css = CUSTOM_CSS.read_text(encoding="utf-8")
    assert ".lumibot-bootcamp-trailer" not in css
    assert ".lumibot-challenge-ribbon-badge" not in css
    assert ".lumibot-two-lane-grid" not in css
    ribbon = re.search(r"\.lumibot-challenge-ribbon\s*\{([^}]*)\}", css)
    assert ribbon
    ribbon_body = ribbon.group(1).lower()
    assert "#0b1220" in ribbon_body and "#131f38" in ribbon_body
    assert "rgba(245, 158, 11, 0.35)" in ribbon_body
    ribbon_prize = re.search(r"\.lumibot-challenge-ribbon-prize\s*\{([^}]*)\}", css)
    assert ribbon_prize
    prize_body = ribbon_prize.group(1).lower()
    assert "#fbbf24" in prize_body
    assert "border-radius" not in prize_body
    assert "border:" not in prize_body
    ribbon_cta = re.search(r"\.lumibot-challenge-ribbon-cta[^{]*\{([^}]*)\}", css)
    assert ribbon_cta
    cta_body = ribbon_cta.group(1).lower()
    assert "#f59e0b" in cta_body and "#0b1220" in cta_body

    # Obsidian hero system for MCP callout, reusable hero cards, and inner-page footer.
    hero_card = re.search(r"\.lumibot-hero-card,[^{]*\{([^}]*)\}", css)
    assert hero_card and "#0b1220" in hero_card.group(1).lower() and "16px" in hero_card.group(1).lower()
    mcp_btn = re.search(r"(?m)^\.botspot-mcp-cta-btn,[^{]*\{([^}]*)\}", css)
    assert mcp_btn and "#fbbf24" in mcp_btn.group(1).lower() and "#f59e0b" in mcp_btn.group(1).lower() and "#08111f" in mcp_btn.group(1).lower()

    site_note = re.search(r"\.lumibot-site-note\s*\{([^}]*)\}", css)
    assert site_note and "#0b1220" in site_note.group(1).lower() and "16px" in site_note.group(1).lower()
    note_primary = re.search(r"\.lumibot-site-note-btn-primary[^{]*\{([^}]*)\}", css)
    assert note_primary and "#f59e0b" in note_primary.group(1).lower() and "#08111f" in note_primary.group(1).lower()

    for forbidden_rust in ("#c2410c", "#ea580c", "#9a3412"):
        assert forbidden_rust not in css.lower()


# ---------------------------------------------------------------------------
# Independent A/B/C controllers for the 3 reusable obsidian visual cards
# ---------------------------------------------------------------------------

COMPONENT_ABC_HARNESS = r'''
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
  get firstChild() { return this.childNodes[0] || null; }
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
  appendChild(child) {
    if (child.parentNode) child.parentNode.removeChild(child);
    this.childNodes.push(child);
    child.parentNode = this;
    return child;
  }
  insertBefore(child, reference) {
    if (child.parentNode) child.parentNode.removeChild(child);
    const index = reference == null ? this.childNodes.length : this.childNodes.indexOf(reference);
    this.childNodes.splice(index < 0 ? this.childNodes.length : index, 0, child);
    child.parentNode = this;
    return child;
  }
  removeChild(child) {
    const idx = this.childNodes.indexOf(child);
    if (idx >= 0) {
      this.childNodes.splice(idx, 1);
      child.parentNode = null;
    }
    return child;
  }
  closest(selector) {
    let cur = this;
    while (cur) {
      if (cur.matches && cur.matches(selector)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  querySelector(selector) { return elementsIn(this).find((el) => el.matches(selector)) || null; }
  querySelectorAll(selector) { return elementsIn(this).filter((el) => el.matches(selector)); }
  matches(selector) {
    const byClass = /^\.([\w-]+)$/.exec(selector);
    if (byClass) return this.className.split(/\s+/).includes(byClass[1]);
    const byHref = /^a\[href\*="([^"]+)"\]$/.exec(selector);
    if (byHref) return this.tagName === 'A' && this.href.includes(byHref[1]);
    const byTag = /^([a-z][a-z0-9]*)$/i.exec(selector);
    if (byTag) return this.tagName === byTag[1].toUpperCase();
    const byBareAttr = /^\[([\w-]+)\]$/.exec(selector);
    if (byBareAttr) return this.getAttribute(byBareAttr[1]) !== null;
    const byBareAttrVal = /^\[([\w-]+)="([^"]*)"\]$/.exec(selector);
    if (byBareAttrVal) return this.getAttribute(byBareAttrVal[1]) === byBareAttrVal[2];
    const byTagAttrVal = /^([a-z][a-z0-9]*)\[([\w-]+)="([^"]*)"\]$/i.exec(selector);
    if (byTagAttrVal) {
      return this.tagName === byTagAttrVal[1].toUpperCase() && this.getAttribute(byTagAttrVal[2]) === byTagAttrVal[3];
    }
    throw new Error('Unsupported selector: ' + selector);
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
  title: 'LumiBot docs page', referrer: '', body, readyState: 'complete',
  head: {appendChild: (script) => script.onload()},
  createElement: (tagName) => new FakeElement(tagName),
  createTextNode: (text) => new FakeText(text),
  querySelector: (selector) => elementsIn(body).find((el) => el.matches(selector)) || null,
  querySelectorAll: (selector) => elementsIn(body).filter((el) => el.matches(selector)),
  addEventListener: (type, callback) => { if (type === 'click') clickListeners.push(callback); },
};

const cardRefs = {};
scenario.cards.forEach((spec) => {
  const card = document.createElement('section');
  card.setAttribute('data-ab-component', spec.component);
  card.className = 'lumibot-hero-card lumibot-ab-' + spec.component;
  if (spec.badge) {
    const badge = document.createElement('span');
    badge.setAttribute('data-ab-field', 'badge');
    badge.textContent = spec.badge;
    card.appendChild(badge);
  }
  const eyebrow = document.createElement('span');
  eyebrow.setAttribute('data-ab-field', 'eyebrow');
  eyebrow.textContent = spec.eyebrow;
  card.appendChild(eyebrow);

  const title = document.createElement('h3');
  title.setAttribute('data-ab-field', 'title');
  title.textContent = spec.title;
  card.appendChild(title);

  const copy = document.createElement('p');
  copy.setAttribute('data-ab-field', 'copy');
  copy.textContent = spec.copy;
  card.appendChild(copy);

  if (spec.bullet3) {
    const bullet3 = document.createElement('li');
    bullet3.setAttribute('data-ab-field', 'bullet3');
    bullet3.textContent = spec.bullet3;
    card.appendChild(bullet3);
  }

  const cta = document.createElement('a');
  cta.setAttribute('data-ab-field', 'cta');
  if (spec.footerChallengeLink) {
    cta.setAttribute('data-footer-challenge-link', '1');
  }
  cta.href = spec.href;
  cta.textContent = spec.cta;
  card.appendChild(cta);

  body.appendChild(card);
  cardRefs[spec.id] = {card, eyebrow, title, copy, cta};
});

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
  getFeatureFlagPayload: () => undefined,
};
const window = {location: new URL(scenario.url), posthog, innerHeight: 800};
vm.runInContext(source, vm.createContext({window, document, URL, URLSearchParams}));
for (let i = 0; i < scenario.flagCallbacks; i++) {
  flagListeners.forEach((listener) => listener());
}

Object.keys(cardRefs).forEach((id) => {
  const ctaEl = cardRefs[id].cta;
  const link = new URL(ctaEl.href);
  link.textContent = ctaEl.textContent;
  link.getAttribute = (name) => ctaEl.getAttribute(name);
  link.closest = (sel) => ctaEl.closest(sel);
  clickListeners.forEach((listener) => listener({target: {closest: () => link}}));
});

const cardsOut = {};
Object.keys(cardRefs).forEach((id) => {
  const ref = cardRefs[id];
  const badgeEl = ref.card.querySelector('[data-ab-field="badge"]');
  const bullet3El = ref.card.querySelector('[data-ab-field="bullet3"]');
  cardsOut[id] = {
    activeFlag: ref.card.getAttribute('data-ab-active-flag'),
    activeArm: ref.card.getAttribute('data-ab-active-arm'),
    badge: badgeEl ? badgeEl.textContent : null,
    eyebrow: ref.eyebrow.textContent,
    title: ref.title.textContent,
    copy: ref.copy.textContent,
    bullet3: bullet3El ? bullet3El.textContent : null,
    ctaText: ref.cta.textContent,
    ctaHref: ref.cta.href,
  };
});

console.log(JSON.stringify({
  flagCalls,
  cards: cardsOut,
  clicks: events.filter((e) => e.name === 'lumibot_docs_botspot_click').map((e) => e.properties),
}));
'''


def _run_component_abc(cards, flags, *, host="https://lumibot.lumiwealth.com", path="/index.html", flag_callbacks=1):
    node = shutil.which("node")
    assert node, "Node.js is required"
    scenario = {
        "url": f"{host}{path}",
        "cards": cards,
        "flags": flags,
        "flagCallbacks": flag_callbacks,
    }
    res = subprocess.run(
        [node, "-e", COMPONENT_ABC_HARNESS, str(POSTHOG_JS), json.dumps(scenario)],
        text=True, capture_output=True, timeout=15,
    )
    assert res.returncode == 0, res.stderr
    return json.loads(res.stdout)


ALL_THREE_CARDS = [
    {
        "id": "mcp",
        "component": "mcp",
        "eyebrow": "FREE BOTSPOT MCP",
        "title": "Give your LumiBot agents superpowers",
        "copy": "Connect the free BotSpot MCP once to give Claude, Codex, Antigravity, or your LumiBot agents live market data, cloud backtests, and broker execution with zero local setup.",
        "cta": "Connect Free MCP \u2192",
        "href": "https://botspot.trade/agents",
    },
    {
        "id": "hosting",
        "component": "hosting",
        "eyebrow": "BOTSPOT CLOUD HOSTING",
        "title": "Deploy Your LumiBot 24/7 in Seconds, Cheaper Than a Dedicated VPS",
        "copy": "Upload your exact LumiBot strategy and go live fast. Built-in market data, automatic broker token refreshes, live order tracking, and alerts in one place.",
        "cta": "Deploy My Bot \u2192",
        "href": "https://botspot.trade/agents?utm_source=documentation&utm_content=hosting_card",
    },
    {
        "id": "competition",
        "component": "competition",
        "badge": "WIN $50 EVERY WEEK",
        "eyebrow": "FREE WEEKLY AI TRADING COMPETITION",
        "title": "Can You Beat Me at AI Trading This Week?",
        "copy": "Trade live against Rob Grzesik (creator of LumiBot) with your broker or a free practice account. Beat my weekly return and win $50 cash.",
        "bullet3": "Prize grows by $50 if nobody beats Rob",
        "cta": "Join Free Competition \u2192",
        "href": "https://botspot.trade/challenges?utm_source=documentation&utm_content=competition_card",
    },
]


def test_component_abc_flags_evaluate_only_when_matching_card_is_present():
    # Page with ONLY the MCP card must never evaluate hosting or competition flags.
    res = _run_component_abc(
        [ALL_THREE_CARDS[0]],
        {
            "lumibot_docs_mcp_card_abc_v1": "full_power_mcp",
            "lumibot_docs_hosting_card_abc_v1": "easy_fast",
            "lumibot_docs_competition_card_abc_v1": "prize_grows",
        },
    )
    called_keys = [c["key"] for c in res["flagCalls"]]
    assert "lumibot_docs_mcp_card_abc_v1" in called_keys
    assert "lumibot_docs_hosting_card_abc_v1" not in called_keys
    assert "lumibot_docs_competition_card_abc_v1" not in called_keys


@pytest.mark.parametrize(
    "component, flag_key, arm, expected_title, expected_cta, expected_bullet3",
    [
        ("mcp", "lumibot_docs_mcp_card_abc_v1", "control",
         "Give your LumiBot agents superpowers", "Connect Free MCP \u2192", None),
        ("mcp", "lumibot_docs_mcp_card_abc_v1", "full_power_mcp",
         "Get the full power of LumiBot inside your AI agent with BotSpot MCP", "Connect Your AI Free \u2192", None),
        ("mcp", "lumibot_docs_mcp_card_abc_v1", "free_data_claude_codex",
         "Add Free Market Data, Cloud Backtests & Broker Linking to Claude, Codex & Antigravity", "Add Free MCP Tools \u2192", None),
        ("hosting", "lumibot_docs_hosting_card_abc_v1", "control",
         "Deploy Your LumiBot 24/7 in Seconds, Cheaper Than a Dedicated VPS", "Deploy My Bot \u2192", None),
        ("hosting", "lumibot_docs_hosting_card_abc_v1", "easy_fast",
         "The Fastest, Easiest Way to Run LumiBot Strategies 24/7", "Host on BotSpot Cloud \u2192", None),
        ("hosting", "lumibot_docs_hosting_card_abc_v1", "cheaper_scale",
         "Stop Overpaying for Idle Servers Just to Run a Trading Bot", "Start Cloud Hosting \u2192", None),
        ("competition", "lumibot_docs_competition_card_abc_v1", "control",
         "Can You Beat Me at AI Trading This Week?", "Join Free Competition \u2192",
         "Prize grows by $50 if nobody beats Rob"),
        ("competition", "lumibot_docs_competition_card_abc_v1", "watch_and_win",
         "Watch Me Trade With AI Live, Then Beat Me for $50", "Claim Your Free Spot \u2192",
         "Prize grows by $50 if nobody beats Rob"),
        ("competition", "lumibot_docs_competition_card_abc_v1", "prize_grows",
         "Beat the Creator of LumiBot and Win $50 Cash", "Challenge Rob Free \u2192",
         "Prize grows up to $400 if Rob stays #1"),
    ],
)
def test_component_abc_swaps_copy_stamps_utm_and_tracks_clicks(
    component, flag_key, arm, expected_title, expected_cta, expected_bullet3
):
    card_spec = next(c for c in ALL_THREE_CARDS if c["id"] == component)
    res = _run_component_abc([card_spec], {flag_key: arm})
    card = res["cards"][component]
    assert card["activeFlag"] == flag_key
    assert card["activeArm"] == arm
    assert card["title"] == expected_title
    assert card["ctaText"] == expected_cta
    assert card["bullet3"] == expected_bullet3
    assert f"utm_exp_flag={flag_key}" in card["ctaHref"]
    assert f"utm_exp_arm={arm}" in card["ctaHref"]
    for piece in (card["badge"] or "", card["eyebrow"], card["title"], card["copy"], card["bullet3"] or "", card["ctaText"]):
        assert "\u2014" not in piece and "\u2013" not in piece
        assert "no code" not in piece.lower() and "no coding" not in piece.lower()
        assert "bounty" not in piece.lower() and "without touching a server" not in piece.lower()
        assert "chatgpt or claude" not in piece.lower()
    assert len(res["clicks"]) == 1
    click = res["clicks"][0]
    assert click["ab_component"] == component
    assert click["ab_flag"] == flag_key
    assert click["ab_variant"] == arm


def test_component_abc_preserves_running_challenge_684550_footer_url_and_supports_localhost_preview():
    footer_card = {
        "id": "footer",
        "component": "competition",
        "badge": "WIN $50 EVERY WEEK",
        "eyebrow": "FREE WEEKLY AI TRADING COMPETITION",
        "title": "Can You Beat Me at AI Trading This Week?",
        "copy": "Default footer copy",
        "cta": "Join Free Competition \u2192",
        "href": FOOTER_CHALLENGE_URL,
        "footerChallengeLink": True,
    }
    res = _run_component_abc(
        [footer_card],
        {
            CHALLENGE_FLAG: "challenge",
            "lumibot_docs_competition_card_abc_v1": "prize_grows",
        },
    )
    # #684550 owns the footer link's utm_exp_flag when challenge arm is active.
    assert "utm_exp_flag=lumibot_docs_challenge_ab_v1" in res["cards"]["footer"]["ctaHref"]
    assert "utm_exp_arm=challenge" in res["cards"]["footer"]["ctaHref"]
    assert res["cards"]["footer"]["title"] == "Beat the Creator of LumiBot and Win $50 Cash"
    assert res["clicks"][0]["ab_component"] == "competition"
    assert res["clicks"][0]["ab_flag"] == "lumibot_docs_competition_card_abc_v1"
    assert res["clicks"][0]["ab_variant"] == "prize_grows"

    # Localhost preview swaps all 3 components with ZERO PostHog calls.
    local = _run_component_abc(
        ALL_THREE_CARDS,
        {},
        host="http://127.0.0.1:8765",
        path="/index.html?mcp_ab=full_power_mcp&hosting_ab=easy_fast&competition_ab=prize_grows",
        flag_callbacks=0,
    )
    assert local["flagCalls"] == []
    assert local["clicks"] == []
    assert local["cards"]["mcp"]["activeArm"] == "full_power_mcp"
    assert local["cards"]["hosting"]["activeArm"] == "easy_fast"
    assert local["cards"]["competition"]["activeArm"] == "prize_grows"
    assert local["cards"]["competition"]["bullet3"] == "Prize grows up to $400 if Rob stays #1"

    # Production host ignores localhost preview query params when flags are unset.
    prod = _run_component_abc(
        ALL_THREE_CARDS,
        {},
        host="https://lumibot.lumiwealth.com",
        path="/index.html?mcp_ab=full_power_mcp&hosting_ab=easy_fast&competition_ab=prize_grows",
    )
    assert prod["cards"]["mcp"]["activeArm"] is None
    assert prod["cards"]["hosting"]["activeArm"] is None
    assert prod["cards"]["competition"]["activeArm"] is None


# ---------------------------------------------------------------------------
# Upgraded click telemetry, Hosting vs MCP destination split, UTMs,
# sendBeacon delivery, viewability impressions, 3-ways routes, README UTMs
# ---------------------------------------------------------------------------

TELEMETRY_HARNESS = r'''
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
    this.scrollHeight = 0;
  }
  get firstChild() { return this.childNodes[0] || null; }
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
  insertBefore(child, reference) {
    if (child.parentNode) child.parentNode.removeChild(child);
    const index = reference == null ? this.childNodes.length : this.childNodes.indexOf(reference);
    this.childNodes.splice(index < 0 ? this.childNodes.length : index, 0, child);
    child.parentNode = this;
    return child;
  }
  removeChild(child) {
    const idx = this.childNodes.indexOf(child);
    if (idx >= 0) {
      this.childNodes.splice(idx, 1);
      child.parentNode = null;
    }
    return child;
  }
  closest(selector) {
    let cur = this;
    while (cur) {
      if (cur.matches && cur.matches(selector)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  querySelector(selector) { return elementsIn(this).find((el) => el.matches(selector)) || null; }
  querySelectorAll(selector) { return elementsIn(this).filter((el) => el.matches(selector)); }
  matches(selector) {
    const byClass = /^\.([\w-]+)$/.exec(selector);
    if (byClass) return this.className.split(/\s+/).includes(byClass[1]);
    const byTagClass = /^([a-z][a-z0-9]*)\.([\w-]+)$/i.exec(selector);
    if (byTagClass) {
      return this.tagName === byTagClass[1].toUpperCase() && this.className.split(/\s+/).includes(byTagClass[2]);
    }
    const byHref = /^a\[href\*="([^"]+)"\]$/.exec(selector);
    if (byHref) return this.tagName === 'A' && this.href.includes(byHref[1]);
    const byTag = /^([a-z][a-z0-9]*)$/i.exec(selector);
    if (byTag) return this.tagName === byTag[1].toUpperCase();
    const byBareAttr = /^\[([\w-]+)\]$/.exec(selector);
    if (byBareAttr) return this.getAttribute(byBareAttr[1]) !== null;
    const byBareAttrVal = /^\[([\w-]+)="([^"]*)"\]$/.exec(selector);
    if (byBareAttrVal) return this.getAttribute(byBareAttrVal[1]) === byBareAttrVal[2];
    const byTagAttrVal = /^([a-z][a-z0-9]*)\[([\w-]+)="([^"]*)"\]$/i.exec(selector);
    if (byTagAttrVal) {
      return this.tagName === byTagAttrVal[1].toUpperCase() && this.getAttribute(byTagAttrVal[2]) === byTagAttrVal[3];
    }
    throw new Error('Unsupported selector: ' + selector);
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
if (scenario.bodyTheme) {
  body.setAttribute('data-theme', scenario.bodyTheme);
}
body.scrollHeight = scenario.scrollHeight || 2000;
const docEl = {
  scrollHeight: scenario.scrollHeight || 2000,
  clientHeight: scenario.innerHeight || 800,
  clientWidth: scenario.innerWidth || 1280,
  scrollTop: scenario.scrollY || 0,
};
const clickListeners = [];
const document = {
  title: 'LumiBot docs page',
  referrer: '',
  body,
  documentElement: docEl,
  readyState: 'complete',
  head: {appendChild: (script) => script.onload()},
  createElement: (tagName) => new FakeElement(tagName),
  createTextNode: (text) => new FakeText(text),
  querySelector: (selector) => elementsIn(body).find((el) => el.matches(selector)) || null,
  querySelectorAll: (selector) => elementsIn(body).filter((el) => el.matches(selector)),
  addEventListener: (type, callback) => { if (type === 'click') clickListeners.push(callback); },
};

const nodesById = {};
function addNode(id, el) { nodesById[id] = el; return el; }

// Build structured page fixtures: sidebar, 3-ways grid, run-in-botspot, inline cards, body links, footer.
const sidebar = document.createElement('aside');
sidebar.className = 'sidebar-drawer';
const sidebarTree = document.createElement('div');
sidebarTree.className = 'sidebar-tree';
const sidebarLink = document.createElement('a');
sidebarLink.href = 'https://botspot.trade/agents?utm_source=documentation&utm_medium=sidebar&utm_campaign=lumibot&utm_content=sidebar_build_bots';
sidebarLink.textContent = 'Build Bots on BotSpot';
sidebarTree.appendChild(sidebarLink);
sidebar.appendChild(sidebarTree);
body.appendChild(sidebar);
addNode('sidebar_link', sidebarLink);

const waysGrid = document.createElement('div');
waysGrid.className = 'lumibot-ways-grid lumibot-start-routes';
[
  {id: 'way_ai', hash: '#first-ai-strategy', title: 'AI-native strategies', cta: 'Start With AI ->', cls: 'lumibot-way-card'},
  {id: 'way_python', hash: '#first-python-backtest', title: 'Python strategies', cta: 'Start With Python ->', cls: 'lumibot-way-card'},
  {id: 'way_hybrid', hash: '#first-hybrid-strategy', title: 'Hybrid strategies', cta: 'Build a Hybrid ->', cls: 'lumibot-three-ways-card'},
].forEach((spec) => {
  const a = document.createElement('a');
  a.className = spec.cls;
  a.href = spec.hash;
  const h3 = document.createElement('h3');
  h3.className = 'lumibot-way-title';
  h3.textContent = spec.title;
  const cta = document.createElement('span');
  cta.className = 'lumibot-way-link';
  cta.textContent = spec.cta;
  a.appendChild(h3);
  a.appendChild(cta);
  waysGrid.appendChild(a);
  addNode(spec.id, a);
});
body.appendChild(waysGrid);

if (scenario.withRunInBotspot) {
  const ph = document.createElement('div');
  ph.className = 'botspot-run-in-botspot';
  ph.setAttribute('data-botspot-listing-url', 'https://botspot.trade/marketplace');
  ph.setAttribute('hidden', '');
  body.appendChild(ph);
  addNode('run_placeholder', ph);
}

(scenario.cards || []).forEach((spec) => {
  const card = document.createElement(spec.isFooter ? 'div' : 'section');
  card.setAttribute('data-ab-component', spec.component);
  card.className = spec.isFooter
    ? 'important-note lumibot-site-note lumibot-ab-' + spec.component
    : 'lumibot-hero-card lumibot-ab-' + spec.component;
  const title = document.createElement('h3');
  title.setAttribute('data-ab-field', 'title');
  title.textContent = spec.title;
  card.appendChild(title);
  const copy = document.createElement('p');
  copy.setAttribute('data-ab-field', 'copy');
  copy.textContent = spec.copy || 'Copy';
  card.appendChild(copy);
  const cta = document.createElement('a');
  cta.setAttribute('data-ab-field', 'cta');
  if (spec.footerChallengeLink) {
    cta.setAttribute('data-footer-challenge-link', '1');
  }
  cta.href = spec.href;
  cta.textContent = spec.cta;
  card.appendChild(cta);
  body.appendChild(card);
  addNode(spec.id + '_card', card);
  addNode(spec.id + '_cta', cta);
});

(scenario.extraLinks || []).forEach((spec) => {
  const a = document.createElement('a');
  a.href = spec.href;
  a.textContent = spec.text || 'Link';
  body.appendChild(a);
  addNode(spec.id, a);
});

// Controllable virtual clock + mock IntersectionObserver.
let nowMs = 0;
let nextTimerId = 1;
const timers = new Map();
function fakeSetTimeout(fn, delay) {
  const id = nextTimerId++;
  timers.set(id, {fn, runAt: nowMs + (delay || 0)});
  return id;
}
function fakeClearTimeout(id) {
  timers.delete(id);
}
function advanceTime(ms) {
  nowMs += ms;
  while (true) {
    let due = null;
    for (const [id, entry] of timers.entries()) {
      if (entry.runAt <= nowMs && (!due || entry.runAt < due.runAt)) {
        due = {id, ...entry};
      }
    }
    if (!due) break;
    timers.delete(due.id);
    due.fn();
  }
}

const ioState = {
  instances: [],
  observed: [],
  unobserved: [],
};
class FakeIntersectionObserver {
  constructor(callback, options) {
    this.callback = callback;
    this.options = options;
    ioState.instances.push(this);
  }
  observe(el) { ioState.observed.push(el); }
  unobserve(el) { ioState.unobserved.push(el); }
  trigger(entries) { this.callback(entries, this); }
}

const events = [];
const flagListeners = [];
const posthog = {
  init: (_key, config) => config.loaded(posthog),
  register: () => {},
  capture: function (name, properties, options) {
    events.push({
      name,
      properties,
      argCount: arguments.length,
      options: arguments.length >= 3 ? options : null,
    });
  },
  onFeatureFlags: (callback) => flagListeners.push(callback),
  getFeatureFlag: (key) => {
    const flags = scenario.flags || {};
    return Object.prototype.hasOwnProperty.call(flags, key) ? flags[key] : undefined;
  },
  getFeatureFlagPayload: () => undefined,
};

const window = {
  location: new URL(scenario.url),
  posthog,
  innerWidth: scenario.innerWidth || 1280,
  innerHeight: scenario.innerHeight || 800,
  scrollY: scenario.scrollY || 0,
  matchMedia: (query) => ({
    matches: Boolean(scenario.prefersDark) && query.indexOf('dark') !== -1,
  }),
  IntersectionObserver: FakeIntersectionObserver,
  setTimeout: fakeSetTimeout,
  clearTimeout: fakeClearTimeout,
};

vm.runInContext(
  source,
  vm.createContext({
    window,
    document,
    URL,
    URLSearchParams,
    IntersectionObserver: FakeIntersectionObserver,
    setTimeout: fakeSetTimeout,
    clearTimeout: fakeClearTimeout,
  })
);

function clickAnchor(el) {
  const parsed = new URL(el.href, window.location);
  const proxy = {
    get href() { return parsed.href; },
    set href(val) {
      const next = new URL(val, window.location);
      parsed.href = next.href;
      el.href = next.href;
    },
    get hostname() { return parsed.hostname; },
    get pathname() { return parsed.pathname; },
    get search() { return parsed.search; },
    get hash() { return parsed.hash; },
    get protocol() { return parsed.protocol; },
    textContent: el.textContent,
    getAttribute: (name) => el.getAttribute(name),
    closest: (sel) => el.closest(sel),
  };
  clickListeners.forEach((listener) => listener({target: {closest: () => proxy}}));
}

if (scenario.clickBeforeFlags) {
  scenario.clickBeforeFlags.forEach((id) => clickAnchor(nodesById[id]));
}

for (let i = 0; i < (scenario.flagCallbacks || 0); i++) {
  flagListeners.forEach((listener) => listener());
}

if (scenario.clickAfterFlags) {
  scenario.clickAfterFlags.forEach((id) => {
    if (id === 'ribbon_cta') {
      const r = document.querySelector('.lumibot-challenge-ribbon-cta');
      if (r) clickAnchor(r);
    } else if (id === 'run_button') {
      const b = document.querySelector('.botspot-run-in-botspot-button');
      if (b) clickAnchor(b);
    } else {
      clickAnchor(nodesById[id]);
    }
  });
}

if (scenario.ioSteps && ioState.instances.length) {
  const observer = ioState.instances[0];
  scenario.ioSteps.forEach((step) => {
    if (step.advanceMs) {
      advanceTime(step.advanceMs);
      return;
    }
    let target = nodesById[step.target];
    if (!target && step.target === 'ribbon') {
      target = document.querySelector('.lumibot-challenge-ribbon');
    }
    if (target) {
      observer.trigger([{
        target,
        isIntersecting: step.isIntersecting,
        intersectionRatio: step.ratio,
      }]);
    }
  });
}

const hrefs = {};
Object.keys(nodesById).forEach((id) => {
  if (nodesById[id].tagName === 'A') hrefs[id] = nodesById[id].href;
});
console.log(JSON.stringify({
  events,
  hrefs,
  hasObserveHelper: typeof window.__lumibotObservePromoImpressions === 'function',
  observedCount: ioState.observed.length,
  unobservedCount: ioState.unobserved.length,
}));
'''


def _run_telemetry(scenario):
    node = shutil.which("node")
    assert node, "Node.js is required"
    res = subprocess.run(
        [node, "-e", TELEMETRY_HARNESS, str(POSTHOG_JS), json.dumps(scenario)],
        text=True, capture_output=True, timeout=15,
    )
    assert res.returncode == 0, res.stderr
    return json.loads(res.stdout)


def test_hosting_vs_mcp_destination_separation_utms_page_slug_and_sendbeacon():
    cards = [
        {
            "id": "mcp",
            "component": "mcp",
            "title": "Give your LumiBot agents superpowers",
            "cta": "Connect Free MCP \u2192",
            "href": "https://botspot.trade/agents",
        },
        {
            "id": "hosting",
            "component": "hosting",
            "title": "Deploy Your LumiBot 24/7 in Seconds, Cheaper Than a Dedicated VPS",
            "cta": "Deploy My Bot \u2192",
            "href": "https://botspot.trade/agents?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_cloud&utm_content=hosting_card",
        },
        {
            "id": "comp",
            "component": "competition",
            "title": "Can You Beat Me at AI Trading This Week?",
            "cta": "Join Free Competition \u2192",
            "href": "https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=competition_card",
        },
        {
            "id": "footer",
            "component": "competition",
            "isFooter": True,
            "footerChallengeLink": True,
            "title": "Can You Beat Me at AI Trading This Week?",
            "cta": "Join Free Competition \u2192",
            "href": FOOTER_CHALLENGE_URL,
        },
        {
            "id": "custom_term_hosting",
            "component": "hosting",
            "title": "Custom Term Hosting Card",
            "cta": "Deploy \u2192",
            "href": "https://botspot.trade/agents?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_cloud&utm_content=hosting_card&utm_term=keep_me",
        },
    ]
    res = _run_telemetry({
        "url": "https://lumibot.lumiwealth.com/brokers.schwab.html",
        "bodyTheme": "dark",
        "innerWidth": 390,
        "innerHeight": 800,
        "scrollHeight": 2000,
        "scrollY": 600,
        "withRunInBotspot": True,
        "cards": cards,
        "extraLinks": [
            {"id": "body_hosting", "href": "https://botspot.trade/agents?utm_campaign=lumibot_cloud", "text": "Cloud"},
            {"id": "body_bootcamp", "href": "https://botspot.trade/courses/ai-trading-bootcamp?utm_content=body_bc", "text": "Bootcamp"},
            {"id": "ext_github", "href": "https://github.com/Lumiwealth/lumibot", "text": "GitHub"},
        ],
        "flags": {
            CHALLENGE_FLAG: "challenge",
            "lumibot_docs_run_in_botspot_v1": "button",
            "lumibot_docs_mcp_card_abc_v1": "full_power_mcp",
            "lumibot_docs_hosting_card_abc_v1": "easy_fast",
            "lumibot_docs_competition_card_abc_v1": "prize_grows",
        },
        "flagCallbacks": 1,
        "clickBeforeFlags": ["mcp_cta"],
        "clickAfterFlags": [
            "mcp_cta", "hosting_cta", "comp_cta", "footer_cta",
            "custom_term_hosting_cta", "ribbon_cta", "run_button",
            "sidebar_link", "body_hosting", "body_bootcamp", "ext_github",
        ],
    })

    # Click-time fallback BEFORE flags resolved must enrich bare /agents with MCP UTMs + utm_term.
    botspot_events = [e for e in res["events"] if e["name"] == "lumibot_docs_botspot_click"]
    before_mcp = botspot_events[0]["properties"]
    assert before_mcp["destination"] == "mcp"
    assert before_mcp["link_utm_source"] == "documentation"
    assert before_mcp["link_utm_medium"] == "docs"
    assert before_mcp["link_utm_campaign"] == "lumibot_mcp"
    assert before_mcp["link_utm_content"] == "mcp_card"
    assert before_mcp["link_utm_term"] == "brokers.schwab"
    assert before_mcp["placement"] == "inline_card"
    assert before_mcp["page_slug"] == "brokers.schwab"
    assert before_mcp["theme_mode"] == "dark"
    assert before_mcp["viewport_bucket"] == "mobile"
    assert before_mcp["scroll_depth_pct"] == 50

    # After flags resolve, verify Hosting vs MCP destination split, headlines, placements, and preserved footer #684550.
    by_content = {}
    for ev in botspot_events[1:]:
        p = ev["properties"]
        key = (p["placement"], p["destination"], p["link_utm_content"], p["link_utm_term"])
        by_content[key] = ev

    # sendBeacon transport on ALL outbound click events; 2-arg call preserved on pageview!
    pageview = next(e for e in res["events"] if e["name"] == "lumibot_docs_pageview")
    assert pageview["argCount"] == 2
    assert pageview["options"] is None

    for ev in botspot_events:
        assert ev["options"] == {"transport": "sendBeacon"}
    run_click = next(e for e in res["events"] if e["name"] == "lumibot_docs_run_in_botspot_click")
    assert run_click["options"] == {"transport": "sendBeacon"}
    ext_click = next(e for e in res["events"] if e["name"] == "lumibot_docs_outbound_click")
    assert ext_click["options"] == {"transport": "sendBeacon"}

    # MCP card after flag swap
    mcp_ev = by_content[("inline_card", "mcp", "mcp_card", "brokers.schwab")]["properties"]
    assert mcp_ev["ab_component"] == "mcp"
    assert mcp_ev["ab_variant"] == "full_power_mcp"
    assert mcp_ev["card_headline"] == "Get the full power of LumiBot inside your AI agent with BotSpot MCP"
    assert "utm_term=brokers.schwab" in res["hrefs"]["mcp_cta"]
    assert "utm_campaign=lumibot_mcp" in res["hrefs"]["mcp_cta"]
    assert "utm_exp_flag=lumibot_docs_mcp_card_abc_v1" in res["hrefs"]["mcp_cta"]

    # Hosting card MUST classify as "hosting" (never "mcp"!)
    host_ev = by_content[("inline_card", "hosting", "hosting_card", "brokers.schwab")]["properties"]
    assert host_ev["ab_component"] == "hosting"
    assert host_ev["ab_variant"] == "easy_fast"
    assert host_ev["card_headline"] == "The Fastest, Easiest Way to Run LumiBot Strategies 24/7"
    assert host_ev["link_utm_campaign"] == "lumibot_cloud"
    assert "utm_term=brokers.schwab" in res["hrefs"]["hosting_cta"]

    # Existing utm_term must never be overwritten
    assert "utm_term=keep_me" in res["hrefs"]["custom_term_hosting_cta"]

    # Footer card preserves #684550 utm_exp_flag/arm AND stamps utm_term + placement=site_footer
    footer_ev = by_content[("site_footer", "challenge", "every_page_note_challenge", "brokers.schwab")]["properties"]
    assert footer_ev["ab_component"] == "competition"
    assert footer_ev["card_headline"] == "Beat the Creator of LumiBot and Win $50 Cash"
    assert "utm_exp_flag=lumibot_docs_challenge_ab_v1" in res["hrefs"]["footer_cta"]
    assert "utm_exp_arm=challenge" in res["hrefs"]["footer_cta"]
    assert "utm_term=brokers.schwab" in res["hrefs"]["footer_cta"]

    # All other placements: top_ribbon, run_in_botspot, sidebar, body_link (hosting & challenge/bootcamp)
    assert ("top_ribbon", "challenge", "top_ribbon", "") in by_content
    assert ("run_in_botspot", "marketplace", "run_in_botspot_button", "") in by_content
    assert ("sidebar", "mcp", "sidebar_build_bots", "") in by_content
    assert ("body_link", "hosting", "", "") in by_content


def test_promo_impression_viewability_dwell_and_single_fire_dedup():
    res = _run_telemetry({
        "url": "https://lumibot.lumiwealth.com/",
        "prefersDark": False,
        "innerWidth": 900,
        "innerHeight": 800,
        "scrollHeight": 2000,
        "scrollY": 1200,
        "cards": [
            {
                "id": "mcp",
                "component": "mcp",
                "title": "Give your LumiBot agents superpowers",
                "cta": "Connect Free MCP \u2192",
                "href": "https://botspot.trade/agents",
            },
            {
                "id": "footer",
                "component": "competition",
                "isFooter": True,
                "footerChallengeLink": True,
                "title": "Can You Beat Me at AI Trading This Week?",
                "cta": "Join Free Competition \u2192",
                "href": FOOTER_CHALLENGE_URL,
            },
        ],
        "flags": {
            CHALLENGE_FLAG: "challenge",
            "lumibot_docs_mcp_card_abc_v1": "free_data_claude_codex",
            "lumibot_docs_competition_card_abc_v1": "watch_and_win",
        },
        "flagCallbacks": 1,
        "ioSteps": [
            # Below 50% threshold -> must NOT fire even after 1000ms
            {"target": "mcp_card", "isIntersecting": True, "ratio": 0.4},
            {"advanceMs": 1000},
            # Above 50% for only 300ms then scrolled out -> must cancel timer and NOT fire
            {"target": "mcp_card", "isIntersecting": True, "ratio": 0.75},
            {"advanceMs": 300},
            {"target": "mcp_card", "isIntersecting": False, "ratio": 0.1},
            {"advanceMs": 1000},
            # Now stays >= 50% for 500ms -> MUST fire once
            {"target": "mcp_card", "isIntersecting": True, "ratio": 0.5},
            {"advanceMs": 500},
            # Re-entering viewport later -> MUST NOT fire a second time
            {"target": "mcp_card", "isIntersecting": False, "ratio": 0.0},
            {"target": "mcp_card", "isIntersecting": True, "ratio": 1.0},
            {"advanceMs": 1000},
            # Also fire footer, top_ribbon, and 3-ways cards (.lumibot-way-card and .lumibot-three-ways-card)
            {"target": "footer_card", "isIntersecting": True, "ratio": 0.8},
            {"target": "ribbon", "isIntersecting": True, "ratio": 1.0},
            {"target": "way_ai", "isIntersecting": True, "ratio": 0.9},
            {"target": "way_hybrid", "isIntersecting": True, "ratio": 0.9},
            {"advanceMs": 500},
        ],
    })
    assert res["hasObserveHelper"] is True
    impressions = [e["properties"] for e in res["events"] if e["name"] == "lumibot_docs_promo_impression"]
    assert len(impressions) == 5

    by_comp_place = {(p["ab_component"], p["placement"], p["card_headline"]): p for p in impressions}
    mcp = by_comp_place[("mcp", "inline_card", "Add Free Market Data, Cloud Backtests & Broker Linking to Claude, Codex & Antigravity")]
    assert mcp["ab_flag"] == "lumibot_docs_mcp_card_abc_v1"
    assert mcp["ab_variant"] == "free_data_claude_codex"
    assert mcp["card_cta"] == "Add Free MCP Tools \u2192"
    assert mcp["page_slug"] == "index"
    assert mcp["theme_mode"] == "light"
    assert mcp["viewport_bucket"] == "tablet"
    assert mcp["scroll_depth_pct"] == 100

    footer = by_comp_place[("competition", "site_footer", "Watch Me Trade With AI Live, Then Beat Me for $50")]
    assert footer["ab_flag"] == "lumibot_docs_competition_card_abc_v1"
    assert footer["ab_variant"] == "watch_and_win"
    assert footer["card_cta"] == "Claim Your Free Spot \u2192"

    ribbon = next(p for p in impressions if p["ab_component"] == "top_ribbon")
    assert ribbon["placement"] == "top_ribbon"
    assert ribbon["ab_flag"] == CHALLENGE_FLAG
    assert ribbon["ab_variant"] == "challenge"
    assert ribbon["card_headline"] == "Beat Rob in the Free Weekly AI Trading Competition"

    three_ways = [p for p in impressions if p["ab_component"] == "three_ways"]
    assert len(three_ways) == 2
    assert {p["placement"] for p in three_ways} == {"three_ways_grid"}
    assert {p["card_headline"] for p in three_ways} == {"AI-native strategies", "Hybrid strategies"}


def test_three_ways_visual_cards_track_all_three_start_routes():
    res = _run_telemetry({
        "url": "https://lumibot.lumiwealth.com/index.html",
        "cards": [],
        "flags": {},
        "flagCallbacks": 0,
        "clickAfterFlags": ["way_ai", "way_python", "way_hybrid"],
    })
    start_routes = [
        e["properties"]["route"]
        for e in res["events"]
        if e["name"] == "lumibot_docs_start_click"
    ]
    assert start_routes == ["ai_native", "python_backtest", "hybrid"]


def test_readme_every_botspot_link_has_distinct_utm_content():
    import html
    from urllib.parse import parse_qs, urlparse

    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    urls = [html.unescape(u) for u in re.findall(r'https://botspot\.trade[^\s<>"\)]+', readme)]
    assert urls, "expected botspot.trade links in README.md"
    seen = []
    for url in urls:
        qs = parse_qs(urlparse(url).query)
        for key in ("utm_source", "utm_medium", "utm_campaign", "utm_content"):
            assert qs.get(key) and qs[key][0], f"Missing {key} on README link: {url}"
        seen.append(qs["utm_content"][0])
    assert len(seen) == len(set(seen)), f"Duplicate utm_content values in README.md: {seen}"
    expected_new = {
        "top_mcp_free",  # Restored above-the-fold BotSpot MCP callout in README.md.
        "readme_top_competition",
        "readme_competition_card_cta",
        "readme_competition_card_art",
        "readme_mcp_card_cta",
        "readme_mcp_card_art",
        "readme_hosting_card_cta",
        "readme_hosting_card_art",
        "readme_fundamentals_link",
    }
    assert expected_new.issubset(set(seen)), expected_new - set(seen)


def test_footer_cloud_link_not_attributed_to_competition_and_dwell_resets_on_variant_change_or_hidden():
    """Verify CodeRabbit telemetry integrity fixes:
    1. Footer secondary Cloud CTA classifies as hosting (not competition/mcp) and omits competition attribution.
    2. Impression dwell timer resets when displayed variant changes or tab hides.
    3. Mobile ribbon (<=760px) records only visible mobile CTA/headline copy on impressions and clicks;
       desktop (>760px) records desktop copy.
    4. Combined local preview (?challenge_ab=challenge&competition_ab=watch_and_win) keeps #684550 footer tags.
    """
    conf = (ROOT / "docsrc" / "conf.py").read_text(encoding="utf-8")
    assert 'data-footer-cloud-link="1"' in conf
    assert "utm_campaign=lumibot_cloud&amp;utm_content=every_page_note_hosting" in conf

    harness = r"""
    const fs = require("fs");
    const vm = require("vm");
    const code = fs.readFileSync(process.argv[1], "utf8");
    const widthArg = Number(process.argv[2] || "390");
    const captured = [];
    const clickListeners = [];
    const visListeners = [];
    let nextTimerId = 1;
    const activeTimers = new Map();
    let observerCb = null;

    class FakeEl {
      constructor(tag, classes = [], attrs = {}, text = "") {
        this.tagName = tag.toUpperCase();
        this.className = classes.join(" ");
        this.attrs = Object.assign({}, attrs);
        this.textContent = text;
        this.children = [];
        this.parentNode = null;
        this.href = attrs.href || "";
      }
      appendChild(c) { c.parentNode = this; this.children.push(c); return c; }
      getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
      setAttribute(k, v) { this.attrs[k] = String(v); if (k === "href") this.href = String(v); }
      matches(sel) {
        if (sel.startsWith(".")) return this.className.split(/\s+/).includes(sel.slice(1));
        const tagContains = sel.match(/^([a-zA-Z0-9_-]+)\[([^=\]]+)\*="([^"]+)"\]$/);
        if (tagContains) return this.tagName === tagContains[1].toUpperCase() && String(this.getAttribute(tagContains[2]) || this[tagContains[2]] || "").includes(tagContains[3]);
        const tagAttr = sel.match(/^([a-zA-Z0-9_-]+)\[([^=\]]+)\]$/);
        if (tagAttr) return this.tagName === tagAttr[1].toUpperCase() && (this.getAttribute(tagAttr[2]) !== null || Boolean(this[tagAttr[2]]));
        const eq = sel.match(/^\[([^=\]]+)="([^"]+)"\]$/);
        if (eq) return this.getAttribute(eq[1]) === eq[2];
        const bare = sel.match(/^\[([^=\]]+)\]$/);
        if (bare) return this.getAttribute(bare[1]) !== null;
        return this.tagName === sel.toUpperCase();
      }
      closest(sel) {
        let cur = this;
        while (cur) { if (cur.matches(sel)) return cur; cur = cur.parentNode; }
        return null;
      }
      querySelectorAll(sel) {
        const out = [];
        const walk = (n) => {
          for (const ch of n.children) { if (ch.matches(sel)) out.push(ch); walk(ch); }
        };
        walk(this);
        return out;
      }
      querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
    }

    const body = new FakeEl("body", [], { "data-theme": "dark" });
    const footerCard = body.appendChild(new FakeEl("div", ["lumibot-site-note", "lumibot-ab-competition"], { "data-ab-component": "competition" }));
    footerCard.appendChild(new FakeEl("h3", ["lumibot-site-note-title"], { "data-ab-field": "title" }, "Can You Beat Me?"));
    const footerCloud = footerCard.appendChild(new FakeEl("a", ["lumibot-site-note-btn-secondary"], {
      "data-footer-cloud-link": "1",
      href: "https://botspot.trade/agents?utm_source=lumibot_docs&utm_medium=page_footer&utm_campaign=lumibot_cloud&utm_content=every_page_note_hosting",
    }, "Explore BotSpot Cloud"));
    footerCloud.hostname = "botspot.trade";
    footerCloud.pathname = "/agents";
    footerCloud.search = "?utm_source=lumibot_docs&utm_medium=page_footer&utm_campaign=lumibot_cloud&utm_content=every_page_note_hosting";

    const ribbon = body.appendChild(new FakeEl("div", ["lumibot-challenge-ribbon"], { "data-experiment-arm": "challenge", "data-ribbon-copy-variant": "creator_duel" }));
    ribbon.appendChild(new FakeEl("span", ["lumibot-challenge-ribbon-copy-desktop"], {}, "Desktop Headline"));
    ribbon.appendChild(new FakeEl("span", ["lumibot-challenge-ribbon-copy-mobile"], {}, "Mobile Headline"));
    const ribbonCta = ribbon.appendChild(new FakeEl("a", ["lumibot-challenge-ribbon-cta"], { "data-ribbon-link": "1", href: "https://botspot.trade/challenges" }, "Desktop CTA Mobile CTA"));
    ribbonCta.appendChild(new FakeEl("span", ["lumibot-challenge-ribbon-cta-desktop"], {}, "Desktop CTA"));
    ribbonCta.appendChild(new FakeEl("span", ["lumibot-challenge-ribbon-cta-mobile"], {}, "Mobile CTA"));
    ribbonCta.hostname = "botspot.trade";
    ribbonCta.pathname = "/challenges";
    ribbonCta.search = "";

    let flagCb = null;
    const posthogStub = {
      init(k, opts) { opts.loaded(this); },
      register() {},
      capture(name, props, opts) { captured.push({ name, props, opts: opts || null }); },
      onFeatureFlags(cb) { flagCb = cb; },
      getFeatureFlag(flag) {
        if (flag === "lumibot_docs_competition_card_abc_v1") return "watch_and_win";
        return undefined;
      },
    };

    const doc = {
      title: "Schwab",
      referrer: "",
      hidden: false,
      readyState: "complete",
      body,
      head: { appendChild(s) { if (s.onload) s.onload(); } },
      documentElement: { scrollHeight: 2000 },
      createElement(tag) { return new FakeEl(tag); },
      querySelectorAll(sel) { return body.querySelectorAll(sel); },
      querySelector(sel) { return body.querySelector(sel); },
      addEventListener(ev, fn) {
        if (ev === "click") clickListeners.push(fn);
        if (ev === "visibilitychange") visListeners.push(fn);
      },
    };
    const win = {
      location: { hostname: "lumibot.lumiwealth.com", pathname: "/brokers.schwab.html", search: "" },
      innerWidth: widthArg,
      innerHeight: 844,
      scrollY: 100,
      posthog: posthogStub,
      URL,
      URLSearchParams,
      IntersectionObserver: function (cb) {
        observerCb = cb;
        return { observe() {}, unobserve() {} };
      },
      setTimeout(fn, ms) { const id = nextTimerId++; activeTimers.set(id, { fn, ms }); return id; },
      clearTimeout(id) { activeTimers.delete(id); },
    };
    const ctx = vm.createContext({ window: win, document: doc, URL, URLSearchParams, console });
    vm.runInContext(code, ctx);

    observerCb([{ target: footerCard, isIntersecting: true, intersectionRatio: 0.8 }]);
    const firstTimerCount = activeTimers.size;
    flagCb();
    const timerAfterVariantSwap = Array.from(activeTimers.keys());

    doc.hidden = true;
    visListeners.forEach((fn) => fn());
    const timersWhileHidden = activeTimers.size;

    doc.hidden = false;
    visListeners.forEach((fn) => fn());
    const timersAfterReturn = activeTimers.size;
    Array.from(activeTimers.values()).forEach((t) => t.fn());

    clickListeners.forEach((fn) => fn({ target: footerCloud }));
    clickListeners.forEach((fn) => fn({ target: ribbonCta }));

    observerCb([{ target: ribbon, isIntersecting: true, intersectionRatio: 1.0 }]);
    Array.from(activeTimers.values()).forEach((t) => t.fn());

    console.log(JSON.stringify({
      firstTimerCount,
      timerResetOnVariantChange: timerAfterVariantSwap.length === 1 && timerAfterVariantSwap[0] > 1,
      timersWhileHidden,
      timersAfterReturn,
      captured,
    }));
    """
    proc = subprocess.run(
        ["node", "-e", harness, str(ROOT / "docsrc" / "_html" / "posthog.js"), "390"],
        capture_output=True, text=True, check=True,
    )
    data = json.loads(proc.stdout)
    assert data["firstTimerCount"] == 1
    assert data["timerResetOnVariantChange"] is True
    assert data["timersWhileHidden"] == 0
    assert data["timersAfterReturn"] == 1

    impressions = [e["props"] for e in data["captured"] if e["name"] == "lumibot_docs_promo_impression"]
    comp_imp = next(p for p in impressions if p["ab_component"] == "competition")
    assert comp_imp["ab_variant"] == "watch_and_win"
    ribbon_imp = next(p for p in impressions if p["ab_component"] == "top_ribbon")
    assert ribbon_imp["card_headline"] == "Mobile Headline"
    assert ribbon_imp["card_cta"] == "Mobile CTA"

    clicks = [e for e in data["captured"] if e["name"] == "lumibot_docs_botspot_click"]
    cloud_click = next(e["props"] for e in clicks if e["props"]["link_path"] == "/agents")
    assert cloud_click["destination"] == "hosting"
    assert cloud_click["placement"] == "site_footer"
    assert cloud_click["link_utm_campaign"] == "lumibot_cloud"
    assert cloud_click["link_utm_content"] == "every_page_note_hosting"
    assert "ab_component" not in cloud_click
    assert "ab_variant" not in cloud_click
    assert cloud_click["card_headline"] == ""

    ribbon_click = next(e["props"] for e in clicks if e["props"]["placement"] == "top_ribbon")
    assert ribbon_click["link_text"] == "Mobile CTA"
    assert ribbon_click["card_headline"] == "Mobile Headline"

    # Desktop width (>760px) must record desktop ribbon headline and CTA.
    proc_desktop = subprocess.run(
        ["node", "-e", harness, str(ROOT / "docsrc" / "_html" / "posthog.js"), "1280"],
        capture_output=True, text=True, check=True,
    )
    desktop_data = json.loads(proc_desktop.stdout)
    desktop_ribbon_imp = next(
        e["props"] for e in desktop_data["captured"]
        if e["name"] == "lumibot_docs_promo_impression" and e["props"]["ab_component"] == "top_ribbon"
    )
    assert desktop_ribbon_imp["card_headline"] == "Desktop Headline"
    assert desktop_ribbon_imp["card_cta"] == "Desktop CTA"
    desktop_ribbon_click = next(
        e["props"] for e in desktop_data["captured"]
        if e["name"] == "lumibot_docs_botspot_click" and e["props"]["placement"] == "top_ribbon"
    )
    assert desktop_ribbon_click["link_text"] == "Desktop CTA"
    assert desktop_ribbon_click["card_headline"] == "Desktop Headline"

    # Combined local preview (?challenge_ab=challenge&competition_ab=watch_and_win) must preserve #684550 footer tags.
    preview_harness = r"""
    const fs = require("fs");
    const vm = require("vm");
    const code = fs.readFileSync(process.argv[1], "utf8");
    class FakeEl {
      constructor(tag, classes = [], attrs = {}, text = "") {
        this.tagName = tag.toUpperCase();
        this.className = classes.join(" ");
        this.attrs = Object.assign({}, attrs);
        this.textContent = text;
        this.children = [];
        this.parentNode = null;
        this.href = attrs.href || "";
      }
      appendChild(c) { c.parentNode = this; this.children.push(c); return c; }
      insertBefore(c, ref) { c.parentNode = this; this.children.unshift(c); return c; }
      getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
      setAttribute(k, v) { this.attrs[k] = String(v); if (k === "href") this.href = String(v); }
      matches(sel) {
        if (sel.startsWith(".")) return this.className.split(/\s+/).includes(sel.slice(1));
        const tagContains = sel.match(/^([a-zA-Z0-9_-]+)\[([^=\]]+)\*="([^"]+)"\]$/);
        if (tagContains) return this.tagName === tagContains[1].toUpperCase() && String(this.getAttribute(tagContains[2]) || this[tagContains[2]] || "").includes(tagContains[3]);
        const tagAttr = sel.match(/^([a-zA-Z0-9_-]+)\[([^=\]]+)\]$/);
        if (tagAttr) return this.tagName === tagAttr[1].toUpperCase() && (this.getAttribute(tagAttr[2]) !== null || Boolean(this[tagAttr[2]]));
        const eq = sel.match(/^\[([^=\]]+)="([^"]+)"\]$/);
        if (eq) return this.getAttribute(eq[1]) === eq[2];
        const bare = sel.match(/^\[([^=\]]+)\]$/);
        if (bare) return this.getAttribute(bare[1]) !== null;
        return this.tagName === sel.toUpperCase();
      }
      querySelectorAll(sel) {
        const out = [];
        const walk = (n) => {
          for (const ch of n.children) { if (ch.matches(sel)) out.push(ch); walk(ch); }
        };
        walk(this);
        return out;
      }
      querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
    }
    const body = new FakeEl("body");
    const footer = body.appendChild(new FakeEl("div", ["lumibot-site-note", "lumibot-ab-competition"], { "data-ab-component": "competition" }));
    const title = footer.appendChild(new FakeEl("h3", [], { "data-ab-field": "title" }, "Original"));
    const cta = footer.appendChild(new FakeEl("a", [], {
      "data-footer-challenge-link": "1",
      "data-ab-field": "cta",
      href: "https://botspot.trade/challenges?utm_source=lumibot_docs&utm_medium=page_footer&utm_campaign=ai_trading_challenge&utm_content=every_page_note_challenge",
    }, "Join Free Competition"));
    const doc = {
      readyState: "complete",
      body,
      createElement(tag) { return new FakeEl(tag); },
      querySelectorAll(sel) { return body.querySelectorAll(sel); },
      querySelector(sel) { return body.querySelector(sel); },
      addEventListener() {},
    };
    const win = {
      location: { hostname: "localhost", pathname: "/brokers.schwab.html", search: "?challenge_ab=challenge&competition_ab=watch_and_win" },
      URL,
      URLSearchParams,
    };
    vm.runInContext(code, vm.createContext({ window: win, document: doc, URL, URLSearchParams }));
    console.log(JSON.stringify({ title: title.textContent, href: cta.href }));
    """
    proc_preview = subprocess.run(
        ["node", "-e", preview_harness, str(ROOT / "docsrc" / "_html" / "posthog.js")],
        capture_output=True, text=True, check=True,
    )
    preview = json.loads(proc_preview.stdout)
    assert preview["title"] == "Watch Me Trade With AI Live, Then Beat Me for $50"
    assert "utm_exp_flag=lumibot_docs_challenge_ab_v1" in preview["href"]
    assert "utm_exp_arm=challenge" in preview["href"]
    assert "utm_exp_flag=lumibot_docs_competition_card_abc_v1" not in preview["href"]
