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
TRAILER_SRC = "https://www.youtube-nocookie.com/embed/FitcOYOth4k?rel=0&modestbranding=1&playsinline=1"
CHALLENGE_REPLAY_SRC = "https://www.youtube.com/embed/iLnG8AQvjLM?autoplay=1&rel=0"
MCP_SETUP_URL = "https://botspot.trade/agents"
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
  const desktopCopy = inside.find((n) => n.matches('.lumibot-challenge-ribbon-copy-desktop'));
  const mobileCopy = inside.find((n) => n.matches('.lumibot-challenge-ribbon-copy-mobile'));
  const cta = inside.find((n) => n.matches('.lumibot-challenge-ribbon-cta'));
  const ctaDesktop = inside.find((n) => n.matches('.lumibot-challenge-ribbon-cta-desktop'));
  const ctaMobile = inside.find((n) => n.matches('.lumibot-challenge-ribbon-cta-mobile'));
  const closeBtn = inside.find((n) => n.matches('.lumibot-challenge-ribbon-close'));
  return {
    arm: el.getAttribute('data-experiment-arm'),
    badge: badge ? badge.textContent : null,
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
function placementOf(block) {
  if (callouts.length && block.previousSibling === callouts[0]) return 'after first callout';
  const next = block.nextSibling;
  if (next && next.tagName === 'SECTION') {
    const heading = next.childNodes.find((child) => child.nodeType === 1 && /^H[1-6]$/.test(child.tagName));
    return 'before section ' + (heading ? heading.textContent : '?');
  }
  if (!next && block.parentNode === article) return 'end of article';
  return 'elsewhere';
}
function describeTrailer(block) {
  const inside = elementsIn(block);
  const iframe = inside.find((el) => el.tagName === 'IFRAME');
  const posterBtn = inside.find((el) => el.matches('.lumibot-bootcamp-trailer-poster'));
  const posterImg = inside.find((el) => el.matches('.lumibot-bootcamp-trailer-poster-img'));
  const playPill = inside.find((el) => el.matches('.lumibot-bootcamp-trailer-play-pill'));
  const eyebrow = inside.find((el) => el.matches('.lumibot-bootcamp-trailer-eyebrow'));
  const heading = inside.find((el) => el.matches('.lumibot-bootcamp-trailer-title'));
  const paragraph = inside.find((el) => el.matches('.lumibot-bootcamp-trailer-text')) || inside.find((el) => el.tagName === 'P');
  const links = inside.filter((el) => el.tagName === 'A');
  let iframeAfterClick = null;
  if (posterBtn && scenario.clickTrailerPoster) {
    posterBtn.dispatchClick();
    const afterClick = elementsIn(block);
    const loaded = afterClick.find((el) => el.tagName === 'IFRAME');
    iframeAfterClick = loaded ? loaded.attributes : null;
  }
  return {
    placement: placementOf(block),
    insideArticle: elementsIn(article).includes(block),
    afterFirstCallout: callouts.length > 0 && block.previousSibling === callouts[0],
    videoId: block.getAttribute('data-video-id'),
    eyebrow: eyebrow ? eyebrow.textContent : null,
    title: heading ? heading.textContent : null,
    iframe: iframe ? iframe.attributes : null,
    iframeAfterClick,
    posterSrc: posterImg ? posterImg.getAttribute('src') : null,
    posterAlt: posterImg ? posterImg.getAttribute('alt') : null,
    playLabel: playPill ? playPill.textContent : null,
    text: paragraph ? paragraph.textContent : null,
    linkCount: links.length,
    linkText: links.length ? links[0].textContent : null,
    linkHref: links.length ? links[0].href : null,
    linkClass: links.length ? links[0].className : null,
  };
}

function click(element) {
  const link = new URL(element.href);
  link.textContent = element.textContent;
  link.closest = () => null;
  clickListeners.forEach((listener) => listener({target: {closest: () => link}}));
}
Object.values(authored).forEach(click);
calloutLinks.forEach(click);
trailers.forEach((block) => elementsIn(block).filter((el) => el.tagName === 'A').forEach(click));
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
  ribbons: ribbons.map(describeRibbon),
  trailers: trailers.map(describeTrailer),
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
                        dismissed_ribbon=False, dismiss_ribbon_click=False, click_trailer_poster=False):
    """Run posthog.js on a fake docs page; ``flags`` may be a list (one map per flag callback).

    By default every callout ends below an 800px viewport, so the trailer goes right after the first.
    """
    node = shutil.which("node")
    assert node, "Node.js is required for the documentation JavaScript contract test"
    scenario = {
        "url": f"{host}{path}",
        "flags": flags,
        "layout": DEFAULT_LAYOUT if layout is None else layout,
        "links": AUTHORED_LINKS,
        "flagCallbacks": flag_callbacks,
        "calloutBottom": callout_bottom,
        "innerHeight": inner_height,
        "dismissedRibbon": dismissed_ribbon,
        "dismissRibbonClick": dismiss_ribbon_click,
        "clickTrailerPoster": click_trailer_poster,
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
    assert result["trailers"] == []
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
    assert len(result["trailers"]) == 1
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


TRAILER_COPY = {
    "control": (
        "AI TRADING BOOTCAMP",
        "AI Trading Bootcamp Trailer",
        "Watch the AI Trading Bootcamp trailer and see how traders build, backtest, and deploy bots.",
        "See the Bootcamp",
        "https://botspot.trade/courses/ai-trading-bootcamp?utm_source=documentation&utm_medium=docs&utm_campaign=lumibot_ai_trading&utm_content=trailer",
        "bootcamp",
        "lumibot-bootcamp-trailer-poster.webp",
        "\u25b6 Watch Trailer",
        f"{TRAILER_SRC}&autoplay=1",
        "AI Trading Bootcamp trailer",
    ),
    "challenge": (
        "FREE WEEKLY AI TRADING CHALLENGE",
        "Watch Last Week's AI Trading Challenge Replay",
        "See how Rob Grzesik (creator of LumiBot) runs AI trading bots and backtests, then join next week's free 1-week AI Trading Competition (Win $50).",
        "Join Free",
        "https://botspot.trade/challenges?utm_source=lumibot_docs&utm_medium=docs_video_card&utm_campaign=ai_trading_challenge&utm_content=trailer",
        "challenge",
        "lumibot-challenge-replay-poster.jpg",
        "\u25b6 Watch Replay (53 min)",
        CHALLENGE_REPLAY_SRC,
        "AI Trading Challenge Replay: Codex Oil Dashboard, Bitcoin Paper Trade & Backtest",
    ),
}


@pytest.mark.parametrize("arm", ["control", "challenge"])
def test_trailer_shows_once_right_after_the_first_mcp_callout(arm):
    (
        eyebrow,
        heading,
        text,
        link_text,
        link_with_utm,
        destination,
        poster_file,
        play_label,
        embed_src,
        iframe_title,
    ) = TRAILER_COPY[arm]
    assert (DOCSRC / "_html" / poster_file).is_file(), f"missing local static poster {poster_file}"
    result = run_docs_experiment(
        {CHALLENGE_FLAG: arm, DESTINATION_FLAG: "test"},
        path="/index.html",
        flag_callbacks=2,
        click_trailer_poster=True,
    )

    assert len(result["trailers"]) == 1, "one trailer per page, even when flags load twice"
    trailer = result["trailers"][0]
    assert trailer["afterFirstCallout"]
    assert trailer["eyebrow"] == eyebrow
    assert trailer["title"] == heading
    # Click-to-play local poster renders immediately (never a blank iframe box).
    assert trailer["iframe"] is None
    assert trailer["posterSrc"] == f"_static/{poster_file}"
    assert trailer["posterAlt"]
    assert trailer["playLabel"] == play_label
    # Clicking Play swaps in the real embeddable YouTube autoplay iframe cleanly.
    iframe = trailer["iframeAfterClick"]
    assert iframe is not None
    assert iframe["src"] == embed_src
    assert iframe["title"] == iframe_title
    assert "allowfullscreen" in iframe
    assert trailer["text"] == text
    assert trailer["linkCount"] == 1
    assert trailer["linkText"] == link_text
    assert "lumibot-bootcamp-trailer-cta" in (trailer["linkClass"] or "").split()
    assert trailer["linkHref"] == tagged(link_with_utm, CHALLENGE_FLAG, arm)
    for copy_piece in (eyebrow, heading, trailer["text"], trailer["linkText"]):
        assert chr(0x2014) not in copy_piece and chr(0x2013) not in copy_piece  # no em/en dashes
        assert "self-paced" not in copy_piece.lower() and "no pressure" not in copy_piece.lower()

    trailer_clicks = [c for c in result["clicks"] if c["utmContent"] == "trailer"]
    assert [(c["destination"], c["flag"], c["arm"]) for c in trailer_clicks] == [
        (destination, CHALLENGE_FLAG, arm)]


@pytest.mark.parametrize(
    "path, expected_video_id, expected_poster, expected_utm_content, has_callout",
    [
        ("/index.html", "iLnG8AQvjLM", "lumibot-challenge-replay-poster.jpg", "trailer", True),
        ("/backtesting.html", "iLnG8AQvjLM", "lumibot-challenge-replay-poster.jpg", "trailer_backtesting", True),
        ("/examples.html", "iLnG8AQvjLM", "lumibot-challenge-replay-poster.jpg", "trailer_examples", False),
        ("/brokers.schwab.html", "oBj86S5perc", "lumibot-video-brokers.jpg", "trailer_brokers_schwab", True),
        ("/deployment.html", "oBj86S5perc", "lumibot-video-brokers.jpg", "trailer_deployment", False),
        ("/strategy_run_modes.html", "oBj86S5perc", "lumibot-video-brokers.jpg", "trailer_strategy_run_modes", False),
        ("/botspot_mcp.html", "AUhMDgN77RU", "lumibot-video-mcp.jpg", "trailer_botspot_mcp", False),
        ("/claude_code_codex_cursor.html", "AUhMDgN77RU", "lumibot-video-mcp.jpg", "trailer_claude_code_codex_cursor", True),
        ("/agents.html", "agMDMZWOhvk", "lumibot-video-agents.jpg", "trailer_agents", True),
        ("/agents_quickstart.html", "agMDMZWOhvk", "lumibot-video-agents.jpg", "trailer_agents_quickstart", True),
        ("/agents_example_insider_trading_bot.html", "agMDMZWOhvk", "lumibot-video-agents.jpg", "trailer_agents_example_insider_trading_bot", False),
        ("/agents_example_0dte_options_ai_trading_bot.html", "1s6BzabzdLw", "lumibot-video-options.jpg", "trailer_agents_example_0dte_options_ai_trading_bot", False),
        ("/brokers.ccxt.okx.html", "HOUgo2ase2M", "lumibot-video-crypto.jpg", "trailer_brokers_ccxt_okx", True),
    ],
)
def test_challenge_arm_mounts_topic_matched_videos_across_expanded_pages(
    path, expected_video_id, expected_poster, expected_utm_content, has_callout
):
    assert (DOCSRC / "_html" / expected_poster).is_file(), f"missing poster {expected_poster}"
    layout = DEFAULT_LAYOUT if has_callout else [*AUTHORED_LINKS, subsection("h2", "Below Fold", 1500)]
    result = run_docs_experiment(
        {CHALLENGE_FLAG: "challenge"},
        path=path,
        layout=layout,
        click_trailer_poster=True,
    )
    assert len(result["trailers"]) == 1, f"expected 1 challenge video card on {path}"
    trailer = result["trailers"][0]
    assert trailer["videoId"] == expected_video_id
    assert trailer["posterSrc"] == f"_static/{expected_poster}"
    assert trailer["iframeAfterClick"]["src"] == f"https://www.youtube.com/embed/{expected_video_id}?autoplay=1&rel=0"
    assert trailer["linkText"] == "Join Free"
    assert f"utm_content={expected_utm_content}&utm_exp_flag={CHALLENGE_FLAG}&utm_exp_arm=challenge" in trailer["linkHref"]
    assert chr(0x2014) not in trailer["title"] and chr(0x2013) not in trailer["title"]
    assert chr(0x2014) not in trailer["text"] and chr(0x2013) not in trailer["text"]
    banned_phrase = " ".join(("live", "build"))
    assert banned_phrase not in trailer["text"].lower()
    assert banned_phrase not in trailer["title"].lower()

    # Control arm must stay untouched (no expanded injection on non-callout non-example pages).
    if not has_callout and not path.startswith("/agents_example_"):
        control = run_docs_experiment({CHALLENGE_FLAG: "control"}, path=path, layout=layout)
        assert control["trailers"] == []


def test_challenge_ribbon_shows_only_in_challenge_arm_and_is_dismissible():
    challenge = run_docs_experiment({CHALLENGE_FLAG: "challenge"}, flag_callbacks=2)
    assert len(challenge["ribbons"]) == 1
    ribbon = challenge["ribbons"][0]
    assert ribbon["arm"] == "challenge"
    assert ribbon["atTopOfBody"] is True
    assert ribbon["badge"] == "WIN $50"
    assert ribbon["desktopCopy"] == "Free 1-Week AI Trading Competition \u00b7 Beat Rob with AI \u00b7 Thu 8 PM ET"
    assert ribbon["mobileCopy"] == "AI Trading Competition"
    assert ribbon["ctaDesktop"] == "Join Free"
    assert ribbon["ctaMobile"] == "Join Free"
    assert ribbon["ctaHref"] == (
        "https://botspot.trade/challenges?utm_source=documentation&utm_medium=docs_ribbon"
        "&utm_campaign=lumibot_ai_trading&utm_content=top_ribbon"
        "&utm_exp_flag=lumibot_docs_challenge_ab_v1&utm_exp_arm=challenge"
    )
    assert ribbon["hasClose"] is True
    banned_tokens = (" ".join(("live", "build")), " ".join(("free", "live")))
    for piece in (ribbon["badge"], ribbon["desktopCopy"], ribbon["mobileCopy"], ribbon["ctaDesktop"], ribbon["ctaMobile"]):
        assert chr(0x2014) not in piece and chr(0x2013) not in piece
        assert " - " not in piece
        for token in banned_tokens:
            assert token not in piece.lower()

    ribbon_clicks = [c for c in challenge["clicks"] if c["utmContent"] == "top_ribbon"]
    assert [(c["destination"], c["flag"], c["arm"]) for c in ribbon_clicks] == [
        ("challenge", CHALLENGE_FLAG, "challenge")
    ]

    # Clicking dismiss removes the ribbon and remembers dismissal in storage.
    dismissed = run_docs_experiment({CHALLENGE_FLAG: "challenge"}, dismiss_ribbon_click=True)
    assert dismissed["ribbons"] == []
    assert dismissed["storage"].get("lumibot_challenge_ribbon_dismissed_v1") == "1"

    # A return load with dismissal already stored skips the ribbon while keeping the trailer card.
    reloaded = run_docs_experiment({CHALLENGE_FLAG: "challenge"}, dismissed_ribbon=True)
    assert reloaded["ribbons"] == []
    assert len(reloaded["trailers"]) == 1

    # Switching from challenge to control removes the ribbon.
    switched_back = run_docs_experiment([{CHALLENGE_FLAG: "challenge"}, {CHALLENGE_FLAG: "control"}])
    assert switched_back["ribbons"] == []


def test_trailer_needs_the_challenge_flag_and_a_callout_or_ai_example_page():
    assert run_docs_experiment({DESTINATION_FLAG: "test"})["trailers"] == []
    assert run_docs_experiment({DESTINATION_FLAG: "control"})["trailers"] == []

    no_callout = run_docs_experiment(
        {CHALLENGE_FLAG: "challenge"}, layout=[*AUTHORED_LINKS, subsection("h2", "Below", 1500)],
        callout_bottom=500)
    assert no_callout["trailers"] == []
    assert no_callout["links"]["sales"].startswith("https://botspot.trade/agents?")
    assert no_callout["links"]["bootcamp"].startswith("https://botspot.trade/challenges?")

    # AI example pages without an MCP callout still get the Challenge card at the end of the article.
    ai_example = run_docs_experiment(
        {CHALLENGE_FLAG: "challenge"},
        path="/agents_example_nancy_pelosi_trading_bot.html",
        layout=[*AUTHORED_LINKS, subsection("h2", "Good to know", 1500)],
    )
    assert len(ai_example["trailers"]) == 1
    assert ai_example["trailers"][0]["placement"] == "end of article"
    assert ai_example["trailers"][0]["insideArticle"] is True

    # If the arm ever changes on a flag refresh, the copy follows it and stays single.
    switched = run_docs_experiment([{CHALLENGE_FLAG: "control"}, {CHALLENGE_FLAG: "challenge"}])
    assert [t["linkText"] for t in switched["trailers"]] == ["Join Free"]


def test_local_preview_query_params_work_only_on_localhost_without_posthog():
    local = run_docs_experiment(
        {},
        host="http://127.0.0.1:8765",
        path="/index.html?challenge_ab=challenge",
        flag_callbacks=0,
    )
    assert local["flagCalls"] == []
    assert local["clicks"] == []
    assert len(local["ribbons"]) == 1
    assert len(local["trailers"]) == 1
    assert local["trailers"][0]["linkText"] == "Join Free"

    # On production host, query params never override missing PostHog flags.
    prod = run_docs_experiment(
        {},
        host="https://lumibot.lumiwealth.com",
        path="/index.html?challenge_ab=challenge",
    )
    assert prod["ribbons"] == []
    assert prod["trailers"] == []


@pytest.mark.parametrize(
    "callout_bottom, layout, expected",
    [
        # 1. The callout ends below the viewport: right after it.
        (900, ["callout", subsection("h2", "Setup", 1500), "sales"], "after first callout"),
        # 2. The callout is visible: before the first h2 below the viewport. Visible
        #    headings are skipped, and so are h3s when the page has h2s.
        (500, ["callout", subsection("h2", "Visible", 600), subsection("h3", "Small", 900), "sales",
               subsection("h2", "Below", 1200), subsection("h2", "Later", 2000)], "before section Below"),
        # 2b. A page with no h2 uses its h3s.
        (500, ["callout", subsection("h3", "Visible", 600), subsection("h3", "Below", 1000)],
         "before section Below"),
        # 3. No such heading below the viewport: end of the article, before the footer.
        (500, ["callout", subsection("h2", "Visible", 600), subsection("h3", "Below but h3", 1500)],
         "end of article"),
    ],
    ids=["callout-below-viewport", "first-h2-below-viewport", "h3-when-no-h2", "end-of-article"],
)
def test_trailer_never_moves_what_the_reader_can_see(callout_bottom, layout, expected):
    result = run_docs_experiment(
        {CHALLENGE_FLAG: "challenge", DESTINATION_FLAG: "test"}, layout=layout,
        callout_bottom=callout_bottom, inner_height=800, flag_callbacks=2)
    assert [t["placement"] for t in result["trailers"]] == [expected]
    assert result["trailers"][0]["insideArticle"]


def test_trailer_styles_use_docs_theme_variables():
    css = CUSTOM_CSS.read_text(encoding="utf-8")
    block = re.search(r"\.lumibot-bootcamp-trailer\s*\{([^}]*)\}", css)
    assert block, "custom.css must style the injected trailer"
    assert "max-width: 720px" in block.group(1)
    assert "var(--color-background-secondary)" in block.group(1)
    assert "var(--color-background-border)" in block.group(1)
    frame = re.search(r"\.lumibot-bootcamp-trailer-frame\s*\{([^}]*)\}", css)
    assert frame and "var(--color-background-" in frame.group(1)
    cta = re.search(r"\.lumibot-bootcamp-trailer-cta[^{]*\{([^}]*)\}", css)
    assert cta and "#f59e0b" in cta.group(1) and "#08111f" in cta.group(1)
    ribbon = re.search(r"\.lumibot-challenge-ribbon\s*\{([^}]*)\}", css)
    assert ribbon and "var(--color-background-secondary)" in ribbon.group(1)
    assert "var(--color-background-border)" in ribbon.group(1)
    assert "var(--color-foreground-primary)" in ribbon.group(1)
    ribbon_badge = re.search(r"\.lumibot-challenge-ribbon-badge\s*\{([^}]*)\}", css)
    assert ribbon_badge and "#f59e0b" in ribbon_badge.group(1) and "#08111f" in ribbon_badge.group(1)
    for forbidden_rust in ("#c2410c", "#ea580c", "#9a3412"):
        assert forbidden_rust not in css.lower()
