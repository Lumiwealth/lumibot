"""Tests for LumiBot multi-engine SEO links, broker titles, and PostHog destination A/B routing."""

import json
import subprocess
from pathlib import Path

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
