"""Registry of all LumiBot brokers enrolled in the shared conformance suite."""

from __future__ import annotations

from tests.broker_conformance.adapters.alpaca import AlpacaConformanceAdapter
from tests.broker_conformance.adapters.bitunix import BitunixConformanceAdapter
from tests.broker_conformance.adapters.ccxt import build_ccxt_archetype_adapters
from tests.broker_conformance.adapters.kalshi import KalshiConformanceAdapter
from tests.broker_conformance.adapters.polymarket import PolymarketConformanceAdapter
from tests.broker_conformance.adapters.projectx import ProjectXConformanceAdapter
from tests.broker_conformance.adapters.public import PublicConformanceAdapter
from tests.broker_conformance.adapters.schwab import SchwabConformanceAdapter
from tests.broker_conformance.adapters.tastytrade import TastytradeConformanceAdapter
from tests.broker_conformance.adapters.tradier import TradierConformanceAdapter
from tests.broker_conformance.adapters.tradovate import TradovateConformanceAdapter
from tests.broker_conformance.adapters.webull import WebullConformanceAdapter
from tests.broker_conformance.contract import BrokerConformanceAdapter

REGISTERED_ADAPTERS: tuple[BrokerConformanceAdapter, ...] = (
    AlpacaConformanceAdapter(),
    TradierConformanceAdapter(),
    SchwabConformanceAdapter(),
    TastytradeConformanceAdapter(),
    WebullConformanceAdapter(),
    PublicConformanceAdapter(),
    BitunixConformanceAdapter(),
    PolymarketConformanceAdapter(),
    TradovateConformanceAdapter(),
    ProjectXConformanceAdapter(),
    KalshiConformanceAdapter(),
    *build_ccxt_archetype_adapters(),
)
