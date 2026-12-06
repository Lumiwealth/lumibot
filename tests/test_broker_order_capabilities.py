"""Unit tests for canonical Broker.order_capabilities() across all LumiBot brokers."""

import json

import pytest

from lumibot.brokers.alpaca import Alpaca
from lumibot.brokers.bitunix import Bitunix
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED, Broker
from lumibot.brokers.ccxt import Ccxt
from lumibot.brokers.interactive_brokers_rest import InteractiveBrokersREST
from lumibot.brokers.kalshi import Kalshi
from lumibot.brokers.metamask import MetaMask
from lumibot.brokers.polymarket import Polymarket
from lumibot.brokers.projectx import ProjectX
from lumibot.brokers.schwab import Schwab
from lumibot.brokers.tradier import Tradier
from lumibot.brokers.tradovate import Tradovate
from lumibot.brokers.webull import Webull

ALL_BROKERS = [
    Alpaca,
    ProjectX,
    Tradovate,
    Schwab,
    Tradier,
    Webull,
    InteractiveBrokersREST,
    Ccxt,
    Bitunix,
    Kalshi,
    Polymarket,
    MetaMask,
]


@pytest.mark.parametrize("broker_cls", ALL_BROKERS)
@pytest.mark.parametrize("execution_mode", ["strategy", "single_trade"])
def test_order_capabilities_is_pure_json_serializable_and_consistent(broker_cls, execution_mode):
    caps = broker_cls.order_capabilities(execution_mode=execution_mode)

    # Must be strictly JSON-serializable with zero network calls or instantiation.
    serialized = json.dumps(caps)
    assert json.loads(serialized) == caps

    assert caps["broker"] == broker_cls.__name__
    assert caps["executionMode"] == execution_mode
    assert isinstance(caps["orderTypes"], list)
    assert isinstance(caps["orderClasses"], list)
    assert isinstance(caps["atomicMultileg"], bool)
    assert isinstance(caps["features"], dict)
    assert isinstance(caps["byAsset"], dict)

    # In single_trade mode, NO simulated feature may ever be marked supportedInMode or appear in orderTypes/orderClasses.
    for feature_name, info in caps["features"].items():
        assert info["status"] in {ORDER_NATIVE, ORDER_SIMULATED, ORDER_UNSUPPORTED, "unknown"}
        assert isinstance(info["supportedInMode"], bool)
        if execution_mode == "single_trade" and info["status"] == ORDER_SIMULATED:
            assert info["supportedInMode"] is False
            assert feature_name not in caps["orderTypes"]
            assert feature_name not in caps["orderClasses"]
        if info["status"] == ORDER_UNSUPPORTED:
            assert info["supportedInMode"] is False
            assert feature_name not in caps["orderTypes"]
            assert feature_name not in caps["orderClasses"]


def test_order_capabilities_rejects_invalid_execution_mode():
    with pytest.raises(ValueError, match="execution_mode"):
        Alpaca.order_capabilities(execution_mode="invalid_mode")


def test_projectx_capabilities_strategy_vs_single_trade():
    strat = ProjectX.order_capabilities(execution_mode="strategy")
    single = ProjectX.order_capabilities(execution_mode="single_trade")

    assert strat["atomicMultileg"] is False
    assert single["atomicMultileg"] is False

    # Strategy mode supports native market/limit/stop + simulated smart_limit + simulated bracket.
    assert set(strat["orderTypes"]) == {"market", "limit", "stop", "smart_limit"}
    assert strat["orderClasses"] == ["simple", "bracket"]
    assert strat["features"]["bracket"]["status"] == ORDER_SIMULATED
    assert strat["features"]["bracket"]["supportedInMode"] is True
    assert "simulates" in strat["features"]["bracket"]["reason"].lower()

    # Single-trade mode excludes simulated bracket & smart_limit AND unsupported oco/oto/stop_limit/trailing_stop.
    assert single["orderTypes"] == ["market", "limit", "stop"]
    assert single["orderClasses"] == ["simple"]
    assert single["features"]["bracket"]["status"] == ORDER_SIMULATED
    assert single["features"]["bracket"]["supportedInMode"] is False
    assert "simulates" in single["features"]["bracket"]["reason"].lower()
    assert single["features"]["oco"]["status"] == ORDER_UNSUPPORTED
    assert single["features"]["oco"]["supportedInMode"] is False
    assert "not supported" in single["features"]["oco"]["reason"].lower()


def test_alpaca_capabilities():
    single = Alpaca.order_capabilities(execution_mode="single_trade")
    strat = Alpaca.order_capabilities(execution_mode="strategy")

    assert single["atomicMultileg"] is True
    assert single["orderTypes"] == ["market", "limit", "stop", "stop_limit", "trailing_stop"]
    assert "smart_limit" in strat["orderTypes"]
    assert "smart_limit" not in single["orderTypes"]
    assert set(single["orderClasses"]) == {"simple", "bracket", "oco", "oto", "multileg"}
    assert single["features"]["trailing_leg"]["status"] == ORDER_UNSUPPORTED
    assert single["advancedEntryTypes"] == ["limit", "market"]


def test_tradier_schwab_tradovate_ibkr_rest_ccxt_bitunix_capabilities():
    tradier = Tradier.order_capabilities(execution_mode="single_trade")
    assert tradier["atomicMultileg"] is True
    assert tradier["orderTypes"] == ["market", "limit", "stop", "stop_limit"]
    assert set(tradier["orderClasses"]) == {"simple", "bracket", "oco", "oto", "multileg"}

    schwab = Schwab.order_capabilities(execution_mode="single_trade")
    assert schwab["atomicMultileg"] is False
    assert schwab["orderTypes"] == ["market", "limit", "stop", "stop_limit"]
    assert set(schwab["orderClasses"]) == {"simple", "bracket", "oco", "oto"}

    tradovate = Tradovate.order_capabilities(execution_mode="single_trade")
    assert tradovate["atomicMultileg"] is False
    assert tradovate["orderTypes"] == ["market", "limit", "stop", "stop_limit"]
    assert tradovate["orderClasses"] == ["simple"]

    ibkr = InteractiveBrokersREST.order_capabilities(execution_mode="single_trade")
    assert ibkr["atomicMultileg"] is True
    assert ibkr["orderTypes"] == ["market", "limit", "stop", "stop_limit", "trailing_stop"]
    assert set(ibkr["orderClasses"]) == {"simple", "multileg"}

    ccxt = Ccxt.order_capabilities(execution_mode="single_trade")
    assert ccxt["atomicMultileg"] is False
    assert ccxt["orderTypes"] == ["market", "limit", "stop", "stop_limit", "trailing_stop"]
    assert ccxt["orderClasses"] == ["simple"]

    bitunix = Bitunix.order_capabilities(execution_mode="single_trade")
    assert bitunix["atomicMultileg"] is False
    assert bitunix["orderTypes"] == ["market", "limit"]
    assert set(bitunix["orderClasses"]) == {"simple", "bracket", "oto"}


def test_kalshi_and_polymarket_order_support_and_capabilities():
    for broker_cls in (Kalshi, Polymarket):
        assert broker_cls.ORDER_SUPPORT is not None
        single = broker_cls.order_capabilities(execution_mode="single_trade")
        strat = broker_cls.order_capabilities(execution_mode="strategy")

        assert single["atomicMultileg"] is False
        assert single["orderTypes"] == ["market", "limit"]
        assert single["orderClasses"] == ["simple"]
        assert set(strat["orderTypes"]) == {"market", "limit", "smart_limit"}
        assert strat["orderClasses"] == ["simple"]
        for unsupported in ("stop", "stop_limit", "trailing_stop", "bracket", "oto", "oco"):
            assert single["features"][unsupported]["status"] == ORDER_UNSUPPORTED
            assert single["features"][unsupported]["supportedInMode"] is False
            assert "not supported" in single["features"][unsupported]["reason"].lower()


def test_order_capabilities_reflects_by_asset_overrides():
    class _AssetScopedBroker(Broker):
        ORDER_SUPPORT = {
            "market": ORDER_NATIVE,
            "limit": ORDER_NATIVE,
            "stop": ORDER_NATIVE,
            "stop_limit": ORDER_NATIVE,
            "trailing_stop": ORDER_UNSUPPORTED,
            "bracket": ORDER_NATIVE,
            "oto": ORDER_NATIVE,
            "oco": ORDER_NATIVE,
            "trailing_leg": ORDER_UNSUPPORTED,
            "stop_limit_leg": ORDER_NATIVE,
        }
        ORDER_SUPPORT_BY_ASSET = {
            "crypto": {
                "stop": (ORDER_UNSUPPORTED, "Crypto stop orders are not supported."),
                "bracket": (ORDER_UNSUPPORTED, "Crypto brackets are not supported."),
            }
        }

    caps = _AssetScopedBroker.order_capabilities(execution_mode="single_trade")
    assert "stop" in caps["orderTypes"]
    assert "bracket" in caps["orderClasses"]
    assert "crypto" in caps["byAsset"]
    crypto_caps = caps["byAsset"]["crypto"]
    assert "stop" not in crypto_caps["orderTypes"]
    assert "bracket" not in crypto_caps["orderClasses"]
    assert crypto_caps["features"]["stop"]["status"] == ORDER_UNSUPPORTED
    assert crypto_caps["features"]["stop"]["reason"] == "Crypto stop orders are not supported."
