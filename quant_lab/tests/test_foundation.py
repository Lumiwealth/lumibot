import importlib
import socket
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest

from quant_lab.config.settings import ConfigurationError, Settings
from quant_lab.data.providers.base import (
    Capability,
    DataRequest,
    MarketDataProvider,
    MarketRecord,
    UnsupportedCapability,
)
from quant_lab.execution.paper import ExecutionDisabledError, PaperExecution, paper_account_client
from quant_lab.monitoring.connectivity import check_alpaca, check_databento
from quant_lab.risk.contracts import DenyAllRiskValidator


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def blocked(*args, **kwargs):
        raise AssertionError("Automated foundation tests must not access the network")

    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)


def test_defaults_allow_offline_research():
    settings = Settings.load(environ={})
    assert settings.trading_mode == "paper"
    assert settings.alpaca_is_paper
    assert not settings.enable_live_trading


@pytest.mark.parametrize(
    "name,value",
    [
        ("TRADING_MODE", "live"),
        ("ENABLE_LIVE_TRADING", "true"),
        ("ALPACA_IS_PAPER", "false"),
        ("ALPACA_IS_PAPER", "yes"),
        ("ENABLE_LIVE_TRADING", ""),
        ("LOG_LEVEL", "invalid"),
    ],
)
def test_unsafe_or_malformed_settings_rejected(name, value):
    with pytest.raises(ConfigurationError):
        Settings.load(environ={name: value})


@pytest.mark.parametrize(
    "kwargs",
    [
        {"trading_mode": "live"},
        {"enable_live_trading": True},
        {"alpaca_is_paper": False},
        {"alpaca_is_paper": "true"},
    ],
)
def test_direct_construction_cannot_bypass_safety(kwargs):
    with pytest.raises(ConfigurationError):
        Settings(**kwargs)


def test_dotenv_explicit_and_environment_wins(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("TRADING_MODE=live\nALPACA_API_KEY=synthetic\n")
    settings = Settings.load(env_file, {"TRADING_MODE": "paper"})
    assert settings.alpaca_api_key == "synthetic"
    assert "synthetic" not in repr(settings)


def test_missing_credentials_fail_before_client_construction():
    with pytest.raises(ConfigurationError, match="ALPACA_API_KEY"):
        paper_account_client(Settings())
    with pytest.raises(ConfigurationError, match="DATABENTO_API_KEY"):
        Settings().require_databento()


def test_explicit_missing_dotenv_is_an_error(tmp_path):
    with pytest.raises(ConfigurationError, match="environment file is missing"):
        Settings.load(tmp_path / "missing.env", environ={})


def test_credentials_hidden_in_representation():
    settings = Settings(
        alpaca_api_key="synthetic-key",
        alpaca_api_secret="synthetic-secret",
        databento_api_key="synthetic-data",
    )
    assert "synthetic" not in repr(settings)


def test_alpaca_client_always_uses_paper():
    with patch("alpaca.trading.client.TradingClient") as client:
        paper_account_client(Settings(alpaca_api_key="synthetic", alpaca_api_secret="synthetic"))
    client.assert_called_once_with("synthetic", "synthetic", paper=True)


def test_execution_and_risk_fail_closed():
    assert not DenyAllRiskValidator().validate(object(), object()).approved
    with pytest.raises(ExecutionDisabledError):
        PaperExecution(Settings()).submit(object())


@pytest.mark.parametrize(
    "module",
    [
        "lumibot",
        "alpaca",
        "databento",
        "dotenv",
        "quant_lab",
        "quant_lab.config.settings",
        "quant_lab.data.providers.clients",
        "lumibot.brokers.alpaca",
        "lumibot.data_sources.databento_data",
    ],
)
def test_imports(module):
    assert importlib.import_module(module)


def test_provider_contract_and_unsupported_capabilities():
    with pytest.raises(TypeError):
        MarketDataProvider()

    class FakeProvider(MarketDataProvider):
        name = "fake"
        capabilities = frozenset({Capability.OHLCV})

        def historical(self, request):
            self.require(request.capability)
            return []

    provider = FakeProvider()
    provider.require(Capability.OHLCV)
    with pytest.raises(UnsupportedCapability):
        provider.require(Capability.OPTION_CHAIN)
    now = datetime.now(UTC)
    request = DataRequest(Capability.OHLCV, ("TEST",), now - timedelta(days=1), now, now)
    assert provider.historical(request) == []
    with pytest.raises(UnsupportedCapability):
        provider.stream(request)


def test_request_rejects_naive_and_future_timestamps():
    now = datetime.now(UTC)
    with pytest.raises(ValueError, match="timezone-aware"):
        DataRequest(Capability.OHLCV, ("TEST",), datetime(2020, 1, 1), now, now)
    with pytest.raises(ValueError, match="as_of"):
        DataRequest(Capability.OHLCV, ("TEST",), now, now + timedelta(days=1), now)
    with pytest.raises(ValueError, match="symbol"):
        DataRequest(Capability.OHLCV, (), now - timedelta(days=1), now, now)
    with pytest.raises(ValueError, match="Availability"):
        MarketRecord("TEST", now, now - timedelta(seconds=1), {})


def test_read_only_connectivity_checks_use_only_metadata_and_account():
    account = Mock(
        status="ACTIVE", trading_blocked=False, options_approved_level=3, options_trading_level=3
    )
    with patch("quant_lab.monitoring.connectivity.paper_account_client") as factory:
        factory.return_value.get_account.return_value = account
        assert check_alpaca(Settings())["options_trading_level"] == 3
        factory.return_value.get_account.assert_called_once_with()
        factory.return_value.submit_order.assert_not_called()
    with patch("quant_lab.monitoring.connectivity.databento_metadata_client") as factory:
        client = factory.return_value
        client.metadata.list_datasets.return_value = ["OPRA.PILLAR"]
        client.metadata.list_schemas.return_value = ["definition"]
        result = check_databento(Settings(), "OPRA.PILLAR")
        assert result["schemas"] == ["definition"]
        assert "Unverified" in result["entitlements"]
        client.timeseries.get_range.assert_not_called()
