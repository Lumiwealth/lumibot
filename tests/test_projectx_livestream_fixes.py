"""Regression tests for ProjectX preferred-account diagnostics, fill recovery, and contract fallback."""

from unittest.mock import MagicMock, Mock, patch

import pytest

from lumibot.brokers.projectx import ProjectX as ProjectXBroker
from lumibot.entities import Asset
from lumibot.tools.projectx_helpers import ProjectXAuth, ProjectXClient


@pytest.fixture
def projectx_config():
    return {
        "firm": "TOPSTEPX",
        "api_key": "test_api_key",
        "username": "test_user",
        "base_url": "https://test.projectx.com/",
        "preferred_account_name": "PRAC-V2-12345",
        "streaming_base_url": "wss://test.projectx.com/hub",
    }


@pytest.fixture
def client(projectx_config):
    with patch.object(ProjectXAuth, "get_auth_token", return_value="test_token"):
        c = ProjectXClient(projectx_config)
        c.api = MagicMock()
        return c


@pytest.fixture
def broker(projectx_config):
    with patch.object(ProjectXBroker, "_start_orders_thread"):
        with patch("lumibot.brokers.projectx._get_projectx_client_class") as factory_getter:
            mock_client = MagicMock()
            factory_getter.return_value = lambda _cfg: mock_client
            ds = MagicMock()
            ds._contract_cache = {}
            b = ProjectXBroker(projectx_config, data_source=ds, connect_stream=False)
            b.client = mock_client
            b.account_id = 1001
            b._asset_cache = {}
            return b


# ---------------------------------------------------------------------------
# 1. ProjectXClient.get_accounts() & get_preferred_account_id()
# ---------------------------------------------------------------------------


def test_get_accounts_never_caches_empty_response_and_retries_once(client):
    with patch("lumibot.tools.projectx_helpers.time.sleep") as mock_sleep:
        client.api.account_search.side_effect = [
            {"success": True, "accounts": []},
            {"success": True, "accounts": []},
            {"success": True, "accounts": [{"id": 42, "name": "PRAC-V2-12345", "balance": 50000}]},
        ]

        first = client.get_accounts()
        assert first == []
        assert client.api.account_search.call_count == 2
        assert mock_sleep.call_count == 1
        assert client._account_cache is None

        # Next call must NOT serve a cached empty list; it queries again and caches the non-empty list.
        second = client.get_accounts()
        assert len(second) == 1
        assert second[0]["id"] == 42
        assert client.api.account_search.call_count == 3
        assert client._account_cache == second


def test_get_accounts_recovers_on_retry_after_transient_empty_list(client):
    with patch("lumibot.tools.projectx_helpers.time.sleep") as mock_sleep:
        client.api.account_search.side_effect = [
            {"success": True, "accounts": []},
            {"success": True, "accounts": [{"id": 99, "name": "PRAC-V2-12345", "balance": 50000}]},
        ]
        accounts = client.get_accounts()
        assert len(accounts) == 1
        assert accounts[0]["id"] == 99
        assert client.api.account_search.call_count == 2
        assert mock_sleep.call_count == 1
        assert client._account_cache == accounts


def test_preferred_account_strips_whitespace_without_switching_accounts(client):
    client.config["preferred_account_name"] = "  PRAC-V2-12345  "
    client.get_accounts = Mock(
        return_value=[
            {"id": 10, "name": "OTHER-HIGH-BAL", "balance": 250000},
            {"id": 20, "name": " PRAC-V2-12345 ", "balance": 50000},
        ]
    )
    assert client.get_preferred_account_id() == 20


def test_preferred_account_inactive_reports_cantrade_and_active_accounts(client):
    client.get_accounts = Mock(
        return_value=[
            {"id": 10, "name": "ACTIVE-A", "balance": 50000, "canTrade": True},
            {"id": 11, "name": "ACTIVE-B", "balance": 75000, "canTrade": True},
        ]
    )
    client.api.account_search.return_value = {
        "success": True,
        "accounts": [
            {"id": 10, "name": "ACTIVE-A", "balance": 50000, "canTrade": True},
            {"id": 99, "name": "PRAC-V2-12345", "balance": 0, "canTrade": False},
        ],
    }

    with pytest.raises(ValueError) as excinfo:
        client.get_preferred_account_id()

    msg = str(excinfo.value)
    assert "PRAC-V2-12345" in msg
    assert "inactive or not tradable" in msg
    assert "canTrade=False" in msg
    assert "ACTIVE-A, ACTIVE-B" in msg
    client.api.account_search.assert_called_once_with(only_active_accounts=False)


def test_preferred_account_inactive_when_no_active_accounts_gives_diagnostic(client):
    client.get_accounts = Mock(return_value=[])
    client.api.account_search.return_value = {
        "success": True,
        "accounts": [
            {"id": 99, "name": "PRAC-V2-12345", "balance": 0, "canTrade": False},
        ],
    }

    with pytest.raises(ValueError) as excinfo:
        client.get_preferred_account_id()

    msg = str(excinfo.value)
    assert "PRAC-V2-12345" in msg
    assert "inactive or not tradable" in msg
    assert "canTrade=False" in msg
    client.api.account_search.assert_called_once_with(only_active_accounts=False)


def test_preferred_account_missing_everywhere_lists_active_accounts(client):
    client.get_accounts = Mock(
        return_value=[
            {"id": 10, "name": "ACTIVE-A", "balance": 50000},
        ]
    )
    client.api.account_search.return_value = {
        "success": True,
        "accounts": [
            {"id": 10, "name": "ACTIVE-A", "balance": 50000},
        ],
    }

    with pytest.raises(ValueError) as excinfo:
        client.get_preferred_account_id()

    msg = str(excinfo.value)
    assert "PRAC-V2-12345" in msg
    assert "was not found among active accounts [ACTIVE-A]" in msg
    assert "no other account was selected" in msg
    client.api.account_search.assert_called_once_with(only_active_accounts=False)


def test_order_retrieval_preserves_underlying_connect_error_cause(broker):
    broker.account_id = None
    broker.client.get_preferred_account_id.side_effect = ValueError(
        "Preferred account 'PRAC-V2-12345' is inactive or not tradable on ProjectX (canTrade=False); active accounts: [ACTIVE-A]."
    )

    with pytest.raises(RuntimeError) as exc_all:
        broker._pull_broker_all_orders()
    assert "ProjectX order state is unavailable" in str(exc_all.value)
    assert "PRAC-V2-12345" in str(exc_all.value)
    assert "canTrade=False" in str(exc_all.value)

    with pytest.raises(RuntimeError) as exc_at:
        broker._get_orders_at_broker()
    assert "ProjectX order state is unavailable" in str(exc_at.value)
    assert "PRAC-V2-12345" in str(exc_at.value)
    assert "canTrade=False" in str(exc_at.value)


def test_order_retrieval_preserves_http_429_cause(broker):
    broker.account_id = None
    broker.client.get_preferred_account_id.side_effect = Exception(
        "Failed to retrieve accounts: {'success': False, 'error': 'HTTP 429 Too Many Requests'}"
    )

    with pytest.raises(RuntimeError) as exc_all:
        broker._pull_broker_all_orders()
    assert "ProjectX order state is unavailable" in str(exc_all.value)
    assert "HTTP 429 Too Many Requests" in str(exc_all.value)


# ---------------------------------------------------------------------------
# 2. Disappearing Fills & Contract Resolution Fallback
# ---------------------------------------------------------------------------


def test_pull_broker_all_orders_backfills_filled_price_and_timestamp_when_fill_volume_matches(broker):
    """When order/search already has fillVolume=1 but filledPrice=None, trade/search must backfill price & time."""
    broker.client.get_contract_details.return_value = {
        "id": "CON.F.US.MGC.G27",
        "name": "MGCG7",
        "symbol": "MGC",
        "tickSize": 0.1,
        "tickValue": 1.0,
    }
    broker.client.order_search.return_value = [
        {
            "id": 5001,
            "accountId": 1001,
            "contractId": "CON.F.US.MGC.G27",
            "type": 2,
            "side": 0,
            "size": 1,
            "status": 2,
            "fillVolume": 1,
            "filledPrice": None,
            "creationTimestamp": "2026-12-03T14:00:00Z",
            "updateTimestamp": None,
        }
    ]
    broker.client.api.trade_search.return_value = {
        "success": True,
        "trades": [
            {
                "id": 9001,
                "orderId": 5001,
                "contractId": "CON.F.US.MGC.G27",
                "size": 1,
                "price": 2655.4,
                "creationTimestamp": "2026-12-03T14:00:02Z",
                "voided": False,
            }
        ],
    }

    rows = broker._pull_broker_all_orders()
    assert len(rows) == 1
    assert rows[0]["fillVolume"] == 1.0
    assert rows[0]["filledPrice"] == pytest.approx(2655.4)
    assert rows[0]["updateTimestamp"] == "2026-12-03T14:00:02Z"

    parsed = broker._parse_broker_order(rows[0], "Strat")
    assert parsed is not None
    assert parsed.asset.symbol == "MGC"
    assert parsed.filled_quantity == 1.0
    assert parsed.avg_fill_price == pytest.approx(2655.4)
    assert parsed.broker_update_date == "2026-12-03T14:00:02Z"


def test_pull_broker_all_orders_computes_vwap_and_latest_timestamp_across_multiple_trades(broker):
    broker.client.get_contract_details.return_value = {
        "id": "CON.F.US.MGC.G27",
        "symbol": "MGC",
        "tickSize": 0.1,
        "tickValue": 1.0,
    }
    broker.client.order_search.return_value = [
        {
            "id": 5002,
            "accountId": 1001,
            "contractId": "CON.F.US.MGC.G27",
            "type": 2,
            "side": 0,
            "size": 3,
            "status": 2,
            "fillVolume": 3,
            "filledPrice": 0,
            "creationTimestamp": "2026-12-03T14:00:00Z",
            "updateTimestamp": None,
        }
    ]
    broker.client.api.trade_search.return_value = {
        "success": True,
        "trades": [
            {
                "id": 9010,
                "orderId": 5002,
                "size": 1,
                "price": 2650.0,
                "creationTimestamp": "2026-12-03T14:00:01Z",
                "voided": False,
            },
            {
                "id": 9011,
                "orderId": 5002,
                "size": 2,
                "price": 2653.0,
                "creationTimestamp": "2026-12-03T14:00:05Z",
                "voided": False,
            },
        ],
    }

    rows = broker._pull_broker_all_orders()
    assert rows[0]["fillVolume"] == 3.0
    assert rows[0]["filledPrice"] == pytest.approx((2650.0 + 2 * 2653.0) / 3.0)
    assert rows[0]["updateTimestamp"] == "2026-12-03T14:00:05Z"


def test_contract_resolution_falls_back_to_pattern_on_empty_details_or_rate_limit(broker):
    """When get_contract_details returns {} (e.g. HTTP 429) or raises, CON.F.US.MGC.G27 still resolves."""
    broker.client.get_contract_details.return_value = {}
    asset = broker._get_asset_from_contract_id_cached("CON.F.US.MGC.G27")
    assert asset is not None
    assert asset.symbol == "MGC"
    assert asset.asset_type == Asset.AssetType.CONT_FUTURE
    # Degraded pattern fallback must NOT be cached so a later full lookup populates multiplier.
    assert "CON.F.US.MGC.G27" not in broker._asset_cache

    # Also verify exception path falls back cleanly.
    broker.client.get_contract_details.side_effect = RuntimeError("HTTP 429 Too Many Requests")
    asset_on_exc = broker._get_asset_from_contract_id_cached("CON.F.US.MGC.G27")
    assert asset_on_exc is not None
    assert asset_on_exc.symbol == "MGC"
    assert "CON.F.US.MGC.G27" not in broker._asset_cache

    # Once details recover, full metadata (including multiplier) is resolved and cached.
    broker.client.get_contract_details.side_effect = None
    broker.client.get_contract_details.return_value = {
        "id": "CON.F.US.MGC.G27",
        "symbol": "MGC",
        "tickSize": 0.1,
        "tickValue": 1.0,
    }
    full_asset = broker._get_asset_from_contract_id_cached("CON.F.US.MGC.G27")
    assert full_asset.symbol == "MGC"
    assert full_asset.multiplier == pytest.approx(10.0)
    assert "CON.F.US.MGC.G27" in broker._asset_cache


def test_convert_broker_order_does_not_drop_fill_when_contract_details_429(broker):
    broker.client.get_contract_details.return_value = {}
    order_row = {
        "id": 7777,
        "accountId": 1001,
        "contractId": "CON.F.US.MGC.G27",
        "type": 2,
        "side": 0,
        "size": 1,
        "status": 2,
        "fillVolume": 1,
        "filledPrice": 2655.4,
        "creationTimestamp": "2026-12-03T14:00:00Z",
        "updateTimestamp": "2026-12-03T14:00:02Z",
    }
    order = broker._convert_broker_order_to_lumibot_order(order_row)
    assert order is not None
    assert order.asset.symbol == "MGC"
    assert order.filled_quantity == 1
    assert order.avg_fill_price == pytest.approx(2655.4)
