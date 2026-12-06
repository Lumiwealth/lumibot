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


# Contract shapes recorded from ProjectX: ES on 2026-11-01 (Contract/search) and NQ from the
# official Contract/searchById example. ProjectX names some products by an internal root in the
# contract id (EP for ES, ENQ for NQ); the exchange root comes from the contract name.
RECORDED_CONTRACTS = {
    "CON.F.US.EP.Z26": {
        "id": "CON.F.US.EP.Z26", "name": "ESZ6", "description": "E-Mini S&P 500: December 2026",
        "tickSize": 0.25, "tickValue": 12.5, "activeContract": True, "symbolId": "F.US.EP"},
    "CON.F.US.ENQ.H25": {
        "id": "CON.F.US.ENQ.H25", "name": "NQH5", "description": "E-mini NASDAQ-100: March 2025",
        "tickSize": 0.25, "tickValue": 5, "activeContract": False, "symbolId": "F.US.ENQ"},
    "CON.F.US.MGC.Z26": {
        "id": "CON.F.US.MGC.Z26", "name": "MGCZ6", "description": "Micro Gold: December 2026",
        "tickSize": 0.1, "tickValue": 1.0, "activeContract": True, "symbolId": "F.US.MGC"},
}


@pytest.mark.parametrize("contract_id", sorted(RECORDED_CONTRACTS))
def test_rate_limited_fill_names_the_same_market_as_a_full_contract_read(broker, contract_id):
    """A fill read while contract details are throttled (HTTP 429) must name the market the chart
    shows. The chart asks for ES and the broker data path keeps only orders whose asset symbol
    is ES, so a fill named EP (ProjectX's internal root) vanished from an ES chart (Rob's Dec 3
    live stream: a TopstepX fill showed, then was gone, while every read hit 429)."""
    broker.client.get_contract_details.return_value = RECORDED_CONTRACTS[contract_id]
    full = broker._get_asset_from_contract_id_cached(contract_id)
    broker._asset_cache.clear()

    broker.client.get_contract_details.return_value = {}
    order_row = {
        "id": 3844745078, "accountId": 1001, "contractId": contract_id, "type": 2, "side": 0,
        "size": 1, "status": 2, "fillVolume": 1, "filledPrice": 3762.5,
        "creationTimestamp": "2026-12-04T00:51:18.95+00:00",
        "updateTimestamp": "2026-12-04T00:51:18.98+00:00", "customTag": "single-trade",
    }
    order = broker._convert_broker_order_to_lumibot_order(order_row)
    assert order is not None
    assert order.asset.symbol == full.symbol
    assert order.filled_quantity == 1
    assert order.avg_fill_price == pytest.approx(3762.5)
    assert order.broker_update_date == "2026-12-04T00:51:18.98+00:00"


# ---------------------------------------------------------------------------
# 3. One-order reads for chart cancel/modify (TopstepX livestream speed)
#
# A chart cancel or modify reads the order before and after the change. The
# full read pulls 30 days of orders and trades; a Practice account with about
# 1,300 orders in 30 days spent seconds on each. A caller that manages one
# order names its market with set_order_read_markets, and the read becomes:
# every working order (Order/searchOpen) plus history since the oldest working
# or already-read order, at least since midnight.
# ---------------------------------------------------------------------------

from datetime import datetime as _dt, timedelta as _td, timezone as _tz


def _working_row(order_id, created, status=1):
    return {
        "id": order_id,
        "accountId": 1001,
        "contractId": "CON.F.US.MNQ.Z26",
        "type": 1,
        "side": 0,
        "size": 1,
        "status": status,
        "limitPrice": 27250.0,
        "fillVolume": 0,
        "creationTimestamp": created.strftime("%Y-%m-%dT%H:%M:%S.%f") + "+00:00",
        "updateTimestamp": None,
    }


def _read_start(mock_call):
    kwargs = mock_call.kwargs
    value = kwargs.get("start_datetime") or kwargs.get("start_timestamp") or kwargs.get("start_date")
    return _dt.fromisoformat(value)


def _contract_details(broker):
    broker.client.get_contract_details.return_value = {"id": "CON.F.US.MNQ.Z26", "symbol": "MNQ", "tickSize": 0.25}


def test_one_order_read_reads_working_orders_and_history_only_since_the_oldest(broker):
    _contract_details(broker)
    created = _dt.now(_tz.utc) - _td(days=3)
    row = _working_row(6001, created)
    broker.client.search_open_orders.return_value = [row]
    broker.client.order_search.return_value = [row]
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    rows = broker._pull_broker_all_orders()

    assert [r["id"] for r in rows] == [6001]
    broker.client.search_open_orders.assert_called_once_with(1001)
    order_start = _read_start(broker.client.order_search.call_args)
    trade_start = _read_start(broker.client.api.trade_search.call_args)
    assert order_start == trade_start
    # Starts at (just before) the oldest working order, not 30 days back.
    assert _td(0) <= created - order_start <= _td(minutes=2)


def test_one_order_read_without_old_working_orders_starts_at_midnight(broker):
    _contract_details(broker)
    broker.client.search_open_orders.return_value = []
    broker.client.order_search.return_value = []
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    broker._pull_broker_all_orders()

    start = _read_start(broker.client.order_search.call_args)
    assert (start.hour, start.minute, start.second) == (0, 0, 0)
    assert _dt.now(start.tzinfo) - start < _td(days=1)


def test_one_order_read_keeps_a_working_order_the_history_window_missed(broker):
    _contract_details(broker)
    row = _working_row(6002, _dt.now(_tz.utc) - _td(hours=1))
    broker.client.search_open_orders.return_value = [row]
    broker.client.order_search.return_value = []
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    assert [r["id"] for r in broker._pull_broker_all_orders()] == [6002]


def test_confirm_read_after_cancel_still_covers_the_cancelled_order(broker):
    """After a cancel the order is no longer working; the read must still see it ended."""
    _contract_details(broker)
    created = _dt.now(_tz.utc) - _td(days=2)
    working = _working_row(6003, created)
    cancelled = _working_row(6003, created, status=3)
    broker.client.search_open_orders.side_effect = [[working], []]
    broker.client.order_search.side_effect = [[working], [cancelled]]
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    broker._pull_broker_all_orders()
    first_start = _read_start(broker.client.order_search.call_args_list[0])
    rows = broker._pull_broker_all_orders()
    second_start = _read_start(broker.client.order_search.call_args_list[1])

    assert second_start == first_start
    assert [(r["id"], r["status"]) for r in rows] == [(6003, 3)]


def test_normal_reads_keep_the_30_day_history(broker):
    _contract_details(broker)
    broker.client.order_search.return_value = []
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    broker.set_order_read_markets(None)
    broker._pull_broker_all_orders()

    broker.client.search_open_orders.assert_not_called()
    start = _read_start(broker.client.order_search.call_args)
    assert _dt.now(start.tzinfo) - start > _td(days=29)


def test_one_order_read_falls_back_to_full_history_when_working_orders_are_unavailable(broker):
    _contract_details(broker)
    broker.client.search_open_orders.side_effect = RuntimeError("HTTP 500")
    broker.client.order_search.return_value = []
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    broker._pull_broker_all_orders()

    start = _read_start(broker.client.order_search.call_args)
    assert _dt.now(start.tzinfo) - start > _td(days=29)


@pytest.mark.parametrize("names", [[], [""], [None], "MNQ"])
def test_order_read_markets_refuses_names_it_cannot_use(broker, names):
    with pytest.raises(ValueError):
        broker.set_order_read_markets(names)


@pytest.mark.parametrize("write", ["order_cancel", "order_modify", "order_place", "cancel_order"])
def test_order_read_after_an_order_write_is_fresh(client, write):
    """The client keeps a 5 second order cache; a read right after a write must not reuse it."""
    open_row = {"id": 1, "status": 1}
    done_row = {"id": 1, "status": 3}
    client.api.order_search.side_effect = [
        {"success": True, "orders": [open_row]},
        {"success": True, "orders": [done_row]},
    ]
    client.api.order_cancel.return_value = {"success": True}
    client.api.order_modify.return_value = {"success": True}
    client.api.order_place.return_value = {"success": True, "orderId": 2}

    assert client.get_orders(1001, "2026-12-01T00:00:00", "2026-12-01T23:59:59") == [open_row]
    if write == "order_cancel":
        client.order_cancel(1001, 1)
    elif write == "cancel_order":
        client.cancel_order(1001, "1")
    elif write == "order_modify":
        client.order_modify(1001, 1, size=1, limit_price=10.0)
    else:
        try:
            client.order_place(1001, "CON.F.US.MNQ.Z26", 1, 0, 1, limit_price=10.0)
        except Exception:
            pass
    assert client.get_orders(1001, "2026-12-01T00:00:00", "2026-12-01T23:59:59") == [done_row]
    assert client.api.order_search.call_count == 2


def test_search_open_orders_reads_the_working_order_endpoint(client):
    client.api.order_search_open.return_value = {"success": True, "orders": [{"id": 9}]}
    assert client.search_open_orders(1001) == [{"id": 9}]
    client.api.order_search_open.assert_called_once_with(1001)
    client.api.order_search_open.return_value = {"success": False, "errorMessage": "nope"}
    with pytest.raises(RuntimeError):
        client.search_open_orders(1001)


def test_one_order_sync_sees_a_cancel_of_an_order_placed_days_ago(broker):
    """The single-order path (get_order with broker_refresh) syncs before and after the cancel."""
    _contract_details(broker)
    created = _dt.now(_tz.utc) - _td(days=4)
    working = _working_row(6004, created)
    cancelled = _working_row(6004, created, status=3)
    # The strategy's own order (its tag): a strategy never adopts untagged account orders (2026-12-05).
    from lumibot.tools.projectx_helpers import projectx_strategy_identity
    working["customTag"] = cancelled["customTag"] = projectx_strategy_identity("Strat") + "A" * 22
    broker.client.search_open_orders.side_effect = [[working], []]
    broker.client.order_search.side_effect = [[working], [cancelled]]
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    broker.sync_orders("Strat")
    order = broker.get_tracked_order("6004")
    assert order is not None and order.is_active()

    broker.sync_orders("Strat")
    assert str(broker.get_tracked_order("6004").status) in {"canceled", "cancelled"}
    assert broker.client.order_search.call_count == 2


def test_chart_fill_history_keeps_the_30_day_read(broker):
    """A chart read that asks for finished orders (fills) keeps today's full reach."""
    _contract_details(broker)
    broker.client.order_search.return_value = []
    broker.client.api.trade_search.return_value = {"success": True, "trades": []}

    broker.set_order_read_markets(["MNQ"])
    broker.set_closed_order_read_window(7)
    broker._pull_broker_all_orders()

    broker.client.search_open_orders.assert_not_called()
    start = _read_start(broker.client.order_search.call_args)
    assert _dt.now(start.tzinfo) - start > _td(days=29)

    broker.set_closed_order_read_window(None)
    broker.client.search_open_orders.return_value = []
    broker._pull_broker_all_orders()
    broker.client.search_open_orders.assert_called_once_with(1001)


def test_throttled_read_uses_a_root_learned_from_an_earlier_full_read(broker):
    """A product whose internal root is not in the table is named right once a full read saw it."""
    broker.client.get_contract_details.return_value = {
        "id": "CON.F.US.XYZ.Z26", "name": "ABCZ6", "tickSize": 0.25, "tickValue": 1.0}
    assert broker._get_asset_from_contract_id_cached("CON.F.US.XYZ.Z26").symbol == "ABC"
    broker._asset_cache.clear()
    broker.client.get_contract_details.return_value = {}
    assert broker._get_asset_from_contract_id_cached("CON.F.US.XYZ.H27").symbol == "ABC"
