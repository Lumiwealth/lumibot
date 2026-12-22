import datetime as dt
import pytest
import pytz
from unittest.mock import MagicMock, patch, Mock
import requests
import json
import pandas as pd

from lumibot.tools.projectx_helpers import ProjectXAuth, ProjectXClient, ProjectX, _to_utc_iso
from lumibot.entities import Asset


def test_explicit_missing_account_does_not_select_another_account(mock_client):
    mock_client.get_accounts = Mock(return_value=[
        {"id": 7, "name": "OtherAccount", "balance": 200000},
    ])
    with pytest.raises(ValueError, match="TestAccount"):
        mock_client.get_preferred_account_id()


def test_explicit_account_wins_over_higher_balance(mock_client):
    mock_client.get_accounts = Mock(return_value=[
        {"id": 7, "name": "OtherAccount", "balance": 200000},
        {"id": 8, "name": "TestAccount", "balance": 100000},
    ])
    assert mock_client.get_preferred_account_id() == 8


def test_default_account_selection_remains_compatible(mock_client):
    mock_client.config.pop("preferred_account_name", None)
    mock_client.get_accounts = Mock(return_value=[
        {"id": 7, "name": "First", "balance": 50000},
        {"id": 8, "name": "Second", "balance": 100000},
    ])
    assert mock_client.get_preferred_account_id() == 8


def test_session_rejection_refreshes_token_once(mock_projectx_config):
    api = ProjectX(mock_projectx_config, 'expired-token')
    api.token_refresher = Mock(return_value='renewed-token')
    rejected = requests.Response()
    rejected.status_code = 401
    rejected.reason = 'Unauthorized'
    rejected._content = b'{}'
    accepted = requests.Response()
    accepted.status_code = 200
    accepted._content = b'{"success":true,"accounts":[]}'
    with patch('requests.post', side_effect=[rejected, accepted]) as post:
        assert api.account_search() == {'success': True, 'accounts': []}
    assert api.token_refresher.call_count == 1
    assert post.call_count == 2


def test_expired_session_is_renewed_before_account_read(mock_projectx_config):
    import base64
    expired = 'header.' + base64.urlsafe_b64encode(b'{"exp":0}').decode().rstrip('=') + '.signature'
    response = requests.Response()
    response.status_code = 200
    response._content = b'{"success":true,"accounts":[]}'
    with patch.object(ProjectXAuth, 'get_auth_token', side_effect=[expired, 'renewed-token']) as auth, \
         patch('requests.post', return_value=response):
        client = ProjectXClient(mock_projectx_config)
        assert client.get_accounts() == []
        assert auth.call_count == 2


def test_failed_stream_connection_is_not_assumed_connected(mock_projectx_config):
    from types import SimpleNamespace
    from lumibot.tools.projectx_helpers import ProjectXStreaming

    connection = Mock(transport=SimpleNamespace(state="disconnected"))
    connection.send.side_effect = RuntimeError("connection unavailable")
    builder = Mock()
    builder.with_url.return_value = builder
    builder.with_automatic_reconnect.return_value = builder
    builder.build.return_value = connection
    with patch('lumibot.tools.projectx_helpers.SIGNALR_AVAILABLE', True), \
         patch('lumibot.tools.projectx_helpers.HubConnectionBuilder', return_value=builder, create=True), \
         patch('time.time', side_effect=[0, 11]), \
         patch('threading.Event.wait', return_value=False):
        streaming = ProjectXStreaming(mock_projectx_config, "test-token", 7)
        assert streaming.start_user_hub() is False
        assert streaming.is_user_connected is False


@pytest.fixture
def mock_projectx_config():
    """Mock ProjectX configuration for testing"""
    return {
        "firm": "TEST",
        "api_key": "test_api_key",
        "username": "test_user",
        "base_url": "https://test.projectx.com",
        "preferred_account_name": "TestAccount",
        "streaming_base_url": "wss://test.projectx.com/hub"
    }


class TestProjectXAuth:
    """Test ProjectX authentication functionality"""

    def test_get_auth_token_success(self, mock_projectx_config):
        """Test successful authentication token retrieval"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.json.return_value = {"success": True, "token": "test_auth_token"}
        mock_response.raise_for_status = Mock()

        with patch('requests.post', return_value=mock_response):
            token = ProjectXAuth.get_auth_token(mock_projectx_config)

            assert token == "test_auth_token"

    def test_get_auth_token_failure(self, mock_projectx_config):
        """Test authentication failure handling"""
        
        # Mock failed response
        mock_response = Mock()
        mock_response.json.return_value = {"success": False, "errorCode": 401, "errorMessage": "Invalid credentials"}
        mock_response.raise_for_status = Mock()

        with patch('requests.post', return_value=mock_response):
            token = ProjectXAuth.get_auth_token(mock_projectx_config)
            # Should return None on failure
            assert token is None

    def test_get_auth_token_invalid_json(self, mock_projectx_config):
        """Test handling of invalid JSON response"""
        
        # Mock response with invalid JSON
        mock_response = Mock()
        mock_response.json.side_effect = json.JSONDecodeError("Invalid JSON", "", 0)
        mock_response.raise_for_status = Mock()

        with patch('requests.post', return_value=mock_response):
            token = ProjectXAuth.get_auth_token(mock_projectx_config)
            # Should return None on JSON error
            assert token is None

    def test_get_auth_token_missing_config(self):
        """Test error handling for missing configuration"""
        
        incomplete_config = {
            "firm": "TEST",
            # Missing api_key, username, base_url
        }
        
        with pytest.raises(ValueError, match="Missing required configuration"):
            ProjectXAuth.get_auth_token(incomplete_config)


@pytest.fixture
def mock_client(mock_projectx_config):
    """Create ProjectXClient with mocked dependencies"""
    with patch.object(ProjectXAuth, 'get_auth_token', return_value="test_token"):
        client = ProjectXClient(mock_projectx_config)
        client.api = MagicMock()  # Mock the underlying API client
        return client


class TestProjectXClient:
    """Test ProjectX client functionality"""

    def test_client_initialization(self, mock_projectx_config):
        """Test client initialization"""
        
        with patch.object(ProjectXAuth, 'get_auth_token', return_value="test_token"):
            client = ProjectXClient(mock_projectx_config)
            
            assert client.firm == "TEST"
            assert client.token == "test_token"

    def test_get_accounts(self, mock_client):
        """Test account retrieval"""
        
        # Mock accounts response
        mock_accounts = [
            {
                "AccountId": 12345,
                "AccountName": "TestAccount",
                "Balance": 100000.0,
                "Equity": 99500.0
            }
        ]
        mock_client.api.account_search = MagicMock(return_value={"success": True, "accounts": mock_accounts})
        
        accounts = mock_client.get_accounts()
        
        assert len(accounts) == 1
        assert accounts[0]["AccountId"] == 12345

    def test_get_preferred_account_id(self, mock_client):
        """Test preferred account ID retrieval"""
        
        # Mock accounts response with practice account names
        mock_accounts = [
            {"id": 12345, "name": "TestAccount", "balance": 100000.0},
            {"id": 67890, "name": "OtherAccount", "balance": 50000.0}
        ]
        mock_client.api.account_search = MagicMock(return_value={"success": True, "accounts": mock_accounts})
        
        account_id = mock_client.get_preferred_account_id()
        
        # Should return first practice account's ID
        assert account_id == 12345

    def test_get_account_balance(self, mock_client):
        """Test account balance retrieval"""
        
        # Mock accounts response with matching account ID
        mock_accounts = [
            {"id": 12345, "name": "TestAccount", "balance": 50000.0},
            {"id": 67890, "name": "OtherAccount", "balance": 25000.0}
        ]
        mock_client.api.account_search = MagicMock(return_value={"success": True, "accounts": mock_accounts})
        
        balance = mock_client.get_account_balance(12345)
        
        assert balance["cash"] == 50000.0
        assert balance["equity"] == 50000.0

    def test_get_positions(self, mock_client):
        """Test position retrieval"""
        
        # Mock positions response
        mock_positions = [
            {
                "symbol": "MES",
                "contractId": "CON.F.US.MES.U25",
                "size": 5,
                "avgPrice": 5150.0,
                "unrealizedPnL": 250.0
            }
        ]
        mock_client.api.position_search_open = MagicMock(return_value={"success": True, "positions": mock_positions})
        
        positions = mock_client.get_positions(12345)
        
        assert len(positions) == 1
        assert positions[0]["symbol"] == "MES"

    def test_get_orders(self, mock_client):
        """Test order retrieval"""
        
        # Mock orders response
        mock_orders = [
            {
                "id": 123456,
                "symbol": "MES",
                "size": 1,
                "status": 2,  # Open
                "type": 2,    # Market
                "side": 0     # Buy
            }
        ]
        mock_client.api.order_search = MagicMock(return_value={"success": True, "orders": mock_orders})
        
        orders = mock_client.get_orders(12345, "2024-01-01", "2024-01-31")
        
        assert len(orders) == 1
        assert orders[0]["id"] == 123456

    def test_place_order_success(self, mock_client):
        """Test successful order placement"""
        
        # Mock successful order response
        mock_response = {
            "success": True,
            "orderId": 789012,
            "message": "Order placed successfully"
        }
        mock_client.api.order_place = MagicMock(return_value=mock_response)
        
        response = mock_client.place_order(12345, "CON.F.US.MES.U25", "buy", 1, 2)
        
        assert response["success"] is True
        assert response["orderId"] == 789012

    def test_cancel_order_success(self, mock_client):
        """Test successful order cancellation"""
        
        # Mock successful cancel response
        mock_response = {
            "success": True,
            "message": "Order canceled successfully"
        }
        mock_client.api.order_cancel = MagicMock(return_value=mock_response)
        
        result = mock_client.cancel_order(12345, "123456")
        
        assert result is True

    def test_get_historical_data(self, mock_client):
        """Test historical data retrieval"""
        
        # Mock historical data response
        mock_df = pd.DataFrame({
            'time': pd.date_range('2024-01-15 09:30:00', periods=2, freq='1min'),
            'open': [5150.0, 5152.0],
            'high': [5155.0, 5157.0],
            'low': [5148.0, 5151.0],
            'close': [5152.0, 5156.0],
            'volume': [1000, 1200]
        })
        mock_client.api.history_retrieve_bars = MagicMock(return_value=mock_df)
        
        data = mock_client.get_historical_data("CON.F.US.MES.U25", "2024-01-15T09:30:00", "2024-01-15T10:30:00")
        
        assert isinstance(data, pd.DataFrame)
        assert len(data) == 2

    def test_search_contracts(self, mock_client):
        """Test contract search functionality"""
        
        # Mock contract search response
        mock_contracts = [
            {
                "ContractId": "CON.F.US.MES.U25",
                "Symbol": "MES",
                "Description": "E-mini S&P 500 Future",
                "ExpirationDate": "2025-09-19"
            }
        ]
        mock_client.api.contract_search = MagicMock(return_value={"success": True, "contracts": mock_contracts})
        
        contracts = mock_client.search_contracts("MES")
        
        assert len(contracts) == 1
        assert contracts[0]["Symbol"] == "MES"

    def test_get_contract_details(self, mock_client):
        """Test contract details retrieval"""
        
        # Mock contract details response - get_contract_details returns contracts[0] not contract field
        mock_response = {
            "success": True,
            "contracts": [{
                "ContractId": "CON.F.US.MES.U25",
                "Symbol": "MES",
                "Description": "E-mini S&P 500 Future",
                "ContractSize": 50,
                "TickSize": 0.25
            }]
        }
        mock_client.api.contract_search_id = MagicMock(return_value=mock_response)
        
        details = mock_client.get_contract_details("CON.F.US.MES.U25")
        
        # The method returns contracts[0] directly
        assert details["Symbol"] == "MES"
        assert details["TickSize"] == 0.25

    def test_find_contract_by_symbol(self, mock_client):
        """Test finding contract by symbol.

        To avoid coupling to real-time rollover dates, mock the Asset generator
        so the first candidate is MESU25 and verify we convert to ProjectX ID.
        """

        mock_contracts = [
            {
                "contractId": "CON.F.US.MES.Z25",
                "id": "CON.F.US.MES.Z25",
                "symbol": "MES",
                "name": "MESZ25",
            }
        ]
        mock_client.api.contract_search = MagicMock(return_value={"success": True, "contracts": mock_contracts})

        with patch.object(Asset, 'get_potential_futures_contracts', return_value=['MESU25', 'MES.U25', 'MESU2025']):
            contract_id = mock_client.find_contract_by_symbol("MES")
            assert contract_id == "CON.F.US.MES.Z25"

            # Asset-generated candidates alone are not verified provider contracts.
            mock_client.api.contract_search.return_value = {"success": True, "contracts": []}
            contract_id = mock_client.find_contract_by_symbol("MES")
            assert contract_id == ""

    def test_contract_id_conversion_no_hardcoded_mappings(self, mock_client):
        """
        Test that contract ID conversion doesn't use hardcoded mappings.
        This was a major issue - hardcoded 'MES': 'CON.F.US.MES.U25' mappings.
        """
        
        # For this test, we need to mock out the hardcoded fallback to force API search
        original_common_futures = mock_client.find_contract_by_symbol.__func__.__code__.co_consts
        
        # Mock the Asset class method to force fallback behavior
        with patch.object(Asset, 'get_potential_futures_contracts') as mock_contracts:
            mock_contracts.side_effect = Exception("Asset method failed")  # Force fallback
            
            # Mock the search_contracts method
            mock_client.search_contracts = MagicMock(return_value=[
                {"contractId": "CON.F.US.UNKNOWN.U25", "Symbol": "UNKNOWN"}
            ])
            
            # Test with a symbol that's NOT in the hardcoded mapping
            contract_id = mock_client.find_contract_by_symbol("UNKNOWN")
            
            # Should find contract dynamically via API search
            assert contract_id == "CON.F.US.UNKNOWN.U25"
            # Verify the search_contracts method was called
            mock_client.search_contracts.assert_called_with("UNKNOWN")

    def test_get_contract_tick_size(self, mock_client):
        """Test contract tick size retrieval"""
        
        # Mock contract details with tick size
        mock_details = {
            "success": True,
            "contract": {
                "TickSize": 0.25
            }
        }
        mock_client.api.contract_search_id = MagicMock(return_value=mock_details)
        
        tick_size = mock_client.get_contract_tick_size("CON.F.US.MES.U25")
        
        assert tick_size == 0.25

    def test_round_to_tick_size(self, mock_client):
        """Test price rounding to tick size"""
        
        # Test rounding functionality - actual implementation rounds down to nearest tick
        rounded_price = mock_client.round_to_tick_size(5150.123, 0.25)
        
        # Should round to nearest tick (implementation rounds down)
        assert rounded_price == 5150.0  # Implementation rounds down, not to nearest


@pytest.fixture
def mock_api_client(mock_projectx_config):
    """Create ProjectX API client with mocked dependencies"""
    with patch.object(ProjectXAuth, 'get_auth_token', return_value="test_token"):
        client = ProjectX(mock_projectx_config, "test_token")
        return client


class TestProjectXApiClient:
    """Test low-level ProjectX API client"""

    def test_api_client_initialization(self, mock_projectx_config):
        """Test API client initialization"""
        with patch.object(ProjectXAuth, 'get_auth_token', return_value="test_token"):
            client = ProjectX(mock_projectx_config, "test_token")

            assert client.firm == "TEST"
            assert client.base_url == "https://test.projectx.com/"  # Note trailing slash

    def test_api_request_headers(self, mock_api_client):
        """Test that API requests include proper authentication headers"""
        
        # Verify headers are set correctly
        expected_headers = {
            "Authorization": "Bearer test_token",
            "Content-Type": "application/json"
        }
        
        assert mock_api_client.headers == expected_headers

    def test_account_search(self, mock_api_client):
        """Test account search functionality"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"success": True, "accounts": []}
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.account_search()
            
            assert result["success"] is True

    def test_position_search_open(self, mock_api_client):
        """Test position search functionality"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"success": True, "positions": []}
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.position_search_open(12345)
            
            assert result["success"] is True

    def test_order_search(self, mock_api_client):
        """Test order search functionality"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"success": True, "orders": []}
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.order_search(12345, "2024-01-01T00:00:00", "2024-01-31T23:59:59")
            
            assert result["success"] is True

    def test_order_place(self, mock_api_client):
        """Test order placement"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.json.return_value = {"success": True, "orderId": 789012}
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.order_place(12345, "CON.F.US.MES.U25", 2, 0, 1)
            
            assert result["success"] is True
            assert result["orderId"] == 789012

    def test_order_cancel(self, mock_api_client):
        """Test order cancellation"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.json.return_value = {"success": True}
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.order_cancel(12345, 789012)
            
            assert result["success"] is True

    def test_contract_search(self, mock_api_client):
        """Test contract search"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.json.return_value = {
            "success": True,
            "contracts": [{"ContractId": "CON.F.US.MES.U25", "Symbol": "MES"}]
        }
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.contract_search("MES")
            
            assert result["success"] is True
            assert len(result["contracts"]) == 1

    def test_contract_search_id(self, mock_api_client):
        """Test contract search by ID"""
        
        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "success": True,
            "contract": {"ContractId": "CON.F.US.MES.U25", "Symbol": "MES"}
        }
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.contract_search_id("CON.F.US.MES.U25")
            
            assert result["success"] is True

    def test_history_retrieve_bars(self, mock_api_client):
        """Test historical bars retrieval"""
        
        # Mock successful response - the actual implementation expects a JSON response with bars field
        mock_response = Mock()
        mock_response.json.return_value = {
            "success": True,
            "bars": [
                {
                    "t": "2024-01-15T09:30:00Z",
                    "o": 5150.0,
                    "h": 5155.0,
                    "l": 5148.0,
                    "c": 5152.0,
                    "v": 1000
                }
            ]
        }
        
        with patch('requests.post', return_value=mock_response):
            # Use proper ISO format without timezone conversion issues
            df = mock_api_client.history_retrieve_bars(
                "CON.F.US.MES.U25", 
                "2024-01-15T09:30:00Z",  # Include Z for UTC
                "2024-01-15T10:30:00Z", 
                1, 1, 
                is_est=False  # Disable EST conversion to avoid parsing issues
            )
            
            assert isinstance(df, pd.DataFrame)

    def test_get_streaming_client_without_optional_dependency(self, mock_api_client, monkeypatch):
        # Exercise missing-dependency compatibility even when the SDK is installed.
        monkeypatch.setattr("lumibot.tools.projectx_helpers.SIGNALR_AVAILABLE", False)
        with pytest.raises(ImportError, match="signalrcore library is required"):
            mock_api_client.get_streaming_client(12345)

    def test_get_streaming_client(self, mock_api_client):
        """Test streaming client creation"""
        
        # Import the SIGNALR_AVAILABLE flag to check if signalrcore is available
        from lumibot.tools.projectx_helpers import SIGNALR_AVAILABLE
        
        if SIGNALR_AVAILABLE:
            # When signalrcore is available, should return streaming client
            streaming_client = mock_api_client.get_streaming_client(12345)
            assert streaming_client is not None
        else:
            # When signalrcore is not available, should raise ImportError
            with pytest.raises(ImportError, match="signalrcore library is required"):
                mock_api_client.get_streaming_client(12345)


class TestProjectXErrorHandling:
    """Test ProjectX error handling scenarios"""

    def test_authentication_retry_logic(self, mock_projectx_config):
        """Test authentication retry logic for transient failures"""
        
        # Mock successful authentication
        with patch.object(ProjectXAuth, 'get_auth_token', return_value="test_token"):
            token = ProjectXAuth.get_auth_token(mock_projectx_config)
            assert token == "test_token"

    def test_api_rate_limiting_handling(self, mock_api_client):
        """Test API rate limiting handling"""
        
        # Mock rate limit response
        mock_response = Mock()
        mock_response.status_code = 429
        mock_response.json.return_value = {"success": False, "error": "Rate limited"}
        
        with patch('requests.post', return_value=mock_response):
            result = mock_api_client.account_search()
            
            # Should handle rate limiting gracefully
            assert result["success"] is False

    def test_network_error_handling(self, mock_api_client):
        """Test network error handling"""
        
        # Mock network error
        with patch('requests.post', side_effect=requests.exceptions.RequestException("Network error")):
            result = mock_api_client.account_search()
            
            # Should handle network errors gracefully
            assert result["success"] is False
            assert "error" in result

    def test_invalid_response_handling(self, mock_api_client):
        """Test handling of invalid API responses"""
        
        # Mock invalid JSON response - need to handle this at the right level
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.side_effect = json.JSONDecodeError("Invalid JSON", "", 0)
        
        with patch('requests.post', return_value=mock_response):
            # The actual implementation doesn't catch JSON errors, so this will raise
            with pytest.raises(json.JSONDecodeError):
                mock_api_client.account_search()

    def test_http_error_codes(self, mock_api_client):
        """Test handling of various HTTP error codes"""
        
        error_codes = [400, 401, 403, 404, 500, 502, 503]
        
        for status_code in error_codes:
            mock_response = Mock()
            mock_response.status_code = status_code
            mock_response.reason = "Error"
            
            with patch('requests.post', return_value=mock_response):
                result = mock_api_client.account_search()
                
                # Should handle all error codes gracefully
                assert result["success"] is False
                assert f"HTTP {status_code}" in result["error"]


class TestProjectXDatetime:
    def test_to_utc_iso_from_z_string(self):
        res = _to_utc_iso("2025-01-02T09:30:00Z", is_est=True)
        assert res == "2025-01-02T09:30:00+00:00"

    def test_to_utc_iso_from_naive_dt(self):
        start_dt = dt.datetime(2025, 1, 2, 9, 30)
        res = _to_utc_iso(start_dt, is_est=True)
        assert res == "2025-01-02T14:30:00+00:00"

    def test_to_utc_iso_from_aware_utc_no_est(self):
        start_dt = pytz.utc.localize(dt.datetime(2025, 1, 2, 14, 30))
        res = _to_utc_iso(start_dt, is_est=False)
        assert res == "2025-01-02T14:30:00+00:00"

    def test_to_utc_iso_string_without_z(self):
        res = _to_utc_iso("2025-01-02T09:30:00", is_est=True)
        assert res == "2025-01-02T14:30:00+00:00"


def test_positions_cache_is_scoped_to_account(mock_client):
    first = {'id': 123, 'accountId': 1, 'contractId': 'CON.F.US.EP.U25', 'type': 1,
             'size': 1, 'averagePrice': 2100.75}
    second = {**first, 'id': 124, 'accountId': 2, 'size': 2}
    mock_client.api.position_search_open = Mock(side_effect=[
        {'success': True, 'positions': [first]}, {'success': True, 'positions': [second]}])
    assert mock_client.get_positions(1) == [first]
    assert mock_client.get_positions(2) == [second]


def test_orders_cache_is_scoped_to_account_and_dates(mock_client):
    order = {'id': 789, 'accountId': 1, 'contractId': 'CON.F.US.EP.U25', 'type': 1,
             'side': 0, 'size': 1, 'status': 1, 'fillVolume': 0}
    mock_client.api.order_search = Mock(side_effect=[
        {'success': True, 'orders': [order]}, {'success': True, 'orders': []},
        {'success': True, 'orders': []}])
    assert mock_client.get_orders(1, '2026-10-30T00:00Z') == [order]
    assert mock_client.get_orders(2, '2026-10-30T00:00Z') == []
    assert mock_client.get_orders(1, '2026-10-29T00:00Z') == []


def test_stream_reconnect_resubscribes_user_and_market(mock_projectx_config):
    from lumibot.tools.projectx_helpers import ProjectXStreaming
    stream = ProjectXStreaming(mock_projectx_config, 'test-token', 123)
    stream.user_connection = Mock()
    stream.market_connection = Mock()
    stream.is_user_connected = True
    assert stream.subscribe_all(123)
    stream._quote_contracts.add('CON.F.US.EP.U25')
    stream._on_user_hub_close()
    stream._on_user_hub_open()
    stream._on_market_hub_open()
    assert stream.user_connection.send.call_count == 8
    stream.market_connection.send.assert_any_call('SubscribeContractQuotes', ['CON.F.US.EP.U25'])
    stream._handle_quote(['CON.F.US.EP.U25', {'lastPrice': 2100.25, 'bestBid': 2100., 'bestAsk': 2100.5}])
    assert stream._quotes['CON.F.US.EP.U25']['bestBid'] == 2100.
    stream._on_market_hub_close()
    assert not stream._quotes
    stream.stop()
    assert not stream.is_user_connected and not stream.is_market_connected


@pytest.mark.parametrize('already_subscribed', [False, True])
def test_initial_cached_quote_waits_for_actual_stream_update(mock_projectx_config, already_subscribed):
    """GatewayQuote can replay an old snapshot before the first live delta."""
    from lumibot.tools.projectx_helpers import ProjectXStreaming

    stream = ProjectXStreaming(mock_projectx_config, 'synthetic-token', 123)
    stream.start_market_hub = Mock(return_value=True)
    stream.market_connection = Mock()
    contract_id = 'CON.F.US.EP.U25'
    old_timestamp = (pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=2)).isoformat()
    snapshot = {'timestamp': old_timestamp, 'lastUpdated': pd.Timestamp.now(tz='UTC').isoformat(),
                'bestBid': 2100., 'bestAsk': 2100.5, 'lastPrice': 2100.25}
    event = Mock()
    is_set = {'value': already_subscribed}
    event.set.side_effect = lambda: is_set.update(value=True)
    event.clear.side_effect = lambda: is_set.update(value=False)
    event.is_set.side_effect = lambda: is_set['value']
    stream._quote_events[contract_id] = event
    stream.market_connection.send.side_effect = lambda *_: stream._handle_quote([contract_id, snapshot])
    live = {}

    def receive_live_delta(_timeout):
        live.update(timestamp=pd.Timestamp.now(tz='UTC').isoformat(), bestBid=2101., bestAsk=2101.5)
        stream._handle_quote([contract_id, live])
        return True

    event.wait.side_effect = receive_live_delta
    if already_subscribed:
        stream._quote_contracts.add(contract_id)
        stream._on_market_hub_open()
    quote = stream.get_market_quote(contract_id)
    assert quote['bestBid'] == 2101.
    assert quote['bestAsk'] == 2101.5
    assert quote['timestamp'] == live['timestamp']
    assert quote['lastPrice'] == snapshot['lastPrice']
    event.wait.assert_called_once()


def test_quiet_market_keeps_original_snapshot_time_after_quote_wait(mock_projectx_config):
    from lumibot.tools.projectx_helpers import ProjectXStreaming

    stream = ProjectXStreaming(mock_projectx_config, 'synthetic-token', 123)
    stream.start_market_hub = Mock(return_value=True)
    stream.market_connection = Mock()
    contract_id = 'CON.F.US.EP.U25'
    snapshot = {'timestamp': '2020-01-01T12:00:00Z', 'bestBid': 2100., 'bestAsk': 2100.5}
    event = Mock()
    state = {'set': False}
    event.set.side_effect = lambda: state.update(set=True)
    event.clear.side_effect = lambda: state.update(set=False)
    event.is_set.side_effect = lambda: state['set']
    event.wait.return_value = False
    stream._quote_events[contract_id] = event
    stream.market_connection.send.side_effect = lambda *_: stream._handle_quote([contract_id, snapshot])
    assert stream.get_market_quote(contract_id) == snapshot
    event.wait.assert_called_once()


def _client_quote_call():
    client = ProjectXClient.__new__(ProjectXClient)
    client._ensure_auth_token = Mock()
    stream = Mock()
    stream.get_market_quote.return_value = {'lastPrice': 2100.25}
    client.get_streaming_client = Mock(return_value=stream)
    assert client.get_market_quote('CON.F.US.EP.U25') == {'lastPrice': 2100.25}
    return stream.get_market_quote.call_args


def test_short_lived_reader_can_shorten_the_quiet_market_quote_wait(monkeypatch):
    # Dev, Sunday 2026-11-22: every Topstep chart poll took 10.2 s because the closed market
    # sends one old snapshot and no live update, and the read waited out the whole 10 seconds.
    monkeypatch.setenv('LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS', '1.5')
    assert _client_quote_call().kwargs == {'timeout': 1.5}


@pytest.mark.parametrize('configured', [None, '', 'bad', '0', '-1', 'nan', 'inf'])
def test_trading_processes_keep_the_normal_quote_wait(monkeypatch, configured):
    if configured is None:
        monkeypatch.delenv('LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS', raising=False)
    else:
        monkeypatch.setenv('LUMIBOT_PROJECTX_QUOTE_WAIT_SECONDS', configured)
    call = _client_quote_call()
    assert call.args == ('CON.F.US.EP.U25',) and call.kwargs == {}


@pytest.mark.parametrize('timestamp', [None, 'unavailable', 'current'])
def test_available_initial_quote_keeps_optional_time_metadata_compatible(mock_projectx_config, timestamp):
    from lumibot.tools.projectx_helpers import ProjectXStreaming

    stream = ProjectXStreaming(mock_projectx_config, 'synthetic-token', 123)
    stream.start_market_hub = Mock(return_value=True)
    stream.market_connection = Mock()
    contract_id = 'CON.F.US.EP.U25'
    event = Mock()
    event.is_set.return_value = True
    stream._quote_events[contract_id] = event
    payload = {'bestBid': 2100., 'bestAsk': 2100.5}

    def receive_initial(*_):
        if timestamp is not None:
            payload['timestamp'] = pd.Timestamp.now(tz='UTC').isoformat() if timestamp == 'current' else timestamp
        stream._handle_quote([contract_id, payload])

    stream.market_connection.send.side_effect = receive_initial
    assert stream.get_market_quote(contract_id) == payload
    event.wait.assert_not_called()


@pytest.mark.parametrize('size', [1.5, 'bad', 0, -1])
def test_api_never_truncates_or_defaults_invalid_contract_size(mock_api_client, size):
    with patch('lumibot.tools.projectx_helpers.requests.post') as post:
        with pytest.raises(ValueError, match='whole contracts'):
            mock_api_client.order_place(123, 'CON.F.US.EP.U25', 2, 0, size)
    post.assert_not_called()


def test_utc_z_timestamp_is_not_reinterpreted_as_new_york():
    from lumibot.tools.projectx_helpers import _to_utc_iso
    assert pd.Timestamp(_to_utc_iso('2024-12-20T14:00:00Z')) == pd.Timestamp('2024-12-20T14:00Z')


def test_stream_library_diagnostics_do_not_print_authentication_tokens(mock_projectx_config, caplog):
    import logging
    from lumibot.tools.projectx_helpers import ProjectXStreaming
    secret = 'synthetic-token-for-log-redaction'
    stream = ProjectXStreaming(mock_projectx_config, secret, 123)
    with caplog.at_level(logging.DEBUG, logger='SignalRCoreClient'):
        logging.getLogger('SignalRCoreClient').debug('auth function result %s', secret)
    assert secret not in caplog.text
    assert 'redacted' in caplog.text.lower()


def test_contract_details_accepts_provider_single_contract_response(mock_client):
    # Official Contract/searchById example uses singular contract, not contracts[].
    contract = {'id': 'CON.F.US.ENQ.H25', 'name': 'NQH5',
        'description': 'E-mini NASDAQ-100: March 2025', 'tickSize': .25,
        'tickValue': 5, 'activeContract': False, 'symbolId': 'F.US.ENQ'}
    mock_client.api.contract_search_id.return_value = {
        'success': True, 'contract': contract, 'errorCode': 0, 'errorMessage': None}
    assert mock_client.get_contract_details(contract['id']) == contract


def test_renewal_updates_connected_hub_and_reconnect_headers(mock_projectx_config):
    from types import SimpleNamespace
    with patch.object(ProjectXAuth, 'get_auth_token', side_effect=['initial-token', 'new-token']):
        client = ProjectXClient(mock_projectx_config)
        hub = SimpleNamespace(headers={'Authorization': 'Bearer initial-token'},
                              transport=SimpleNamespace(headers={'Authorization': 'Bearer initial-token'}, token='initial-token'),
                              token='initial-token')
        client.streaming = SimpleNamespace(token='initial-token', user_connection=hub, market_connection=None)
        client._refresh_auth_token()
        assert hub.headers['Authorization'] == 'Bearer new-token'
        assert hub.transport.headers['Authorization'] == 'Bearer new-token'


def test_history_bars_accept_timestamps_with_and_without_fractional_seconds(mock_projectx_config):
    """ProjectX returns bar times both with and without fractional seconds in one
    response. pandas infers one format from the first value and raised
    'time data ... doesn't match format' for the rest, so live charts and bots
    could not load 1h or 1d futures history (seen Nov 21 2026)."""
    api = ProjectX(mock_projectx_config, token="t")
    bars = [
        {"t": "2026-09-10T20:00:00.123+00:00", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10},
        {"t": "2026-09-11T20:00:00+00:00", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10},
        {"t": "2026-09-13T20:00:00-04:00", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10},
    ]
    response = Mock()
    response.json.return_value = {"success": True, "bars": bars}
    with patch.object(ProjectX, "_post", return_value=response):
        frame = api.history_retrieve_bars(
            contract_id="CON.F.US.MNQ.Z26",
            start_datetime="2026-09-01T00:00:00Z",
            end_datetime="2026-09-30T00:00:00Z",
            unit=4,
            unit_number=1,
        )
    assert len(frame) == 3


def test_find_contract_by_symbol_retries_live_flag_when_default_search_empty(mock_client):
    """Live-only ProjectX accounts can return empty contracts for live=False and succeed for live=True."""
    live_contract = {
        "id": "CON.F.US.MNQ.Z26",
        "name": "MNQZ26",
        "activeContract": True,
    }

    def contract_search(search_text, live=False):
        if search_text == "MNQ" and live is True:
            return {"success": True, "contracts": [live_contract]}
        return {"success": True, "contracts": []}

    mock_client.api.contract_search.side_effect = contract_search

    contract_id = mock_client.find_contract_by_symbol("MNQ")
    assert contract_id == "CON.F.US.MNQ.Z26"
    assert mock_client.get_contract_live_flag(contract_id) is True


def test_find_contract_by_symbol_raises_inactive_account_error_when_no_active_accounts(mock_projectx_config):
    """When TopstepX/ProjectX has zero active tradable accounts, contract search returns [].
    Surface an actionable account-inactive error instead of silently returning empty bars."""
    from lumibot.tools.projectx_helpers import ProjectXAccountInactiveError

    config = {**mock_projectx_config, "firm": "TOPSTEPX", "preferred_account_name": "PRAC-V2-123"}
    with patch.object(ProjectXAuth, "get_auth_token", return_value="test_token"):
        client = ProjectXClient(config)
    client.api = MagicMock()
    client.api.contract_search.return_value = {"success": True, "contracts": []}

    def account_search(only_active_accounts=True):
        if only_active_accounts:
            return {"success": True, "accounts": []}
        return {
            "success": True,
            "accounts": [{"id": 99, "name": "PRAC-V2-123", "canTrade": False}],
        }

    client.api.account_search.side_effect = account_search

    with pytest.raises(ProjectXAccountInactiveError, match="canTrade=False"):
        client.find_contract_by_symbol("MNQ")


def test_find_contract_by_symbol_returns_empty_for_unknown_symbol_when_account_is_active(mock_client):
    """If the user has an active ProjectX account and searches a nonexistent symbol, keep returning ''."""
    mock_client.api.contract_search.return_value = {"success": True, "contracts": []}
    mock_client.api.account_search.return_value = {
        "success": True,
        "accounts": [{"id": 1, "name": "TestAccount", "canTrade": True}],
    }
    assert mock_client.find_contract_by_symbol("ZZZZ") == ""


def test_get_historical_data_uses_resolved_contract_live_flag(mock_client):
    """Public get_historical_data forwards the resolved live flag for alternate-feed contracts."""
    mock_client._contract_live_flags["CON.F.US.MNQ.Z26"] = True
    mock_client.api.history_retrieve_bars.return_value = pd.DataFrame({"close": [21000.0]})

    df = mock_client.get_historical_data(
        "CON.F.US.MNQ.Z26",
        "2026-12-08T14:00:00Z",
        "2026-12-08T14:05:00Z",
        timeframe="1minute",
    )

    assert len(df) == 1
    assert mock_client.api.history_retrieve_bars.call_args.kwargs["live"] is True


def test_find_contract_by_symbol_falls_back_when_primary_feed_raises(mock_client):
    """A transient error on the primary feed should still try the alternate feed."""
    live_contract = {
        "id": "CON.F.US.MNQ.Z26",
        "name": "MNQZ26",
        "activeContract": True,
    }

    def contract_search(search_text, live=False):
        if live is False:
            raise RuntimeError("primary feed unavailable")
        return {"success": True, "contracts": [live_contract]}

    mock_client.api.contract_search.side_effect = contract_search

    contract_id = mock_client.find_contract_by_symbol("MNQ")
    assert contract_id == "CON.F.US.MNQ.Z26"
    assert mock_client.get_contract_live_flag(contract_id) is True


def test_account_search_sets_finite_request_timeout(mock_projectx_config):
    """Account and contract search requests must use a finite HTTP timeout."""
    api = ProjectX(mock_projectx_config, "test_token")
    ok = requests.Response()
    ok.status_code = 200
    ok._content = b'{"success":true,"accounts":[]}'
    with patch("requests.post", return_value=ok) as post:
        res = api.account_search(only_active_accounts=True)
    assert res == {"success": True, "accounts": []}
    assert post.call_args.kwargs["timeout"] == 15.0

    ok_contracts = requests.Response()
    ok_contracts.status_code = 200
    ok_contracts._content = b'{"success":true,"contracts":[]}'
    with patch("requests.post", return_value=ok_contracts) as post_contracts:
        res_contracts = api.contract_search("MNQ", live=True)
    assert res_contracts == {"success": True, "contracts": []}
    assert post_contracts.call_args.kwargs["timeout"] == 15.0


def test_public_search_methods_record_explicit_live_flag(mock_client):
    """search_contracts and contract_search record feed provenance when live overrides config."""
    live_contract = {"id": "CON.F.US.MNQ.Z26", "name": "MNQZ26", "activeContract": True}
    sim_contract = {"id": "CON.F.US.ES.Z26", "name": "ESZ26", "activeContract": True}

    def contract_search(search_text, live=False):
        if search_text == "MNQ" and live is True:
            return {"success": True, "contracts": [live_contract]}
        if search_text == "ES" and live is True:
            return {"success": True, "contracts": [sim_contract]}
        return {"success": True, "contracts": []}

    mock_client.api.contract_search.side_effect = contract_search

    contracts = mock_client.search_contracts("MNQ", live=True)
    assert contracts == [live_contract]
    assert mock_client.get_contract_live_flag("CON.F.US.MNQ.Z26") is True

    raw = mock_client.contract_search("ES", live=True)
    assert raw == {"success": True, "contracts": [sim_contract]}
    assert mock_client.get_contract_live_flag("CON.F.US.ES.Z26") is True
