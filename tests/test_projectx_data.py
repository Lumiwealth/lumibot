import pytest
from unittest.mock import MagicMock, patch
import pandas as pd
import datetime as dt

from lumibot.entities import Asset, Bars
from lumibot.data_sources.projectx_data import ProjectXData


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


@pytest.fixture
def projectx_data_source(mock_projectx_config):
    """Create ProjectX data source with mocked dependencies"""
    with patch('lumibot.data_sources.projectx_data.ProjectXClient'):
        data_source = ProjectXData(mock_projectx_config)
        data_source.client = MagicMock()
        return data_source


class TestProjectXDataSource:
    """
    Unit tests for ProjectX data source. These focus on asset resolution
    and contract mapping issues that caused problems.
    """

    def test_quote_uses_provider_book_and_timestamp(self, projectx_data_source):
        # GatewayQuote shape and values from the official ProjectX realtime example.
        payload = {"symbol": "F.US.EP", "symbolName": "/ES", "lastPrice": 2100.25,
                   "bestBid": 2100.0, "bestAsk": 2100.5, "volume": 12000,
                   "lastUpdated": "2024-07-21T13:45:00Z",
                   "timestamp": "2024-07-21T13:45:00Z"}
        projectx_data_source.client.get_market_quote.return_value = payload
        projectx_data_source.get_last_price = MagicMock(return_value=5150.25)
        asset = Asset(symbol='ES', asset_type=Asset.AssetType.CONT_FUTURE)
        quote = projectx_data_source.get_quote(asset)
        assert (quote.price, quote.bid, quote.ask) == (2100.25, 2100.0, 2100.5)
        assert pd.Timestamp(quote.timestamp) == pd.Timestamp(payload['timestamp'])

    def test_missing_book_never_invents_a_spread(self, projectx_data_source):
        projectx_data_source.client.get_market_quote.return_value = None
        projectx_data_source.get_last_price = MagicMock(return_value=5150.25)
        asset = Asset(symbol='ES', asset_type=Asset.AssetType.CONT_FUTURE)
        quote = projectx_data_source.get_quote(asset)
        assert quote.price == 5150.25
        assert quote.bid is None and quote.ask is None
        assert quote.raw_data.get('live') is False

    def test_different_expirations_do_not_share_contract_cache(self, projectx_data_source):
        first = Asset('ES', asset_type=Asset.AssetType.FUTURE, expiration=dt.date(2027, 3, 19))
        second = Asset('ES', asset_type=Asset.AssetType.FUTURE, expiration=dt.date(2027, 6, 18))
        projectx_data_source.client.find_contract_by_symbol.side_effect = [
            'CON.F.US.EP.H27', 'CON.F.US.EP.M27']
        assert projectx_data_source._get_contract_id_from_asset(first) == 'CON.F.US.EP.H27'
        assert projectx_data_source._get_contract_id_from_asset(second) == 'CON.F.US.EP.M27'

    def test_data_source_initialization(self, mock_projectx_config):
        """Test basic data source initialization"""
        with patch('lumibot.data_sources.projectx_data.ProjectXClient'):
            data_source = ProjectXData(mock_projectx_config)
            assert data_source.name == "data_source"  # Inherited from parent DataSource class
            assert data_source.firm == "TEST"

    def test_data_source_initialization_defers_projectx_client_auth(self, mock_projectx_config):
        """ProjectX data source should not authenticate until a data method needs the client."""
        with patch('lumibot.data_sources.projectx_data.ProjectXClient') as mock_client:
            data_source = ProjectXData(mock_projectx_config)

            mock_client.assert_not_called()
            assert data_source.client._client is None

    def test_data_source_lazy_client_captures_constructor_patch(self, mock_projectx_config):
        """A constructor-scoped ProjectXClient patch should still be used on first client access."""
        class DummyClient:
            def __init__(self, config):
                self.config = config

            def find_contract_by_symbol(self, symbol):
                return f"CON.F.US.{symbol}.Z25"

        with patch('lumibot.data_sources.projectx_data.ProjectXClient', DummyClient):
            data_source = ProjectXData(mock_projectx_config)

        assert data_source.client.find_contract_by_symbol("MES") == "CON.F.US.MES.Z25"
        assert isinstance(data_source.client._client, DummyClient)

    def test_timespan_parsing(self, projectx_data_source):
        """Test timespan parsing for ProjectX unit conversion"""

        # Test various timespan formats
        test_cases = [
            ("second", 1, 1),
            ("1second", 1, 1),
            ("minute", 2, 1),
            ("1minute", 2, 1),
            ("5minute", 2, 5),
            ("15minute", 2, 15),
            ("hour", 3, 1),
            ("1hour", 3, 1),
            ("4hour", 3, 4),
            ("day", 4, 1),
            ("1day", 4, 1),
            ("week", 5, 1),
            ("month", 6, 1),
        ]

        for timespan, expected_unit, expected_number in test_cases:
            unit, unit_number = projectx_data_source._parse_timespan(timespan)
            assert unit == expected_unit, f"Failed for {timespan}: expected {expected_unit}, got {unit}"
            assert unit_number == expected_number, f"Failed for {timespan}: expected {expected_number}, got {unit_number}"

    def test_projectx_unit_mapping(self, projectx_data_source):
        """Test ProjectX unit mapping"""

        # Test unit name to ProjectX unit mapping - using correct attribute name
        unit_mappings = projectx_data_source.TIME_UNIT_MAPPING
        assert unit_mappings["second"] == 1
        assert unit_mappings["minute"] == 2
        assert unit_mappings["hour"] == 3
        assert unit_mappings["day"] == 4
        assert unit_mappings["week"] == 5
        assert unit_mappings["month"] == 6

    def test_get_historical_prices_bars_conversion(self, projectx_data_source):
        """Test historical price retrieval and bars conversion"""

        # Mock the _get_contract_id_from_asset method
        projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="CON.F.US.MES.U25")

        # Mock empty DataFrame return (simulate no data)
        projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=pd.DataFrame())

        # Test historical prices retrieval
        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        bars = projectx_data_source.get_historical_prices(asset, 10, "minute")

        # Should return None when no data available
        assert bars is None

    def test_get_last_price(self, projectx_data_source):
        """Test last price retrieval"""

        # Mock _get_contract_id_from_asset to return a valid contract ID
        projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="test_contract_id")

        # Mock client.history_retrieve_bars to return bars with price data
        mock_df = pd.DataFrame({
            'close': [5150.25]
        })
        projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=mock_df)

        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        price = projectx_data_source.get_last_price(asset)

        assert price == 5150.25
        projectx_data_source.client.history_retrieve_bars.assert_called_once()

    def test_dividends_not_supported(self, projectx_data_source):
        """Test that dividends return 0 for futures broker"""
        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)

        # get_yesterday_dividend returns 0.0, doesn't raise exception
        dividend = projectx_data_source.get_yesterday_dividend(asset)
        assert dividend == 0.0

    def test_option_chains_not_supported(self, projectx_data_source):
        """Test that option chains are not supported for futures broker"""
        asset = Asset(symbol="SPY", asset_type=Asset.AssetType.STOCK)

        with pytest.raises(NotImplementedError, match="ProjectX is a futures data source - options chains are not supported"):
            projectx_data_source.get_chains(asset)

    def test_get_bars_with_contract_found(self, projectx_data_source):
        """Test get_bars when contract is found and data is available"""

        # Mock successful contract lookup
        projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="CON.F.US.MES.U25")

        # Mock successful bars retrieval
        mock_df = pd.DataFrame({
            'time': pd.date_range('2024-01-15 09:30:00', periods=2, freq='1min'),
            'open': [5150.0, 5152.0],
            'high': [5155.0, 5157.0],
            'low': [5148.0, 5151.0],
            'close': [5152.0, 5156.0],
            'volume': [1000, 1200]
        })
        projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=mock_df)

        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        bars = projectx_data_source.get_bars(asset, 2, "minute")

        # Should return Bars object
        assert isinstance(bars, Bars)
        assert len(bars.df) == 2
        assert bars.asset == asset
        assert bars.source == "PROJECTX"  # Source is uppercase

    def test_contract_search_multiple_formats(self, projectx_data_source):
        """
        Test contract search handles multiple potential contract formats.
        Asset class returns multiple formats: ['MESU25', 'MES.U25', 'MESU2025']
        """

        # Mock Asset class to return multiple potential formats
        with patch.object(Asset, 'get_potential_futures_contracts') as mock_contracts:
            with patch.object(projectx_data_source.client, "find_contract_by_symbol") as mock_api_lookup:
                mock_api_lookup.return_value = "CON.F.US.MES.Z25"
                mock_contracts.return_value = ['MESU25', 'MES.U25', 'MESU2025']

                # Mock client method to return valid contract
                assert not projectx_data_source._contract_cache
                asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
                contract_id = projectx_data_source._get_contract_id_from_asset(asset)

                # Should find contract using API logic
                assert contract_id == "CON.F.US.MES.Z25"
                assert mock_api_lookup.call_count == 1
                mock_contracts.assert_not_called()
                assert projectx_data_source._contract_cache

                # Subsequent call should hit cache
                mock_api_lookup.reset_mock()
                contract_id = projectx_data_source._get_contract_id_from_asset(asset)
                assert contract_id == "CON.F.US.MES.Z25"
                mock_api_lookup.assert_not_called()
                mock_contracts.assert_not_called()

                # A failed provider lookup cannot fabricate an execution contract.
                projectx_data_source._contract_cache.clear()
                mock_api_lookup.return_value = None
                contract_id = projectx_data_source._get_contract_id_from_asset(asset)
                mock_contracts.assert_not_called()
                assert contract_id is None

    def test_error_handling_no_contracts_found(self, projectx_data_source):
        """Test error handling when no contracts are found"""

        # Mock empty contract lookup - need to mock both Asset method and client method
        projectx_data_source.client.find_contract_by_symbol = MagicMock(return_value=None)

        with patch.object(Asset, 'get_potential_futures_contracts') as mock_contracts:
            mock_contracts.side_effect = Exception("Asset resolution failed")  # Force fallback to client

            asset = Asset(symbol="UNKNOWN", asset_type=Asset.AssetType.CONT_FUTURE)

            # Should return None when no contract found
            contract_id = projectx_data_source._get_contract_id_from_asset(asset)
            assert contract_id is None

    def test_get_contract_details(self, projectx_data_source):
        """Test contract details retrieval"""

        # Mock successful contract lookup
        projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="CON.F.US.MES.U25")

        # Mock contract details response
        mock_response = {
            "success": True,
            "contract": {
                "ContractId": "CON.F.US.MES.U25",
                "Symbol": "MES", 
                "Description": "E-mini S&P 500 Future",
                "TickSize": 0.25
            }
        }
        projectx_data_source.client.contract_search_id = MagicMock(return_value=mock_response)

        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        details = projectx_data_source.get_contract_details(asset)

        assert details["Symbol"] == "MES"
        assert details["TickSize"] == 0.25

    def test_search_contracts(self, projectx_data_source):
        """Test contract search functionality"""

        # Mock contract search response
        mock_response = {
            "success": True,
            "contracts": [
                {
                    "ContractId": "CON.F.US.MES.U25",
                    "Symbol": "MES",
                    "Description": "E-mini S&P 500 Future"
                }
            ]
        }
        projectx_data_source.client.contract_search = MagicMock(return_value=mock_response)

        contracts = projectx_data_source.search_contracts("MES")

        assert len(contracts) == 1
        assert contracts[0]["Symbol"] == "MES"

    def test_get_quote(self, projectx_data_source):
        """Test quote retrieval"""
        from lumibot.entities import Quote

        # A real GatewayQuote supplies each side independently.
        projectx_data_source.client.get_market_quote.return_value = {
            "lastPrice": 5150.25, "bestBid": 5150., "bestAsk": 5150.5,
            "timestamp": "2024-07-21T13:45:00Z"}
        projectx_data_source.get_last_price = MagicMock(return_value=5150.25)

        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        quote = projectx_data_source.get_quote(asset)

        assert isinstance(quote, Quote)
        assert quote.asset == asset
        assert quote.price == 5150.25
        assert quote.bid is not None
        assert quote.ask is not None
        assert quote.timestamp is not None

    def test_get_bars_from_datetime(self, projectx_data_source):
        """Test historical bars between specific datetime range"""

        # Mock successful contract lookup
        projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="CON.F.US.MES.U25")

        # Mock successful bars retrieval
        mock_df = pd.DataFrame({
            'time': pd.date_range('2024-01-15 09:30:00', periods=1, freq='1min', tz='America/New_York'),
            'open': [5150.0],
            'high': [5155.0],
            'low': [5148.0],
            'close': [5152.0],
            'volume': [1000]
        })
        projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=mock_df)

        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        start_time = dt.datetime(2024, 1, 15, 9, 30)
        end_time = dt.datetime(2024, 1, 15, 10, 30)

        bars = projectx_data_source.get_bars_from_datetime(asset, start_time, end_time, "minute")

        # Should return Bars object
        assert isinstance(bars, Bars)
        assert len(bars.df) == 1
        assert bars.asset == asset


class TestProjectXDataSourceIntegration:
    """
    Integration tests for ProjectX data source workflows.
    """

    def test_full_historical_data_workflow(self, projectx_data_source):
        """Test complete historical data retrieval workflow"""

        # Mock successful contract lookup
        projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="CON.F.US.MES.U25")

        # Mock historical data
        mock_df = pd.DataFrame({
            'time': pd.date_range('2024-01-15 09:30:00', periods=2, freq='1min'),
            'open': [5150.0, 5152.0],
            'high': [5155.0, 5157.0],
            'low': [5148.0, 5151.0],
            'close': [5152.0, 5156.0],
            'volume': [1000, 1200]
        })
        projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=mock_df)

        # Test full workflow
        asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
        bars = projectx_data_source.get_historical_prices(asset, 10, "minute")

        # Verify complete workflow
        assert isinstance(bars, Bars)
        assert len(bars.df) == 2
        assert bars.asset.symbol == "MES"
        assert bars.source == "PROJECTX"  # Source is uppercase


def test_history_range_has_utc_sorted_index_and_pages(projectx_data_source):
    asset = Asset('ES', asset_type=Asset.AssetType.CONT_FUTURE)
    source = projectx_data_source
    source.HISTORY_PAGE_SIZE = 2
    # RetrieveBars documented descending payload, converted by ProjectXClient.
    def frame(hours):
        return pd.DataFrame([{'datetime': f'2024-12-20T{hour}:00:00+00:00',
                              'open': 2208.1, 'high': 2217., 'low': 2206.7,
                              'close': 2210.1, 'volume': 87} for hour in hours])
    source.client.history_retrieve_bars.side_effect = [frame(['14', '13']), frame(['12', '11']), frame(['10'])]
    bars = source.get_bars_from_datetime(asset, pd.Timestamp('2024-12-20T10:00Z'),
                                        pd.Timestamp('2024-12-20T15:00Z'), 'hour')
    assert isinstance(bars.df.index, pd.DatetimeIndex)
    assert bars.df.index.tz is not None
    assert bars.df.index.tz_convert('UTC')[0] == pd.Timestamp('2024-12-20T10:00Z')
    assert bars.df.index.is_monotonic_increasing
    assert len(bars.df) == 5
    calls = source.client.history_retrieve_bars.call_args_list
    assert len(calls) == 3
    assert all(call.kwargs['include_partial_bar'] is False for call in calls)
    assert pd.Timestamp(calls[1].kwargs['end_datetime']) < pd.Timestamp('2024-12-20T13:00Z')


def test_projectx_backtest_uses_simulation_clock_without_forming_close(projectx_data_source):
    from lumibot.backtesting import ProjectXBacktesting
    asset = Asset('ES', asset_type=Asset.AssetType.CONT_FUTURE, multiplier=50)
    frame = pd.DataFrame({'open': [2100., 2101., 2102.], 'high': [2101., 2102., 2103.],
                          'low': [2099., 2100., 2101.], 'close': [2100.5, 2101.5, 2102.5],
                          'volume': [87, 536, 180]},
                         index=pd.date_range('2024-12-20T14:00Z', periods=3, freq='min'))
    projectx_data_source.get_bars_from_datetime = MagicMock(return_value=Bars(frame, 'PROJECTX', asset))
    source = ProjectXBacktesting(pd.Timestamp('2024-12-20T14:00Z').to_pydatetime(),
        pd.Timestamp('2024-12-20T14:03Z').to_pydatetime(), projectx_data=projectx_data_source,
        assets=[asset], show_progress_bar=False)
    source._update_datetime(pd.Timestamp('2024-12-20T14:01Z').to_pydatetime())
    history = source.get_historical_prices(asset, 10, 'minute')
    assert list(history.df.close) == [2100.5]
    assert source.get_last_price(asset) == 2101.
    assert source.get_quote(asset).bid is None


def test_contract_lookup_does_not_invent_a_contract(projectx_data_source):
    source = projectx_data_source
    source.client.find_contract_by_symbol.return_value = ''
    assert source._get_contract_id_from_asset(Asset('ES', asset_type=Asset.AssetType.CONT_FUTURE)) is None


def test_cached_projectx_history_preserves_multiplier_for_recreated_asset(projectx_data_source):
    from lumibot.backtesting import ProjectXBacktesting

    provider_asset = Asset('MES', asset_type='cont_future', multiplier=5)
    frame = pd.DataFrame({'open': [2100., 2101.], 'high': [2101., 2102.],
                          'low': [2099., 2100.], 'close': [2100.5, 2101.5],
                          'volume': [87, 536]},
                         index=pd.date_range('2024-12-20T14:00Z', periods=2, freq='min'))
    projectx_data_source.get_bars_from_datetime = MagicMock(return_value=Bars(frame, 'PROJECTX', provider_asset))
    source = ProjectXBacktesting(pd.Timestamp('2024-12-20T14:00Z').to_pydatetime(),
        pd.Timestamp('2024-12-20T14:02Z').to_pydatetime(), projectx_data=projectx_data_source,
        assets=[provider_asset], show_progress_bar=False)
    strategy_asset = Asset('MES', asset_type='cont_future')
    assert strategy_asset is not provider_asset
    assert strategy_asset.multiplier == 1

    assert source.get_last_price(strategy_asset) == 2100.
    assert strategy_asset.multiplier == 5
    assert projectx_data_source.get_bars_from_datetime.call_count == 1


def test_normal_projectx_backtest_executes_long_and_short_with_fees(projectx_data_source, monkeypatch):
    from lumibot.backtesting import ProjectXBacktesting
    from lumibot.strategies import Strategy
    from lumibot.entities import TradingFee
    monkeypatch.setenv('BACKTESTING_DATA_SOURCE', 'projectx')
    frame = pd.DataFrame({'open': [2100. + i for i in range(10)],
                          'high': [2101. + i for i in range(10)],
                          'low': [2099. + i for i in range(10)],
                          'close': [2100.5 + i for i in range(10)],
                          'volume': [87] * 10},
                         index=pd.date_range('2024-12-20T14:00Z', periods=10, freq='min'))
    asset = Asset('ES', asset_type='cont_future', multiplier=50)
    projectx_data_source.get_bars_from_datetime = MagicMock(return_value=Bars(frame, 'PROJECTX', asset))

    class ContractRoundTrip(Strategy):
        def initialize(self):
            self.sleeptime = '1M'
            self.set_market('us_futures')
            self.vars.iteration = 0
        def on_trading_iteration(self):
            self.vars.iteration += 1
            side = {1: 'buy', 3: 'sell', 5: 'sell', 7: 'buy'}.get(self.vars.iteration)
            if side:
                self.submit_order(self.create_order(asset, 1, side))

    result, strategy = ContractRoundTrip.run_backtest(ProjectXBacktesting,
        frame.index[0].to_pydatetime(), (frame.index[-1] + pd.Timedelta(minutes=1)).to_pydatetime(),
        projectx_data=projectx_data_source, assets=[asset], budget=150000, benchmark_asset=None,
        buy_trading_fees=[TradingFee(flat_fee=2.5)], sell_trading_fees=[TradingFee(flat_fee=2.5)],
        show_plot=False, show_tearsheet=False, save_tearsheet=False, save_stats_file=False,
        show_progress_bar=False, analyze_backtest=False)
    fills = [order for order in strategy.broker.get_all_orders() if order.is_filled()]
    assert len(fills) == 4
    assert not [p for p in strategy.get_positions() if p.asset.asset_type == 'cont_future' and p.quantity]
    assert result is not None


def test_projectx_data_propagates_inactive_account_error(projectx_data_source):
    from lumibot.tools.projectx_helpers import ProjectXAccountInactiveError

    projectx_data_source.client.find_contract_by_symbol.side_effect = ProjectXAccountInactiveError(
        "Preferred account 'PRAC-V2-123' is inactive or not tradable on ProjectX (canTrade=False); active accounts: []."
    )
    asset = Asset(symbol="MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    with pytest.raises(ProjectXAccountInactiveError, match="canTrade=False"):
        projectx_data_source.get_historical_prices(asset, 10, "hour")


def test_projectx_data_passes_matched_contract_live_flag_to_history(projectx_data_source):
    projectx_data_source._get_contract_id_from_asset = MagicMock(return_value="CON.F.US.MNQ.Z26")
    projectx_data_source.client.get_contract_live_flag = MagicMock(return_value=True)
    mock_df = pd.DataFrame({
        "time": pd.date_range("2026-12-08 14:00:00", periods=2, freq="1min"),
        "open": [21000.0, 21001.0],
        "high": [21005.0, 21006.0],
        "low": [20995.0, 20999.0],
        "close": [21002.0, 21004.0],
        "volume": [100, 120],
    })
    projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=mock_df)
    asset = Asset(symbol="MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    bars = projectx_data_source.get_historical_prices(asset, 2, "minute")
    assert bars is not None
    assert projectx_data_source.client.history_retrieve_bars.call_args.kwargs["live"] is True


def test_projectx_data_get_bars_from_datetime_uses_resolved_live_flag(projectx_data_source):
    from datetime import datetime

    projectx_data_source.client.find_contract_by_symbol = MagicMock(return_value="CON.F.US.MNQ.Z26")
    projectx_data_source.client.get_contract_live_flag = MagicMock(return_value=True)
    mock_df = pd.DataFrame({
        "time": pd.date_range("2026-12-08 14:00:00", periods=2, freq="1min", tz="UTC"),
        "open": [21000.0, 21001.0],
        "high": [21005.0, 21006.0],
        "low": [20995.0, 20999.0],
        "close": [21002.0, 21004.0],
        "volume": [100, 120],
    })
    projectx_data_source.client.history_retrieve_bars = MagicMock(return_value=mock_df)
    asset = Asset(symbol="MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    bars = projectx_data_source.get_bars_from_datetime(
        asset,
        datetime(2026, 12, 8, 9, 0),
        datetime(2026, 12, 8, 9, 5),
        timespan="minute",
    )
    assert bars is not None
    assert projectx_data_source.client.history_retrieve_bars.call_args.kwargs["live"] is True
    assert bars._raw == {"live": True}
    # Retained on ProjectXData even if a replacement client has no record for the cached contract ID.
    projectx_data_source.client.get_contract_live_flag = MagicMock(return_value=None)
    assert projectx_data_source._contract_live_flag("CON.F.US.MNQ.Z26") is True
