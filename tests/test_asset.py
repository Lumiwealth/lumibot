import datetime
from decimal import Decimal
from types import SimpleNamespace
from collections.abc import Hashable
from unittest.mock import patch

import pytest

from lumibot.entities.asset import Asset


def test_option_expiration_string_becomes_a_date():
    asset = Asset(
        "AAPL",
        asset_type=Asset.AssetType.OPTION,
        expiration="2027-01-15",
        strike=100,
        right="CALL",
    )
    assert asset.expiration == datetime.date(2027, 1, 15)
    assert asset.expiration.strftime("%Y%m%d") == "20270115"


def test_check_default_asset_name():
    asset = Asset(symbol="ABC")
    assert asset.symbol == "ABC"


def test_check_default_asset_type():
    asset = Asset(symbol="ABC")
    assert asset.asset_type == "stock"


def test_check_defaults_with_stock():
    asset = Asset(symbol="ABC")

    assert asset.asset_type == "stock"
    assert asset.expiration is None
    assert asset.right is None
    assert asset.multiplier == 1


@pytest.mark.parametrize("multiplier", [1, 10, 50, 100, 150])
def test_option_preserves_explicit_contract_multiplier_and_serialization(multiplier):
    asset = Asset("SPY", asset_type="option", expiration=datetime.date(2026, 12, 18),
                  strike=600, right="CALL", multiplier=multiplier)
    assert asset.multiplier == multiplier
    assert Asset.from_dict(asset.to_dict()).multiplier == multiplier


@pytest.mark.parametrize("asset_type,expected", [("option", 100), ("future", 1),
                                                  ("stock", 1), ("crypto", 1), ("forex", 1)])
def test_omitted_contract_multiplier_keeps_asset_type_default(asset_type, expected):
    assert Asset("TEST", asset_type=asset_type).multiplier == expected


def test_future_preserves_provider_contract_multiplier():
    asset = Asset("ES", asset_type="future", expiration=datetime.date(2026, 12, 18), multiplier=50)
    assert asset.multiplier == 50
    assert Asset.from_dict(asset.to_dict()).multiplier == 50


@pytest.mark.parametrize("asset_type,expected", [("option", 100), ("stock", 1), ("future", 1)])
def test_strategy_asset_factory_keeps_omitted_multiplier_default(asset_type, expected):
    from lumibot.strategies import Strategy

    assert Strategy.create_asset(None, "TEST", asset_type=asset_type).multiplier == expected


@pytest.mark.parametrize("multiplier", [1, 10, 50, 150])
def test_strategy_asset_factory_preserves_explicit_option_multiplier(multiplier):
    from lumibot.strategies import Strategy

    asset = Strategy.create_asset(None, "TEST", asset_type="option", multiplier=multiplier)
    assert asset.multiplier == multiplier


@pytest.mark.parametrize("asset_type", ["option", "future"])
@pytest.mark.parametrize("supplied,expected", [("10", 10), ("50.0", 50), ("0.5", 0.5), (Decimal("50"), 50)])
def test_contract_multiplier_is_numeric_for_valuation_and_serialization(asset_type, supplied, expected):
    asset = Asset("TEST", asset_type=asset_type, multiplier=supplied)
    assert asset.multiplier == expected
    assert 3.5 * 2 * asset.multiplier == pytest.approx(7 * expected)
    assert Asset.from_dict(asset.to_dict()).multiplier == expected


@pytest.mark.parametrize("multiplier", [True, False, 0, -1, float("nan"), float("inf"), "", "unknown", "0", "-1", "nan"])
def test_invalid_contract_multiplier_is_rejected(multiplier):
    with pytest.raises(ValueError, match="multiplier.*positive finite"):
        Asset("SPY", asset_type="option", multiplier=multiplier)


@pytest.mark.parametrize("asset_type", ["option", "future"])
def test_ibkr_position_parser_retains_numeric_contract_terms(asset_type):
    from lumibot.brokers.interactive_brokers import InteractiveBrokers

    broker = SimpleNamespace(_normalize_symbol_for_internal=lambda symbol, **kwargs: symbol)
    position = InteractiveBrokers._parse_broker_position(broker, {
        "symbol": "SPY" if asset_type == "option" else "ES",
        "asset_type": asset_type, "expiration": datetime.date(2026, 12, 18),
        "strike": 600, "right": "CALL", "multiplier": "50", "position": 2,
    }, "synthetic")
    assert position.asset.multiplier == 50
    assert 3.5 * float(position.quantity) * position.asset.multiplier == 350


def test_is_hashable():
    asset = Asset(symbol="ABC")
    assert isinstance(asset, Hashable)


def test_extra_attributes_at_initialization():
    # Ignore extra attributes during model initialization.
    with pytest.raises(Exception):
        Asset(symbol="ABC", extra_attribute=1)


def test_instances_equal():
    a = Asset(
        symbol="ABC",
        asset_type="option",
        expiration=datetime.date(2020, 1, 1),
        strike=150,
        right="CALL",
        multiplier=100,
    )
    b = Asset(
        symbol="ABC",
        asset_type="option",
        expiration=datetime.date(2020, 1, 1),
        strike=150,
        right="CALL",
        multiplier=100,
    )

    assert a == b


def test_symbol2asset():
    asset = Asset.symbol2asset("ABC")
    assert asset.symbol == "ABC"
    assert asset.asset_type == "stock"

    asset = Asset.symbol2asset("ABC200101C00150000")
    assert asset.symbol == "ABC"
    assert asset.asset_type == "option"
    assert asset.expiration == datetime.date(2020, 1, 1)
    assert asset.strike == 150
    assert asset.right == "CALL"


@pytest.mark.parametrize("param", ["not_call_or_CALL", "not_put_or_PUT", "CALLS", "PUTS"])
def test_right_validator(param):
    with pytest.raises(Exception):
        Asset(symbol="ABC", right=param)


@pytest.mark.parametrize("param", ["bonds", "cash", "swaptions"])
def test_asset_types_validator(param):
    with pytest.raises(Exception):
        Asset(symbol="ABC", asset_type=param)


# Continuous Futures Tests

def test_continuous_futures_asset_creation():
    """Test creation of continuous futures assets."""
    asset = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    assert asset.symbol == "ES"
    assert asset.asset_type == Asset.AssetType.CONT_FUTURE
    assert asset.multiplier == 1  # Default multiplier

def test_resolve_continuous_futures_contract():
    """Test resolution of continuous futures contracts."""
    # Test ES futures - just check that it returns a valid contract format
    asset = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    contract = asset.resolve_continuous_futures_contract()
    
    # Should return a contract in the format SYMBOLMM[M]YY
    assert isinstance(contract, str)
    assert contract.startswith("ES")
    assert len(contract) >= 5  # At least ESXYY format
    
    # Test MES futures
    asset = Asset(symbol="MES", asset_type=Asset.AssetType.CONT_FUTURE)
    contract = asset.resolve_continuous_futures_contract()
    assert isinstance(contract, str)
    assert contract.startswith("MES")


def test_resolve_continuous_futures_contract_year_digits():
    """Continuous futures should support 1-, 2-, and 4-digit year formats."""
    asset = Asset(symbol="MNQ", asset_type=Asset.AssetType.CONT_FUTURE)
    reference = datetime.datetime(2025, 9, 16)

    two_digit = asset.resolve_continuous_futures_contract(reference_date=reference, year_digits=2)
    one_digit = asset.resolve_continuous_futures_contract(reference_date=reference, year_digits=1)
    four_digit = asset.resolve_continuous_futures_contract(reference_date=reference, year_digits=4)

    assert two_digit == "MNQZ25"
    assert one_digit == "MNQZ5"
    assert four_digit == "MNQZ2025"


def test_resolve_continuous_futures_contract_rolls_on_rule_date():
    """Verify contracts roll eight business days before the third Friday."""
    asset = Asset(symbol="MNQ", asset_type=Asset.AssetType.CONT_FUTURE)

    before_roll = datetime.datetime(2025, 9, 8)
    after_roll = datetime.datetime(2025, 9, 10)

    contract_before = asset.resolve_continuous_futures_contract(reference_date=before_roll)
    contract_after = asset.resolve_continuous_futures_contract(reference_date=after_roll)

    assert contract_before.startswith("MNQU")
    assert contract_after.startswith("MNQZ")


def test_get_potential_futures_contracts():
    """Test getting potential futures contracts."""
    asset = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    contracts = asset.get_potential_futures_contracts()
    
    # Should return a list with contracts
    assert isinstance(contracts, list)
    assert len(contracts) > 0
    # All contracts should start with the base symbol
    for contract in contracts:
        assert contract.startswith("ES")

def test_futures_contract_resolution_monthly_cycles():
    """Test contract resolution across different monthly cycles."""
    # Test that the resolution works for different symbols and months
    # We'll test the actual functionality without mocking datetime
    
    test_symbols = ["ES", "NQ", "RTY"]
    
    for symbol in test_symbols:
        asset = Asset(symbol=symbol, asset_type=Asset.AssetType.CONT_FUTURE)
        contract = asset.resolve_continuous_futures_contract()
        
        # Verify we get a valid contract format
        assert isinstance(contract, str)
        assert contract.startswith(symbol)
        assert len(contract) >= len(symbol) + 2  # At least symbol + month + year

def test_different_futures_symbols():
    """Test contract resolution for different futures symbols."""
    test_symbols = ["ES", "MES", "NQ", "MNQ", "RTY", "CL", "GC"]
    
    for symbol in test_symbols:
        asset = Asset(symbol=symbol, asset_type=Asset.AssetType.CONT_FUTURE)
        contract = asset.resolve_continuous_futures_contract()
        assert isinstance(contract, str)
        assert contract.startswith(symbol), f"Contract {contract} should start with {symbol}"

def test_continuous_futures_equality():
    """Test that continuous futures assets are equal when they should be."""
    asset1 = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    asset2 = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    
    assert asset1 == asset2
    assert hash(asset1) == hash(asset2)

def test_continuous_futures_inequality():
    """Test that different continuous futures assets are not equal."""
    asset1 = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    asset2 = Asset(symbol="NQ", asset_type=Asset.AssetType.CONT_FUTURE)
    
    assert asset1 != asset2
    assert hash(asset1) != hash(asset2)

def test_futures_contract_with_year_rollover():
    """Test contract resolution across year boundaries."""
    # Test near end of year - should roll to next year's contracts
    asset = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    contract = asset.resolve_continuous_futures_contract()
    
    # Should return a valid contract format
    assert isinstance(contract, str)
    assert contract.startswith("ES")
    assert len(contract) >= 5

def test_asset_type_enum_values():
    """Test that AssetType enum has the expected values."""
    assert hasattr(Asset.AssetType, 'CONT_FUTURE')
    assert Asset.AssetType.CONT_FUTURE == "cont_future"

def test_continuous_futures_string_representation():
    """Test string representation of continuous futures assets."""
    asset = Asset(symbol="ES", asset_type=Asset.AssetType.CONT_FUTURE)
    str_repr = str(asset)

    # Should contain the symbol at minimum
    assert "ES" in str_repr


def test_futures_options_different_underlier_months_do_not_collide():
    """Options sharing root/expiry/strike/right on different futures months must have distinct dict keys."""
    from lumibot.entities import Order, Position

    es_mar = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=datetime.date(2027, 3, 19), multiplier=50)
    es_jun = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=datetime.date(2027, 6, 18), multiplier=50)

    opt_mar = Asset(
        "ES",
        asset_type=Asset.AssetType.OPTION,
        expiration=datetime.date(2027, 2, 19),
        strike=6000,
        right="CALL",
        multiplier=50,
        underlying_asset=es_mar,
    )
    opt_mar_dup = Asset(
        "ES",
        asset_type=Asset.AssetType.OPTION,
        expiration=datetime.date(2027, 2, 19),
        strike=6000,
        right="CALL",
        multiplier=50,
        underlying_asset=Asset(
            "ES", asset_type=Asset.AssetType.FUTURE, expiration=datetime.date(2027, 3, 19), multiplier=50
        ),
    )
    opt_jun = Asset(
        "ES",
        asset_type=Asset.AssetType.OPTION,
        expiration=datetime.date(2027, 2, 19),
        strike=6000,
        right="CALL",
        multiplier=50,
        underlying_asset=es_jun,
    )
    opt_equity_es = Asset(
        "ES",
        asset_type=Asset.AssetType.OPTION,
        expiration=datetime.date(2027, 2, 19),
        strike=6000,
        right="CALL",
        multiplier=100,
    )

    assert opt_mar == opt_mar_dup
    assert hash(opt_mar) == hash(opt_mar_dup)
    assert opt_mar != opt_jun
    assert opt_mar != opt_equity_es
    assert opt_jun != opt_equity_es

    quotes = {opt_mar: 120.5, opt_jun: 145.0, opt_equity_es: 5.0}
    assert len(quotes) == 3
    assert quotes[opt_mar_dup] == 120.5
    assert quotes[opt_jun] == 145.0
    assert quotes[opt_equity_es] == 5.0

    for asset in (opt_mar, opt_jun):
        assert Asset.from_dict(asset.to_dict()) == asset
        assert Asset.from_dict(asset.to_minimal_dict()) == asset
        order = Order("strat", asset, 1, "buy", limit_price=120.5)
        assert Order.from_dict(order.to_dict()).asset == asset
        pos = Position("strat", asset, 1)
        assert Position.from_dict(pos.to_dict()).asset == asset

    # Legacy equity & index option equality/hash must remain 100% unchanged regardless of underlying_asset.
    spy_plain = Asset("SPY", asset_type="option", expiration=datetime.date(2027, 1, 15), strike=500, right="CALL")
    spy_with_underlier = Asset(
        "SPY",
        asset_type="option",
        expiration=datetime.date(2027, 1, 15),
        strike=500,
        right="CALL",
        underlying_asset=Asset("SPY", asset_type="stock"),
    )
    assert spy_plain == spy_with_underlier
    assert hash(spy_plain) == hash(spy_with_underlier)
    assert "underlying_asset" not in spy_with_underlier.to_minimal_dict()

    spx_plain = Asset("SPX", asset_type="option", expiration=datetime.date(2027, 1, 15), strike=6000, right="PUT")
    spx_with_underlier = Asset(
        "SPX",
        asset_type="option",
        expiration=datetime.date(2027, 1, 15),
        strike=6000,
        right="PUT",
        underlying_asset=Asset("SPX", asset_type="index"),
    )
    assert spx_plain == spx_with_underlier
    assert hash(spx_plain) == hash(spx_with_underlier)
    assert "underlying_asset" not in spx_with_underlier.to_minimal_dict()
