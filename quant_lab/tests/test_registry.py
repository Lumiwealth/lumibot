import json

import pytest
from pydantic import ValidationError

from quant_lab.strategies.registry import StrategyDefinition, StrategyRegistry


def test_all_requested_strategy_definitions_are_drafts_and_ineligible():
    registry = StrategyRegistry.load()
    assert len(registry.definitions) == 20
    assert len({item.strategy_id for item in registry.definitions}) == 20
    assert not registry.find(execution_eligible=True)
    assert not registry.find(supported_broker="alpaca")
    assert all(d.validation_status == "draft" for d in registry.definitions)


@pytest.mark.parametrize(
    "changes",
    [
        {"execution_eligible": True},
        {"validation_status": "approved"},
        {"leg_count": 99},
        {"supported_brokers": ["alpaca"]},
        {"surprise": "field"},
        {"references": []},
    ],
)
def test_registry_rejects_invalid_or_execution_eligible_definitions(changes):
    item = StrategyRegistry.load().definitions[0].model_dump(mode="json")
    item.update(changes)
    with pytest.raises(ValidationError):
        StrategyRegistry([item])


def test_registry_discovery_filters_and_duplicates():
    registry = StrategyRegistry.load()
    assert registry.find(market_regime="uptrend", directional_bias="bullish", asset_class="option")
    assert registry.find(volatility_exposure="short", leg_count=4, risk_type="defined")
    assert len(registry.find(validation_status="draft")) == 20
    item = registry.definitions[0]
    with pytest.raises(ValueError, match="Duplicate"):
        StrategyRegistry([item, item])
    assert StrategyDefinition.model_json_schema()["additionalProperties"] is False


def test_checked_in_json_schema_matches_runtime():
    from importlib.resources import files

    checked_in = json.loads(
        files("quant_lab.strategies").joinpath("strategy.schema.json").read_text()
    )
    assert checked_in == StrategyDefinition.model_json_schema()


def test_research_record_does_not_claim_unperformed_results():
    from importlib.resources import files

    from quant_lab.research.records import ResearchRecord

    raw = json.loads(files("quant_lab.research").joinpath("RESEARCH_TEMPLATE.json").read_text())
    note = ResearchRecord.model_validate(raw)
    assert note.results is None
    raw["status"] = "validated"
    with pytest.raises(ValidationError, match="reproducible"):
        ResearchRecord.model_validate(raw)
