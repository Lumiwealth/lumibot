"""Validated educational definitions; never executable orders or agent tools."""

import argparse
import json
from importlib.resources import files
from pathlib import Path
from typing import Literal

from pydantic import Field, HttpUrl, model_validator

from quant_lab.data.models import Record


class LegDefinition(Record):
    asset_class: Literal["equity", "option"]
    side: Literal["long", "short", "dynamic"]
    right: Literal["call", "put"] | None = None
    ratio: int = Field(gt=0)
    strike_role: str
    expiration_role: str


class StrategyDefinition(Record):
    strategy_id: str = Field(pattern=r"^[a-z][a-z0-9_]+$")
    version: str = Field(pattern=r"^\d+\.\d+\.\d+$")
    name: str
    description: str
    category: Literal["directional", "neutral", "volatility", "income_hedging"]
    asset_classes: tuple[Literal["equity", "option"], ...]
    legs: tuple[LegDefinition, ...]
    leg_count: int = Field(ge=1)
    market_regimes: tuple[str, ...]
    directional_bias: Literal["bullish", "bearish", "neutral", "dynamic"]
    volatility_exposure: Literal["long", "short", "mixed"]
    risk_type: Literal["defined", "undefined", "path_dependent"]
    entry_conditions: tuple[str, ...]
    exit_conditions: tuple[str, ...]
    expiration_requirements: str
    contract_selection: str
    maximum_profit: str
    maximum_loss: str
    greeks_exposure: str
    liquidity_requirements: str
    assignment_expiration_risks: str
    portfolio_compatibility: str
    references: tuple[HttpUrl, ...]
    validation_status: Literal["draft", "research"]
    execution_eligible: Literal[False]
    supported_brokers: tuple[str, ...] = ()
    candidate_brokers: tuple[str, ...] = ("alpaca",)

    @model_validator(mode="after")
    def coherence(self):
        if len(self.legs) != self.leg_count:
            raise ValueError("leg_count counts distinct configured legs, not contracts")
        if any(leg.asset_class not in self.asset_classes for leg in self.legs):
            raise ValueError("Leg asset class is absent from strategy asset classes")
        if not self.references or not self.entry_conditions or not self.exit_conditions:
            raise ValueError("Strategy requires references and research entry/exit conditions")
        if self.supported_brokers:
            raise ValueError("Draft definitions have no execution-qualified broker")
        return self


class StrategyRegistry:
    def __init__(self, definitions):
        self.definitions = tuple(StrategyDefinition.model_validate(item) for item in definitions)
        identities = [(d.strategy_id, d.version) for d in self.definitions]
        if len(identities) != len(set(identities)):
            raise ValueError("Duplicate strategy identity/version")

    @classmethod
    def load(cls, path: Path | None = None):
        text = (
            path.read_text()
            if path
            else files("quant_lab.strategies").joinpath("catalog.json").read_text()
        )
        return cls(json.loads(text))

    def find(
        self,
        *,
        market_regime=None,
        asset_class=None,
        directional_bias=None,
        volatility_exposure=None,
        leg_count=None,
        risk_type=None,
        supported_broker=None,
        validation_status=None,
        execution_eligible=None,
    ):
        return tuple(
            d
            for d in self.definitions
            if (market_regime is None or market_regime in d.market_regimes)
            and (asset_class is None or asset_class in d.asset_classes)
            and (directional_bias is None or directional_bias == d.directional_bias)
            and (volatility_exposure is None or volatility_exposure == d.volatility_exposure)
            and (leg_count is None or leg_count == d.leg_count)
            and (risk_type is None or risk_type == d.risk_type)
            and (supported_broker is None or supported_broker in d.supported_brokers)
            and (validation_status is None or validation_status == d.validation_status)
            and (execution_eligible is None or execution_eligible == d.execution_eligible)
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", action="store_true")
    args = parser.parse_args()
    print(
        json.dumps(
            StrategyDefinition.model_json_schema()
            if args.schema
            else [d.model_dump(mode="json") for d in StrategyRegistry.load().definitions],
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
