"""Deterministic validation contract for the future execution engine."""

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class RiskDecision:
    approved: bool
    reasons: tuple[str, ...]


class RiskValidator(Protocol):
    def validate(self, proposal: object, snapshot: object) -> RiskDecision:
        """Evaluate immutable proposal and timestamped portfolio/market snapshot.

        Must enforce limits, buying power, reconciliation, idempotency, data age,
        drawdown and shutdown state before execution. No AI discretion here.
        """


class DenyAllRiskValidator:
    def validate(self, proposal: object, snapshot: object) -> RiskDecision:
        return RiskDecision(False, ("Risk controls are not implemented; execution denied",))
