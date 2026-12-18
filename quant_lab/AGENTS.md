# Quant Lab conventions

Custom platform instructions are in the opening section of root `AGENTS.md`.
Architecture and runbook: `docs/quant_platform/FOUNDATION.md`.
No orders, live trading, paid data calls or agent implementation in Phase 1.
Use the scoped pytest/Ruff configuration in this directory. Keep framework
behavior changes out of this package; model and strategy work begins only after
the foundation passes its documented validation gates.
