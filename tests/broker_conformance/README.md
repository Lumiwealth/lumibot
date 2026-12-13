# Adding a broker to the shared contract

Run `python -m pytest tests/broker_conformance/test_broker_conformance.py` with dotenv disabled, no provider credentials and the standard test dependencies. This suite exercises real adapters with fabricated transport responses. Network use is a failure.

1. Register one adapter in `adapters/__init__.py` using `contract.py`. Return real orders and positions. Simulate only the provider boundary. Count reads and writes separately. Tear down all resources.
2. Record the independently reviewed native types and groups in `expectations.py`. Test product overrides and both modes. Include unsupported neighbors with zero writes. A new feature needs a wire assertion and a negative control.
3. Exercise the normal strategy and broker entry points. Check partial quantities, price arithmetic, late observations, rejected changes, unconfirmed writes, foreign order isolation and restart. A disappearing open order alone proves nothing.
4. Preserve a failing regression. Run the focused adapter tests plus affected shared cases. Test actual backtesting with network denied, complete bars, next eligible price after submission and deterministic accounting.
5. Install the candidate wheel outside the source tree. On an owned provider simulator use an independent client for order detail, execution IDs, all legs, balances, positions while open, then cleanup and final reconciliation. Test each session during its own window. Never act on other positions.
6. Keep simulated responses, broker simulator runs, unavailable permissions, untriggered outcomes, cleanup and hosted results separate. Cite the exact artifact and version. No credentials, real identifiers, private traces or licensed data belong here.
