:orphan:

Quant platform extension
========================

The custom paper-only Phase 1 foundation lives in ``quant_lab/`` and is
documented separately in ``docs/quant_platform/FOUNDATION.md``. LumiBot's public
framework APIs and defaults are unchanged. The custom execution boundary rejects
all submissions until deterministic risk controls and native multi-leg package
tests are implemented.

Custom settings require ``TRADING_MODE=paper``, ``ENABLE_LIVE_TRADING=false`` and
``ALPACA_IS_PAPER=true``. Provider credentials are validated only when selected.
Automated foundation tests mock APIs and must not use external services.
