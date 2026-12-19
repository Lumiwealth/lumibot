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

Sprint 2 adds an explicitly selected IEX equity and indicative options data
adapter, a scanner, DuckDB/Parquet observation storage, and a draft strategy
registry. Indicative options prices are not exchange NBBO quotes. Missing
Greeks, IV and daily volume are never fabricated. Strategy definitions are
metadata only and remain execution-ineligible. See
``docs/quant_platform/SPRINT_2.md`` for commands and known provider limitations.
