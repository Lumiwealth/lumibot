# Research record conventions
Evidence and provenance format for future quantitative research.

Last Updated: 2026-12-19
Status: Infrastructure only
Audience: Researchers and future research-agent implementers

## Overview

Use `RESEARCH_TEMPLATE.json` and validate against `research.schema.json` or
`ResearchRecord` in `records.py`. The template is explicitly a placeholder,
not a research finding. Record source URLs, publisher dates, access dates,
hypotheses, methods, limitations and results. Unknown dates and unperformed
experiment results stay null. An estimated publication date must be labeled
as estimated; access date is not publication date.

Directories cover patents, academic papers, options education, statistical
arbitrage, volatility forecasting, options pricing/mispricing, portfolio
optimization, regime detection, macro/cross-asset research and experiments.
Public patent availability does not establish freedom to operate. This sprint
does not implement any patent-inspired algorithm.

Before experiments, record immutable data versions, observation/availability
timestamps, training/validation windows, seeds, calendars, adjustments, fees,
spreads, slippage, fills and assignment assumptions. Treat retrospective
vendor corrections as observed when downloaded; never pretend they were
available at the original historical timestamp. Identify data-license and
retention constraints. Store generated data outside Git.

Validation requires reproducible experiment artifacts and actual results;
schema validity alone does not establish scientific validity or execution
approval. Negative results and limitations are first-class evidence. Keep
executable models and strategies separate from these notes.
