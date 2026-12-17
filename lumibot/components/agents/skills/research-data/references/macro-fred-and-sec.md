# Macro, FRED, and SEC Research Workflows

## Catalog Discovery vs. Observation Queries

- Use `search_data_catalog` only to discover dataset IDs and schemas. Catalog metadata is never an economic observation.
- Always follow discovery with `query_data` before citing an observation or declaring data unavailable.
- For SEC filings, use `search_documents` to locate filings by issuer/form/date and `get_document` with bounded sections to read specific items (Item 1A Risk Factors, Item 7 MD&A, financial tables) without pulling entire 300-page blobs unnecessarily.

## Missing Market Indexes via FRED

- Equity and options brokers often omit non-tradable indexes such as `VIX` or Treasury yields.
- Check FRED (`list_fred_series`, `VIXCLS`, `DGS10`, `DGS2`, `FEDFUNDS`, `CPIAUCSL`, `UNRATE`) before concluding a macro or volatility filter cannot be verified.
- FRED/ALFRED series have date-level release resolution (not intraday timestamps): in backtests, treat the previous completed FRED day as the latest safe observation unless an exact intraday release timestamp is returned.

## Compact Evidence Packets

- Record one row per query containing: dataset ID, source, exact requested calendar start/end, returned effective `asOf`, release/observation dates, numeric values with units, and explicit limitations or errors.
- Separate research from execution: a researcher returns dated evidence; the trader independently checks quotes, cash, positions, and open orders before placing any order.
