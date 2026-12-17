# Historical Filings, Retained Originals, and Timezones

## Eligibility SQL Pattern

Before fetching any report or filing link from a discovery index during a backtest, filter in typed SQL against the simulated cutoff:

```sql
SELECT url, available_at, expected_sha256, doc_id, doc_type
FROM index_table
WHERE TRY_CAST(available_at AS TIMESTAMPTZ) <= TIMESTAMPTZ '<simulated_cutoff>'
ORDER BY TRY_CAST(available_at AS TIMESTAMPTZ) ASC
```

- Keep eligible baseline and update rows (including supplementary indexes).
- Excluded rows are diagnostics only and must never enter the fetch worklist.
- Pass each selected row's exact `available_at` (and verbatim `expected_sha256` when supplied) to `read_document`.

## Retained Originals and Date-Only Sources

- Eligibility belongs to the specific URL and version. A later revision of another page neither validates nor invalidates an eligible retained original.
- When only a date is published (no time of day), conservatively treat the document as public at the start of the next calendar day in the source timezone (or UTC): `(strptime(PublishedDate, '%m/%d/%Y') + INTERVAL 1 DAY)::TIMESTAMP AT TIME ZONE 'UTC'`, compare against the cutoff, pass as `available_at`, and disclose the assumption.
- Preserve explicit timezone offsets verbatim (`TIMESTAMPTZ`); never relabel a local offset as `Z` without explicit UTC conversion.

## Known Future vs. Undated Documents

- Never open a document known to have become public after the simulated clock (not even to verify metadata).
- A source with no date at all remains usable in backtests when you estimate when it became public from contents/context, verify the estimate is at or before the simulated time, omit `available_at`, and plainly state that the date is an estimate and why.
- In live trading, there are no publication-date gates.
