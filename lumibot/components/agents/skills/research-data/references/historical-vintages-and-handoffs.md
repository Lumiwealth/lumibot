# Historical Vintages, Live Scope, and Blocked Handoffs

## Live vs. Historical Scope

- **Live research:** omit `asOf` for current live snapshots, even when retrieving an older calendar range for trend comparison. A live runtime clock does not convert a live task into a historical replay.
- **Backtests / historical replay:** treat the simulated clock as a hard ceiling. Pass an aware UTC `asOf` no later than that clock, prefer original-release vintages, and never cite a post-cutoff archive `capturedAt` timestamp as decision evidence.
- **Undated sources:** in backtests, a readable source with no stated publication date may still be used when its period ends before the simulated clock and you disclose both the estimated publication window and revision caveat. Never invent a release date.

## Blocked Evidence Handoffs

- When a required dataset is blocked or returns `unsupported_capability`, do not remove the historical bound or silently substitute a live/present-day read.
- End with an explicit **Next evidence needed** section listing:
  1. The exact observations or documents needed.
  2. The requested observation period.
  3. The historical UTC cutoff or live snapshot scope.
  4. Which specific trading decision is blocked.
  5. The qualified source class required (preferring original-release or versioned records with first public release time, or an undated source with a disclosed publication estimate).
- Disclose unavailable optional context without blocking unrelated authorized decisions.
