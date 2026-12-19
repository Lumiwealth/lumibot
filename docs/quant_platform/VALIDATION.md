# Phase 1 validation record
Results for the local paper-only foundation.

Last Updated: 2026-12-18
Status: Foundation validated; external connectivity deferred
Audience: Platform contributors

## Overview

This is the historical Phase 1 acceptance record. Current Sprint 2 results are
in [SPRINT_2_VALIDATION.md](SPRINT_2_VALIDATION.md); current implementation and
commands are in [SPRINT_2.md](SPRINT_2.md).

Validated on macOS arm64 with Python 3.12.16. The branch is `quant-platform`.
LumiBot upstream base is `2b85b6a5df062ff3ed220540a1dd16a69562a533`, version
4.6.132. The framework source, setup declarations and original README were
preserved. Custom files and directory responsibilities are listed in
`FOUNDATION.md`; persistent safety instructions are in root `AGENTS.md`.

## Installed initial packages

| Package | Installed version |
| --- | --- |
| LumiBot (editable) | 4.6.132 |
| quant-platform-lab (editable) | 0.1.0 |
| alpaca-py | 0.45.0 |
| databento | 0.93.0 |
| python-dotenv | 1.2.4 |
| pytest | 9.2.0 |
| Ruff | 0.17.8 |

Complete transitive versions are in root `requirements-quant.lock.txt`.
The isolated upstream install resolved 265 packages. Upstream includes AI,
storage and API dependencies; none are configured as custom application
services. No additional quantitative modeling libraries were requested.

## Checks

- Scoped pytest: **29 passed**, no warnings (0.91 seconds on final run).
- Coverage includes settings defaults, explicit dotenv precedence, missing files
  and credentials, malformed booleans, direct-construction safety, hidden secret
  representations, forced paper endpoint, disabled execution, deny-all risk,
  custom/framework/SDK imports, provider abstraction, timestamp cutoffs and
  mocked read-only account/metadata checks. Socket connections are blocked.
- Ruff check: passed. Format check: 38 Python files already formatted.
- `python -m pip check`: no broken requirements found.
- Frozen-install offline dry run: exit 0, no distribution changes required.
  uv reported only an installer-metadata update.
- `git diff --check`: passed.
- Secret/state ignore rules: `.env` variants, local Python/venvs, caches,
  databases and market datasets are ignored; `.env.example`, `AGENTS.md` and
  shared VS Code settings remain eligible for tracking.
- Sphinx HTML build: exit 0. Existing upstream documentation emits warnings and
  docutils markup errors (including Tradier/get_chains docstrings and the
  options-helper page). This is not a warning-clean upstream documentation
  build. Build output stays local in ignored `.docs-build/`.
- `origin`: `https://github.com/tm-const/lumibot.git` (access verified with
  `git ls-remote origin HEAD`). `upstream` is the official Lumiwealth repository.
  No remote push, PR, release or deployment was performed.

## Compatibility and installation findings

Python 3.12 was initially absent from PATH. The existing Python 3.11.15 was used
only to bootstrap tools; its upstream dependency resolution triggered a large
Python-3.11-specific CrewAI extras chain and was canceled before installation.
A project-local standalone Python 3.12.16 was then downloaded, `.venv` rebuilt,
and the complete editable install succeeded with uv 0.14.0. No system software
was installed. The ignored `.venv-bootstrap/` retains the bootstrap environment.

The first import test warned that the sandbox prevented writing LumiBot's
default user-library cache. The existing `LUMIBOT_CACHE_FOLDER` setting directs
validation to `.cache/lumibot`, resolving the warning without framework edits.
The initial full Sphinx build also emitted font-cache sandbox messages; its
HTML build still completed. No upstream warning was hidden or patched.

The pinned source uses GPL-3.0, despite older cached website metadata describing
an MIT version. Follow the bundled license for this checkout.

## Manual configuration and next phase

Create a local `.env` from `.env.example` and enter paper-only provider keys.
Run optional read-only connectivity commands from `FOUNDATION.md` when ready.
Real account permission checks, data entitlements and historical options-chain
construction remain unverified; no real credentials were required for setup.
No data retrieval, paid usage, streams or orders were initiated.

Recommended next phase: one normalized historical options provider adapter,
point-in-time contract metadata tests, deterministic risk controls and mocked
native Alpaca multi-leg payload qualification. Strategy implementation follows
those gates; dashboards, agents and live execution remain deferred.
