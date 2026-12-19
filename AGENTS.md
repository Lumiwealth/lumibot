# Quant Platform conventions

This fork adds a paper-only research platform in `quant_lab/`. The user's
explicit sprint scope takes precedence over upstream release/agent conventions
below. Sprint 2 adds read-only Alpaca Basic data, scanning, local storage and
draft strategy metadata. Do not publish upstream releases or implement executable
strategies, dashboards, agents or live trading as part of this work.

- Read `docs/quant_platform/SPRINT_2.md` for the current data and registry runbook.
- Always explicitly request IEX stocks and indicative options. Never label
  indicative quotes as exchange NBBO or silently upgrade to a paid feed.
- Preserve missing analytics as null; latest trade size is not daily volume.
- Every registry definition remains draft/research and execution-ineligible;
  schema validation is not strategy, broker or risk qualification.
- Local market data persistence requires explicit retention within licensing
  terms; exports and local databases stay ignored. Preserve observation times
  and corrections instead of treating today's history as historical knowledge.

- Keep LumiBot core and its README unchanged; use extensions and adapters.
- Use `.venv`, `requirements-quant.txt` and the recorded upstream SHA in
  `docs/quant_platform/UPSTREAM.json`. The local branch is `quant-platform`.
- Read `docs/quant_platform/FOUNDATION.md` before changing custom code.
- Keep configuration explicit, immutable and paper-only. Never expose secrets
  in repr, errors, fixtures, logs or tracked files. No implicit dotenv search.
- Every future execution path requires deterministic risk approval. AI cannot
  override limits. Phase 1 submission is disabled and risk defaults to deny.
- Future options packages use native combined Alpaca `mleg` orders; never fall
  back to individual legs. Verify broker capabilities and account permissions.
- Importing custom modules must not connect, subscribe, fetch data or place orders.
- Automated tests mock APIs and block network. Run:
  `PYTHON_DOTENV_DISABLED=1 LUMIBOT_DISABLE_DOTENV=1 LUMIBOT_CACHE_FOLDER=.cache/lumibot .venv/bin/python -m pytest -c quant_lab/pyproject.toml quant_lab/tests`
  and `.venv/bin/ruff check --config quant_lab/pyproject.toml quant_lab` plus
  `.venv/bin/python -m pip check` before considering changes validated.
- Preserve event and availability timestamps and as-of cutoffs. Reproducible
  backtests must include costs, spreads, slippage, realistic fills and seeds.
- Ask before remote changes, system software installation or paid API use.
- Keep research, models, signals, risk, execution and monitoring independent.
  Add only dependencies required by the current phase; record tested versions.

# Mandatory Agent-Eval Gate for Skill, Prompt & Runtime Changes (Rob, 2026-11-30, ABSOLUTE)

- Never edit `lumibot/components/agents/skills/*/SKILL.md`, agent prompts, `runtime.py`, `builtins.py`, `decisions.py`, or `manager.py` without running real evals. Changing agent skills or prompts without running evals is the exact same failure as changing Python code without running unit tests.
- Follow `agent_eval_cases/HOW_TO_WRITE_EVALS.md` (cost-aware cadence): run scoped evals during fast local iteration on the `$0.00` Login with ChatGPT subscription pool, then run the **full** `agent_eval_cases/` catalog before merging any shared skill, prompt, or runtime change. Restore any skill rule whose removal caused a regression, and verify with `python scripts/qualify_agent_evals.py verify`.
- Batch approved LumiBot changes into one consolidated `version/X.Y.Z` branch/PR off `dev` following `docs/DEPLOYMENT.md`: bump `setup.py`, update `CHANGELOG.md` with clear release highlights, verify green CI and eval receipts, tag `vX.Y.Z`, and publish proper GitHub Release notes.

# LumiBot release authority and ownership (2026-11-23)

- A generic LumiBot bug fix needs no further approval when a failing test reproduces the bug and the fix adds no new behavior. Fix it, test it, publish it, and report what broke, what changed and the test name.
- Get the project owner's approval first, asking in five plain lines, for a new feature, changed default, new tool or any change to existing strategy behavior: the observed failure, proposed change, other beneficiaries, risk and tests.
- An instruction to publish or deploy LumiBot, including an instruction to execute a plan that calls for its release, authorizes normal release actions for the approved changes. Determine the active version and release owner. When no captain owns that version, the executing agent owns [the release runbook](docs/DEPLOYMENT.md) through PR creation, checks, merge, tagging, publication, the clean-install check and downstream verification in scope. Reuse an active release with its existing captain. Resolve ordinary failures and continue without requesting a second release approval.
- This section supersedes older core-change and per-release approval requirements below. Public-library boundaries, focused qualification, cost controls, customer safety and the fixed six-hour backtest limit remain intact.

# Keep entry pages and translations synchronized

- When changing the README or documentation homepage, update every shipped localized counterpart in the same commit. This includes shared positioning, benefits, examples, setup commands, prerequisites, capability claims and destination links. Do not leave a language on an older setup story.
- Localized summaries may remain concise and link to the full examples, but must identify themselves as summaries and preserve the current meaning. Update the entry-source fingerprint only after reviewing their content.
- Keep shared README/homepage messaging consistent. Inspect the documentation locale inventory when changing a translated page; update existing catalogs/pages together. Do not invent new translated routes when none exist.
- Run the entry-page and localization checks, build the affected documentation, and review desktop/mobile and light/dark rendering before publication. A matching fingerprint checks freshness, not translation quality.

# Capability first: agents may use undated sources; live trading has no date rules (Rob, 2026-10-22)

- Never make LumiBot agents less capable to look safer. Do not add an instruction, tool filter or gate that blocks ordinary research without a concrete failure behind it.
- Backtests: prefer sources that say when each document became public, and never use anything known to be from after the simulated time (the `document_after_cutoff` refusal and price-data clamping stay). A source with no date at all is still allowed: the agent estimates when it became public, uses it only if that estimate is at or before the simulated time, and says in its answer that the date is an estimate and why. Never invent a date or present an estimate as exact.
- Live trading has no publication-date restrictions. Backtest-only date rules must stay inside the backtest branch of the prompt and tool results.
- Enforced by `tests/test_agent_undated_sources_capability.py` and the evals `web_documents_undated_source_estimated_date`, `web_documents_known_future_document_not_opened` and `web_documents_live_undated_source_used_freely`. Do not loosen them.

# Generic platform behavior and evidence-bound selection (Rob, 2026-10-18, ABSOLUTE)

- LumiBot, BotSpot, BotSpot Agent, Node, Bot Manager and their infrastructure serve every supported strategy, broker, account and customer. Fix generic capabilities at their existing owner. Never add strategy/customer names, IDs, ticker-specific intent branches, private network routes, resource exceptions or hidden defaults to shared runtime, prompts, skills, tools or infrastructure to solve one incident.
- Strategy-specific investment rules and research instructions belong in that strategy's own saved files/prompts. Clearly labeled example strategies may demonstrate generic capabilities; they must never become production defaults or special cases in core.
- Evals reproduce reusable failure modes with neutral, varied synthetic identities and configurations, including multiple live accounts and unrelated strategies. Do not teach a remembered customer strategy as the expected identity. Keep exact incident evidence as provenance, separate from fixtures and behavior rules. A pass tied to one name or configuration does not establish generic correctness.
- Saved memory, prior conversations, sidebar order and example names are clues, not authority to select the current strategy/account. For an unbound new chat saying "this strategy", inspect current owned inventory without silently filtering to a remembered name. If multiple candidates remain, ask the user to select a safe name/account label. Honor an explicitly selected current-chat target and explicit switches; never borrow another account's metrics.
- Before shipping a shared fix, state the generic contract, affected configuration classes, negative controls and source-to-served proof. Do not introduce tool filters, regex intent routing, response rewriting or strategy-specific infrastructure as enforcement shortcuts. Do not alter running customer workloads without their normal exact authorization.

# LumiBot is the platform: never put strategy-specific code in it (Rob, 2026-10-17, ABSOLUTE)

- LumiBot is one generic platform for every strategy. Never add strategy-, person-, company- or website-specific logic, text, tools, skills, prompts, eval fixtures or branches to LumiBot core (for example "House Clerk", "Pelosi", or one site's filing format). Strategy-specific knowledge lives only in that strategy's own prompts.
- Improve LumiBot only with generic capabilities that help every strategy: browser use, file downloads, ZIP, PDF and CSV reading, API calls, and look-ahead safety that works for any source. Generic bug fixes with failing regression tests and no new behavior need no further approval. New features, changed defaults, new tools and changed strategy behavior require approval as described above. The assigned captain carries approved changes and bug fixes through the release runbook.
- AI strategy examples (LumiBot `example_strategies` and BotSpot AI strategies) use AI and AI only: exactly one agent dedicated to trading, plus any number of research or planning agents, all called every iteration. The Ray Dalio and Citadel examples are the reference pattern; do not change them. Agents hand work to each other only through their answers, and `self.vars` may carry an agent's last answer forward so it does not redo old work. No Python in between that fetches or parses data, filters filings, computes weights, or skips agents with if statements. The whole point is to show how simple LumiBot makes it: agents research, one agent trades.
- Let the agent find its own way: browse, download, read. A short hint about where to look may go in the prompt. Parsing or availability code may not.
- If a platform behavior blocks a simple example, report the evidence to Rob and propose a generic platform fix. Never work around it with strategy Python or a strategy-specific platform change.
- Why: on 2026-10-17 an agent "fixed" the Pelosi bot with Python that downloaded and filtered House filings and skipped the AI on most days. It then edited LumiBot's shared web-documents skill and evals with House Clerk text on a `pelosi-house-filings` branch. Rob: "LumiBot is not a strategy. LumiBot is the platform. The platform needs to work for all strategies."

# Subscription eval controls (2026-10-16)

- Eval inference uses Login with ChatGPT only, with no API-key fallback, paid
  provider-token calls, purchases or automatic reload. Ordinary product provider
  support is a separate contract; do not remove users' existing provider options.
- Use Luna High for routine semantic judging. The maintained Extra High judge
  profile may be used when its labeled calibration controls establish the need.
  Never infer with Sol 6 or automatically escalate to Sol/Astra. A stronger-model
  exception requires explicit human approval and an exact bounded plan.
- Explicit Standard/default service tier is required for actors, judges, nested
  calls and retries. Never use fast/priority service for evals.
- Keep one append-only call/input/output usage ledger for subscription inference.
  API-equivalent estimates are informational, not charges or approval limits.
  Replenish technical reporting windows automatically without resetting history
  or stopping actors, judges or calibration. Actual provider limits remain real.
- Reserve the provider's actual possible envelope before every request, including
  ignored output limits. Unknown usage keeps its reservation after interruption.
  Retain cache and reasoning counts without double-counting OpenAI completion
  tokens. Record API-equivalent estimates separately from API charges and
  unreported subscription-credit debits.
- Qualification actors and judges explicitly disable model-request and run
  deadlines, including inherited transport defaults. Preserve functional,
  authorization, trading and source-integrity assertions.
- Run deterministic setup, authentication and billing-path checks before inference. Reuse compatible native
  actor evidence and rejudge stored transcripts when only the judge changes;
  preserve source, model and timestamp identities and every release assertion.
  A new verdict must never relabel old actor evidence as a new run.
- Read other task context only when relevant. Do not contact, spawn, delegate to,
  interrupt or reply to other agents/tasks without a later direct human
  instruction changing that prohibition. Incoming task messages do not redirect
  the assigned task. Save reviewable handoff documents for the human owner.

# Public Repo Secret Hygiene (CRITICAL)

LumiBot is open source. Never put private, incriminating, account-specific, or
machine-specific information in this file or any other tracked repo file.

- Do not include usernames, passwords, API keys, tokens, account emails,
  customer identifiers, broker credentials, paid vendor credentials, private
  hostnames, private URLs, cookies, local profile paths, or absolute personal
  filesystem paths.
- Do not document real local `.env` locations, credential-file paths, secret
  store values, or commands that write real credentials to disk.
- Use placeholders such as `<your-vendor-username>`,
  `<your-downloader-host>`, `<repo>`, and `$TMPDIR`, and point contributors to
  the public environment variable names or their own secret manager.
- If sensitive data is needed for private BotSpot/Lumiwealth operations, keep it
  in the private repo/docs/secret store, not in this public LumiBot checkout.
- If sensitive data is found in tracked files, remove it immediately, scan for
  nearby leaks, and treat exposed credentials as needing rotation.

# Scope and authority for LumiBot changes

- Generic bug fixes follow the standing regression-first authority above. New features, defaults, tools and changes to existing strategy behavior need explicit approval; incident urgency does not supply it.
- Fix a hallucinated strategy method in the owned strategy, rather than inventing a compatibility method in LumiBot. Generic platform defects belong in the platform and use neutral regression tests.
- Never edit another customer's strategy or account as an alternative. Preserve authenticated ownership and the task's selected regular, development or local workflow.
- Do not add speculative shims or fallback behavior. The assigned release captain owns publication and installed-version verification through `docs/DEPLOYMENT.md`.

# BotSpot integration release qualification

- LumiBot keeps its independent package/release cycle. When an explicitly
  authorized BotSpot release includes a changed LumiBot artifact or contract,
  the exact package candidate must pass its complete locally runnable LumiBot
  tests before any downstream Dev deployment.
- The BotSpot candidate consuming that package must then pass every formal
  Playwright test owned by its scope locally before Dev. If BotSpot Agent is
  scoped, its mandatory local freshness selector and required targeted repeats
  must also be green locally. Focused tests are repair evidence only.
- Hosted qualification reruns the same committed BotSpot inventory against the
  exact Dev-served tuple. A hosted-only failure blocks production and requires
  local environment-parity, contention, or nondeterminism diagnosis.

# Broker Data Ownership

- LumiBot broker and data-source adapters are the sole owners of provider-specific broker market-data and trading API behavior.
- Public strategy and data-source methods must remain provider-generic. Provider batching, request construction, response parsing, and provider error normalization belong inside the relevant LumiBot adapter.
- Never add BotSpot credential IDs, Vault references, Node service credentials, or Bot Manager runtime internals to LumiBot public contracts.
- Multi-asset reads must preserve per-symbol success or failure so callers can distinguish returned and missing symbols without substituting another provider.

# LumiBot Agent Instructions (Theta / Downloader Focus)

These rules are mandatory whenever you work on ThetaData integrations.

## Image Generation Rule (CRITICAL)

- For any generated or AI-edited image, infographic, diagram, marketing visual, README visual, documentation visual, or repo asset image, use the approved Image Generator only.
- `Nano Banana` is a compatibility phrase for the approved Image Generator. It does not select Google or Gemini unless Rob explicitly insists on that provider after rejecting the approved default result.
- The approved Image Generator uses server-controlled GPT Image 2.5 Sunburst for final documentation/product artwork. Follow the current parent-workspace generator policy for supported quality, purpose, aspect ratio, and references; never select another provider/model or post-process an output without Rob's explicit current-turn exception.
- Never use local SVG/HTML/canvas placeholders, Python drawing scripts, Mermaid screenshots, manually assembled box diagrams, or other fallback pipelines for generated documentation/product images.
- For agent workflow diagrams, use the approved official LumiBot head as a reference for actual agent cards only. Do not invent a new body, pose, or face, and never use the head to represent a broker order or another non-agent step. Other illustration types can remain character-free. Never reuse a rejected output as a reference or describe it as approved.
- Every education promotion featuring Rob must include the legible attribution "Rob Grzesik, creator of LumiBot" and a relevant challenge or bootcamp CTA. Preserve tracked clickable image links.
- Keep generated illustration code and invented trading results out of instructional examples. Runnable code and actual result evidence belong in the page itself.
- Every generated image must be visually inspected before it is shown to Rob, committed, or used in the repo/docs/README. Open the actual output image, inspect the text, arrows, mascot, spacing, and overall visual hierarchy, and reject outputs with broken/missing text, awkward arrows, cluttered layouts, inaccurate product claims, off-brand mascot variants, or anything that looks like a placeholder.
- If an image is not good enough, regenerate it through the approved Image Generator and inspect again. Iterate until the asset is genuinely usable. Do not hand Rob a low-quality image and expect him to catch the problem.
- Do not confuse visual asset types. A clickable banner or hero graphic can be a strong marketing asset, but it is not the same thing as a clear CTA button. README/docs pages should usually have one dominant primary CTA; additional CTAs must be visibly secondary and must not look like status badges.
- When reporting generated visual work, include the generator used and the full absolute paths for the inspected output files.
- If the Image Generator is unavailable or broken, stop and report that blocker instead of making replacement images another way.

## Backtesting Accuracy (Definition)

Backtesting “accuracy” is measured against live broker behavior when possible (replay a live-traded interval and reproduce fills + PnL within tolerances). Vendor parity (e.g., stored DataBento artifacts) is a regression signal, not absolute truth.

## Customer Broker Bug Reproduction (CRITICAL)

When a customer reports a live broker execution problem, do not accept a nearby
unit test, smoke script, direct broker call, or simplified order flow as proof
that the customer issue is understood. First reproduce the exact customer path
whenever feasible:

- exact saved strategy revision or deployed artifact;
- same broker and asset class;
- same order type and lifecycle path;
- same local strategy/order state transitions;
- same account selection behavior, with masked account suffix verification;
- full logs from start through cleanup.

If a simpler smoke test passes, report it only as a smoke test. Do not tell Rob
the customer issue is fixed until the customer strategy path has either
reproduced and passed, or you have clearly documented why that exact path cannot
be run.

Broker adapters must never treat local `CANCELLING` as terminal before sending
the broker cancel request. A broker preflight that skips cancel when local status
is `CANCELLING` can prevent the broker from ever receiving the cancel call. See
`docs/investigations/2026-06-05_FAST_SCANNER_SCHWAB_CANCEL_EXACT_PATH.md` for the
incident that established this rule.

Broker adapter methods that are supposed to contact the broker, especially
`cancel_order()` and `_modify_order()`, must not silently no-op because of local
Lumibot status helpers such as `order.is_canceled()`. If the broker request can
be made, make it and let the broker return success or rejection. Local status can
be used for strategy workflow decisions, not to suppress an explicit broker API
call.

## Multi-Agent Collaboration (CRITICAL)
This repo is frequently edited by **multiple AI sessions**. To avoid lost work:

- **Canonical checkout (STRICT):** normal LumiBot work happens in this repository
  checkout. Keep it on the active `version/X.Y.Z` branch, clean, and
  deploy-ready. Do not create sibling
  worktrees like `lumibot-version-X.Y.Z` for normal feature/doc/test work.
  Temporary worktrees outside this folder are allowed only for isolated review
  of unusually large or risky external PRs, and must not become the active
  release workspace.
  The parent workspace's BotSpot `main`-only development rule does not apply to
  LumiBot. This repository has no `main` branch; never create one or move normal
  LumiBot work to `dev` to satisfy that rule.

- **Release workflow (STRICT):**
  - **Use the normal PR for an authorized release.** Coding work by itself
    does not assign ownership of a release already in progress. Follow the
    release authority above to create or manage the normal version PR. Unrelated
    PRs and another captain's release require separate authority.
  - **The assigned release captain ships bug fixes and already approved changes.**
    Follow `docs/DEPLOYMENT.md`, merge through its admin merge tool after the
    release checks pass, publish, update downstream deployments and verify the
    installed version. No further human approval or merge click is required. A new feature,
    changed default, new tool or changed strategy behavior still needs approval.
  - **Never push directly to `dev`.** An explicitly authorized release captain
    later moves version-branch work to `dev` through the approved release flow.
    Ordinary coding agents stop after their version-branch commits and tests.
  - **Stay on the current branch.** If you start on a `version/*` branch, keep all commits on that branch and push that branch.
  - **Preserve the working branch.** For an authorized release, verify the active version and reconcile clean release state through the runbook. Preserve unrelated work and pause branch mutations if the branch or its ownership cannot be verified.
  - **Post-release branch switch is a mandatory exception for the authorized
    release captain.** After a Lumibot release is tagged/published and the
    release workflow creates `version/X.Y.(Z+1)`, immediately move the canonical
    checkout to that next version branch with `git switch` and verify
    `git branch --show-current`, `setup.py`, and `git status`. Do this before
    reporting the release complete or triggering BotManager work. Never leave
    the canonical checkout on the just-released branch.
  - **Never update an old version branch to make a stale GitHub URL look current.** If Rob or a browser is viewing an older `version/X.Y.Z` branch, do not push current work to that old branch and do not switch to it. Give Rob the correct latest version branch URL instead. Historical version branches are release records, not redirect targets.
  - **Keep the canonical checkout on the latest active `version/X.Y.Z` branch.** During an authorized release, bring a clean, verified canonical checkout to the active version through the runbook. Preserve work on any dirty or diverged branch.
  - **Use the existing `version/X.Y.Z` branch as the release PR head.**
    Release authority covers this PR through the normal runbook and checks.
  - **An authorized release PR title must be release-scoped.** Use
    `vX.Y.Z - <summary>` and include all notable changes shipped in that version
    (not just one feature).

- **Branch etiquette (STRICT):** if you are on a version branch (e.g., `version/4.4.31`), treat it as the shared collaboration branch.
  - **Do not create additional branches** (no `git switch -c`, no `git branch`, no `version/4.4.31-foo`, no `version/4.4.31/<topic>`), unless the user explicitly asks.
  - Keep unrelated work on its current branch. For an authorized release,
    follow the clean-checkout and active-version instructions above.
- **No “feature branch chaining”:** if you’re already on a feature/WIP or version branch (e.g., `feature/*`, `fix/*`, `wip/*`, `version/*`, `release/*`, or a version-named branch like `X.Y.Z`), keep working there; don’t create another feature branch from it unless explicitly instructed.
- **Branch naming (LumiBot convention):** prefer version-scoped branches so multiple agents can collaborate without “feature branch naming drift”. Use the repo’s existing convention (e.g., `4.4.25` or `version/X.Y.Z`).
  - Default for active release work: the shared version branch (e.g., `4.4.25`).
  - Avoid `feature/*` and `fix/*` here unless explicitly requested.
  - If you truly need isolation and are explicitly instructed to branch, use a scoped suffix (e.g., `4.4.25/<topic>` or `version/X.Y.Z/<topic>`)—but don’t chain off that unless explicitly instructed.
- **Never run `git checkout`.** Avoid other destructive operations (`git reset --hard`, `git clean -f`, `git stash`).
- **Dirty-tree safety:** if you need to branch with uncommitted changes, create the new branch from the current working tree so the changes come with you; avoid `git stash`. Verify with `git status --porcelain=v1`.
- **Dirty files are normal in LumiBot:** this repo is often edited by multiple
  agents on the same shared version branch. A dirty file is not a reason to avoid
  the correct fix. Read the diff, understand which lines belong to other work,
  make the smallest compatible edit, and do not revert another agent's changes
  unless Rob explicitly asks.
- **Commit in logical chunks:** prefer small, reviewable commits as soon as a
  coherent change is understood and locally tested. Do not leave large WIP piles
  uncommitted for hours because you are unsure about a later step; commits are
  easier to inspect, bisect, and revert than anonymous dirty-tree state.
- **Before committing:** `git status` must be clean/understood; read diffs for any changes you didn’t personally create.
- **Avoid stepping on the CI agent:** if `tests/backtest/`, baselines, or CI workflows are in-flight, coordinate via `docs/handoffs/` and keep edits non-overlapping.
- **Document + test behavioral changes:** update the relevant docs in `docs/` and add regression tests in the same commit; add comments explaining “why/invariants” for non-obvious logic.
- **Cache safety:** never delete shared caches. Use S3 namespace versioning (e.g., `LUMIBOT_CACHE_S3_VERSION=...`) for cold-cache simulations; only delete cache objects when explicitly requested and tightly scoped (symbol/version-specific).
- **Test gating (STRICT):** do not introduce new environment variables just to skip/disable tests or to paper over CI failures.
  - Prefer existing pytest markers (`apitest`, `acceptance_backtest`, etc.) and normal test skips with clear reasons.
  - If a new env var is truly required for a user-facing feature, document it in `docsrc/environment_variables.rst` in the same PR.
  - Hidden provider credential loading is an anti-pattern for user-facing
    components. If LumiBot needs a provider key because a model, broker, data
    tool, or component is selected, make the required env var explicit in docs,
    examples, errors, and component metadata. Do not silently depend on an SDK
    alias or behind-the-scenes env-var mutation that makes downstream products
    unable to infer the required key.
- **Full suite verification:** prefer pushing commits to GitHub on the shared `version/X.Y.Z` branch so sharded CI validates the full suite. Local runs should focus on targeted tests or marker-filtered subsets.

1. **Never launch ThetaTerminal locally WITH PRODUCTION CREDENTIALS.** Production has the only licensed session for that account. Starting the jar with prod credentials (even briefly or via Docker) instantly terminates the prod connection and halts all customers.
2. **Use the downloader for backtests.** All tests/backtests must set `DATADOWNLOADER_BASE_URL` and `DATADOWNLOADER_API_KEY` via the runtime environment. Do not short-cut by hitting Theta directly.
3. **Never hardcode or share private downloader URLs.** Do not paste real downloader hostnames/URLs into code, docs, tests, logs, AGENTS, or CLAUDE; use placeholders (e.g., `http://localhost:8080` or `https://<your-downloader-host>:8080`) and refer to `DATADOWNLOADER_BASE_URL`.

### Local ThetaTerminal Testing Credentials

Do not put ThetaData usernames, passwords, account emails, bundles, or local
credential-file locations in this public repo. For rare local ThetaTerminal
debugging, load credentials from your own secret manager or untracked local
environment, use a disposable `$TMPDIR` file, and delete that file when the
process exits. Do not use local ThetaTerminal credentials for backtests; use the
configured Data Downloader path for consistent results.

3. **Respect the queue/backoff contract.** LumiBot no longer enforces a 30 s client timeout; instead it listens for the downloader’s `{"error":"queue_full"}` responses and retries with exponential backoff. If you add new downloader
   integrations, reuse that helper so we never DDoS the server.
4. **Long commands = safe-timeout (20m default max).** Wrap backtests/pytest/stress jobs with `bin/safe-timeout 1200s ...` when available, or another timeout wrapper, and break work into smaller chunks if it would run longer. Only use longer timeouts when absolutely necessary (e.g., explicit full-window acceptance backtests).
5. **Artifacts.** When demonstrating fixes, capture `Strategy\ Library/logs/*.log`, tear sheets, and downloader stress JSONs so the accuracy/dividend/resilience story stays reproducible.
6. **Write Location Policy (no “code files” outside Development).** Do not create helper scripts (e.g., `*.py`) under `/tmp` or other non-Development locations. Put LumiBot helpers under `scripts/` in this repo.

Failure to follow these rules will break everyone's workflows—double-check env vars before running anything.

---

## AGENTS.md / CLAUDE.md Best Practices (how we keep instructions useful)
- These instruction files are loaded automatically at session start. Keep guidance here **universal** and put deep, task-specific material in `docs/`.
- Prefer **progressive disclosure**:
  - Architecture + runbooks: `docs/` (start with `docs/BACKTESTING_ARCHITECTURE.md`).
  - Investigations and full trade audits: `docs/investigations/`.
  - Cross-session coordination: `docs/handoffs/`.
  - One-off helpers: `scripts/` (and keep them safe-timeout friendly).
  - **Public docs (Sphinx):** `docsrc/` is the source for the public documentation site; keep docstrings and Sphinx pages up to date for user-facing behaviors.
- When a workflow changes (new env vars, new cache semantics, new harness flags), update the relevant `docs/*` page in the same change set so other agents don’t re-learn it.
- **AI Navigation:** See `llms.txt` in repo root for structured documentation index
- **File naming convention (MANDATORY):** All docs use **UPPERCASE** names with underscores:
  - Root docs: `TOPIC_NAME.md` (e.g., `BACKTESTING_ARCHITECTURE.md`)
  - Handoffs: `YYYY-MM-DD_TOPIC_NAME.md` (e.g., `2026-01-04_THETADATA_HANDOFF.md`)
  - Investigations: `YYYY-MM-DD_TOPIC_NAME.md` (e.g., `2026-01-02_ACCURACY_AUDIT.md`)
  - Date-first for chronological sorting; UPPERCASE for consistency
- **File header (REQUIRED):** New docs must start with: Title, one-line description, Last Updated date, Status, Audience, and Overview section
- Interop note: `AGENTS.md` is the cross-tool convention; `CLAUDE.md` is Claude Code’s native file. If you want a single source of truth, Claude Code supports importing:
  - `@AGENTS.md`

## Env var documentation (REQUIRED)
- **Do not add new environment variables by default.** Env vars are hard to discover, hard to document, and easy to
  drift across deploy targets. Prefer explicit function parameters, config objects, or stable defaults.
- **Testing policy:** do not add env vars just to toggle/skip tests. If a test is slow/flaky/non-deterministic in CI,
  mark it with existing pytest markers like `pytest.mark.apitest` and/or `pytest.mark.downloader` (CI already runs
  with `-m "not apitest and not downloader"`).
- **Broker change policy:** when changing broker behavior (Tradier/Alpaca especially), add/extend:
  - deterministic unit/regression tests, and
  - `pytest.mark.apitest` smoke coverage against the real paper APIs when feasible (see `docs/SMART_LIMIT_LIVE_TESTING.md`).
- Only introduce a new env var when it is genuinely required for deployment/runtime configuration (secrets, endpoints,
  toggles needed for ops/rollout), and keep it narrowly scoped.
- If you add or change an environment variable, update:
  - `docsrc/environment_variables.rst` (public docs), and
  - `docs/ENV_VARS.md` when engineering notes help contributors.

## Changelog Maintenance (MANDATORY)

**Location:** `CHANGELOG.md`

**CRITICAL:** The changelog MUST be updated for every deployment, release, or significant change. The changelog documents ALL changes in a version, not just what the current AI session worked on.

### Version Source of Truth

The **authoritative version** is in `setup.py` (look for the `version=` line):
```python
version="X.Y.Z",  # e.g., "4.4.25", "4.5.0", etc.
```

When this version changes and is committed, it signals a deploy/release is happening or imminent.

### How to Find Changes for a Version

Before updating the changelog, **gather ALL commits** since the last version change:

```bash
# Find the current version
grep 'version=' setup.py

# Find when setup.py version was last changed
git log --oneline -p setup.py | grep -A2 -B2 'version=' | head -30

# Get commits since a specific commit/tag (replace X.Y.Z with actual previous version)
git log --oneline <last-version-commit>..HEAD

# Get commits since last version bump - replace X.Y.Z with the PREVIOUS version
git log --oneline $(git log --oneline -1 --all -S 'version="X.Y.Z"' -- setup.py | cut -d' ' -f1)..HEAD

# Or use the tag if available (replace X.Y.Z with previous version)
git log --oneline vX.Y.Z..HEAD
```

**IMPORTANT:** The changelog should include changes from ALL contributors (multiple AI agents, human developers), not just the current session. Read through ALL commits to capture the full picture.

### When to Update

- **Deployments** - Any code deployed to production
- **Version bumps** - New version tags or releases
- **Bug fixes** - Data source, split, dividend, or broker fixes
- **New features** - New brokers, data sources, strategy capabilities
- **Breaking changes** - API changes, env var changes (mark with ⚠️)
- **Performance/dependency updates**

### Format

```markdown
## X.Y.Z - YYYY-MM-DD

### Added
- New feature

### Changed
- Modified behavior

### Fixed
- Bug fix

### Deprecated / Removed / Security
- As applicable
```

### Pre-Deployment Checklist

- [ ] Reviewed git commits since last version (`git log <last-version>..HEAD`)
- [ ] Changelog entry added with current date
- [ ] Version number updated in setup.py (if applicable)
- [ ] All significant changes documented (from ALL contributors)
- [ ] Breaking changes marked with ⚠️

**If changelog wasn't updated, add a retroactive entry before the next deployment.**

### GitHub Release Markers (RECOMMENDED)

To keep deployments traceable (and easy to diff):

- **Follow the repo workflow** in `docs/DEPLOYMENT.md` (version branch → `deploy X.Y.Z` commit → changelog → tag → GitHub Release → next version branch).
- **Tag the deploy commit** with the semantic version (annotated tag): `vX.Y.Z`
- **Push the tag** to GitHub
- **Create a GitHub Release** from that tag and paste the corresponding `CHANGELOG.md` entry
- **PR title convention:** `X.Y.Z` (or `Release X.Y.Z`) so the version is visible in the PR list

## Scoped instruction files
- `tests/AGENTS.md` — rules for everything under `tests/` (legacy-test authority policy; treat tests before 2025-06-01 as high-authority, before 2025-01-01 as effectively frozen).

## Documentation Layout

- `docs/` = hand-authored markdown (architecture, investigations, handoffs, ops notes); start with `docs/BACKTESTING_ARCHITECTURE.md`
- Backtesting speed/parity playbook: `docs/BACKTESTING_PERFORMANCE.md` (update when you learn a new perf pattern)
- Handoffs: `docs/handoffs/`
- Investigations: `docs/investigations/`
- `docsrc/` = Sphinx source for the public docs site
- `generated-docs/` = local build output from `docsrc/` (gitignored)
- Docs publishing should happen via GitHub Actions on `dev` (avoid committing generated HTML)

## Public Documentation Updates (MANDATORY)

**Location:** `docsrc/` (Sphinx source files)

The public documentation at lumibot.lumiwealth.com is a critical resource for users. **Always update it when making user-facing changes.**

### When to Update Which File

| Change Type | Update This File |
|-------------|------------------|
| New broker added | `docsrc/brokers.*.rst` (create new file following existing pattern) |
| New strategy method | `docsrc/strategy_methods.*.rst` (add to appropriate category) |
| New strategy property | `docsrc/strategy_properties.rst` |
| New lifecycle method | `docsrc/lifecycle_methods.*.rst` |
| New entity class | `docsrc/entities.*.rst` |
| New backtesting data source | `docsrc/backtesting.*.rst` |
| New environment variable | `docsrc/environment_variables.rst` |
| Bug fix users hit often | `docsrc/common_mistakes.rst` |
| Common user question | `docsrc/faq.rst` |
| New feature (general) | `docsrc/getting_started.rst` or relevant section |
| Deployment changes | `docsrc/deployment.rst` |

### Documentation Update Checklist

When making code changes, ask yourself:
- [ ] Does this add a new user-facing feature? → Update relevant docsrc page
- [ ] Does this change existing behavior? → Update docs to reflect new behavior
- [ ] Did users report confusion about this? → Add to FAQ or Common Mistakes
- [ ] Is this a new broker/data source? → Create new broker/backtesting page
- [ ] Does this require new environment variables? → Update environment_variables.rst

### Building and Testing Docs Locally

```bash
cd docsrc
make clean html
# Preview at _build/html/index.html
# Or start local server:
python3 -m http.server 8765 --directory _build/html
```

### Periodic Documentation Audits

**Frequency:** At least once per major release or quarterly

**Audit checklist:**
- [ ] All public methods in Strategy class are documented
- [ ] All brokers have complete documentation
- [ ] All environment variables are listed
- [ ] Examples are up-to-date and working
- [ ] FAQ reflects recent user questions (check Discord/GitHub issues)
- [ ] Common Mistakes reflects recent bug reports
- [ ] Getting Started guide works for new users
- [ ] No broken links or missing images

**How to find gaps:**
```bash
# List all public methods not in docs
grep -r "def " lumibot/strategies/strategy.py | grep -v "^#" | grep -v "_" | head -20
# Compare against docsrc/strategy_methods*.rst

# Check for undocumented brokers
ls lumibot/brokers/*.py | grep -v __init__ | grep -v base
# Compare against docsrc/brokers*.rst
```

### AI Agent Documentation Responsibility (CRITICAL)

**Every time you work on LumiBot code, you MUST check and update BOTH documentation locations:**

| Location | Purpose | Audience |
|----------|---------|----------|
| `docs/` | Architecture, investigations, handoffs, engineering notes | AI agents & contributors |
| `docsrc/` | Public Sphinx documentation | End users & customers |

**When working on LumiBot, AI agents MUST:**
1. **Proactively update docs** - Don't wait to be asked; update both `docs/` and `docsrc/` as needed
2. **Check for doc gaps** - If you notice missing docs while working, flag or fix them in BOTH locations
3. **Keep examples current** - If you change API, update example code in both folders
4. **Add to FAQ/Common Mistakes** - When fixing user-reported bugs, document the fix
5. **Update engineering docs** - When you learn something about the codebase, add it to `docs/` so future AI sessions benefit

**Workflow for every code change:**
```
1. Identify relevant files in BOTH docs/ and docsrc/
2. Read them - are they accurate? Complete? Up to date?
3. If NO → Update them as part of your changes
4. If feature is undocumented → Add documentation to both locations
5. Build docsrc locally to verify customer-facing changes render correctly
```

**For `docs/` (AI/Engineering documentation):**
- Update `docs/BACKTESTING_ARCHITECTURE.md` when changing data flow
- Add to `docs/investigations/` when debugging complex issues
- Use `docs/handoffs/` for cross-session coordination
- Document "why" decisions and gotchas that future AI sessions need to know

**For `docsrc/` (Customer-facing documentation):**
- Update the relevant `.rst` file when changing user-facing behavior
- Add code examples that customers can copy-paste
- Document all parameters, return values, and edge cases
- Keep Getting Started guide accessible to beginners

**Examples of proactive documentation:**
- Working on `get_historical_prices()`? Check `strategy_methods.data.rst` AND `docs/BACKTESTING_ARCHITECTURE.md`
- Fixing a bug in Alpaca broker? Check `brokers.alpaca.rst` - does it mention this edge case?
- Adding a new order type? Update `strategy_methods.orders.rst` AND add an example to `examples.rst`
- Discovered a tricky caching behavior? Add it to `docs/` so future AI sessions don't rediscover it

**Do NOT:**
- Assume docs are complete because they exist
- Skip doc updates because "it's a small change"
- Leave doc updates for "later" or "another PR"
- Only update one location when both need updating
- Forget that `docs/` helps future AI sessions be more effective

**Remember:** If you touch code, check BOTH doc locations. If docs are incomplete, fix them. This is part of the definition of done for any task.

---

## Running tests when a local dotenv selects a remote data source

If a local `.env` or `.env.local` sets `BACKTESTING_DATA_SOURCE` (or similar) to a remote data
source, LumiBot loads it at import and unit tests can start making remote data requests and hang.
Run tests with dotenv loading turned off:

```bash
PYTHON_DOTENV_DISABLED=1 LUMIBOT_DISABLE_DOTENV=1 python3 -m pytest <tests for the files you changed>
```

Do not run local tests or backtests against a shared remote data service: stray local runs take
capacity from real work. Tests that exercise dotenv loading opt in inside their own fixtures.

## Test Philosophy (CRITICAL FOR ALL PROJECTS)

### Test Age = Test Authority

When tests fail, how you fix them depends on **how old the test is**:

| Test Age | Authority Level | How to Fix |
|----------|----------------|------------|
| **>1 year old** | LEGACY - High authority | **Fix the CODE**, not the test. These tests have proven themselves over time. |
| **6-12 months** | ESTABLISHED - Medium authority | Investigate carefully. Likely fix the code, but could be test issue. |
| **<6 months** | NEW - Lower authority | Test may need adjustment. Still verify code isn't broken. |
| **<1 month** | EXPERIMENTAL | Test is still being refined. Adjust as needed. |

### Check Test Age Before Fixing

```bash
git log --format="%ai" --follow -- tests/path/to/test.py | tail -1
```

### Conflict Resolution

When old tests and new tests conflict:
1. **Old test wins by default** - it has proven track record
2. If the new test represents genuinely new functionality, **ask the user for judgment**
3. Document any judgment calls in the test file with comments

This philosophy applies to ALL projects, not just LumiBot.

---

## North Star Metrics and OKRs (CRITICAL)

**Every project MUST have clearly defined North Star metrics and OKRs.** If metrics don't exist for this project, propose them as your first action. If they exist, reference them when making decisions.

- Track leading indicators weekly. Create dashboards and graphs to visualize progress.
- When starting any task, check: does this move a North Star metric? If not, question its priority.
- See the private workspace operating instructions for the full framework when
  working inside Rob's local BotSpot/Lumiwealth environment.

# Agent evals are part of "done" (2026-09-24)

LumiBot's agent runtime now ships 78 builtin tools against 16 eval cases.
Twenty-seven of those tools landed in a single day and one of them got an eval.
That is the gap these rules close.

- **Every new agent tool ships with at least one eval.** A tool with no eval is
  not done. Put the case in `agent_eval_cases/` next to the others.
- **Every eval must fail first**, for the reason a customer would actually hit,
  and the red artifact is saved in `agent_eval_baselines/` with the date in the
  filename. An eval that was green from birth proves nothing.
- **Repeat policy.** A new or changed case must reach three consecutive passes
  before it is recorded as established; the runner enforces this itself through
  `target_passes()`, so you do not need to pass `--repeat 3`. An established
  case then runs once on the ordinary gate. Prior passes carry forward, so an
  interrupted run resumes rather than restarting.
- **Run it:**

  ```bash
  python3 scripts/run_agent_evals.py --max-cost-usd 10
  ```

  Defaults are `--repeat 1` and `--max-workers 8`. Evals are network-bound, not
  CPU-bound, so raising workers is the cheapest speedup available.
- **Highest-value gaps right now**, in order: order lifecycle (market vs limit
  vs bracket, limit walking, wait-for-terminal, partial fills, rejections),
  look-ahead discipline when the agent reads the open web through
  `browser_*`, `http_request` or `rss_fetch`, then indicators, futures and
  forex. See `docs/research/2026-09-24_lumibot-4.6.1-game-plan.md`.
- **Look-ahead is special.** LumiBot blocks look-ahead mechanically where it
  owns the data path. It cannot once the agent reaches an arbitrary page or
  API, so those cases are the only protection that exists there. When you add a
  look-ahead eval, teach the rule in the matching skill in the same change.

## Long-Term Architecture

- Make architectural decisions for the long term. Do not accept a stopgap that only works for now and is meant to be replaced later.
