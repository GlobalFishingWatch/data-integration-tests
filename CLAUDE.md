# CLAUDE.md — `data_integration_tests`

## Repo orientation

This repo houses `dit`, the cross-pipeline integration-test framework for GFW data pipelines (currently `pipe-gaps`, `anchorages_pipeline`/port-visits, `pipe-events`/fishing).

**Jira epic: [PIPELINE-4698](https://globalfishingwatch.atlassian.net/browse/PIPELINE-4698) (DIT development).** dit is still a POC. File new dit work items under this epic and reference their keys in Plan-changelog entries.

Read these in order before coding:

1. [`docs/framework.md`](docs/framework.md) — the framework guide: concepts, building blocks (pinning, run cache, run context, images, Dataflow knobs), the cloud runtime, adding a pipeline.
2. [`docs/architecture.md`](docs/architecture.md) — visual reference: repo ownership, run modes, workflow flows, Cloud Build runtime, image namespace. Mermaid diagrams; renders on GitHub.
3. [`docs/composer-drift.md`](docs/composer-drift.md) — the drift check against production's DAGs: how it reads composer, what it compares, verdicts, frozen specs, adding a spec.
4. [`docs/context.md`](docs/context.md) — background, source bugs the framework caught, branch state at handoff.
5. [`docs/plan.md`](docs/plan.md) — the implementation plan. Sections worth bookmarking: **Architecture: three-repo split**, **Public API contracts (Phase 1)**, **Phase 1 subagent task breakdown**.
6. [`docs/framework-vision.md`](docs/framework-vision.md) — long-term shape. Don't optimise for it; Phase 1 stays imperative.

Per-pipeline detail (versions, modes, commands, run history) lives next to the workflows: [`workflows/README.md`](workflows/README.md) is the index.

## Working agreements

- **`dit` is library-first, CLI-second.** Anything new must be importable Python; the CLI is one consumer of the library.
- **`dit.compare` is a thin shim** over `table-check`. Comparison features go upstream into `table_identical_checks`, not here.
- **`dit` reads composer-dags as data, not code.** No `import gfw.common.…` or `import gfw.pipes.…`. Sync via YAML (Phase 4).
- **No workflow lives in two places.** Canonical home is `dit/workflows/<pipeline>/`; in-repo workflows in processing repos are allowed for spikes only.
- **Plan changes get logged.** Whenever an architectural decision changes, update `docs/plan.md` and append the change to the **Plan changelog** below in the same commit. Subagents treat `docs/plan.md` + this changelog as the alignment surface.
- **README Features and Roadmap sections stay current.** The README is the operational dashboard for outsiders and future maintainers. Whenever a feature lands, drops, or shifts shape — or a roadmap phase advances status, completes, or gets re-scoped — update `README.md` § "Features" or § "Roadmap" in the same commit. Treat both sections with the same discipline as the Plan changelog: out-of-date is worse than under-detailed.
- **Pipeline-contract audits.** When adding a pipeline to `dit`'s scope (or when an existing pipeline's interface changes), audit it against `docs/pipeline-contract.md` and update the adoption matrix in the same commit. Workflow-side workarounds for missing contract items require a Plan-changelog entry explaining the trade-off — the integration-test workflow must not silently carry pipeline-specific workarounds.
- **Stay clear of prod-relevant infrastructure.** dit is a testing-shaped consumer of GFW infrastructure: read access is unrestricted, but writes go only to dit-namespaced paths. Concretely — never push to `gfw-int-infrastructure/*` (the canonical pipeline image registry) and never push to prod-shaped namespaces inside wf827 (`gcr.io/world-fishing-827/anchorages_pipeline/`, `encounters_pipeline/`, `advanced_fishing_detection/`, etc.). All dit images go under `gcr.io/world-fishing-827/dit/*` instead — see [`docs/conventions.md`](docs/conventions.md) for the namespace + standard build-and-push workflow. The only explicit exception: creating branches in pipeline repos with potential fixes that might eventually merge to prod is in scope (branch existing is normal dev workflow; the merge is owned by whoever holds the button, not dit).
- **Snapshot auto-push: assume origin is public.** `make dit-cloud` against a dirty pipeline checkout auto-creates a snapshot commit and pushes it to the pipeline repo's `origin`. Any pipeline repo could be (or become) a public GitHub repo. Three defense layers:
  - **`git add -u` (tracked-only) is the default capture.** Modifications + deletions to files already in HEAD; never untracked files (including `git add`-ed-but-uncommitted ones). The convenience alternative (`git add -A`) was explicitly rejected — it would auto-push any rogue `.env`/`sa.json`/dataset/log in the working tree.
  - **Pre-push banner** lists the changed paths so a tracked credential or a surprise modification surfaces before the push happens. Ctrl-C is still available.
  - **Pre-push secret scanner (gitleaks v8.30.1, pinned).** Extracts the snapshot tree to a temp dir, runs `gitleaks detect`; a finding aborts the snapshot before either the commit or the push are created. Required by default — if gitleaks isn't on PATH and no bypass is set, the snapshot refuses to proceed. Override is `DIT_SKIP_SECRET_SCAN=1` with a loud `WARNING: secret scan BYPASSED` banner. Pre-baked into ditbox.

  When designing related features:
  - Never widen what's captured beyond `add -u` without a corresponding loud safety story (banner, scanner, opt-in flag).
  - The banner output must show the user exactly which paths are about to be pushed before the push happens.
  - For files that contain secrets and were once tracked by mistake, the remediation is `git rm --cached <file>` + `.gitignore` + `make clean-snapshot REF=<sha>` if a snapshot already landed on origin.
  - Treat any committed-once secret as compromised; rotation is the load-bearing step, not the `clean-snapshot`.
- **The AIS staging datalake is the default: for new workflows, and since 2026-12-10 for the two pipe-gaps workflows, the two port-visits workflows and `pipe_segment/ais.py` (each switched after a passing run on it). The others keep the 2020 cohort until a run on the datalake passes. Both are among FOUR first-class targets.** dit runs against (1) the 2020 AIS staging cohort `pipe_ais_test_202408290000` (2020 only, 142 ssvid, ~4 GB; not rewritten by a running pipeline: tables last modified 2024-08-30, `normalized_messages` 2026-06-03, which only the pinning pipe-segment workflows read), (1b) the AIS staging datalake `gfw-int-ais-staging-datalake` (production's pipe5 structure, 500 ssvid including the 142, 2012-01-01 to 2026-11-19, ~260 GB `messages_positions` and 108 GB `research_messages`, rebuilt by the staging DAG), (2) VMS (2012 onward, ~503 GB, cheap per-window — full backfills are feasible and 7-30 days is extremely cheap), and (3) AIS prod (2012 onward, ~23-80 TB, **final integration tests only**, 7-30 days for recent years / 3-6 months for 2012-2020). The two staging cohorts are named source sets in `dit.cohorts` (`--cohort staging-2020|staging-datalake`); a workflow maps its source flags to cohort roles and fills the flags left unset from the cohort, so tables live in one place, not in ten workflows. Targets 2 and 3 are legitimate choices, not exceptions to be apologised for; pick by what the test needs to reach, since the 2020 cohort is too thin for some behaviour (see `README.md` § "Source data targets"). What the rule below actually protects is that a **default no-flag run stays cheap** — through a bounded default window chosen per source set (the datalake's: 2025-05-01 to 2026-07-31), and through the small 2020 cohort for `--cohort staging-2020` (owner-agreed wording, 2026-12-10; the datalake's window was June 2026 before, and a default run on it reads 30 to 135 GB, dry runs in README § "Source data targets"). Sizing a run by a table's total bytes is the wrong instinct: partition pruning means the VMS default scans less than the AIS-staging default does. A new workflow takes `--cohort` with `staging-datalake` as its default and the cohort's window as its default dates; an existing workflow that has not switched yet keeps the 2020 cohort, and it switches only after a live run on the datalake (switching changes its cache keys and the meaning of its past results: say so in the CHANGELOG and the pipeline's page). After a switch, `--cohort staging-2020` must give exactly the old run (same tables, dates and cache-key params; tested in `tests/test_cohorts.py`). Why the 2020 cohort stays: it is small, frozen, and DIT's run history before 2026-12-10 is on it. The canonical inventory of targets and their tables lives in `README.md` § "Source data targets"; **document new staging tables there in the same commit that lands the consuming workflow**, and add the role to the cohort in `dit.cohorts` (the README is the discoverability surface — if a new table only lives in workflow code, the next person re-derives it or worse, points at prod by default). For prod-only inputs not mirrored to staging, expose an opt-in flag, default off, with help text noting that enabling it pins from prod. No workflow has such a flag today. (Satellite timing offsets are not a case for one: dit's segmenter workflows do not run them at all. See `workflows/pipe_segment/RUN_INSTRUCTIONS.md` § "No satellite timing offsets in DIT".)
  - **Default date ranges live under the same convention.** A cohort's data window is read from `INFORMATION_SCHEMA.PARTITIONS` (and its first and last timestamps), never from its name, and is recorded in `dit.cohorts` (`first_day`, `last_day`, `window`). The 2020 cohort's NAME (`pipe_ais_test_202408290000`) is the upstream *snapshot* date, NOT the data date — the actual messages inside are **2020 AIS**. A new workflow's `--start` / `--end` defaults must (a) **cover dates within the cohort's actual data window** (Beam's date-range conventions are typically half-open, so an end date one day past the last data day is fine — `dit.cohorts.fill_dates(..., end_exclusive=True)` does this) and (b) **come from the cohort's window** (`fill_dates`), not from a constant of the workflow. An existing workflow keeps its own 2020 defaults (they differ: a year, a month) for `staging-2020` (`fill_dates(defaults_cohort="staging-2020")`), whatever its default cohort, and takes the cohort's window for any other cohort. When introducing the first workflow against a new staging dataset, verify the data window against `INFORMATION_SCHEMA.PARTITIONS` for the source table before committing dates — reading the cohort name as a year is the cheapest way to ship a workflow that runs cleanly against zero rows. A window on the datalake must also stay off its live edge: its normalized messages get a new day daily.
  - **A cohort that is not frozen is pinned or version-checked.** The datalake's tables were rebuilt in full on 2026-12-03..06 and get new data daily. A workflow on it either pins its sources by copy at run start (the cross-version wrappers, `outage_recovery.py`, the pipe-segment workflows), or reads them live and records their last-modified times (`dit.cohorts.source_versions`): in its run-cache key, so a row on other data is never a hit, and again before comparing (`warn_if_sources_changed`). Never read such a source live without one of the two; `outage_recovery.py --no-pin` is refused on it.
- **Policy: all dit BQ artifacts belong in `world-fishing-827.tech_great_expectations`.** Output tables, cache rows (`dit_runs`), AND source pins all live in this one canonical dataset — no per-experiment dataset creation. The Cloud Build SA (`automated-testing@`) has `bigquery.tables.create` on that dataset but **not** `bigquery.datasets.create` on the project (intentional: narrow IAM, no dataset spam); the table-level-only cancel-run guard (`_looks_like_table_fqn` in `dit.cache`) is the structural protection enforcing this policy. **Pin sources with copies** (`dit.bq.pin_source_into_experiment`: `CREATE TABLE … LIKE … AS SELECT`, per-table `expiration_timestamp`; a view source is copied with a plain `CREATE TABLE … AS SELECT`, since BigQuery refuses `LIKE` and snapshots on views), not snapshots. A snapshot with an expiration needs `bigquery.tables.deleteSnapshot`, which no DIT identity has here, and BigQuery refuses snapshots across organisations. Workflows still on `snapshot_into_experiment` cannot pin until they move to copies. The five-PR migration that established this shape (M1 → M5) landed 2026-06-08 / 06-09; the transitional legacy-dataset protection rule it carried is no longer needed — no workflow creates `dit_exp_*` datasets anymore.
- **Pipe-gaps reprocess contract: backfill from `start_date` to the end of available data.** `pipe-gaps raw-gaps` (`detect` before v0.11.0) is NOT designed for arbitrary mid-range backfills — every reprocess implicitly commits to overwriting the tail of the versioned gaps table (`<bq_out_gaps>_versioned`) from `start_date` to `+∞`. This is intentional (not a bug): the pre-write delete in the upstream pipe-gaps repo's `src/pipe_gaps/assets/queries/gaps_delete.sql.j2` is unbounded on the right, so a reprocess takes ownership of every downstream row. The exact rule (same at v0.10.0 and v0.17.1): closed gaps are deleted where `DATE(end_timestamp) >= start_date`, open gaps where `DATE(start_timestamp) >= start_date`; neither has an upper bound. Pick `start_date` as far back as you need; `end_date` MUST be the most-recent-data day. A `start_date=D / end_date=D+15` reprocess **deletes every gap in `[D, …)` and only re-emits `[D, D+15]`** — the rows for `[D+16, …]` are gone until the next full reprocess. Same contract applies to sibling pipelines in the org unless their docs say otherwise. **dit workflows that orchestrate pipe-gaps raw-gaps** (today: `workflows/pipe_gaps/outage_recovery.py`, `workflows/pipe_gaps/mode_equivalence.py`) must respect this: any stage representing a reprocess MUST extend to `--end`. Workflow-author specifics live in [`workflows/pipe_gaps/CLAUDE.md`](workflows/pipe_gaps/CLAUDE.md).
- **Beam-version pin symmetry across laptop and cloud installs.** The submission-side `apache-beam` version MUST match the version baked into the pipeline's worker image, or Dataflow rejects the job with `"Pipeline construction environment and pipeline runtime environment are not compatible"`. This is load-bearing for `workflows/pipe_gaps/*` (they submit in-process via `dit.runners.dataflow`, so the laptop venv IS the submitter); academic for `port_visits`/`pipe_events`/`pipe_segment` workflows (submitter is the worker image itself via `dit.runners.docker`) but pinned symmetrically anyway. The single source of truth is the `PIPE_GAPS_BEAM_VERSION` / `ANCHORAGES_PIPELINE_BEAM_VERSION` / `PIPE_SEGMENT_BEAM_VERSION` constants at the top of `Makefile`; both the laptop install targets (via target-specific `BEAM_VERSION` + the `WITH_BEAM_CONSTRAINT` macro that writes a `pip --constraint` file) and the cloud path (via the `ifeq ($(PIPELINE),...)` block feeding `cloudbuild-dit.yaml`'s `_BEAM_VERSION` substitution) read from those same constants. **Rule:** any PR that bumps a `DEFAULT_WORKER_IMAGE` to a tag whose embedded beam pin differs from the current constant MUST bump the matching `*_BEAM_VERSION` constant in the same commit. Otherwise the laptop venv and the workers silently re-diverge as soon as someone recreates their venv. Upstream pipelines' `pyproject.toml` pins of the `apache-beam[gcp]~=2.X` form are PEP-440-permissive (`>=2.X, ==2.*`) and resolve to the newest 2.x at install time — exactly the drift mechanism the constraint exists to lock down.
- **Git workflow: feature branches + squash-merge.** Each non-trivial change lives on a short-lived branch named `<type>/<short-slug>` where `type` ∈ {`feat`, `fix`, `docs`, `refactor`, `test`, `chore`}. Iterate on the branch with small commits — that history is useful working state. When the work is done, open a PR (`gh pr create`) and delegate its review to an **independent Sonnet subagent**, given only minimal context (the PR number and repo, not your own conclusions) so it can raise concerns on its own. Address its blocking and should-fix findings (or record why not) and re-review if the change was substantial; then **squash-merge** to main so `main` gets one clean commit per feature. Trivial one-line fixes (typos, broken links) can go straight to `main` and don't need a branch. Delete branches after merge. Why: with the volume of feedback per change, direct-to-main produced 5–10 small commits per feature on `main`; feature-branch + squash gives `main` one commit per feature while preserving iteration history in the PR view.
- **Refactor discipline: protect concurrent workflow runs while shipping changes.** Other people's `make dit-cloud` runs read shared state at submission time: the `gcr.io/world-fishing-827/dit/ditbox:latest` image (pulled at build start), the `_DIT_REF=main` default in `cloudbuild-dit.yaml` (cloned at build start), and the `world-fishing-827.tech_great_expectations.dit_runs` cache table (row schema is shared). A run that's already executing is safe — those things were captured at submission — but a broken commit on `main`, a bad `:latest` push, or a non-back-compat schema change will affect the *next* run that fires. Match the discipline to the surface a change touches:
  - **Additive library work** (new `dit.*` modules, new params with defaults, sibling helpers, lifts that workflows opt into): feature branch + PR + independent Sonnet-subagent review is sufficient. The per-run `pip install` of the dit checkout picks the new code up; nothing breaks until a workflow file is flipped to consume it.
  - **Workflow file changes** (`workflows/*/*.py`): same, plus an optional cloud smoke against the touched workflow from the feature branch (`_DIT_REF=feat/my-branch make dit-cloud ...`) before merging. The `WORKFLOW_FILE_SHA1` in the cache key invalidates cleanly, but mode-aware `canonical_params_dict` changes can still subtly shift cache lookups — verify on a real run.
  - **`dit_runs` schema changes**: dual-write windows + `ADD COLUMN IF NOT EXISTS` migrations. Precedent: `pipeline_dirty` → `unreviewed_code` (M-pivot-3) kept the legacy column dual-written for one release. Never drop or rename a column in the same release it's introduced.
  - **`ditbox` image (`make publish-ditbox` to `:latest`)**: only re-publish after verifying the new ditbox against a real cloud run. The image is pulled per `make dit-cloud` invocation — a bad `:latest` affects every subsequent run immediately. Consider also tagging `:<sha>` and smoke-testing the SHA tag before flipping `:latest`.

  Tagged releases (next bullet) are the natural maturity step that takes `_DIT_REF=main` off the default critical path entirely — at `v0.1.0` the default flips to the tag, `main` becomes opt-in for testing, and breaking changes on main stop affecting anyone who hasn't asked to be a tester.
- **Releases tag `main` as `v0.X.Y`** when a meaningful set of features has landed (pre-1.0 incrementing minor freely). At tag time, move `CHANGELOG.md`'s `[Unreleased]` content under a new `## [v0.X.Y] — YYYY-MM-DD` heading and start a fresh `[Unreleased]` block. GitHub Releases auto-populate from tags via `gh release create v0.X.Y --notes-from-tag` or by writing release notes manually.
- **CHANGELOG.md is the user-facing change log.** `CHANGELOG.md` records what's available to users of `dit` (CLI flags, new helpers, new workflows, fixes). The Plan changelog in this file is dev-internal — plan-doc evolution, design refinements, why a commit happened. Both get an entry when a user-visible feature lands; CHANGELOG framed for users, Plan changelog framed for the next maintainer.
- **Claims about production need evidence from data, not from reading code.** Before stating that production is broken, or why a production table changed, check in this order:
  1. the data on both sides of the change: sources, providers and key columns, day by day;
  2. what production's jobs actually ran: the BigQuery job history (query text, referenced tables, rows written);
  3. known context: the knowledge base and Jira.

  A code reading, or an agent's report of one, is a hypothesis. Label it as one, check it before repeating it, and build no recommendation or escalation on it. The same holds for audits: "the tag says" is not "production does".

  Why: on 2026-11-19 an audit read pipe-segment's satellite-offsets query, saw that it only matches date-sharded tables, and concluded that this was why production's `satellite_timing_offsets` has no rows after 2026-04-21. That was wrong. The AIS feed changed provider in the days after 2026-04-21, and the new feed's messages carry no receiver IDs, so there is nothing to compute per-receiver offsets from. The wrong explanation was repeated for a day, shaped advice on a DIT option, and was nearly passed to the pipeline's owners. One query of the message sources by day showed the real cause.

## Installing pipeline dependencies

`dit` is pipeline-agnostic; per-pipeline workflow deps (`pipe-gaps`, `anchorages_pipeline`, `pipe-events`) install separately via Makefile targets. `PROJECTS` (default: `$(realpath ..)`, i.e. sibling checkouts) tells the Makefile where to find them; override via env var or by copying `.envrc.example` → `.envrc` for direnv. See [`docs/usage.md`](docs/usage.md) for the full table; the operational summary:

| When | Target |
|---|---|
| Active dev on a pipeline (fast inner loop, edits picked up live) | `make install-<pipeline>` |
| Reproducible install of a specific committed ref (~5-10s; non-editable) | `make install-<pipeline>-ref REF=<sha-or-branch>` |
| Snapshot the current dirty working tree to `refs/dit-snapshots/<pipeline>/<sha>` on origin and install from it | `make snapshot-<pipeline>` |
| Target ref's transitive deps drifted (rare) — drop `--no-deps` | append `FULLDEPS=1` |
| Remove a single snapshot ref locally + on origin (secret-leak remediation only) | `make clean-snapshot PIPELINE=<name> REF=<sha-or-full-ref>` |

Notes:

- The framework-only `make install` works without any pipeline; the dataflow runner won't load until a workflow install brings `apache-beam[gcp]` transitively.
- `make snapshot-<pipeline>` produces a **deterministic orphan commit** from the dirty working tree (`git write-tree` against a temp index seeded from HEAD + `git add -u` against the temp index → captures modifications + deletions to **tracked files only**; then `git commit-tree` with frozen author/committer dates+identity → identical tree → identical SHA). Parent SHA recorded in the commit message as `dit snapshot of <40-char-sha>`. Requires `git push` permission on the pipeline's origin.
- Snapshots live forever by design (bytes-scale, hidden namespace under `refs/dit-snapshots/*`). No periodic cleanup. `make clean-snapshot` exists only for accidental-secret remediation; the previous broad-sweep `make clean-snapshots` was removed in M-pivot-1.
- The non-editable install modes (`-ref`, snapshot) point the debugger at the installed copy under `venv/lib/python3.x/site-packages/<pipeline>/`, not your dev tree. If you're stepping through pipeline source, use the editable target instead.

## Plan changelog

Most-recent-first: prepend new entries above the existing ones. Each entry is one commit's worth of plan-doc changes; cite which sections moved.

### 2026-12-10 — The staging datalake is the default of five workflows; its window is 2025-05-01 to 2026-07-31

**Trigger and owner decisions (2026-12-10).** #111 made the datalake an opt-in on seven workflows and said a live run on it decides each switch. The runs passed on 2026-12-09 (below). The owner decided: (1) switch the defaults of `pipe_gaps/mode_equivalence.py`, `pipe_gaps/outage_recovery.py`, `port_visits/ais.py` (with `cross_version_ais.py`, which follows it) and `pipe_segment/ais.py`; (2) leave `identity_match_key.py` (not run on the datalake, cannot run in Cloud Build today), `encounters/ais.py` (its run is pending, with its Cloud Build support on another branch), `encounters/vms.py` (VMS) and pipe-events (cannot use the datalake yet); (3) change the datalake's default window from June 2026 to 2025-05-01 to 2026-07-31, both days included: "much more data than the 2020 cohort, but still small enough that processing time does not matter next to the other overheads". The working agreement's general rule on default windows ("a narrow date window") is open with the owner and is not reworded; only its parenthetical naming the window moved.

**Decisions.**
- **`fill_dates(defaults_cohort=...)`, renamed from `default_cohort`.** The parameter named the cohort a workflow's own date constants were chosen for, which was its default cohort. After the switch they differ: the constants are the 2020 dates, the default is the datalake. Every workflow older than cohorts now passes `staging-2020`, so `--cohort staging-2020` keeps its old dates whatever the default. A rename, not an alias: all callers are in this repository (`encounters/ais.py`'s call moved too; a parallel branch editing that file may need a one-line rebase).
- **Port visits: `STEM_COHORT`.** `resolve_cohort` keyed the stem path on `DEFAULT_COHORT`; it now keys it on `STEM_COHORT` (staging-2020). `--source-dataset-stem` without `--cohort` is now refused, and the message names `--cohort staging-2020`. Considered and rejected: making a typed stem imply the 2020 cohort; `--cohort` has a default, so a typed `--cohort staging-datalake` could not be told from it.
- **`cross_version_ais.py --baseline-production` takes no cohort** (changed in the review fixes below; the first commit refused only a `--cohort` other than the default, so a typed `--cohort staging-datalake` passed and the datalake's messages were filled in, though unused).
- **`outage_recovery.py`** keys its 2020 stage dates on `staging-2020` explicitly; `cohort_stage_dates` of the new window is 2025-05-01, 2026-07-28, 2026-07-29 (one-day outage), 2026-07-31. Its help texts show both cohorts' dates.
- **Cache keys.** Params of `--cohort staging-2020` are byte-identical to a no-flag run's at origin/main 7618c66, for every mode of `mode_equivalence.py`, `outage_recovery.py` and `port_visits/ais.py` (`tests/test_cohorts.py`, `GOLDEN_KEYS`: `compute_cache_key` with a fixed workflow sha1). The full key of such a run still misses its old rows once: every workflow file changed, and its sha1 is in the key by design. A default run's key changed (other sources and dates, and the datalake's versions). Stated in CHANGELOG and the pipelines' pages.
- **Worker caps and sizing unchanged** (cost thresholds are the owner's). pipe-gaps' full-window jobs take the backfill sizing (8 days or more); port visits keeps 4 workers and the daily AIS sizing; its `step1_memory_hint` stays quiet on the datalake, which counts as staging data (tested).
- **Tests written on 2020 fixtures name the cohort.** In the workflow test files that assumed the 2020 defaults (outage recovery, port visits incremental and parallel, v5 CLI, pipe-segment, sizing, worker caps, raw-gaps), every parse and main call passes `--cohort staging-2020`, so they keep testing what they were written for (several would otherwise still have passed, for another reason). Tests that pin the defaults were changed deliberately; new ones cover the default cohort's resolution, the window, 457 days of `4_daily`, 15 monthly slices of `6_parallel` and the baseline's pins.

**Data and cost of the new window (2026-12-10; partition metadata and dry runs only).**
- `research_messages`: 4.2 to 5.3 M rows in every month 2025-04 to 2026-07 (the lookback day 2025-04-30 is in April). `messages_positions`: 6.4 to 16.7 M rows in every month 2025-05 to 2026-07, about twice as many from 2026-05. Normalized messages: all 457 days have rows (275,336 to 781,571), and 2025-04-30 too (369,696). `segment_info` and `segs_activity` are read whole.
- One read over the window: pipe-gaps messages 10.57 GB, port visits step 1 10.25 GB (step 2's inputs 0.09 GB a job), encounters raw 11.30 GB, pipe-segment 26.88 GB (also its copy).
- A default run, pins included: mode equivalence 33.1 GB, outage recovery 39.3 GB (copies 17.8 and 0.16 GB), port visits 31.9 GB, cross-version copies 39.7 GB plus about 31.9 GB per binding, pipe-segment 134.7 GB. The copies' reads are estimated on the source (same partitioning). The metadata queries billed about 50 MB (BigQuery's 10 MB minimum each).

**Runs recorded** (Cloud Build, 2026-12-09, DIT 7618c66, `--cohort staging-datalake`, June 2026, the window then; outputs expire after 30 days): `90183136` and `c6f37f8f`, `--dry-run` access checks, passed; `812d79a4` (run `3fc3980cdca7`), `mode_equivalence.py`, v0.17.1, 3 of 3 IDENTICAL, 21,704 gaps; `d3904432` (run `f4dfe24ef0dd`), `port_visits/ais.py`, v5.0.1, 2 of 2 IDENTICAL, 1,415 visits; `fd41ed7b` (run `0e45670146e4`), `pipe_segment/ais.py`, v5.1.0, 9 of 9 IDENTICAL; `cbaf5f56` (run `76425443eb8e`), `outage_recovery.py --synthetic-outage`, IDENTICAL, 21,704 gaps. `segment_vessel_daily.py` (PR #257 against v6.1.1): `b801cf2f` (2026-12-09, run `3be16a23757f`, staging, kaniko build `f031c51d`) and `0e5b7914` (2026-12-10, run `52517343fed2`, `--production-input`), 6 of 6 IDENTICAL each; `35efe14f`, outside the workflow: the PR's `--dry-run` needs an existing output table. `identity_match_key.py --dry-run` failed twice (`c18ffe8f`, `e76e42c0`): inside the build it cannot fetch pipe-segment's origin and refuses DIT's default overlay image; recorded as a known limit, not fixed.

**Also.** `tests/test_composer_drift_live.py`: the pipe-segment known-drift reasons name v6.1.1 (composer PR #3195, merged 2026-12-05 as 38b9e6559). README 7e and `workflows/README.md` no longer say `segment_vessel_daily.py` has not run; `workflows/pipe_gaps/README.md` gains the 2026-12-02 runs from this changelog, which its run history lacked.

**Review fixes (same PR, 2026-12-10).** An independent review found nothing blocking. Applied:
- **Docs match the code on the 2020 tables.** README § "Source data targets" (target 1 inventory) says the pipe-gaps and port-visits workflows reach the 2020 tables only with `--cohort staging-2020`, and that a stem without it is refused; the datalake's "It changes" bullet says `outage_recovery.py --no-pin` now needs `--cohort staging-2020`; `docs/production-baseline-2026-10.md` "Fixed inputs" lists any `--source-dataset-stem` and any `--cohort`.
- **`--baseline-production` takes no cohort.** `cross_version_ais.py` parses `--cohort` as `None` when it is not typed (`set_defaults` after `add_cohort_arg`; the help still names the default) and fills the default after parsing, outside production mode only. Production mode refuses any typed `--cohort`, the default's name included, with "drop --cohort (it pins production's own inputs and takes no --cohort)", and resolves no cohort at all. So the datalake tables `resolve_cohort` used to fill in after `_apply_production_mode` (the messages, unused) no longer exist in that mode. `_source_tables` returns `None` for a table with neither a flag nor a stem. Tested: the namespace holds no staging table; `_pin_specs` returns production's three tables; and through `main` (dry run, every cloud and git call patched) the views pinned are production's four, the binding gets `--source-segment-info-fqn`, `--source-segs-activity-fqn` and `--thinned-message-table` on those views and no `--source-messages-fqn` or `--cohort`, and the log names no staging table.
- **`pipe_segment/ais.py` states the size of its plan.** The plan log (and `--dry-run`) adds the window and cohort, the jobs per variant and a rough duration; `plan_warnings` (pure) warns when a variant has more than 100 jobs (`LARGE_VARIANT_JOBS`; `4_daily` over the default window is 457) or when the estimate reaches half of Cloud Build's 24-hour timeout, naming `--parallel`, `--start`/`--end` and `--modes`. The estimate (`ESTIMATE_*`): 6 minutes per Dataflow job plus 0.65 per day of data (1.5 per DirectRunner job), from the June 2026 run `fd41ed7b`, assumed linear, low for production's denser input. On the default window: the default run about 21 hours with the variants one after the other (it warns), about 5.4 with `--parallel`; `4_daily` alone about 51 hours. The README and RUN_INSTRUCTIONS say so and recommend `--parallel`.
- **The general rule's wording, owner-agreed:** in this working agreement, README § "DIT in one page" and `docs/framework.md` § 2, a default no-flag run stays cheap "through a bounded default window chosen per source set (the datalake's: 2025-05-01 to 2026-07-31), and through the small 2020 cohort for `--cohort staging-2020`", replacing "a narrow date window". The rest of the agreement is unchanged.
- **Nits.** A test derives the outage stage dates from the window and checks the docs that quote them (the pipe-gaps README and CLAUDE.md, CHANGELOG); the 2026-12-09 entry's line on the default cohort's dates points here; `workflows/encounters/README.md` says up front that `ais.py` still defaults to the 2020 cohort.

**Verified.** Ran: the full suite (2,277 passed, 6 skipped, 3 xfailed, after the review fixes; 2,266 before them; main 2,248); the drift check at composer `origin/main` 728f967eb with this branch's library, output identical to main's (exit 1 for the known drift); `--cohort staging-2020` against origin/main's no-flag run, byte-identical in sources, dates, pins, plans and cache-key params of the five workflows (a script in the session's scratch directory).

**Not verified.** No run on the new window. Its full-window jobs read 10 to 13 times June's data: the June runs took 46 minutes to 2.5 hours (pipe-segment's, sequential, about 25 minutes per 30-day job), so a default pipe-segment run without `--parallel` may take about 21 hours (its plan now warns); and the memory of the long jobs on 4 workers (port visits, pipe-segment) is untested at that size. Estimates from the June logs, not measured.

**Sections moved.** `src/dit/cohorts.py` (module docstring, `STAGING_DATALAKE.window` and its comment, `add_cohort_arg` help, `fill_dates`); `workflows/pipe_gaps/mode_equivalence.py`, `outage_recovery.py` (`DEFAULT_COHORT`, docstring "Defaults", `_stage_default_help`, help texts, `parse_args`); `workflows/port_visits/ais.py` (`DEFAULT_COHORT`, `STEM_COHORT`, `resolve_cohort`, help texts), `cross_version_ais.py` (docstring example, help texts; review fixes: `--cohort` parsed as `None`, `parse_args`, `_apply_production_mode`, `_source_tables`); `workflows/pipe_segment/ais.py` (`DEFAULT_COHORT`, docstring, help texts; review fixes: `ESTIMATE_*`, `CLOUD_BUILD_TIMEOUT_HOURS`, `TIMEOUT_WARNING_SHARE`, `LARGE_VARIANT_JOBS`, `estimate_job_minutes`, `estimate_plan_hours`, `plan_warnings`, `log_plan`); `workflows/encounters/ais.py` (the renamed keyword only). Tests: `tests/test_cohorts.py` (default cohorts, the golden keys, the window, the baseline's pins, the outage dates quoted in the docs), `tests/test_port_visits_cross_version_ais.py` (the baseline takes no cohort, through `main`), `tests/test_pipe_segment_ais.py` (plan size), `tests/test_composer_drift.py`, `tests/test_composer_drift_live.py`, and the 2020 prefix in eight workflow test files. Docs: the source-target working agreement above (heading, the general rule's wording, the switch rule, `defaults_cohort`); README (DIT in one page; Features, Source data targets: targets 1 and 1b, the target 1 inventory, port visits' lineage, "Why target 1 is still there", "It changes", "Windows and cost", "Access", "Which workflows take it"; Roadmap 7e, 7f, 7g); `docs/production-baseline-2026-10.md` ("Fixed inputs"); `workflows/README.md` (§ "Source cohorts", the workflow tables); the pipe-gaps, port-visits, pipe-segment and encounters pages, `workflows/pipe_gaps/CLAUDE.md` (worked examples), `workflows/pipe_segment/RUN_INSTRUCTIONS.md`; `docs/framework.md` §§ 2 to 4 and the new-workflow table, `docs/usage.md`, `docs/plan.md` § `dit.cohorts`; the 2026-12-09 cohort entry below (a pointer to this one); CHANGELOG § 2026-12-10.

### 2026-12-09 — `workflows/pipe_segment/segment_vessel_daily.py`: the v6 `segment-vessel-daily` step, base against head (pipe-segment PR #257)

**Trigger and owner decisions.** pipe-segment PR #257 (head 9a1ca86) computes all days of `segment_vessel_daily` in one query instead of one query per day; the command line does not change. Production runs v6.1.1 (81780b9) in the AIS v3, AIS v5 and VMS v5 daily DAGs (composer `origin/main` 728f967eb, `dit composer-dag`). Agreed with the owner: a new single-step workflow beside the two v5-era pipe-segment workflows (not a port of them); variants (mode, side) as in `pipe_segment/ais.py` and `port_visits/ais.py`; base = production's own image (reading it is in DIT's scope); default input the new AIS staging datalake, production's input opt-in only; pin with the lookback; outputs only in `tech_great_expectations`; a drift spec against `core_ais_v5`. The analysis: `claude_untracked/20261209175011_pipe_segment_pr257_dit_readiness.html` (local, not in the repository).

**Shape.**
- **One step, one input, one output per variant**, run through `dit.runners.docker` with entrypoint `pipe-segment` (model: `pipe_events/fishing.py`). No Beam, no Dataflow, no overlay.
- **Modes** `1_bf`, `2_bfd`, `3_bftruncate`, `4_daily`, `8_chunks` (`--chunks`, a `dit.slices` spec, default `15d`). Every plan is checked with `dit.slices.check_chain` at parse time.
- **Sides**: `@base` runs `--base-image` (default `us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-segment:v6.1.1`), the rest the head.
- **Reference** `1_bf@base`; `--compare reference|all-pairs`; exit 1 on any difference.
- **Pin**: `dit.bq.pin_source_into_experiment` over `[start - (window_days - 1), end]` on `summary_timestamp`.
- **Checks**: outputs empty before (`require_empty_tables`); after, rows in every table and unique `(seg_id, ssvid, day)` (one query per table, capped at 10 GB), else no comparison and exit 1; comparison exact.
- **`--job-costs RUN_ID`**: a separate command over `world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries`, parameterised, grouped by side, mode and statement, capped at 5 GB.

**Decisions.**
- **Mode number 8 for the chunks.** 4 to 7 are taken in other workflows (`4_daily`, `4_mutate_recover`, `5_outage_*`, `6_parallel`, `7_bfdrerun`), following the 2026-11-24 rule that a mode number is free in every workflow.
- **Default `--modes` includes `4_daily@base`.** In v6.1.1 a call over a range and a call per day run identical SQL per day, so the two base variants are a determinism probe. Measured on the default window's input: 50 groups (101 rows) tie on the `LEAD` ordering `(ssvid, first_pos_timestamp)` among rows with `pos_count > 10` (query, 2026-12-09, 2 MB). Whether a tie changes a result is not known. Cost: 21 more one-query calls.
- **Default window 2024-12-25 to 2025-01-14, inclusive.** 21 days across a month and a year boundary, so `15d` and `month` chunks each give two chunks and a chunk edge falls inside a 30-day window. Every day of it and its lookback has rows (about 340 vessels, 650 to 1,000 rows a day; a 1.3 MB query). Inclusive dates as in `pipe_segment/ais.py`; the CLI's exclusive end is computed per call.
- **Output guard at parse time**: any `--dest-dataset` other than `tech_great_expectations` is refused, so a personal `DIT_DEST_DATASET` also refuses this workflow. `--suffix` is restricted to `[A-Za-z0-9_-]`. Trade-off: no scratch-dataset runs.
- **Plain image rule, with one refusal.** The step stages nothing in a temp dataset, so unlike the two older pipe-segment workflows this one auto-builds unreviewed code (`dit.worker_image`). But a reviewed commit that is not the one tagged v6.1.1 would run production's v6.1.1 image as head, which makes base and head the same code (the case after PR #257 merges). `check_reviewed_head` refuses that before pinning, unless `--image-tag` is given; when the tag cannot be read in the checkout it warns. Runs without head variants, and compare-only runs, pass `check_images=_no_images` so nothing is built.
- **`--build-from-source` applies to the head only**; the base runs its image. Unlike `ais.py`, which refuses `@base` with it.
- **Run cache per variant**, one table per record. Head key: the checkout's commit and the head image's digest. Base key: `pipeline_commit="base-image"` and the base image's digest, so a new head commit does not invalidate the base. Params: side, window, every call's days, `--window-days` and the pinned copy's name. A new pin is a new name, so hits need `--reuse-pin`. A head built from the working tree never reads the cache (a dirty docker-runner tree records HEAD, so its change is not in the key); its row is still written. A base row records the base image (`dataclasses.replace` of the run context). Failures are recorded (`RECORDED_FAILURES`, `JobFailed` a `SystemExit`).
- **`dit.compare` gains `exact`**: a forward of `table-check`'s own `--tolerance=0 --rel-tolerance=0` (v0.3.1, read), not a new comparison feature. The step adds no floats (integer sums, MIN/MAX, one division per `freq`).
- **No container variable.** pipe-segment builds its BigQuery client with `--project`; `GOOGLE_CLOUD_PROJECT` is not set.
- **Labels** as repeated `--labels=k=v`; gfw-common's `NestedKeyValueAction` accumulates them (same code at v0.10.0 and v0.28.0, `git diff`, empty).
- **The drift spec** lives in `workflows/pipe_segment/composer_drift.py` as a third spec; the two existing specs are unchanged. DIT-owned: `--labels`, `--bq-out-segment-vessel-daily`; accepted: `--bq-in-segment-identity-daily` (the pinned copy). `--no-rich-logging` and `--project` are passed and compared.
- **Not built**: a run starting at the table's first day (possible with `--start`); a check of the PR's `--dry-run` against a missing output table; a production-baseline mode; a parallel-slices mode (the step's declaration stays `unknown`).

**Workflow-side workarounds for missing contract items.** None.

**Review fixes (same PR).** An independent review found nothing blocking. Applied:
- **The copy's name holds a hash of the source** (`pin_role`: `PIN_ROLE` plus 8 hex of the sha1 of the source FQN). The staging and production inputs are both `segment_identity_daily`, and `pinned_source_fqn` keeps only the table name, so `--reuse-pin` with the other source passed `require_pinned_source` and read the wrong copy, and the cache, keyed by the copy's name, mixed the two. The general gap in `dit.bq` (framework § 5, "A known gap") stays; fixing it there would rename every workflow's copies.
- **The copy is capped at 50 GB by default** (`DEFAULT_PIN_MAX_GB`), not DIT's 1 TB: the default window's copy is 0.074 GB on staging and 4.9 GB on production's input, so a mistyped wide window with `--production-input` is refused. The pipeline's own queries have no cap DIT can set; they read at most the copy each.
- The tail is built only in the two modes that use it; a commit shorter than 7 characters never matches the v6.1.1 tag.
- Tests added: reuse per source, skip-pipelines with skip-comparisons, `--tail-days 0`, a failing variant under `--parallel` (the others finish, nothing is compared).

**Second review round (same PR).** A second independent review found nothing blocking. Applied:
- **A base row's provenance.** `run_variant_cached` replaced only the image in the run context, so a base variant's `dit_runs` row recorded the checkout's commit, `unreviewed_code=TRUE` and snapshot parent for a table production's image wrote. Now `variant_context` also replaces `pipeline_commit`, `unreviewed` and `pipeline_commit_parent` (`base_provenance`): production's image records `PRODUCTION_COMMIT` (81780b9, `git rev-parse v6.1.1^{commit}`), reviewed, no parent. Local to the workflow; `run_with_cache` unchanged. **Refinement of the reviewer's ask:** another `--base-image` records `BASE_SIDE_COMMIT` and unreviewed (DIT knows neither commit nor review state, and `dit.snapshot.is_unreviewed` answers "unreviewed" when unsure), not reviewed. The cache key is unchanged.
- **A dirty tree on the docker runner.** It is recorded as `HEAD`, no snapshot is made, and the image is `git archive` of that commit (or an existing tag, or a flag), so uncommitted edits are not run, while the run is labelled unreviewed. New additive library helper `dit.git_info.warn_if_image_misses_dirty_tree` (a docker-runner counterpart of the Dataflow-only helper that the no-dirty-tree pivot removed): a loud warning, silent with `--build-from-source` and when `DIT_PIPELINE_COMMIT` is set (`make dit-cloud` snapshots a dirty tree, so the commit holds the edits). `PIPELINE_COMMIT_ENV` repeats `dit.snapshot.ENV_PIPELINE_COMMIT` (`dit.snapshot` imports `dit.git_info`); a test keeps them equal. Called in `main` and `--dry-run` when a head variant runs.
- Nits: the `--suffix` help says `-` becomes `_` and to run one run per suffix at a time (two runs starting together can both see empty tables); the job-costs estimate says the same in code and README, from the dry run of the generated query; the README says a non-zero comparison code can also be a comparison error.

**At merge, after #111 (2026-12-09).** Main merged into the branch; `DEFAULT_SOURCE_TABLE` now comes from `dit.cohorts.STAGING_DATALAKE` (same table; a test pins the name), and `PRODUCTION_COMMIT` is v6.1.1's full commit id, as run rows record commits elsewhere (the second review's nit). Full suite on the merged tree: 2,248 passed, 6 skipped, 3 xfailed. The default window (2024-12-25 to 2025-01-14, chosen to cross a month and a year boundary) differs from the datalake cohort's June 2026; which rule applies is open with the owner.

**Verified.** Ran: the full suite, 2,178 passed, 6 skipped, 3 xfailed (90 new: 78 for the workflow, 3 for `dit.compare`, 6 for the dirty-tree helper, and the parametrised drift tests; the live drift test covers the new spec). The new tests pass with Google credentials made unavailable. The workflow's `--dry-run` from a throwaway local clone at 9a1ca86 (personal account): 7 variants, 54 calls, 6 comparisons; pin dry run 0.074 GB (staging), 4.875 GB (`--production-input`). The drift runner at composer 728f967eb: the new spec in sync (the runner exits 1 for the known drift of pipe-gaps and the two older pipe-segment specs). BigQuery dry runs of the job-costs query (0.48 GB over its default search window, creation days 2026-12-06 to 12-09) and the duplicate-key query. Read: the PR diff and v6.1.1's CLI, config, table config and schema (`git show`); gfw-common v0.28.0's CLI options; `table-check` v0.3.1's tolerance parsing; the staging and production `segment_identity_daily` metadata and partitions.

**Not verified.** No call, pin, comparison, image build or Cloud Build ran. Unchecked: `automated-testing@`'s read access to `gfw-int-ais-staging-datalake.segments_v1`; pulling production's image from Cloud Build's nested docker; the kaniko build of pipe-segment v6's `prod` stage; the run time (estimated about half an hour with `--parallel`) and cost (estimated a few US cents on staging, about 1.6 USD with production input).

**Sections moved.** New: `workflows/pipe_segment/segment_vessel_daily.py`, `tests/test_pipe_segment_segment_vessel_daily.py`, `tests/test_compare.py`, `tests/test_git_info_dirty_warning.py`. `src/dit/compare.py` (`exact`); `src/dit/git_info.py` (`PIPELINE_COMMIT_ENV`, `warn_if_image_misses_dirty_tree`). `workflows/pipe_segment/composer_drift.py` (`VESSEL_DAILY_SPEC`, `segment_vessel_daily_tokens`; `SPECS`). `tests/test_composer_drift.py` (registry lists). Docs: `workflows/pipe_segment/README.md` (update note on production's v6.1.1; new section; files table), `workflows/README.md` (version row, three table rows), README (Features: compare, run cache; Workflows table; Source data targets paragraph; Roadmap 7e), `docs/framework.md` § 3, § 6, § 8, `docs/pipeline-contract.md` (v6.1.1 note), CHANGELOG § 2026-12-09.

### 2026-12-09 — The staging datalake as a named source set: `dit.cohorts`, `--cohort` on seven workflows

**Trigger.** GFW set up `gfw-int-ais-staging-datalake`, a staging copy of production's pipe5 datalake. Owner: treat it as the newer, more comprehensive alternative to the 2020 cohort; use it for new workflows, and in existing ones replace the 2020 data or at least offer it.

**What the data says (2026-12-09; metadata, table descriptions, small queries, 3.0 GB billed).** Production's dataset and table names, one dataset per stage, about 0.25 % of production's rows. 500 distinct ssvid, a superset of the cohort's 142; 488 in 2020. Every MONTH table has data from 2012-01-01 to 2026-11-19; the normalized messages, every day to 2026-12-07. Written by pipe-segment v6.1.1, pipe-measures 6.0.3, pipe-research 6.1.0, pipe-anchorages v5.0.1, encounters v5.0.0, pipe-gaps v0.18.0. Not frozen: every partition was rewritten on 2026-12-03..06, and the normalized messages grow daily. Providers follow production's history, kpler (no receiver) from about 2026-04-22. The `__PR_*_eval` copies and the twelve empty `*_lloyds` datasets are not for DIT. Inventory: README § "Target 1b".

**Decision: `dit.cohorts` now.** The two reviews of 2026-06 recommended it; three things make it pay off today rather than later:
- the second staging cohort has another layout (a dataset per stage, no `_internal`/`_published` halves), so the stem convention cannot name it and its tables would otherwise be copied into each workflow;
- its window is all of 2012 to 2026, so the default window must be chosen once and recorded with the data, not per workflow (the cohort-name-as-year mistake happened twice);
- it changes, so whether a source may be read live is a property of the data that workflows must ask about.

Kept small: two cohorts (VMS and AIS production are not cohorts yet; their workflows keep their flags), roles named after tables, and three helpers. Not a params file and not composer-derived (option 2 of the 2026-06 review; option 4 stays reachable).

**Shape.**
- `Cohort` (frozen): tables by role, `first_day` / `last_day`, a default `window`, `frozen`, `vessels`; validated at import (window inside the data, tables fully qualified).
- The workflow's source and date flags default to `None`; after parsing, `fill_sources` and `fill_dates` fill what is unset. Explicit flags win. A post-parse fill rather than `set_defaults` from a pre-parse: no abbreviation trap, no second parse, and a typed value is always told from a default.
- On the workflow's default cohort its own date defaults stay (the 2020 workflows differ: a year, a month), so a run without flags is the run it was: tested per workflow, and the drift check's output is byte-identical to `origin/main`'s. *(Superseded 2026-12-10 by the datalake default: the 2020 dates stay on `staging-2020`, `fill_dates(defaults_cohort=)`; entry above.)*
- Roles may differ per cohort: pipe-gaps reads `messages_positions` on the 2020 cohort and `research_messages` on the datalake, the table both AIS v5 DAGs give pipe-gaps (the gaps tables' descriptions).

**Decision: opt-in on every existing workflow; the datalake is the default for new ones.** Schema fit was established for seven workflows by reading each pipeline's queries at DIT's version and by dry runs, but none has run on the datalake. The brief preferred the opt-in where a switch needs a live run; every switch does. The runs that would decide each switch are in the per-pipeline pages and in the report of 2026-12-09.

**Decision: a cohort that is not frozen is pinned or version-checked.** Workflows that already pin (cross-version wrappers, `outage_recovery.py`, pipe-segment) need nothing more; `outage_recovery.py --no-pin` is refused for any source that may change (`is_frozen_source`). The three that read live (pipe-gaps mode equivalence, port visits, encounters) record the sources' table-level last-modified times (`source_versions`): in the run-cache key of the two that have one, and re-read before comparing, with a warning on change. Table level, not partition level: coarser (a write outside the window also misses the cache), one metadata call per source, never a stale hit. Pinning those three by copy was the alternative; it would have added a pin path to three workflows for this change.
- **Trade-off, recorded:** the version rule applies to any source that is neither a frozen cohort's table nor a DIT pin (`dit_exp_*` in `tech_great_expectations`, `is_frozen_source`), not only the datalake. Runs of `mode_equivalence.py` and `port_visits/ais.py` on production tables passed by flag now miss their old cache rows once, and whenever the tables change. That was a latent stale-hit risk. The 2020 cohort's keys are unchanged, and so are cross-version bindings', which read pinned copies (no metadata read for either). `encounters/vms.py` (the same code) reads its VMS sources' versions for the warning.
- **Review fixes (same PR).** An independent review found nothing blocking. Applied: DIT's own pins count as frozen (the first cut treated a cross-version binding's pinned copies as live sources, which would have changed its keys and read metadata on a default run); the VMS behaviour is in the CHANGELOG. Left as is: `cross_version_ais.py` does not forward `--cohort` to its bindings (they get the pinned copies by per-table flags; forwarding it would make `resolve_cohort` refuse nothing but is not needed).
- **Review fixes, second round (same PR).** A second independent review found nothing blocking. Applied:
  - `outage_recovery.py --no-pin` is refused when any source fails `is_frozen_source`, not when a source is in the selected cohort's datasets: the first rule let datalake tables passed by flag under `staging-2020` be read live with no version recorded. Side effect: `--no-pin` on production sources (the VMS example in its docstring) is now refused too; its help had only warned against it.
  - `source_versions` is best effort. A failed metadata read (VMS sources, for one, where `automated-testing@`'s metadata access is unverified) warned nothing and aborted the run before any work. Now it warns and goes on; the source gets `unreadable:<unique value>`, so the run's key matches no other row, and `use_run_cache` turns the run's cache reads off. The row is still written for cleanup. Rejected: a constant placeholder in the key, which could return a row computed on older data.
  - Documented: a view's last-modified time is its definition's (`dit.bq.table_last_modified`, `source_versions`); no workflow passes a view through this path.
  - The 2020 cohort is "not rewritten by a running pipeline", with its dates (tables 2024-08-30, `normalized_messages` 2026-06-03), not plain "frozen". `is_frozen_source` keeps it frozen: `normalized_messages` is read only by the pipe-segment workflows, which pin it.
  - Tests: a failed metadata read; the `--no-pin` case above; the warning in `mode_equivalence.main` when a source changes between the run's start and its comparison.
- **Review fixes, third round (same PR).** A delta review found nothing blocking. Applied: wiring tests for the three cache calls that go through `use_run_cache` (`mode_equivalence._run_with_cache`, port visits' `_run_with_cache` and its `--thin-once` job), each checked to fail when its edit is reverted; `workflows/pipe_gaps/CLAUDE.md` states the `--no-pin` refusal.

**Not possible yet: pipe-events.** v4.2.17's steps 2 and 3 need `product_vessel_info_summary`, which the datalake does not have; the cohort's covers 132 of 500 vessels (its 327 vessel ids all exist in the datalake's `segment_vessel`, queried). The way in is the port to v9.0.0. `encounters/vms.py` has no `--cohort` (VMS is its own target).

**Also.** `dit.workflow.is_staging_source` counts the datalake as staging data for the cost hint. Coordination: a parallel PR (pipe-segment PR #257's workflow) defaults to `segments_v1.segment_identity_daily`; the role is in the cohort for it.

**Verified.** Ran: the full suite (2,158 passed, 6 skipped, 3 xfailed; 62 new tests in `tests/test_cohorts.py`, 2 in `tests/test_worker_ips_and_sizing.py`, 6 cache-wiring tests in the pipe-gaps and port-visits test files); the drift check at composer `origin/main`, identical output to `origin/main`'s DIT (exit 1 for the known drift: pipe-gaps v0.18.0, pipe-segment v6.1.1, encounters, pipe-events). Dry runs of each pipeline's source queries at DIT's version against the datalake.

**Not verified.** No Dataflow, Cloud Build or docker run. Whether `automated-testing@` can read the project: it has no direct binding there, nor on `gfw-int-ais-datalake`, which it has read in Cloud Build (builds `947240a8`, `7781dd48`); both grant the same groups; group membership could not be read (denied). A Cloud Build `--dry-run` with `--cohort staging-datalake` would settle it for free.

**Sections moved.** New `src/dit/cohorts.py`, `tests/test_cohorts.py`; `src/dit/workflow.py` (`STAGING_PROJECTS`, `is_staging_source`); `src/dit/bq.py` (`table_last_modified` docstring); `workflows/pipe_gaps/CLAUDE.md` (`--no-pin`); `tests/test_pipe_gaps_mode_equivalence.py`, `tests/test_port_visits_ais.py`, `tests/test_port_visits_incremental.py` (cache wiring); `workflows/pipe_gaps/{mode_equivalence,outage_recovery}.py` (`DEFAULT_COHORT`, `COHORT_SOURCES`, `cohort_stage_dates`, parsers, cache key, `main`); `workflows/port_visits/ais.py` (`resolve_cohort`, `_live_sources`, cache key, `main`), `cross_version_ais.py` (parser, production-mode conflicts); `workflows/encounters/ais.py`, `vms.py` (`cohort = None`); `workflows/pipe_segment/ais.py`, `identity_match_key.py` (parsers); `tests/conftest.py` (`source_modified`). Docs: the source-target working agreement above (rewritten, with a new sub-bullet on cohorts that are not frozen); README (Source data targets: four targets, "Target 1b"; "Where the edges are"); `workflows/README.md` § "Source cohorts"; the five per-pipeline pages; `docs/framework.md` §§ 2, 12, 14; `docs/plan.md` § `dit.cohorts`; `docs/workflow-orchestration-2026-06.md` (recommendation 1 status); CHANGELOG § 2026-12-09.

### 2026-12-09 — PR #107: main merged in (#110); the April 2026 production test of pipe-anchorages PR #184 recorded

**Run.** Build `d76e37e4` (2026-12-04, 10:02 to 17:40 UTC), run `5d290ce2750a`, experiment `pr184-apr26b`, on `ditbox:py313` (#110) with `BEAM_VERSION=2.78.0`, DIT at 93544fb. Head cd3f9b0 only: `1_bf` against `2_bfd:incremental --tail-days 29` over 2026-04-01 to 04-30, `--steps port_visits`, step 2 from production's `raw_port_events` pinned as a copy, datalake `segment_info` and `segs_activity` read live, production-mirrored sizing, cap 4. The owner chose no `full-state` variant and no base side for this run. An earlier laptop attempt (run 4934410f0118) was stopped on 2026-12-03 because a laptop run blocks suspend; this is why #110 exists.

**Result.** NOT IDENTICAL: 3,539,636 visits identical, 106 differ (0.003 %) on 87 vessels.
- **Inputs:** `raw_port_events` pinned; for the live two, the job history (`tech_dq_monitoring.v_all_gcp_projects_queries`) shows writes at 02:13 and 03:20 UTC on 2026-12-04, next at 02:03 on 12-05, so neither changed while the run read them.
- **Cause, from data:** every differing vessel has records of several segments at the same instant (about 700 of 1.7 million vessels in April). For 105 of the 106 visits such an instant falls inside the visit or within 10 minutes of it, the last at 61 minutes. That is the exception the PR documents in `CreateInOutEvents._one_record_per_instant`: the kept record is the segment's with the most records in what the run walks, which a day and a month count differently. Such instants rise from 2026-04-22, when the AIS provider changed; not shown as the cause.
- **Observed on the side, for the PR's author:** the state carries every vessel ever seen and each run writes a full snapshot partition, with no partition expiration. 34.5 GiB after 30 runs vs 4.7 GiB of visits; a full-history state about 45.7 million vessels (estimated from `segment_info`, calibrated on 1 to 7 April: 782,058 against the run's 781,972). Daily jobs are CPU-bound on one worker; a 16-vCPU worker is estimated at about 7 minutes a day, not tried.

**Decisions.** None new for DIT. Main merged into the branch (not rebased): each of the 12 commits would conflict in CHANGELOG and this file, and the PR is squash-merged. Both conflicts resolved by keeping both sides, newest first.

**Sections moved.** `workflows/port_visits/README.md` (§ "Running the PR #184 test": Cloud Build command replaces "Run it from a laptop"; new § "The April 2026 production test"; run history row); CHANGELOG § 2026-12-03 Verified.

### 2026-12-04 — A Python 3.13 ditbox variant, opt-in per run

**Trigger.** pipe-anchorages requires Python >= 3.13 since v5.1.0, and pipe-gaps since v0.18.0, which the AIS v5 DAG has been configured for since 2026-12-02. ditbox is built on `python:3.12-slim`, so `make dit-cloud` could not install those refs. The PR #184 tests of 2026-12-03 therefore ran from a laptop. The owner stopped the April production run because a laptop run blocks suspend and stalls the job chain when the laptop sleeps, and asked for Cloud Build instead.

**Decision: a variant, not a switch.**
- The Dockerfile takes `PYTHON_VERSION` (default 3.12).
- `make publish-ditbox DITBOX_PYTHON=3.13` pushes `:py313` and `:py313-<sha>`.
- `make dit-cloud DITBOX=py313` runs in it, through the `_DITBOX_IMAGE` substitution, whose default is `ditbox:latest`.
- `:latest` stays on 3.12, so no other run changes. This follows the refactor discipline: `:latest` is shared runtime.
- Switching the default needs every pipeline's DIT default checked on 3.13. pipe-gaps v0.17.1 and pipe-segment v5.1.0 declare `>= 3.12`; pipe-events v4.2.17 declares no bound. None was tried on 3.13.

**Review fixes (same day).**
- A guard step in the ditbox build refuses a non-3.12 Python on `:latest`, even when the build is submitted directly.
- The SHA tag is one complete substitution (`_SHA_TAG`) and is never empty.
- `DITBOX_PYTHON` must be a minor version.
- `make dit-cloud DITBOX=<variant>` stops before submitting unless `BEAM_VERSION` was given explicitly (`$(origin BEAM_VERSION)` is `file` for the per-pipeline default). That default is the 3.12-era pin, and uv would reject it against a newer ref's `~=` requirement.

**Not verified at commit time.** The variant image's build, and a run in it. The first use is the PR #184 April production test.

**Verified before merge (2026-12-04, recorded 2026-12-09).** `ditbox:py313` built from this branch (Cloud Build `118b4e01`, `sha256:11b24c28510b…`). The PR #184 April production test ran in it (Cloud Build `d76e37e4`, `DITBOX=py313 BEAM_VERSION=2.78.0`): Python 3.13.18, apache-beam 2.78.0, pipe-anchorages 5.1.1 from `cd3f9b0`; 31 Dataflow jobs from nested docker under `--network=cloudbuild`; comparison and output expiry ran. The build ended FAILURE only because the comparison found differences (DIT exits 1); the run itself is recorded with PR #107. `:latest` is still 3.12.

**Sections moved.** `docker/ditbox/Dockerfile` (header, `ARG PYTHON_VERSION`); `docker/ditbox/cloudbuild.yaml` (`_PYTHON_VERSION`, `_TAG`, `_SHA_TAG`, the guard step, the build arg); `cloudbuild-dit.yaml` (`_DITBOX_IMAGE`, step `name`); `Makefile` (`publish-ditbox` with `DITBOX_PYTHON`, `dit-cloud` with `DITBOX`); `docs/framework.md` § 8 (the variable table, ditbox); CHANGELOG § 2026-12-04.

### 2026-12-03 — The PR #184 test ran: incremental port visits identical to the full rebuild on staging

**Run.** Run `a4e457827b92`, experiment `pr184`, laptop run (ditbox's Python 3.12 cannot install pipe-anchorages >= v5.1.0) from a clean clone of pipe-anchorages at the PR head cd3f9b0, DIT at da28ec6. Images: base `gcr.io/world-fishing-827/dit/pipe-anchorages:v5.1.1-a9a9d4c-temp-dataset-905dc761` (sha256:8b4f231d4c04...), head `...:pr184-cd3f9b0-temp-dataset-0ba56e19` (sha256:83fbff28b6d1...), both self-checked when built. Staging cohort 2020, `--steps port_visits --thin-once --parallel`, variants `1_bf:full@base` (reference), `1_bf`, `1_bf:full-state`, `1_bf:incremental`, `2_bfd:incremental`, `7_bfdrerun:incremental`, e2-standard-2 / 25 GB passed explicitly. 16 Dataflow jobs, about 60 minutes in all (the `--thin-once` step-1 job 17 minutes, each daily job 5 to 6).

**Result.**
- Visits: all 5 comparisons against the base's full rebuild IDENTICAL, 10,596 visits matched each. So: the PR changes nothing without `--incremental` (`1_bf`), the bootstrap path gives the same visits (`full-state`), incremental from an empty state over the year matches, the hand-over of three daily jobs from the state matches (`2_bfd`), and rerunning the last three days in order matches (`7_bfdrerun`: the delete hook leaves no duplicate and loses nothing).
- State of 2020-12-31: all 3 comparisons IDENTICAL, 309 vessels each, on every column table-check compares; it excluded `open_visits` with its warning, as expected.
- Open visits, compared by hand: a query over the four state views of `TO_JSON_STRING` of each vessel's `open_visits` ordered by `visit_id` (events included) found 174 open visits, identical for all 309 vessels in every variant (1.7 MB read).
- The author's known difference (same-instant records of several segments) did not appear on this cohort.
- Output expiry (#109) ran against real tables for the first time, under the operator's personal account: every output, views included, expires 2027-01-02 (30 days; largest table under 1 GiB). `automated-testing@`'s permission to do the same is still unverified.

**Not shown.** Production volume or production data; the tie-break difference the author found on production; Cloud Build (blocked by ditbox's Python); cost (worker-hours not read).

### 2026-12-03 — PR #107 rebased onto main 0cf5868 (#109): every output the incremental variants write expires with its run record

**Conflicts.** `src/dit/workflow.py`: #109's `import contextlib` and #107's `import itertools` at the same line; both kept. CHANGELOG and this changelog: both sides kept, newest first; #107's 2026-12-03 entries sit above #109's because #107 lands after it. Everything else merged without conflict, `_run_with_cache`'s `output_expiration_days` pass-through included. A line-by-line check (every line each PR added or removed, as a multiset per file, against the result) found nothing of #107, #108 or #109 missing.

**Wiring the expiry (#109) into what #107 writes.** Every output is now in a run record, and `run_with_cache` gives each record one expiry when it is done:
- **The `--thin-once` table** is its own record (`_thin_once` calls `run_with_cache` directly); it now passes `output_expiration_days`, so `--output-expiration-days` reaches it. Without that it had the size rule but ignored the override.
- **A variant's state table** was already in its record (`extra_output_tables`), so it gets the expiry with the visits table.
- **The views of the last day are in the variant's record now.** A variant whose state is compared (`compared_state_variants`: the sequential head variants that write state, when there are at least two) creates its view at the end of `execute_variant`, after its last job, and `_run_with_cache` lists it (`_state_view`, named before it exists by the new pure `dit.bq.derived_source_fqn`). So the view gets its tables' expiry, never outlives them, and `make dit-cancel` drops it. `compare_state` creates nothing in a run; it names the views. This supersedes #109's note that the views are pins (entry below): a view of the last day reads DIT's own output, it is no copy of an input. A failed job raises before the view; a lone state writer creates none.
- **`--skip-pipelines`** (an earlier run's tables): `compare_state` creates a missing view as before, with the derived-view helper's own 7 days, in no record. Its tables belong to the earlier run, so the run has no record to put it in; 7 days is the pins' lifetime.
- **The pinned copy of `--thinned-message-table`** is in no record and keeps `--pin-expiration-days`. A test runs `main` with the real `run_with_cache` and checks that the copy never reaches `set_output_expiration`, and that every record's names and days are as above.

**Trade-off.** Creating the view inside the variant means a failure to create it (a BigQuery error after the jobs succeeded) now fails that variant, and its row is not written; its tables still get the expiry (`outputs_expire` is a `finally`). Before, it failed `compare_state` after every row was written. Accepted: the view needs only `bigquery.tables.create` on `tech_great_expectations`, which every DIT identity has.

**Verified.** Ran: the full suite, 2,088 passed, 6 skipped (pipe-gaps 0.17.1 and gfw-common 0.24.x are not installed in the shared venv, as on main), 3 xfailed (the known drift of pipe-gaps and pipe-segment); 8 tests new (`tests/test_port_visits_incremental.py` +6, `tests/test_bq.py` +2). The PR #184 `--dry-run` from the port-visits README: 6 variants, 16 jobs, 5 visits and 3 state comparisons, nothing resolved or created. The port-visits drift check at composer `origin/main` b361dcd74 (fetched 2026-12-03): in sync, exit 0. Read: both overlay images of the PR #184 test exist in `gcr.io/world-fishing-827/dit/pipe-anchorages` (`gcloud container images describe`, read only; digests in the overlay README). **Not verified:** no Dataflow, docker or BigQuery run; no `update_table` on a real table.

**Sections moved.** `src/dit/bq.py` (`derived_source_fqn`, used by `derived_source_into_experiment`); `workflows/port_visits/ais.py` (module docstring, `execute_variant`, `_run_with_cache`, `compared_state_variants`, `_state_view`, `_create_state_view`, `compare_state`, `_thin_once`); tests (`tests/test_port_visits_incremental.py`, `tests/test_bq.py`); `workflows/port_visits/README.md` (versions table, § Run cache, § What is compared, § Running the PR #184 test, § Run history); overlay README (status, § "The images of the pipe-anchorages PR #184 test", with digests); `docs/framework.md` § 6 "Output expiry" (When, Not covered); `docs/plan.md` § `dit.bq`; CHANGELOG § 2026-12-03 (incremental port visits).

### 2026-12-03 — PR #107 rebased onto main da49794 (#108): the incremental variants on the per-step sizing; the memory hint covers `--thin-once`

**Conflicts.** `workflows/port_visits/ais.py`: #108's `step1_memory_hint` and #107's `check_base_side` and image check were added at the same place; both kept. CHANGELOG and this changelog: both sides kept, newest first; #107's 2026-12-03 entries sit above #108's because #107 lands after it. Everything else merged without conflict. A line-by-line check found no line either PR added missing from the result, apart from the edits below.

**What #108 changes for the variants.** The default sizing is per step, production's daily AIS run (MEDIUM): the `--thin-once` job runs on step 1's e2-custom-4-10496, every step-2 job on e2-custom-4-10752, 50 GB disks (e2-highmem-4 on both before). The test that pins the default job's argv literally follows: only `--worker_machine_type` moved. The PR #184 command passes `--worker-machine-type e2-standard-2 --disk-size-gb 25` and is unchanged. #108's production-baseline target, `segment_info` cutover refusal and live drift tests touch no variant code.

**Integration, decided here.** `step1_memory_hint` (#108) looked at `--steps` only, so the `--thin-once` job (#107), one step-1 job over the whole window, never got the hint. It now counts that job, with the window as its length. `main` logs step 1's sizing when step 1 runs only through `--thin-once`, so the logged sizings and the staging-cost hint cover every step that runs. One test added.

**Docs.** The "drift since 2026-12-01, not fixed" item in `workflows/port_visits/README.md` § Known limits is gone: #108 fixed that drift. The earlier entries below keep their record as written. The PR #184 cost line names the new defaults; § Modes says the default compares each mode with `1_bf`.

**Verified.** Ran: the full suite, 2,007 passed, 6 skipped, 3 xfailed (the known drift of pipe-gaps and pipe-segment), the live port-visits drift test included; the PR #184 `--dry-run` (6 variants, 16 jobs, 5 visits and 3 state comparisons, nothing created); the port-visits drift check at composer `origin/main` b361dcd74 (fetched 2026-12-03; its one commit after ed73c1b2c, PR #3187, changes publication only), exit 0. **Not verified:** no image, Dataflow, docker or BigQuery run.

**Sections moved.** `workflows/port_visits/ais.py` (`step1_memory_hint`, `main`'s sizing log); `tests/test_port_visits_incremental.py` (`_MACHINE_TYPE`, the pinned argv); `tests/test_worker_ips_and_sizing.py` (+1); `workflows/port_visits/README.md` (§ Modes, cost line, § Known limits); CHANGELOG § 2026-12-03 (incremental port visits).

**Review fixes after the rebase (same day).** The drift items of the 2026-12-02 entry and the "Verified" line of the 2026-12-03 entry below are marked superseded by #108, which fixed that drift. `step1_memory_hint` and `_source_tables_read` read `args.thin_once` directly, as `main` does; `_head_runs` keeps `getattr`, since it also serves namespaces built without the variant attributes. `docs/production-baseline-2026-10.md` step 3 no longer says the target's e2-highmem-4 equals `ais.py`'s defaults: the target's e2-custom-4-10752 equals step 2's per-step default. #108's CHANGELOG line on the memory warning says it covers the `--thin-once` job. The output expiry of PR #109 is not wired into `--thin-once` here: that waits until #109 is merged and this PR is rebased onto it. (Done on the rebase onto #109, entry above.)

### 2026-12-03 — Port visits: PR #184 retargeted to head cd3f9b0; `--compare reference` by default; empty-table scope accepted; the state verdict does not cover `open_visits`

Same PR (#107), rebased onto main 034c32c (#106) first; the conflicts were documentation only, both sides kept.

**Owner decisions (2026-12-03).**
- **`--compare` defaults to `reference`** in `workflows/port_visits/ais.py`, as in the segmenter (`DEFAULT_COMPARE`). A default run compares two pairs, `1_bf` against `2_bfd` and against `3_bftruncate`, where it compared three; `--compare all-pairs` brings back the third. Not in the cache key, so no cache row changes meaning. The bindings of `cross_version_ais.py` run `ais.py` and refuse `--compare`, so they compare two pairs too. The PR #184 commands drop `--compare reference`, now the default.
- **`require_empty_outputs` checks only the variants that write state** (`full-state`, `incremental`): accepted as built (2026-12-02 entry below). Plain and `full` variants truncate, and the cross-version wrapper reruns them under fixed suffixes.

**Retarget to PR #184's head cd3f9b0** (coordinator request; the PR's head moved from 2bc6bde, six commits). Read with `git diff 2bc6bde cd3f9b0` in the pipe-anchorages checkout, which already held the commit (no fetch was needed):
- For DIT, only the state table's schema changed: the key `ssvid`, `vessel_id`, `as_of_date` and the other always-populated fields are REQUIRED, and `active_port_s2id` / `_lat` / `_lon` became one nullable RECORD `active_port` (`s2id`, `lat`, `lon`). The rest is behaviour-preserving (`trailing_gap_begin` is no longer called without a state, where it returned at once before), style, and a reworded caveat on how long state rows must be kept. CLI, `main.py`, `dag.py`'s reads, the hooks and `pyproject.toml` are unchanged.
- **`INCREMENTAL_COMMITS` holds both heads**, newest first: 2bc6bde has the same flags, so keeping it costs nothing; within one run every variant that writes state runs the same head image, so its state tables share one schema.
- The state key still holds: same grouping in `dag.py`, same `delete_query`, and the three columns are now REQUIRED.
- The overlay patch is unchanged (its hash `0ba56e19` stays in the tag): the expected head image is `pr184-cd3f9b0-temp-dataset-0ba56e19`.

**Correction found while re-checking the state comparison** (read in table-check v0.3.1, the version `requirements.txt` pins, `backend/schema.py`; not run). The 2026-12-02 caveat said table-check "documents no order-free comparison" for `open_visits`, implying the comparison might ERROR. In fact `_classify_array_field` marks an array whose element has a REPEATED child (`events`) UNSUPPORTED, and unsupported columns are left out with a warning. So **a state verdict does not cover the open visits at all**; it covers the key, `last_state`, `last_timestamp`, `last_seg_id` and `active_port`, which table-check flattens to three sub-fields compared NULL-safe (the sub-fields' REQUIRED mode, `is_nullable`, is not used in its queries). `STATE_COMPARE_CAVEAT`, the port-visits README and the CHANGELOG say so. Comparing the open visits needs a hand-written query or table-check support for nested arrays; open for the owner.

**Verified, and how.**
- Ran: the full suite, 1,980 passed and 6 skipped, with one failure, `test_composer_drift_live.py::test_port_visits_is_in_sync_with_production`, which failed on main too (composer moved). Superseded: #108 fixed that drift; after the rebase onto it the suite passes in full (entry above).
- Ran: the overlay's opt-in test against the local checkout. `temp_dataset_incremental.patch` applies to a `git archive` of cd3f9b0 and `temp_dataset.patch` does not. The unpatched tree fails `verify_overlay.check_static` and the patched tree passes it.
- Ran: the `--dry-run` of the PR #184 test with the cd3f9b0 image: 6 variants, 16 jobs, 5 visits and 3 state comparisons, nothing created. A default `--dry-run` lists two comparisons.
- Ran: the port-visits drift check at composer a399ec593: in sync.

**Not verified.** No image built, no Dataflow, docker or BigQuery run. table-check's handling of the state table was read, not run.

**Sections moved.** `workflows/port_visits/ais.py` (docstring, `DEFAULT_COMPARE`, `compare_all`, `--compare` help, `INCREMENTAL_COMMITS`, `STATE_COMPARE_CAVEAT`, head references); `workflows/port_visits/orchestration.py` (`PR_184_CLAIM`); overlay `README.md`, `build.sh`, `verify_overlay.py` (comments); tests (`test_modes_flag.py`, `test_port_visits_parallel.py`, `test_port_visits_incremental.py`, `test_port_visits_overlay.py`, `test_orchestration.py`); `workflows/port_visits/README.md` (versions table, § "Incremental port visits", § "What is compared", commands); `workflows/README.md` (port-visits row); `docs/framework.md` § 3 (worked example); `docs/plan.md` § Phase 2 (the port-visits run steps); `docs/pipeline-contract.md` (PR #184 note); CHANGELOG § 2026-12-03 (the PR's entry, re-dated).

### 2026-12-03 — Review fixes on PR #109 (output expiry): only the DIT dataset; one table at a time

An independent review found nothing blocking. Applied:
- **Only tables in `world-fishing-827.tech_great_expectations` get an expiry** (`dit.bq.EXPIRY_DATASET`, built from `DEFAULT_PROJECT` and `CANONICAL_DATASET`). Why: an output name is `--dest-dataset` plus a suffix the user may choose, so a run pointed at another dataset could name an existing table that is not DIT's and give it a 30-day expiry, which would delete it later. The working agreement puts every DIT artifact in that dataset. Any other name is not read and not changed; `expire_outputs` warns, naming it, and the run goes on. Trade-off: a run into a personal scratch dataset (`--dest-dataset` or `DIT_DEST_DATASET`) gets no expiry from DIT; such datasets usually have their own default expiration. `set_output_expiration(dataset=...)` names another dataset explicitly; no workflow does.
- **One table at a time.** The update loop stopped at the first error, so a 403 or a 412 (a job still writing) on one table left the rest without an expiry, and the warning named the whole record. Now each table is handled on its own: `NotFound` at the read or at the update (dropped in between) is `missing`; `PreconditionFailed` is retried once after a fresh `get_table`; any other error goes to `failed` with its message. A read that fails other than with `NotFound` is a failure of that table only; its size is then not counted. `OutputExpiration` gains `outside` and `failed`; `expire_outputs` logs the tables that got the expiry, and one warning per table that did not.
- **`identity_match_key.py` builds the outputs once.** `main` passes them from the adjusted interfaces it already built (`_sides`) through a new `outputs` parameter of `_run_binding`; a direct caller without it gets the offline interface's, computed before the worktree is made.
- **SIGTERM ordering kept**, and stated in `outputs_expire`'s docstring and `docs/framework.md`: `dit run` cancels first, then leaves the block, and the expiry skips the tables `cancel_run` dropped.

**Verified.** Ran: the full suite, 1,958 passed, 6 skipped, 3 xfailed (13 more tests: per-table failures, the retry, drops in between, the dataset restriction and its log, the outputs handed over by `main`).

**Sections moved.** `src/dit/bq.py` (`EXPIRY_DATASET`, `OutputExpiration`, `_dataset_of`, `_describe_error`, `set_output_expiration`); `src/dit/workflow.py` (`expire_outputs`, `outputs_expire` docstring, flag help); `workflows/pipe_segment/identity_match_key.py` (`_run_binding`, `main`); `tests/test_output_expiration.py`; `docs/framework.md` § 6 "Output expiry"; `docs/plan.md` § `dit.bq`; `docs/usage.md` § Cleaning up; CHANGELOG § 2026-12-03.

### 2026-12-03 — Every DIT output table expires: 7 days above 1 TiB, else 30, one expiry per run record

**Owner decision (2026-12-03).** DIT set an expiry only on its pinned input copies (7 days). The tables the pipelines write into `world-fishing-827.tech_great_expectations` got none, and the dataset has no default table expiration (`bq show`, 2026-12-03: no `defaultTableExpirationMs`). So tables of runs nobody cancelled stayed forever (two of a failed pipe-gaps mode were orphaned on 2026-12-02), and the run cache, whose TTL is the earliest expiry among a row's outputs (`dit.cache.expires_at_for`), fell back to one day. The rule: per run record, the largest table among its outputs chooses, more than 1 TiB 7 days, else 30; every output of the record, views included, gets the same `expiration_timestamp`, so a view never outlives its table and the cache's TTL equals the tables' lifetime.

**Shape.**
- **`dit.bq`**: the thresholds as one table (`OUTPUT_EXPIRATION_BY_SIZE = ((2**40, 7),)`, `DEFAULT_OUTPUT_EXPIRATION_DAYS = 30`), the pure rule `output_expiration_days(sizes)` (the largest threshold the largest size exceeds; strictly larger than 1 TiB), and `set_output_expiration(fqns, *, days=None)`: `get_table` for size and type, `update_table(table, ["expires"])`, names that do not exist skipped and reported, UTC. Views take `expires` through `update_table`: a `tables.patch` of `expirationTime`, which BigQuery's documentation gives for views ("Updating a view's expiration time", read through Context7, not run). No `ALTER VIEW` needed.
- **`dit.workflow`**: `expire_outputs` (best effort: any exception becomes a warning and `None`), `outputs_expire` (a context manager: the block, then the expiry, success or not; the block's error is the one that propagates), and `add_output_expiration_arg` (`--output-expiration-days N`, N ≥ 1), called from `add_dataset_args`.
- **`run_with_cache`** wraps `execute_fn` in `outputs_expire(output_tables, days=output_expiration_days)`, so the expiry is set before the row (succeeded or failed) is written and `expires_at_for` reads it. A hit sets nothing.
- **Workflows without the cache**, one record each as a run-cache row would be: encounters per mode (raw and merged; `vms.py` runs the same code), pipe-events fishing per mode (`mode_outputs`: two merged, two filtered, every slice's `_fishing_events_v<date>` and `_product_events_fishing_v<date>`, two views; names read at v4.2.17 with `git show`, nothing else written but a `_SESSION` temp table), the segmenter per variant (three tables), `identity_match_key.py` per binding (its adjusted interface's outputs; no expiry on a dry run). The cross-version wrappers write no outputs of their own; they pass the flag to their bindings as an extra.

**Decisions and trade-offs.**
- **Expiry on every failure, not only on `record_failures`.** The brief named the recorded-failure path. `outputs_expire` sets the expiry on leaving the block whatever happened, so a mode that dies with `SystemExit` (a failed docker step) or an interrupt, which writes no row, still gets its tables expired. Those are exactly the tables nobody cancels. Cost: a few metadata calls on the way out; a second Ctrl-C interrupts them.
- **Set after the record's last write, not per job.** The rule needs the final sizes, and a later `CREATE OR REPLACE` of a table would drop the expiry. For a multi-day mode the clock starts at the end of the mode.
- **Best effort, everywhere.** A denied or failed update never fails a run or replaces its error; the tables then keep no expiry and the cache row falls back to one day, as before.
- **A hit does not extend the expiry.** A cached table lives 30 days (or 7) from the run that wrote it, however often it is reused. Owner's brief.
- **The flag is runner-only.** In no `canonical_params_dict` (tested for port visits and both pipe-gaps workflows, every mode). Read with `getattr(args, "output_expiration_days", None)`, so namespaces built by hand (drift specs, tests) need no change.
- **Tests never reach BigQuery.** `tests/conftest.py` replaces `dit.bq.set_output_expiration` with a recorder for every test (fixture `output_expiry`); the real function is tested against a fake client.
- **Not covered:** tables a pipeline creates under names DIT does not know (Beam's staging tables in `--bq-temp-dataset`); a table `encounters/ais.py` pre-creates when the pre-creation itself fails before any mode runs. Pins keep their own 7 days.
- **For PR #107 when it rebases onto this:** its `--thin-once` job calls `run_with_cache` directly and should pass `output_expiration_days` too; its state tables are in `extra_output_tables`, so they are covered; its last-day state views are pins (superseded on #107's rebase onto this, entry above: the views are in the variant's record). The one-line addition to port visits' `_run_with_cache` will conflict with #107's edits there.

**Verified.** Ran: the full suite, 1,945 passed, 6 skipped, 3 xfailed (the known drift), 59 of them new in `tests/test_output_expiration.py`. Read: `tech_great_expectations` has no default table expiration (`bq show`, free); pipe-events v4.2.17's table naming (`git show`, read only).

**Not verified.** Nothing ran against BigQuery: no `update_table` on a real table. `automated-testing@`'s permission to update tables in `tech_great_expectations` is unverified: it can create tables there, and `bigquery.tables.update` usually comes with the same role, but no identity was tried. A denied update shows as the warning.

**Sections moved.** `src/dit/bq.py` (§ "Expiry of DIT's output tables": `OUTPUT_EXPIRATION_BY_SIZE`, `DEFAULT_OUTPUT_EXPIRATION_DAYS`, `output_expiration_days`, `OutputExpiration`, `set_output_expiration`); `src/dit/workflow.py` (module docstring; `add_dataset_args`, `OUTPUT_EXPIRATION_FLAG`, `add_output_expiration_arg`; new § (d0) `expire_outputs`, `outputs_expire`; `run_with_cache`); `src/dit/cache.py` (`expires_at_for` docstring); `workflows/pipe_gaps/{mode_equivalence,outage_recovery}.py`, `workflows/port_visits/ais.py` (`_run_with_cache`); `workflows/encounters/ais.py` (`run`); `workflows/pipe_events/fishing.py` (`mode_slice_ends`, `mode_outputs`, `main`); `workflows/pipe_segment/ais.py` (`run_variant`); `workflows/pipe_segment/identity_match_key.py` (`parse_args`, `_run_binding`). Tests: new `tests/test_output_expiration.py`, `tests/conftest.py` (`output_expiry`), `tests/test_workflow.py` (the `add_infra_args` key set). Docs: `docs/framework.md` § 6 "Output expiry" (new), `docs/plan.md` § `dit.bq` contract, `docs/usage.md` § Cleaning up, `docs/run-cache.md` § `expires_at` (update note), `workflows/pipe_segment/README.md`, README (building blocks, Features, Roadmap 7e), CHANGELOG § 2026-12-03.

### 2026-12-03 — Port visits in line with composer 38c57d3cc: datalake `segment_info` in the production target; sizing by data volume mirrored as the daily AIS run's

**Trigger.** The drift check reported port visits out of sync at composer `origin/main` 38c57d3cc, on main too (PR #107 recorded it and left it for a separate PR). Two causes, each verified by reading composer with `git show`:
- **`segment_info`.** Composer PR #3175 (merged 2026-12-01) runs the segmenter in core.ais.v5, and port visits reads `segment_config.outputs.segment_info`, which renders as `gfw-int-ais-datalake.segments_v1.segment_info`; until then `global-fishing-watch.pipe_ais_v3_published.segment_info`. The backfill DAG reads the same table. Data side, free metadata reads on 2026-12-03: the datalake table was created on 2026-12-01 and last modified on 2026-12-03 (its description names pipe-segment v6.1.0); the v3 table was last modified on 2026-12-01. The job history, read later the same day (review fixes below), confirms it: the daily port-visits jobs read the datalake table from 2026-12-02 on.
- **Sizing.** Composer PR #3172 (merged as 38c57d3cc) sizes Dataflow workers by data volume: `DataVolume` LOW / MEDIUM / HIGH (`gfw/common/config/sizing.py`), chosen per stage by the DAG, mapped per task by `TaskConfig.machine_types`. Port visits: step 1 LOW e2-custom-4-9216, MEDIUM e2-custom-4-10496, HIGH e2-highmem-4; step 2 LOW e2-custom-4-5120, MEDIUM e2-custom-4-10752, HIGH e2-highmem-4; disk 50 GB. core.ais.v5 gives MEDIUM, core.ais.v5.backfill HIGH, core.vms.v5.daily LOW. Rendered snapshots: AIS daily step 1 covers one day and step 2 2012-01-01 to the run's day; AIS backfill step 1 covers 2026-01-01 to 08-15 and step 2 again 2012-01-01 on.

**Decisions.**
- **The production-baseline target follows the DAG**: `segment_info_table` is the datalake table, `worker_machine_type` e2-custom-4-10752 (the daily run's step 2). The brief's condition was "if the DAG now reads it"; it does. The 2026-10-23 target already had datalake thinned input and bad segments; `segment_info` was the one v3 table. Side effect: `gfw-int-ais-datalake.segments_v1` keeps 168 hours of time travel (read 2026-12-03), so a baseline run is no longer bound by the v3 dataset's 48 hours.
- **No accepted difference for `segment_info`.** The brief asked to accept production's `segment_info` for the default spec, as step 1's messages table is. Not needed, and a correction of the premise: the port-visits drift spec configures step 2 as `--baseline-production` does (the target's tables), so its `--bq-in-segment-info` is the target's, not the cohort's. Accepting it would hide the next move of the target. The staging rule is kept where it applies: a default run reads the cohort's `segment_info` (pinned by `tests/test_port_visits_ais.py`); the spec's docstring says why step 2 differs from step 1.
- **Sizing: the daily AIS choice (MEDIUM) per step, for every job; no job-length rule.** Production's choice belongs to the DAG, not to the job: the backfill's step 2 spans the same history as the daily's and gets HIGH, so a DIT job's length cannot tell which to mirror. The staging cohort is AIS, and the target is the daily run. Composer's own docstring says HIGH is the types from before the sizing, not measured. pipe-gaps chose by length after a measured failure (2026-12-02); port visits has no such evidence. Accepted difference, documented, not in the spec (which reads the daily snapshot): the backfill's HIGH; a long step-1 job on production data can pass `--worker-machine-type e2-highmem-4`. Open for the owner: step 1 by job length, for symmetry with pipe-gaps.
- **Worker caps unchanged** (production: 100 daily, 250 backfill; DIT 4).
- **The live drift test checks port visits' verdict only.** Its last assertion was the exit code over every report, which equalled port visits' verdict on 2026-11-19, when port visits was the only spec expected in sync. Since then pipe-segment and pipe-gaps are expected in sync, and at 38c57d3cc both drift (pipe-gaps v0.18.0, which removes `--eval-last` and sizes its daily job e2-custom-2-2560; pipe-segment v6.1.0 in the AIS v3 DAG). Those are known and left for their own changes; the runner reports them. Scoped to `drift.exit_code([report], ())`.

**Review fixes (same PR, 2026-12-03).** An independent review found nothing blocking. Applied:
- **Live coverage of every spec declared in sync.** After the scoping above, no test failed when a spec other than port visits drifted. `test_every_in_sync_spec_has_no_drift` is parametrised over `runner.SPECS` with `in_sync=True`. The three that drift today are `xfail(strict=True)`, each with its reason in `KNOWN_DRIFT`: pipe-gaps (v0.18.0, composer PR #3182; daily sizing e2-custom-2-2560, PR #3172) and both pipe-segment specs (v6.1.0, PR #3167). Strict, so a port that brings one back in sync fails the test until its entry is removed. A second test keeps `KNOWN_DRIFT` to specs declared in sync. The specs stay `in_sync=True`.
- **A baseline from before the `segment_info` cutover is refused.** `ProductionTarget` gains `segment_info_since` and `segment_info_before`. `segment_info_cutover_problem` (pure) runs in `_pin_production` right after the job's times are known, before any time-travel check or pin, on the UTC day of the job's creation (or of `--production-inputs-as-of`). The message names the date and the v3 table. A dated second target is not wanted (owner, through the review).
  - **Date: 2026-12-02, not the suggested 2026-12-01.** The PR merged 2026-12-01 19:55 UTC, and the datalake table was created at 17:32 UTC that day. Day granularity with 2026-12-01 would accept every job of that day.
  - **Confirmed from production's job history** by the coordinator: `world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries`, 13.6 MB billed, query jobs labelled `airflow_dag_id=core-ais-v5`, `stage=port_visits--v5-0-1` that reference a `segment_info` table.
    - The daily jobs of 2026-11-29 03:24, 11-30 03:53 and 12-01 03:56 UTC read `global-fishing-watch.pipe_ais_v3_published.segment_info`.
    - An extra run on 2026-12-01 at 22:39 UTC, and the daily jobs of 12-02 03:33 and 12-03 03:27 UTC, read `gfw-int-ais-datalake.segments_v1.segment_info`.
    - So 2026-12-02 is right for every daily job and refuses only the extra run of 12-01 22:39, which errs on the safe side. Kept after that check.
  - The pin-mechanics tests replay production's job of 2026-10-23, so they use the target without a cutover (`_MECHANICS_TARGET`); the cutover has its own tests. `composer_drift.UNCHECKED_TARGET_FIELDS` names the target fields with no counterpart in a snapshot (`name` and the two cutover fields, which record history), and the test that every other field is checked reads it.
- **A memory warning for long step-1 jobs on production data.** `dit.workflow.long_job_memory_hint` (pure, next to `production_sizing_hint`) and `ais.step1_memory_hint`. One warning when a Dataflow run reads a step-1 messages table outside the staging cohort, has a step-1 job longer than `STEP1_SIZED_FOR_DAYS` (1), and step 1 keeps its mirrored machine type. It suggests `BACKFILL_MACHINE_TYPE`, e2-highmem-4. The named anchorages are left out of the data check: they are a production reference table even in a default run.
- **The backfill-snapshot claim checked by a run:** `workflows/port_visits/composer_drift.py --snapshot core_ais_v5_backfill --ref 38c57d3cc` reports the job-name prefix and both steps' machine type, nothing else. The spec's docstring paragraph that the first commit split is whole again.

**Verified.** Ran: the port-visits drift check at composer 38c57d3cc and at `origin/main` ed73c1b2c (fetched 2026-12-03; nothing about port visits changed after 38c57d3cc), exit 0 at both; the full runner at 38c57d3cc (exit 1 for pipe-gaps and pipe-segment only); the backfill-snapshot check above; the full suite after the review fixes, 1,886 passed, 6 skipped, 3 xfailed (the known drift). Read: composer as above; table metadata with `bq show` (free).

**Not verified.** No Dataflow, Cloud Build or BigQuery job. Whether e2-custom-4-10496 suffices for a DIT step-1 job longer than a day on production data.

**Sections moved.** `src/dit/workflow.py` (`long_job_memory_hint`); `workflows/port_visits/ais.py` (`STEP_WORKER_SIZING` and its comment, `STEP1_SIZED_FOR_DAYS`, `BACKFILL_MACHINE_TYPE`, `step1_memory_hint`, `main`, docstring); `workflows/port_visits/cross_version_ais.py` (`ProductionTarget.segment_info_since` / `segment_info_before`, `PRODUCTION_TARGETS` and its comment, `segment_info_cutover_problem`, `_pin_production`); `workflows/port_visits/composer_drift.py` (docstring, `UNCHECKED_TARGET_FIELDS`); tests: `test_worker_ips_and_sizing.py`, `test_max_num_workers.py`, `test_composer_drift_live.py` (`KNOWN_DRIFT`, two tests), `test_port_visits_cross_version_ais.py`, `test_port_visits_composer_drift.py`. Docs: `workflows/port_visits/README.md` (drift status, § "Workers", § "Production baseline"), `docs/production-baseline-2026-10.md` (update note, guard "segment_info cutover"), `docs/framework.md` § 8 (sizing table), `docs/composer-snapshots-2026-10.md` § 8d (update note), README (Source data targets, Roadmap 7b), CHANGELOG § 2026-12-03.

### 2026-12-02 — Incremental port visits (pipe-anchorages PR #184): variants in `port_visits/ais.py`, a second overlay patch, three helpers lifted (PIPELINE-4845)

**Trigger.** pipe-anchorages PR #184 adds `--incremental` to `port-visits`, with a state table and two pre-hooks. The readiness note of the same day (a code reading) found the building blocks in `workflows/pipe_segment/ais.py` (PR #227) but none in the port-visits workflow, and the overlay patch not applying to the PR head. **Owner decisions, fixed beforehand:** the base is the PR's base, pipe-anchorages `main` a9a9d4c (tag v5.1.1), not v5.0.1; lift `check_chain` and `require_empty_outputs` now that there is a second consumer; scope is step 2 only, on a pinned thinned-messages input, plus the overlay generation for the head; build against head 2bc6bde, a later head is a follow-up.

**What was decided, and why.**
- **A variant is (mode, visits, side)**, as the segmenter's (mode, segmenter, side). Visits: `full` (no state flag, the PR's `_linear_dag`: today's rebuild), `full-state` (the same rebuild through the PR's resumable DAG, writing the state: the PR's bootstrap) and `incremental`. Three values, not two: the PR adds two code paths, and `full-state` is how production would bootstrap. `@base` runs on `--base-image`, no default.
- **The head's `full` variant is plain**: its tag is the mode, so tables, job names, labels, argv and cache key are those of before. Reason: the drift spec, the cross-version wrapper (which addresses tables as `<prefix>_<suffix>_<mode>`) and every earlier invocation run unchanged. A test pins the default job's argv literally; the port-visits drift report at composer `origin/main` is byte-identical to main's.
- **An incremental chain bootstraps with `--incremental` on empty tables**: `verify_prior_state_hook` sees no state and no visits and lets it start from an empty state (read at 2bc6bde). The PR's own bootstrap (`full-state`, then incremental days) is covered by comparing `full-state`'s last-day state with the incremental ones, not run as one chain.
- **`3_bftruncate:incremental` is refused; `7_bfdrerun` added.** Found while reading the PR, and the main design change against the readiness note: the PR writes the state of a job's **last day only**, so after one job over the window there is no state of the day before a tail day, and the rerun would be refused by the hook. `check_state_chain` (workflow-local) checks that every incremental job after the first starts the day after an earlier job's last day. `7_bfdrerun` (backfill, daily tail, the tail again) is the rerun test that chains. Number 7: 4 to 6 are taken.
- **State is compared among head variants only**, on `(ssvid, vessel_id, as_of_date)`, through views of the window's last day (`dit.bq.derived_source_into_experiment`). The base has no state. Uniqueness read from the code: one state row per `(ssvid, vessel_id)` group per run, all dated `end_date - 1`, that day deleted first.
- **`--compare` defaults to `reference`**, as in the segmenter (owner decision, 2026-12-03; entry above). A default run compares each mode with `1_bf`, two pairs; `--compare all-pairs` compares all three. *(Superseded: this change first kept `all-pairs` as the default, because the existing tests and docs said "default behaviour unchanged: three pairs", and left the switch open for the owner.)*
- **Step 2's input.** The staging cohort has no partitioned `raw_port_events` (365 date shards only; `bq ls` of `_internal` and `_published`, 2026-12-02), and DIT reads no shards. Smallest correct option: `--thin-once`, step 1 once over the window on the head's images, into one table every variant reads; it keys on the plain step-1 run's cache key (same job). For a partitioned table (`--thinned-message-table`), a run with any non-plain variant pins it by copy first (variants run for hours on one input); plain runs read it as given, as before, because the cross-version wrapper passes its own copy and a second copy would double cost (a production-baseline thinned input is 1.15 TB).
- **The image check reads the commit, not a version.** No release has the PR; a tag's `<commit7>` (build.sh puts it there) must be in `INCREMENTAL_COMMITS` (2bc6bde), or `--assume-incremental-support`. `INCREMENTAL_SINCE` is `None` until a release. Reason for refusing: `allow_unknown=True` in pipe-anchorages' CLI (verified at a9a9d4c), so an older image would silently run a full rebuild.
- **Empty tables are checked for the variants that write state only.** Plain and `full` variants truncate and read none of their rows, and the cross-version wrapper reruns them under fixed suffixes; checking them would refuse those reruns. A deviation from the brief's "every variant's visits and state tables", recorded here. *(Accepted by the owner, 2026-12-03; entry above.)*
- **Only plain variants read the run cache.** The others return a state table the cache cannot hand back, or run another image; their rows are written for cleanup, under keys holding visits, side and base image.
- **Chain checks apply to non-plain variants only.** Applied to plain ones, they broke the drift spec, which parses the default modes over a one-day window where `2_bfd`'s backfill is empty.
- **Lifted vs copied.** Lifted: `check_chain` to `dit.slices`; `nonempty_tables` and `require_empty_tables` to `dit.bq`; `comparison_pairs` and the compare choices to `dit.workflow`. `pipe_segment/ais.py` keeps aliases and identical messages; its tests pass unedited (one unused import kept with `noqa`, because they patch `ais.bigquery.Client`). Copied: the variant type, its parsing, `check_base_side` and the image check. Their axis, tags, labels and messages differ per workflow; a third consumer decides the shape of a `dit.variants`.
- **Overlay, second generation.** `temp_dataset_incremental.patch` covers the reads of the new `pipelines/port_visits/dag.py` (one call site, used for the transitions and the state). `temp_dataset.patch` is frozen (the default image's tag holds its hash, `905dc761`). `build.sh` tries the newest first. `verify_overlay.py` now counts the reads of the **whole package**, AST-based, per generation; the two pipelines DIT does not run (`anchorage-locations`, `named-anchorages`, one read each) are counted and left unpatched in both generations.
- **Orchestration.** `port_visits[incremental]` is a declaration of its own (forbidden, depends on the previous run, `claimed`, source: the PR), next to `port_visits`'s unchanged `unknown`: the two run differently.

**Verified, and how.**
- Read (`git show` of pipe-anchorages, read only): the PR's CLI, `main.py`, `dag.py`, `hooks.py`, state schema and table config, `ResumeVessel`, at 2bc6bde; `allow_unknown=True` at a9a9d4c; gfw-common v0.25.0's bool options (`--incremental` / `--no-incremental`) and `delete_events_hook`. a9a9d4c is the commit of tag v5.1.1.
- Ran: `git apply --check` on `git archive` exports: `temp_dataset.patch` applies to v5.0.1 and a9a9d4c, not to 2bc6bde; the new patch applies to 2bc6bde, not to a9a9d4c; each patched tree passes `verify_overlay.py --static-only` (also in the opt-in test, which found the commits in the local checkout and ran).
- Ran: the full suite, 1,843 to 1,945 tests, all passing except one pre-existing failure (the live drift test, below); the `--dry-run` of the planned test (16 jobs, nothing created); `bq ls` (free) of the staging datasets.
- Ran: the drift runner. At composer 754678652 (before production's changes of 2026-11-30 to 12-02) every spec is as expected and it exits 0; port visits alone exits 0 at a399ec593.

**Not verified.**
- Nothing ran on Dataflow, docker or BigQuery beyond metadata reads; neither image is built. Whether the PR's flags behave as read, whether the staging cohort has same-instant multi-segment records, whether table-check compares the state table's nested `open_visits.events` correctly, and whether the views of the last day read as expected: all untested.
- **Superseded: #108 fixed this drift (merged 2026-12-03, main da49794); after the rebase onto it, port visits is in sync and the live drift test passes.** As recorded on 2026-12-02: at composer `origin/main` 38c57d3cc the AIS v5 DAG's port-visits tasks read `gfw-int-ais-datalake.segments_v1.segment_info` (composer PR #3175, 2026-12-01) and use e2-custom machine types (PR #3172, 2026-12-02), so the drift runner reported port visits as drift on main d9f7bd1 and on this branch, and `test_composer_drift_live.py::test_port_visits_is_in_sync_with_production` failed on both. pipe-segment's v6.1.0 (PR #3167) is a separate drift, a strict xfail since #108.
- `make dit-cloud` is expected to fail for pipe-anchorages ≥ v5.1.0: ditbox is Python 3.12, pipe-anchorages requires 3.13. Inferred from the files; the PR #184 test is documented as a laptop run.

**Review fixes, same PR (2026-12-02).** An independent review found nothing blocking. Applied:
- **The state comparison is reported apart.** `compare_state` returns a verdict per pair (IDENTICAL, DIFFERENT, or ERROR when table-check wrote no summary) and logs `compare state ...`. `main` ends a run with variants with a summary that keeps visits and state apart. Why: `open_visits` is a REPEATED RECORD holding a REPEATED `events` record, which table-check documents no order-free comparison for, and the state's timestamps round-trip through floats. A state ERROR after identical visits is therefore a DIT/table-check matter, not a pipeline finding. A state difference or error still fails the run. Whether table-check handles the shape is left to a synthetic check the coordinator will decide on; no table was created for it.
- **`cross_version_ais.py` refuses `ais.py`'s variants** before anything is pinned: the flags in `ais.VARIANT_FLAGS`, `mode:visits` and `@base` entries in `--modes`, and `7_bfdrerun`. The last adds nothing there, because the bindings rebuild from `--start` in every job. It is refused explicitly, like `6_parallel`, rather than dropped from the choices, so that `AIS_SELECTABLE_MODES is ais.SELECTABLE_MODES` stays true.
- Nits: a hint when the default `3_bftruncate` meets `--visits incremental`; the tag assumption in `image_knows_incremental`'s docstring; `comparison_pairs`' edge cases recorded against pipe-segment's old copy; the `dit.bq` block moved above the time-travel banner.

**Sections moved.**
- `src/dit/slices.py` (`check_chain`, docstring), `src/dit/bq.py` (§ "Output tables that must start empty"), `src/dit/workflow.py` (§ (b3)); `workflows/pipe_segment/ais.py` (aliases).
- `workflows/port_visits/ais.py`: docstring § "Variants"; `MODE_BFDRERUN`, `VISITS_*`, `SIDE_*`, `Variant`, `ALL_VARIANTS`, `parse_variants`, `check_variants`, `check_state_chain`, `check_plan`, `_state_table`, `_state_flags`, `_thinned_input`, `validate_steps(thin_once=)`, `variant_images`, `_images_executed`, `check_base_side`, `INCREMENTAL_COMMITS`, `INCREMENTAL_SINCE`, `image_knows_incremental`, `check_incremental_support`, `require_empty_outputs`, `STATE_COMPARE_KEYS`, `compare_state`, `pins_thinned_input`, `resolve_thinned_input`, `execute_thin_once`, `execute_bfdrerun`, `execute_variant`; `variant` threaded through `_run_slice`, the argv and option builders, `canonical_params_dict`, `_run_with_cache`; `compare_all(compare=)`; new flags; `describe_plan`, `_dry_run`, `main`.
- `workflows/port_visits/orchestration.py` (`INCREMENTAL_STEP`, `PR_184_CLAIM`).
- `docker/overlays/pipe-anchorages-temp-dataset/` (new patch, `build.sh`, `verify_overlay.py` rewritten, README).
- Tests: new `tests/test_port_visits_incremental.py`, `tests/test_port_visits_overlay.py`; additions to `tests/test_slices.py`, `tests/test_bq.py`, `tests/test_workflow.py`; `tests/test_orchestration.py` (two tests account for the new declaration).
- Docs: `workflows/port_visits/README.md` (§ "Incremental port visits", modes, run cache, known limits), `workflows/README.md` (tables, extraction note), `docs/pipeline-contract.md` (PR #184 note, row 4 cell), `docs/plan.md` § `dit.slices`, `docs/framework.md` § Slices, README Features, CHANGELOG § 2026-12-02.

### 2026-11-27 — pipe-gaps workflows ported to v0.17.1; one shared job module

**Owner decisions (2026-11-27).** Port both pipe-gaps workflows to v0.17.1, the version the AIS v5 DAG is configured for (composer origin/main b5c3496e1, task `gaps.detect_raw_gaps`). (1) Drop v0.10.0 entirely, no version switch, as port visits dropped the v4 CLI on 2026-11-19. No flag was removed, so nothing needed a hidden rejecting flag. (2) Keep `--min-gap-length` 1 on the staging cohort; production's 4 is an accepted difference (more gaps and boundary cases on 142 vessels). (3) Segment stabilization off (`--good-seg-stabilization-days 0`; production passes 1); accepted difference, the staging cohort does not change. Also: pass `--eval-last` explicitly, since production's DAG made it a required field.

**First live run and further owner decisions (2026-12-02).**
- **Owner confirmed the accepted differences.** All of them: `--start-date` read-back, `--window-period-d 2`, `--no-rich-logging`. The owner also decided the versioned table is not compared: it is an intermediate output, and only what downstream reads matters.
- **First run on the default sizing failed.** Mode equivalence on the staging cohort, 2020, Cloud Build `06b2c285`, run `16330c079b3e`, workers e2-custom-2-3072 (3 GB).
  - The full-year `1_bf` and `3_bftruncate` jobs failed at `ProcessBoundaries` (the group by ssvid, then `WriteGaps`): "Timed out waiting for an update from the worker" on all four workers, after watchdog resets of the VMs.
  - Read as memory exhaustion; no out-of-memory line was logged. The `2_bfd` backfill, 2020-01-01 to 12-28, passed on the same workers after about 48 minutes.
  - This is the risk the 2026-10-23 sizing entry left open: the default mirrors production's daily job, not its backfill.
- **Rerun with production's backfill sizing passed.** Cloud Build `92ef74c8`, run `f0c151b52558`, workers e2-highmem-2 with 50 GB.
  - All 11 jobs passed. The full-year jobs took about 13 minutes; the build took 44.
  - All three comparisons were IDENTICAL, with 40,125 gaps matched in each pair.
  - No `beam_temp_dataset_*` was created in `world-fishing-827`, so Dataflow honours the temp-dataset hook.
  - The open-gap hand-over between the daily jobs agrees with the single backfill.
  - Same window and parameters as the SQL reference-gaps handover of 2026-11-27, which also counted 40,125 gaps. That is a count, not a row comparison.
- **Worker sizing by job length (owner decision, 2026-12-02).**
  - Jobs of 8 days or more now default to the backfill sizing, e2-highmem-2 / 50 GB (`raw_gaps.default_sizing_for`, `BACKFILL_SIZING_MIN_DAYS`). Shorter jobs keep the daily one.
  - Explicit flags win, field by field, for every job.
  - A stopgap until the pipeline repositories define configurations per workload.
  - The base config now carries the explicit flags only (`args.cli_worker_sizing`), and `make_config` resolves each job's default.
- **Failed modes are now recorded.** The first run's two failed modes had written no `dit_runs` row, so `make dit-cancel` could not find their versioned tables, which have no expiry. They were dropped by hand. Both workflows now pass `record_failures=raw_gaps.RECORDED_FAILURES` (`(Exception,)`) to `run_with_cache`. `cancel_run` deletes with `not_found_ok`, so a mode that failed before creating its tables costs nothing.
- **Since then, the DAG moved on.** composer `origin/main` 38c57d3cc configures the AIS v5 DAG for pipe-gaps v0.18.0 (f1b744aeb, 2026-12-02). v0.18.0 removes `--eval-last` and needs Python 3.13 and Beam 2.78; DIT's venv and ditbox are 3.12. Following it is a separate step.

**Method.** pipe-gaps read with `git show v0.17.1:<path>` in the local checkout (which holds someone's uncommitted work and was not modified). gfw-common 0.24.2 and Beam 2.76.0 read in an installed copy. Then built offline in a throwaway venv in the worktree (pipe-gaps from `git+file://...@v0.17.1`, Beam 2.76.0, gfw-common 0.24.2): the config, the CLI parse, the DAG, and the Beam graph on DirectRunner without running it. Composer read with `git show`, as data. The worker image tag checked with a read-only `gcloud artifacts docker tags list` (v0.17.1 exists, `sha256:f29c4d01f870...`). BigQuery: the outage copies' dry runs only. Nothing ran on Dataflow.

**Decisions.**
- **One job module, `workflows/pipe_gaps/raw_gaps.py`.** The two workflows' copies of `_make_config`, `_cfg_to_cli_flags`, `_build_pipeline_for` and `_run_pipeline` (`docs/workflow-reconciliation-2026-06.md` § 3-d) were compared first, by AST with docstrings stripped: identical except a log line and an error message. The port would have edited both, so they moved into one sibling module (pipe-gaps-specific, so not `dit.*`). The workflows import its functions under their old private names, so the stage executors and the tests that patch them are unchanged in shape. Constants that describe the job (default worker image, sizing, step id, project) live there; `mode_equivalence.py` re-exports the ones its callers used.
- **Cache key covers the module.** `raw_gaps.workflow_sha1` hashes the workflow file and `raw_gaps.py`, so an edit of the shared job invalidates both workflows' rows as an edit of the workflow did. Deviation from `dit.cache.sha1_of_workflow_file`'s one-file contract, kept workflow-side.
- **Namespace = `RawGapsConfig` fields by name.** `start_date` / `end_date` as dates (half-open, as `--date-range` was; a test pins every mode's and stage's windows), `bq_in_*` / `bq_out_gaps`, `labels` as a dict. Labels must not also sit in `unknown_parsed_args`: gfw-common's `PipelineFactory` passes `labels=config.labels` and spreads `unknown_parsed_args` into the same call. `make_config` refuses empty labels (v0.17.1 requires them).
- **The config is built without `version=`.** v0.10.0's call passed `version=pipe_gaps_version`; `RawGapsConfig` has no such field, and `from_namespace` would raise.
- **Output: compare the view, record both.** `--bq-out-gaps` is the latest-state view, rows in `<view>_versioned`. `COMPARE_VIEW_SUFFIX` is gone; both workflows compare the views with no suffix. `run_with_cache` gets `extra_output_tables=(versioned,)`, so the row's `output_tables` is `[view, table]`: a hit returns the view, `cancel_run` drops both (`delete_table` works on views; `verify_tables_exist` reads `INFORMATION_SCHEMA.TABLES`, which lists views). `dit.bq.query_for_restricted_ssvids` now reads the name it is given.
- **The view's filter, recorded.** The view drops closed gaps of `duration_h <= min_gap_length`. That filter is pipe-gaps' fix of the MAP-1676 class (fdc7336, first in v0.10.1), so `outage_recovery.py` now checks what consumers read: a regression of the filter shows; sub-threshold leftovers in the versioned table alone do not. Docstring and failure message say so.
- **Open-gap hand-over: read, then pinned by a test.** Without `bq_in_open_gaps` the side input reads `bq_out_gaps_versioned` (factory `side_inputs`), the open rows without a closed row, from `open_gaps_start_date`, whenever `start_date > open_gaps_start_date`. v0.10.0 was wired the same way (`bq_input_open_gaps or bq_output_gaps`), but the query is not the same: `gaps.sql.j2`, the query behind the side input and the view, was rewritten between v0.10.0 and v0.17.1: the start-date filter now comes before the dedup to each gap's last version; a gap counts as open only if it has no closed row (v0.10.0: if its last version was open); and with `min_gap_length` set (the view, not the side input) closed gaps of `duration_h <= min_gap_length` are dropped. So the daily modes and the outage stages keep handing open gaps on through the one versioned table each chain writes. `open_gaps_start_date` is the AIS v5 DAG's 2012-01-01. A real-pipe-gaps test pins the side input's query; the hand-over on real data is verified only by the first live run (review of PR #106).
- **Temp dataset through `read_from_bigquery_kwargs`.** v0.17.1's factory still has gfw-common's `read_from_bigquery_factory` (so the old override would still have reached both reads); the hook now overrides `read_from_bigquery_kwargs` instead, which pipe-gaps uses to label the reads' BigQuery jobs. It keeps the factory's entries, never replaces a `temp_dataset` the factory sets, and refuses (`TypeError`) a factory without the property, so a v0.10.0 factory fails loudly instead of letting Beam create `beam_temp_dataset_*`. Offline at v0.17.1, both BigQuery sources of the built graph (`ReadMessages`, `ReadOpenGaps`) carry the dataset and DIT's labels. Beam 2.76.0's EXPORT source skips creating a dataset when one is given (read).
- **Docker argv in production's shape.** `raw-gaps`, hyphenated flags, gfw-common's boolean pairs (`--filter-good-seg`, `--eval-last`; v0.10.0's `--filter-good-seg true` would leave `true` as a stray argument), `--labels=k=v` repeated. A real-pipe-gaps test parses the argv with pipe-gaps' own CLI and compares the config with the in-process one.
- **Step id `detect` kept** for job names, labels, the drift spec and the orchestration declaration (its `command` is now `raw-gaps`), as port visits kept its step ids across its CLI change.
- **Drift spec in sync.** Tokens are one daily job of the daily modes for the snapshot run's day, `[end - --backfill-days, end)`. Accepted, each with its reason: the staging inputs; `--min-gap-length` and `--good-seg-stabilization-days` (owner); `--start-date` (DIT's daily job reads back 4 days, production's covers 2); `--window-period-d` (DIT-only; production's daily job gets the same 2 days by default); `--no-rich-logging` (extends the owner's port-visits acceptance of 2026-11-19 to pipe-gaps); `--wait_for_job`; the Dataflow options. `--window-period-d`, `--start-date` and the `--no-rich-logging` extension are DIT's choices, not owner decisions: flagged in the PR for confirmation.
- **Beam pin** 2.71.0 → 2.76.0, in the same change as the image (working agreement). The `install-all` note is rewritten: pipe-segment's package requirement is `~=2.71`, which 2.76.0 satisfies (read, not run).
- **`--dry-run` on `mode_equivalence.py`** (it had none), from a pure planner `mode_windows` the executors now share; the outage `--dry-run` also builds its four jobs offline (`raw_gaps.CHECK_RUNNER`). Both return before `resolve_run_context`.

**Review fixes (same PR).** The open-gap hand-over is wired as at v0.10.0, but `gaps.sql.j2`, the query behind the side input and the view, was rewritten (filter before dedup; open only without a closed row; the `min_gap_length` filter, set by the view only): the docs say so, and that the hand-over on real data waits for the first live run. A test pins that every label survives pipe-gaps' parser with one `--labels=k=v` per pair (gfw-common's `NestedKeyValueAction` updates the namespace's dict), plus an argv-shape test that always runs. Statements read from composer say what the AIS v5 DAG is configured for, not what production runs. `query_for_restricted_ssvids`'s docstring and the CHANGELOG state that it reads the name it is given, with no suffix.

**Not verified.** No Dataflow job, Cloud Build or docker run. In particular: that Dataflow honours the temp dataset (no `beam_temp_dataset_*` created), the open-gap hand-over on real data, the view's creation by the post-hook, and the docker runner path (the `dev` compose service at v0.17.1 was read, not built).

**Sections moved.** New `workflows/pipe_gaps/raw_gaps.py`, `tests/test_pipe_gaps_raw_gaps.py`. `workflows/pipe_gaps/mode_equivalence.py` (docstring, constants, `mode_windows`, `_execute_mode`, `_base_cfg`, `_dry_run`, `--dry-run`, comparison, cache wrapper), `outage_recovery.py` (docstring, imports, `_base_cfg`, `_check_jobs`, comparison, cache wrapper, failure message), `composer_drift.py` (rewritten), `orchestration.py` (command). `src/dit/runners/dataflow.py` (`_wrap_factory_with_temp_dataset`, docstrings), `src/dit/bq.py` (`query_for_restricted_ssvids`, `drop_tables` docstring), `src/dit/compare.py` (docstring). `Makefile`, `cloudbuild-dit.yaml` (comments). Tests: `test_max_num_workers.py`, `test_worker_ips_and_sizing.py` (runner-level gaps tests now exercise `raw_gaps` once), `test_composer_drift.py`, `test_orchestration.py`, `test_pipe_gaps_mode_equivalence.py`, `test_pipe_gaps_outage_recovery.py`. Suite 1,843 → 1,854 plus 6 tests that skip unless pipe-gaps 0.17.1 is installed (all 1,860 pass in a venv with it). Docs: `workflows/pipe_gaps/README.md`, `workflows/pipe_gaps/CLAUDE.md` (contract wording, oracle, pinning, new section on `raw_gaps.py`), `workflows/README.md` (version table, workflow table, drift table, extraction note), `docs/pipeline-contract.md` (pipe-gaps column at v0.17.1, § 5 example, v0.17.1 note), `docs/plan.md` § `dit.runners.dataflow`, `docs/framework.md` § 3, `docs/composer-snapshots-2026-10.md` § 8d (update note), README (workflows table, Roadmap 7b), the reprocess-contract working agreement above, CHANGELOG § 2026-11-27.

### 2026-11-25 — Documentation rewrite: framework docs and per-pipeline docs split (PRs #102 to #105)

**Owner decision.** Framework documentation and per-pipeline documentation are split. Framework concepts (pinning, run cache, run context, images, Dataflow knobs, the cloud runtime, the drift check, per-side adjustments, orchestration declarations) live in `docs/`. Everything specific to one pipeline (versions DIT drives against production's, modes, commands, sources, run history, known limits) lives in `workflows/<pkg>/README.md`, next to the code it describes. The README is an index. Why: the README had become the home of both, so per-workflow notes and run records grew without a place, and a new developer could not find the framework in it (Roadmap item 8, recorded 2026-07-31).

**What moved where.**
- **New framework pages:** `docs/framework.md` (the guide), `docs/composer-drift.md` (the drift check in full), `docs/usage.md` (install modes, running a workflow, scenarios, snapshot safety, cleanup; formerly README § Usage and § Usage scenarios).
- **New per-pipeline pages:** `workflows/pipe_segment/README.md` (#103; `RUN_INSTRUCTIONS.md` rewritten beside it), `workflows/port_visits/README.md` and a rewritten `workflows/encounters/README.md` (#102), `workflows/pipe_gaps/README.md` and `workflows/pipe_events/README.md` (#104).
- **`workflows/README.md`** rewritten as the index; its version table is the source of truth for DIT's default version against production's. `docs/pipeline-contract.md` records per column the version it was read at and defers to that table.
- **README** restructured: a one-page explanation of the framework, a documentation map, Features as one line per capability with its date, Source data targets and the Roadmap kept (item numbers unchanged).
- **`docs/workflow-notes.md` is gone.** It held, briefly, the per-workflow notes moved out of the README. Each fact went to its pipeline page where that page did not already have it; facts that belong to no pipeline (which workflows `make dit-cancel` covers) went to `docs/framework.md` § 8. Links to it now point at the pipeline pages.
- **Canonical homes named:** the satellite-offsets decision and figures in `workflows/pipe_segment/README.md`; `6_parallel` and the parallel-slices test in `workflows/port_visits/README.md`.
- **Working agreements:** the "Read these in order" list gains `docs/framework.md` and `docs/composer-drift.md`; the install section points at `docs/usage.md`; the pipe-gaps reprocess-contract bullet states the exact delete rule.

**Corrections made on the way** (each checked against code or a `git show` of the pipeline): pipe-gaps' delete quoted exactly (closed gaps by `DATE(end_timestamp) >= start_date`, open gaps by `DATE(start_timestamp) >= start_date`, at v0.10.0 and v0.17.1); pipe-gaps `--ssvids` is an INCLUDE list; pull-request validation is planned, not built; snapshots are orphan commits under `refs/dit-snapshots/`, not `git stash create`; README 7a no longer says the v5.0.1 overlay image has not run (the 2026-11-19 staging smoke, build `5f87695c`); the ditbox Dockerfile no longer says `cloudbuild-dit.yaml` mounts the docker socket (Cloud Build provides it); the drift runner is invoked as `dit run workflows/composer_drift.py` everywhere; Features dates spot-checked against CHANGELOG and this changelog.

**Not verified.** Nothing was run for the rewrite: no Dataflow job, Cloud Build, docker call or BigQuery query. Behaviour claims were read from code and from pipeline tags with `git show`. The composer citations of 2026-11-25 (85700ebc3) come from a drift check run locally, which reads the composer checkout with `git show` only. The wording of the 2026-11-20 drift-check output in `docs/composer-drift.md` is reconstructed from the entry "2026-11-20 — Mode equivalence for the segmenter" below, not copied from a log. The Mermaid diagrams were rendered locally, not on GitHub. Cost figures are marked as estimates where nothing was measured.

### 2026-11-25 — Review fixes on PR #99 (parallel slices)

**A failed parallel run is recorded.** `run_with_cache` wrote the `dit_runs` row only after `execute_fn` returned, so a `6_parallel` run with a failed slice left a partly filled table that `make dit-cancel` could not find; the module docstring claimed the row was written. `run_with_cache` gains `record_failures`: for those exception types the row is written with `status='failed'` (an existing value of `dit.cache`; no schema change) before re-raising. `read_cache` takes succeeded rows only, so a failed row is never a hit; `read_rows_for_run` (cleanup) does not filter on status. Port visits passes `(ParallelSlicesFailed,)` for `6_parallel` only. Additive library change: default `()` keeps every other caller as it was.

**A bound on workers across concurrent slices.** `check_total_workers` refuses at parse time when slices in flight x `--max-num-workers` exceeds `PARALLEL_MAX_TOTAL_WORKERS` (100, owner-proposed, adjustable), unless `--allow-many-workers`. Reason in the message: `world-fishing-827` shares its regional Dataflow quota with production. The bound is logged with the plan and in the dry run (`describe_parallel_workers`). Other modes run with `--parallel` add one job each and are not counted; noted in the docstring. The proposed runs of Roadmap 7f stay under it (5 x 4 and 12 x 4).

**Nits.** A forbidden step whose slices failed gets `warning=True` in `dit.orchestration.judge`, so `judge_parallel` logs it at warning level, and the message says quota or permissions may be the cause. `--slices` help names the DML-queue risk of slices sharing a month partition. `validate_parallel` takes `window: Optional[(start, end)]` instead of a `date.min` placeholder.

**Sections moved.** `src/dit/workflow.py` (`run_with_cache`, new `_cached_run`); `src/dit/orchestration.py` (`judge`, docstring table); `workflows/port_visits/ais.py` (docstring, `PARALLEL_MAX_TOTAL_WORKERS`, `slices_in_flight`, `describe_parallel_workers`, `check_total_workers`, `validate_parallel`, `_run_with_cache`, `parse_args`, `describe_plan`, `main`); tests (`tests/test_port_visits_parallel.py`, `tests/test_orchestration.py`); README Features ("Parallel slices"); `docs/plan.md` § "Orchestration capabilities"; CHANGELOG § 2026-11-25.

### 2026-11-25 — Review fixes on PR #97 (per-side adjustments)

**The version check refuses, before pinning.** `_warn_on_version_mismatch` warned in `_run_binding`, after the copy, when a binding's image was tagged another version than its ref states. Scenario from the review: `--binding before=v5.0.3 --binding after=v5.1.0` without `--binding-image` ran v5.1.0 code with v5.0.3's flags and reported v5.1.0 full history against v5.1.0 incremental as v5.0.3 against v5.1.0. Now `_check_image_versions` in `_preflight` refuses when both versions are known and differ.

**Decision: how an unreleased head is told apart (warning, not refusal).** The ref is not written as a version tag (`adjustments.ref_version` reads none from its name), and the image is tagged the next patch, minor or major release after the version the ref's code states (`_next_releases`). An unreleased head still states the release before it, and its image may carry the version it will be released as. The rule reads names and versions only; a branch genuinely at the older release gets the warning too. Recorded in the module docstring and `RUN_INSTRUCTIONS.md` § 4.

**Per-binding image policy after the merge of #96.** `check_images` (from #96) now reads the binding's own image (`_binding_image`: `--binding-image`, else `--image-tag`), so a binding with its own image is exempt and the refusal names `--binding-image`. Because `check_images` replaces the auto-build, the harness never substitutes an image: the preflight's `--sdk_container_image` and the image `_run_binding` runs are the same (commented in `_sides` and `_run_binding`).

**Nits.** `_base_interface` sets `bare` to `BARE_FLAGS` (`--incremental`, `--wait_for_job`, `--no_use_public_ips`, every valueless flag the argvs carry; a test pins that); `flag_problems` says the check is best effort (any quoted flag literal in the module counts as declared). `multi` stays empty: no step passes a multi-valued flag.

**Sections moved.** `workflows/pipe_segment/identity_match_key.py` (module docstring § "Bindings that differ in their interface"; `_next_releases`, `_version_problem`, `_check_image_versions`, `_binding_image`, `BARE_FLAGS`; `_preflight`, `_check_flags`, `_sides`, `_run_binding`, `check_images`); `workflows/pipe_segment/adjustments.py` (`flag_problems`); tests (`tests/test_pipe_segment_adjustments.py`, `tests/test_pipe_segment_identity_match_key.py`); `RUN_INSTRUCTIONS.md` §§ 4, 8, troubleshooting; overlay README; README Features and Roadmap 7e; CHANGELOG § 2026-11-25.

### 2026-11-25 — Review fixes on PR #96 (segmenter mode equivalence); overlay images and runs recorded

**Images and runs.** Both pipe-segment overlay images were built and pushed on 2026-11-24 by the operator (digests in the overlay README), and `ais.py` ran in Cloud Build: default run `2e57a93b`, PR #227 with the v5.0.3 base `4bb84ec0`, DirectRunner check `967b1030`, ten days of production input `56af531e` with the compare-only rerun `de4e5831`, all IDENTICAL once table-check v0.3.1 fixed the duplicated-key pairing. The docs that said "not built" or "not run" now record this.

**`identity_match_key.py` refuses instead of warning.** An unreviewed binding on the default image got a kaniko build of plain source (no overlay) and a warning; on Dataflow as the test service account its job was expected to fail. It now passes a `check_images` hook to `resolve_run_context`, which replaces the auto-build, and `_preflight_images` applies the same check to every binding before the copy, so a run that cannot start makes no BigQuery call. Consistent with `ais.py` and port visits. Trade-off: with one `--image-tag` for every binding, an A/B against an unmerged branch on Dataflow is refused until per-binding images exist (PR #97 adds `--binding-image`); DirectRunner with `--build-from-source` still works.

**`ais.py`.** The compose project name holds the experiment id. Strictly, two runs never shared a compose project: `dit.runners.docker` appends a random suffix per call. The name now tells runs apart in `docker ps` and network names. `--parallel`'s help says how a failure ends.

**Sections moved.** `workflows/pipe_segment/identity_match_key.py` (`check_images`, `_runs_default_image`, `_preflight_images`; `_run_binding`; comments and `--image-tag` help); `workflows/pipe_segment/ais.py` (`_compose_project_name`, `--parallel` help); tests; overlay README (status, image table, identity_match_key rules); `RUN_INSTRUCTIONS.md` (status table, §§ 4, 7, 8, M3, M5, M6, troubleshooting); README Features and Roadmap 7e; `docs/pipeline-contract.md` (row 5, pipe-segment note); `docs/conventions.md`; CHANGELOG § 2026-11-25.

### 2026-11-24 — Parallel slices (`dit.slices`, port visits' `6_parallel`); per-step orchestration declarations (`dit.orchestration`)

**Trigger.** The owner: some steps can load several slices at once, others carry state from one run to the next. In the owner's view the segmenter, incremental fishing events and probably gaps must run sequentially; `research_messages`, raw encounters and `raw_port_events` can run slices in parallel. DIT should test this and move towards declaring the allowed orchestration per step, so it is written down what an Airflow backfill or daily DAG may do (`depends_on_past`, `max_active_runs`, `LatestOnlyOperator`). First test: N slices loaded in parallel equal one backfill over the same window, on `raw_port_events`.

**What changed.**
- **`dit.slices`** (pure): days, calendar weeks, calendar months, N-day chunks, an explicit list; one spec string selects one; `check_partition`. The segmenter's daily jobs (`4_daily`, daily tails) now come from `by_day`; port visits' daily tails from a new pure `mode_slices`. Both plans unchanged: the existing tests pass unedited.
- **`dit.orchestration`**: frozen `StepOrchestration` / `PipelineOrchestration`, `judge`, `outcome_of`, `airflow_guidance`. One declaration file per onboarded pipeline, seeded `claimed` from the owner's statements; every other step `unknown` / `untested`.
- **`workflows/port_visits/ais.py`**: mode `6_parallel`, `--slices`, `--max-concurrent-slices`, `--dry-run`.

**Decisions.**
- **The mode is `6_parallel`, not `5_parallel`.** `5_outage_recovery` / `5_outage_oracle` (pipe-gaps) and `4_mutate_recover` / `4_daily` already use 4 and 5; 6 is free in every workflow.
- **Step 1 only.** Step 2 reads its input from the start date on and writes its whole table with WRITE_TRUNCATE (pipe-anchorages v5.0.1, `pipelines/port_visits/main.py`, read, not run). Slices would replace each other's output, so the mode is refused for it with that reason.
- **Why step 1 is expected to pass** (read at v5.0.1, not run): `messages.sql.j2` reads `[start, end)` with no lookback; `smart_thin_records.py` processes each segment-day on its own ("start_date and end_date are only checked to be dates"); the pre-hook deletes only `[start, end)` and the sink appends. What a run may still show: concurrent DML on one monthly partition, and the create-table pre-hook racing. Nothing pre-creates the table to dodge that race.
- **Compared with `1_bf` only**, and `1_bf` must be selected. The sequential modes stay pairwise among themselves.
- **At least two slices, covering the window exactly once.** One slice is the same job as `1_bf`; a gap or overlap makes the comparison meaningless.
- **`--slices` and `--max-concurrent-slices` without `6_parallel` are errors**, like `--base-image` without `@base`.
- **Default `--slices month`**; no cap on concurrent slices by default. A cap makes later slices wait, which weakens the test; the help says so.
- **A failed slice is an outcome, not a crash.** All slices are awaited; the failures are listed; the outcome `failed` is judged against the declaration (for an allowed step: exit 1). The comparison is skipped, since the table holds part of the window.
- **The mode never reads the run cache.** Concurrency outcomes need not repeat, and a hit would report an older run's result as this run's. The row is still written (cleanup). The slices are in its cache key.
- **The judgement lives in the library** (`judge`), so the next workflow reuses it. Forbidden steps are run, not refused, as negative tests: a difference or failed jobs is "as declared"; no difference warns that the declaration may be too strict (exit 0). Unknown: the workflow's normal rule.
- **No `verified` without a human.** Nothing writes a declaration; a passed run's message says how to record it.
- **`research_messages` has no file.** DIT has no pipe-research workflow; the claim is recorded in `docs/plan.md`.
- **The cross-version wrapper refuses `6_parallel`.** Diffing it across bindings is not defined.
- **`--dry-run` on port visits** returns before `resolve_run_context`: no commit read, no snapshot, no image check, no digest lookup.

**Checked, and not.**
- The dry run of `--steps thin_port_messages --modes 1_bf,6_parallel --slices month` lists 13 jobs (1 + 12) with distinct job names. It created nothing.
- Concurrent submission is tested with a barrier that only opens when all 12 slices are inside `docker run` at once.
- The drift check exits 0 (port visits in sync; the argv of a slice is the argv of a step-1 job).
- Nothing ran on Dataflow. Proposed runs in README Roadmap 7f.

**Sections moved.** New `src/dit/slices.py`, `src/dit/orchestration.py`, `workflows/{port_visits,encounters,pipe_events,pipe_gaps,pipe_segment}/orchestration.py`; `tests/test_slices.py`, `tests/test_orchestration.py`, `tests/test_port_visits_parallel.py`. `workflows/port_visits/ais.py` (docstring; `MODE_PARALLEL`, `DEFAULT_MODES`, `SEQUENTIAL_MODES`, `DEFAULT_SLICES`, `PARALLEL_STEP2_REFUSED`; `validate_parallel`, `mode_slices`, `_run_in_order`, `execute_parallel`, `ParallelSlicesFailed`, `judge_parallel`, `describe_plan`, `_dry_run`; cache key and `_run_with_cache`; `main`). `workflows/pipe_segment/ais.py` (`_days`, `plan_slices`). `workflows/port_visits/cross_version_ais.py` (refusal). Docs: `docs/plan.md` (§ `dit.slices`, § `dit.orchestration`, new § "Orchestration capabilities"); `workflows/README.md` (table row, new section, extraction note); README Features and Roadmap 7f; CHANGELOG § 2026-11-24. Suite 1,537 → 1,615.

### 2026-11-24 — Owner decisions on per-side adjustments: removal rule, two stages for where rules live, default of a v5.0.3 against v5.1.0 run

Decided on PR #97, the same day as the entry below.
- **Removal rule:** a declared adjustment and its frozen spec are kept only while their version is production's current or previous one.
- **Where the rules live, two stages.** Now: in DIT, one file per pipeline, keyed by version range, always edited at its newest state. Later ([PIPELINE-4819](https://globalfishingwatch.atlassian.net/browse/PIPELINE-4819)): each pipeline repo carries its own DIT interface for its own version, read at each binding's ref; DIT's table becomes the fallback for older refs. The owner's aim is that a pipeline repo maintains one interface at a time. Set aside: a separate rules repository, git notes.
- **Frozen specs** appear only with the drift runner's `--frozen` and in the opt-in live test. Confirmed.
- **`--in_segments_table` and `--in_fragments_table`** stay accepted differences in the pipe-segment drift spec; `--incremental` is compared. Confirmed.
- **Default of a v5.0.3 against v5.1.0 run** in `identity_match_key.py`: the base runs full history (its only segmenter), the head incremental, as production's DAG does since composer PR #3145. That is the comparison the owner wants: the PR against the release production ran before it. Holding the segmenter fixed stays possible with `--binding-adjust`; the code-only comparison is `ais.py`'s full-history base-against-head pair. No extra warning: the run log already prints the flag difference.

**Sections moved.** `docs/plan.md` § "Per-side adjustments" (removal rule, "Where the rules live: two stages").

### 2026-11-24 — Per-side adjustments in cross-version runs (`dit.adjust`); `identity_match_key.py` mirrors production's `--incremental`; frozen drift spec for pipe-segment v5.0.3

**Trigger.** The entry below agreed per-side adjustments with the owner and left them for their own PR. This is that PR. Owner decisions fixed beforehand: by default both sides get the same parameters; adjusting either side must be easy; tables are in scope from the start; an older layer is checked against the composer commit where production last ran it; every emitted flag is checked against the ref's own CLI source before a run.

**What was decided, and why.**
- **One base, layers on top** (`src/dit/adjust.py`): the workflow's base `Interface` (steps' tokens, inputs, outputs with keys), then declared adjustments chosen per binding, then the run's ad hoc `--binding-adjust`. An adjustment is a pure `Interface -> Interface`; a later layer wins. Design in `docs/plan.md` § "Per-side adjustments".
- **No adjustment means byte-identical tokens.** Edits splice only the tokens of the flag they name and keep its spelling. So the existing argv tests of `identity_match_key.py` pass unedited: their binding is `before=v5.0.3`, which the declared adjustment takes back to the old argv. Edited there: one test renamed and inverted (no `--incremental` below v5.1.0) and two preflight reads patched out of the `main()` harness.
- **A stale rule is an error.** Remove, rename or set of an absent flag, add of a present one, a table edit naming an unknown input or output: all raise. A no-op rule would hide that the base moved under it.
- **The base mirrors production, so it passes `--incremental`.** Since composer PR #3145 (2026-11-20) the AIS v3 DAG's `segment` passes it. The base also names the binding's own tables as `--in_segments_table` / `--in_fragments_table`. `CROSS_VERSION_SEGMENT_ACCEPTED_DIFFERENCES` is gone: `--incremental` is now compared. The two table flags are accepted differences (DIT names its own tables; the DAG leaves pipe-segment's defaults, which are its own outputs too).
- **The rule is written as a removal** ("below v5.1.0: no `--incremental` and its two tables"), where the plan worded it as an addition ("5.1.0 and later: add"). Same rule. Written from the base's side because the base is production, and the rule is what gets deleted when v5.0.3 is no longer needed.
- **The rule asks the ref's source first, its version second.** An unreleased head carries the previous release's version number; a head with the flag and `version = "5.0.3"` must keep it.
- **Preflight against the ref's CLI source**, before pinning. pipe-segment parses with `parse_known_args` and hands unknown flags to Beam, which ignores them: a wrong flag would run silently with no effect. Beam options are exempt on the two Beam steps only (`adjustments.BEAM_OPTIONS`: `drift.DATAFLOW_OWNED_FLAGS` plus project, runner, region, setup file, machine type, disk size, private IPs, network). The four SQL steps get no exemption.
- **Ad hoc edits are flag edits only.** Table edits are declared in code.
- **Placeholders** `{out.<name>}` and `{in.<role>}`: the operator cannot know a binding's table names.
- **Frozen spec at `composer_ref`.** `WorkflowSpec.composer_ref` reads a spec at its own commit whatever ref the run asks for. The pipe-segment v5.0.3 layer is frozen at `cb0c9a3b7930`, the first parent of PR #3145's merge `24afaa8b1`. Not in the runner's default output, which answers "what does DIT differ in from production today"; added with `--frozen` and checked in the opt-in `tests/test_composer_drift_live.py`.
- **`--binding-image NAME=IMAGE`** (submitter and worker image for one binding; wins over `--image-tag`), modelled on `cross_version_ais.py`. A warning when the image's tag names another version than the ref states.
- **`--allow-same-gpsdio-pin`**: v5.0.3 and v5.1.0 both pin gpsdio-segment v3.0.0, which `_verify_distinct_gpsdio_pins` refused. Default unchanged.
- **The run log** prints, per binding, the edits with their reasons; per pair, each step's flag difference (`composer.diff_flags` via `adjust.diff_steps`); and, when the sides read different inputs, that lineage is the operator's claim, naming the tables.
- **pipe-segment's pin spec moved to the library** (`adjust.Input`). The other three cross-version workflows keep their own `_PinSpec` until they are ported.
- **`ais.py` shares the static read.** Its `--build-from-source` check of `--incremental` now uses `adjust.declared_flags` instead of a substring test for `"--incremental"`. The one difference: a single-quoted declaration now counts too. Its version helpers moved to `workflows/pipe_segment/adjustments.py` and are re-exported under the old names.

**Verified, and how.**
- The three flags are the only change of `src/pipe_segment/cli/commands/segment.py` between tags v5.0.3 and v5.1.0 (`git show` in the local pipe-segment checkout).
- The preflight passes on the real command modules at both tags (opt-in test; a read of source, not a run of the CLI).
- `cb0c9a3b7930` is the first parent of `24afaa8b1` (`git log --first-parent` on the AIS v3 snapshot in the local composer checkout), and the frozen spec is in sync there.
- Drift check against composer `origin/main` `d8968f59cb98`: exit 0, both pipe-segment specs in sync; with `--frozen`, the v5.0.3 spec in sync too.
- Suite 1,535 → 1,726.

**Not verified.**
- No binding has run with adjustments. Nothing ran on Dataflow, docker or BigQuery; the v5.0.3 overlay image is not built.
- The table edits have no real case: no pipeline changes its tables between versions today. Tested with synthetic interfaces only.
- `BEAM_OPTIONS` is hand-written and not checked against Beam.
- That the output schemas of v5.0.3 and v5.1.0 match (the schema files are unchanged between the tags; read, not run).

**Sections moved.**
- New: `src/dit/adjust.py`, `workflows/pipe_segment/adjustments.py`, `tests/test_adjust.py`, `tests/test_pipe_segment_adjustments.py`.
- `src/dit/composer.py` (`ArgvSpan`, `argv_spans`); `src/dit/drift.py` (`WorkflowSpec.composer_ref`, `frozen`, per-spec ref in `run_specs`, report line); `src/dit/git_info.py` (`show_file`, `first_file`).
- `workflows/pipe_segment/identity_match_key.py`: docstring section "Bindings that differ in their interface" (replaces "No `--incremental` here"); `_base_interface`, `_incremental_flags`, `_adjusted`, `_sides`, `_preflight`, `_check_flags`, `_log_sides`, `_not_compared`, pin functions on `adjust.Input`; `--binding-adjust`, `--binding-image`, `--allow-same-gpsdio-pin`.
- `workflows/pipe_segment/composer_drift.py` (`INCREMENTAL_ACCEPTED_DIFFERENCES`, `FROZEN_SPECS`); `workflows/composer_drift.py` (`FROZEN_SPECS`, `--frozen`, `select`); `workflows/pipe_segment/ais.py` (shared helpers).
- Tests: `tests/test_composer_drift.py`, `tests/test_drift.py`, `tests/test_pipe_segment_identity_match_key.py`, `tests/test_composer_drift_live.py` (frozen specs).
- Docs: `docs/plan.md` § "Per-side adjustments" (new); `docs/conventions.md` § "Bindings that differ in their interface" (new); README Features; `workflows/pipe_segment/RUN_INSTRUCTIONS.md` (status, `--incremental`, image resolution, gpsdio pin); CHANGELOG § 2026-11-24.

### 2026-11-24 — A base version next to the head in `workflows/pipe_segment/ais.py` (`@base`, `--base-image`); per-side adjustments agreed, not built

**Trigger.** The owner pointed out that the pipe-segment PR #227 test needs the head in its new mode against the base in its only mode. Neither pipe-segment workflow did that:
- `identity_match_key.py` gives every binding the same flags, and refuses v5.0.3 against v5.1.0 outright: it requires distinct gpsdio-segment pins, and both tags pin v3.0.0.
- `ais.py` ran every variant on one image. Its full-history reference was the head's code in the old mode.

So the planned test assumed that v5.1.0 in full history equals v5.0.3. PR #227 changed code both segmenters share (`git diff --stat v5.0.3 v5.1.0`: `pipeline.py`, `transform/read_messages.py`, `transform/create_segments.py`, `transform/satellite_offsets.py`), so that is not given.

**What changed.** A variant is now (mode, segmenter, side). `side` is `head` (the run's images) or `base` (`--base-image`). A `--modes` entry ends in `@base` to select it.

**Decisions.**
- **No flag is edited for the base.** Between the two tags only `segment` changed, by three added flags, and full history passes none of them. So a base variant gets the head's full-history argv, and a test pins that the two differ only in tables, labels, job name and worker image.
- **No default base image.** The base is whichever version a test is about; a constant for "the previous version" would go stale at every production bump.
- **`--base-image` without an `@base` entry is an error**, not a no-op: the run would read as if a base had been compared.
- **`@base` with `--build-from-source` is refused.** The working tree is the head.
- **`incremental` is checked per side.** The old check looked at every executed image for any incremental variant, which would have refused a v5.0.3 base next to an incremental head.
- **A base variant sorts first within its mode**, so it is the reference when selected.
- **One image for the base**, as submitter and worker. An overlay image serves as both, and two flags would allow them to differ.
- **`dit_side` label on every job**, head included, so the label set is the same for all jobs. It changes the head's `--labels`, which are DIT-owned in the drift spec; both specs stay in sync.
- **The image guard (`check_images`) is about the head only.** With base variants alone selected no head image runs, so unreviewed code is not refused.

**Per-side adjustments: agreed with the owner, not in this change.** This change covers the case where the base needs no other flags. The general case was planned the same day:
- By default both sides get the same parameters. Declared rules per pipeline version and one-off edits on the command line remove, add or rename flags on either side.
- Tables are in scope from the start (owner decision): each side can have its own inputs to pin and outputs to compare.
- What stays shared: the DIT checkout, experiment id, window, pin stamp, destination dataset, comparison tool.
- An older layer is checked against the composer commit at which production last ran that version, and every emitted flag against the ref's own CLI source before a run (owner decision).
- It comes as its own PR after this one, with `identity_match_key.py` as the first consumer; `docs/plan.md` gets the section then.

**Checked, and not.**
- A dry run of the six-variant PR #227 plan from a clean pipe-segment clone at v5.1.0: 45 jobs, 45 comparisons, reference `1_bf:full-history@base`, each variant's image named. It created nothing.
- The drift check exits 0 with both pipe-segment specs in sync (local composer checkout's `origin/main`).
- The schema definitions of the three compared tables are unchanged between the tags (`schemas/message_schema.py`, `schemas/segment_schema.py`, `transform/fragment.py` are not in `git diff v5.0.3 v5.1.0`). Read, not run.
- Nothing ran on Dataflow, and neither overlay image is built.

**Short jobs on DirectRunner** (owner request, same day). A timing study of build `4bb84ec0` found a one-day staging job spends about 2 min starting Dataflow workers, 1 min working and 2 min 10 s stopping them; nothing was rebuilt or re-pulled per job. `--direct-runner-max-days N` (off by default) runs each job of N days or fewer on DirectRunner in the container, longer ones on Dataflow. Decisions: set by hand, as the owner asked (DIT does not judge when the runners agree); chosen per job by its length, which separates a backfill from daily runs without naming stages; refused with `--runner docker`, where it would change nothing; the worker image counts as executed only if a head job still runs on Dataflow, so the incremental check does not refuse an image no job uses. The equivalence of the two runners is checked by the run's own comparison against a Dataflow reference. Ran inside Cloud Build on 2026-11-24 (build `967b1030`): three one-day jobs on DirectRunner, about 1.5 min each, IDENTICAL to a Dataflow reference on all three tables. Not tested: build-machine memory with many parallel local jobs. Helpers in `dit.workflow` § (a4) for reuse.

**Comparison: each variant with the reference by default** (owner decision, same day). `--compare reference|all-pairs`, default `reference`. A difference between two non-reference variants still shows: at least one of them then differs from the reference. Every pair stays available to tell which of two variants moved. For the #227 test with the base: 15 comparisons instead of 45. This settles the open question of the 2026-11-20 entry below ("pairwise is 30 comparisons ... reference only would be 12").

**Sections moved.** `workflows/pipe_segment/ais.py` (docstring section "A third part of the unit"; `SIDE_*`, `SIDES`; `Variant`, `ALL_VARIANTS`, `_split_entry`, `parse_variants`; `_labels`; `variant_images`, `segment_argv`, `run_variant`; `_images_executed`, `check_base_side`, `check_incremental_support`, `_check_incremental_support`; `--base-image`; `log_plan`, `_log_configuration`); `tests/test_pipe_segment_ais.py` (three adapted, a new section on the base side; suite 1,500 → 1,535); `workflows/pipe_segment/RUN_INSTRUCTIONS.md` (M3, M6); README Features; CHANGELOG § 2026-11-24.

### 2026-11-20 — Mode equivalence for the segmenter (`workflows/pipe_segment/ais.py`); pipe-segment temp-dataset overlay

**Trigger.** Every other onboarded pipeline has a mode-equivalence workflow; the segmenter had only the cross-version `identity_match_key.py`. pipe-segment PR #227 (merged 2026-11-20, v5.1.0, 4ddde03) adds an opt-in `--incremental` to `segment`, and its claim is a mode-equivalence claim: incremental day-by-day equals full history. The owner wants that PR run through DIT.

**Nothing has run.** No image was built, no Dataflow job submitted, no table written. Everything below about pipe-segment was read from its code at v5.0.3 (f4d39fe) and v5.1.0 (4ddde03). BigQuery was used for dry runs and free metadata reads only.

**The DAG changed on the same day, and the drift check reported it within hours.** While this work was in review, composer-dags-production PR #3145 (merged 2026-11-20, 17:26 UTC) set the AIS v3 DAG's segment group to pipe-segment v5.1.0 and added `--incremental` to its `segment` task. The VMS v5 DAG still pins v5.0.3 and passes no such flag. That evening `workflows/composer_drift.py` exited 1 on this branch and on main: both pipe-segment specs reported `v5.0.3 -> v5.1.0` on every step and `--incremental` as production-only on `segment`. It is the first live change the general check caught, and it was caught because the check was run by hand. What followed, same day:
- **Both workflows default to the overlay image of v5.1.0.** One definition, in `identity_match_key.py` (`DEFAULT_PIPELINE_VERSION`, `DEFAULT_OVERLAY_IMAGE`). The v5.0.3 patch stays for the version the VMS DAG pins.
- **`ais.py` defaults to the incremental segmenter**, and its default `--modes` is `1_bf:full-history,1_bf,2_bfd,3_bftruncate`. Why that set:
  - the reference stays full history in one job, because it hands no state from job to job; a run of incremental shapes alone would show only that incremental agrees with itself;
  - `1_bf:incremental` separates a difference in the matching from a difference in the hand-over between jobs;
  - ten jobs on the default window, one more than the first cut's nine.
- **`identity_match_key.py` hands the overlay its dataset** (`--bq-temp-dataset`, as a container variable, so no argv changes) **and does not pass `--incremental`.** Passing it was considered and rejected:
  - a binding may be a ref older than v5.1.0, which would ignore the flag silently (inferred), so the A/B would compare segmenters instead of refs;
  - a binding is one job from empty tables, so the state the flag reads is empty either way and nothing in this workflow exercises it;
  - whether the two segmenters agree is what `ais.py` tests, and no run has confirmed it.
  The drift spec accepts the DAG's flag for that step with this reason. Matching the DAG later is one `extra_flags` entry plus a check that every binding's ref declares the flag.
- **The drift specs.** `pipe_segment/ais`: the default job's `--incremental` is compared, not accepted, so the spec drifts if the DAG drops it; its two table flags are DIT's own; the full-history reference job accepts the DAG's flag. `pipe_segment/identity_match_key`: accepts it on `segment`, and now states its version, since an overlay tag is not a plain version. Both in sync at composer e4cb29361, runner exit 0.
- **Still an unverified claim about production:** this is what composer's main configures. No production run was looked at, so the docs say "the DAG is configured for" and "passes", not "production runs".

**Decisions.**
- **The unit is a (mode, segmenter) variant, selected through `--modes` alone.** An entry is a mode, run with every segmenter of `--segmenter`, or `mode:segmenter`. Considered and rejected:
  - the cross product only (`--modes` x `--segmenter`): the PR's test is five of the eight pairs, 44 jobs where the cross product is 80;
  - a separate `--variants` flag: two flags for one selection.
- **A fourth mode, `4_daily`, for "every day as its own job".** Not `--tail-days` set to the window: `--tail-days` applies to every mode of a run, and the PR's test needs "backfill, then three days" and "every day" in one run. It is opt-in (31 jobs on the default window), which needed `dit.workflow.add_modes_arg(default=...)`. **Open for the owner:** whether it belongs in the default, since it is the strictest test.
- **Each variant has its own three tables, and they must be empty.** A full-history job reads its whole fragments table with no date bound (`transform/read_fragments.py`: no condition when `start_date` is `None`), and an incremental job starts from the stored segments. The PR's author got doubled message counts from a fragments table that already held the window. So `require_empty_outputs` refuses tables with rows, by a free metadata read, before the pin.
- **Every plan is checked to chain** (`check_chain`, pure): the first job starts the window, each later job starts no later than the day after the last day written, and the last job ends the window. That covers the PR's rules (consecutive days, no gap, reruns in order through the end). It is checked for every mode at parse time, not only for incremental variants: a full-history job needs the fragments up to the day before it just as much.
- **`incremental` is refused on an image that does not name v5.1.0 or later in its tag.** Why a refusal and not a warning: pipe-segment's command line hands unknown flags to Beam (`cli/main.py` line 47, `parse_known_args`). Inferred, not run: on v5.0.3 `--incremental` would be ignored, the job would run full history, and the comparison would pass without testing anything. Detection choices:
  - the image tag, which must start with the version (the overlay label). No registry or docker call;
  - a tag that names no version is refused too, with `--assume-incremental-support` as the way through;
  - with `--build-from-source` the working tree's `segment` command is read for the flag.
- **The comparison is pairwise, and the log says which table tells most.** `segments` is the discriminating one (segment id carried across days, cumulative values). `fragments` are built from one vessel's messages of one day (`pipeline.py` lines 326 to 336 at v5.1.0), so they detect chaining errors only weakly. Any difference exits 1, as in the other mode-equivalence workflows. **Open for the owner:** pairwise is 30 comparisons for the PR's five variants; comparing each variant with the reference only would be 12.
- **The array columns.** `identities` and `destinations` in `fragments`, and the four `daily_*` / `cumulative_*` columns in `segments`, are `ARRAY<STRUCT<...>>` of scalars (`transform/fragment.py`, `schemas/segment_schema.py`). `table-check` documents multiset comparison for that shape. So the element-order differences the PR's author saw are expected not to show. A hypothesis until a run confirms it.
- **Default image: a DIT overlay, with port visits' image policy.** First of v5.0.3, then of v5.1.0 when the DAG moved (above). pipe-segment has no staging-dataset option, so the published image cannot run on Dataflow as the test service account (inferred, as before). `check_images` is copied from `port_visits/ais.py`: no auto-build, unreviewed code refused on a default image. The default tag is fixed by the commit and the patch's hash, and a test pins both; the image itself does not exist yet.
- **One patch per pipe-segment generation.** v5.1.0 rewrote three of v5.0.3's four read sites (job labels, PR #228) and added a fifth read, so neither patch applies to the other tag (`git apply --check`, both directions). `build.sh` applies the first that fits. `verify_overlay.py` counts the reads of the whole package, so a read in a new module fails the build too; its static half runs in DIT's tests, against the patches and, when a checkout with both tags is present, against the patched trees.
- **`identity_match_key.py`'s `segment` builder is shared, not copied.** `_segment_args` and `_dataflow_options` gained `labels`, `job_name` and `extra_flags`, defaulting to what they emitted before. So a full-history job passes the flags the drift check already compares with production, and the new drift spec is in sync by construction.
- **No run cache.** `run_with_cache` returns one comparison table per unit and a variant has three. Not straightforward, so left out; the help says so. The jobs carry `dit_run_id`, so cancellation still finds them.
- **Dry run without side effects.** It reads the commit through `resolve_pipeline_commit(runner="docker")`, which never snapshots, and skips `resolve_run_context`. For a dirty tree it therefore reports HEAD, where a real Dataflow run would snapshot first.

**Workflow-side workarounds for missing contract items.** One, already known: the temp dataset (contract row 5), by overlay. No new one.

**Claims about production.** What the AIS and VMS DAGs pin and pass comes from composer's rendered snapshots, which is what the drift check reads: `core_ais_v3` at cb0c9a3b7 in the morning (v5.0.3, no `--incremental`) and at e4cb29361 in the evening (v5.1.0, `--incremental`), both 2026-11-20. These are statements about the DAGs, not about a job that ran.

**Not done, and why.**
- No image built and no run: outside this change's remit; each waits for the owner's go-ahead. Proposed order in README Roadmap 7e.
- `identity_match_key.py` cannot take an overlay image per binding: it has one `--image-tag`, and an unreviewed binding still gets a plain auto-built image, which on Dataflow as the test service account is expected to fail. The workflow warns. A per-binding image flag, or the image guard of `ais.py`, is a follow-up.
- No workflow for the VMS segment stage, which stays on v5.0.3 and full history.
- No cross-version wrapper for the segmenter per mode, no `--steps` (the workflow runs `segment` only), no expiration on the output tables.
- `check_images` and the bf / bfd / bftruncate slicing now exist in two and three workflows; noted in `workflows/README.md` as extraction candidates, not extracted.

**Sections moved.**
- New: `workflows/pipe_segment/ais.py`; `docker/overlays/pipe-segment-temp-dataset/` (two patches, `build.sh`, `verify_overlay.py`, README); `tests/test_pipe_segment_ais.py`, `tests/test_pipe_segment_overlay.py`.
- `workflows/pipe_segment/identity_match_key.py`: `_dataflow_options`, `_segment_args` (optional `labels`, `job_name`, `extra_flags`; defaults unchanged); `DEFAULT_PIPELINE_VERSION`, `OVERLAY_DIR`, `DEFAULT_OVERLAY_IMAGE`, `DEFAULT_IMAGE_TAG`, `TEMP_DATASET_ENV`, `DEFAULT_BQ_TEMP_DATASET`; `--bq-temp-dataset`; `_run_pipe_subcommand` (container variable); `_run_binding` (warning for an auto-built image on Dataflow); module docstring ("No `--incremental` here").
- `workflows/pipe_segment/composer_drift.py`: `MODE_EQUIVALENCE_SPEC`, `mode_equivalence_tokens`, `INCREMENTAL_ACCEPTED_DIFFERENCES`, `FULL_HISTORY_ACCEPTED_DIFFERENCES`, `CROSS_VERSION_SEGMENT_ACCEPTED_DIFFERENCES`; both specs state `version`; `SPECS` holds both.
- `src/dit/workflow.py`: `add_modes_arg(default=...)`.
- `Makefile`: comments on `PIPE_SEGMENT_BEAM_VERSION` (v5.1.0 pins Beam 2.71.0 too; the constant is unchanged).
- Tests: `tests/test_composer_drift.py` (registry, fixture for tasks mirrored by several steps and for the DAG's `--incremental`, tests for both specs), `tests/test_pipe_segment_identity_match_key.py`, `tests/test_modes_flag.py`, `tests/test_max_num_workers.py`, `tests/test_worker_ips_and_sizing.py`. Suite 1,265 to 1,500.
- Docs: README (Features, Source data targets, Roadmap 7b and 7e); `workflows/README.md` (both tables, a note on the extraction candidates); `workflows/pipe_segment/RUN_INSTRUCTIONS.md` (status, section 4, and the part "Mode equivalence of the segment step", with the PR #227 command); `docs/pipeline-contract.md` (pipe-segment row 5 and audit notes); `docs/composer-snapshots-2026-10.md` (§ 6 version table, § 8d); `docs/conventions.md` (overlay images); CHANGELOG § 2026-11-20.

### 2026-11-20 — No satellite timing offsets in DIT; the option is removed (PIPELINE-4705)

**Owner decision (2026-11-20, on PR #94).** DIT's segmenter workflows do not run pipe-segment's satellite timing offsets, and this is to be stated very clearly. The entry below left `--include-satellite-offsets` refused but in place and asked whether to delete it. It is deleted.

**What production does and DIT does not.** Production's `segment` task works out, per receiver and hour, how far a satellite's clock is off, and drops the messages of the hours above the threshold. It runs that branch only when it gets all three satellite inputs (`pipeline.py` lines 195 to 222 at v5.0.3). DIT passes none.

**The reasons (measured or read on 2026-11-20).**
- **The offsets must be computed from the full message feed, not from a test cohort.** The staging cohort's own offsets table (`pipe_ais_test_202408290000_published.satellite_timing_offsets`) was computed from the full satellite feed when the cohort was built; its table description names that feed as the source. Computed from the cohort's 142 vessels, the offsets are different and noisy: for January 2020, 990 receiver-hours above the segmenter's 30 s threshold against 183 in the cohort's offsets table, with 39 in common. A run on such offsets would drop the wrong messages.
- **The full feed is too large to read on every test run:** the 2020 messages are about 4.1 TB.
- **pipe-segment has no option to read precomputed offsets.** `segment` computes them from three inputs and uses them in the same run.
- **Secondary, still true:** the satellite positions are date-sharded tables in another organisation (366 tables and 139 GB for 2020), and the offsets query reads its message source through a table wildcard that does not match a partitioned table. These were the only reasons the code and the docs gave before. They are not the main ones.

**Consequence, stated precisely.**
- On the 2020 staging cohort, DIT's `messages_segmented` keeps the messages that the correction would drop. The cohort's offsets table lists 1,361 such receiver-hours in 2020, on 27 receivers and 173 days. For those hours DIT's staging output is not comparable with production's historical output.
- Comparisons between two DIT runs (modes, or base against head) are unaffected: both sides run without the correction.
- **Scope in time.** The correction only ever applied to data that carries satellite receiver IDs. The current feed has none (since 2026-04-22), so production computes no offsets for current data either.
- The sentence "DIT's `messages_segmented` keeps messages production drops when a satellite's clock is off" (2026-11-19 pipe-segment entry below) was too broad. It is qualified there.

**What would change this.** An option in pipe-segment to read an offsets table instead of computing one. DIT could then pass the cohort's existing offsets table. That is the path, not planned work.

**What was removed.**
- The branch of `_segment_args` that passed the three satellite inputs and `--out_sat_offsets_table`, and its `include_satellite_offsets` parameter.
- `SAT_OFFSET_OUTPUT_TABLES`, the `satellite_timing_offsets` compare key, and the branch of `_run_diffs` that compared that table.
- The two satellite fields of `_PinnedSources`.
- `--include-satellite-offsets` as an option. It stays as a hidden flag, rejected at argument parsing (bare or with a value) with `SATELLITE_OFFSETS_REMOVED`, which gives the reasons above. The rejection comes before every other argument check.

**Drift spec.** Production still passes the four flags, so they stay accepted differences of the `segment` step, with the corrected reason (`SATELLITE_FLAGS`, `_SATELLITE_OFFSETS_REASON`). `--out_sat_offsets_table` moved there from the DIT-owned flags: DIT sets no value for it. pipe-segment stays `in_sync=True`. A test builds a production task with the four flags and checks that `segment` does not drift and that the same flag on another step does.

**Working agreement on prod-only inputs.** Its example was this flag and its tables. The rule stays; the example is gone, since no workflow has such a flag today.

**Sections moved.**
- `workflows/pipe_segment/identity_match_key.py`: module docstring (new section near the top); `SATELLITE_OFFSETS_REMOVED`; `COMPARE_KEYS`; `_PinnedSources`; `parse_args`; `_segment_args`; `_step_argvs`; `_run_diffs`.
- `workflows/pipe_segment/composer_drift.py`: docstring, `DIT_OWNED_FLAGS`, `SATELLITE_FLAGS`, `SEGMENT_ACCEPTED_DIFFERENCES`, `_NOTE`.
- Tests: `tests/test_pipe_segment_identity_match_key.py` (rejection bare and with a value; no satellite flag in any argv; no offsets table written, compared or keyed), `tests/test_composer_drift.py` (+1), `tests/test_max_num_workers.py`. Suite 1,208 → 1,223.
- Docs, each with the statement "No satellite timing offsets in DIT": `workflows/pipe_segment/RUN_INSTRUCTIONS.md` (own section at the top), README (Features, Source data targets, Roadmap 7d), `docs/pipeline-contract.md` (pipe-segment column, row 2, and the audit note), `docs/composer-snapshots-2026-10.md` § 8d, CHANGELOG § 2026-11-20 `Removed`. `docs/snapshot-edge-cases-2026-06.md` update note.

**Not verified.** The figures above come from the owner's measurements of 2026-11-20. They were not re-measured for this change, which ran no query. The line numbers and the 30 s default were checked against pipe-segment v5.0.3.

### 2026-11-19 — Pin by copy for `outage_recovery.py` and `identity_match_key.py`; satellite offsets refused (PIPELINE-4705)

**Trigger.** Both workflows pinned with `dit.bq.snapshot_into_experiment` and so failed at their first step for every DIT identity (see the 2026-10-22 entry "Source pinning by copy"). This moves them to `pin_source_into_experiment`, with `cross_version_ais.py` as the template. `pipe_events/cross_version_fishing.py` moves in a separate PR, which also adds view sources to `dit.bq`. `src/dit/bq.py` is untouched here.

**Method and its limit.** The windows come from reading pipe-gaps at tag v0.10.0 and pipe-segment at tag v5.0.3 with `git show`. The copy statements the workflows build were accepted by BigQuery dry runs on the staging sources. Nothing was run: no copy created, no docker, no Dataflow.

**What each source's copy holds.**
- **pipe-gaps messages:** `[--start - ceil(n_hours_before / 24) days, --end]`. `messages.sql.j2` filters `DATE(timestamp) >= start_date AND DATE(timestamp) < end_date`, and the DAG factory passes `DetectGapsConfig.messages_query_start_date` as the start. Stage 1 and the oracle start at `--start`; `parse_args` already keeps the recovery from starting earlier; every job ends at `--end`. So one window covers all four jobs, in schedule-skip and synthetic-outage geometry. A test checks each job's read range against it. `messages.sql.j2` is the same at v0.17.1.
- **pipe-gaps segments:** whole. The same query reads `seg_id` from the segments table with no date filter. The stabilization hook (off in DIT) reads it whole too.
- **pipe-segment `normalized_messages`:** the inclusive `--date-range`. `ReadMessages` filters `DATE(<partition column>) BETWEEN start AND end`, with no lookback: earlier days reach `segment` through the binding's own fragments table. No other step reads the source.

**Decisions.**
- **`--pin-at` and `--pin-source-at` are removed.** Owner decision of 2026-10-22: pinning at run start is sufficient. A copy cannot be taken at a past time anyway.
- **Removed flags are still parsed, hidden, and rejected with their replacement**, as `cross_version_ais.py` does for `--pin-source-at`. An old invocation then fails with a useful message. The code is a small table per workflow, not a shared helper: two consumers.
- **`--no-snapshot` became `--no-pin`**, with the same meaning. `--skip-snapshots` became `--reuse-pin <stamp>`.
- **One role (`outage`) for both pipe-gaps sources.** The messages' name holds a window and the segments' holds `all`, so the names differ even when both sources share a table name. `_validate_distinct_source_basenames` existed only for the snapshot names and is gone.
- **Run-cache key of `outage_recovery.py`: the copies' names.** `pinned_messages` and `pinned_segments` replace `pin_at` and `no_snapshot`; `main` sets them on `args` once the sources resolve.
  - The names are what the jobs read. Each holds experiment id, source table name, window and stamp. A `--reuse-pin` rerun recomputes them and hits; a new pin misses.
  - The stamp alone was rejected: two experiments can share a stamp and still be two copy jobs.
  - With `--no-pin` both are `None`, and the separate boolean is gone. Live reads of the same sources now share rows across days; the old key split them by the unused `pin_at` default. That fits the flag's contract (sources that do not change), and `--no-cache` covers doubt.
  - The source FQNs stay in the key, since a copy's name holds only the table name.
  - The oracle's key stays invariant to the outage geometry and to `--synthetic-outage`: the view is not in the key, and the copies' names do not depend on the outage dates.
  - The workflow file's sha1 is in the key, so every earlier row misses once whatever the fields are.
- **`--skip-pipelines` pins nothing.** It used to pin first. A snapshot is metadata; a copy is a query.
- **`--dry-run` on `outage_recovery.py` returns before `resolve_run_context`.** That call can push an auto-snapshot of a dirty tree or build a worker image. A dry run must change nothing.
- **The synthetic-outage view is derived over the copy.** Its name ends in the copy's name, so in the pin stamp. A new pin derives a new view; a `--reuse-pin` rerun keeps the existing one through `IF NOT EXISTS`, with the expiration its first run gave it.
- **`_PipeSegmentSnapshotFQNs` is now `_PinnedSources`**, and the keyword `snapshot_fqns` is `pinned`. The drift spec and three test files follow.
- **`mode_equivalence.py` is untouched.** It never pinned, and its sha1 is in its cache key.

**Satellite offsets: refused, not deleted. Superseded on 2026-11-20 (entry above): the option is deleted, and the reasons given here are the secondary ones.** `--include-satellite-offsets` raised at argument parsing, before any cloud call, with a message that gave two reasons (date-sharded inputs in another organisation; the wildcard read) and named PIPELINE-4705. Removed in this step: the snapshot code for the date shards and the norad table, and the three `PROD_*` constants. Left in place until the owner decided: the flag, the branch of `_segment_args` that emitted the four flags, the two optional fields of `_PinnedSources`, `SAT_OFFSET_OUTPUT_TABLES`, the compare key, and the drift spec's accepted differences.

**Emitted argv.** Unchanged for both workflows. pipe-segment's pinned-argv tests pass unedited, and the drift check's report is byte-identical to main's (composer `origin/main` 2773dab18): pipe-segment in sync, exit 0.

**Dry-run evidence (2026-11-19, operator's account).**
- `messages_positions`, 2019-12-31 to 2020-12-31: 4,411,356,677 bytes, the whole table. It is partitioned by month on `timestamp` and requires a partition filter; the copy inherits both.
- `segs_activity`, whole: 4,124,000 bytes. Unpartitioned, so `WHERE TRUE`.
- `normalized_messages`: one day 10,707,445 bytes; January 2020 363,300,815; all of 2020 3,779,786,698. Partitioned by day on `timestamp`.
- The synthetic-outage view (`DATE(timestamp) NOT BETWEEN …`) is accepted on a table that requires a partition filter. A read through that filter over five days estimates 131 MB, so partitions still prune.
- `dq-monitoring@` is denied `bigquery.tables.create` on the dataset already at the dry run. `automated-testing@` was not tried.

**Not done, or open.**
- **No live run.** Smallest confirming runs are proposed in the PR.
- **pipe-segment's window column is not checked.** `segment` filters on the source's partition column; the copy is windowed on `timestamp`. They agree for the default source. A source partitioned on another column would be copied over one column and read over another. A check needs a metadata read, for which `dit.bq` has no public helper.
- **A reused copy's source is not checked.** `--reuse-pin` with another source of the same table name reads the earlier copy. `cross_version_ais.py` has the same gap; the copy's description names its source.
- **Sources must be tables.** View sources come with the `dit.bq` change of the parallel PR.
- **pipe-segment on Dataflow** still needs a temp-dataset overlay image.
- **An in-process pipe-gaps run from the laptop venv** is not possible today: the venv's pipe-gaps is newer than v0.10.0.
- **Owner decision:** delete `--include-satellite-offsets` entirely, or keep it refused. Decided on 2026-11-20: deleted (entry above).

**Sections moved.**
- `workflows/pipe_gaps/outage_recovery.py`: docstring (Mechanism, Defaults, Source-table requirements); `DEFAULT_PIN_*`, `PIN_ROLE`, `MESSAGES_WINDOW_COLUMN`, `REMOVED_FLAGS`; new `_PinSpec`, `_messages_window`, `_pin_specs`, `_pin_sources`, `_pin`, `_resolve_sources`; `_derive_synthetic_outage_view`; `canonical_params_dict`; `parse_args`; `main`. Gone: `_default_pin_at`, `_utc_floor_days_ago`, `_parse_pin_at`, `_validate_pin_at`, `_validate_distinct_source_basenames`, `_outage_snapshot_dest_fqn`, `_snapshot_source_at`.
- `workflows/pipe_segment/identity_match_key.py`: docstring; `DEFAULT_PIN_*`, `PIN_ROLE`, `NORMALIZED_WINDOW_COLUMN`, `SATELLITE_OFFSETS_REFUSED`, `REMOVED_FLAGS`; `_PinnedSources`, `_normalized_window`, `_pin_sources`, `_pin`; `parse_args`, `_parse_daterange`, `main`. Gone: `_snapshot_source`, `_parse_iso8601`, `_shard_dates`, `_shard_suffix`, the `PROD_*` constants.
- `workflows/pipe_segment/composer_drift.py`: no `--pin-source-at` in the offline namespace; the satellite-offset wording.
- Tests: `tests/test_pipe_gaps_outage_recovery.py`, `tests/test_pipe_segment_identity_match_key.py` (pin sections rewritten); `tests/test_max_num_workers.py`, `tests/test_worker_ips_and_sizing.py`, `tests/test_composer_drift.py` (flag and keyword renames). Suite 1,152 → 1,208.
- Docs: CHANGELOG § 2026-11-19 (own block); README Features, Source data targets, Roadmap; `workflows/pipe_gaps/CLAUDE.md`; `workflows/pipe_segment/RUN_INSTRUCTIONS.md`; `docs/snapshot-edge-cases-2026-06.md`, `docs/run-cache.md`, `docs/source-mutation-primitive-2026-06.md`, `docs/pipeline-contract.md`, `docs/composer-snapshots-2026-10.md` (update notes); the working agreement on prod-only inputs.

### 2026-11-19 — `cross_version_fishing.py` pins by copy; `pin_source_into_experiment` pins views (PIPELINE-4705)

**Trigger.** PIPELINE-4705 moves the three workflows still on snapshot pinning to copies. This entry is `workflows/pipe_events/cross_version_fishing.py`; `outage_recovery.py` and `identity_match_key.py` are a separate PR. `snapshot_into_experiment`, `snapshot_table` and `snapshot_dataset` stay in `dit.bq` until nothing uses them.

**Method and its limit.** The windows come from reading pipe-events' SQL through git, at v4.2.17 (`fishing.py`'s default image) and at every tag up to v9.0.0. The statements were checked with BigQuery dry runs and free metadata reads on 2026-11-19. No copy was created and no binding was run.

**What the sources are.** Three of the seven sources are views on the staging cohort, not two as the ticket said:
- `identity_core` and `identity_authorization` select from `global-fishing-watch.pipe_ais_identity_v4_published`, which moves with production.
- `event_regions` selects from `event_regions_v20250804`, itself a view over the region layers.
- `research_messages` is partitioned by month on `timestamp` and requires a partition filter. The other three are plain tables.

**Views in `dit.bq`.**
- BigQuery answers `Cannot CREATE TABLE LIKE ..., which is VIEW` (dry run). A view cannot be snapshotted either.
- `pin_source_into_experiment` now reads the source's metadata on every pin and, for `table_type == "VIEW"`, emits a plain `CREATE TABLE ... AS SELECT`. Name shape, labels, description, expiration, the dry-run cap and `maximum_bytes_billed` are kept. Table sources emit the same DDL as before; the existing DDL tests are unchanged.
- The cost is one metadata read on windowed pins too. One existing test asserted that a windowed copy reads no metadata; it now asserts one read for the copy helper and none for the time-travel view helper.
- Only `VIEW` takes this path. Materialized views and external tables still go through `LIKE`, and BigQuery's dry run decides. Not probed.
- **Whole view:** `WHERE TRUE`, no partitioning, no clustering. A view over a table that requires a partition filter fails at the dry run with BigQuery's own message; the caller passes a window.
- **Windowed view (decision):** the copy is partitioned by month on the window column, `<TYPE>_TRUNC(col, MONTH)` for TIMESTAMP, DATE or DATETIME. A view has no partitioning to copy, and a pipeline that reads one day per slice would otherwise scan the whole copy on every slice. Months, because a window of many years exceeds the partition limits by day. Any other column type, or a column the view does not have, is refused before any query. Clustering is not carried over. No workflow uses this yet; BigQuery accepted the statement in a dry run on `identity_authorization`.
- `partition_expiration_days=NULL` is emitted only when the copy is partitioned.

**Windows, per source.**
- `research_messages`: `[min(start, end - tail_days) - 1 day, end)` on `timestamp`. Step 1 (`fishing-events-1-incremental.sql.j2`) reads `DATE(timestamp) >= start - 1 day AND DATE(timestamp) < end` for each slice. The slices are `[start, end)`, `[start, end - tail_days)` and one-day slices over the tail, so the union is `[start - 1 day, end)`. The `min` covers a tail longer than the run, which `fishing.py` accepts. A test records the slices from `fishing.py`'s own `execute_*` functions and compares.
- The window does not depend on `--modes`, nor on `--tail-days` inside the run, so one set of copies serves reruns with another selection.
- The other six: whole. Step 2 reads `segs_activity`, `segment_vessel` and `product_vessel_info_summary` without a date filter; step 3 reads the two identity sources, `event_regions` and `product_vessel_info_summary` the same way. The merge and truncate statements of step 1 read only DIT's own output tables.
- The one-day pad is the same in every tag from v4.2.17 to v9.0.0 and on `origin/main`. A binding whose code read further back would find no rows there. Nothing detects that.

**The wrapper owns `--start`, `--end` and `--tail-days`.** They passed through to `fishing.py` before. They decide the window, so the wrapper parses and validates them before anything is pinned and forwards them from the pin record, as `cross_version_ais.py` does. `fishing.py` is unchanged apart from comments.

**Removed flags are rejected, not dropped.** `--pin-source-at` and `--snapshot-expiration-days` would otherwise reach every binding's `fishing.py` as unknown extras, after the copies were made.

**Estimates on the staging defaults** (dry runs): `research_messages` 1.96 GB (the whole table: it holds 2020 only), `event_regions` 3.96 GB, `identity_core` 29 MB, `identity_authorization` 6 MB, `segs_activity` 4 MB, `segment_vessel` 2 MB, `product_vessel_info_summary` 0.1 MB. 5.96 GB per run. A one-week window of `research_messages` is 0.33 GB.

**Not done, by scope.**
- Per-table source flags on the wrapper (as `cross_version_ais.py` has). The dataset flags reach every source DIT targets today.
- A live run. The smallest one is proposed in the PR.
- Retiring the snapshot helpers.

**Sections moved.** `src/dit/bq.py` (pin section comment; `_whole_table_predicate` split into `_all_rows_predicate_of`; `_label_list`, `_VIEW_TABLE_TYPE`, `_MONTH_TRUNC_BY_TYPE`, `_view_copy_partition_by`, `_view_pin_ddl`; `pin_source_into_experiment`); `workflows/pipe_events/cross_version_fishing.py` (docstring, `parse_args`, `_parse_date`, `_SOURCE_PIN_ROLE`, `_PinnedSources`, `_PinSpec`, `_messages_window`, `_pin_specs`, `_pin_sources`, `_pin`, `_fishing_args_for_binding`, `_run_binding`, `main`); comments in `workflows/pipe_events/fishing.py`; `tests/test_bq.py` (68 → 77), `tests/test_pipe_events_cross_version_fishing.py` (23 → 56; suite 1,152 → 1,194); the `tech_great_expectations` working agreement above; `docs/plan.md` § `dit.bq` contract; `docs/snapshot-edge-cases-2026-06.md` (update note); README Features, Source data targets, Roadmap; CHANGELOG § 2026-11-19.

### 2026-11-19 — pipe-segment workflow runs production's six steps with production's flags; drift spec in sync

**Trigger.** The general drift check (PR #91) found `workflows/pipe_segment/identity_match_key.py` matching production's AIS v3 segment group in version (v5.0.3) and commands, but not in flags. Owner decision the same day: fix them. Stacked on #91.

**Method and its limit.** Everything below comes from reading pipe-segment at tag v5.0.3 (`f4d39fe`) and composer's `core_ais_v3` snapshot at `origin/main` 2773dab18. Nothing was run: no docker, no BigQuery, no Dataflow. The audit that prompted the work was checked claim by claim against those sources first.

**What changed in the workflow.**
- **Six steps, in production's order** (`STEPS`): `segment`, `segment_identity` (Beam), then `segment_vessel_daily`, `segment_info`, `vessel_info`, `segment_vessel` (BigQuery SQL). The last three run in parallel in production and one after the other here. One pure function, `_step_argvs`, builds every step's argv; `_run_binding` loops over it and stops at the first failure. The drift spec calls the same function.
- **`segment_info`'s input.** It got the identity table as `--source_segment_vessel`. Its query selects `vessel_id`, `seg_id` and `day` from that input (`assets/queries/segment_info.sql.j2`); the identity table has neither `vessel_id` nor `day`. It now reads `segment_vessel_daily`'s output.
- **SQL steps get no Dataflow option.** At v5.0.3 these four commands build a BigQuery client and run queries. They parse only their own flags (`parse_known_args`), so the six Dataflow options DIT passed to `segment_info` were silently ignored. They now get tables, labels and `--project`. `STEP_MAX_NUM_WORKERS` and `STEP_WORKER_SIZING` drop `segment_info` (its cap of 20 never reached anything).
- **`--project` on the SQL steps is kept, on purpose.** Production passes none there and gets the CLI's default. DIT names its project on every step so the billing project never depends on a pipeline's default. pipe-segment's own examples pass it too. Accepted in the spec with that reason.
- **`--setup_file`.** Dropped for published-image runs: production passes none, and the image's `prod` stage has the installed package and no source tree. Kept for `--build-from-source` on Dataflow only, where the compose `dev` service mounts the worktree, so the file exists. There it is what carries the worktree's code to the workers (Beam's documented behaviour; not run).
- **`--experiments=use_runner_v2`.** Dropped. Production passes none.
- **Job name for `segment_identity`.** It had none, so its Dataflow job did not carry the `dit-<repo>-<step>` prefix. Both Beam steps now share `_dataflow_options`. Cost: `dit-pipe-segment-segment-identity-` leaves 27 characters for the binding name, where the regex allows 32. `_verify_job_names` rejects a longer name at parse time, on Dataflow only, instead of after the first job has run.

**Workflow-side mitigation (pipeline-contract row 6): `--labels` on every step and runner.** `BigQueryHelper` does `dict([entry.split("=") for entry in labels])` with no `None` guard, in all six commands, so a step without labels raises `TypeError` before doing any work. Only `segment` got labels. The trade-off is the usual one: the workflow carries what upstream could guard. No upstream ask was filed.

**Compare keys for the three new tables.** Each comes from the final `GROUP BY` of the step's query, so uniqueness follows from the SQL. No run has confirmed it.
- `segment_vessel_daily`: `(seg_id, ssvid, day)`. One row per `(ssvid, seg_id)` per processed day; the join that adds the vessel id has one row per ssvid.
- `vessel_info`: `(vessel_id, ssvid)`.
- `segment_vessel`: `(seg_id, ssvid, vessel_id)`.
- `vessel_id` is a hash of the ssvid and the most common identity values. In the two tables keyed on it, a changed identity shows as only-in-A and only-in-B rows, not as a field difference. The same shape as encounters' `encounter_id`.
- The keys of the older tables are unchanged. Two of them rest on assumptions worth knowing: `segment_info`'s `seg_id` assumes a segment id belongs to one ssvid (the query groups by both), and `satellite_timing_offsets`'s key names `timestamp`, a column that table does not have (its schema has `hour`). The second is left alone with the option it belongs to.

**Satellite offsets: unchanged, and an accepted difference.** Production's `segment` task passes three satellite-offset inputs. DIT's `--include-satellite-offsets` stays off by default and its behaviour is untouched. Reasons, in the spec and the workflow's comments: the satellite positions are date-sharded, which DIT does not support; and the offsets query reads its message source as `<table>*` filtered on `_TABLE_SUFFIX`, which a partitioned table does not match. Consequence: DIT's `messages_segmented` keeps messages production drops when a satellite's clock is off. *(Qualified 2026-11-20: this holds only for data that carries satellite receiver IDs. On the 2020 staging cohort it is 1,361 receiver-hours, on 27 receivers and 173 days, for which DIT's output is not comparable with production's historical output. The current feed has no such IDs since 2026-04-22, so production computes no offsets for current data either. Two DIT runs compare fairly. The reasons given in this paragraph are the secondary ones; see the 2026-11-20 entry.)* Whether to remove the option is the owner's decision. *(Decided 2026-11-20: removed.)*

**Drift spec.** `workflows/pipe_segment/composer_drift.py` covers all six tasks and is `in_sync=True`. The check reports no difference outside the expected set.
- DIT-owned flags gain `--source_segment_vessel` and `--source_segment_vessel_daily`: tables one step hands to the next.
- That has a cost the spec's docstring states: the check cannot see how the chain is wired, which is exactly the defect fixed here. `tests/test_pipe_segment_identity_match_key.py` and `tests/test_composer_drift.py` pin the wiring instead.
- The SQL steps accept `--project` and nothing else, so a Dataflow option passed to one again is drift. A test pins that.

**Beam pin (working agreement: Beam-pin symmetry).** `PIPE_SEGMENT_BEAM_VERSION` was 2.56.0, the pin of v5.0.2. v5.0.3 pins `apache-beam==2.71.0`, requires `~=2.71` and Python 3.12, and copies the Beam 2.71.0 SDK into its image. The constant is now 2.71.0. The `DEFAULT_IMAGE_TAG` did not move; the constant had not followed the bump to v5.0.3.

**What a DIT run does not reproduce.** A binding starts from empty tables. `segment` reads the whole fragments table as history and finds none; `segment_vessel_daily` reads a 30-day window and finds only the run's days. Both are symmetric across bindings. Neither is production's state, so these outputs cannot be compared with production's tables.

**Not done, by scope.**
- A temp-dataset overlay image. Four `ReadFromBigQuery` sites, none with `temp_dataset`, no option. Dataflow as `automated-testing@` is expected to fail until there is one.
- Source pinning by copy (PIPELINE-4705). The workflow still snapshots, so it is expected to stop at its first cloud step for every DIT identity. This also blocks the smoke run proposed in the PR.
- Generalising beyond the identity-match-key experiment (`_verify_distinct_gpsdio_pins`, `--steps`), warm start from production's fragments, production baseline.

**Sections moved.** `workflows/pipe_segment/identity_match_key.py` (docstring; `BEAM_STEPS`, `SQL_STEPS`, `STEPS`, `DOWNSTREAM_OUTPUT_TABLES`, `STEP_MAX_NUM_WORKERS`, `STEP_WORKER_SIZING`, `COMPARE_KEYS`; `_job_name`, `_verify_job_names`, `_step_labels`, `_dataflow_options`, `_sql_step_args`, the four SQL builders, `_step_argvs`; `_segment_args`, `_segment_identity_args`, `_run_binding`, help texts); `workflows/pipe_segment/composer_drift.py` (rewritten); `Makefile` and a comment in `cloudbuild-dit.yaml`; `tests/test_pipe_segment_identity_match_key.py` (8 → 46 tests), `tests/test_composer_drift.py`, `tests/test_max_num_workers.py`, `tests/test_worker_ips_and_sizing.py`, `tests/test_dataflow_paths.py` (suite 1,099 → 1,152); `docs/pipeline-contract.md` (pipe-segment column and note); `docs/composer-snapshots-2026-10.md` § 8b, § 8d; `workflows/pipe_segment/RUN_INSTRUCTIONS.md` (rewritten for v5.0.3); `workflows/README.md`; README Features and Roadmap 7b; CHANGELOG § 2026-11-19.

### 2026-11-19 — Drift check generalised: `dit.drift`, one spec per workflow, one runner (PIPELINE-4700)

**Trigger.** The 2026-11-19 drift audit found that four of five pipelines' workflows no longer run what production runs, and nothing had told DIT. The owner agreed the next step is a per-workflow drift check, so each later port can be checked against it. This does items 1 and 2 of `docs/composer-snapshots-2026-10.md` § 7 together. No workflow is ported here.

**Shape.**
- **Library `src/dit/drift.py`** (stdlib and `dit.composer` only). The generic parts moved out of `workflows/port_visits/composer_drift.py`: field checks, argv comparison, report model, formatting. New: frozen `StepSpec` and `WorkflowSpec`, `run_specs`, `exit_code`, a summary.
- **One spec per workflow, next to it** (`workflows/<pkg>/composer_drift.py`, exposing `SPECS`).
- **One runner**, `workflows/composer_drift.py`: `--composer-dir`, `--ref`, `--workflow`, `--detail`, `--strict`.

**Three levels per step, reported separately.**
- Version: image name and pipeline version of DIT's default image against the task's image.
- Command: entrypoint and command words.
- Flags: by name and value, minus the expected differences.

When the command differs the flag differences are still listed, marked indicative only: a different CLI generation makes name-by-name comparison meaningless, but the counts show the size of the port.

**Decisions.**
- **`in_sync` per spec, and exit codes.** Only port visits is expected in sync today. Drift there exits 1. Drift in the other specs is reported and exits 0, because it is known work and the check must stay usable until each port lands. `--strict` exits 1 on any drift. Exit 2 when a snapshot or task cannot be read; the other workflows are still reported.
- **Tokens come from the workflow's own builders, offline.** Each spec calls them with a parsed-args namespace: a plain run at the workflow's defaults over the snapshot run's dates. No cloud call, docker or pipeline import; a test fails on any subprocess.
- **Encounters and pipe-events got builders** (`_create_argv`, `_merge_argv`; `_incremental_argv`, `_filter_argv`, `_auth_argv`, `_restrictive_argv`). `_run_slice` built the argv inline. The emitted argv is unchanged; the existing tests pin every docker call. Neither file feeds a run-cache key.
- **`pipe_gaps/mode_equivalence.py` was left untouched on purpose.** Its sha1 is part of the run-cache key, so any edit makes every cached pipe-gaps row miss once. The spec composes the docker runner's argv itself (entrypoint, `detect`, `_cfg_to_cli_flags`), and two tests pin that against `_run_pipeline("docker", ...)` and against `main()`'s `base_cfg`.
- **pipe-gaps: a departure from the brief's fallback.** The brief expected a version-and-command check if the builders were not callable without the package. They are: `_make_config` and `_cfg_to_cli_flags` import nothing from pipe-gaps. So the spec does a full flag comparison, of the docker runner's argv. With the default Dataflow runner the workflow has no command line (config in-process, Dataflow options as a mapping). Production's Dataflow flags are therefore accepted differences in this spec, and the mirrored machine type and disk are checked as two fields. The library still supports the fallback (`StepSpec(command=...)`); no spec uses it.
- **pipe-segment is checked against `core_ais_v3`.** The AIS v5 DAG has no segmenter. Version and command match; the flags do not (`--setup_file`, `--experiments`, satellite-offset inputs off by default, Dataflow options on `segment_info`, the stand-in for `--source_segment_vessel`). They are reported, not accepted: they are the owner's to judge. So the spec is not marked in sync.
- **Shared expected sets.** `DATAFLOW_OWNED_FLAGS`, `DATAFLOW_ACCEPTED_DIFFERENCES` and `RUNNER_EQUIVALENTS` in `dit.drift` hold what the owner approved for port visits on 2026-10-23 (PR #86). The encounters and pipe-gaps specs reuse them. That extends the approval to other workflows; open for the owner to confirm.
- **Specs not in sync name today's flags.** Their DIT-owned and accepted lists hold the flags of the CLI DIT drives now, plus the Dataflow flags. The port rewrites them with the builders.
- **Expected flags are marked when one-sided** (`[production only]`, `[DIT only]`). DIT-owned flags are not compared, so a missing `--labels` (pipe-segment's downstream steps) would otherwise be invisible.

**Port visits.**
- Same behaviour, on the library. Its own command line stays (`--target`, `--snapshot`). The version check is now each step's version level; the "DIT defaults" block is gone.
- The three remaining differences are accepted, so the check reports "in sync" and exits 0: step 1's messages table (`THIN_ACCEPTED_DIFFERENCES`, step 1 only, DIT's staging cohort by design), `--no-rich-logging` and `--wait_for_job`.
- **Owner decision (2026-11-19, on PR #91):** the last two are accepted. Deleting the two entries of `ACCEPTED_DIFFERENCES` flips them back.

**Result against composer `origin/main` df5c973c7 (2026-11-19).** Port visits in sync. Encounters (AIS, VMS), pipe-events and pipe-gaps differ in version, command and flags. pipe-segment matches in version and command and differs in flags. In words, per workflow: `docs/composer-snapshots-2026-10.md` § 8d.

**Public-repo constraint, unchanged.** No composer content is committed. Tests use synthetic DAGs: for most specs built from DIT's own tokens, so "production runs what DIT runs". The summary holds versions, command names, task ids and counts; the detail prints production values and is for local reading. One opt-in test module reads a real checkout when one is found and asserts structure plus "port visits is in sync". It fails when production changes its port-visits tasks, which is the signal.

**Sections moved.**
- New: `src/dit/drift.py`; `workflows/composer_drift.py`; `workflows/{encounters,pipe_events,pipe_gaps,pipe_segment}/composer_drift.py`; `tests/test_drift.py`, `tests/test_composer_drift.py`, `tests/test_composer_drift_live.py`.
- `workflows/port_visits/composer_drift.py` (rebuilt on the library; `spec()`, `SPECS`, `THIN_ACCEPTED_DIFFERENCES`, two more accepted differences); `tests/test_port_visits_composer_drift.py` (ported, +3).
- `workflows/encounters/ais.py`, `workflows/pipe_events/fishing.py` (builders extracted).
- Docs: `docs/composer-snapshots-2026-10.md` (header, § 5, § 7 status, new § 8); `docs/plan.md` § Phase 4 vision (one sentence); README Features and Roadmap 7b; `workflows/README.md`; `docs/pipeline-contract.md` § Process (step 5); CHANGELOG § 2026-11-19.
- Suite: 1,000 → 1,099 with a composer checkout; without one, the three tests that read it skip.

**Sections NOT moved.**
- No workflow is ported.
- Nothing runs the check on a schedule (§ 7 item 2's open question).
- Source drift is covered only through each spec's flag comparison; the lineage-based discovery of § 7 item 7 is untouched.

### 2026-11-19 — Port visits on the v5 CLI only; default image is DIT's overlay of pipe-anchorages v5.0.1; no auto-build

**Trigger.** A drift audit on 2026-11-19 found that production's `core.ais.v5` DAG has run pipe-anchorages v5.0.1 with the v5 CLI since 2026-11-04 (v5.0.0 from 2026-10-26), while DIT still defaulted to v4.6.4 and the v4 CLI. DIT's opt-in v5 argv was still correct: the CLI, the SQL and the schemas did not change between b36aed6, which the v5 support was written against, and the tag. The drift check merged in #86 read the v4 flag names, so it reported false mismatches against today's composer.

**Owner decisions (2026-11-19).**
- Drop the v4 path entirely, with no opt-in.
- The default image is a DIT-built overlay of v5.0.1. Do not ask upstream for a staging-dataset option.
- Keep the 2020 staging cohort (v3 lineage) as the default source for now.
- VMS port visits and voyages are out of scope.

**What was removed.** The v4 argv builders, `--pipeline-cli` and its plumbing, `--wait_for_job`, the `--temp_dataset` flag, and the v4 branch of the DirectRunner options. Both workflows still accept `--pipeline-cli` as a hidden flag only to reject it with the reason; the wrapper rejects it before anything is pinned, where it would otherwise have passed through as an extra and failed in every binding after the copies. Kept: DIT's step ids (`thin_port_messages`, `port_visits`) for `--steps`, job names and labels, and the inclusive `--start` / `--end` with `end + 1 day` at the boundary.

**The auto-build problem, and the shape chosen.** `resolve_run_context` replaces a default worker image with a kaniko build of the commit when the checkout is unreviewed. With an overlay image as the default, that goes wrong in three ways:
- the build is plain source, without the temp-dataset patch, so the Dataflow job fails on `bigquery.datasets.create`;
- the submitter stays on the default image (v5.0.1 plus overlay) while the workers run the commit, and the overlay must be both;
- it runs in the most common cases: a dirty tree, a DIT snapshot, and every cross-version binding whose ref is not merged, because the wrapper passes `--suffix` and the harness then classifies by ancestry of `origin/main`.

A reviewed checkout was never affected: it runs the default image.

Options weighed:
- **(a) A guard inside `dit.worker_image`.** Rejected: the module is shared, and the rule is specific to a default that is an overlay.
- **(b) Teach the auto-build to apply the overlay.** Rejected: the overlay build needs docker (`build.sh` runs the self-check inside the image), which the kaniko path does not have, and it would hide a build behind a default run.
- **(c) A workflow-owned check, chosen.** `resolve_run_context` gains `check_images(pipeline_commit, unreviewed)`. When set, it runs once the commit is resolved, before any registry lookup, build or digest resolution, and nothing is auto-built. Default `None` leaves every other workflow unchanged.

Port visits' `check_images` refuses when the code is unreviewed and the run would execute a default image: the submitter image unless `--build-from-source`, the worker image on Dataflow only, neither with `--skip-pipelines`. The message names the commit, the default image, `build.sh`, and both flags. Two side effects, both wanted:
- `--runner docker --build-from-source` on unreviewed code no longer builds a worker image nobody pulls;
- `--build-from-source` on Dataflow logs a warning, since the compose build has no overlay either. It is not refused: an operator with their own service account may still want it.

**Limit of the guard.** "Reviewed" means merged into pipe-anchorages `origin/main`, not "equal to v5.0.1". A clean checkout of a later main commit runs the v5.0.1 image without a word. That matches how every other workflow treats its pinned default, and `composer_drift.py` now reports when production's version and the default's differ. A stricter check (HEAD must be the tagged commit) is left to the owner.

**Cache key.** The `pipeline_cli` field is dropped. It existed to keep v5 rows apart from v4 rows. With one CLI there is nothing to separate, and no new run can hit an old v4 row, because the key holds the workflow file's sha1, which this change moved. Every earlier port-visits row misses once.

**Trade-off of an overlay default, recorded per the working agreement on workflow-side workarounds.** The default image lives in DIT's namespace and must be rebuilt at every production version bump; the overlay README lists the steps. `DEFAULT_PIPELINE_VERSION` in `ais.py` names the version, and the drift check compares it with the image tag of production's tasks, so a bump shows as drift. Labels on every runner stay a second, older mitigation.

**Drift check.** Ported to the v5 flag names. Production passes `--labels` once with space-separated pairs; `dit.composer.parse_argv(multi=...)` reads that as one flag, so the pairs no longer leak into the command. `DIT_OWNED_FLAGS` changes with the CLI: the two `--bq-out-*` flags replace `--output_table`, `--temp_dataset` leaves, and `--sdk_container_image` joins, because the default image is DIT's own by the owner's decision. That last one extends the set the owner approved on #86 and is flagged for confirmation in the PR. Run against composer `origin/main` 9f214877b:
- every `ProductionTarget` field matches, and so does the version;
- both commands match; dates, input tables, `--bad-segs`, runner, project, region, machine type, disk and private IPs are the same;
- three differences remain and the check exits 1: step 1's messages table (the check runs step 1 on staging; unchanged since #86), and production's `--no-rich-logging` and `--wait_for_job`, which DIT does not pass. The first changes the log format only. The second is not defined by the v5 CLI; gfw-common's `Pipeline` waits for batch jobs regardless (read at v0.25.0, not run). Whether to emit them or accept them is the owner's call.

**Beam pin.** `ANCHORAGES_PIPELINE_BEAM_VERSION` 2.69.0 → 2.76.0 in the same PR as the image default, per the symmetry agreement. Side effect found: `install-all` pins pipe-gaps' 2.71.0, which a pipe-anchorages checkout at v5 (`apache-beam~=2.76`) does not accept. Documented in the Makefile comment, not fixed; the port-visits workflows do not import pipe-anchorages.

**Sections moved.**
- `workflows/port_visits/ais.py`: docstring, `DEFAULT_PIPELINE_VERSION`, `DEFAULT_OVERLAY_IMAGE`, image defaults, `OVERLAY_DIR`, `PIPELINE_CLI_REMOVED`, the argv builders, pipeline options, `_docker_run_kwargs`, cache key, `_default_images_executed`, `check_images`, parser, `main`.
- `workflows/port_visits/cross_version_ais.py`: docstring, `ProductionTarget` source comment and `deployed_version`, hidden `--pipeline-cli`, help texts. The pinning functions are untouched (#89 changes them).
- `workflows/port_visits/composer_drift.py`; `src/dit/workflow.py` (`check_images`); `src/dit/composer.py` (`multi=`); `src/dit/worker_image.py` (docstring).
- `Makefile`, `cloudbuild-dit.yaml` (comment).
- Tests: new `tests/test_port_visits_images.py`; `tests/test_port_visits_v5_cli.py` rewritten for one CLI; `tests/test_port_visits_composer_drift.py` ported, synthetic fixtures only; additions to `tests/test_workflow.py` and `tests/test_composer.py`; the `--pipeline-cli` parametrisation dropped from four shared test files. Suite 944 → 979.
- Docs: `docs/pipeline-contract.md` (column and a v5.0.1 note), the overlay README (image row with digest, "Default image"), `docs/conventions.md`, `docs/plan.md` § Phase 2, `docs/production-baseline-2026-10.md`, `docs/composer-snapshots-2026-10.md` (§ 5 and the § 6 row rewritten for today's composer), README (Features, Source data targets, Scenario D, Roadmap row 2, 7a, 7b), `workflows/README.md`, CHANGELOG § 2026-11-19.

**Sections NOT moved.**
- No Dataflow run on the v5.0.1 overlay image. It was self-checked when built (Beam 2.76.0, read counts 2 and 1, console script). A staging smoke is the next step.
- No production-baseline run since production moved. Its output pin for the table's new partition-filter requirement is #89.
- `docs/composer-snapshots-2026-10.md` §§ 2 to 4 and the other pipelines' rows of § 6 are still as read at composer 0a644da.
- VMS port visits, voyages and `anchorages-visited-info` stay uncovered.

### 2026-11-19 — Whole-table pins pass a required partition filter (`--baseline-production` was broken)

**Problem.** pipe-anchorages v5.0.1 sets `require_partition_filter` on the port-visits table it writes (`PortVisitsTableConfig`, MONTH on `end_timestamp`). Production runs v5.0.1, and on 2026-11-19 the production output had the requirement. A pin without a window used `WHERE TRUE`, which BigQuery rejects on such a table (recorded in the 2026-10-22 entry on copies). So `--baseline-production` failed at the dry run of the output pin, before anything was created.

**Reproduced with dry runs.** `SELECT * FROM <production output> [FOR SYSTEM_TIME AS OF …] WHERE TRUE` returns `Cannot query over table '…port_visits' without a filter over column(s) 'end_timestamp' that can be used for partition elimination`. The same error came from `_pin_production` on `main`, run with `--dry-run` and explicit as-of times.

**Decision: fix it in `dit.bq`, for views and copies.** Without a window, the helpers read the source's partitioning (`client.get_table`) and choose the predicate in `_whole_table_predicate`:
- **Partitioned on a column** (time-unit or integer-range): ``(`col` IS NULL OR `col` IS NOT NULL)``, from the new `all_rows_predicate`.
- **Not partitioned, or a view:** `TRUE`, as before.
- **Ingestion-time partitioned and requiring a filter:** `ValueError`. The only column to filter on is `_PARTITIONTIME`, which `SELECT *` does not carry, so a pin could not keep the rows' partitions. The caller passes a window on the pseudo-column.
- **With a window:** the window, with no metadata read.

**Why this predicate.**
- BigQuery only checks that the `WHERE` filters on the partition column. The predicate does, and it is a tautology, so no row is excluded.
- It keeps rows whose partition column is NULL. A comparison such as `col >= '1970-01-01'` drops them.
- table-check's NULL-safe dummy filter (`col IS NULL OR DATE(col) != '1979-01-01'`) is the same idea, but it drops rows on its sentinel date and assumes a date-like column. A pin must hold every row and may sit on an integer column.

**Why it follows the partition column, not the requirement.** A pipeline can switch the requirement on for an existing table. pipe-anchorages v5.0.1 did that to production's output, which was created in 2026-07 and was still read with `WHERE TRUE` on 2026-10-23. A view pinned before the switch must stay readable after it. The partition column cannot change during a table's life, so the view's definition is still fixed by its name, which is what makes `IF NOT EXISTS` safe for views.

**What this changes for copies (owner to confirm).** The 2026-10-22 entry treated the rejection as useful: a required filter forced a window where a full copy would be expensive. A whole-table copy of such a source now goes through, and only the `--pin-max-gb` cap (1 TB by default, dry-run first) limits it. No current workflow pins a filter-requiring source whole by copy.

**Dry-run evidence (2026-11-19, production output, 447.0 GB).**
- The predicate is accepted directly, through `FOR SYSTEM_TIME AS OF`, and in the `CREATE TABLE … LIKE … AS SELECT` of a copy.
- Its estimate is 447,030,966,425 bytes each time, equal to the table's `numBytes`. It prunes nothing.
- The view's `SELECT`, used as a subquery, is readable by a plain `SELECT *` and by `COUNT(*)`.
- A month filter on top of it is estimated at 5.3 GB, so readers still prune.
- `WHERE end_timestamp IS NULL` is estimated at 0 bytes: the table has no rows in the NULL partition today.
- `_pin_production` with `--dry-run` passes all four pins.

**Other readers of port-visits tables.**
- `table-check` detects the requirement with a dry run and adds its own filter. `dit.compare` is unchanged.
- No DIT code reads a port-visits table with SQL of its own.
- The breakdown query in `docs/production-baseline-2026-10.md` filtered with `end_timestamp >= TIMESTAMP('1970-01-01')`, which is not NULL-safe. It now uses the predicate above. The 2026-10-23 results stand, since the table has no NULL `end_timestamp`.

**Workflow-side workarounds: none.** `cross_version_ais.py` gains one comment in `_pin_production`.

**Sections moved (this commit).**
- `src/dit/bq.py`: `all_rows_predicate`, `_whole_table_predicate`, `_rows_line`; both pin helpers and their docstrings.
- `workflows/port_visits/cross_version_ais.py`: a comment in `_pin_production`.
- Tests: `tests/test_bq.py` (+15) and `tests/test_port_visits_cross_version_ais.py` (+1); 944 → 960.
- `docs/production-baseline-2026-10.md` (pin step, new section "Tables that require a partition filter", breakdown SQL), `docs/plan.md` § `dit.bq` contract, README § Source data targets, CHANGELOG 2026-11-19.

**Sections NOT moved.**
- No live run, and no view or copy was created. A read through a real pinned view is untested; the subquery dry run stands in for it.
- BigQuery accepting the predicate on an integer-range partitioned table that requires a filter is not verified. No such table was at hand.
- `ProductionTarget` still names v4.6.4. Moving the port-visits workflows to the v5 CLI and v5.0.1 is a separate PR.

### 2026-10-23 — Worker sizing defaults always mirror production; cost hint for staging runs

**Owner rule (on PR #87, answering its open question).** Sizing defaults ALWAYS mirror production, in every Dataflow workflow, not only in production-baseline mode. Per step, from production's composer snapshot for the production step each workflow step mirrors. Overrides are nudged, especially for non-production data, without prompting or blocking; an explicit CLI value still wins. Worker caps are not part of this and stay as decided in #85. This supersedes "unset by default" from the entry below.

**Values** (composer-dags-production origin/main 0a644da, `tests/render_dags/snapshots/`, read as data):
- **Port visits**, both steps: e2-highmem-4 / 50 GB (`core_ais_v5.py` `port_visits.detect_port_events` and `detect_port_visits`; `core_ais_v3.py` and `core_vms_v5_daily.py` agree).
- **Encounters**, both steps: e2-highmem-4 / 50 GB (`core_ais_v5.py` `encounters.detect_daily_encounters` and `merge_encounters`; `core_ais_v3.py` and both VMS DAGs agree). `vms.py` shares the constant.
- **pipe-gaps**: e2-custom-2-3072 / 25 GB, the daily detect (`core_ais_v3.py` `detect_gaps.raw_gaps`, `core_ais_v5.py` `gaps.detect_raw_gaps`; plain values in `dags/core/ais/{v3,v5}.py`). **Branch choice:** `core.ais.v5.backfill` resolves a Jinja conditional per data year (`'e2-highmem-2' if data_interval_start.year >= 2025 else 'e2-standard-2'`, 50 GB; the snapshot, at 2026-01-01, shows e2-highmem-2). dit mirrors the daily step instead because its worker cap (#85) already mirrors that step, so cap and sizing describe one production task, and a single static default cannot follow a per-year choice. The cost: e2-custom-2-3072 has 3 GB for 2 vCPUs, less than gfw-common's e2-standard-2 (8 GB) that dit ran on before. A full-year production-scale run (dit's `1_bf` and outage stages are backfill-shaped) may need the backfill's values, passed as flags. Open question for the owner.
- **pipe-segment**: `segment` and `segment_identity` e2-standard-4 / 50 GB (`segment.segment`, `segment.segment_identity_daily` in `core_ais_v3.py`, `core_vms_v3_last_4days_daily.py`, `core_vms_v5_daily.py`). `segment_info` none: production passes no Dataflow options to `segment.segment_info`.
- **The production-baseline target** keeps its own sizing fields (same values as port visits today). They pin what that one production run used, independent of the general default.

**The nudge.**
- Each flag's help shows the per-step defaults ("Default, mirroring production: …") and suggests a smaller value for non-production data.
- A Dataflow run whose resolved sizing keeps any production-mirrored field (flag absent, step default set) while reading the AIS staging cohort logs one `cost hint:` warning, built by the pure `production_sizing_hint` (`log_production_sizing_hint` logs it). "Non-production" is the `pipe_ais_test_*` dataset prefix (`is_staging_source`), the only non-production target README § Source data targets names. VMS and AIS prod are production data, so they get no hint.
- `cross_version_ais.py` checks the tables it pins *from*, because its bindings read the pinned copies, whose names no longer show the cohort. It reads the bindings' `--runner` from the extras (`_extra_runner`) so DirectRunner runs get no hint. Production-baseline runs read production's inputs and get none.

**Emitted options** (capture harness, 32 lists, against `feat/shared-worker-cap`):
- Port visits (both CLIs, both steps), encounters (AIS and VMS, both steps) and the three cross-version binding steps gain `--no_use_public_ips --worker_machine_type=e2-highmem-4 --disk_size_gb=50`.
- pipe-gaps' runner calls gain `--machine_type=e2-custom-2-3072 --disk_size_gb=25` after the cap.
- pipe-segment's `segment_identity` gains `--worker_machine_type=e2-standard-4 --disk_size_gb=50`.
- The production-baseline binding's ais.py argv gains `--worker-machine-type e2-highmem-4 --disk-size-gb 50`.
- DirectRunner lists, pipe-segment's `segment` and `segment_info`, and the default cross-version ais.py argv are unchanged.

**Sections moved.** `src/dit/workflow.py` § (a3) (comment; `add_worker_sizing_args(parser, *, defaults, help_detail)` with `_describe_defaults`; new `STAGING_DATASET_PREFIX`, `is_staging_source`, `production_sizing_hint`, `log_production_sizing_hint`); `STEP_WORKER_SIZING` in `workflows/port_visits/ais.py` (+ `_source_tables_read`, per-step `args.worker_sizings`, `args.cli_worker_sizing`), `workflows/encounters/ais.py` (+ `resolve_step_sizings`, shared with `vms.py`), `workflows/pipe_segment/identity_match_key.py`; `DEFAULT_WORKER_SIZING` / `STEP_WORKER_SIZING` in `workflows/pipe_gaps/mode_equivalence.py` (shared with `outage_recovery.py`); `workflows/port_visits/cross_version_ais.py` (`_binding_sizings`, `_extra_runner`, hint, help); `tests/test_worker_ips_and_sizing.py` (118); `tests/test_max_num_workers.py` (pinned lists); CHANGELOG § 2026-10-23 `#### Changed`; README Features; `docs/conventions.md` § Runner-only Dataflow knobs; `docs/production-baseline-2026-10.md`.

### 2026-10-23 — Private worker IPs on every Dataflow job; optional worker sizing; production's sizing in production-baseline mode

**Trigger.** The composer-snapshot drift check (draft PR #86, PIPELINE-4700 spike) compared DIT's port-visits argv with production's. `gcloud dataflow jobs describe` then showed how the jobs actually ran: production on e2-highmem-4, 50 GB, private IPs; DIT's v4 CLI on Dataflow's defaults (n1-standard-1, 30 GB, **public** IPs); DIT's v5 CLI on gfw-common's (e2-standard-2, 25 GB, private). The owner decided two items on #86:
- **(4)** emit `--no_use_public_ips` for every DIT Dataflow run;
- **(2b + 2c)** mirror production's sizing in production-baseline mode, and add optional `--worker-machine-type` / `--disk-size-gb` flags, unset by default, everywhere else. (The "unset by default" half was superseded the same day: defaults now mirror production everywhere, see the entry above.)

**What the audit found.**
- **pipe-segment** already emitted `--no_use_public_ips` on all three steps, and `segment` hard-coded e2-standard-4 / 50 GB (production's `segment.segment` runs the same in core.ais.v3; so does `segment_identity_daily`, which DIT does not mirror).
- **pipe-gaps** goes through gfw-common, whose `Pipeline.default_options()` sets `use_public_ips: False` (checked at v0.10.0, v0.15.0, v0.20.0, v0.23.0). Beam's `PipelineOptions.from_dictionary` renders a `False` `use_public_ips` as `--no_use_public_ips` (`_FLAG_THAT_SETS_FALSE_VALUE`, checked in Beam 2.72.0). So pipe-gaps' jobs were private all along.
- **Port visits and encounters** emitted nothing, so their v4-CLI jobs got public IPs.

**Decisions.**
- **pipe-gaps: add nothing for IPs.** Its effective default is already private, and `dit.runners.dataflow`'s token parser could only add `no_use_public_ips=True`, the flag-name key Beam documents as discarded in an options mapping (and pipe-gaps' own README warns against). Instead a test pins that no option dit hands to gfw-common carries a public-IP key, and a second (skipped in the framework-only venv) checks gfw-common's default where it is installed.
- **Placement:** `--no_use_public_ips` right after `--subnetwork` (networking together); sizing right after `--max_num_workers`. pipe-segment keeps its existing positions.
- **Resolution, field by field, the more specific setting winning** (`resolve_worker_sizing(cli, default)`, pure): the flag, else the workflow's default (a pipe-segment step's, or the production target's), else nothing emitted. The same rule as #85's worker cap, minus the ceiling, which sizing has no use for.
- **`cross_version_ais.py` owns the sizing flags** instead of passing them through as extras: with `--baseline-production` it must know whether the user gave a value, and owning them validates them before anything is pinned. It forwards the resolved values to every binding as ais.py flags and drops any that reach `_ais_args_for_binding` from extras.
- **pipe-gaps sizing goes in as `--machine_type`** (Beam's alias of `--worker_machine_type`). gfw-common merges options by option name in a `ChainMap` over its defaults; the alias parses to the same `machine_type` key, so it replaces e2-standard-2 rather than sitting beside it, with argparse order deciding which wins.
- **Hand-written target values.** `ProductionTarget.worker_machine_type` / `disk_size_gb` cite the rendered snapshot `tests/render_dags/snapshots/core_ais_v5.py`, task `port_visits.detect_port_visits`, at composer origin/main 0a644da (from `PortVisitsConfig.worker_machine_type` and `DataflowConfig.disk_size_gb`). Reading them from composer as data stays PIPELINE-4700's question.
- **Output must not depend on machine type or disk.** They are runner-only and in no cache key; stated in `docs/conventions.md` § Runner-only Dataflow knobs.

**Emitted options.** The capture harness #85 used, extended to 32 option lists: both port-visits CLIs and runners, encounters AIS and VMS on both runners, the three pipe-segment steps on both runners, every pipe-gaps runner call of both workflows, and `cross_version_ais.py`'s binding argv and the options those bindings emit, in default and production-baseline mode. Against `feat/shared-worker-cap`, 12 Dataflow lists gain exactly `--no_use_public_ips` after `--subnetwork`; the production-baseline binding also gains `--worker-machine-type e2-highmem-4 --disk-size-gb 50`, and so `--worker_machine_type=e2-highmem-4 --disk_size_gb=50`. Everything else is byte-identical. #85's two position-pinning tests gained the flag.

**Stacked on #85** (`feat/shared-worker-cap`), whose `dit.workflow` § (a2) helpers this extends; rebase onto main after #85 merges.

**Sections moved.** `src/dit/workflow.py` (module docstring; `_int_at_least`, which `_positive_int` now delegates to; new § (a3): `NO_PUBLIC_IPS_OPTION`, `WorkerSizing`, `UNSET_WORKER_SIZING`, the two argparse types, `add_worker_sizing_args`, `worker_sizing_from_args`, `resolve_worker_sizing`, `worker_sizing_options`, `worker_sizing_argv`, `describe_worker_sizing`, `log_worker_sizings`); `workflows/port_visits/ais.py` (docstring, `_worker_sizing`, `_dataflow_pipeline_options`, `parse_args`, `main`, cache-key docstring); `workflows/port_visits/cross_version_ais.py` (docstring, `ProductionTarget`, `PRODUCTION_TARGETS`, `parse_args`, `_ais_args_for_binding`, `_run_binding`, `main`); `workflows/encounters/{ais,vms}.py` (`ENCOUNTERS_SIZING_HELP`, `_pipeline_options`, `parse_args`, `run`); `workflows/pipe_gaps/{mode_equivalence,outage_recovery}.py` (worker-IP note, `GFW_COMMON_MACHINE_TYPE_OPTION`, `_make_config`, `_build_pipeline_for`, `_run_pipeline`, `parse_args`, `main`); `workflows/pipe_segment/identity_match_key.py` (`STEP_WORKER_SIZING`, `_step_worker_sizing`, the three argv builders, `parse_args`, `_run_binding`, `main`); new `tests/test_worker_ips_and_sizing.py` (80); `tests/test_max_num_workers.py` (two pinned lists); `docs/conventions.md` (§ Prod-infra boundary, new § Runner-only Dataflow knobs); `docs/production-baseline-2026-10.md` (step 3, target); README Features; CHANGELOG § 2026-10-23.

### 2026-10-23 — Port visits' named-anchorages default synced to production v5 (`named_anchorages_v20260302`; PIPELINE-4700 example)

**Trigger.** The composer-snapshot comparison (draft PR #86, PIPELINE-4700 spike) found that production v5's step 1 reads `global-fishing-watch.anchorages.named_anchorages_v20260302` (`dags/core/ais/v5.py`, and `dags/core/vms/v5/config.py`), while DIT defaulted to `world-fishing-827.anchorages.named_anchorages_v20240117`, the latest version when the port-visits workflow was written. Production v3 still reads v20240117 (from `global-fishing-watch`). The owner's call on #86 item 6: it is a sync / drift question, so (a) sync now, and (b) track the automation (warnings when sources differ, a sync mechanism) under [PIPELINE-4700](https://globalfishingwatch.atlassian.net/browse/PIPELINE-4700), where this bump is recorded as the worked example.

**Decision.** Bump `DEFAULT_NAMED_ANCHORAGES` in `workflows/port_visits/ais.py`, its only home: no other workflow, test fixture or doc held the value (`cross_version_ais.py` takes `ais.py`'s default, and the tests use their own fixture tables). The constant is now a literal FQN, since the table is in another project. Checked with free `bq show` reads: 172,123 rows (old: 166,497), US, unpartitioned, the same 19 fields in a different column order.

**Consequences recorded rather than worked around.**
- Step 1's cache key contains the table, so the first step-1 run after the bump misses the cache. Expected; `--steps port_visits` runs (incl. production-baseline mode) do not read it.
- `automated-testing@`'s read access to `global-fishing-watch.anchorages` is unverified (its access to `global-fishing-watch.pipe_ais_v3_published` is verified). Not probed with another identity, by the working rule. A step-1 read failure under that identity points at an IAM grant; the old table stays reachable through `--named-anchorages`.
- The table is a production reference input that no cohort mirrors, like encounters' spatial measures; README § Source data targets now lists such reference tables, so the next drift is discoverable.

**Sections moved.** `workflows/port_visits/ais.py` (`DEFAULT_NAMED_ANCHORAGES` and its citation, `--named-anchorages` help); `tests/test_port_visits_ais.py` (+1); README § Source data targets (new "Reference tables" paragraph); CHANGELOG § 2026-10-23 `#### Changed`.

### 2026-10-23 — Docs reconciliation: README is the status source, plan.md the design record

**Problem.** Status lived in two places and they disagreed. `docs/plan.md` § Status at a glance (2026-05-15) and § Next steps (2026-05-22) still listed run-cache M5/M6 as in flight, Phase 3 as pending, and Runtime & CI as "designed; implementation pending". All have landed. README § Roadmap was current, yet called plan.md's list "the canonical detailed version". Some code comments were stale too: the run cache was described as pipe-gaps-only and its BigQuery functions as raising `NotImplementedError`.

**Decision.** README § Roadmap is the single status source; plan.md is the design record and points there. Owner decision the same day, "wrapping up port visits on DIT for now", defers three port-visits items:
- VMS port-visits and AIS-full;
- comparing step 1 and step 2 outputs in one run;
- the core AIS v3 production-baseline target.

**What changed.**
- `docs/plan.md`: § Status at a glance becomes a pointer. § Next steps keeps its 2026-05-22 numbering, because `llm-pr-gating.md`, `run-cache.md`, `run-cache-impl.md` and `pr-triggers-2026-06.md` cite items by number, but records design intent only.
- `docs/plan.md`, temp dataset: "Upstream PR pending" is reversed. The 2026-10-22 decision is a test-only overlay, never upstreamed.
- `docs/plan.md`, Open items: four flipped to resolved.
  - `table-check` has been in `requirements.txt` since 2026-05-15.
  - The `--temp_dataset` item follows the overlay decision.
  - The laptop runtime gave way to Cloud Build.
  - Pipe-gaps uses `make_job_name` (#10) and `_dit_run_labels` (#30). Port-visits' per-job labels (`dit_repo`, `dit_step`, `dit_experiment_id`, `dit_mode`, iteration, slice) are still port-visits-only; cleanup does not need them.
- README Roadmap 7a records the PIPELINE-4690 Dataflow runs: staging smoke, staging cross-version, September, Q3, the September three-way with v4.6.4, and determinism.
- README Roadmap item 6 lists the deferrals.
- 7c and `docs/production-baseline-2026-10.md` record the first live production-baseline run (Cloud Build `7781dd48`, added by the main session), and CHANGELOG gains a `Verified` entry for it. The 7c follow-ups gain "derive inputs from what production actually read". That is the owner's same-lineage principle, recorded on PIPELINE-4700.
- `workflows/README.md`: the table had four of the nine workflows; it now has all nine. The 2026-05-29 `dit.phases` deferral gains a note that its revisit conditions are met: encounters' bf/bfd/bftruncate slicing is identical to port-visits' (compared function by function), and `identity_match_key.py` is a third cross-version wrapper. Planned order: `dit.cross_version`, run scaffolding, `dit.phases` (date slicing only), `dit.cohorts`. Nothing is extracted.
- `docs/pr-triggers-2026-06.md`: T1 and T2 marked landed (#70, #71). Their Plan-changelog entries are dated 2026-06-11, but the squash-merge commits are dated 2026-07-30.
- `docs/pr-triggers-2026-06.md`, tag timing: the conflict is noted, not resolved. That doc says "tag first"; README's last roadmap item says tag after PR triggers. The order is the owner's decision.
- Comment-only: `src/dit/workflow.py` (module docstring, `add_infra_args`, § (b2), `resolve_run_context`'s `resolve_digest` note, the `TODO(M5)` on `dataflow_job_ids`) and the `src/dit/cache.py` module docstring.

**Sections moved.** `docs/plan.md` (Context decisions, § Status, Phase 1/2 status lines, Phase 3 extraction decision, cross-version "does NOT include", Runtime & CI heading, § Next steps, § Open items); README § Features (run cache, cleanup control plane), § Roadmap (intro, table header, row 2, items 6 and 7a, closing note); `workflows/README.md`; `docs/pr-triggers-2026-06.md` header, T1, T2; `src/dit/workflow.py`, `src/dit/cache.py` (comments only); README items 7c; `docs/production-baseline-2026-10.md` (Status, § First live run). CHANGELOG gets a `Verified` entry only, for the live run and the determinism check; no code changes.

### 2026-10-23 — Composer render snapshots as data: `dit.composer` (PIPELINE-4700 spike)

**Problem.** DIT hand-copies production's argv, tables and image pins into its workflows, and nothing tells it when they go stale (the pipe-anchorages v5 CLI drift, PIPELINE-4699). PIPELINE-4700 asks how DIT stays in sync. The working agreement rules out importing composer, and rendering DAGs ourselves would need airflow and composer's packages.

**Data source.** composer-dags-production keeps one generated, CI-checked render snapshot per DAG (`tests/render_dags/snapshots/*.py`), each a single literal `rendered_dag = {...}` holding one run's tasks with image, cmds and full argv.
- `dit.composer` reads it with `git show <commit>:<path>` (never checkout, so composer's working tree is untouched) and `ast.literal_eval` (never executes the file).
- All 260 snapshots at composer 0a644da parse, in about 1.7 s.
- Stdlib only, in the style of `dit.production`.

**Design points.**
- **Dates to placeholders.** `{start_date}` / `{end_date}` (last day) / `{end_date_exclusive}` / `{execution_date}` (only where it differs from the start), each with a `_nodash` form. A date that fits several is reported, not guessed. In a one-day interval (135 of 260 snapshots, including daily `core_ais_v5`) every run date is ambiguous, so only multi-day snapshots settle conventions. The backfill confirms port visits: step 1 runs start to end minus one day, step 2 runs 2012-01-01 to end minus one day, and job names end in the start date.
- **argv order is not CI-verified.** composer's `assert_dicts` sorts lists, so `parse_argv`'s `--k v` pairing relies on the files being generated, not edited.
- **Port-visits logic stays out of the library.** It lives in `workflows/port_visits/composer_drift.py`, as a read-only check with exit 1 on drift. DIT is configured as `--baseline-production` configures it, so a differing value is a real difference. Expected differences are listed apart:
  - `DIT_OWNED_FLAGS`: outputs, identity, placement, labels, job names, worker cap, `--temp_dataset`;
  - `ACCEPTED_DIFFERENCES`, each with its reason;
  - `EQUIVALENT_VALUES` for spellings that mean the same.
- **The target maps to the daily snapshot `core_ais_v5`.** The brief named `core_ais_v5_backfill`, but `ProductionTarget`'s job-name prefix is the daily DAG's; the backfill is a separate DAG with its own job names.

**Findings.**
- `ProductionTarget("ais-v5-datalake")`: all nine fields match the daily snapshot. Against the backfill, only the job-name prefix differs, as expected.
- v4 argv: the commands are the same. `--runner` is spelled differently (`DataflowRunner` against `dataflow`). Five flags are production-only: `--disk_size_gb`, `--worker_machine_type`, `--dataflow_service_options`, `--network`, `--no_use_public_ips`. Step 1 also differs in its two input tables, which `ProductionTarget` lacks.
- Versions: production pins pipe-anchorages v4.6.4, as DIT does. DIT's pipe-events v4.2.17 and pipe-gaps v0.10.0 are behind `core.ais.v3` (v5.0.0, v0.10.3) and `core.ais.v5` (v8.0.1 with renamed commands, v0.17.0 with `raw-gaps`).
- The survey's v6.2.0 / v0.12.0 for v5 were stale: v5's pins between 2026-08-21 and September.

**Owner decisions (2026-10-23, on PR #86), applied by the check.**
- The two runner spellings are equal; DIT keeps `DataflowRunner`.
- Lineage stays off in DIT, on purpose, so DIT's tables never enter production's lineage graph. `--dataflow_service_options` is an accepted difference.
- `--network` is an accepted difference: DIT's `--subnetwork` determines it.
- `DIT_OWNED_FLAGS` is approved.
- Still reported, because they are being implemented on a separate PR and not here: machine type and disk (production-like sizing in production-baseline mode, plus optional flags) and `--no_use_public_ips` (on every DIT Dataflow run).
- Named anchorages: bump DIT's default to production's v20260302 (not in this PR) and automate source and version drift detection.
- **The lineage principle:** a comparison against production must match production's lineage. In the long term, DIT discovers the inputs production actually read and pins exactly those, instead of configuring source tables. Production's port-visits query jobs in GFW's BigQuery job metadata carry composer's labels, and their `referenced_tables` and `creation_time` give the inputs and read times. Evidence is in the Jira PIPELINE-4700 comment of 2026-10-23; the doc's § 5b and § 7 item 7 hold the summary and caveats.
- `dit composer-dag` now also catches `KeyError` (a snapshot missing a required key), as `composer_drift.main` does (Copilot review).

**Public-repo constraint.** No composer content is committed. Tests use synthetic fixtures, the doc summarises, and `composer_drift.py`'s output (which prints production infra values) is for local reading only. Any future checked-in params file needs an allow-list for the same reason.

**Next step proposed:** a version- and source-drift check for every workflow (image tags, command names and default input tables against the snapshots), together with the named-anchorages bump, before any `params/<pipeline>.yaml`. Lineage-based input discovery is the direction for production-baseline runs. Full list in the doc's § 7.

**Sections moved.**
- New: `src/dit/composer.py`, `workflows/port_visits/composer_drift.py`, `docs/composer-snapshots-2026-10.md`, `tests/test_composer.py`, `tests/test_port_visits_composer_drift.py` (57 tests; suite 661 → 718).
- `src/dit/cli.py`: `composer-dag` subcommand.
- `docs/plan.md`: Phase 4 status row and vision paragraph.
- README: Features and Roadmap 7b. `workflows/README.md`: a note on the drift check. CHANGELOG 2026-10-23.

### 2026-10-23 — Shared Dataflow worker cap (`--max-num-workers`) on every Dataflow workflow, with a global ceiling (PIPELINE-4701)

Follow-up to point 5(a) of the 2026-10-22 pipe-anchorages v5 entry: `world-fishing-827` also runs production Dataflow, so the cap had to become one knob, not two hand-written flags.

**What the audit found.** Not every "uncapped" workflow really was uncapped:
- **pipe-gaps** (both workflows) submits in-process, and gfw-common's `Pipeline.default_options()` sets `max_num_workers: 100`. Checked at v0.10.0, v0.17.0 and v0.23.0, which covers what pipe-gaps' `~=0.10` pin can resolve to. So those runs were capped at 100 all along, by a library default nobody in dit chose.
- **pipe-segment** hard-coded `--max_num_workers` 50 / 50 / 20 for `segment` / `segment_identity` / `segment_info`, with no flag.
- **pipe-events** runs BigQuery SQL, not Dataflow; it is out of scope.

**Owner decisions (PR #85).** Production caps were read from composer-dags-production `origin/main` 0a644da rendered snapshots:
- **pipe-gaps default 50**, production's daily detect cap (core.ais.v3, core.ais.v5, core.ais.testing.detect_gaps.daily; 100 in core.vms.v5.daily, 200 in core.ais.v5.backfill). This deliberately lowers the implicit 100.
- **A global ceiling is wanted**, but it must not block an explicit override. The owner's rule is the common override logic: the more specific setting always wins.
- **pipe-segment** follows from that rule: an explicit flag replaces all three step caps, and the ceiling lowers each step's default. Production's `segment` and `segment_identity_daily` run with 50, matching dit; production passes no Dataflow options to `segment_info`, so its 20 is dit's own.
- **Encounters stays at 50**, matching the AIS DAGs; core.vms.v5.daily runs 400, tracked in PIPELINE-4706. Port visits keeps 4 (production: 100, 250 in the v5 backfill, 400 on VMS v5).

**Design.**
- **Precedence, in one pure function** (`resolve_max_num_workers(cli, ceiling, default) -> WorkerCap(workers, source)`):
  1. the explicit flag, even above the ceiling;
  2. else `min(default, DIT_MAX_NUM_WORKERS_CEILING)` when the env var is set; with no default of its own, the ceiling is the cap;
  3. else the default.

  `worker_cap(cli, *, default)` adds the env read (`max_num_workers_ceiling`, validated like the flag), and workflows call it in `parse_args`. pipe-segment calls it once per step into `args.worker_caps`; the others set `args.worker_cap` and the effective `args.max_num_workers`. The flag therefore parses to `None` when absent, so an explicit value is distinguishable from the default. `log_worker_caps` logs the result and its source once per run.
- **Validation:** `max_num_workers_type` raises `SystemExit` like `validate_experiment_id`, so a bad value fails at parse time. That kept port visits' existing `>= 1` test unchanged, and the check moved out of its `main()`. `cross_version_ais.py` validates the ceiling before pinning: its bindings inherit the environment (`env={**os.environ}`), so a bad value would otherwise surface only after the copies.
- **Emission** is `*max_num_workers_options(...)` in the place each literal used to be, so the option order is unchanged.
- **pipe-gaps' in-process path** passes the token as the runner's `args`. The runner signature stays the plan's contract. `_parse_args` turns the token into an option, `_build_pipeline_for` merges it into `unknown_parsed_args`, and that overrides gfw-common's 100. The value reaches gfw-common as a string, which is safe: gfw-common builds options with `PipelineOptions.from_dictionary` in every tag from v0.10.0 to v0.23.0, and the raw options have no other reader. `from_dictionary` emits `--max_num_workers=<value>`, which Beam parses with `type=int` (checked in Beam 2.77.0). The cap must also join `runner_only_attrs`, because gfw-common's `from_namespace` is `cls(**vars(ns))` and a stray attribute crashes `DetectGapsConfig`. A test checks both through the real runner with stubbed Beam, gfw-common and pipe_gaps.
- **Emitted options:** a capture harness over all 18 option lists diffed against `origin/main`. They cover both port-visits CLIs and runners, encounters AIS and VMS, the three pipe-segment steps, and both pipe-gaps runner calls. The only change is pipe-gaps' two runner calls gaining `--max_num_workers=50`. Tests pin the cap's value and position.
- **Cache keys:** the cap is runner-only. No `canonical_params_dict` reads it, with or without a ceiling; tested for every mode of port visits and both pipe-gaps workflows.
- **Tests:** `tests/conftest.py` clears the ceiling for every test, so a developer's environment cannot change results. The full suite also passes with `DIT_MAX_NUM_WORKERS_CEILING=2` exported.
- **Cloud Build does not carry the ceiling.** `cloudbuild-dit.yaml`'s build step sets only `DIT_PIPELINE_COMMIT`, `DIT_UNREVIEWED` and `DIT_CLOUD_MODE`, and a build never sees the submitter's shell. Cloud runs pass `--max-num-workers` in `ARGS`. Wiring the ceiling through needs a `_MAX_NUM_WORKERS_CEILING` substitution, an `env:` entry and the Makefile pass-through. That is a follow-up, deliberately not done here, because the yaml is shared runtime.

**Sections moved.** `src/dit/workflow.py` (module docstring, new § (a2)); `workflows/port_visits/{ais,cross_version_ais}.py`; `workflows/encounters/{ais,vms}.py`; `workflows/pipe_gaps/{mode_equivalence,outage_recovery}.py` (`DEFAULT_MAX_NUM_WORKERS`, `MAX_NUM_WORKERS_HELP_DETAIL`, `_make_config`, `_build_pipeline_for`, `_run_pipeline`, `base_cfg`, `parse_args`, `main`); `workflows/pipe_segment/identity_match_key.py` (`STEP_MAX_NUM_WORKERS`, `_step_max_num_workers`, the three argv builders, `parse_args`, `_run_binding`, `main`); new `tests/test_max_num_workers.py` (106) and `tests/conftest.py`; `.envrc.example`; `docs/conventions.md` § Prod-infra boundary; README Features; CHANGELOG § 2026-10-23 `#### Changed`.

### 2026-10-23 — Production baseline: candidate vs production's own output (PIPELINE-4703)

A third comparison shape next to mode equivalence and cross-version. The bindings run on exactly what production read, and their output is diffed against what production wrote, without re-running production. The owner decided four points:
- the target is the AIS v5 datalake;
- the run covers full history;
- it may use up to 100 workers;
- it is a flag on `cross_version_ais.py`, not a new workflow.

There is no separate self-check run of production's code.

**Why time-travel views.** The pins must sit at two moments in the past: when production read its inputs, and when it finished writing.
- Copies pin only "now".
- Snapshots are blocked across organisations and by the missing `deleteSnapshot` on `tech_great_expectations`.
- `FOR SYSTEM_TIME AS OF` views pin a past moment and copy nothing. Verified across orgs; one month of production `port_visits` through time travel prunes like a plain read.

The cost is a hard deadline: `global-fishing-watch.pipe_ais_v3_published` keeps 48 h, so a run is time-boxed to production's job start + 48 h. `IF NOT EXISTS` is deliberate here, unlike for copies: the name holds source, window and `as_of`, so the definition is fixed by the name. That is also why `as_of` must be whole seconds, the precision of the stamp.

**Why the Dataflow job, not table metadata, gives the times.** Production's step calls `update_table` (description and `lastModifiedTime`) on its output at job start, before `pipeline.run()`. Only the job's `Done` time marks a finished write.
- T0 is the job's creation time and pins the inputs. T1 is its `Done` time and pins the output.
- Retries reuse the job name, so the run takes the latest `Done` job.
- An input modified in (T0, T1] makes T0 ambiguous, so the run refuses. Only the latest modification is visible, a documented gap.

**Run shape is enforced, not suggested.** Production does one full recompute over 2012..D with `WRITE_TRUNCATE`, and open visits take `end_timestamp` and confidence from D. So `--steps`, `--modes`, `--start` and `--end` must match. To tell a typed value from a default, those four flags default to `None` and `_RUN_SHAPE_DEFAULTS` fills them after `_apply_production_mode`. A first cut compared values with their defaults and silently replaced an explicit `--start 2020-01-01`; the tests caught it.

**Target spec is hand-written** (`ProductionTarget`, from composer-dags-production 0a644da). Reading it from composer as data is PIPELINE-4700's question. The target's inputs differ from the 2026-07..09 run's v3 sources: the thinned table and `segs_activity` come from `gfw-int-ais-datalake`, per `dags/core/ais/v5.py`. The production output's schema matched DIT's v4.6.4 and PR outputs field for field (22 fields, same partitioning and clustering).

**Workflow-side workarounds: none.** The production run is found through Dataflow metadata, not through a pipeline-contract item. table-check's duplicate-key inflation (`_l2` re-joins on the key only) stays upstream; the doc carries the SQL breakdown as a runbook instead.

**Sections moved (this commit).**
- New `src/dit/production.py` and `docs/production-baseline-2026-10.md`.
- `src/dit/bq.py`: time-travel view section, plus `require_pinned_source` accepting view pins.
- `workflows/port_visits/cross_version_ais.py`: `ProductionTarget` / `PRODUCTION_TARGETS`, five flags, `_apply_production_mode`, `_RUN_SHAPE_DEFAULTS`, `_pin_production` + `_pin`, `_run_production_diffs`, docstring.
- Tests: `tests/test_production.py`, plus additions to `tests/test_bq.py` and `tests/test_port_visits_cross_version_ais.py` (+37; 624 → 661 after merging #82).
- README Features, Source data targets and Roadmap 7c; CHANGELOG 2026-10-23.

**Sections NOT moved.** No live run. The first is PIPELINE-4690's PR #176 against production's run, gated on the owner's go-ahead (≤100 workers, `--pin-max-gb 1300`, inside the 48 h window). The Cloud Build identity is verified: a `--dry-run` in Cloud Build (`947240a8`, as `automated-testing@`, dit at this branch) listed production's job, read the three datasets' metadata and dry-ran all four time-travel reads, with the same estimates as the operator's run. That leaves view creation (already proven for copies) and Dataflow reading through the views. The four tables are rewritten in place, not recreated (created 2025-07 to 2026-07, modified daily), so production's daily runs do not break the time travel.

### 2026-10-22 — `--no-cache`: the run cache and determinism checks

**Problem.** Planning the PIPELINE-4690 September run turned up a conflict. The plan included a determinism re-run on the same pinned inputs, but such a rerun has the same cache key as the first run, so `run_with_cache` returns the first run's table and the check compares a table with itself.

The workaround I first proposed was two concurrent bindings of the same ref, which both miss the cache. The owner asked whether that is a race to prevent. It is: the bindings don't collide (plain INSERTs, separate suffixes and run ids; lookups take the newest row by `started_at`), but a binding that starts after the other has written its row hits the cache and passes vacuously, and the wrapper's verdict cannot tell. A check whose value is catching problems must not depend on timing.

**Decision.** Add a bypass:
- `dit.workflow.add_no_cache_arg` + `run_with_cache(use_cache=...)`, wired into all three run-cache consumers (the third consumer makes a shared helper due).
- The run is still recorded: `dit_runs` is also the cleanup registry for `cancel_run`, so skipping the write would orphan tables. As the newest row for its key, it is what later lookups return.
- `cross_version_ais.py` forwards `--no-cache` through its pass-through extras, with no wrapper code change.

Recorded in `docs/run-cache.md` § known limitations: the cache presumes the pipeline is deterministic, and a nondeterministic pipeline makes it unsound.

**Sections moved.** `src/dit/workflow.py` § (d); the three workflows' parsers and `_run_with_cache` adapters; `tests/test_workflow.py`, `tests/test_port_visits_ais.py` (+ `no_cache` on three test namespaces); `docs/run-cache.md`; README Features (run cache) and § Source data targets (legacy sharded `raw_port_events` row); CHANGELOG.

### 2026-10-22 — `--steps` on the port-visits workflows (explicit step selection)

**Problem.** Both port-visits workflows always ran both steps. The only way to skip step 1 was the implicit hint `--thinned-message-table`. Step 1 could not run alone, and its output was never compared.

**Owner decision.** The owner's long-term picture is separate workflows per stage. Workflow configuration is still too verbose to make that cheap before the planned refactor, and configurable workflows stay useful after it. So: reuse the existing workflows, with a `--steps` flag.

**Design.**
- **Step names** follow DIT's standard `thin_port_messages` / `port_visits` (owner: the BQ table is `raw_port_events`, but the step is `thin_port_messages`).
- **Comparison.** A run compares its last selected step's output, so the cache's one comparison table per mode still holds and default runs are unchanged. Comparing step 1's output inside a both-steps run would need the cache to return two tables per mode; not done.
- **Step 1 key:** `(identifier, timestamp)`, the owner's choice. It is not proven unique (two messages of one segment in one second), but it is good enough for QA. Unique in all three modes of the 2026-10-22 staging smoke (333,367 rows each).
- **Input-table rules.** `validate_steps` (shared with the wrapper) rejects step 2 alone without `--thinned-message-table`, and the table alongside step 1. That breaks the old implicit invocation on purpose.
- **Cache key.** Step-aware like the modes: each source only when a selected step reads it; `steps` only for subsets. Default keys are byte-identical (test-pinned).
- **Pinning.** The wrapper's `_pin_specs` becomes the per-step rule, replacing the thinned-table special case from the pinning change.
- **Parser.** `dit.workflow.parse_choice_list` generalises `parse_modes` so `--steps` errors name `--steps`.

**Sections moved.** `workflows/port_visits/ais.py` (docstring, `STEP_*`, `THIN_COMPARE_KEYS`, `COMPARE_KEYS_BY_STEP`, `validate_steps`, `_output_table`, `_run_slice`, `canonical_params_dict`, `_run_with_cache`, `compare_all`, `--steps`); `workflows/port_visits/cross_version_ais.py` (`--steps`, `_pin_specs`, `_PinnedSources`, `_ais_args_for_binding`, diffs); `src/dit/workflow.py`; new `tests/test_port_visits_steps.py`; `docs/plan.md` § port-visits; `docs/pipeline-contract.md` § step-skipping; README Features; CHANGELOG.

### 2026-10-22 — Source pinning by copy (`dit.bq.pin_source_into_experiment`); `cross_version_ais.py` first consumer

**Problem.** Snapshot pinning was blocked twice over, and has never worked since the June canonical-dataset migration:
- BigQuery refuses snapshots across organisations;
- a snapshot with an expiration needs `bigquery.tables.deleteSnapshot` (Data Owner / Admin only). Neither `automated-testing@` nor operator accounts have it on `tech_great_expectations`. The two attempts since the migration, 2026-06-05 and 06-08, were both denied, and Cloud Build `5153fd50` hit it again.

The owner ruled out real snapshots until dit has a GCP project in the right org. Interim candidates were pinned time-travel views, a last-modified-time guard, or blind trust.

**Decision: copy at run start.** The owner confirmed that pinning at run start is sufficient; no workflow needs a pin in the past. A copy needs no time travel. That matters, because time travel loses partition pruning on tables modified inside their window: a dry run of one day of prod `messages_positions` estimates 470.9 GB through `FOR SYSTEM_TIME AS OF` vs 15.5 GB without. That rules out pinned views over daily-rebuilt prod tables. Verified live on 2026-10-22, staging and empty probe copies:
- **`CREATE TABLE … LIKE <src> AS SELECT`** keeps partitioning, clustering and `require_partition_filter` across organisations (the owner checked a cross-org `LIKE` independently).
- **Overrides:** `labels=` *replaces* inherited labels and `description=` replaces the source's. Without them a copy carries e.g. "Created by pipe-research" and prod labels. `partition_expiration_days=NULL` clears prod `messages_positions`' 365-day partition expiration and is accepted on unpartitioned sources.
- **Dry runs:** a dry run of the DDL reports bytes. `WHERE TRUE` on a require-partition-filter source fails at the dry run.
- **Pruning:** a `DATE(col)` window prunes exactly like a timestamp range.

**Design points (owner-agreed).**
- **Name:** window and pin stamp in the name. The stamp is needed because tables without a window still change (`segs_activity`). No `IF NOT EXISTS`.
- **Metadata:** labels plus a description that names the copy job (`job_id` chosen up front, so `job_retry=None`).
- **Default:** `WHERE TRUE`.
- **Cost guard:** 1 TB per copy, checked by a dry run and enforced as `maximum_bytes_billed`. It is per copy, not per run.
- **Wrapper flags:** `--pin-source-at` removed; `--reuse-pin <stamp>` added.

Choices made while wiring `cross_version_ais.py`:
- The wrapper owns `--start` / `--end`, because the window must cover every date a binding reads. Both pipe-anchorages CLIs read `messages_positions` by `DATE(timestamp)` over exactly the run's dates, and `segment_info` / `segs_activity` whole. The pinned record carries the dates, so bindings cannot run outside the copies.
- With `--thinned-message-table`, `messages_positions` is not pinned. Step 1 is skipped, and a prod month is 3.65 TB, over the cap. That is the PIPELINE-4690 September shape.
- Per-table source flags, so production sources outside any stem can be pinned at all.

**Not done.** The last-modified guard (owner: not now). `cross_version_fishing.py`, `identity_match_key.py` and `outage_recovery.py` still snapshot. Pinned views stay available for small or static sources but have no helper. `automated-testing@` reading `gfw-int-pipe-v3` / `pipe_ais_v3_published` is still unverified. `_experiment_table_fqn` now builds the names for all three `*_into_experiment` helpers (third consumer).

**Sections moved.** `src/dit/bq.py` (new pin section, `_experiment_table_fqn`); `workflows/port_visits/cross_version_ais.py`; `tests/test_bq.py` (+14), `tests/test_port_visits_cross_version_ais.py` (rewritten, 19), `tests/test_modes_flag.py`, `tests/test_port_visits_v5_cli.py`; working agreement on `tech_great_expectations` (above); `docs/plan.md` § `dit.bq` contract + cross-version section; `docs/snapshot-edge-cases-2026-06.md` (update note); `docs/architecture.md` § 3b; README (Features, Source data targets, Scenario D, Roadmap); CHANGELOG.

### 2026-10-22 — `dit run` could not load dataclass workflows; first port-visits `make dit-cloud` attempt

The first `make dit-cloud` cross-version run for port visits (build `d147efc5-9564-40e7-bf14-b108a01f6704`, PIPELINE-4690 dress rehearsal before the 2026-09 prod run) got through the ditbox install, including `BEAM_VERSION=2.76.0` and an editable pipe-anchorages install, then failed when `dit run` loaded `cross_version_ais.py`. `dit run` executes the workflow file via `spec_from_file_location` without registering it in `sys.modules`; `@dataclasses.dataclass` with string annotations looks the class's module up there and gets `None`. Affected: `cross_version_ais.py` (since its M5 dataclass, 2026-06-10), `cross_version_fishing.py`, `identity_match_key.py`; so the README's documented `dit run workflows/port_visits/cross_version_ais.py` has not worked since June. Tests import workflows as packages, which registers them, so nothing caught it. Fix: `dit.cli._exec_workflow_module` registers the module only while it executes and restores any same-named module, keeping cloudpickle's pickle-by-value behaviour for workflow-defined objects. Lesson: a workflow test should go through the same loader as `dit run`. **Sections moved.** `src/dit/cli.py`; new `tests/test_cli_run_loader.py`; CHANGELOG `Fixed`.

`make dit-cloud` notes from the same attempt: run it as the operator's own account (`CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=`); pass `BEAM_VERSION` matching the pipeline commit (2.76.0 for pipe-anchorages main; the 2.69.0 default is the v4.6.4 pin and conflicts with `apache-beam~=2.76`); point `PROJECTS` at a fresh clone so untracked local files are not uploaded; give `cross_version_ais.py` `--pipeline-dir /workspace`.

### 2026-10-22 — Overlay patch missed a read; self-check now counts every read

The first v5 staging smoke (run `89744c79850f`, candidate image `-temp-dataset-21aed7a5`) failed in all three modes at the first job. `port_state_transitions/main.py` has two BigQuery reads: `ReadMessages` (source) and `ReadNamedAnchorages` (side input). Patch `21aed7a5` covered only the first, so Beam created `beam_temp_dataset_<hex>` for the second and `automated-testing@` was denied `bigquery.datasets.create`. The old self-check only asserted that each pipeline imports the helper, which a half-patched file passes. Patch `905dc761` covers all three reads (2 in port-state-transitions, 1 in port-visits). `verify_overlay.py` now requires every `ReadFromBigQuery.from_query` in both modules to pass `**temp_dataset_kwargs()`, with the expected read count per module, and was confirmed to fail on the broken image. Images rebuilt and pushed:
- baseline: `gcr.io/world-fishing-827/dit/pipe-anchorages:main-b36aed6-temp-dataset-905dc761` @ `sha256:31e39bead44142e683f8cf9d54f5a06d8e288ee2ce87e96e1cde3253de2185c8`
- candidate: `gcr.io/world-fishing-827/dit/pipe-anchorages:pipeline-4690-14b4be8-temp-dataset-905dc761` @ `sha256:9dd605712c24bbdcb720493dc426c0ac6888929beba0ffc501feb96f3db4c9cb`

The same run confirmed two things the 2026-10-22 entries below left open: Dataflow staging uploads under `gs://pipe-temp-us-central-ttl7/dit/` succeed, and workers pull the overlay image from `gcr.io/world-fishing-827/dit/` (jobs reached the BigQuery read). The image-digest lookup for the run cache fails under the default `dq-monitoring@` gcloud identity and falls back to the tag, as designed. **Sections moved.** `docker/overlays/pipe-anchorages-temp-dataset/` (patch, `verify_overlay.py`, README image table); CHANGELOG `Fixed`. The `21aed7a5` image list in the v5 CLI entry below is superseded.

### 2026-10-22 — port-visits docker calls mount the `gcp` credentials volume

Found while preparing the first PIPELINE-4690 staging smoke (`--pipeline-cli v5` with the overlay image). `_docker_run_kwargs` in `workflows/port_visits/ais.py` passed no `volumes`, so a published-image `docker run` started without credentials. Earlier laptop port-visits runs all used `--build-from-source`, whose compose service mounts `gcp:/root/.config/` itself, so the gap never showed. The v5 overlay is a published image by construction, so it could not run from the laptop. Fix: `GCP_VOLUME` on every call, the spec encounters, pipe-events and pipe-segment already use; `dit.runners.docker` still drops it in cloud mode. A new test pins the mount for both CLIs and both docker paths. CHANGELOG § 2026-10-22 gains a `Fixed` entry. Lesson: a workflow test should assert the credentials mount, not only the argv.

### 2026-10-22 — All Dataflow GCS paths under `gs://<bucket>/dit/` (`dit.dataflow_paths`)

Follow-up to the prod-impact review below. dit's default bucket `pipe-temp-us-central-ttl7` is production's Dataflow bucket too, and dit wrote under exactly production's `dataflow_temp/` and `dataflow_staging/` prefixes. The owner chose a `dit/` prefix over a separate bucket. It needs no new permissions, since the service account's write access is bucket-wide. It makes dit's objects separable for inspection, cleanup and cost attribution.

**Shape.** One import-light module, `dit.dataflow_paths` (`GCS_PREFIX = "dit"`, `dataflow_temp_location(bucket)`, `dataflow_staging_location(bucket)`). It is the only place these paths are built. Consumers:
- `dit.runners.dataflow`, which serves the in-process pipe-gaps workflows;
- `port_visits/ais.py`;
- `encounters/ais.py`, which `vms.py` reuses;
- `pipe_segment/identity_match_key.py`.

pipe-segment hard-coded the bucket and now goes through `dit.workflow.DEFAULT_DATAFLOW_TEMP_BUCKET`, so it honours `DIT_DATAFLOW_TEMP_BUCKET` like the others. That is the one behaviour change beyond the prefix. The prefix is a constant, not a knob: making it configurable would reopen the question it closes.

**Not affected.** Cache keys: the bucket is a runner-only attribute everywhere. The kaniko worker-image builds and Cloud Build use their own buckets and paths. Prod-boundary rule added to `docs/conventions.md`.

**Sections moved (this commit).** New `src/dit/dataflow_paths.py`, `tests/test_dataflow_paths.py` (8 tests: helper, port-visits v4/v5, encounters both runners, pipe-segment both runners, in-process runner); the four consumers; `docs/conventions.md` § Prod-infra boundary; `.envrc.example`; README infra-knobs bullet; CHANGELOG `#### Changed`.

### 2026-10-22 — pipe-anchorages v5 CLI (`--pipeline-cli`) + temp-dataset overlay; epic PIPELINE-4698 (PIPELINE-4699, PIPELINE-4700)

Trigger: a DIT integration test was needed for pipe-anchorages PR #176 (PIPELINE-4690, one record per vessel and instant in `CreateInOutEvents`), and the port-visits workflows turned out unable to run any current pipe-anchorages code.

**1. The CLI drift, and why nobody noticed.** pipe-anchorages main (b36aed6) is 191 commits past v4.6.4, which production still pins. The restructure replaced `thin_port_messages` / `port_visits` with `port-state-transitions` / `port-visits`, underscore flags with `--bq-in-*` / `--bq-out-*`, made `--end-date` exclusive (`end <= start` raises), made `--labels` required and removed `--wait_for_job`. dit encodes each pipeline's argv by hand, mirroring the production DAG, so it tracked the prod pin and silently fell behind main. How dit should stay in sync is now a spike (PIPELINE-4700); the stopgap is that whoever needs the test edits dit (PIPELINE-4699).

**2. `--pipeline-cli {v4,v5}`, default v4.** Additive switch rather than a replacement, because production and every existing dit run are still v4. v4 output is pinned byte-identical: a scratch harness captured every `dit_docker.run` call `_run_slice` makes under main's and the new `ais.py` (both runners, with and without `--thinned-message-table`) and found them identical. The workflow keeps its inclusive `--start/--end` contract; v5 converts at the boundary (`end + 1 day`), so a one-day slice is `[d, d+1)`. Both emitted v5 commands were run through the real CLI with `--mock-bq-clients`. Internal step ids (`thin_port_messages`, `port_visits`) stay the same for job names and labels, so v4 and v5 jobs are found by the same label filters. Cache key gains `pipeline_cli` only for v5.

**3. Temp dataset: overlay, deliberately not upstreamed (user decision).** Beam's query reads stage results in a temp dataset; unless the transform gets `temp_dataset=`, Beam creates `beam_temp_dataset_<hex>`, which `automated-testing@` may not. Verified there is no other lever: Beam v2.76.0 has no pipeline option or env var for it (only the transform argument; the Python Dataflow runner's job-environment `dataset` is hard-coded and unused); production confirms every Beam query job creates its own fresh `beam_temp_dataset_<hex>` (96 of 96 for core.ais.v3 over three days); no GFW pipeline exposes it. Options weighed: (a) in-process DAG-factory injection like pipe-gaps (`dit.runners.dataflow`), rejected as fragile because it couples dit's venv to each pipeline's dependencies and to internal `run()` kwargs; (b) an overlay patch, chosen; (c) an upstream option, rejected for now. The overlay reads `DIT_BQ_TEMP_DATASET` at pipeline construction, so it must be both submitter and worker image; `ais.py` sets it via `container_env`. **Convention variant recorded:** the encounters overlay copies patched files over a *published* image; this one builds from the commit's own source (`git archive` + `git apply` + `docker build --target prod`), because PR branches have no published image and building baseline and candidate the same way keeps the A/B symmetric. `docs/conventions.md` overlay section updated.

**4. Plan items found to need no new code.** A port-visits-only run already exists (`--thinned-message-table`). Cross-org-safe source pinning already exists as `dit.bq.derived_source_into_experiment(materialise=True)` (CTAS + expiry); production sources are in another org, so `snapshot_into_experiment` cannot pin them. A full-row multiset comparison would belong upstream in `table_identical_checks` (working agreement), and TIC's keyed `summary` already warns on duplicate keys, which is itself the expected signal for this A/B (the baseline has duplicate `visit_id`s); recorded as an open TIC follow-up rather than built here.

**Sections moved (this commit).** `workflows/port_visits/ais.py` (docstring, `PIPELINE_CLI_*`, `TEMP_DATASET_ENV`, `_STATIC_LABELS`, `_thin_argv` / `_visits_argv` / `_docker_run_kwargs`, v5 DirectRunner options, `--pipeline-cli`, cache key). `workflows/port_visits/cross_version_ais.py` (`--binding-image-tag`). New `docker/overlays/pipe-anchorages-temp-dataset/` (patch, `build.sh`, `verify_overlay.py`, README). New `tests/test_port_visits_v5_cli.py` (19 tests). `docs/pipeline-contract.md` pipe-anchorages column + v5 note; `docs/conventions.md`; README (epic, Features, Roadmap 7a/7b); CHANGELOG; this file (epic reference in Repo orientation).

**5. Prod-impact review before the first run, and a worker cap.** A pre-run review found nothing in this path that can write to a prod table, image or DAG:
- images go only to `gcr.io/world-fishing-827/dit/`;
- outputs go to `world-fishing-827.tech_great_expectations`;
- the only deletes are on the run's own output table.

It did find two shared-resource exposures:

(a) `ais.py` emitted no `--max_num_workers`, and `world-fishing-827` is also the execution project of prod's `core.ais.v5.backfill`, so an uncapped run could take regional Dataflow quota from prod. `ais.py` now caps at `--max-num-workers` (default 4 for the 2020 staging cohort; 16 suggested for one month of prod AIS). A shared knob across all workflows and per-job scale heuristics are follow-up tickets.

(b) dit's default `DIT_DATAFLOW_TEMP_BUCKET=pipe-temp-us-central-ttl7` writes under exactly composer's prod `dataflow_temp` / `dataflow_staging` prefixes. That default dates from the pipe-gaps port (2026-05-08: "the test SA's GCS write permissions are on pipe-temp-us-central-ttl7"; it matched pipe-gaps' own `historical-backfill` config). It was chosen for permissions and never discussed as an isolation question. Every dit Dataflow workflow inherits it. Addressed in the next entry (`dit/` prefix).

**Images built and pushed (2026-10-22), both self-checked inside the image, Beam 2.76.0:**
- baseline (pipe-anchorages main b36aed6): `gcr.io/world-fishing-827/dit/pipe-anchorages:main-b36aed6-temp-dataset-21aed7a5` @ `sha256:ebdd9fd4f9b78596534961197ef6ff060247ea81fa7dfaf919ae84a920a28c07`
- candidate (PR #176 head 14b4be8): `gcr.io/world-fishing-827/dit/pipe-anchorages:pipeline-4690-14b4be8-temp-dataset-21aed7a5` @ `sha256:e06d29ee20a96e7c5d5b6937484618830a9b843b4d44c9ad14569010bdb76ff9`

Push gotcha: with gcloud's default `auth/impersonate_service_account=dq-monitoring@`, the docker credential helper pushes as that SA and gets `uploadArtifacts` denied; push with `CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=` (personal account).

**Sections NOT moved.** No Dataflow run yet (user scope for this round: code, tickets, images). Whether `automated-testing@` can still pull from `gcr.io/world-fishing-827/dit/` (granted for the 2026-05-21 PIPELINE-1465 run) is unverified. `docs/plan.md` § Next steps not reconciled with README Roadmap 7a/7b.

### 2026-07-31 — Worker cap on encounters; the job-name gap that blocks an encounters cross-version workflow; two operational lessons from a full-year run

Follow-on to the VMS workflow below, from actually running it at scale. Nothing architectural changed; three things are recorded because they will otherwise be rediscovered the expensive way.

**1. `--max-num-workers` (default 50) on both encounters workflows.** `_pipeline_options` emitted no autoscaling ceiling, so a wide run scaled unbounded. Prod caps the same step at 50, so the default is parity, not new policy — and bounding a previously-unbounded run is the conservative direction, which is why it did not need a cost-threshold conversation. Dataflow path only; a test pins that the value actually reaches the pipeline options, since a cap that never arrives is worthless.

**2. The Dataflow job-name gap — found, then closed.** Two concurrent runs of an encounters workflow sharing an `--experiment-id` collide with `DataflowJobAlreadyExistsError`. `dit.job_names.make_job_name` accepts a `binding=` component and `workflows/port_visits/ais.py` threads it in from a `--binding-name` flag (plus a `dit_binding=` BQ label); **the encounters workflows contain the string "binding" zero times**. Worth being precise about where the machinery lives, because it is easy to misattribute: `cross_version_ais.py` does *not* build job names — it passes `--binding-name` **down** to `ais.py`, which does. So an encounters cross-version workflow could not be written on top of what existed. **Now fixed**: both encounters workflows take `--binding-name`, thread it into `make_job_name`, and stamp `dit_binding=<name>`, mirroring port-visits. The distinct-`--experiment-id` workaround is retired — it worked only because experiment-id is itself in the job name, and it cost the run-clustering `--experiment-id` exists to provide.

**3. Two operational lessons from the full-year VMS run — and a wall-clock figure that was wrong.**
   - **Do not read laptop wall-clock as compute time.** The 2025 A/B *appeared* to take ~16 hours; the actual Dataflow time was **~76 minutes**. Per-job: create 53.4 / 61.1 min, merge 13.6 / 14.5 min, with the two bindings running concurrently. The rest was the submitting laptop asleep — a 3h37m gap between create finishing and merge starting, then ~11h before the final log line. The workflow submits step 2 only after step 1 returns, so a sleeping laptop stalls the *chain*, not the jobs. **Take durations from `gcloud dataflow jobs describe` (`createTime` → `currentStateTime`), never from the submitter's log timestamps.** A first draft of this entry recorded the 16 hours as a sizing datapoint; it was an artefact.
   - **A long-running submitter can outlive the operator's ADC token.** After that run, `bq` failed with `Reauthentication failed. cannot prompt during non-interactive execution` and results were unreadable until the user re-authenticated. The Dataflow jobs were unaffected (own service-account credentials) — only the laptop-side submitter and follow-up queries. Precursor symptom, visible in hindsight: transient `TransportError: Unable to find the server at oauth2.googleapis.com` retries mid-run. Prefer the cloud path for anything long, or expect to re-auth before reading results.
   - **Real sizing: a full-year, all-vessel VMS `1_bf` A/B is ~1.3 hours of Dataflow.** That is cheap enough that year-scale runs are unremarkable. What still does *not* scale is the daily-slice modes: `2_bfd` over a year is ~365 slices x 2 steps x 2 bindings ≈ 1,460 jobs, and per-job startup dominates — so validate the incremental path on a short window regardless.

**Sections moved (this commit).** `workflows/encounters/ais.py` (`DEFAULT_MAX_NUM_WORKERS`, flag, `--max_num_workers` in `_pipeline_options`) + `vms.py` (flag). `tests/test_encounters_{ais,vms}.py` (+2 tests, fixture attribute; suite 479 → 481). `CHANGELOG.md` 2026-07-31 `#### Added` + `#### Fixed`. `docs/encounters-onboarding-2026-07.md` § open items. Memories [[encounters-onboarding-lessons]], [[pipeline-onboarding-gotchas]], [[dit-source-targets]].

**Sections NOT moved.** No encounters cross-version workflow yet — `--binding-name` was its blocking prerequisite and is now in place, so that is the next natural step. The cross-tenant self-encounter finding moved to the new `workflows/encounters/README.md`; a broader docs reorganisation is recorded as README roadmap item 8.

### 2026-07-30 — `workflows/encounters/vms.py`: dit's first VMS-targeted workflow (and the three-target model, made explicit)

Second encounters workflow, and the first to target VMS. **Framing correction from the dit owner, worth recording as the general rule:** my first cut described this as an "exception to staging-by-default", which is the wrong model. dit has **three** first-class source targets — (1) AIS staging, (2) VMS, (3) AIS prod — and choosing 2 or 3 is a normal coverage decision, not a deviation needing justification. What the staging-by-default agreement actually protects is that a *default no-flag run stays cheap*; the mechanism differs per target (small cohort for 1, narrow window for 2 and 3). The one target that genuinely warrants caution is **AIS prod**, reserved for final integration tests. `README.md` § "Source data targets" is now the canonical statement of all three.

**Why the exception is justified, with numbers.** The trigger was a real bugfix: `Resample._interpolate` guarded interpolation with `DT < max_gap_s`, skipping a gap of *exactly* `max_gap_s`, while the documented contract is "gaps **longer than** max_gap_s are not fully interpolated". An A/B of that fix on the AIS cohort returned IDENTICAL — truthfully, but uninformatively: there is exactly **one** 3600.000s gap in the whole test window (1 of 268,913 gaps, 0.0004%), and it belongs to a segment participating in **zero** encounters. Measured on VMS instead: **200,825 of 3,662,711 gaps (5.48%)** are exactly one hour — *more common than gaps longer than an hour* (125,064), because VMS reporting cadences are hourly. The AIS cohort cannot exercise this bug class; VMS can. That is a data property, not a preference.

**Cost, measured rather than asserted.** Targeting VMS concedes the cohort, not the cost guard. Guard moves from "small cohort" to "narrow date window": a 7-day default (`2026-06-01`..`2026-06-07`, a complete stable month, the window the statistics were measured on) against a ~503 GB / 1.13 B-row table, with `--ssvid-filter` (accepted on **both** encounters steps) as the preferred further shrink. On the query shape the pipeline actually issues, that default run scans **538 MB** versus **1,265 MB** for `encounters/ais.py` over *its* default window against the staging cohort — MONTH partition pruning plus a narrow window beats a small-but-unpruned table. So the agreement's stated purpose ("the default-no-flag run never accidentally hits prod-volume data") is *better* served here than by the AIS baseline. **Do not size a run by a table's total bytes** — partition pruning is what matters, and the intuition that "VMS is 500 GB so it must be expensive" is precisely backwards. Anyone widening those dates should have to break `test_default_window_is_narrow_because_sources_are_prod` first.

**What targeting VMS genuinely does concede**, and what future non-staging workflows should be judged on: (a) the primary *fact* table is prod rather than a small static reference table — `ais.py`'s prod `spatial_measures` default was the precedent, but a reference table is a weaker claim; (b) the window is stable but the table is not frozen, so a prod backfill or reprocess can move data underneath a re-run in a way a snapshotted cohort cannot; (c) the cross-org read surface and its unverified IAM (below). Cost is not on that list.

**Three structural facts worth carrying forward.**

1. **Three projects, two orgs.** Messages/segs_activity/spatial_measures in `gfw-int-vms-v3` (org 115316357079), segment_info in `global-fishing-watch`, dit output + EXPORT temp dataset in `world-fishing-827` (org 433637338589). All US-located, so `--bq-temp-dataset` works unchanged. Plain cross-org **reads** are fine; cross-org **snapshots** are structurally refused by BQ, so **source pinning must not be added here** without first moving the destination into the source's org. Pinned by `test_sources_span_two_orgs_so_snapshotting_is_not_viable` so the constraint lives in the suite, not only in a docstring.
2. **Unverified IAM precondition.** `automated-testing@` has no *direct* binding on either external project. GFW cross-project access usually flows via group bindings, which could not be confirmed from outside. Deliberately **not** worked around (no impersonation probe, per the standing hard-break rule): documented so a first-run source-read failure is read as an IAM grant, not a workflow bug. Laptop `--runner docker` uses the operator's ADC and is unaffected.
3. **Shared execution, forked CLI — on purpose.** `ais.main` split into `parse_args` + a source-agnostic `run(args)`; `vms.py` reuses `run` wholesale and owns only defaults + help. The CLI is deliberately *not* shared (reusing ais.py's parser would have printed AIS defaults in `--help` for a VMS run — a documentation lie this repo should not ship). The resulting drift risk is covered by `test_parser_exposes_every_attribute_ais_run_consumes`, which fails at test time rather than after an image build and a Dataflow submission.

**Sections moved (this commit).** New `workflows/encounters/vms.py` + `tests/test_encounters_vms.py` (9 tests; suite 470 → 479). `workflows/encounters/ais.py`: `main` → `parse_args` + `run(args, *, default_worker_image=…)`, docstring stating the source-agnostic contract. `README.md` § "Staging data sources" renamed to § "Source data targets" and restructured around the three targets. `CHANGELOG.md` 2026-07-30 `#### Added`.

**Sections NOT moved.** No live run yet — the IAM precondition above is the first thing a run will test. `dit.cohorts` remains the structural answer to "flavours as first-class"; this workflow is a second concrete data point for it (after encounters-on-AIS cohort sparsity), not a substitute.

### 2026-07-30 — `workflows/encounters/ais.py` landed (dit's 5th pipeline; generation half only)

Step 2 of the encounters onboarding, straight after the audit entry below. Two-step generation chain (`create_raw_encounters` → `merge_encounters`) x 3 modes, AIS staging defaults, `--modes` from day one, `--ssvid-filter` to both steps. Template was `workflows/port_visits/ais.py` — the same per-slice-step-1 / full-recompute-step-2 shape, which is *not* a coincidence: both are generation-half event pipelines, whereas `fishing.py`'s 4-step chain spans generation AND product only because pipe-events happens to own both.

**Three decisions worth recording.**

1. **Both output tables are compared, and the workflow says which one matters.** `merge_encounters` rebuilds its full range with `WRITE_TRUNCATE` on every call, so the modes agree on the merged sink almost tautologically — the *raw* table (built incrementally, bounded pre-write DELETE + append per slice) is the discriminating signal. `compare_all` runs both and labels them `DISCRIMINATING` / `weak`. Without that, a green merged-sink result would read as "the modes agree" when it only means "merge is idempotent". Inverse of pipe-gaps, where the SCD-2 tail is what diverges.
2. **`encounter_id` verified as a unique key, not assumed.** It is `md5("encounter|<seg_1>|<seg_2>|<start_time>")` (`pipeline/transforms/add_id.py`), so unique — but a *content hash*, which means a content difference yields a different id and TIC reports only-in-A/only-in-B rather than field diffs. Documented so nobody reads only-in-X rows as missing data. **Pre-registered hypothesis** for the first diff: the merged id keys on `vessel_N_seg_ids[0]`, the first element of a REPEATED field — if the merge groups seg_ids non-deterministically, identical encounters get different ids. Same bug class as pipe-gaps' message-sort tie-break and pipe-events' `ARRAY_AGG`-without-`ORDER BY`, both of which dit caught.
3. **`cached=False` on `add_modes_arg`.** No run-cache integration yet (pipe-events' precedent: defer until the workflow runs green), so `resolve_digest=False` too and the `--modes` help gets the honest "saves time on this invocation only" wording rather than promising cross-run reuse — exactly the distinction Copilot caught on PR #71.

**Also fixed in passing:** `workflows/encounters/` was missing `__init__.py`, which every other workflow package has. Tests passed without it (implicit namespace packages) but Pyright couldn't resolve the import — so a real, if quiet, inconsistency.

**Sections moved (this commit).**
- New `workflows/encounters/ais.py` + `workflows/encounters/__init__.py`.
- New `tests/test_encounters_ais.py` (27 tests). Emphasis on what would go wrong *silently*: per-step argv parity with the prod DAG; **merge receiving the full-history start, not the slice start** (get that wrong and the modes stop being comparable); `--ssvid_filter` reaching both steps; labels always emitted; both tables compared with `encounter_id`; date/mode validation firing before any cloud call. Full suite 440 → 467.
- `docs/encounters-onboarding-2026-07.md`: status → as-built; "Proposed workflow" → "AS BUILT"; suggested-order steps 1–2 struck through with the concrete laptop-smoke invocation and the two things to confirm on it.
- `CHANGELOG.md` 2026-07-30 `#### Added`.

**Sections NOT moved.** No live run yet. The laptop `--build-from-source --runner docker --modes 1_bf --ssvid-filter …` smoke is next and dodges the cloud blocker; the cloud path stays blocked on the upstream `--temp_dataset` ask. Two things to confirm on that first run: the `--end_date` inclusivity **against the emitted SQL** (the PR #69 lesson — flag help is not the contract), and the published-image entrypoint (`cmds=["pipe-encounters"]` per the DAG, but encounters' `setup.py` declares no console script — `--build-from-source` sidesteps it).

### 2026-07-30 — Encounters onboarding audit (step 1 of the pipeline-contract process); events generation-vs-product scoping recorded

First artifact of the new-pipeline arc the dit owner prioritised. Audits `encounters_pipeline` against [`docs/pipeline-contract.md`](docs/pipeline-contract.md) and records the prod orchestration + parameters read out of `composer-dags-production`. Full write-up in [`docs/encounters-onboarding-2026-07.md`](docs/encounters-onboarding-2026-07.md).

**Scoping correction from the owner, worth recording as a general rule.** My first read framed "encounters is two pipelines" as an encounters-specific discovery. It isn't: **every GFW event type is produced in two halves** — a *generation* step in a pipeline-specific repo, then a *product* step (`product_events_*`) in pipe-events. port-visits generates in `anchorages_pipeline`; encounters in `encounters_pipeline`; fishing generates in pipe-events, which is the *only* reason `workflows/pipe_events/fishing.py` drives a 4-step chain spanning both halves. **dit covers the generation half.** So `port_visits/ais.py` — not `fishing.py` — is the template for encounters, and the absent `product_events_port_visit` in the staging cohort is a publication-half input that is NOT on this critical path.

**"Core AIS v3/v4" resolves to two different version axes** (the source of the ambiguity): the **DAG** is `dags/core/ais/v3.py` (no `core/ais/v4.py` exists; `v5.py` has no encounters yet), while the **image** is `Versions.DETECT_ENCOUNTERS = "v4.4.0"` — the `encounters_pipeline` image, which is v4.x. Local master is 4.3.2, slightly behind prod.

**Four audit findings that shape the workflow.**

1. **Contract is unusually strong — one item better than any onboarded pipeline.** `--ssvid_filter` (subquery / list / `@path`) exists on **both** steps: a real INCLUDE-semantics cohort filter, which pipe-events lacks entirely and pipe-gaps only has partially (EXCLUDE). Cheap dit runs are easy here.
2. **`--end_date` is INCLUSIVE and documented as such** in the help on both steps — no repeat of the pipe-gaps exclusive-end trap. Still to be re-verified against the SQL before the first live run, per the PR #69 lesson (*verify date contracts against the pipeline's SQL, not its flag names*).
3. **No reprocess-to-end contract.** The raw-table pre-write delete is `DELETE … WHERE DATE(start_time) BETWEEN start AND end` — **bounded on both sides**, unlike pipe-gaps' right-unbounded delete. Re-running `create` over a window is idempotent and does not take ownership of the tail.
4. **The discriminating comparison is the RAW table, not the merged sink.** `merge` always rebuilds the full range with `WRITE_TRUNCATE`, so the modes agree *trivially* on the merged sink unless `create`'s raw output diverges. The inverse of pipe-gaps, where the SCD-2 tail is what diverges. Recorded so a green merged-sink result isn't mistaken for a strong one.

**Two blockers, both shapes pipe-anchorages already hit.** (a) **No `--temp_dataset`** — Beam EXPORT staging tries to create a temp dataset and the Cloud Build SA deliberately can't, so this **gates the cloud path** (laptop unaffected). (b) **Labels not None-safe** (`list_to_dict(cloud_opts.labels)` raises on `None`) — mitigated workflow-side by always emitting `--labels`, exactly as `port_visits/ais.py` does. Per the working agreement, (b) is a workflow-side workaround for a missing contract item and will get its own Plan-changelog note when the workflow lands; (a) cannot be worked around workflow-side.

**One trap documented rather than followed.** `encounters_pipeline/scripts/generate_incremental_encounters.sh` looks like a ready-made workflow model but is **not the prod path**: despite its location it drives pipe-events (`--entrypoint pipe`) and calls a `product_encounters` operation that does **not exist** in the pipe-events CLI. With `resource_creator: "chris"` and prefix `incremental_encounters_fix_daily_load_two` it reads as in-progress experimentation. The DAG is the source of truth.

**Sections moved (this commit).**
- New `docs/encounters-onboarding-2026-07.md`: scope, version axes, per-step prod parameters, date/idempotency semantics, comparison contract (`encounter_id`, truncate shape), container/runner shape, staging readiness, blockers, proposed `workflows/encounters/ais.py`, suggested order.
- `docs/pipeline-contract.md`: **encounters column added** to the adoption matrix (all 12 requirements); snapshot date refreshed to 2026-07-30; header now flags that **pipe-segment still has no column** despite `identity_match_key.py` shipping 2026-06-08 (audit outstanding — deliberately not fabricated).
- This Plan changelog entry.

No code and no CHANGELOG entry (dev-internal audit, matching the reconciliation/orchestration-docs precedent).

### 2026-06-11 — `--modes` on the three mode-family workflows (orchestration-evaluation axis 2; PR-triggers T2)

Second item of the PR-triggers prerequisite track ([`docs/pr-triggers-2026-06.md`](docs/pr-triggers-2026-06.md) T2) and the highest-actionability recommendation from the 2026-06-10 orchestration evaluation. `mode_equivalence` / `port_visits/ais` / `pipe_events/fishing` hardcoded "run every mode", so there was no cheap bf-only smoke against a new cohort / pin / worker image — the first run on any new params always paid for all three. All three now take `--modes`, defaulting to the full set (existing invocations byte-unchanged).

**Why this is a PR-trigger prerequisite, not just ergonomics.** The tiered-trigger design is "cheap staging bf on every PR, heavy on label", and the plan's PR-run shape is "run the PR's `1_bf`, diff against main's cached `1_bf`". Neither was expressible before.

**Shared helper, justified.** `dit.workflow.add_modes_arg` + `parse_modes` — four consumers (the three above plus `cross_version_ais`) with identical parse/validate needs, past the duplicate-until-3 bar. Gives all four the same error text.

**Four decisions worth recording.**

1. **Canonical-order normalisation.** `parse_modes` returns the selection in the workflow's declared order, not CLI order, so `--modes 3_bftruncate,1_bf` ≡ `--modes 1_bf,3_bftruncate` — identical run order, comparison-pair order, and logs. Without this, two equivalent invocations produce diffable-looking log noise.
2. **Unknown mode = hard error naming the valid set, validated in `parse_args`** (before any snapshot / image build / Dataflow submission). A typo'd mode that silently ran nothing and compared nothing is indistinguishable from a clean pass — the exact failure shape a CI gate must never have.
3. **Single-mode runs say "no pair to compare"** and return 0, instead of falling through to "all N comparisons passed" with N=0. That message would claim an equivalence assertion that never ran; the cheap-smoke shape must not read as a stronger result than it is.
4. **`mode_equivalence`'s `4_mutate_recover` is deliberately NOT selectable via `--modes`** — it keeps `--enable-pipeline-4` as its single gate, because it needs the restricted-ssvids machinery (`--restricted-ssvids` / `--auto-restrict`) that `--modes` knows nothing about. Two overlapping gates for one mode is worse than one explicit one; `parse_modes` rejects the name and the help text redirects. `--enable-pipeline-4` now additionally **requires `1_bf` in `--modes`**, since mutate_recover is compared against it and `--auto-restrict` reads its output table — previously an impossible config, now expressible and therefore worth rejecting.

**Bonus fix found while wiring it.** `cross_version_ais`'s pre-existing `--modes` selected only which output tables to *diff* — every binding still *ran* all three modes, so the flag saved nothing on the expensive half. It now forwards the selection into each binding's `ais.py` invocation (only possible now that ais.py has the flag) and drops any user-supplied `--modes` from the pass-through extras, so the run-set and diff-set cannot desync. Its value is now validated too, against `ais.py`'s `SELECTABLE_MODES` (imported, so the two can't drift) — previously any string was accepted and a typo produced zero diff pairs, which reads exactly like "everything matched".

**A fifth, from review.** `add_modes_arg`'s help originally asserted "modes are cached independently, so a subset now is reused later" for every consumer — but `pipe_events/fishing.py` has no run-cache integration, so that was wrong there (and contradicted this workflow's own inline comment). The helper now takes `cached: bool`; pipe-events passes `cached=False` and gets the truthful "saves time and cost on this invocation only" wording. Caught by Copilot on PR #71 — a reminder that lifting a help string into a shared helper silently generalises its claims.

**Sections moved (this commit).**
- `src/dit/workflow.py`: new section (b2) with `parse_modes` + `add_modes_arg` (`cached` parameter; precomputed choice/request sets).
- The three workflows: `--modes` flag, `parse_args` validation, dict-dispatch execution gating (`mode_equivalence` restructured from three named futures to a mode→wrapper map), comparison pairs via `itertools.combinations` over the selection, plus a `SELECTABLE_MODES` constant each (`pipe_events` reuses its existing `MODES`).
- `workflows/port_visits/cross_version_ais.py`: forwards + validates `--modes`; `_ais_args_for_binding` / `_run_binding` take a `modes` parameter.
- `tests/test_modes_flag.py` (new, 33 tests incl. the per-consumer help-text pin); existing `compare_all` / `_ais_args_for_binding` call sites in two test files updated for the new signatures. Full suite 407 → 440 (this merged on top of the M6 SIGTERM work, whose 11 tests are already in the 407).
- `CHANGELOG.md` 2026-06-11 `#### Added` + `#### Fixed`; `docs/workflow-orchestration-2026-06.md` axis-2 section rewritten to the as-built shape and recommendation 2 flipped to landed.

**Sections NOT moved.** No cloud smoke — the change is additive and the default path is byte-unchanged (pinned by tests asserting the full-set default still yields three pairs). Remaining orchestration-evaluation items unchanged: `dit.cohorts` (still the highest-leverage open item) and the exit-code-contract documentation, which T3's Check Run schema will have to encode anyway.

### 2026-06-11 — Run-cache M6 landed: SIGTERM trap in `dit run`; the cache arc (M1–M6) is COMPLETE

Last milestone of the run cache, and the first item of the PR-triggers prerequisite track (T1 in [`docs/pr-triggers-2026-06.md`](docs/pr-triggers-2026-06.md)). A dit run submits Dataflow jobs that outlive the submitting process, so every cancelled Cloud Build orphaned them until someone ran `make dit-cancel` by hand. `dit run` now traps SIGTERM → `dit.cache.cancel_run(run_id)` → exit 143.

**The structural problem M6 had to solve** (the plan doc left it open as "closure or module-level state"): the `run_id` is minted *inside* the workflow's `main()` (`resolve_run_context`), which `dit run` invokes opaquely — the CLI can't know it up front, and threading it back out would change every workflow's entry-point contract. Resolution: a new **`dit.runstate`** module — the workflow publishes, the handler reads. Deliberately import-light so `dit.cli` can import it at module scope without paying for the BQ stack (same reasoning as `dit.cli`'s existing lazy `dit.cache` import).

**Four design decisions worth recording.**

1. **No lock in `runstate` — load-bearing, not laziness.** Python delivers signals to the main thread between bytecodes, so a non-reentrant `threading.Lock` held by `set_active_run_id` when SIGTERM lands would deadlock the handler's `get_active_run_id` against *itself*. Single-name assignment/read is atomic under the GIL; that's the whole requirement. Documented in the module docstring so a future "add thread safety" refactor doesn't reintroduce the deadlock.
2. **`sys.exit`, not `os._exit`, on the normal path.** Lets the workflow's own `finally` blocks run (git-worktree teardown in the cross-version workflows, docker compose network removal in the runner) — cheap and local, and the expensive remote cleanup already happened in the handler.
3. **A second SIGTERM escalates** to `os._exit` rather than stacking a second `cancel_run`.
4. **SIGTERM only, not SIGINT.** Cloud Build cancellation is the target case; Ctrl-C keeps conventional `KeyboardInterrupt` semantics so an interactive operator can interrupt and inspect, with `make dit-cancel` as the explicit path.

`cancel_run`'s existing ordering turned out to be exactly right for this caller: it cancels labelled Dataflow jobs FIRST, before any cache-row lookup — and an interrupted run characteristically has live jobs but no cache row yet (rows are written only when a mode completes).

**Sections moved (this commit).**
- New `src/dit/runstate.py`; `dit.workflow.resolve_run_context` publishes the id (before digest resolution + job submission, minimising the leak window); `dit.cli` gains `_on_sigterm` + `_install_sigterm_handler`, installed at the top of `run()`.
- New `tests/test_cli_sigterm.py` (11 tests) incl. the `resolve_run_context` → runstate wiring pin and the nothing-to-cancel vs discovery-failure split. Full suite 396 → 407.
- `docs/run-cache-impl.md` § Milestone 6 rewritten from plan to as-built record; `README.md` operational item 2 flipped to landed; `CHANGELOG.md` 2026-06-11 `#### Added`.

**Sections NOT moved.** The M5a live verification (`automated-testing@` actually executing `dataflow.jobs.cancel` + BQ deletes) is still outstanding and now covers M6 too — both mock the cloud calls. Verified out-of-band instead: a real `kill -TERM` against a live `dit run` (trap installs, blocking `sleep` interrupted, `cancel_run` invoked with the published id, exit 143). **Known limitation, documented in three places**: `cancel_run` discovers jobs in `DIT_DATAFLOW_REGION` (default `us-central1`), so a run overriding the region via `--dataflow-region` alone will have its jobs looked for in the wrong region; closing it means publishing the resolved region alongside the run_id, which needs a workflow-side change — deferred as additive follow-up.

### 2026-06-10 — Workflow orchestration evaluation (point-in-time analysis; three config axes)

Filed [`docs/workflow-orchestration-2026-06.md`](docs/workflow-orchestration-2026-06.md) — an evaluation of the six workflows' *configuration surface*, requested by the dit owner after the M1–M6 arc closed. Narrower follow-up to `workflow-reconciliation-2026-06.md` (2026-06-05, structural/code-sharing review); this one covers three axes: (1) flavours (source cohort + date ranges), (2) mode composability (bf-only / mix-and-match), (3) evaluation config (TIC keys, comparison skippability, exit-code semantics).

**Verdict: locally sensible, globally drifted.** Key findings:

- **Axis 1**: source addressing converged organically toward per-table FQNs (no stated policy; pipe-events' dataset-pair and cross_version's stem are the part-justified holdouts); date-flag shape varies three ways with silently different `--start/--end` semantics (half-open vs inclusive — downstream-contract wart); "flavour" doesn't exist as a concept — the `dit.cohorts` recommendation from the reconciliation review (named source-FQNs + data-window + snapshot-date bundles, `--cohort` flag) is re-affirmed as the highest-leverage open item.
- **Axis 2 (the genuinely inconsistent one)**: only `cross_version_ais` has `--modes`; the three mode-family workflows (mode_equivalence, port_visits/ais, pipe_events/fishing) hardcode all modes — no cheap bf-only first-run smoke. Recommended: additive `--modes` mirroring cross_version's shape; per-mode cache keys mean mix-and-match composability falls out of the existing cache design for free. Explicit non-goal: no `dit.phases` framework (declined 2026-05-29, unchanged).
- **Axis 3 (mostly healthy)**: hardcoded compare keys are CORRECT (schema property, not user choice; CLI-configurable keys would invite false-IDENTICAL wrong-key comparisons); pipe-segment's per-table `COMPARE_KEYS` dict is the template. The equivalence-fails-on-diff vs cross-version-reports-diff exit-code split is deliberate and consistent within families but documented only in docstrings — should get a conventions section. Skip-flag coverage (`--skip-comparisons`/`--skip-pipelines`) is ragged across families.

**Recommendations by leverage**: (1) `dit.cohorts` [medium], (2) `--modes` on the three mode-family workflows [small], (3) document the equivalence-vs-cross-version contract [small]. The `_detect.py` dedup (reconciliation § 3-d, ~200 LOC duplicated between the two pipe-gaps workflows, possibly diverged during the 3-stage refactor) remains open as orthogonal correctness hygiene.

**Sections moved.** New `docs/workflow-orchestration-2026-06.md`; `docs/workflow-reconciliation-2026-06.md` header gains a follow-up pointer (+ note that its § 4 inventory predates M4's per-table FQN flags on ais.py); this Plan changelog entry. No code changes; no CHANGELOG entry (dev-internal analysis, matching the reconciliation-docs precedent).

### 2026-06-10 — M6b landed: `--synthetic-outage` on outage_recovery; synthetic source mutation primitive COMPLETE (issue #59)

Second and final implementation PR for the issue #59 primitive (M6a, the `dit.bq.derived_source_into_experiment` helper, landed PR #61). Integrates the helper into `workflows/pipe_gaps/outage_recovery.py` against the 3-stage shape from PR #63 — the gating dependency that made M6b wait: the stage-routing model (which stages read filtered vs unfiltered) is the load-bearing design surface, and writing it against the pre-refactor 5-stage shape would have meant writing it twice.

**The mechanism.** `--synthetic-outage` (opt-in boolean; the 3-stage shape's existing `--outage-start` / `--outage-end` drive the WHERE clause — no new date flags) derives a view of the messages source with the outage window filtered out, on top of whichever source path is active (snapshot / `--skip-snapshots` / `--no-snapshot` — the snapshot and filter layers compose, per the issue #59 design discussion). `execute_outage_recovery` gains a `filtered_messages: Optional[str]` param: **stages 1+2 read the filtered view** (the source as it looked DURING the outage), **stage 3 + the oracle read the unfiltered source** (the recovery runs after the source healed). That divergence is what makes the workflow's bug class reachable on the frozen staging cohort — without it, every stage reads the full source and the staged run trivially matches the oracle.

**Three design points worth noting.**

1. **Role encodes outage geometry** (`outage_filtered_<YYYYMMDD>_<YYYYMMDD>`). A re-run with the same `--experiment-id` but different outage dates derives a NEW view instead of silently reusing the stale filter — the same staleness class as the documented skip-existing snapshot footgun, dodged structurally rather than by `if_existing="fail"` (which would have broken idempotent same-geometry re-runs).
2. **Recovery-only cache key.** `synthetic_outage: bool` joins `canonical_params_dict`, but `_RECOVERY_ONLY_KEYS` drops it from the oracle's key — the oracle reads the unfiltered source either way, so its output is invariant to the flag and toggling it must not invalidate the oracle. The WHERE clause itself is fully determined by `(synthetic_outage, outage_start, outage_end)`, all already in the recovery key — no SQL string stored.
3. **Messages-only filtering (known simplification).** The segments input (`segs_activity`) is a per-segment summary used for good-seg filtering; a real outage would eventually dent it too, but the bug-trigger geometry is about message gaps and segments would need a different (non-`timestamp`) predicate. Documented in the flag's help + the module's synthetic-outage comment block; revisit if the cloud smoke shows segment-side artefacts.

**Sections moved (this commit).**
- `workflows/pipe_gaps/outage_recovery.py`: new synthetic-outage section (3 pure helpers: `_synthetic_outage_where_clause` / `_synthetic_outage_role` / `_derive_synthetic_outage_view`); `--synthetic-outage` CLI flag; `execute_outage_recovery` gains `filtered_messages` param + stage12_cfg/base_cfg routing; `main()` derives the view after source resolution and threads it through `recovery_kwargs`; `_RECOVERY_ONLY_KEYS` + `canonical_params_dict` gain `synthetic_outage`; module docstring §§ Scenario / Mechanism / Expected results updated (incl. the 58-candidate-vessels expectation).
- `tests/test_pipe_gaps_outage_recovery.py`: 8 new tests — parse default/opt-in, recovery-key-only cache pin (incl. oracle invariance), WHERE-clause shape, role-encodes-geometry, helper-delegation mock, the load-bearing stage-routing pin (stages 1+2 filtered / stage 3 unfiltered / segments never filtered), and the no-filter default (byte-identical to pre-M6b). Full suite: 387 passing.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-10 `#### Added` entry.
- `docs/source-mutation-primitive-2026-06.md`: status header → COMPLETE (pending live smoke); M6b row → landed; the M6b section rewritten to the AS-BUILT shape (the original sketch predated the 3-stage refactor and proposed new date flags + a pre/post-pin composition that no longer matches the workflow); acceptance criteria updated.
- This Plan changelog entry.

**Sections NOT moved.** The live cloud smoke against AIS staging — outage dates set at the 58-candidate-vessels boundary, expecting the staged run to diverge from the oracle on those vessels — is the outstanding user-gated verification (same gating shape as M5a's cancel-run live check and Phase 3's first live run). The stage-routing unit test is the structural guarantee until then. Issue #59 can close when the smoke confirms the signal.

### 2026-06-09 — M5 landed: `workflows/port_visits/cross_version_ais.py` migrated; canonical-dataset migration COMPLETE (step 5 of 5)

Final consumer of `dit.bq.snapshot_into_experiment` in the canonical-dataset migration. Drops `cross_version_ais.py`'s file-local dataset-creation surface (`_sanitize_for_dataset` + `_snapshot_stem` + `_ensure_dataset` + the `bigquery.Client.create_dataset` inside, plus the `SOURCE_TABLES` constant; ~85 LOC removed). All snapshots now land in `<project>.tech_great_expectations` as `dit_exp_<sanitised(experiment_id)>_cross_version_<source_basename>` tables (plus optional `<...>_cross_version_thinned_<thinned_basename>` when `--thinned-message-table` is set) with per-table `expiration_timestamp`. **Routes per-binding ais.py invocations via M4's per-table FQN flags** (`--source-messages-fqn` / `--source-segment-info-fqn` / `--source-segs-activity-fqn`) — replacing the prior `--source-dataset-stem snap_stem` pass-through that could only address a stem-with-halves shape. This makes M4's existence load-bearing for M5: without the per-table flags on ais.py, M5 would have no way to route ais.py at the canonical-dataset snapshots.

**Three design points worth noting.**

1. **`_CrossVersionSnapshotFQNs` frozen dataclass** is the contract between `_snapshot_source` (which calls `snapshot_into_experiment` per source) and the consumers (`_ais_args_for_binding` + `_run_binding`). Four fields: `messages_positions` / `segment_info` / `segs_activity` (always populated) + `thinned` (populated iff `--thinned-message-table` is set; `None` otherwise). Mirrors M3's `_PipeSegmentSnapshotFQNs` shape exactly. `frozen=True` so callers can't accidentally mutate the FQNs between snapshot creation and ais.py invocation; pinned by `test_snapshot_fqns_is_frozen`.

2. **Distinct role for the thinned snapshot** (`cross_version_thinned`, separate from the source-tables' `cross_version`). Prevents naming collision when a user-supplied `--thinned-message-table`'s basename happens to match one of the three source basenames (e.g. `messages_positions`). Plus the thinned snapshot uses `if_existing="fail"` (preserving the prior contract: a re-run with the same `--experiment-id` but a different `--pin-source-at` raises rather than silently reading the prior snapshot), while the three source snapshots use the helper's default `if_existing="skip"` for idempotent re-runs. This asymmetry is intentional — pinned by `test_snapshot_source_thinned_uses_distinct_role_and_fail_fast`.

3. **User-supplied per-table FQN extras are dropped in `_ais_args_for_binding`.** Load-bearing for the cross-version pin: a user extra like `--source-messages-fqn proj.ds.user_table` could otherwise leak an UNPINNED table into one binding while the others read the snapshot, defeating the point of the cross-version comparison. The drop set now includes all four per-table flags (`--source-dataset-stem` + `--source-{messages,segment-info,segs-activity}-fqn`) plus the existing `--suffix` / `--experiment-id` / `--binding-name` / `--thinned-message-table`. Pinned by `test_ais_args_for_binding_drops_user_supplied_source_fqn_overrides` and `test_ais_args_for_binding_drops_user_thinned_message_table`.

**Sections moved (this commit).**
- `workflows/port_visits/cross_version_ais.py`: dropped `_sanitize_for_dataset` + `_snapshot_stem` + `_ensure_dataset` (~25 LOC); replaced with the new `_CrossVersionSnapshotFQNs` dataclass + rewritten `_snapshot_source` calling `snapshot_into_experiment` per source (and per the optional thinned table); `_snapshot_thinned_table` consolidated into `_snapshot_source`; `_ais_args_for_binding` updated to emit M4 per-table FQN flags + drop user-supplied per-table FQN extras; `_run_binding` + `main()` signatures updated; module docstring + step list rewritten; `SOURCE_TABLES` constant removed. Workflow LOC: 557 → 618 (+61 net — the dataclass + explicit per-source calls + M5-migration context comments add structural detail; the no-`create_dataset` goal is the load-bearing metric, mirroring M3's LOC outcome).
- `tests/test_port_visits_cross_version_ais.py`: NEW file, 10 mock-based tests covering the dataclass shape + frozen-ness, `_snapshot_source` invocation pattern (3 calls without thinned; 4 calls with thinned + distinct role + fail-fast), return-value composition, `_ais_args_for_binding` emitting M4 flags + dropping user extras (incl. the thinned drop), thinned threading.
- `CLAUDE.md` § Working agreements — the **transitional legacy-dataset protection rule is removed** (no workflow creates `dit_exp_*` datasets anymore; the rule was conditional on the migration being incomplete). The canonical-dataset policy bullet now states the principle directly without the transitional escape hatch.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-09 `#### Changed` entry above the M4 entry.
- `docs/snapshot-dataset-migration-2026-06.md`: status header flipped to "migration COMPLETE"; M5 row in the migration table flipped to "Landed 2026-06-09" with the LOC outcome documented; adjacent-items note unchanged.
- This Plan changelog entry.

**Sections NOT moved.** Optional cloud smoke not run (Tier B per refactor-discipline). The user-extras-drop tests + the helper-invocation-pattern tests are the structural guarantee that the cross-version pin is preserved end-to-end; a live cross-version run will exercise the M4 flag plumbing the first time someone fires one against the new shape.

### 2026-06-09 — Design decision: synthetic source mutation primitive (M6, follow-on to canonical-dataset migration)

[Issue #59](https://github.com/GlobalFishingWatch/data-integration-tests/issues/59) surfaced a real capability gap: `workflows/pipe_gaps/outage_recovery.py` against the static AIS staging cohort can't simulate a real outage today — the pre/post-snapshot pair on a frozen source produces byte-identical snapshots, so no stage sees the outage-shape source divergence the workflow's bug class needs. 58 candidate vessels sit at the bug-trigger geometry in staging today and stay invisible.

**Design call (with the dit owner, reviewing my initial sketch).** My first draft suggested the pre/post-pin model "becomes legacy on static sources" — wrong; the owner correctly pushed back that the snapshot mechanism and the new outage mechanism are orthogonal concerns that COMPOSE. Snapshots pin sources at a moment in time (relevant on evolving prod sources; benign on static sources). The new primitive mutates the source via a SQL transform (independent of whether the input is live, snapshotted, or another derived view). Either step is optional; the workflow picks what it needs.

```
[live source]  ──snapshot──▶  [pinned source]  ──derive──▶  [mutated pinned source]
                                                                    │
                                                                    └──▶ stage reads here
```

**Locked design dimensions** (full detail in [`docs/source-mutation-primitive-2026-06.md`](docs/source-mutation-primitive-2026-06.md) and on issue #59):

1. **View by default, `materialise=True` opt-in.** BQ supports `expiration_timestamp` on both; predicate push-down on views handles partition prune; materialised only earns its keep when read cost dominates create cost.
2. **SQL-WHERE-string predicate, not typed `SourceFilter` constructor.** Simplest API for one consumer; defer the typed-filter shape until duplicate-until-3 forces it.
3. **Cache integration via caller responsibility.** Helper takes `where_clause`; caller folds the same string into `canonical_params_dict`. No content-hash machinery.
4. **Naming + lifecycle identical to `snapshot_into_experiment`.** Same `dit_exp_<sanitised(experiment_id)>_<sanitised(role)>_<source_table_name>` shape in `tech_great_expectations`; same `if_existing="skip" | "fail"` semantics; same 7-day TTL. Shape-compatible so the two helpers compose without collision concerns when callers use disjoint `role` values per layer.
5. **Returns dest FQN.** Caller passes it back to another `derived_source_into_experiment` to compose more transforms, or downstream as a pipeline arg.

**Sequencing.** Independent of M4/M5 but lands AFTER them so the canonical-dataset migration completes cleanly first. Implementation is two PRs (M6a library helper + M6b workflow integration), mirroring M1 → M2's shape.

**Sections moved (this commit).**
- New `docs/source-mutation-primitive-2026-06.md` with the full design + implementation plan + acceptance criteria.
- `docs/snapshot-dataset-migration-2026-06.md` gains a "Follow-on: M6" section pointing at the new doc.
- This Plan changelog entry.
- [Issue #59 comment](https://github.com/GlobalFishingWatch/data-integration-tests/issues/59#issuecomment-4660544468) with the structured design dimensions for the maintainer + outside readers.

No code changes. M6 is queued behind M4 + M5; no implementation work has started.

### 2026-06-08 — M3 landed: `workflows/pipe_segment/identity_match_key.py` migrated + `--snapshot-dest-project` tactical fix (step 3 of 5)

Second consumer of `dit.bq.snapshot_into_experiment` (after M2 outage_recovery). Drops `identity_match_key.py`'s file-local snapshot/dataset machinery (`_snapshot_dataset_name` + `_ensure_dataset` + the `bigquery.Client.create_dataset` call inside). All snapshots now land in `<project>.tech_great_expectations` under `dit_exp_<sanitised(experiment_id)>_pipe_segment_<source_basename>` table names with per-table `expiration_timestamp`. **Folds in the `--snapshot-dest-project` tactical fix** for the `--include-satellite-offsets` latent cross-org bug (tracked in [`docs/snapshot-dataset-migration-2026-06.md`](docs/snapshot-dataset-migration-2026-06.md) as an adjacent item for M3): the satellite-positions source lives in `gfw-int-pipe-v3` (org `115316357079`) while the default wf827 dest is in a different org (`433637338589`), so BQ refuses the snapshot until both source and dest live in the same org. The new flag mirrors `workflows/pipe_gaps/outage_recovery.py`'s shape and lets the user route all snapshots into the source's org.

**Three design points worth noting.**

1. **`_PipeSegmentSnapshotFQNs` frozen dataclass** is the contract between `_snapshot_source` (which calls `snapshot_into_experiment` per source) and the consumers (`_segment_args`, `_run_binding`). Three fields: `normalized_messages` (always populated) + `sat_positions_stem` + `norad` (both populated iff `--include-satellite-offsets` is set; `None` otherwise). The dataclass is `frozen=True` so callers can't accidentally mutate the snapshot pointers; pinned by a test (`test_snapshot_fqns_is_frozen`).
2. **Satellite-positions stem computation.** pipe-segment's `--in_sat_positions_table` CLI flag wants a FQN-STEM (everything before `<YYYYMMDD>`) that the inner code appends date suffixes to per shard. `_snapshot_source` computes this stem by stripping the trailing `_shard_suffix(...)` chars from any one shard's dest FQN — they all share the same prefix by construction (the snapshot-naming convention puts the source basename, including the date suffix, at the end). A test (`test_snapshot_source_sat_positions_stem_strips_date_suffix`) pins the stem ends with the canonical `PROD_SAT_POS_STEM` (the trailing underscore is load-bearing).
3. **`--snapshot-dest-project` caller responsibility.** The flag routes the dest project; the user is responsible for ensuring `--source-normalized-table` is ALSO in the dest's org when `--include-satellite-offsets` is set, since otherwise the normalized-messages snapshot itself hits the same cross-org block. The new comment block above the satellite-offsets constants spells this out.

**Sections moved (this commit).**
- `workflows/pipe_segment/identity_match_key.py`: module docstring § Steps (step 2) rewritten to describe the canonical-dataset shape; the cross-project-source comment block expanded with the cross-org dodge; new `--snapshot-dest-project` CLI flag (default `PROJECT`); `_snapshot_dataset_name` + `_ensure_dataset` replaced with `_PipeSegmentSnapshotFQNs` dataclass; `_snapshot_source` rewritten to call `snapshot_into_experiment` per source and return the dataclass (with a satellite-stem computation block); `_segment_args` + `_run_binding` signatures take the dataclass; main() call sites updated. Added `import dataclasses`. 1078 → 1121 LOC (+43 net — the dataclass + cross-org help text + satellite-stem computation add structural detail; the no-`create_dataset` goal is the load-bearing metric).
- `tests/test_pipe_segment_identity_match_key.py`: new file, 8 tests covering CLI flag default + override, dataclass shape + frozen-ness, `_snapshot_source` invocation patterns (with/without satellite-offsets, project threading, satellite-stem). Full suite: 333 + 8 new = 341 passing.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-08 `#### Changed` entry above M2.
- This Plan changelog entry.
- `docs/snapshot-dataset-migration-2026-06.md`: status header updated; M3 row in the migration table flipped from "Not started" to "Landed 2026-06-08"; the pipe-segment `--snapshot-dest-project` adjacent item flipped to "Folded into M3".

**Sections NOT moved.** Optional cloud smoke not run (Tier B per refactor-discipline). The dataclass + unit-test coverage of the satellite-stem computation are the structural guarantees that pipe-segment's CLI receives valid FQNs.

### 2026-06-08 — M2 landed: `workflows/pipe_gaps/outage_recovery.py` migrated to canonical-dataset shape (step 2 of 5)

First consumer of `dit.bq.snapshot_into_experiment` (the M1 helper). Drops `outage_recovery.py`'s file-local snapshot/dataset machinery (~130 LOC of `_sanitize_for_dataset` / `_snapshot_dataset_name` / `_ensure_snapshot_dataset` / `_snapshot_table_into` / `_snapshot_table_names` + the `bigquery.Client.create_dataset` call inside `_ensure_snapshot_dataset`). All snapshots now land in `<project>.tech_great_expectations` as `dit_exp_<sanitised(experiment_id)>_outage_<pre|post>_<source_basename>` tables with per-table `expiration_timestamp` (set by `snapshot_into_experiment` via `--snapshot-expiration-days`); no per-experiment dataset creation, no IAM friction from the Cloud Build SA's missing `bigquery.datasets.create`.

**Two design points worth noting.**

1. **A small private `_outage_snapshot_dest_fqn(...)` helper** reconstructs the canonical FQN by mirroring `snapshot_into_experiment`'s naming convention. Used by the `--skip-snapshots` reconstruction path — that path needs to compute the four expected dest FQNs (pre+messages, pre+segments, post+messages, post+segments) WITHOUT a BQ round-trip per source. A synchronisation test (`test_outage_snapshot_dest_fqn_matches_snapshot_into_experiment`) pins the two paths to agree; if they ever drift, the test catches it. If M3/M4/M5 need the same reconstruction pattern, the helper graduates to a public `dit.bq.experiment_snapshot_fqn(...)` (deferred — duplicate-until-3).
2. **Legacy basename-collision defence dropped** in favour of fail-fast. The legacy `_snapshot_table_names` helper prefixed `messages_` / `segments_` when both source FQNs had the same basename, defending against a configuration where someone passed e.g. two `messages_positions` tables in different datasets. Under the canonical-dataset shape that same case produces a single dest table name → collision. Production sources have distinct basenames (`research_messages` vs `segs_activity`); rather than carrying a defensive prefix that's never load-bearing, `_snapshot_source_at` now raises `ValueError` with a clear message when called with a colliding pair.

**Sections moved (this commit).**
- `workflows/pipe_gaps/outage_recovery.py`: module docstring § Mechanism rewritten to describe the canonical-dataset shape; SNAPSHOT_LABEL_* comment updated; the 130-LOC snapshot helpers block replaced with `_outage_snapshot_dest_fqn` + the new `_snapshot_source_at` wrapping `snapshot_into_experiment`; `--skip-snapshots` reconstruction path uses `_outage_snapshot_dest_fqn` directly; warning log updated to mention tables-to-drop rather than datasets-to-drop. 1136 → 1080 LOC (-56 net).
- `tests/test_pipe_gaps_outage_recovery.py`: 5 obsolete tests removed (`_snapshot_dataset_name_*` × 3, `_snapshot_table_names_*` × 2); 5 new tests added (`_outage_snapshot_dest_fqn_*` × 3, `_matches_snapshot_into_experiment` synchronisation test, `_snapshot_source_at_rejects_basename_collision`). Full suite: 332 passing.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-08 `#### Changed` entry above the M1 `#### Added`.
- This Plan changelog entry.
- `docs/snapshot-dataset-migration-2026-06.md`: M2 row in the migration table flipped from "Not started" to "Landed 2026-06-08"; status header updated.

**Sections NOT moved.** No live cloud smoke run in this commit (Tier B pre-merge check is optional per the refactor-discipline working agreement; unit tests + the synchronisation test cover the mechanical correctness). The first real user of `--skip-snapshots` after this lands will exercise the FQN-reconstruction path live; the synchronisation test is the structural guarantee that it'll match what's actually on disk.

### 2026-06-08 — M1 landed: `dit.bq.snapshot_into_experiment(...)` helper (canonical-dataset migration step 1 of 5)

First migration PR off the audit recorded in the entry just below. Pure addition under `src/dit/bq.py`: `snapshot_into_experiment(source_table, *, experiment_id, role, expiration_days=7, as_of=None, if_existing="skip", project=DEFAULT_PROJECT) -> str`. Constructs the canonical dest FQN (`<project>.tech_great_expectations.dit_exp_<sanitised(experiment_id)>_<sanitised(role)>_<source_table_name>`) and delegates to the existing `snapshot_table` with the right `expiration` (computed as `_utc_now() + timedelta(days=expiration_days)`). Returns the dest FQN so callers can use it directly for downstream pipeline args.

**Locked design decisions** (per [`docs/snapshot-dataset-migration-2026-06.md`](docs/snapshot-dataset-migration-2026-06.md)):
- Single-table helper; callers loop themselves (defer `snapshot_many_into_experiment` until a 4th consumer wants it — duplicate-until-3).
- `if_existing` modes are `"skip"` (default, idempotent) and `"fail"` only in M1. The `"verify_as_of"` mode documented in `snapshot_table.__doc__` is deferred until after M5 so the helper's API surface stays small across the migration.
- Sanitisation rule: `-` → `_` applied to BOTH `experiment_id` AND `role` (matches the legacy `_sanitize_for_dataset` shape in the three workflow files; also prevents a freeform `role` from producing a BQ table id that needs special quoting — Copilot review catch on PR #56).
- Returns the dest FQN string.
- `project` defaults to `world-fishing-827` but is overridable (the cross-org dodge path: when both source and dest must live in the same org, callers route through e.g. `gfw-int-vms-v3`). Docstring describes the canonical home as `<project>.tech_great_expectations` so the override path isn't misleading — Copilot review catch on PR #56.

**Sections moved.**
- `src/dit/bq.py`: added `CANONICAL_DATASET = "tech_great_expectations"` constant; `_utc_now()` indirection for test mocking; `snapshot_into_experiment(...)`.
- `tests/test_bq.py`: 9 new mock-based tests (default dest + 7-day expiration, hyphen sanitisation on `experiment_id`, hyphen sanitisation on `role`, source FQN → table-name extraction, `as_of` plumbed into `FOR SYSTEM_TIME AS OF`, `if_existing="fail"` drops `IF NOT EXISTS`, explicit `if_existing="skip"` includes it, custom `expiration_days`, custom `project` threads through both the BQ client and the dest FQN). Full suite: 332 passing.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-08 `#### Added` entry.

**Sections NOT moved.** No consumer changes — the three workflows still create per-experiment datasets. M2 (outage_recovery), M3 (identity_match_key, folds in the satellite-offsets tactical fix), and M4 (port-visits ais.py per-table FQN flags) can ship in parallel after this lands. M5 (cross_version_ais) waits for M4.

### 2026-06-08 — Snapshot mechanism creates BQ datasets (footgun); migrate to single canonical dataset

Operational issue surfaced: three workflows (`workflows/port_visits/cross_version_ais.py`, `workflows/pipe_gaps/outage_recovery.py`, `workflows/pipe_segment/identity_match_key.py`) call `bigquery.Client.create_dataset(...)` to produce `dit_exp_<experiment_id>_*` snapshot datasets. Two real problems:

1. **IAM mismatch.** The Cloud Build SA `automated-testing@` lacks `bigquery.datasets.create` on `world-fishing-827`. The cloud path therefore fails any time these workflows try to create a fresh snapshot dataset; only laptop runs by users with broader perms succeed today. (Same root cause as the `--bq-temp-dataset` plumbing added much earlier for pipe-gaps' EXPORT-staging issue: the SA's project-level perms are intentionally narrow.)
2. **Dataset-explosion smell.** Per-experiment dataset creation litters the BQ project with one new dataset per cross-version experiment, dataset-level TTL or no — exactly the smell the narrow IAM is trying to prevent.

**History.** The shape was introduced 2026-05-15 in `cross_version_ais.py` with no recorded rationale (the Plan changelog records what was built, not why datasets specifically). Reading the code, the implicit reason is **`workflows/port_visits/ais.py`'s `--source-dataset-stem` contract**: ais.py reads hard-coded table names from `<stem>_internal.messages_positions` / `<stem>_published.{segment_info,segs_activity}`, so for cross_version_ais to substitute snapshotted inputs it had to manufacture two datasets matching the stem-with-halves pattern. `outage_recovery.py` and `pipe_segment/identity_match_key.py` then inherited the shape by mimicry (both contain "mirrors `cross_version_ais._ensure_dataset`" comments) without needing the stem indirection — they construct FQNs explicitly. So two of three call sites use datasets only because the first one did.

**Decision: Option 1a — All snapshots in `world-fishing-827.tech_great_expectations`, per-table `expiration_timestamp` for TTL, ais.py grows per-table FQN flags.** Aligns with the principle that all dit BQ artifacts live in one canonical dataset; closes the dataset-create-permission issue across all three workflows; replaces dataset-creation with strictly more flexible per-table TTL (BQ supports `OPTIONS(expiration_timestamp=...)` natively, verified in the 2026-06-05 cross-org probes); simplifies the cancel-run reasoning (table-level-only guard becomes the only protection needed — no dataset-shaped values to skip); and structurally enforces "everything in `tech_great_expectations`" going forward.

**Alternatives considered.** Pre-creating a small fixed set of datasets via Terraform (e.g. `dit_exp_port_visits_internal` etc.) was on the table — preserves ais.py's `--source-dataset-stem` contract unchanged. Declined: adds 4+ permanent dit-owned datasets, requires admin coordination, and doesn't realize the canonical-dataset principle. A hybrid where only `cross_version_ais.py` was left alone was also declined: ais.py's per-table FQN flags are independently well-motivated (the workflow-reconciliation review already flagged the stem indirection as inconsistent with the per-table flag shape used by pipe-gaps and pipe-events).

**Migration sequence (each PR independently shippable).** Full plan with locked design decisions, dependency graph, per-PR pre-merge checks, and acceptance criteria lives in [`docs/snapshot-dataset-migration-2026-06.md`](docs/snapshot-dataset-migration-2026-06.md). Summary:
1. **`dit.bq.snapshot_into_experiment(source_table, *, experiment_id, role, expiration_days=7, project=PROJECT)`** — new helper. Constructs `<project>.tech_great_expectations.dit_exp_<sanitised(experiment_id)>_<sanitised(role)>_<source_table>` and calls `snapshot_table` with the right `expiration` parameter. Pure addition. ~30 LOC + tests.
2. **Convert `pipe_gaps/outage_recovery.py`** — drop `_ensure_snapshot_dataset` + `_snapshot_dataset_name`; use `snapshot_into_experiment(role="outage_pre" | "outage_post", ...)`. ~50-80 LOC net reduction.
3. **Convert `pipe_segment/identity_match_key.py`** — same shape, `role="pipe_segment"`. Folds in the `--snapshot-dest-project` tactical fix for the `--include-satellite-offsets` latent cross-org bug. ~30 LOC net reduction.
4. **Add per-table FQN flags to `port_visits/ais.py`** — `--source-messages-fqn`, `--source-segment-info-fqn`, `--source-segs-activity-fqn`. Keep `--source-dataset-stem` working when those are absent (additive, backward-compat). ~30 LOC.
5. **Convert `port_visits/cross_version_ais.py`** — drop `_ensure_dataset` + `_snapshot_stem`; use `snapshot_into_experiment(role="cross_version", ...)`; pass per-table FQN overrides through to ais.py. ~60 LOC net reduction. **Removes the transitional legacy-dataset protection rule from `CLAUDE.md` § Working agreements when it lands.**

**Sections moved (this commit).**
- `CLAUDE.md` § Working agreements — the "Don't manually delete shared `dit_exp_*` datasets" bullet rewritten to lead with the canonical-dataset principle. The legacy-dataset protection rule kept as a transitional note until the migration finishes; will be removed when PR sequence step 5 lands.
- This Plan changelog gains the entry you're reading.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-08 `#### Changed` entry citing the policy + deferred migration.
- `README.md` § Features cancel-run-control-plane bullet — rephrased so the canonical-dataset principle leads, the table-level-only guard supports it.
- `docs/workflow-reconciliation-2026-06.md` § 3-a — the "snapshot dataset machinery is duplicated three times" candidate now points at the migration sequence above.
- `docs/snapshot-edge-cases-2026-06.md` § 4 + § 5 — forward note that the dataset shape is being migrated away from; the cross-org guard recommendation and the pipe-segment `--snapshot-dest-project` tactical fix both still apply.

**Sections NOT moved in this commit** (preserve accuracy of current behaviour; will fold in with the relevant migration PRs):
- The three workflow docstrings that describe creating snapshot datasets (`cross_version_ais.py:24`, `outage_recovery.py:233`, `identity_match_key.py:18`) — they describe behaviour that is still current.
- `docs/architecture.md` Mermaid diagram (line 146) showing `dit_exp_[exp-id]_{internal,published}` — same.
- `docs/run-cache.md` line 122 / `docs/run-cache-impl.md` line 68 — describe the current cache schema's interaction with `dit_exp_*` datasets; update with the migration PRs.

### 2026-06-05 — Workflow reconciliation review + snapshot-mechanism edge-case audit (point-in-time analyses)

Two new docs filed under `docs/` as point-in-time design analyses (the kind we'd otherwise lose to chat transcripts):

- [`docs/workflow-reconciliation-2026-06.md`](docs/workflow-reconciliation-2026-06.md) — holistic review of the six workflows, what's shared, what diverges by necessity vs by accident, and where the staging/AIS/VMS defaults should live (in-tree `dit.cohorts` recommended; composer-derived defaults declined as premature).
- [`docs/snapshot-edge-cases-2026-06.md`](docs/snapshot-edge-cases-2026-06.md) — empirical audit of `dit.bq.snapshot_*` against views (fail-fast with a clear BQ error — safe) and cross-project / cross-org snapshots (same-org works correctly; cross-org fails fast). Surfaces one **latent bug**: `workflows/pipe_segment/identity_match_key.py --include-satellite-offsets` snapshots from `gfw-int-pipe-v3` (org `115316357079`) into `world-fishing-827` (org `433637338589`); has never worked. Fix is a `--snapshot-dest-project` flag mirroring `outage_recovery.py`.

Both docs are dated point-in-time (2026-06; revisit when a fourth workflow lands or composer-dags configs become a more frequent moving target). They cross-reference each other (the reconciliation doc's snapshot-consolidation candidate is the audit doc's `if_existing="verify_as_of"` mode + Guard B; the same code touch reasonably ships them together).

**Sections moved.** Two new `docs/` files; one entry in this Plan changelog. No code changes.

**Highest-leverage takeaways** (so the body doesn't have to be re-read each time):
- The biggest correctness risk in tree is `_make_config` / `_cfg_to_cli_flags` / `_build_pipeline_for` / `_run_pipeline` duplicated between `pipe_gaps/mode_equivalence.py` and `pipe_gaps/outage_recovery.py` (~200 LOC). Sibling-level `workflows/pipe_gaps/_detect.py` is the proposed fix.
- The most surprising operational fact: "GFW" colloquially spans **two GCP organizations** (`gfw-int-vms-v3` + `gfw-int-pipe-v3` in org `115316357079`; `world-fishing-827` + `gfw-research` + `gfw-int-infrastructure` in org `433637338589`). Cross-org snapshots fail fast — this is the root of PR #45's incident and the pipe-segment satellite-offsets latent bug.
- `dit.cohorts` (in-tree cohort dataclass with distinct `data_start` / `data_end` / `snapshot_date` fields) is the recommended structural fix for the cohort-name-vs-data-window confusion that bit twice in 2026 (PR #37 pipe-events flip; PR #45 outage-recovery flip).

### 2026-06-04 — Laptop apache-beam pin symmetry with the cloud path (fix the Makefile, not the runner)

Live smoke of `workflows/pipe_gaps/outage_recovery.py` from a laptop venv failed Dataflow submission with `"Pipeline construction environment and pipeline runtime environment are not compatible. Submission environment: beam:version:sdk_base:apache/beam_python3.12_sdk:2.73.0. Runtime environment: beam:version:sdk_base:apache/beam_python3.12_sdk:2.71.0."`. The laptop venv had `apache-beam==2.73.0` (pip resolved pipe-gaps' permissive `apache-beam[gcp]~=2.71` to the newest 2.x at install time); the canonical `pipe-gaps:v0.10.0` worker image was built when 2.71 was current and is frozen at 2.71.0. The cloud path doesn't hit this because `cloudbuild-dit.yaml`'s `_BEAM_VERSION` substitution + per-pipeline default in `Makefile` (formerly the `ifeq ($(PIPELINE),pipe-gaps) BEAM_VERSION ?= 2.71.0`) is threaded into a uv `--constraint` at install time. The laptop install targets (`install-pipe-gaps` / `-ref` / `snapshot-pipe-gaps`) had no equivalent — pip resolved beam freely against `~=2.71` and drifted.

**Diagnosis-then-design exchange with the dit maintainer was decisive.** A first cut proposed a structural migration of pipe-gaps' workflows from `dit.runners.dataflow` (in-process Beam) to `dit.runners.docker` (submitter ≡ worker container, like port-visits / pipe-events / pipe-segment already do). That would have required three coordinated upstream `pipe-gaps` CLI changes (`--bq-temp-dataset`, `--labels` on `detect`, unknown-args passthrough to Beam options) to preserve dit's existing hooks (`_DagFactoryWithTempDataset`, label stamping, free-form Beam pipeline options via `**unknown_parsed_args`). Maintainer pushback was sharp and correct: the runner asymmetry is **pipeline-driven, not stylistic** — pipe-gaps exposes a `gfw.common.beam.pipeline.Pipeline`-shaped factory that the in-process runner consumes cleanly, while the other three pipelines don't (Beam-via-container / BQ-SQL-via-container). `dit.runners.dataflow` exists for substantive reasons, the 522 LOC of two runners isn't load-bearing maintenance, and the right fix for the Beam-drift footgun is a ~5 LOC laptop-pin in the Makefile, NOT a coordinated multi-repo refactor of a working primitive. The "stop-gap" framing in the first proposal was mis-labelled — that *was* the fix.

**Sections moved.**
- `Makefile`: extracted per-pipeline beam pins (`PIPE_GAPS_BEAM_VERSION = 2.71.0`, `ANCHORAGES_PIPELINE_BEAM_VERSION = 2.69.0`, `PIPE_SEGMENT_BEAM_VERSION = 2.56.0`) as top-level constants used by both paths. Added target-specific `BEAM_VERSION` overrides on `install-<pipeline>` / `install-<pipeline>-ref` / `snapshot-<pipeline>` / `install-all` (with auto-apply — no `PIPELINE=` arg required), plus a `WITH_BEAM_CONSTRAINT` macro using POSIX `mktemp` (not bash `<(...)` process substitution, which doesn't work under `/bin/sh` default Make recipes). Existing `ifeq ($(PIPELINE),...)` cloud-path block now references the same constants for DRY. `pipe-events` deliberately skips the pin (no canonical beam version recorded; BQ-SQL-via-container shape doesn't care about laptop beam).
- `cloudbuild-dit.yaml`: `_BEAM_VERSION` comment block rewritten to call out that the Makefile constants are the single source of truth, both paths read them, and bumping a worker image with a different beam pin is a one-place constant update.
- `CLAUDE.md` § Working agreements gains a "Beam-version pin symmetry across laptop and cloud installs" bullet stating the rule explicitly + the upstream `~=2.X` PEP-440-permissive drift mechanism the constraint locks down.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-04 `#### Fixed` block citing the symmetry.

**Trade-off accepted.** `install-all` pins to `PIPE_GAPS_BEAM_VERSION` (2.71.0) because that's the only pipeline whose laptop submitter actually is the laptop venv (others use docker runner). The other pipelines' `~=` ranges still accept 2.71.0 so the install succeeds; if anyone uses an `install-all` venv to submit a *port-visits* or *pipe-segment* run in-process (currently impossible — both use docker runner — but hypothetically), they'd hit the same drift class. Documented as a known caveat in the recipe comment.

**Why the bigger migration isn't dead, just not justified by this evidence.** If pipe-gaps later wants the three upstream CLI changes (`--bq-temp-dataset`, `--labels` on `detect`, unknown-args passthrough) for independent reasons — e.g. to make a future docker-runner path possible without coordinated change — they're useful on their own merits. Just not load-bearing for THIS bug.

### 2026-06-04 — Outage-recovery default-date fix + staging-cohort lesson (data window ≠ snapshot date)

A live smoke of `workflows/pipe_gaps/outage_recovery.py` against the staging defaults set in PR #45 failed twice on author-introduced defaults, in a way that's worth pinning into the working agreements so it doesn't recur on the next workflow:

1. **VMS-first failure (PR #45 first draft).** The workflow's initial defaults pointed `--source-messages` / `--source-segments` at `gfw-int-vms-v3.pipe_vms_v3_internal.*` while the snapshot destination defaulted to `world-fishing-827` — different orgs. `CREATE SNAPSHOT TABLE ... CLONE` rejected immediately ("Cannot snapshot tables across projects that are in different orgs"). The root cause was reading the workflow's *intent* ("simulate the prod-VMS bug surface") as a **default**, not as an **opt-in**. The fix in PR #45 flipped defaults to the staging cohort (same project as the dest → no cross-org block) and reserved the prod-VMS shape as an explicit override path, mirroring `mode_equivalence.py`'s established staging-by-default precedent.

2. **Wrong-date-range failure (smoke launched 2026-06-03).** With sources fixed, the next live attempt used the workflow's `DEFAULT_OUTAGE_START = "2024-08-22"` / `DEFAULT_OUTAGE_END = "2024-08-29"` — chosen because the cohort name `pipe_ais_test_202408290000` looked like a 2024 dataset and the suffix matched the snapshot date. The Dataflow job ran cleanly but processed zero rows: the cohort name is the **upstream snapshot date**, NOT the data date, and the actual messages inside are **2020 AIS** (verified via `INFORMATION_SCHEMA.PARTITIONS` — 12 monthly partitions, 2020-01 to 2020-12). `mode_equivalence.py` already encoded the right window (`DEFAULT_START = "2020-01-01"` / `DEFAULT_END = "2021-01-01"`); the new workflow re-derived defaults from the cohort *name* instead of mirroring the sibling workflow's already-correct values. Defaults flipped to `2020-08-22` / `2020-08-29` (a 7-day slice that mirrors the previous shape but lands in the data window).

**Unifying lesson — new workflow defaults belong to two existing precedents, not first-principles guessing.** Both failures shared a shape: the *workflow author's first cut* re-derived defaults from a model of the world (the source's "natural" project, the cohort's "natural" year) instead of from the workflow family's existing canon. The corrective rule, now baked into the Working agreements bullet on staging-by-default:
- **Mirror the existing workflow in the same family** for source FQNs and for date defaults. `workflows/pipe_gaps/mode_equivalence.py` is the canon for pipe-gaps; `workflows/port_visits/ais.py` for port-visits; `workflows/pipe_events/fishing.py` for pipe-events.
- **Verify the data window against `INFORMATION_SCHEMA.PARTITIONS`** for the source table before committing date defaults — reading the cohort name as a year is the cheapest way to ship a workflow that runs cleanly against zero rows.
- The cohort name `pipe_ais_test_202408290000` carries the snapshot date by convention; that date does NOT travel with the data. Document any data-window vs. snapshot-name skew on the cohort row in `README.md` § "Staging data sources".

**Sections moved.**
- `workflows/pipe_gaps/outage_recovery.py`: `DEFAULT_OUTAGE_START` / `_END` flipped from `2024-08-22` / `2024-08-29` to `2020-08-22` / `2020-08-29`; the leading comment block now states explicitly that the cohort name is the snapshot date (not the data date) and cites `mode_equivalence.py` + `INFORMATION_SCHEMA.PARTITIONS` as the verification path.
- This file (`CLAUDE.md`) § Working agreements — the staging-by-default bullet gains a sub-bullet on date-range defaults (mirror the sibling workflow; verify via `INFORMATION_SCHEMA.PARTITIONS`; cohort name = snapshot date, not data date).
- `README.md` § "Staging data sources" — adds a "Cohort name vs. data window" paragraph capturing the same point for outside readers, with the concrete 2020-data, 2024-name mismatch spelled out.
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-04 `#### Fixed` block.

### 2026-06-03 — `dit_docker.run` gains `container_env` for passing env vars *into* the container

First pipe-segment workflow smoke surfaced a real gap in the runner API: `dit_docker.run(env={...})` sets env on the HOST `docker` / `docker compose` subprocess but never reaches the inner container, and there was no clean way to inject `-e KEY=VALUE` flags. Beam's `WriteToBigQuery` inside the pipe-segment v5.0.x dev image constructs its own `google-cloud-bigquery` client whose default-project resolution walks `GOOGLE_CLOUD_PROJECT` env → ADC metadata; the pipeline option `--project=...` is read earlier by Beam and isn't forwarded to that internal client. Without the env, the smoke failed at `WriteFragments/BigQueryBatchFileLoads/...` with `OSError: Project was not passed and could not be determined from the environment`. `examples/example_segment.sh` already documented the workaround (inline `-e GOOGLE_CLOUD_PROJECT=...` on the docker compose command); the runner just didn't expose it.

**Added `container_env: dict | None = None` to `dit.runners.docker.run`.** Emits sorted `-e KEY=VALUE` flags on both the published-image (`docker run`) and `build_from_source` (`docker compose run`) paths, after `--entrypoint` and before the image/service positional (docker rejects `-e` after the positional). Default `None` produces no `-e` flags — byte-identical to existing callers (pipe-gaps, port-visits, pipe-events). 7 new tests in `tests/test_runners_docker.py` cover the default-no-emission, both runner paths, ordering-before-positional, sorted-multi-key, and `env` vs `container_env` separation cases. Full suite: 306 passing.

**Sections moved.** `src/dit/runners/docker.py` `run()` signature and docstring (`env` explicitly contrasted with `container_env`). `docs/conventions.md` gains a new "Container env vars (workflow-driven, via `container_env=...`)" subsection after "Auth in the cloud path (ditbox)" — distinguishes the two similarly-named parameters and cites the pipe-segment smoke as the surfacing case. `CHANGELOG.md` § [Unreleased] gains a top "Added" entry. No behaviour change for any existing workflow; this is purely a new capability that the in-flight pipe-segment workflow (PR #44) will adopt in a follow-up change to its `_run_pipe_subcommand`.

**Trade-off accepted.** `container_env` is a public parameter on the runner surface; the docstring + conventions.md doc both call out the "env vs container_env" footgun explicitly so callers don't mix them up. If a third workflow needs this for the same `GOOGLE_CLOUD_PROJECT` use case, we'd consider lifting it into a shared default rather than each workflow re-passing it — flagged but not pursued yet (one consumer is too few to extract a pattern).

**Followup (Copilot PR #48 comment, addressed).** The runner emits an INFO-level docker command log line (`"docker: %s" % cmd`) that would have leaked whatever values a workflow passes via `container_env`. Today's sole consumer is the non-sensitive `GOOGLE_CLOUD_PROJECT` project id, but the runner shouldn't be a silent leak vector if a future workflow ever wires a token-shaped value. Added `_redact_e_flags(cmd)` that joins `cmd` for logging with every `-e KEY=VALUE` rewritten to `-e KEY=<redacted>` — structural redaction ("any `-e` flag's value"), not key-allowlist based, so the runner stays safe by default rather than relying on every new caller to opt out. The real `cmd` still goes to `subprocess.run` unchanged. One additional test in `tests/test_runners_docker.py` (`test_container_env_value_redacted_in_log`) pins the redaction (asserts neither `hunter2` nor `world-fishing-827` appear in the log text while `SECRET_TOKEN=<redacted>` + `GOOGLE_CLOUD_PROJECT=<redacted>` both do, AND the real subprocess call still received the un-redacted values). Total runner-test count: 32; full suite 307.

### 2026-06-03 — ditbox-for-pipe-events live verification + pipe-events SQL non-determinism finding

First successful end-to-end run of `make dit-cloud PIPELINE=pipe-events` against the AIS-staging cohort (build `e6f06a00-7a0e-4533-aede-e136f97301a4`, ~47 minutes). Closes the "user-gated validation" follow-up flagged across PR #34, #36, #39, #40, #42. Every layer of the stack now verified live: Cloud Build submission → ditbox step → canonical pipe-events image pull (read-only from `gfw-int-infrastructure/publication/...:v4.2.17`) → 12 nested `docker run` invocations under `--network=cloudbuild` → fake metadata server → `automated-testing@` ADC → BQ calls → 4-step incremental fishing-events chain × 3 modes × 2 score fields → output tables + views → `compare_all` verdict → exit code propagation.

**Five-build debugging cascade got us there.** Each build's failure exposed a real bug or staging-data issue, fixed before the next iteration:
1. `gcloud builds submit` rejected `$DIT_ADC_TOKEN` as a build substitution → escape with `$$` (PR #38).
2. Pipe-events parser rejected `--labels` at the wrong nesting → move to per-operation block as `-labels` (also PR #38).
3. google-auth `invalid_client` on refresh of placeholder-OAuth ADC JSON → pivot to `--network=host` (PR #39, later corrected).
4. BQ 403 "API not used in project 1034185025654" → inject `GOOGLE_CLOUD_QUOTA_PROJECT=world-fishing-827` (PR #40, later removed).
5. BQ 403 `USER_PROJECT_DENIED` even after IAM grant → diagnosed via metadata-server probe that `--network=host` lands the sibling on the docker-daemon-host's network (Google-managed `cloudbuild-untrusted@argo-prod-*`), not the build step's. Pivot to `--network=cloudbuild` (PR #42).

After PR #42 landed and the user fixed two staging-cohort data issues (stale PVIS schema; broken `identity_core`/`identity_authorization` views pointing at a non-existent `pipe_ais_v3_published` dataset), the run completed cleanly.

**Pipe-events SQL non-determinism finding (real, upstream, low-priority).** The successful run reported 92-97% of rows "differing" across modes, but inspection of 500+ rows showed **zero semantic differences**. The signal traces to two `STRING` columns where pipe-events serialises structured data via `TO_JSON_STRING(...)` inside its SQL:

- `event_info`: float-precision drift from non-associative `SUM`/`AVG` across different partition boundaries (`bf` = full year window; `bfd`/`bftruncate` = day-by-day). Values agree to ~15 significant digits; last-bit drift only.
- `event_vessels.public_authorizations`: `ARRAY_AGG(STRUCT(rfmo, has_publicly_listed_authorization))` without `ORDER BY` (line 358 of `assets/bigquery/fishing-events-4-authorization.sql.j2`). Same multiset of authorisations, different element order per partition shape.

These are byte-level diffs in JSON-encoded strings, so `table_identical_checks`'s native-ARRAY canonicalisation (`_array_canonical_sql` in `backend/query_builder.py`) doesn't apply — the columns reach table-check as opaque `STRING` and get byte-compared.

**Recommendation for pipe-events** (out of dit's scope): add `ORDER BY` to the `ARRAY_AGG` — eliminates ~50% of the noise, zero risk. Float noise harder to chase; possible to ROUND() before serialising if bit-perfect matching is desired.

**Decision on the dit / `table_identical_checks` side: DEFERRED.** A detailed feature spec for "JSON-aware comparison for STRING columns containing serialised JSON" was drafted in-session (parse + recursive key sort + opt-in deep array sort + opt-in float tolerance on nested numerics; Python-side post-process for the diff set). The spec is filed as institutional context but **not pursued** — this is a pipe-events SQL non-determinism issue, not a comparison-tool gap. Reopen the feature only if another pipeline starts pushing structures through JSON-string columns.

**Sections moved.**
- `CHANGELOG.md` § `[Unreleased]` gains a 2026-06-03 `#### Verified` block above the existing `#### Fixed` (the PR #42 entry).
- This Plan changelog gains the entry you're reading.
- `README.md` § "Roadmap" Phase 3 row updated: status flips from "Code complete + pending live e2e" to "Verified live 2026-06-03".
- Memory updates: new [[cloudbuild-metadata-server-topology]] (architectural lesson + the two-metadata-server topology + which network to attach siblings to); new [[dit-pipe-events-cloud-verified]] (milestone record with the five-build cascade + pipe-events finding); [[next-stages-m5-pipe-events]] rewritten — auth section reflects final `--network=cloudbuild` (not the falsified `file-mount` or `--network=host`); "remaining work" updated.

**Operational follow-up.** The PR #40-era `roles/serviceusage.serviceUsageConsumer` binding on `automated-testing@` can be revoked — it addressed nothing real (the actual caller under `--network=host` was a Google-managed SA we couldn't have granted anything to anyway).

**Method note.** Both prior pivots (PR #34 file-mount, PR #39 `--network=host`) were theoretical decisions falsified by live evidence; the corrected understanding came from a targeted metadata-server probe + a focused web-research pass on Cloud Build's nested-docker auth patterns. Worth remembering: **when a design touches Cloud Build's runtime topology, probe the actual identity the runtime delivers before committing to the design** — the documentation lags reality, and "looks like it should work" is not "works." The probe is a self-contained yaml that runs in ~30 seconds.

### 2026-06-03 — Cloud auth re-pivot: `--network=host` → `--network=cloudbuild` (build-step's fake metadata server, not the daemon-host's real one)

The 2026-06-02 `--network=host` pivot was based on an incomplete model of Cloud Build's runtime topology. Live evidence from build #4 (`USER_PROJECT_DENIED` even after granting `roles/serviceusage.serviceUsageConsumer` to `automated-testing@`) and a focused metadata-server probe revealed that **two metadata servers coexist on the build VM**:

- A **fake metadata server** on the docker network literally named `cloudbuild`, returning OAuth tokens for the user-configured `serviceAccount:` (`automated-testing@`). Every build-step container is auto-attached to this network — which is why the build step itself sees `automated-testing@`.
- The **real metadata server** on the VM's default network namespace, returning the Google-managed `cloudbuild-untrusted@argo-prod-*` identity (the docker daemon host).

`docker run --network=host` puts the sibling container on the daemon's host network — i.e. the real metadata server — so it sees the Google-managed identity, NOT the build SA. We confirmed this empirically with two probes:

```
host build step:                automated-testing@world-fishing-827        ✓
nested w/ --network=host:       cloudbuild-untrusted@argo-prod-us-west1    ✗
nested w/ --network=cloudbuild: automated-testing@world-fishing-827        ✓
```

`--network=cloudbuild` is the documented sibling-container pattern (see `cloud-build-local`'s open-source `metadata.go`, [earthly/earthly#1628](https://github.com/earthly/earthly/issues/1628), Imre Rad's "Google Cloud Build under the hood") that re-attaches the sibling to the fake metadata server. This is the architectural fix the previous two pivots (file-mount ADC → `--network=host` → `--network=cloudbuild`) were converging on; we got there by elimination + targeted research after the second falsification.

**Decision: pivot to `--network=cloudbuild`.** Same shape of design — no on-disk credential material, the inner workload identifies as the build SA via standard ADC discovery — but using the docker network where the build SA's tokens are actually served. The PR #40 `GOOGLE_CLOUD_QUOTA_PROJECT=world-fishing-827` env injection is also **removed**: it was treating a symptom of the wrong-identity bug (the host-network metadata server returns a Google-managed SA whose default quota project isn't ours), not a real issue. The fake metadata server returns tokens whose default quota project is already `world-fishing-827`.

**Sections moved.**
- `src/dit/runners/docker.py`: `_apply_cloud_mode` now emits `["--network=cloudbuild", ...kept volumes]` (no quota-project env); constants renamed (`_CLOUD_MODE_QUOTA_PROJECT` → `_CLOUDBUILD_NETWORK`); module + function docstrings rewritten with the corrected fake-vs-real metadata-server model + both prior designs (file-mount, `--network=host`) preserved as institutional memory.
- `tests/test_runners_docker.py`: 18 cloud-mode tests updated — assertions flipped from `--network=host` to `--network=cloudbuild`; the `_QUOTA_PROJECT_FLAGS` constant + every reference to it removed; new `test_apply_cloud_mode_no_quota_project_env` test pins the removal so it doesn't sneak back; assertion names updated. Full suite: 299 passing.
- `cloudbuild-dit.yaml`: comments rewritten to describe the fake-vs-real architecture and reference both falsified prior designs.
- `docs/conventions.md` § "Auth in the cloud path (ditbox)": three-context table updated (ditbox row now describes `--network=cloudbuild`); "Why" paragraph rewritten to explain the fake-vs-real metadata server distinction; two falsified designs preserved as institutional memory with date+PR references.
- `README.md` § ditbox auth paragraph rewritten.
- `CHANGELOG.md` § `[Unreleased]` gains a top 2026-06-03 `#### Fixed` block.

**Operational follow-up.** The PR #40-era `roles/serviceusage.serviceUsageConsumer` IAM binding on `automated-testing@` can be revoked — it addressed nothing real (the actual caller under `--network=host` was a Google-managed SA we couldn't have granted anything to anyway).

**Trade-off accepted.** None new — the surface area is smaller than `--network=host`'s was: the sibling container shares only a docker network with the build's fake metadata server, not the VM's network namespace. Live-evidence-confirmed, documented, and matches Cloud Build's intended sibling-container contract.

**Future architectural upgrade (unchanged).** Migrating ditbox to GKE / Cloud Run Jobs would recover prod's literal keyless model (Workload Identity scoped to a KSA). Reserved for when longer-term needs co-justify the architectural shift. For now `--network=cloudbuild` is the right answer.

**Method note.** Both prior pivots (PR #34, PR #39) were theoretical decisions falsified by live evidence; the corrected understanding came from a targeted metadata-server probe + a focused web-research pass on Cloud Build's nested-docker auth patterns. Worth remembering: when a design touches Cloud Build's runtime topology, probe the actual identity the runtime delivers before committing to the design — the documentation lags reality, and "looks like it should work" is not "works."

### 2026-06-02 — Cloud auth pivot: bind-mounted ADC file → `--network=host` (metadata-server access)

First live cloud run (`make dit-cloud PIPELINE=pipe-events`, build `dab02540`) falsified the assumption underpinning PR #34's cloud-auth design. The placeholder-`authorized_user` ADC JSON we bind-mounted was rejected by the older `google-auth` in pipe-events' Python 3.8 image — it tries to refresh `authorized_user` credentials **before** the first API call, ignores the pre-issued `token` field, and the refresh against placeholder OAuth client material failed with `invalid_client`. The intended "refresh fails loudly after the ~60-min TTL" failure mode actually fires before the first API call.

**Decision: pivot to `--network=host`** (Option C from the earlier auth-options exploration, previously declined for security reasons). dit's docker runner now adds `--network=host` to the inner container when cloud mode is on, so the container shares the build VM's network namespace and reaches Cloud Build's metadata server (`169.254.169.254`) for ADC. No on-disk credential material; the container never holds a long-lived secret — same shape as prod (which gets ADC via GKE's metadata server through Workload Identity).

**Why the earlier "declined" decision now changes.** The argument against `--network=host` was that it "trades a cosmetic-JSON smell for a structural shared-network-namespace concession." That argument was theoretical; the failure of the file-mount approach is concrete. And the practical surface increase on an ephemeral per-build VM with no co-tenancy and only the build's own steps running is essentially zero. Reviewing the trade-off honestly with live evidence in hand: the cosmetic-JSON shape doesn't matter if it doesn't *work*.

**Sections moved.**
- `src/dit/runners/docker.py`: `_apply_cloud_auth_mode` → `_apply_cloud_mode`; helper now returns `["--network=host", ...kept volumes]` when active (no bind-mount); env var renamed `DIT_CLOUD_AUTH_ADC` → `DIT_CLOUD_MODE` (any non-empty value triggers); docstrings rewritten; references to the file-mount approach kept as historical context in the helper's docstring.
- `cloudbuild-dit.yaml`: the `write-adc` step + its substantial comment block dropped entirely; the `dit-run` step's `DIT_CLOUD_AUTH_ADC=/workspace/dit-adc.json` env replaced with `DIT_CLOUD_MODE=1`; `waitFor: ['write-adc']` removed (dit-run is now the only step).
- `tests/test_runners_docker.py`: 18 cloud-mode tests rewritten to assert `--network=host` presence (helper + both run-paths + laptop-mount-drop + log hygiene).
- `tests/test_pipe_events_fishing.py`: the single `monkeypatch.delenv("DIT_CLOUD_AUTH_ADC", ...)` updated to `DIT_CLOUD_MODE`.
- `docs/conventions.md` § "Auth in the cloud path (ditbox)": three-context table updated (ditbox row now describes `--network=host`); "Triggered by" paragraph updated for the new env var; "Why metadata-server" paragraph added recording the live-evidence pivot + the trade-off accepted; the "Hardening considered and declined" paragraph rewritten — the dedicated-runner-SA case stands, but the `--network=host`-was-also-declined claim is now stale (it's the path we just adopted).
- `CHANGELOG.md` § `[Unreleased]` gains a top 2026-06-02 `#### Changed` bullet. The 279-test suite continues to pass.
- `README.md` § "ditbox-for-pipe-events" paragraph rewritten to reflect `--network=host` mechanism.

**Trade-off accepted.** Inner container shares the build VM's network namespace. Mitigated by Cloud Build's per-build-ephemeral VM model + no co-tenancy + sequential build steps. Worth re-evaluating if ditbox ever moves to a shared-runtime environment.

**Future architectural upgrade (still on the table).** Migrating ditbox to GKE / Cloud Run Jobs would recover prod's literal keyless model: the inner workload gets metadata-server ADC via Workload Identity, scoped to its own KSA, without any host-network sharing. Reserved for when longer-term needs co-justify it. For now, `--network=host` matches the security profile we actually need.

### 2026-06-02 — `workflows/pipe_events/fishing.py` defaults: pipe3 → staging; one workflow covers all three bash variants

After landing both halves of ditbox-for-pipe-events and being ready for the first live run, surfaced that pipe-events ships **three** bash integration scripts (`staging-bf_bfd_bftruncate_async.sh`, `pipe3-bf_bfd_bftruncate.sh`, `pipe3-bf_bfd_bftruncate_async.sh`) and `fishing.py`'s defaults were inherited from the most expensive of the three (pipe3 sync = full prod cohort over 2012). pipe-events' own `CLAUDE.md` says "Always run staging first" — the wrong shape to fire by default.

Diffed the three scripts: they differ **only in defaults** — date window, tail days, source cohort, static-measures table. Same modes (`1_bf` / `2_bfd` / `3_bftruncate`), same 4-step docker chain, same comparison contract. So:

**Decision: one workflow file with staging defaults; pipe3 reachable via CLI overrides.** A separate `pipe3_fishing.py` would be ~40 lines of duplicate boilerplate for different default values — not worth it. The module docstring records the exact override invocations for pipe3-sync and pipe3-async, so the production-scale capability is preserved without a duplicate file.

**Sections moved.** `workflows/pipe_events/fishing.py`: module docstring rewritten (cite all three bash scripts; document the pipe3 override commands); `DEFAULT_START`/`DEFAULT_END` flipped (`2012-01-01`/`2013-01-01` → `2020-01-01`/`2021-01-01`); comment block above date constants rewritten to reference staging + cite the override path; the "Modes (...mirroring pipe3-...)" header generalised to "mirroring the staging/pipe3 bash scripts". `CHANGELOG.md` § [Unreleased] gains a top 2026-06-02 `#### Changed` bullet. Tests unchanged — they use explicit fixtures (`_args(start="2012-01-01", ...)`), not the new defaults — so the suite (279 tests) continues to pass.

**Trade-off accepted.** A `dit run workflows/pipe_events/fishing.py` with no overrides now hits the AIS test cohort in 2020 (cheap, intended), not pipe_ais_v3 in 2012 (expensive, unintended-by-default). Anyone explicitly running pipe3 has to type the overrides — friction in proportion to cost. The reverse (pipe3 by default) had the opposite ergonomics: cheap-day-by-default and expensive-day-by-default were both options; chose the cheap-by-default.

### 2026-06-02 — Image-availability half of ditbox-for-pipe-events: M-pivot-4 generalised; symmetric trigger across both consumers

Closes the second half of the ditbox-for-pipe-events story sketched in the 2026-06-01 planning entry (the auth half landed earlier the same day in PR #34). The existing M-pivot-4 kaniko auto-build (`src/dit/worker_image.py`, today produces Dataflow worker images for unreviewed Beam code) now serves dit's docker runner identically — same namespace (`gcr.io/world-fishing-827/dit/<pipeline>`), same kaniko machinery, same `:dit-<pipeline_commit>` tag scheme; only the consumer differs. With this PR `make dit-cloud PIPELINE=pipe-events` is image-side ready (live e2e is user-gated).

**Design correction along the way.** A first cut introduced a docker-runner-only `need_registry_image` switch with an asymmetric trigger (build for docker-runner cloud mode regardless of `unreviewed`, because pipe-events has "no upstream published image"). Then we verified, by tracing `composer-dags-production/gfw/pipes/v3/fishing_events.py` and listing the registry, that **pipe-events DOES publish canonical versioned images** at `us-central1-docker.pkg.dev/gfw-int-infrastructure/publication/github-globalfishingwatch-pipe-events:vX.Y.Z` (and a legacy mirror at `gcr.io/world-fishing-827/github.com/globalfishingwatch/pipe-events`). dit has read-only IAM to both (per the absolute prod-infra boundary). So the asymmetric-trigger justification evaporated and we **symmetrised**: same trigger for both consumers — build when `worker_image == default_worker_image` AND `unreviewed`; otherwise pull the canonical default. pipe-events's `DEFAULT_IMAGE_TAG` is now the prod-pinned canonical path (`...:v4.2.17`, matching `Versions.PIPE_EVENTS` in composer-dags).

**Sections moved.** `src/dit/worker_image.py`: renames + drop the docker-runner branch in `ensure_pipeline_image` + module docstring rewritten to describe the symmetric trigger. `src/dit/workflow.py:resolve_run_context`: drop `need_registry_image` parameter; drop `runner=runner` forwarding to `ensure_pipeline_image`. `workflows/pipe_events/fishing.py`: change `DEFAULT_IMAGE_TAG` to the canonical published path; drop the `cloud_mode` calculation; `args.image_tag = ctx.worker_image` unconditional; module docstring rewritten. `docs/conventions.md` § "Image namespace": drop the "(planned)" marker from pipe-events; restate the symmetric trigger; add a "Canonical upstream defaults" list. `tests/test_worker_image.py`: collapse the per-consumer trigger matrices into one symmetric matrix. `tests/test_pipe_events_fishing.py`: retarget the 4 cloud-mode tests around the unconditional stamping behaviour. `tests/test_workflow.py`: drop `need_registry_image` from the harness-forwarding assertion. `CHANGELOG.md` § [Unreleased] gains a top 2026-06-02 bullet.

**Trade-off accepted.** On laptop, a default-image-tag run of unreviewed pipe-events code (no `--build-from-source`) now triggers the M-pivot-4 kaniko build, requiring laptop gcloud + Cloud Build perms. This matches how Beam workflows on laptop already work for unreviewed code — same cost, same ergonomics, same submit path. The natural laptop inner-loop pattern for pipe-events remains `--build-from-source` (compose builds the working tree); the symmetric design changes only the default-no-flag behaviour.

**`--build-from-source` opts out at two levels.** Beyond the runtime opt-out (docker runner ignores `image_tag` and runs the compose `pipeline` service), `resolve_run_context` gains a `build_from_source: bool = False` parameter that, when True, bypasses `ensure_pipeline_image` entirely — avoiding an unnecessary kaniko submission for an unreviewed build-from-source run where the produced image would never be pulled. Beam consumers don't pass this; default keeps their behaviour unchanged.

**User-gated validation (out of scope here).** The live `gcloud builds submit` inside a real ditbox-in-Cloud-Build run, the resulting registry pull, and the docker-in-docker invocation with the auto-built image have not been exercised against live infra. Same gating shape as M5 / Phase 3 / PR #34 (cloud-auth half). The next step is a user-driven live `make dit-cloud PIPELINE=pipe-events ...` against the AIS-staging cohort.

### 2026-06-02 — Auth hardening (dedicated runner SA) considered and declined

After landing PR #34 (cloud-auth mode with `authorized_user`-shaped ADC + literal placeholder strings in `client_id`/`client_secret`/`refresh_token`), the documented next step had been to replace the placeholder shape with an `impersonated_service_account` ADC pointing at a new `dit-pipe-events-runner@` SA. Reconsidered: **drop it.** Reasoning:

- `automated-testing@`'s perms are already scoped — the absolute prod-infra boundary (see [[prod-infra-boundary]]) keeps it out of `gfw-int-infrastructure`, writes are dit-namespaced, tokens are ~1h-lived. A narrower runner SA reduces blast radius marginally but adds an SA + 2 IAM bindings to maintain without addressing a real threat.
- The placeholder-JSON shape is a *cosmetic* concern (literal `"placeholder"` strings + loud `invalid_grant` failure mode), not a security one. No silent fallback path.
- `--network=host` (Option C, metadata-server access from the inner container) was the obvious alternative once the new-SA path was off the table; reconsidered honestly and also declined — trades the cosmetic-JSON smell for a structural shared-network-namespace concession that reviews worse and gives a compromised container token-refresh-on-demand instead of a fixed-TTL leak window.
- Only path that materially changes the auth model is Option A (migrate ditbox to GKE / Cloud Run Jobs) — reserved as a future *architectural* upgrade.

**Sections moved:** `docs/conventions.md` § "Auth in the cloud path (ditbox)" — "Future hardening" subsection rewritten from "not yet implemented" to "considered and declined" with the explicit reasoning above. Memory `[[next-stages-m5-pipe-events]]` auth bullet updated to match (no further hardening planned). No code change.

### 2026-06-02 — Implement ditbox cloud-auth mode (token-only ADC bind-mount; short-lived; future hardening = impersonation SA)

Implementing the **auth half** of the ditbox-for-pipe-events story laid out in the 2026-06-01 entry. The **image-availability half** (M-pivot-4 generalisation: dit's existing kaniko auto-build pushing under `gcr.io/world-fishing-827/dit/<pipeline>` extended to feed dit's docker runner, not just Dataflow workers) **remains pending** — this PR is the auth half only. The two halves are independent on purpose: the auth mode lets a Cloud-Build-spawned `pipe-events` container reach BQ regardless of which image it pulls; the image-availability half decides what tag that image carries.

**Three execution contexts converge on the standard ADC path** (`/root/.config/gcloud/application_default_credentials.json`) inside the container — workflow code is identical across them. Laptop: workflow mounts the user's `gcp` named volume (`gcloud auth application-default login` populates it). Prod (Composer/GKE): metadata server via Workload Identity (no file mount). Ditbox (Cloud Build): a write-ADC step produces a short-lived JSON to `/workspace/dit-adc.json`; `src/dit/runners/docker.py`'s cloud-auth mode bind-mounts it `:ro` at the standard path inside the inner container. **Triggered by env var** (`DIT_CLOUD_AUTH_ADC` set → on), **not a `run(...)` parameter** — the workflow stays unaware of context, calling `dit_docker.run(..., volumes=["gcp:/root/.config"])` identically everywhere; the runner overrides at the laptop mount slot when the env var is set.

**Sections moved:** `cloudbuild-dit.yaml` gained the `write-adc` step + the `DIT_CLOUD_AUTH_ADC` env wiring in `dit-run`; `src/dit/runners/docker.py` gained `_apply_cloud_auth_mode(volumes)` (pure helper) + cloud-auth docstring on `run`; `docs/conventions.md` gained an "Auth in the cloud path (ditbox)" subsection with the three-context table + the impersonation-SA follow-up; `CHANGELOG.md` § [Unreleased] gained a 2026-06-02 `#### Added` block. 16 new tests in `tests/test_runners_docker.py` (helper + both runner paths + logging hygiene); full suite 270 passes.

**ADC JSON format research (the one place real design judgement was needed).** `gcloud iam service-accounts keys create` would have been simple but is **forbidden** (permanent credential on disk; spec-rejected). The cleanest google-recommended pattern that satisfies "short-lived, no SA key" without an out-of-band setup hop is: write an `authorized_user`-shaped JSON where the `token` field carries the access token from `gcloud auth application-default print-access-token` (which the Cloud Build SA's metadata-server identity provides for free), and leave the refresh-related fields as clearly-marked placeholders. The google-auth library's `from_authorized_user_info` validates schema (refresh_token must be present, content not checked at load time), so the file loads; the pre-issued token works for ~60 minutes; the refresh path is **designed to fail loudly** (`invalid_grant`) — if a build outlives the TTL, no silent fallback to any permanent identity is possible. Forbidden alternatives considered explicitly: `impersonated_service_account` (requires `source_credentials` with a real refresh_token the build SA doesn't have — issuing one means generating an SA key first), `external_account` / WIF (Cloud Build uses direct SA attachment, not federation).

**Future hardening (documented, not implemented).** Spawn a dedicated impersonation SA with the narrowest set of permissions pipe-events needs; have the write-ADC step impersonate that SA instead of issuing a token directly against the (broader-scoped) build SA `automated-testing@`. The current shape re-uses the build SA's identity as a pragmatic first step; the impersonation hop is a cleaner long-term shape but does not change the on-disk credential model (token-only, no key).

**User-gated validation (out of scope here).** The `gcloud auth application-default print-access-token` call inside Cloud Build, the actual `:ro` bind-mount into the inner docker container, and the end-to-end pipe-events run against the inner container reaching BQ have not been exercised against live Cloud Build in this change — tests mock subprocess. Same gating shape as M5 (live `dataflow.jobs.cancel`) and Phase 3 (real pipe-events live run): user-driven follow-up.

### 2026-06-01 — Generalise dit auto-build to docker-runner pipelines (ditbox-for-pipe-events design)

Investigating ditbox-for-pipe-events surfaced two friction areas — **image availability** and **auth model** — neither of which requires writing to `gfw-int-infrastructure` (see [[prod-infra-boundary]], strengthened to absolute in the same session). Decision: dit's existing **M-pivot-4 auto-build** (`src/dit/worker_image.py` — today produces Dataflow worker images for unreviewed code via a kaniko sub-build pushing to `gcr.io/world-fishing-827/dit/<pipeline>:dit-<pipeline_commit>`) **will generalise to docker-runner pipelines**. Same `dit/` namespace, same kaniko machinery, same `:dit-<pipeline_commit>` tag scheme; what will differ is the consumer (dit's docker runner pulls + runs vs. Dataflow workers pull). For pipe-events the target is `gcr.io/world-fishing-827/dit/pipe-events:dit-<pipeline_commit>`. Auth in the cloud path: `src/dit/runners/docker.py` will gain a mode that swaps the `gcp:/root/.config` named-volume mount for a bind-mount to a Cloud-Build-written ADC file — no pipe-events code change (the container already uses standard `google-cloud-bigquery` ADC).

**Sections moved:** `docs/conventions.md` § Image namespace gained an "Auto-built pipeline image" row covering both Beam-worker (today's M-pivot-4 use) and docker-runner (planned) consumers; memory entries [[dit-image-namespace]] and [[next-stages-m5-pipe-events]] mirror the row + the design plan. **No code change in this commit** — this is a planning record before implementation lands; the actual implementation is sequenced after M6 (SIGTERM trap), see [[next-stages-m5-pipe-events]].

**Why this is the right shape:** I initially sketched a different option — "have pipe-events publish to `gcr.io/world-fishing-827/pipe-events:<sha>`" — which was wrong on two counts: (a) that's a *prod-shaped* top-level namespace inside wf827, reserved for canonical pipelines, not dit (`docs/conventions.md` § Prod-infra boundary); (b) canonical pipeline publications land in `gfw-int-infrastructure/core/` (mirroring pipe-anchorages' existing trigger), which dit can **read** but never **write to** (absolute rule). The corrected design avoids any cross-namespace ask: dit auto-builds under its own `dit/` namespace using machinery it already has, with `pipe-events` as the first non-Beam consumer of M-pivot-4. If pipe-events ever publishes canonically that's an upstream-team change (their CI, their trigger, their IAM), independent of dit; dit's auto-build remains the right answer for unreviewed code regardless.

### 2026-05-29 — Phase 3 landed: pipe-events port (third consumer); docker-runner `volumes`; `add_infra_args` split; SCD-2 plan correction; framework-extraction deferred

Phase 3 ports `pipe-events/integration_tests/pipe3-bf_bfd_bftruncate.sh` to `workflows/pipe_events/fishing.py` on `feat/pipe-events-port` (commits A–E). pipe-events is the **third consumer** and the first non-Beam one (BQ-SQL / `_SESSION` / docker-runner), so it stresses the harness exactly where the two Beam consumers couldn't. **Sections moved/added:** `docs/plan.md` § "Public API contracts → `dit.runners.docker`" (added `volumes` + `service` params); § "Phase 3 — pipe-events port" "Refined plan (2026-05-29)" block (SCD-2 → truncate-shape correction); the adoption matrix in `docs/pipeline-contract.md` (pipe-events row); `CHANGELOG.md` § [Unreleased] (workflow + runner `volumes` + `add_infra_args` split); `README.md` § Features (pipe-events workflow) + § Roadmap (Phase 3 row → done) + a pipe-events usage scenario; `workflows/README.md` (new — records the framework-extraction deferral).

**Commit A — docker-runner `volumes` + `service`.** pipe-events authenticates to GCP via a docker **named volume** `gcp` mounted at `/root/.config` (created out-of-band: `docker volume create gcp` + `gcloud auth login`). The runner's `docker run` (published) path mounted no volumes and the `build_from_source` path hardcoded the `dev` compose service, so it couldn't authenticate pipe-events. Added `volumes: Sequence[str] = ()` (threads `-v <spec>` into BOTH paths, before the image/service positional) + `service: str = "dev"` (configurable compose service; pipe-events' is `pipeline`). Default empty tuple + default `dev` keep the two Beam consumers byte-identical. **Decision:** the simple `-v`-on-`docker run` approach sufficed for the published path; `service` was added too because the build-from-source path needs the right compose service name. 7 unit tests in `tests/test_runners_docker.py`.

**Commit B — `add_infra_args` split.** `dit.workflow.add_infra_args` bundled Dataflow placement knobs (`--dataflow-region/temp-bucket/subnetwork`) a BQ-SQL pipeline never uses. Split into `add_dataset_args(parser)` (dest-dataset + project-shaped knobs: `--dest-dataset`, `--service-account`) + `add_dataflow_args(parser)` (`--dataflow-region/temp-bucket/subnetwork`); `add_infra_args` is now `add_dataset_args(p); add_dataflow_args(p)` so the two Beam workflows' parsed namespaces are byte-identical (verified by test). pipe-events calls only `add_dataset_args`. **Note:** `--service-account` stays in the dataset group (it's the BQ job SA pipe-events uses too, not Dataflow-specific).

**Commit C — the pipe-events workflow.** `workflows/pipe_events/fishing.py` mirrors `port_visits/ais.py`'s structure (arg parsing via the harness, `execute_bf/bfd/bftruncate`, `compare_all`, `main() -> int`) but **caches NOTHING** (deferred per plan — no Dataflow worker image to digest; `resolve_digest=False`, no `run_with_cache`). Each mode runs the **4-step docker chain** per slice (`incremental_events` ×2 score fields → `incremental_filter_events` ×2 → `auth_and_regions_fishing_events` → `fishing_restrictive`) via `dit_docker.run(image_tag, step_args, entrypoint="pipe", volumes=["gcp:/root/.config"], service="pipeline", build_from_source=...)`. `resolve_run_context` still runs for provenance (`ensure_worker_image` no-ops for the docker runner). Date semantics replicate the bash exactly (see Commit C findings below).

**Comparison target (Commit C decision).** CORRECTED the plan's SCD-2 claim. The fishing-events schema (`assets/bigquery/fishing-events-4-authorization-schema.json`) is keyed by **`event_id`** with NO `valid_from/valid_to/is_current` and NO `_last_versions` view — versioning is **table-level** (date-suffixed `_v{YYYYMMDD}` + a view to the latest). So the cross-mode comparison is the **truncate shape**: `compare_tables(a, b, keys=("event_id",), view_suffix="")` — like port-visits, NOT pipe-gaps. **Compare the `_fishing_events` view** (not the `_v{date}` table): the view abstracts the per-mode date-suffix (each mode's final `rdate`/`end_d` differs, so the versioned table name differs per mode; the view always points to the latest), and it's what downstream consumers query. Second comparison target: the `_product_events_fishing` (restrictive) view, also compared on `event_id`.

**Bash date semantics replicated (Commit C finding).** The generate script's auth step writes `{prefix}_fishing_events_v{rdate-with-hyphens-stripped}` (confirmed: `parse.py` does `reference_date.replace('-', '')`). `end_d` is **exclusive** in the bash's incremental query (`-end $end_d`) and the daily loop uses `end_d = current_day + 1` (1-day slices `[d, d+1)`). bf = single full window `[start, end_year+1-01-01)`; bfd = backfill `[start, end-tail)` then `tail_days` daily 1-day slices; bftruncate = full backfill `[start, end)` then the same daily slices (re-merge/truncate path). The plan had said bfd ends at `12-28`; the actual bash ends the initial bfd backfill at `12-29` with `end` exclusive (3 days short of `01-01`). Replicated `tail_days=3` default, daily slices `[d, d+1)`.

**Commit E — framework-extraction decision: DEFERRED (documented in `workflows/README.md`).** Putting `execute_bf/bfd/bftruncate` from all THREE consumers side-by-side: pipe-gaps (in-process Beam, `_make_config`/`_run_pipeline`, `backfill_days_w`-windowed dailies), port-visits (Beam-via-container, two-step `thin → visits` per slice, 1-day-end dailies), pipe-events (BQ-SQL-via-container, four-step chain per slice, `[d, d+1)` dailies). The per-slice **execution** bodies are <20% similar (different runners, step counts, table-naming, arg shapes). The genuinely-shared part is only the **date-slice arithmetic** (bf=full; bfd=range−tail + daily loop; bftruncate=full + daily loop), but even that diverges in the daily-window definition (pipe-gaps subtracts `backfill_days_w`; the other two use 1-day slices). A `dit.phases` yielding `(start,end)` slices would save ~6 lines per workflow at the cost of a leaky abstraction that has to model three different daily-window conventions. **Verdict: do not extract; revisit if a fourth consumer shares pipe-gaps' or port-visits' exact daily-window shape.** Three was the right number to decide, and the decision is "the shapes are different enough to keep them explicit."

### 2026-05-29 — M5 landed: cleanup control plane (M5a) + port-visits cache (M5b)

Implemented both halves of Milestone 5 on `feat/m5-cache-cleanup-and-portvisits` (M5a + M5b as two commits). **Sections moved:** `docs/run-cache-impl.md` § Milestone 5 rewritten from a plan into a ✓-landed record (M5a + M5b done, with the implemented design points + the user-gated permission follow-up called out); `CHANGELOG.md` § [Unreleased] gained a 2026-05-29 `#### Added` block (three bullets: `dit cache-cancel`/`make dit-cancel`, pipe-gaps `dit_run_id` label, port-visits caching); `README.md` § Features gained a "Run cleanup control plane" bullet + updated the run-cache bullet to "both workflows", § Usage Scenario F dropped its "(M5)" provisional marker, § Operational item 1 flipped to "landed" + item 2 (M6) reworded to "natural follow-on".

**M5a key decisions.** (a) **Job discovery is by the `dit_run_id` label, not the stored `dataflow_job_ids`** (always `[]` — neither runner captures the submitted job id back). `cancel_run` shells `gcloud dataflow jobs list --filter=labels.dit_run_id=<id> --format=json(id,name,state)` and cancels every **non-terminal** job — anything not in the terminal denylist (`Done`/`Failed`/`Cancelled`/`Drained`/`Updated`), so `Queued`/`Pending`/`Running`/`Cancelling` are all caught (a `Running`/`Pending` allowlist would have leaked queued jobs). A jobs-list call that *errors* (vs returns empty) is held distinct from "no jobs": with no rows it raises a discovery-failure `RuntimeError` (check auth/region), not the unknown-id `ValueError`, so a transient gcloud failure can't masquerade as a typo'd run_id. (b) **Table deletes are table-level only, gated by `_looks_like_table_fqn`** (exactly 3 non-empty dot-parts) — a dataset-shaped or malformed `output_tables` value is skipped with a warning, so a `dit_exp_*` snapshot dataset can never be deleted (the "don't manually delete shared `dit_exp_*` datasets" working agreement, enforced in code). (c) **pipe-gaps now stamps the `dit_run_id` label** — but via a different mechanism than port-visits: pipe-gaps submits Dataflow **in-process** (`dit.runners.dataflow`), so labels can't be `--labels=k=v` CLI flags; instead a `labels` list is threaded `_make_config` → `cfg.unknown_parsed_args["labels"]` → gfw-common `PipelineFactory` (spreads `**unknown_parsed_args`) → Beam `GoogleCloudOptions.labels`. Verified end-to-end against beam 2.73 that the list reaches `GoogleCloudOptions.labels`. (d) New `read_rows_for_run` deliberately does NOT filter `status`/`expires_at` (cleanup must see in-flight + cancelled rows). Idempotent throughout; `ValueError` on unknown run_id. **NOT exercised live** (tests mock gcloud + BQ): the `dataflow.jobs.cancel` + BQ table-delete perms for the laptop user + `automated-testing@` remain a user-gated verification.

**M5b key findings.** The PR #28 harness extraction made this small: port-visits supplies its own `WORKFLOW_FILE_SHA1` + mode-aware `canonical_params_dict` and calls the shared `dit.workflow.run_with_cache`. **Cache-relevant params for port-visits**: `mode`, `start`/`end`, `source_dataset_stem`, `named_anchorages`, `thinned_message_table` (it swaps step-2's input → output-affecting), plus `tail_days` for the daily-slice modes only (`1_bf` ignores it — same mode-aware rule pipe-gaps uses for `tail_days`/`backfill_days`). Flipped `ais.py` to `resolve_digest=True` (caching needs the worker-image digest in the key). `compare_all` now takes the per-mode cached-or-fresh FQNs rather than re-deriving from the current suffix (a hit reuses a prior run's UUID-suffixed table); the `--skip-pipelines` compare-only path keeps deriving from the current suffix. No architectural decision reversed; the existing run-cache design (Decisions A/B/C from M4) carried over unchanged. M6 (SIGTERM → `cancel_run`) is the next stage.

### 2026-05-29 — Refine M5 (port-visits cache + cleanup) + Phase 3 (pipe-events) plans

After landing the cloud-path REF fix (#27) and the `dit.workflow` harness extraction (#28) this session, refined the next two stages so they're build-ready and discoverable. **Sections moved:** `docs/run-cache-impl.md` § Milestone 5 rewritten into M5a (cleanup control plane) + M5b (port-visits cache); `docs/plan.md` § Phase 3 augmented with a "Refined plan (2026-05-29)" block; `README.md` § Roadmap Phase-3 row + Operational items 0–1 updated (item 0's "first real auto-build run" follow-up marked done); new memory [[next-stages-m5-pipe-events]].

**M5 key decisions.** (a) The harness extraction made M5b's wrapper free — port-visits just supplies its own `canonical_params_dict` + `CacheKey` and calls the shared `dit.workflow.run_with_cache` (flipping `ais.py`'s `resolve_digest=True`). (b) `cancel_run` must discover Dataflow jobs by the `dit_run_id` label (stored `dataflow_job_ids` are always `[]`), so M5a needs both workflows to stamp that label — port-visits does, pipe-gaps to verify. (c) Verify `dataflow.jobs.cancel` + BQ-delete for both the laptop user (`make dit-cancel`) and `automated-testing@` (M6 cloud SIGTERM).

**Phase 3 key findings.** pipe-events is a BQ-SQL / `_SESSION` / docker-runner consumer (not Beam/Dataflow), so it stresses the harness where the two Beam consumers couldn't: `add_infra_args` bundles Dataflow knobs it doesn't use (→ maybe split into dataset/dataflow groups), and the run-cache `worker_image_digest` doesn't map to a build-from-source BQ-SQL run (→ defer pipe-events caching). The bash original does no comparison, so the port's value-add is adding it (SCD-2 `_last_versions`). Refined extraction hypothesis: likely a small `dit.phases` for the per-mode `(start,end)` date-slice arithmetic, leaving per-slice execution per-workflow — more surgical than full `Phase`/`Mode`/`Oracle` dataclasses. No architectural decision reversed; plan-doc refinement + reference plumbing only.

### 2026-05-22 — No-dirty-tree pivot (planning); deprecate `--allow-dirty-tree`, auto-snapshot+push

After the M1-M4 cache rollout we ran two `make dit-cloud` builds against the same dirty pipe-gaps tree to demo cache hits — both produced cache MISSes because the cache's `pipeline_dirty=TRUE` filter (correctly) skipped both rows. Wasted ~60 min of Dataflow + ~$10 on byte-identical recomputes. The demo dead-ended on exactly the feature we'd designed to defend against, which surfaces a real cost: eight discrete pieces of dirty-tree-aware logic across `--allow-dirty-tree`, the `_dirty` table-suffix, the `pipeline_dirty` cache column, the `read_cache` filter, the `warn_if_worker_image_misses_dirty_tree` helper, the per-mode-write-but-don't-read pattern, the dirty-row tests, and the relevant memories.

The original plan never called for this. `make snapshot-<pipeline>` has existed since 2026-05-08 as the "test uncommitted changes reproducibly" pattern (git stash → temp branch → install from there). `--allow-dirty-tree` was a 2026-05-14 convenience shortcut that grew the surrounding scaffolding.

**Decision**: deprecate `--allow-dirty-tree`; under the pivot, every dit run executes a committed git ref. Dirty trees → auto-snapshot+push to `refs/dit-snapshots/<pipeline>/<commit-short-sha>` as an **orphan, content-addressable** commit (no `-p HEAD` parent — that would propagate unpushed ancestors and tie the snapshot SHA to the branch history; instead the parent SHA is recorded in the commit message `dit snapshot of <parent-sha>` and mirrored in a new nullable `pipeline_commit_parent` column on `dit_runs`). `git write-tree` against a temp index + `git commit-tree` with frozen author/committer dates and identities, so identical tree state always resolves to the same SHA — repeat runs of unchanged uncommitted code hit the cache; hidden ref namespace, invisible to GitHub UI, fetchable by anyone with repo read access. `pipeline_dirty` column renamed to `unreviewed_code` (sharper semantic — distinguishes "snapshot or ad-hoc branch" from "merged to main", which is what the dirty flag was a proxy for). The broad `make clean-snapshots` is dropped in favour of a surgical `make clean-snapshot REF=<sha>` aimed at secret-leak remediation (snapshots live forever by design otherwise). Five-PR migration spelled out in [`docs/no-dirty-tree-pivot.md`](docs/no-dirty-tree-pivot.md).

**User-facing impact** at the end of the pivot:
- Zero new ceremony for the common case (auto-snapshot is transparent — `make dit-cloud` works the same way for a dirty tree, just routes through a real ref).
- Every cache row is reproducible by anyone with repo read access.
- Cross-version + PR-validation queries can filter on `unreviewed_code = FALSE` for strict provenance, but cache hits still work for the user's own iteration loop.
- ~30 sec extra at first snapshot creation per new uncommitted state (snapshot + push); subsequent runs against same snapshot hit cache instantly.

**Trade-off accepted**: the auto-push pattern requires git-push permission on the pipeline repos. Same scope of users as the existing GCP Artifact Registry push permission (everyone who already runs `make publish-ditbox` or builds custom worker images). No new permission class.

**Cleanup**: `make clean-snapshots` (existing user-invoked target) extended to also delete the remote refs. No cron, no inline cleanup. Bytes-scale storage on origin makes "never clean up" acceptable too; cleanup target is for UX hygiene.

New memory [[no-dirty-tree-policy]] persists the policy across sessions. README § Usage scenarios concretises the end-state user flows. Plan-doc impact: `docs/run-cache.md` / `docs/run-cache-impl.md` will get the `unreviewed_code` rename in M-pivot-3; CHANGELOG gets Removed entries when each PR lands.

### 2026-05-22 — Run cache landed (M1–M4); content-addressable cache + registry + provenance in one table

`dit.cache` ships in four PRs landed in sequence (#16 → #17 → #18 → #19), implementing the design sketched in [`docs/run-cache.md`](docs/run-cache.md) and tracked in [`docs/run-cache-impl.md`](docs/run-cache-impl.md).

**Single table serves three jobs**: cache (skip recomputing main's 1_bf on every PR), registry (find Dataflow jobs + output tables a run produced — for cleanup), provenance ("which commit produced this table?"). Lives at `world-fishing-827.tech_great_expectations.dit_runs` (same dataset dit already writes to, so no new dataset / IAM grant — replaced the original `dit_meta` proposal which would have needed a terraform PR).

**Cache key** is `sha256(pipeline_commit + worker_image_digest + workflow_file_sha1 + canonical_params_json)`. The `workflow_file_sha1` makes it dit-side cache-buster: pure dit-library refactors don't invalidate (good — PR #10's `dit.job_names` extraction shouldn't have); workflow-file edits do. `worker_image_digest` is resolved from the tag at submit time so `:main` retags invalidate cleanly. `params` is mode-aware: `MODE_BF` doesn't include `tail_days`/`backfill_days` because that mode doesn't read them (Copilot catch on PR #19; including them would have dropped BF's hit rate for no behavioural reason).

**M3 pivot away from streaming inserts.** Initial write path used `bigquery.Client.insert_rows_json`; the first M3 smoke-test cleanup hit the 90-minute streaming-buffer rule that blocks UPDATE/DELETE against freshly-inserted rows. That would have broken M5's `cancel_run` UPDATE entirely (cancellations are by definition close to the write). Switched to parameterised DML INSERT (`client.query("INSERT INTO ... VALUES (@a, ...)").result()`), with `PARSE_JSON(@params_json)` server-side for the JSON column. Same cost (INSERT scans zero bytes), few-seconds latency invisible inside multi-minute Dataflow workflows, exactly-once per submission, rows immediately mutable. Documented under "Why DML INSERT" in `src/dit/cache.py` and the M3 CHANGELOG entry.

**Workflow integration (M4) in `workflows/pipe_gaps/mode_equivalence.py`.** Each mode's `execute_*` now flows through a `_run_with_cache(...)` wrapper that returns the FQN to use for downstream comparisons (cached or fresh). `dit.compare` is untouched — the cache-or-fresh swap happens at the workflow level, matching decision C from the M4 design discussion. Per-`main()` context (`run_id`, `pipeline_commit`, `pipeline_dirty`, `dit_commit`, `worker_image_digest`) is stamped on `args` early so all downstream code reads from one place. Dirty-tree runs still write rows (registry purpose); `read_cache` filters them out of lookups so they can't poison future caches.

**Still-stubbed in M5 + M6**:
- `cancel_run(run_id)` — looks up the row, cancels Dataflow jobs, drops output tables. Needs the runner to surface Dataflow job IDs (currently `dataflow_job_ids` is `[]` in every written row — TODO M5).
- `make dit-cancel RUN_ID=<id>` — the user-facing cleanup target.
- SIGTERM trap inside `dit run` — best-effort cleanup when Cloud Build cancels mid-flight.
- Port-visits cache integration (M5; structurally similar to pipe-gaps' M4, runs against `workflows/port_visits/ais.py`).

Six PRs total when M5/M6 land; the four merged today take 290 LOC of `dit.cache` + 295 LOC of workflow integration + 184 LOC of tests + a 40-line BQ migration. New memory [[dit-runs-cache]] persists the table location + cache-key shape across sessions.

### 2026-05-22 — First end-to-end validation: framework caught a real bug, custom worker image proved the fix

dit's first complete proof-of-value run, against the 2020 AIS-staging cohort:

1. `make dit-cloud PIPELINE=pipe-gaps WORKFLOW=workflows/pipe_gaps/mode_equivalence.py ARGS="--runner dataflow --parallel --allow-dirty-tree"` against the registry's `pipe-gaps:v0.9.6` worker image produced **320 / 307 / 331 differing rows** across the three pairwise mode comparisons (1_bf vs 2_bfd, 1_bf vs 3_bftruncate, 2_bfd vs 3_bftruncate). Diff pattern (identical `end_timestamp`, divergent `end_msgid` / `end_lat` / `end_lon`) matched the textbook signature of non-deterministic message-sort tie-breaking at boundary handoffs.
2. Diagnosis: workers ran v0.9.6's `_sort_messages` (SHA-1 `4c4d2de9941e` — just `operator.itemgetter(KEY_TIMESTAMP)`); the user's local tree on `PIPELINE-3974/source_table_time_travel` (committed `dfe662d` + uncommitted Boundaries extension) had the 5-tuple tiebreaker (SHA-1 `9a06bdb5659b`). The submitter's dirty changes never reached workers.
3. Built `gcr.io/world-fishing-827/dit/pipe-gaps:dit-fix-msg-sort-dfe662d-dirty-6720a4` from the dirty tree (`docker build --target=prod`, ~5 min) → pushed to the dit-namespace. Re-ran with `--worker-image=<that-image> --experiment-id=fix-tiebreaker`. **All three pairwise comparisons collapsed to 0 differing rows** in 41 minutes (build `df159e3f-042d-474c-9bb7-b1fef6069f67`, exit 0).

This validates: (a) the Cloud Build path end-to-end (`make publish-ditbox` → kaniko ditbox build → `make dit-cloud` → uv per-run install → Dataflow submission → BQ output → `dit.compare` verdict → exit-code propagation); (b) the mode-equivalence test surfaces real bugs rather than noise; (c) `dit.compare` returns the real diff count (PR #3 fix from 2026-05-18 actually working in production); (d) the recommended "custom worker image → `--worker-image` override" pattern works for testing pipeline-code changes.

Plan-doc impact: no architectural changes needed; `docs/plan.md` Phase 2 verification path stands. Memory entries [[dit-first-real-catch]] and [[submitter-vs-worker-split]] persist this across sessions.

### 2026-05-21 — Cloud Build runtime hardening (six PRs: #6–#11)

Six PRs land together as the Cloud Build runtime moves from "submitted; let's see what happens" to "production-shaped tooling". Listed in the order they hit `main`:

**PR #7 (`fix: pipe-gaps Dataflow job-name prefix dit-pipe-gaps`)**: `workflows/pipe_gaps/mode_equivalence.py` was still hardcoding `three-way-eq-...` as the Dataflow job_name prefix; only `port_visits/ais.py` had been migrated to `dit-<repo>-...` during the per-iteration labels work. One-line rename. BQ output-table prefix (`three_way_<suffix>`) intentionally left untouched so existing diff tables / ad-hoc queries against them keep working.

**PR #8 (`fix: split DEFAULT_WORKER_IMAGE from local image tag in pipe-gaps workflow`)**: pipe-gaps' workflow was passing `DEFAULT_IMAGE_TAG = "gfw/pipe-gaps:dev"` (unqualified local tag) as `sdk_container_image`, putting Dataflow workers into permanent `ImagePullBackOff`. Split the local-docker tag from the registry-published worker image (`us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-gaps:v0.9.6`), added `--worker-image` CLI flag, threaded it via `cfg.worker_image`. Dataflow branch in `_run_pipeline` now raises a clear `RuntimeError` if worker image is unset (no silent fallback to the local tag — that's what produced the original bug).

**PR #6 (`feat: kaniko-cached ditbox build + uv per-run pipeline installs`)**: `docker/ditbox/cloudbuild.yaml` switched from `gcr.io/cloud-builders/docker` to `gcr.io/kaniko-project/executor` (pinned by digest, since that registry doesn't publish versioned tags) with a registry-backed layer cache at `gcr.io/world-fishing-827/github.com/globalfishingwatch/kaniko-cache` (shared with `monitoring/cloudbuild`). `cloudbuild-dit.yaml` uses `uv pip install --system` for per-run pipeline installs; uv is baked into ditbox at `0.11.15`. Ditbox rebuilds drop from ~3 min to seconds on cache-hits; per-run installs drop from ~30–90s to ~5–10s.

**PR #9 (`fix: pin apache-beam at install time to match Dataflow worker image`)**: without an explicit constraint, the per-run uv install picked the newest apache-beam matching the pipeline's `~=` requirement; that drifted past whatever the published worker image was built with, and Dataflow rejected the submission with `Pipeline construction environment and pipeline runtime environment are not compatible`. New `_BEAM_VERSION` substitution in `cloudbuild-dit.yaml` writes a uv `--constraint` file; per-pipeline defaults wired into the `Makefile` (pipe-gaps → 2.71.0; anchorages_pipeline → 2.69.0). `--no-deps` dropped from both install paths (Copilot caught that it made the constraint a no-op).

**PR #10 (`refactor: centralise Dataflow job-name builder in dit.job_names`)**: new module `src/dit/job_names.py` with `to_safe_for_job_name` + `make_job_name(*, repo, step, experiment_id, mode=None, binding=None, iteration=None, total_iterations=None, max_len=63)`. Pipe-gaps now builds the job name from explicit semantic parts (`repo=pipe-gaps`, `step=detect`, mode constant, iteration counter) instead of synthesising from the output table's `three_way_<suffix>` name — the stale `three-way-eq` / `three_way` strings no longer leak into Dataflow job names. Port-visits' local `_make_job_name` now delegates. `execute_bfd` / `execute_bftruncate` / `execute_mutate_recover` count iterations explicitly (matching the `N-of-M` suffix port-visits already had). Sanitizer strengthened to a real `[a-z0-9-]` regex; overflow raises rather than slicing the load-bearing tail. 7 unit tests in `tests/test_job_names.py`.

**PR #11 (`feat: warn when submitter tree is dirty but worker image is the default`)**: new `src/dit/git_info.py` with `warn_if_worker_image_misses_dirty_tree(...)`. Logs a prominent banner when `runner == "dataflow"`, `worker_image == default_worker_image`, and the submitter's tree is dirty. Warning-only (legitimate cases exist — dirty workflow harness / docs / tests). Takes a `dirty_fn: Callable[[], bool]` (Copilot caught that an eager `dirty` parameter would force a `git status` shell-out even on the `--suffix` path). Both workflows call it from `main()`. 4 unit tests.

**Why all at once.** The 2026-05-22 validation run exercises everything in this PR train end-to-end. Without #7/#8 the run wouldn't start; without #9 the SDK versions wouldn't match; without #11 the failure mode of "submitter dirty, workers don't see it" would only surface during result analysis. The Cloud Build runtime is now load-bearing, not aspirational.

Memory entry [[submitter-vs-worker-split]] persists the cross-cutting lesson across sessions.

### 2026-05-15 — Image-namespace convention codified: `gcr.io/world-fishing-827/dit/*`

Two related decisions consolidated into a single convention, documented in [`docs/conventions.md`](docs/conventions.md) and reinforced by a Working agreement bullet above:

**Prod-infra boundary.** dit's user (christian.homberg@globalfishingwatch.org) is not in `gcp-backend-engineering-team`. Project-level `uploadArtifacts` on `world-fishing-827`: yes; on `gfw-int-infrastructure`: no; `repositories.create` anywhere: no. This isn't a deficiency to work around — it's the right shape: dit is testing, not production, and the IAM mirrors that. The boundary is now explicit in working agreements: stay in `world-fishing-827`, stay out of `gfw-int-infrastructure`, and stay clear of prod-shaped image namespaces even inside wf827. The one exception is creating branches in pipeline repos with potential fixes; the branch existing is dev workflow, not prod-touching.

**Image namespace.** All dit images go under `gcr.io/world-fishing-827/dit/*`. Path within the existing `gcr.io` AR repo, not a new repo — needs only `uploadArtifacts` (which we have). Tag conventions: `<image>:<sha>` for ditbox, `<pipeline>:<experiment-id>-<binding-name>` for per-binding worker images. Wf827 + same-project = no cross-project IAM for Dataflow worker pulls.

**Code changes in the same commit:** updated `docker/ditbox/cloudbuild.yaml` `_IMAGE` substitution and `cloudbuild-dit.yaml` step `name:` from the previous (unreachable) `gfw-int-infrastructure/core/ditbox` to `gcr.io/world-fishing-827/dit/ditbox`. The first `make publish-ditbox` attempt failed with `Permission 'artifactregistry.repositories.uploadArtifacts' denied` against the old path; the corrected target works under existing perms.

Memory entries [[prod-infra-boundary]] and [[dit-image-namespace]] persist this across sessions.

### 2026-05-15 — Cross-version worker-image gap surfaced; parallel bindings + per-binding override

Two related changes to `cross_version_ais.py` triggered by the first real-world use of the cross-version capability against PIPELINE-1465.

**Worker-image gap.** The first PIPELINE-1465 run reported 0 diff across all 12 output-table pairs (port_visits + port_events × 3 modes × 2 bindings). Investigation: `ais.py` hardcodes `--worker-image=us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-anchorages:v4.6.4` as the Dataflow `--sdk_container_image`. The `--build-from-source` flag rebuilds only the *submission-side* image; workers always pull v4.6.4. The PIPELINE-1465 fix lives in `pipe_anchorages/transforms/create_in_out_events.py` — a Beam PTransform that runs on workers — so both bindings ran identical worker code. TIC's "identical" verdict was the truthful answer for the data it was given; the test methodology was the failure.

This is an architectural gap in the cross-version capability for any change that lives in worker code (i.e. most pipeline fixes). Phase 2's mode-equivalence test wasn't affected because there only the mode-flags differ, not the underlying code.

Fix shape adopted: per-binding `--worker-image` override. New `--binding-worker-image NAME=IMAGE` flag (repeatable); the orchestrator threads it through `_ais_args_for_binding` so each binding's `ais.py` invocation sees the right image. Per-binding image build + push remains manual for now (target: `gcr.io/world-fishing-827/<image>:<tag>` since we have project-level `uploadArtifacts` there, and the registry is auto-created on first push). An in-orchestrator builder is a follow-up — blocked on the same IAM coordination that gates the proper Option-C ditbox repo (someone with `roles/artifactregistry.admin` on `world-fishing-827` needs to create a shared AR repo).

**Parallel bindings.** Same commit since both touch `cross_version_ais.py` and were independently desired. Bindings now run via `ThreadPoolExecutor` by default; `--sequential-bindings` opts out. Per-binding stdout is line-prefixed `[<binding>] ` via a reader thread. Failure semantics flipped from "abort siblings on first failure" to "let all complete, skip diff pairs touching a failed binding"; overall exit code non-zero iff any binding failed. `_run_binding` switched from `subprocess.run` to `subprocess.Popen` + a daemon reader thread to support per-subprocess stdout streaming.

Hazards considered: concurrent `git worktree add` against the same source repo (safe — git uses per-worktree lockfiles), `--build-from-source` cache races (each binding has its own worktree → own Dockerfile context), Beam temp-dataset table collisions (Beam EXPORT-staging uses UUID-suffixed table names → safe).

Next: rebuild + push the after-binding pipe-anchorages image to `gcr.io/world-fishing-827/pipe-anchorages-1465-after`, re-run cross_version_ais with the override, see what TIC surfaces with actually-differing worker code.

### 2026-05-15 — Cloud Build ad-hoc runtime + repo pushed public

Three pieces of Runtime & CI work landed together; tracked individually because they were sized as half a day collectively but had three separate review beats.

**GitHub remote.** Created `https://github.com/GlobalFishingWatch/data-integration-tests` (initially private). After a three-agent pre-publication review (credential scan / infra topology / prose-and-docs sensitivity) returned no blockers and two soft prose suggestions, flipped to public. The soft edits landed in `docs/context.md` (Bug 2 "Not yet fixed" -> "Fix proposed"; dropped the "Production VMS gaps continues to run with..." line) — see `5d21045`.

**`table_identical_checks` flipped public.** Prerequisite for clean `pip install` of `table-identical-checks @ git+https://...` from anywhere. The repo had no credentials in tracked files (`sa.json` was already gitignored); flip was a public-shape consistency move with the rest of the GFW pipeline ecosystem. Added the git URL to dit's `requirements.txt` so a fresh `pip install dit` brings `table-check` transitively (it's a real dep of `dit.compare`, was previously installed manually).

**`ditbox` image + `cloudbuild-dit.yaml` + `make dit-cloud`.** Per `docs/plan.md` § Runtime & CI items 1-3. Architecture revision from the original plan: dit itself is NOT baked into ditbox (the original plan said "dit pre-installed"). Now-public dit on GitHub makes `git clone @ _DIT_REF` per-run trivial and gives iteration on dit changes a faster inner loop (no ditbox rebuild required). Pipeline deps also install per-run via the source upload. Net: ditbox is a stable tooling layer that rarely changes; per-run installs are seconds-scale.

`cloudbuild-dit.yaml` runs as `automated-testing@world-fishing-827.iam.gserviceaccount.com` (matches the SA Dataflow already uses; avoids an impersonation hop). 24h timeout; `E2_HIGHCPU_8` machineType for the orchestrator (the actual compute is Dataflow worker-hours; the build VM just orchestrates). `options.logging: CLOUD_LOGGING_ONLY` to avoid the SA needing storage perms for the legacy GCS log bucket.

**Pending (Item 4 of validation, ahead of any cross-version PR-trigger work):** running `make publish-ditbox` for the first time, smoke-testing `make dit-cloud ARGS="--help"`, then a real AIS-staging single-binding run. Likely needs an IAM grant: the build-submitter principal needs `roles/iam.serviceAccountUser` on `automated-testing@`; the SA itself needs `roles/logging.logWriter`. Both surface naturally when the first build is submitted; documented in `docs/plan.md` § Next steps.

### 2026-05-15 — Synthetic branches for the PIPELINE-1465 cross-version test

To resolve the precondition flagged in the cross-version-glue entry below (every binding must support `--temp_dataset`), created two branches in `/mnt/encrypted_data/git/anchorages_pipeline`:

- **`tests/temp_dataset_for_integration_tests`** — points at `cb916bf` (current `dit-temp-dataset-support` HEAD). Has the `--temp_dataset` patch on top of `4df3726` (current main). No port-gap fix.
- **`tests/pipeline_1465_for_integration_tests`** — based on the above, with `c1906ec` (`Fix PORT_GAP_BEGIN anchorage when vessel silently changes port`) cherry-picked on top. New HEAD is `657c584`.

Minimal A-vs-B diff: 3 files, 115 insertions — `CHANGES.md` (entry), `pipe_anchorages/transforms/create_in_out_events.py` (the 6-line behaviour fix), and `tests/test_create_in_out_events.py` (regression test). Nothing else differs, so any output divergence from the cross-version run is attributable to the fix.

Dry-run validated through `cross_version_ais.py` with these bindings on 2026-05-15:

```
dit run workflows/port_visits/cross_version_ais.py \
    --experiment-id pipeline-1465 \
    --pin-source-at 2026-05-15T10:00:00Z \
    --binding before=tests/temp_dataset_for_integration_tests \
    --binding after=tests/pipeline_1465_for_integration_tests \
    --modes 1_bf \
    --runner dataflow --parallel --build-from-source
```

The dry-run goes through `git rev-parse` of both refs (`cb916bf` and `657c584`), creates `dit_exp_pipeline_1465_{internal,published}` snapshot datasets, snapshots the three input tables at the pin timestamp, sets up and tears down worktrees for each binding. Removing `--dry-run` flips this into the real run.

Both branches are **local-only and intentionally untracked upstream**; they're scaffolding for the integration test, not branches to be merged. When the `--temp_dataset` PR lands upstream, the better long-term shape is to rebase the bindings on top of the merged version and drop these synthetic branches.

### 2026-05-15 — Cross-version experiment glue (port-visits AIS)

`workflows/port_visits/cross_version_ais.py` ties together the BQ snapshot helpers (`42ef37f`) and experiment-ID linkage (`244521d`) into an end-to-end command. Given `--experiment-id`, `--pin-source-at <iso>`, and N `--binding name=ref` pairs, it:

1. Verifies refs exist in `$PROJECTS/anchorages_pipeline`.
2. Creates `dit_exp_<sanitized_exp_id>_{internal,published}` snapshot datasets (7-day default expiration).
3. Snapshots the three port-visits input tables (`messages_positions`, `segment_info`, `segs_activity`) at the pin timestamp into those datasets.
4. For each binding: `git worktree add` at the ref, runs `ais.py` from the worktree with `--source-dataset-stem=<snap>` and `--suffix=<exp>-<binding-name>` (deterministic so the diff step doesn't need INFORMATION_SCHEMA discovery), tears down the worktree.
5. For each mode in `--modes`, diffs the corresponding output tables pairwise across bindings on `visit_id`.

Diff outcomes are reported but do not fail the run — non-empty diff is *information* for cross-version testing, not error. Real failures (missing ref, snapshot error, ais.py exits non-zero) exit non-zero.

`--dry-run` runs every step except the ais.py invocations and the diff phase — useful for validating orchestration without Dataflow cost. Validated end-to-end this way against (`v4.6.4`, `fix/PIPELINE-1465_port_visit_start_location`) on 2026-05-15.

**Precondition for actually using this on real bindings.** Every binding's pipe-anchorages source must support the `--temp_dataset` CLI flag — without it, the Dataflow SA hits the BQ EXPORT-staging permission error (see the 2026-05-15 Phase 2 entry below). The flag lives on the local `dit-temp-dataset-support` branch; PR pending. For the immediate PIPELINE-1465 cross-version test we want to motivate, the cleanest path is to cherry-pick the `--temp_dataset` patch onto both comparison refs (or land it upstream first) before invoking `cross_version_ais.py`.

### 2026-05-15 — `--experiment-id` / `DIT_EXPERIMENT_ID` for cross-version run linkage

- Output-table suffix shape grows a leftmost slot: `<experiment_id>_<commit>[_dirty]_<uuid>`. Leftmost so BQ prefix scans cluster by experiment naturally. `<uuid>` slot preserved so parallel mode-equivalence runs sharing a commit still don't clobber each other. `--suffix` (full manual override) bypasses the experiment-id slot entirely — byte-equivalent backward-compat guarantee.
- New `--experiment-id <slug>` flag on both `workflows/pipe_gaps/mode_equivalence.py` and `workflows/port_visits/ais.py`. Env-var fallback `DIT_EXPERIMENT_ID` (matches the established `DIT_*` convention; empty string treated as unset). Auto-default `solo_<6-hex>` when neither flag nor env var is set — the literal `solo_` prefix marks "not part of a cross-version experiment" so BQ filtering can ignore them. Validation regex `^[a-z0-9][a-z0-9_-]{0,31}$` compiled once at module level; invalid input raises `SystemExit` with a clear message (applied to both CLI input and env-var defaults).
- This is **the second half of the cross-version experiments capability** that started with the `dit.bq.snapshot_*` helpers (entry above). The two halves are decoupled on purpose: snapshots pin source data; experiment-id clusters output tables. Either is useful alone; together they enable end-to-end byte-equivalence runs across pipeline versions.
- `_git_info` stays duplicated across the two workflows. Anchored in decision 7 (duplicate-until-3): defer extraction to `dit.git_info` until pipe-events lands (Phase 3); this change is parallel edits, not shared-behaviour drift.
- Backward-compat guarantees honoured: (1) when neither flag nor env var is set, the auto-generated `solo_<6-hex>_<commit>_<uuid>` is still unique-per-invocation (the `<uuid>` ensures uniqueness; `solo_<6-hex>` adds clustering); (2) `--suffix` full override produces byte-identical output to today; (3) `--allow-dirty-tree` semantics unchanged (`_dirty` still appears between commit and uuid).
- No changes to table-name builders, comparison logic, runners, or `dit.bq` / `dit.compare` / `dit.dates`. No `docs/plan.md` text changes — no architectural decision changed; this is a thin workflow-side feature. `README.md` § Features: "Workflow file conventions" bullet extended to mention the new flag/env var and the `solo_<6-hex>` default shape.

### 2026-05-15 — `dit.bq` snapshot helpers for source-data pinning

- Added `dit.bq.snapshot_table(source, dest, *, as_of=None, expiration=None, project=..., if_not_exists=False)` and `dit.bq.snapshot_dataset(source_dataset, dest_dataset, *, tables=None, as_of=None, expiration=None, project=...)`. Both shell out to `CREATE SNAPSHOT TABLE … CLONE …` DDL; the dataset variant lists tables and loops, skipping any already present in dest (idempotent) and raising if dest dataset doesn't exist.
- This is **the first half of an upcoming cross-version experiments capability** — snapshot the inputs once so cross-version test runs (`pipe-gaps@main` vs `@pr-NNN`, etc.) only see differences attributable to the pipeline code, not source-data drift. The second half (experiment-ID linkage into output-table suffixes) is being designed by a parallel agent and is intentionally not coupled to these helpers; consumers can use the snapshots today without the experiment plumbing.
- BQ snapshots chosen over time-travel-in-queries: pipeline-agnostic (no source changes to pipe-gaps / pipe-anchorages / pipe-events), persists beyond BQ's 7-day time-travel window, and storage is delta-only. Docstring on `snapshot_table` carries the rationale.
- Lazy-imports `google.cloud.bigquery` inside both helpers (deviates from the existing top-import in `dit/bq.py`, but matches the spec instruction; in-place rewrite of the existing helpers' imports was out of scope).
- `tests/test_bq.py` (new): 11 mock-based tests covering DDL shape (plain / `as_of` / `expiration` / `if_not_exists` / both clauses / custom project) plus dataset-level cases (list-and-snapshot, table filter, skip-existing, raise-on-missing-dest, forward kwargs).
- Docs updated in the same commit: `docs/plan.md` § "Public API contracts → `dit.bq`" now lists both signatures with one-line notes; `README.md` § Features extends the BQ utilities bullet to mention the snapshot helpers.

### 2026-05-15 — Fix `dit.runners.docker` network-teardown defect

Follow-up to the defect flagged in the prior 2026-05-15 entry. `dit.runners.docker.run` (build_from_source path) now wraps the docker invocation in a `try/finally` and calls a new `_teardown_compose_network()` helper that runs `docker network rm <project>_default` after each call. Used `docker network rm` directly rather than `docker compose -p <name> down` so cleanup doesn't depend on a compose file being present in CWD; external volumes (e.g. the `gcp` auth volume) aren't touched. Idempotent — silently no-ops if the network is gone, in use, or never existed. No contract change to `docker.run()`; signature identical.

### 2026-05-15 — Phase 2 AIS-staging verification: passed; integration findings

First end-to-end run of `workflows/port_visits/ais.py --runner dataflow --parallel --build-from-source` against the staging cohort. Suffix `cb916bf_94dde7`, output in `world-fishing-827.tech_great_expectations.port_visits_..._{1_bf,2_bfd,3_bftruncate}`. All three pairwise comparisons returned `rc=0` on `visit_id` — **port-visits is mode-equivalent across bf / bfd / bftruncate on the 2020 AIS-staging cohort.**

Four integration issues surfaced during the run; each is now fixed or documented:

1. **`--labels` required by pipe-anchorages** (fixed, `18689dc`). `transforms/sink.cloud_to_labels` iterates `cloud_options.labels` without a None guard. `_dataflow_pipeline_options` now emits five `--labels=k=v` flags matching the shape composer uses.
2. **No `--temp_dataset` plumbing in pipe-anchorages** (fixed by local upstream patch). The `automated-testing@` SA lacks `bigquery.datasets.create`, so Beam's auto-named `beam_temp_dataset_<uuid>` fails. Pipe-gaps' workflow sidesteps this in-process via `_DagFactoryWithTempDataset`; pipe-anchorages runs Beam inside a container with no equivalent hook. Local patch on `anchorages_pipeline@dit-temp-dataset-support` (commit `cb916bf`) adds a `--temp_dataset` CLI flag + threads it through `QuerySource` to `ReadFromBigQuery`. Our workflow surfaces it as `--bq-temp-dataset` with `DIT_BQ_TEMP_DATASET` env-var fallback (`9227cb8`). **Upstream PR pending team review.**
3. **Workers couldn't `import pipe_anchorages`** (fixed, `3a400ee`). Default Beam SDK image doesn't have pipe_anchorages installed. Workflow now passes `--sdk_container_image=us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-anchorages:v4.6.4`. Default is the published v4.6.4 image; workers don't need the local `--temp_dataset` patch because that change only affects local pipeline construction.
4. **SA needs dataEditor on the output dataset.** `scratch_christian_homberg_ttl120d` doesn't grant `automated-testing@` `bigquery.tables.create`. `.envrc` switched to `DIT_DEST_DATASET=tech_great_expectations` (team-shared, SA pre-blessed). Personal scratch usage requires a one-time IAM grant — documented in `.envrc`.

**Known follow-up — `dit.runners.docker` network-cleanup defect.** The `build_from_source` path runs `docker compose -p <unique-uuid> run --rm dev …` per invocation, which leaves a `<project>_default` bridge network behind even after the container exits. Across many runs Docker's address pool (default 172.16-172.31, /24 each) fills up and new networks fail with "all predefined address pools have been fully subnetted." Worked around once via `docker network prune`, but the runner should `docker compose -p <name> down` after each invocation. Not blocking, but worth fixing alongside Phase 2 (relevant to anyone running `--build-from-source` workflows repeatedly).

**No plan-doc text changes this entry** — purely a record of what worked and what got patched along the way. The `docs/plan.md` § Phase 2 verification path stands.

### 2026-05-14 — Per-user infra knobs via DIT_* env vars

- Both workflows now resolve user-overridable infra knobs through `os.environ.get("DIT_<NAME>", "<default>")` with corresponding CLI flags that override env vars per-invocation. Set up so a single `export DIT_DEST_DATASET=scratch_chris` in `.envrc` redirects all output tables for personal dev without editing source.
- The knob set (applies to both workflows except where noted):
  - `DIT_DEST_DATASET` -> output dataset for per-mode tables (new — was hardcoded).
  - `DIT_DATAFLOW_SA` -> service account for Dataflow workers.
  - `DIT_DATAFLOW_REGION` / `DIT_DATAFLOW_TEMP_BUCKET` / `DIT_DATAFLOW_SUBNETWORK` -> dataflow placement.
  - `DIT_BQ_TEMP_DATASET` -> pipe-gaps-only; defaults to `${PROJECT}.${DIT_DEST_DATASET}` if unset.
- Added `--dest-dataset` CLI flag to both workflows (was missing on both). Other infra flags already existed.
- Per-workflow `DEST_DATASET` constant removed; table-name helpers now take `args` and read `args.dest_dataset`. Callsites in `_run_slice` and `compare_all` updated.
- `PROJECT` and pipeline-specific knobs (image tag, source dataset stem, tuning params, dates) deliberately kept as constants/CLI flags only -- they're not "per-user infra" and an env-var explosion adds more noise than value.
- `.envrc.example` rewritten to document the full env-var set with team defaults inline; users uncomment what they want to override. README's install section already points at `.envrc.example`.

### 2026-05-14 — Phase 2 spike: AIS-staging port-visits workflow

- Added `workflows/port_visits/ais.py` — first port-visits workflow (AIS staging cohort, 2020-only, reduced data). Three modes (bf / bfd / bftruncate); two-step thin_port_messages → port_visits chain per slice; partitioned-write semantics in both pipe-anchorages steps mean re-runs over overlapping date ranges are idempotent (verified by reading pipe-anchorages source).
- This is the **abstraction-validation step**: first real exercise of `dit.compare.compare_tables(view_suffix="", keys=["visit_id"])` (truncate shape, no SCD-2) and the docker runner's `entrypoint` extension (`entrypoint="pipe-anchorages"`).
- Default `--runner=dataflow` matches what gaps recently used. The runner here is `dit.runners.docker` + Beam pipeline options inside the container (`--runner=DataflowRunner --wait_for_job ...`). Different from pipe-gaps' workflow which uses `dit.runners.dataflow` in-process — pipe-anchorages doesn't expose a `gfw.common.beam.pipeline.Pipeline`-shaped object the in-process runner could consume, so the workflow submits via the container CLI like composer's `KubernetesPodOperator` does. This divergence is worth knowing when Phase 5 considers extracting a unified runner primitive.
- Date semantics: AIS workflow uses **inclusive** `--start`/`--end` to match pipe-anchorages' CLI. Pipe-gaps' workflow uses **half-open** dates. The wart is unavoidable given the downstream tools' contracts and is documented in the workflow header.
- `_git_info` was lifted verbatim from `workflows/pipe_gaps/mode_equivalence.py`. When pipe-events lands as the third consumer (Phase 3), promote into `dit.git_info`.

### 2026-05-14 — Add reproducible-install targets (snapshot + specific-ref)

- Added six Makefile targets covering reproducible pipeline installs alongside the editable ones:
  - `install-<pipeline>-ref REF=<sha-or-branch>`: `pip install --force-reinstall --no-deps "git+file://<dir>@<ref>"` — non-editable, exactly that commit, ~5-10s.
  - `snapshot-<pipeline>`: uses `git stash create` to capture tracked working-tree changes into a real commit (working tree untouched), anchors on a `dit-snapshot-<epoch>` branch so git GC keeps it alive, then installs from that ref.
  - `clean-snapshots`: GCs the `dit-snapshot-*` branches across all three pipeline checkouts.
- Added `scripts/snapshot-install.sh` and `scripts/clean-snapshots.sh` to keep the git plumbing out of the Makefile recipes. `set -euo pipefail`, single-purpose, ~30 lines each.
- `FULLDEPS=1` toggles `--no-deps` off for the rare case where the target ref bumped or added a transitive dep.
- Trade-offs vs editable installs documented in `README.md`: the non-editable mode adds ~5-10s pip rebuild per iteration (acceptable given the integration-test cadence) and points the debugger at the installed snapshot rather than your dev tree (the only un-mitigated cost). `git stash create` captures **tracked** changes only — untracked source files need `git add` first.
- These targets are also the foundation for cross-version testing per `docs/framework-vision.md` § 6: same Makefile + script can install `pipe-gaps@main` and `pipe-gaps@pr-NNN` side-by-side for a single workflow invocation.

### 2026-05-08 — Restructure install: drop workflow deps from base, add Makefile

- `requirements.txt`: dropped `gfw-common[bq,beam]` and `apache-beam[gcp]`. Neither is imported by anything under `src/dit/` (verified by grep) — `gfw-common` is workflow-shaped and pipe-gaps declares it as a direct dep (`gfw-common[bq,beam]~=0.10`), so installing pipe-gaps brings it transitively. apache-beam is in the same boat (lazy-imported by `dit.runners.dataflow`; transitively pulled by `gfw-common[beam]`). Keeping them in the base required every consumer of `dit` to depend on the GFW private index even if they only used the docker runner.
- Added `Makefile` with `install-pipe-gaps` / `install-port-visits` / `install-pipe-events` / `install-all` targets. Each runs a single `pip install -e ".[dev]" -e $(PROJECTS)/<pipeline>` so workflow deps install **editable** — switching branches in `pipe-gaps` etc. is picked up without a reinstall. pyproject `[project.optional-dependencies]` was considered but rejected: PEP 508 `@ file://...` extras install as built wheels, defeating editable mode and creating a stale-snapshot footgun when iterating on pipe-gaps branches.
- `PROJECTS` defaults to `$(realpath ..)` (sibling checkouts). Override via env var or by copying `.envrc.example` → `.envrc` (gitignored; loaded by direnv).
- `docs/plan.md` § "Repo layout (Phase 1, concrete)": updated `requirements.txt` comment to reflect the framework-only deps and added `Makefile` / `.envrc.example` to the tree.
- `README.md`: install section now points at `make install-pipe-gaps` and documents the `PROJECTS` env var.

### 2026-05-08 — Initial architectural alignment (pre-implementation)

- Added `docs/plan.md` § **Architecture: three-repo split** — explicit ownership boundaries between processing repos, `composer-dags-production`, and `data_integration_tests`, plus where `table_identical_checks` sits.
- Extended `docs/plan.md` § **Decisions (recommended)** with items 6–9: `dit` library-first; workflow file location policy (canonical in `dit/workflows/`, in-repo allowed for spikes, no duplication); per-pipeline config dataclasses stay in composer-dags; `dit.compare` is a thin shim.
- Added `docs/plan.md` § **Public API contracts (Phase 1)** — typed signatures for `dit.runners.{base,docker,dataflow}`, `dit.compare.compare_tables`, `dit.bq` helpers, `dit.dates`, plus the workflow entry-point convention (`def main(argv=None) -> int`).
- Added `docs/plan.md` § **Phase 1 subagent task breakdown** — five tracks (1–3 parallelisable, 4 depends on 2+3, 5 last).
- Confirmed Phase 4 param sync is pull-based (`dit sync-params --from <composer-dags-checkout>`); plan text already aligned, recorded for traceability.

### 2026-05-08 — Track 3 dataflow-runner contract refinements

- `docs/plan.md` § **Public API contracts (Phase 1) → `dit.runners.dataflow`**: added two parameters not in the original signature.
  - `pipeline_builder: Callable[[Mapping[str, Any]], Any]` (required) -- the original `_run_dataflow` constructed `DetectGapsConfig` / `DetectGapsLinearDagFactory` directly. Hardcoding those into a shared runner would re-couple `dit` to pipe-gaps and break decision 5 (three consumers from day one). The workflow now passes a builder that returns a `gfw.common.beam.pipeline.Pipeline`-shaped object; the runner only owns the lock-split submit/wait around it.
  - `dag_factory_cls: type | None = None` (optional) -- `_DagFactoryWithTempDataset` ports across as a generic on-the-fly subclass that overrides `read_from_bigquery_factory`. Workflows pass their own factory class; the runner wraps it when `bq_temp_dataset` is set and forwards the wrapped class through the options mapping.
- `env` parameter is kept for `Runner`-protocol parity but the dataflow runner logs-and-ignores it (in-process; no subprocess to forward to).
- Docker runner: `build_from_source=True` switches to `docker compose -p <name>-<uuid> run --rm dev <args>`; the published path is `docker run --rm --name <name>-<uuid> <image_tag> <args>`. Both keep per-call uniquification to avoid the network race documented in the source.

### 2026-05-08 — Track 4 docker-runner contract extension

- `docs/plan.md` § **Public API contracts (Phase 1) → `dit.runners.docker`**: added `entrypoint: str | None = None`. Required by Track 4: pipe-gaps' dev image has no default `pipe-gaps` entrypoint baked in, so the original test passed `--entrypoint pipe-gaps` to `docker compose run`. Without runner-level support, the workflow would have to bypass the runner. The parameter is a clean opt-in: workflows whose images bake the right entrypoint omit it.

### 2026-05-08 — Track 6 review fix

- `pyproject.toml`: added `pythonpath = ["src"]` under `[tool.pytest.ini_options]`. Without it, `pytest tests/` fails to import `dit.*` unless run with `PYTHONPATH=src` or after `pip install -e .`. No code changes; tooling-only.

### 2026-05-08 — Track 2 utility-module contract refinements

- `docs/plan.md` § **Public API contracts (Phase 1) → `dit.bq`**: settled `query_for_restricted_ssvids` kwargs as `(reference_table, *, mid, backfill_days_w, seed=42, project=…)`. Dropped the source's `n_hours_before` argument (unused at the call site; logged as such by the source itself). Added a note that `drop_tables` requires `<project>.<dataset>.<stem>` form so the dataset can be enumerated.
- `dit.compare.compare_tables` keeps the `ignore_columns` parameter from the contract but raises `NotImplementedError` if passed non-empty: `table-check summary` does not yet support an ignore-columns flag, and CLAUDE.md prohibits reimplementing comparison features in the shim. The signal pushes the feature upstream into `table_identical_checks`. `tolerance` is forwarded as `--tolerance=<col>:<value>` (table-check's per-column syntax).
- `dit.dates.daterange_inclusive` is half-open (`start <= d < end`) despite the name -- preserved verbatim from `pipe-gaps` so the four-mode equivalence test stays byte-equivalent across the move. Pinned by `tests/test_dates.py`. If the migration ever wants true inclusive semantics, it has to flip the call sites simultaneously.
