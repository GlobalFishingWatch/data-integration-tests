# `workflows/` — the index of DIT's integration-test workflows

A workflow is an importable Python file with a `main(argv=None) -> int` entry point. `dit run <file>` and `make dit-cloud WORKFLOW=<file>` are two ways to call it. How runners, the run cache, pinning and Cloud Build work is explained in the top-level [`README.md`](../README.md) and [`docs/architecture.md`](../docs/architecture.md).

Each pipeline has an entry page with versions, modes, commands and run history:

| Pipeline | Entry page | DIT's default version | Production's version |
|---|---|---|---|
| pipe-gaps (gap detection) | [`pipe_gaps/README.md`](pipe_gaps/README.md) | v0.17.1, `raw-gaps` (since 2026-11-27) | v0.17.1, `raw-gaps` (AIS v5 DAG) |
| pipe-events (fishing events) | [`pipe_events/README.md`](pipe_events/README.md) | v4.2.17, entrypoint `pipe` | v9.0.0, entrypoint `pipe-events` (AIS v5 DAG). **DIT is behind** |
| pipe-anchorages (port visits) | [`port_visits/README.md`](port_visits/README.md) | v5.0.1, DIT overlay image | v5.0.1 (AIS v5 DAG) |
| encounters_pipeline | [`encounters/README.md`](encounters/README.md) | v4.4.0, old CLI | v5.0.0 (AIS and VMS v5 DAGs). **DIT is behind** |
| pipe-segment | [`pipe_segment/README.md`](pipe_segment/README.md) | v5.1.0, DIT overlay image (`ais.py`, `identity_match_key.py`); v6.1.1, production's image (`segment_vessel_daily.py`, since 2026-12-09) | v6.1.1 (AIS v3, AIS v5 and VMS v5 DAGs, read 2026-12-09 at 728f967eb). **The two older workflows are behind** |

This table is the source of truth for DIT's default version against production's; other pages (the per-pipeline pages, [`docs/pipeline-contract.md`](../docs/pipeline-contract.md)) defer to it, so update it first when either side moves. Production versions are those of composer-dags-production's rendered DAGs as read by the drift check (2026-11-19 and 2026-11-20; pipe-gaps re-read 2026-11-27 at b5c3496e1). [`docs/composer-snapshots-2026-10.md`](../docs/composer-snapshots-2026-10.md) § 8d has the detail.

## Pick a workflow

| You want to know | Run |
|---|---|
| Does a backfill give the same output as the daily schedule? | the pipeline's mode-equivalence workflow: `pipe_gaps/mode_equivalence.py`, `pipe_events/fishing.py`, `port_visits/ais.py`, `encounters/ais.py` (VMS: `encounters/vms.py`), `pipe_segment/ais.py` |
| Does a change alter the output? (two refs, same inputs) | a cross-version wrapper: `port_visits/cross_version_ais.py`, `pipe_events/cross_version_fishing.py`, `pipe_segment/identity_match_key.py` |
| Does my change match what production wrote? | `port_visits/cross_version_ais.py --baseline-production` (port visits only) |
| Does a recovery backfill after an outage end in the clean state? | `pipe_gaps/outage_recovery.py --synthetic-outage` |
| Can a step load slices of a window in parallel? | `port_visits/ais.py --modes 1_bf,6_parallel --steps thin_port_messages`; `pipe_segment/segment_vessel_daily.py --modes 1_bf@base,6_parallel@base,6_parallel` (2026-12-10; run on the staging datalake's 15 months the same day, Cloud Build `4aed1654`: no difference). Port visits' has not run |
| Does a change to pipe-segment's `segment-vessel-daily` write what production's release writes, however the window is cut? | `pipe_segment/segment_vessel_daily.py` (PR #257 against v6.1.1; run on staging and on production input, all IDENTICAL) |
| Does an incremental mode give what a full rebuild gives, against the base version? | variants in the mode-equivalence workflow: `pipe_segment/ais.py` (`--incremental`, PR #227; run), `port_visits/ais.py` (`--incremental`, pipe-anchorages PR #184; run on staging and on April 2026 production data) |
| Does DIT still run what production runs? | `workflows/composer_drift.py` (reads composer, runs nothing) |

For encounters and pipe-events, a mode-equivalence run tests the old version DIT drives, not production's. Read the entry page first.

## All workflows

| Workflow | Compares | Modes or bindings | Pinning | Run cache | Drift spec | Orchestration declared |
|---|---|---|---|---|---|---|
| [`pipe_gaps/mode_equivalence.py`](pipe_gaps/mode_equivalence.py) | modes pairwise, on each mode's latest-state view (`bq_out_gaps`; rows in `<view>_versioned`), keys `gap_id`, `start_timestamp` | `1_bf`, `2_bfd`, `3_bftruncate`; opt-in `4_mutate_recover` (`--enable-pipeline-4`) | none (reads the staging tables live; on the datalake, the default since 2026-12-10, with their versions in the cache key) | yes | `pipe_gaps/mode_equivalence`, in sync | `detect`: parallel forbidden (claimed) |
| [`pipe_gaps/outage_recovery.py`](pipe_gaps/outage_recovery.py) | three-stage outage and recovery against a single-shot oracle, same view and keys | one fixed shape (3 stages + oracle) | by copy: messages over the run's window, segments whole | yes | none | same step as above |
| [`pipe_events/fishing.py`](pipe_events/fishing.py) | modes pairwise, on the `_fishing_events` and `_product_events_fishing` views, key `event_id` | `1_bf`, `2_bfd`, `3_bftruncate` | none | no | `pipe_events/fishing`, not in sync | `incremental_events`: forbidden (claimed); three steps unknown |
| [`pipe_events/cross_version_fishing.py`](pipe_events/cross_version_fishing.py) | bindings pairwise, same views and key | `--binding name=ref`, repeatable; `--modes` per binding | by copy: seven of its eight inputs (`spatial_measures_20201105` is not pinned) | no | none | as above |
| [`port_visits/ais.py`](port_visits/ais.py) | (mode, visits, side) variants, each with the reference by default or every pair (`--compare`), key `visit_id` (or `identifier`, `timestamp` for step 1 alone); the state of the last day among the variants that write it, key `ssvid`, `vessel_id`, `as_of_date` | `1_bf`, `2_bfd`, `3_bftruncate`; opt-in `6_parallel` (step 1 only, compared with `1_bf` and judged against the declaration) and `7_bfdrerun`; visits `full`, `full-state`, `incremental` (PR #184); `@base` | none, except a copy of `--thinned-message-table` for a run with variants; or `--thin-once` | plain variants; `6_parallel` never reads it | `port_visits/ais`, in sync at composer a399ec593; drift at `origin/main` 38c57d3cc (production changes of 2026-12-01/02, see the entry page) | `thin_port_messages`: allowed (claimed); `port_visits`: unknown; `port_visits[incremental]`: forbidden (claimed by PR #184) |
| [`port_visits/cross_version_ais.py`](port_visits/cross_version_ais.py) | bindings pairwise, same keys; with `--baseline-production`, one candidate against production's own output | `--binding name=ref` | by copy; time-travel views with `--baseline-production` | through each binding's `ais.py` | none | as above |
| [`encounters/ais.py`](encounters/ais.py) | modes pairwise on the raw and the merged table, key `encounter_id` | `1_bf`, `2_bfd`, `3_bftruncate` | none | no | `encounters/ais`, not in sync | `create_raw_encounters`: allowed (claimed); `merge_encounters`: unknown |
| [`encounters/vms.py`](encounters/vms.py) | as `encounters/ais.py` (same code, VMS defaults) | as above | none | no | `encounters/vms`, not in sync | as above |
| [`pipe_segment/identity_match_key.py`](pipe_segment/identity_match_key.py) | bindings pairwise over eight output tables of the six-step segment group, per-table keys | `--binding name=ref` | by copy: `normalized_messages` over the run's dates | no | `pipe_segment/identity_match_key`, in sync; plus a frozen spec for v5.0.3 | `segment`: forbidden (claimed); five steps unknown |
| [`pipe_segment/ais.py`](pipe_segment/ais.py) | (mode, segmenter) variants pairwise on `segments`, `messages_segmented`, `fragments`; the variants side by side by default since 2026-12-10 (`--no-parallel`: one after the other), each variant's jobs in order | `1_bf`, `2_bfd`, `3_bftruncate`, opt-in `4_daily`; segmenter `incremental` or `full-history` | by copy, as above | no | `pipe_segment/ais`, in sync | as above |
| [`pipe_segment/segment_vessel_daily.py`](pipe_segment/segment_vessel_daily.py) | (mode, side) variants of the v6 `segment-vessel-daily` step, each with the reference `1_bf@base` (or every pair), exactly, key `seg_id`, `ssvid`, `day` | `1_bf`, `2_bfd`, `3_bftruncate`, `4_daily`, `8_chunks` (`--chunks`); opt-in `6_parallel` (`--slices`, compared with the reference only and judged against the declaration); `@base` on production's v6.1.1 image | by copy: `segment_identity_daily` over the window plus its 29-day lookback | yes; `6_parallel` never reads it | `pipe_segment/segment_vessel_daily`, in sync | `segment_vessel_daily`: allowed (verified, Cloud Build `4aed1654`, month slices) |

Notes on the columns:

- **Exit codes.** Mode-equivalence workflows and `outage_recovery.py` fail (exit 1) on any difference: the outputs must be equal. Cross-version wrappers report differences and fail only when a binding fails: a difference there is information.
- **Run cache** means a mode with unchanged code, image and parameters reuses its earlier output table (`dit_runs`); `--no-cache` recomputes.
- **Cancelling.** `make dit-cancel RUN_ID=<id>` finds Dataflow jobs by their `dit_run_id` label. The pipe-gaps, port-visits and encounters workflows and `pipe_segment/ais.py` stamp it; `pipe_segment/identity_match_key.py` does not; the pipe-events workflows run no Dataflow jobs.
- **Runtime.** pipe-gaps submits Beam in-process (`dit.runners.dataflow`). Port visits, encounters and pipe-segment run Beam inside the pipeline's container (`dit.runners.docker`). pipe-events runs BigQuery SQL inside its container; pipe-segment's last four steps do too.

## Source cohorts (`--cohort`)

Two AIS staging cohorts are named source sets in `dit.cohorts` (README § "Source data targets"): `staging-2020` (142 vessels, 2020, not rewritten by a running pipeline) and `staging-datalake` (500 vessels, 2012 to 2026-11-19, production's pipe5 structure, rebuilt by its DAG). `--cohort` gives every source flag left unset the cohort's table and, on the datalake, the dates its window (2025-05-01 to 2026-07-31 since 2026-12-10; June 2026 before). On `staging-2020` a workflow keeps the dates it had before cohorts existed. Explicit flags win.

**New workflows default to `staging-datalake`. An existing one switched after a passing run on it** (2026-12-09, Cloud Build, over June 2026; owner decision 2026-12-10; encounters after its run of 2026-12-10 over the new window). Six have switched; the others keep `staging-2020` for the reason in the table. `--cohort staging-2020` gives a switched workflow the run it had before: the same tables, dates and cache-key params, and for encounters, which has no run cache, the same argv for every job (tested byte for byte in `tests/test_cohorts.py`).

| Workflow | Datalake inputs | Schema fit at DIT's version | Live reads | Default cohort |
|---|---|---|---|---|
| `pipe_gaps/mode_equivalence.py` | `research_messages` (what its DAG and production's give pipe-gaps), `segs_activity` | fits v0.17.1: every column read, dry runs pass | source versions in the cache key, warning on change | **staging-datalake** since 2026-12-10 (`812d79a4`: 3 of 3 IDENTICAL) |
| `pipe_gaps/outage_recovery.py` | the same | fits | pinned by copy; `--no-pin` refused | **staging-datalake** since 2026-12-10 (`cbaf5f56`: IDENTICAL); stage dates follow the window |
| `port_visits/ais.py` | `messages_positions`, `segment_info`, `segs_activity` | fits v5.0.1, the version its DAG runs | source versions in the cache key, warning on change | **staging-datalake** since 2026-12-10 (`d3904432`: 2 of 2 IDENTICAL); `--source-dataset-stem` needs `--cohort staging-2020` |
| `port_visits/cross_version_ais.py` | the same | fits | pinned by copy | **staging-datalake**, following `ais.py` (access checked by `--dry-run`, `c6f37f8f`); `--baseline-production` takes no cohort (any typed `--cohort` is refused) and pins production's inputs only |
| `encounters/ais.py` | the same | fits v4.4.0: every column read, dry runs pass | warning on change (no run cache) | **staging-datalake** since 2026-12-10 (`c6deaf47`, over 2025-05-01 to 2026-07-31: every comparison IDENTICAL); spatial measures stay a flag |
| `encounters/vms.py` | | VMS is its own target | | no `--cohort` |
| `pipe_events/fishing.py`, `cross_version_fishing.py` | `research_messages`, `segs_activity`, `segment_vessel` fit v4.2.17 | `product_vessel_info_summary` is missing; the 2020 cohort's covers 132 of 500 vessels; no identity tables | | no `--cohort`; **not possible yet**: port to v9.0.0 first |
| `pipe_segment/ais.py` | `vessel_transmissions_normalized_v1.messages` | fits v5.1.0: it keeps 20 named fields, all present | pinned by copy | **staging-datalake** since 2026-12-10 (`fd41ed7b`, June 2026: 9 of 9 IDENTICAL; the 15-month default window, `71f1a1fb` and `e0f88d27`: 9 of 9 IDENTICAL each) |
| `pipe_segment/identity_match_key.py` | the same | fits | pinned by copy | staging-2020: not run on the datalake, and its `--dry-run` fails in Cloud Build (`c18ffe8f`, `e76e42c0`; see its page); source only, `--date-range` stays required |
| `pipe_segment/segment_vessel_daily.py` | `segments_v1.segment_identity_daily` | v6.1.1 | pinned by copy | no `--cohort`: the datalake's table is its default input; its own window, 2024-12-25 to 2025-01-14 |

A run on the datalake is not comparable with a 2020 result: other vessels, years and lineage. The switch changed each switched workflow's cache keys (other sources and dates, and the datalake's versions in the key), so a default run computes afresh once; encounters has no run cache, so for it only the meaning of a run without flags changed. The CHANGELOG and the pipelines' pages say so.

## Orchestration declarations (`orchestration.py`)

Each package has an `orchestration.py` declaring, per pipeline step, whether slices of a window may load in parallel, whether a run depends on the previous one, and on what evidence (`verified` with a Cloud Build id, `claimed` with its source, `untested`). The type and the judgement of a test outcome live in `dit.orchestration`; how the declarations map to Airflow (`depends_on_past`, `max_active_runs`) is in [`docs/plan.md`](../docs/plan.md) § "Orchestration capabilities". Seeded 2026-11-24 from the owner's statements. One declaration is `verified`: pipe-segment's `segment_vessel_daily` (owner decision, 2026-12-11, from Cloud Build `4aed1654`; month slices). A run's result is recorded by editing the file, never automatically.

| File | Steps declared | Tested by |
|---|---|---|
| `port_visits/orchestration.py` | `thin_port_messages` (allowed, claimed), `port_visits` (unknown), `port_visits[incremental]` (forbidden, depends on the previous run; claimed by pipe-anchorages PR #184, not by the owner) | `thin_port_messages`: `port_visits/ais.py --modes 1_bf,6_parallel --steps thin_port_messages`; the incremental step is run in date order only, never in parallel |
| `encounters/orchestration.py` | `create_raw_encounters` (allowed, claimed), `merge_encounters` (unknown) | nothing yet |
| `pipe_events/orchestration.py` | `incremental_events` (forbidden, claimed), three more (unknown) | nothing yet |
| `pipe_gaps/orchestration.py` | `detect` (forbidden, claimed with "probably") | nothing yet |
| `pipe_segment/orchestration.py` | `segment` (forbidden, claimed), `segment_vessel_daily` (allowed, independent of the previous run; verified, Cloud Build `4aed1654`, for month slices), four more (unknown) | `segment_vessel_daily`: `segment_vessel_daily.py --modes 1_bf@base,6_parallel@base,6_parallel` (run 2026-12-10, `4aed1654`: no difference; recorded by the owner 2026-12-11) |

## Drift check against production (`composer_drift.py`)

The `composer_drift.py` files are not test workflows. They are a read-only check that compares what each workflow would run with production's rendered DAG in composer-dags-production. Nothing runs on GCP or in docker ([PIPELINE-4700](https://globalfishingwatch.atlassian.net/browse/PIPELINE-4700), [`docs/composer-snapshots-2026-10.md`](../docs/composer-snapshots-2026-10.md) § 8).

- `composer_drift.py` (this directory) is the runner: `dit run workflows/composer_drift.py --composer-dir <checkout>`. It prints one row per workflow step (version, command, flag counts); `--detail` adds the full reports, which contain production values and are for local reading only. `--frozen` adds the frozen specs.
- `<pkg>/composer_drift.py` holds the spec of each workflow in that package: the composer snapshot and tasks it mirrors, and what may differ.

| Spec | Workflow | Composer snapshot | Expected in sync today |
|---|---|---|---|
| `port_visits/ais` | `port_visits/ais.py` | `core_ais_v5` | yes |
| `encounters/ais` | `encounters/ais.py` | `core_ais_v5` | no: older CLI generation |
| `encounters/vms` | `encounters/vms.py` | `core_vms_v5_daily` | no: same |
| `pipe_events/fishing` | `pipe_events/fishing.py` | `core_ais_v5` | no: older CLI generation |
| `pipe_gaps/mode_equivalence` | `pipe_gaps/mode_equivalence.py` | `core_ais_v5` | yes, at v0.17.1, since 2026-11-27. Accepted: staging inputs, `--min-gap-length` 1, stabilization off, the daily job's start date, `--window-period-d` |
| `pipe_segment/identity_match_key` | `pipe_segment/identity_match_key.py` | `core_ais_v3` | yes, all six tasks of the segment group, at v5.1.0 with `--incremental` |
| `pipe_segment/identity_match_key@v5.0.3` (frozen, `--frozen`) | the same workflow for a binding at v5.0.3 (its declared adjustment removes `--incremental`) | `core_ais_v3` at composer `cb0c9a3b7930`, the last commit at which production ran v5.0.3 | yes; a regression test of DIT, not of production |
| `pipe_segment/ais` | `pipe_segment/ais.py` | `core_ais_v3` | yes. Two steps mirror the one `segment` task: the default incremental job, and the full-history reference job, which leaves `--incremental` out on purpose |
| `pipe_segment/segment_vessel_daily` | `pipe_segment/segment_vessel_daily.py` | `core_ais_v5` (task `segment.segment_vessel_daily`) | yes, at v6.1.1, since 2026-12-09. Accepted: the pinned input |

The two cross-version wrappers and `pipe_gaps/outage_recovery.py` have no spec of their own. A workflow that is ported to what production runs gets its spec updated in the same change, and `in_sync=True` once the check passes. A new workflow gets a spec when it lands.

`port_visits/composer_drift.py` also keeps its own command line, which additionally checks the port-visits `ProductionTarget` against another snapshot (`--snapshot core_ais_v5_backfill`).

## Framework-extraction decision (2026-05-29) — `dit.phases` DEFERRED

Phase 3 (the third consumer) was the designated point to decide whether to
extract the shared `Phase`/`Mode`/`Oracle` dataclasses (or the lighter
`dit.phases.backfill(...)` / `dit.phases.daily_tail(...)` slice helpers) from
`docs/framework-vision.md`. **Decision: do not extract. Keep the three
`execute_bf/bfd/bftruncate` explicit.**

### What we compared

Putting the three consumers' `execute_*` side by side:

| Consumer | Per-slice execution | bf | bfd / bftruncate daily window |
|---|---|---|---|
| pipe-gaps | one `_make_config` + `_run_pipeline` (in-process Beam) | single `[start, end]` | `[d - backfill_days_w, d)` (W-day overlap) |
| port-visits | two-step `thin_port_messages` → `port_visits` per slice (Beam-via-container) | single `[start, end]` | single-day-end (`thin [d,d]`, `visits [start,d]`) |
| pipe-events | four-step chain (`incremental` ×2 → `filter` ×2 → `auth` → `restrictive`), BQ-SQL-via-container | single `[start, end)` | `[d, d+1)` (1-day slices) |

### Why we deferred

1. **The per-slice execution bodies share <20%.** Different runners (in-process
   Beam vs container Beam vs container BQ-SQL), different step counts (1 / 2 / 4),
   different table-naming, different arg shapes. There is no common
   `execute_slice` to extract — only three pipeline-specific ones.

2. **Even the "obviously shared" date-slice arithmetic diverges.** The high-level
   shape is identical (bf = one full window; bfd = backfill-to-tail + daily loop;
   bftruncate = full + daily loop), but the *daily window definition* differs:
   pipe-gaps subtracts `backfill_days_w` to build each daily slice (`[d - W, d)`);
   port-visits and pipe-events use a single-day window. A `dit.phases` helper that
   yields `(start, end)` slices would have to model all three daily-window
   conventions (a `window_days` / `single_day` / `cumulative_end` parameter set)
   to be reusable — a leaky abstraction that saves ~6 lines per workflow.

3. **The cost/benefit is negative at three consumers.** The explicit `execute_*`
   functions are short, locally readable, and each maps 1:1 onto its pipeline's
   bash/CLI semantics (which is exactly what makes them trustworthy ports). An
   extracted helper would add indirection between the reader and the per-pipeline
   date math without removing meaningful duplication.

### When to revisit

Extract `dit.phases` only when a **fourth** consumer arrives that shares one of
the existing daily-window shapes *exactly* (e.g. another `backfill_days_w`-windowed
Beam pipeline, or another 1-day-slice pipeline). At that point the shared shape is
proven by two real consumers and the abstraction stops being speculative. Until
then the duplication is deliberate (decision 7, "duplicate until 3" — here, three
is the count that told us *not* to extract).

### Update (2026-10-23): revisit conditions met

Both conditions now hold:

- **Two consumers share a daily-window shape exactly.** `execute_bf` /
  `execute_bfd` / `execute_bftruncate` in `encounters/ais.py` slice dates the same
  way as in `port_visits/ais.py`: bf is one `[start, end]` slice; bfd backfills
  `[start, end - tail_days]`, then runs one single-day slice per day through
  `end`; bftruncate backfills `[start, end]`, then re-runs the last `tail_days`
  days one at a time. Iteration counts (`1 + tail_days`) match too. Only the
  per-slice `_run_slice` differs.
- **A third cross-version wrapper exists.** `port_visits/cross_version_ais.py`,
  `pipe_events/cross_version_fishing.py` and `pipe_segment/identity_match_key.py`
  all verify binding refs, pin sources, run each binding from a `git worktree`
  and diff outputs pairwise.

Planned extraction order, one step at a time: `dit.cross_version` first, then the
shared run scaffolding, then `dit.phases` (date slicing only; per-slice execution
stays in each workflow), then `dit.cohorts`. Nothing is extracted yet.

### Note (2026-11-20): a third consumer of the single-day slices, and a second image guard

`pipe_segment/ais.py` slices dates like `port_visits/ais.py` and
`encounters/ais.py` (bf, backfill-then-daily, backfill-then-rerun), and adds a
fourth shape, one job per day. It holds the slicing as a pure function
(`plan_slices`, with `check_chain` asserting that the jobs are consecutive), which
is the form a shared `dit.phases` would take. It also copies port visits' image
guard (`check_images`, `_default_images_executed`): two workflows now default to a
DIT overlay image and refuse unreviewed code on it. Neither is extracted here;
both are candidates for the extraction above.

### Update (2026-11-24): date slicing extracted as `dit.slices`

The slice generators are now one library module, `dit.slices` (days, calendar
weeks, calendar months, N-day chunks, an explicit list; a spec string selects
one; `check_partition` checks that slices cover a window exactly once). Its
consumers: `pipe_segment/ais.py` (the daily tails and `4_daily`, through
`by_day`; `plan_slices` and `check_chain` stay in the workflow, unchanged in
behaviour), and `port_visits/ais.py` (the daily tails, through a pure
`mode_slices`, and the slices of `6_parallel`, from `--slices`). `encounters/ais.py`
still slices on its own. What was extracted is the date arithmetic only; how a
slice is executed stays in each workflow, as planned above. `dit.phases` as a
mode framework is still not extracted.

### Update (2026-11-27): one pipe-gaps job, shared by both pipe-gaps workflows

`mode_equivalence.py` and `outage_recovery.py` had two copies of the config
builder, the argv, the in-process pipeline builder and the runner dispatch
(`docs/workflow-reconciliation-2026-06.md` § 3-d). Compared before the port to
pipe-gaps v0.17.1, they had not diverged: only a log line and an error message
differed. Porting both would have edited the same code twice, so they are one
module now, `pipe_gaps/raw_gaps.py`. It is a sibling of the two workflows, not a
library module: it is pipe-gaps-specific. Each workflow's run-cache key hashes
its own file and that module. `mode_equivalence.py`'s job windows are a pure
planner (`mode_windows`), which its executors and its `--dry-run` share.

### Update (2026-12-02): the chain check, the empty-table refusal and the comparison pairs lifted

Port visits' incremental mode (pipe-anchorages PR #184) is the second consumer of
the segmenter's variant machinery, so its generic pieces moved into the library:
`check_chain` to `dit.slices`, `nonempty_tables` and the refusal of tables that
already hold rows to `dit.bq` (`require_empty_tables`), and `comparison_pairs`
with the `--compare` choices to `dit.workflow`. `pipe_segment/ais.py` keeps its
names as aliases, with the same messages; its tests pass unedited.

Copied, not lifted: the variant itself and its parsing (`mode[:axis][@base]`).
The grammar is the same in both workflows, but the second axis (segmenter or
visits), its tags, labels and messages are each workflow's own, and a
parameterised version would be longer than the two copies. So are the base-side
refusals (`check_base_side`) and the image check for `--incremental`, whose
rules differ: pipe-segment reads a version from the tag, pipe-anchorages has no
release with the flag yet and reads the commit. A third consumer would decide the
shape of a `dit.variants`.

### Note (2026-12-10): encounters' image guard and slices

`encounters/ais.py` defaults to DIT's overlay image now, and copies port visits'
image guard (`check_images`, `_images_executed`, `_default_images_executed`): the
third copy. Its rule adds a second refusal (reviewed code at another commit than
the release in the image), so the three copies differ in what they check, not
only in their messages. Its slices are a pure `mode_slices` too, the shape of
port visits', not `dit.slices`: three shapes in a dozen lines. Neither is
extracted here.

### Note (2026-12-10): a second parallel-slices mode

`pipe_segment/segment_vessel_daily.py` has `6_parallel` now, the second
consumer of `dit.slices.check_partition` and `dit.orchestration.judge`. What
runs the slices is copied from `port_visits/ais.py`, not lifted: submit them all
to a thread pool, await them, list the failures in a `ParallelSlicesFailed`,
judge the outcome. The two differ in what a slice is (a docker call of a Beam
step against a BigQuery SQL call), in the reference (`1_bf` against the first
selected variant), and in their checks (port visits bounds workers by the vCPU
budget; this one bounds slices at once by BigQuery's DML places per table). A
third consumer would decide the shape of a shared helper.
