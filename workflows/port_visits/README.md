# `workflows/port_visits/`: port visits (pipe-anchorages)

DIT's tests of the port-visits pipeline in `anchorages_pipeline` (pipe-anchorages). This page covers what is specific to port visits. The framework concepts it relies on (source pinning, run cache, drift check, parallel slices, orchestration declarations, the production-baseline mechanics) are explained in the top-level [`README.md`](../../README.md) and [`docs/architecture.md`](../../docs/architecture.md).

## The pipeline

Port visits has two steps. DIT drives both.

| DIT step name | pipe-anchorages command | reads | writes | how it writes |
|---|---|---|---|---|
| `thin_port_messages` | `port-state-transitions` | messages over `[start, end)`, named anchorages | thinned port messages (production's `raw_port_events`) | deletes its own date range, then appends |
| `port_visits` | `port-visits` | thinned messages from the start date on, `segment_info`, `segs_activity` (bad segments) | port visits | replaces the whole table (`WRITE_TRUNCATE`) |

DIT kept its step names from the old v4 CLI. They appear in `--steps`, Dataflow job names and the `dit_step` label. The commands DIT runs are the current ones.

Port visits is the generation half of the port-visit events. The product step (`product_events_port_visit`) belongs to pipe-events and is out of scope.

## Versions

| | version | CLI | source |
|---|---|---|---|
| Production, AIS v5 DAG (`core.ais.v5`) | pipe-anchorages **v5.0.1** since 2026-11-04 (v5.0.0 from 2026-10-26) | `port-state-transitions` / `port-visits` | drift check at composer `origin/main` 85700ebc3, run locally on 2026-11-25 (reads the checkout with `git show` only) |
| Production, VMS v5 DAGs | v5.0.1 | same | [`docs/composer-snapshots-2026-10.md`](../../docs/composer-snapshots-2026-10.md) § 6, read 2026-11-19 |
| Production, AIS v3 and VMS v3 DAGs | v4.6.4 | old v4 CLI (`thin_port_messages` / `port_visits`) | same, read 2026-11-19 |
| **DIT default** | **v5.0.1**, as DIT's temp-dataset overlay image | v5 CLI only | `ais.DEFAULT_PIPELINE_VERSION`, `ais.DEFAULT_OVERLAY_IMAGE` |
| PR #184 test (run 2026-12-03: all identical) | head cd3f9b0 against its base main a9a9d4c (v5.1.1), both as overlay images | v5 CLI, plus the PR's `--incremental` and state flags on the head | § "Incremental port visits" below |

DIT dropped the v4 CLI and the `--pipeline-cli` switch on 2026-11-19. Passing `--pipeline-cli` now fails with the reason.

The drift check (`composer_drift.py`, run by `workflows/composer_drift.py`) reports port visits **in sync** with the AIS v5 DAG (run locally on 2026-12-03 against composer `origin/main` 38c57d3cc, `git show` only): version, commands and flags of both steps, and all twelve fields of the production-baseline target. It was out of sync there until DIT followed two changes of 2026-12-01/02: the DAG's port-visits task reads `gfw-int-ais-datalake.segments_v1.segment_info`, which core.ais.v5 now builds itself (composer PR #3175), and production sizes Dataflow workers by data volume (composer PR #3172; § "Workers" below). Production's job history confirms the `segment_info` move: the daily jobs read the datalake table from 2026-12-02 on (§ "Production baseline"). The sizing is what the DAG is configured for; no job's machine type was looked at. Three differences are accepted with reasons in the spec: step 1's messages table (DIT reads its staging cohort by design), `--no-rich-logging` and `--wait_for_job` (the last two accepted by owner decision, 2026-11-19). The port-visits spec also keeps a command line of its own, `dit run workflows/port_visits/composer_drift.py`, with `--target` and `--snapshot` (the latter to compare against the backfill DAG's snapshot instead of the daily one). Against the backfill snapshot at 38c57d3cc (run on 2026-12-03) it reports two expected differences: the job-name prefix (a separate DAG) and the machine type of both steps (e2-highmem-4, data volume HIGH).

### The default image

pipe-anchorages has no option to name Beam's BigQuery staging dataset, and DIT's service account may not create one. So the default `--image-tag` (submitter) and `--worker-image` (Dataflow workers) are DIT's overlay of v5.0.1: [`docker/overlays/pipe-anchorages-temp-dataset/`](../../docker/overlays/pipe-anchorages-temp-dataset/README.md). The workflow hands the dataset to the image through the `DIT_BQ_TEMP_DATASET` container variable, from `--bq-temp-dataset`.

What follows:

- A clean checkout of a commit merged into pipe-anchorages `origin/main` runs the v5.0.1 image, whatever that commit is.
- Unreviewed code (a dirty tree, a DIT snapshot, or a commit not merged into `origin/main`) on a default image is refused before any cloud call. Build an overlay image of the commit with `build.sh` and pass it as both `--image-tag` and `--worker-image`.
- DIT never auto-builds an image for port visits: a plain build has no overlay.
- `--build-from-source` runs the working tree through `docker compose`, without the overlay. Fine with `--runner docker`; on Dataflow Beam would try to create its own staging dataset, and the workflow logs a warning.

## Workflows

| file | what it tests | use it when |
|---|---|---|
| `ais.py` | mode equivalence: the same code run several ways must give the same output; with variants, also a base version and step 2 run full, full with state, or incremental | checking re-run and incremental behaviour, a step's parallel loading, or an incremental port-visits change (PR #184) |
| `cross_version_ais.py` | two or more pipeline versions on the same pinned inputs | checking what a code change does to the output |
| `cross_version_ais.py --baseline-production` | one candidate against the table production wrote | checking a candidate against what production published |
| `composer_drift.py` | DIT's argv and production target against production's rendered DAG | after production changes its DAG or bumps pipe-anchorages |
| `orchestration.py` | per step: may slices load in parallel, and the evidence; step 2 run incrementally is declared on its own (`port_visits[incremental]`: sequential, claimed by PR #184) | read by `ais.py`'s `6_parallel` verdict; edited by hand |

All of them are run with `dit run <file> [args]`. `ais.py` reads the pipeline commit from the current directory, so run it from an `anchorages_pipeline` checkout. `cross_version_ais.py` takes `--pipeline-dir` instead.

## `ais.py`: mode equivalence

### Modes

| mode | jobs | what it tests |
|---|---|---|
| `1_bf` | one job per step over `[start, end]` | the reference |
| `2_bfd` | one job over `[start, end - tail_days]`, then one per tail day | steady-state daily processing |
| `3_bftruncate` | one job over `[start, end]`, then the same daily tail again | that re-running processed days replaces them cleanly |
| `6_parallel` | the window cut into slices (`--slices`, default `month`), all submitted at once into one table | that step 1 may load slices in parallel |
| `7_bfdrerun` | `2_bfd`, then the tail days rerun one by one, in order | that rerunning the last days, through the end, gives the same output (the rerun test of incremental port visits, below) |

The default is the first three, each compared with `1_bf` (`--compare reference`; `--compare all-pairs` compares every pair). `6_parallel` and `7_bfdrerun` are opt-in; `6_parallel` is compared with `1_bf` only. There is no mode 4 or 5 here; those numbers belong to other workflows.

In every slice, step 1 runs over the slice and step 2 recomputes everything from `--start` to the slice's end, as production does. The exception is the `incremental` visits value of pipe-anchorages PR #184 (below), where step 2 runs over the slice too.

### Steps and what is compared

`--steps` selects the steps, in pipeline order. A run compares the output of its **last** selected step.

| `--steps` | compared table | key |
|---|---|---|
| `thin_port_messages,port_visits` (default) | `port_visits_<suffix>_<mode>` | `visit_id` |
| `thin_port_messages` | `port_events_<suffix>_<mode>` | `(identifier, timestamp)` |
| `port_visits` (needs `--thinned-message-table` or `--thin-once`) | `port_visits_<suffix>_<mode>` | `visit_id` |

Which table catches what:

- **Step 1's thinned table** is built slice by slice (delete the slice's range, append). It is the table where an incrementality bug shows directly.
- **Step 2's visits table** is rebuilt from `--start` on every call. It shows non-determinism directly, and a step-1 difference only through its effect on visits.

A default run compares visits only. To compare step 1's output directly, run `--steps thin_port_messages`. Comparing both steps' outputs in one run is not built (README Roadmap item 6).

`(identifier, timestamp)` is not guaranteed unique: a segment could hold two messages in one second. It was unique in every mode of the 2026-10-22 staging smoke (333,367 rows each).

Output tables go to `--dest-dataset` (default `tech_great_expectations`, env `DIT_DEST_DATASET`).

### `6_parallel`

*This section is the canonical description of `6_parallel` and of the parallel-slices test. Other pages, the repository README included, link here.*

Some steps may load several date slices at once; others carry state from one run to the next and must run in order. DIT declares which is which per step in `workflows/<pkg>/orchestration.py` (`dit.orchestration`): parallel slices allowed, forbidden or unknown, whether a run depends on the previous one, and the evidence (`verified` with a Cloud Build id, `claimed` with its source, `untested`). The declarations were seeded on 2026-11-24 from the owner's statements, all `claimed` and none verified: `raw_port_events` (port visits step 1) and raw encounters allowed; the segmenter, incremental fishing events and (probably) gaps forbidden. How they map to Airflow (`depends_on_past`, `max_active_runs`): [`docs/plan.md`](../../docs/plan.md) § "Orchestration capabilities". `6_parallel` is the test of such a declaration.

Slices are an expression (`dit.slices`): `--slices day|week|month|<N>d`, or a JSON list of `[first, last]` date pairs, inclusive. The default is `month`, so on the default window (the staging datalake's, since 2026-12-10) the mode submits its 15 months as 15 concurrent jobs into one table, and on `--cohort staging-2020` the 12 months of 2020 as 12. The daily tails of the other modes, here and in the segmenter, use the same generators. `--max-concurrent-slices` caps how many run at once (default: no cap).

Each slice is its own Dataflow job with its own job name and `dit_slice_start` / `dit_slice_end` labels. All are submitted before any is awaited. A failed slice does not stop the others.

The outcome is judged against `thin_port_messages`' declaration in `orchestration.py`, which today says parallel loading is **allowed**, as claimed by the owner on 2026-11-24 (status `claimed`, not `verified`). So:

- slices succeed and the table equals `1_bf`'s: pass (exit 0);
- the tables differ, or a slice failed: fail.

A step declared forbidden would be run too, as a negative test: a difference is then reported "as declared", and no difference as "the declaration may be too strict". No port-visits step is declared forbidden today.

`--dry-run` prints every job, the workers at once (slices in flight times `--max-num-workers`) and the vCPU budget's line, with its warning when the run may exceed the budget, and creates nothing.

Refused before any cloud call:

- step 2 selected (`port_visits` replaces its whole table, so slices would overwrite each other);
- no `1_bf` in `--modes`;
- slices that do not cover the window exactly once, or only one slice;
- `--slices`, `--max-concurrent-slices` or `--allow-many-workers` without the mode.

Workers at once are the slices in flight times each slice's cap. The run's vCPU budget (`--vcpu-budget`, default 400; `world-fishing-827` shares its regional CPU quota with production) is the one bound (owner decisions, 2026-12-10). The refusal above 100 workers that stood here from 2026-11-25 is retired; at 4 vCPU per worker the default budget starts lowering exactly where that refusal started (more than 100 workers is more than 400 vCPU).

- Without `--max-num-workers`, the budget lowers each slice's cap so the slices fit in it: 31 day slices get 3 workers each (93 at once, 372 vCPU), 40 get 2. A run of 31 day slices, refused before, now runs that way. The plan line says so: `workers: 40 slice(s) in flight x 2 worker(s) per slice (the vCPU budget of 400 lowered the cap from 4; --allow-many-workers lifts the budget) = up to 80 at once`.
- `--allow-many-workers` lifts the budget: each slice keeps its cap (`DIT_MAX_NUM_WORKERS_CEILING` still lowers it). A run that then exceeds the budget logs a warning naming the workers and vCPUs in flight: `vCPU budget lifted by --allow-many-workers: 31 Dataflow job(s) at once x 4 worker(s) = up to 124 workers, x 4 vCPU = up to 496 vCPU at once, above the budget of 400, which would allow 3 worker(s) per job. ...`. The plan line ends with `(--allow-many-workers lifts the vCPU budget of 400, which would allow 3 per slice)`.
- An explicit `--max-num-workers` wins over the budget, with or without the flag, and logs the budget's usual warning when the run exceeds it. No run is refused for its workers any more.

The mode never reads the run cache. Its `dit_runs` row is still written, with `status='failed'` when a slice failed, so `make dit-cancel RUN_ID=<id>` can drop a partly filled table.

Slices that share a month partition run their deletes and inserts on it at the same time. BigQuery may fail some of them when its DML queue fills; that would show as a failed slice.

`cross_version_ais.py` refuses `6_parallel`.

### Sources and window

Both port-visits workflows default to the AIS staging datalake since 2026-12-10 (`--cohort staging-datalake`, `dit.cohorts`; owner decision after the run of 2026-12-09 below passed). `--cohort staging-2020` gives the run they had before.

| input | default (staging datalake) | on `--cohort staging-2020` | flag |
|---|---|---|---|
| messages | `gfw-int-ais-staging-datalake.measures_v1.messages_positions` | `pipe_ais_test_202408290000_internal.messages_positions` | `--source-messages-fqn` |
| `segment_info` | `…segments_v1.segment_info` | `_published.segment_info` | `--source-segment-info-fqn` |
| `segs_activity` | `…summarized_positions_v1.segs_activity` | `_published.segs_activity` | `--source-segs-activity-fqn` |
| named anchorages | the production reference table production v5 reads (`named_anchorages_v20260302`), on either cohort | | `--named-anchorages` |
| thinned messages (step 2 alone) | none | none | `--thinned-message-table` |

The datalake's three are the tables the staging DAG gives pipe-anchorages v5.0.1, DIT's version (the port-visits tables' descriptions). `--source-dataset-stem` sets all three 2020-cohort tables at once and needs `--cohort staging-2020` (the datalake's datasets follow no stem; without it the stem is refused); each `--source-*-fqn` overrides one.

The default window is the datalake's, `2025-05-01` to `2026-07-31`; on `--cohort staging-2020` it is `2020-01-01` to `2020-12-31` (142 vessels of 2020 data; the cohort's name carries the snapshot date, not the data date). `--start` and `--end` are **inclusive**; the workflow passes pipe-anchorages `end + 1 day`, since its `--end-date` is exclusive. Other targets: README § "Source data targets".

**The staging datalake.**
- Schema fit: step 1 reads `seg_id`, `lat`, `lon`, `timestamp`, `speed`; step 2 `segment_info`'s `seg_id`, `ssvid`, `vessel_id` and the bad segments' `overlapping_and_short`. All present; both steps' queries dry-run (2026-12-09).
- Data and cost over the window (2026-12-10): `messages_positions` has 6.4 to 16.7 M rows in every month from 2025-05 to 2026-07 (about twice as many from 2026-05, the kpler era). Step 1 over the window reads 10.25 GB, a daily step-1 job about 0.07 GB, step 2's inputs 0.09 GB a job; a default run reads 31.9 GB (dry runs). The run of 2026-12-09 used June 2026: 1.13 GB for step 1.
- `cross_version_ais.py --baseline-production` takes no cohort: it refuses any typed `--cohort` (production defines the inputs), resolves none, and pins production's three tables only. No staging table reaches its pins, its log or its bindings (tested).
- It changes: `ais.py` reads live, so the sources' last-modified times go into its cache key and are checked again before the comparison; `cross_version_ais.py` pins by copy (39.7 GB of copies on the default window).
- **The switch changed the cache keys.** A default run reads other tables over other dates, and the datalake's versions are in its key, so no earlier row is a hit. A run with `--cohort staging-2020` has the params of the old default; its full key still misses its old rows once, since this file's sha1 is in the key and the file changed. Results from before the switch are not comparable with the new default's: other vessels, years and lineage.
- It has a usable thinned table: `port_visits_v1.raw_port_events` is one partitioned table (11.2 M rows, 1.1 GB), unlike the 2020 cohort's date-sharded one, so `--steps port_visits --thinned-message-table` can read it directly. Not the default of anything; pin it by passing it to a run with variants, which copies it.

### Workers

- `--max-num-workers` defaults to **4**, sized for the 2020 staging cohort; unchanged by the switch to the datalake (the run of 2026-12-09 passed with it on June 2026; the 15-month window has not run). Production runs step 2 with 100 (250 in the v5 backfill). Use e.g. 16 for one month of production data.
- The run's vCPU budget (`--vcpu-budget`, default 400; since 2026-12-10) is a ceiling only here: a job at the default cap uses 16 vCPU, so only a run with more than 25 jobs at once is lowered, which takes `6_parallel`'s slices; `--allow-many-workers` lifts it (§ "`6_parallel`"). `cross_version_ais.py` gives each binding its share of the budget (200 each for two bindings side by side).
- Machine type and disk mirror production's daily AIS run (`STEP_WORKER_SIZING`): **e2-custom-4-10496** for step 1, **e2-custom-4-10752** for step 2, 50 GB on both (since 2026-12-03; e2-highmem-4 on both before). A Dataflow run on the staging cohort logs a hint to pass a smaller `--worker-machine-type`.
  - Since composer PR #3172 (2026-12-02), production sizes a task's workers by the data volume its DAG gives the stage (`DataVolume` in composer's `gfw/common/config/sizing.py`). For port visits: the daily AIS DAG gives MEDIUM (the two types above), the AIS backfill DAG HIGH (e2-highmem-4 on both steps), the daily VMS DAG LOW (e2-custom-4-9216 and e2-custom-4-5120).
  - DIT mirrors MEDIUM for every job. Production's choice belongs to the DAG, not to the job: the backfill's step 2 spans the same history as the daily's (2012 to the run's day) and still gets HIGH, so a DIT job's length cannot tell which to mirror. Composer's docstring also says HIGH is the machine types from before the sizing, not measured. So, unlike pipe-gaps, port visits does not pick its sizing by job length.
  - Accepted difference: production's backfill sizing. A long step-1 job on production data, which only the backfill runs in production, can pass `--worker-machine-type e2-highmem-4`. A Dataflow run whose step-1 messages table is outside the staging cohort, with a step-1 job longer than one day and no `--worker-machine-type`, logs one `memory hint:` warning saying so (`step1_memory_hint`, `dit.workflow.long_job_memory_hint`): the mirrored type has about 10 GB, and composer puts step 1's peak at 7.7 GB for one day of AIS.
- Private worker IPs always.

### Run cache

Every mode except `6_parallel` goes through the run cache. The key holds the pipeline commit, the worker-image digest, the submitter-image digest, this file's sha1 and the mode's output-affecting parameters: dates, the resolved source tables of the selected steps, named anchorages, `tail_days` for the daily modes, the steps when not both. `--no-cache` recomputes (for a determinism rerun) and still records the run.

Only the plain variants (the head's `full`, below) read the cache. The others write their rows, with their state tables and their views of the last day, for cleanup only; their keys hold the visits value, the side and the base image, so no plain variant can hit them. The `--thin-once` job shares its key with `--steps thin_port_messages --modes 1_bf`, which runs the same job.

## Incremental port visits (pipe-anchorages PR #184)

[pipe-anchorages PR #184](https://github.com/GlobalFishingWatch/pipe-anchorages/pull/184) (PIPELINE-4845) adds an incremental mode to `port-visits`: `--incremental`, a state table (`--bq-out-port-visits-state`, `--bq-in-port-visits-state`, partitioned by `as_of_date`) and two pre-hooks, `verify_prior_state_hook` and `delete_port_visits_hook`. DIT drives it through `ais.py`, built against the PR head 2bc6bde (2026-12-02) and retargeted to the head **cd3f9b0** (2026-12-03), with its base pipe-anchorages `main` **a9a9d4c** (tag v5.1.1) as the comparison base. Between the two heads only the state table's schema changed for DIT (always-populated fields REQUIRED, the active port a RECORD); the flags, the DAG and the hooks are the same, and the rest is style. What follows about the PR was read from its code at those heads; nothing has run.

### Variants

A `--modes` entry is `mode[:visits][@base]`. A bare mode takes every value of `--visits` (default `full`).

| visits | step 2 runs | writes |
|---|---|---|
| `full` | today's full rebuild from `--start`, no state flag (pipe-anchorages' DAG without a state table) | visits (`WRITE_TRUNCATE`) |
| `full-state` | the same rebuild through the PR's resumable DAG, with `--bq-out-port-visits-state`: the PR's bootstrap | visits, and the state of the job's last day |
| `incremental` | over its own slice, from the state of the day before (`--incremental`, state table as output and input) | the visits it writes again, after deleting them; the state of its last day |

An entry ending in `@base` runs on `--base-image` (submitter and worker); the others on `--image-tag` / `--worker-image`, the head. There is no default base image.

The head's `full` variant of a mode is **plain**: same tables (`port_visits_<suffix>_1_bf`), job names, labels, argv and cache key as before the axis existed, so earlier invocations, the drift spec and `cross_version_ais.py` are unchanged (a test pins the default job's argv literally). The others are tagged `_fs`, `_inc` and `_base` (`port_visits_<suffix>_2_bfd_inc`, `port_visits_state_<suffix>_2_bfd_inc`) and add the labels `dit_visits` and `dit_side`.

**How an incremental chain starts.** Its first job passes `--incremental` too, on empty tables. `verify_prior_state_hook` then finds no state for the day before and no visits up to it, takes it as the first run of the history, and the job starts from an empty state. The PR's own bootstrap, a full run with the state flag, is the `full-state` variant; its state of the last day is compared with the incremental variants' states, so "a full-state bootstrap, then incremental days" is covered by transitivity rather than run as one chain.

### Checks before anything is pinned or run

No cloud call, all at parse time or before the run context is resolved:

- **The chain** (`dit.slices.check_chain`, lifted from the segmenter's workflow): every plan of a variant that is not plain starts on `--start`, has no gap, and ends on `--end`, so reruns continue to the end. That is the PR's reprocess contract ("rerunning the past means rerunning up to the present").
- **The state chain** (`check_state_chain`): an incremental job needs the state of the day before its range, and the PR writes the state of a job's **last day only**. So every incremental job after the first must start on the day after the last day of an earlier job. `3_bftruncate:incremental` is refused: after one job over the window there is no state of the day before a tail day, and `verify_prior_state_hook` would refuse the job. `7_bfdrerun:incremental` (backfill, daily tail, tail again) is the rerun test that works.
- **Images that know the flags** (`check_incremental_support`): pipe-anchorages accepts unknown flags (`allow_unknown=True` in `cli/main.py` at a9a9d4c), so on code without the PR the job would silently run a full rebuild. `full-state` and `incremental` are refused unless every image they run names the PR head's commit in its tag (`build.sh` puts `<commit7>` there; `INCREMENTAL_COMMITS`), or a release with the PR (none yet), or `--assume-incremental-support` is given. With `--build-from-source`, the working tree's `port-visits` command must declare the flags.
- **Empty tables** (`require_empty_outputs`, `dit.bq.require_empty_tables`), at run start, before the input is built: the visits and state tables of every `full-state` and `incremental` variant must hold no rows. Plain and `full` variants are not checked; they truncate, and `cross_version_ais.py` reruns them under fixed suffixes.

### Step 2's input

The test runs step 2 alone (`--steps port_visits`), so the inputs are the same for every variant and step 1 stays out of the result.

- **`--thin-once`** runs step 1 once over the window, on the head's images, into `port_events_<suffix>_input`, and every variant reads that table. This is the way for the 2020 staging cohort (`--cohort staging-2020`): its `raw_port_events` exists only as 365 legacy date-sharded tables (`raw_port_events_20200101` to `_20201230`, checked with `bq ls` on 2026-12-02; no partitioned table in `_internal` or `_published`), and DIT does not read sharded tables. Step 1 is unchanged by the PR, so the head runs it. It reads the 2020 messages, about 4.4 GB (a dry run of 2026-11-19).
- **`--thinned-message-table <table>`** (a partitioned table, e.g. production's `raw_port_events` for a later run on production data): a run with any variant other than the plain ones copies it once at run start over `[--start, --end]` (`dit.bq.pin_source_into_experiment`, role `port_visits_thinned`, 7-day expiry, refused above `--pin-max-gb`), and every variant reads the copy. `--reuse-pin <stamp>` reruns on the same copy. A run of plain variants reads the table as given, as before.

### What is compared

- **Visits** of every sequential variant, on `visit_id`. `--compare reference`, the default since 2026-12-03 (owner decision, as in the segmenter), compares each with the first selected (the reference, `1_bf:full@base` when selected); a run of the default modes compares `1_bf` with `2_bfd` and with `3_bftruncate`, two pairs. `--compare all-pairs` compares every pair, three for the default modes, as the workflow did until then; it tells which of two non-reference variants moved. The verdict is the same either way.
- **State** of the window's last day, on `(ssvid, vessel_id, as_of_date)`, among the variants that write it (head only: the base has no state). Each state table holds the last day of each of its jobs, so it is read through a view of `as_of_date = --end` (`dit.bq.derived_source_into_experiment`, a view in `tech_great_expectations`). Each compared variant creates its own view after its last job, and the view is one of the variant's run-record outputs: it expires with the variant's tables and `make dit-cancel` drops it. A compare-only run (`--skip-pipelines`) creates a missing view with a 7-day expiry, in no record. The key is unique by construction, read from the PR: one state row per `(ssvid, vessel_id)` key per run, every row of a run dated `end_date - 1`, and the run deletes that day first.
- **A state verdict is weaker evidence than a visits verdict, and does not cover the open visits.** Read in table-check v0.3.1 (`backend/schema.py`, the version `requirements.txt` pins), not run:
  - `open_visits` is a REPEATED RECORD whose rows hold a REPEATED `events` record. table-check classifies an array whose element has a REPEATED child as unsupported and leaves the column out of the comparison, with a warning. So a state IDENTICAL says nothing about the open visits.
  - `active_port` is a nullable RECORD of three scalars since the PR head cd3f9b0 (three nullable columns at 2bc6bde). table-check flattens a non-repeated RECORD to `active_port.s2id`, `.lat` and `.lon` and compares each NULL-safe; the sub-fields' REQUIRED mode does not enter its query.
  - The compared columns are therefore `ssvid`, `vessel_id`, `as_of_date`, `last_state`, `last_timestamp`, `last_seg_id` and the three `active_port` fields. `last_timestamp` round-trips through float seconds (`vessel_state.to_seconds`) when a state is carried over a day.

  The state comparisons are logged on their own (`compare state <a> vs <b> -> IDENTICAL|DIFFERENT|ERROR`), and the run ends with a summary that keeps the visits verdict and the state verdicts apart. **A state ERROR after identical visits is a DIT/table-check matter, not a pipeline finding.** Read a state DIFFERENT row by row (float precision) before counting it as one. A state difference or error still fails the run (exit 1). Comparing the open visits needs a hand-written query or table-check support for nested arrays; whether to add either to the workflow is open. For the run of 2026-12-03 they were compared by hand (run history below): identical.
- Any difference fails the run. **A known difference**, stated by the PR's author: vessels with records of several segments at the same instant keep the record of the segment with the most records in the range walked, so incremental day by day can differ from a full rebuild (22 of 387 M closed visits on production data, the author's figure). On the 142-vessel staging cohort it may not occur. If a difference appears, check this first; it is not accepted beforehand.

### Running the PR #184 test

The two overlay images are built and pushed (2026-12-03; digests and build commands: [`docker/overlays/pipe-anchorages-temp-dataset/README.md`](../../docker/overlays/pipe-anchorages-temp-dataset/README.md) § "The images of the pipe-anchorages PR #184 test"). Both runs below are recorded in the run history; each new run needs the owner's go-ahead.

```bash
DIT=<path to this repository>
HEAD_IMAGE=gcr.io/world-fishing-827/dit/pipe-anchorages:pr184-cd3f9b0-temp-dataset-0ba56e19
BASE_IMAGE=gcr.io/world-fishing-827/dit/pipe-anchorages:v5.1.1-a9a9d4c-temp-dataset-905dc761

# A clean checkout of the PR head, so the run records cd3f9b0 and snapshots nothing
git -C "$PROJECTS/anchorages_pipeline" fetch origin pull/184/head:refs/remotes/origin/pr-184
git -C "$PROJECTS/anchorages_pipeline" worktree add --detach /tmp/pa-pr184 cd3f9b0
cd /tmp/pa-pr184

# The plan: 6 variants, 16 Dataflow jobs; creates nothing, reads no commit.
# --cohort staging-2020: the cohort this test ran on (the default until 2026-12-10).
dit run "$DIT/workflows/port_visits/ais.py" --dry-run --cohort staging-2020 \
    --experiment-id pr184 --steps port_visits --thin-once \
    --modes 1_bf:full@base,1_bf,1_bf:full-state,1_bf:incremental,2_bfd:incremental,7_bfdrerun:incremental \
    --base-image "$BASE_IMAGE" --image-tag "$HEAD_IMAGE" --worker-image "$HEAD_IMAGE"

# The run: the same flags without --dry-run, plus a smaller machine for the staging cohort
dit run "$DIT/workflows/port_visits/ais.py" --cohort staging-2020 \
    --experiment-id pr184 --steps port_visits --thin-once --parallel \
    --modes 1_bf:full@base,1_bf,1_bf:full-state,1_bf:incremental,2_bfd:incremental,7_bfdrerun:incremental \
    --base-image "$BASE_IMAGE" --image-tag "$HEAD_IMAGE" --worker-image "$HEAD_IMAGE" \
    --worker-machine-type e2-standard-2 --disk-size-gb 25
```

| variant | image | shows |
|---|---|---|
| `1_bf:full@base` (reference) | base | today's behaviour, before the PR |
| `1_bf` | head | the PR changes nothing without the state flag (the author's claim) |
| `1_bf:full-state` | head | the resumable DAG with no state to read gives the same visits; its state is the state reference |
| `1_bf:incremental` | head | incremental from an empty state over the whole window: matching only, no hand-over |
| `2_bfd:incremental` | head | backfill, then day by day from the state: the hand-over |
| `7_bfdrerun:incremental` | head | the same, then the three days again in order: the delete hook and idempotent reruns |

The run starts with the `--thin-once` job, then the six variants (`--parallel` runs the variants side by side; each variant's jobs run in order). It writes 6 visits tables, 4 state tables and 4 views of the last day, compares visits 5 times and state 3 times. Each output expires with its run record (30 days on the staging cohort; `--output-expiration-days N` to change it): the `--thin-once` table on its own, each variant's tables and view together.

**Cost** (estimate, not measured): 16 Dataflow jobs on the staging cohort, each a few minutes on one to a few workers, plus about 4.4 GB of BigQuery reads for the input; roughly USD 1 to 3 at list prices with e2-standard-2, more with the production-mirrored defaults (e2-custom-4-10496 for step 1, which the `--thin-once` job runs on, and e2-custom-4-10752 for step 2). Basis: Dataflow list prices and the staging job durations measured for the segmenter (build `4bb84ec0`: about five minutes per one-day job, most of it worker start and stop); no port-visits staging run has a measured cost.

**Run it in Cloud Build, on the Python 3.13 ditbox.** pipe-anchorages requires Python 3.13 since v5.1.0 (`requires-python` at a9a9d4c, 2bc6bde and cd3f9b0), and the default ditbox is 3.12, so pass `DITBOX=py313` and the ref's Beam pin, `BEAM_VERSION=2.78.0` (`make dit-cloud` stops without an explicit pin on a variant; [`docs/framework.md`](../../docs/framework.md) § 8). `PROJECTS` must hold a clean clone of `anchorages_pipeline` with the PR fetched. A laptop run also works but blocks the laptop for hours and stalls the job chain when it sleeps. The April 2026 production test below, as it ran (build `d76e37e4`):

```bash
CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= make dit-cloud \
    PROJECTS=<dir with a clean anchorages_pipeline clone> PIPELINE=anchorages_pipeline REF=cd3f9b0 \
    DITBOX=py313 BEAM_VERSION=2.78.0 WORKFLOW=workflows/port_visits/ais.py \
    ARGS="--experiment-id pr184-apr26b --steps port_visits --start 2026-04-01 --end 2026-04-30 \
      --thinned-message-table gfw-int-ais-datalake.port_visits_v1.raw_port_events \
      --source-segment-info-fqn gfw-int-ais-datalake.segments_v1.segment_info \
      --source-segs-activity-fqn gfw-int-ais-datalake.summarized_positions_v1.segs_activity \
      --modes 1_bf,2_bfd:incremental --tail-days 29 \
      --image-tag $HEAD_IMAGE --worker-image $HEAD_IMAGE --parallel"
```

### The April 2026 production test

Backfill against day-by-day incremental on a month of production data, the hand-over the staging cohort is too small to stress. Build `d76e37e4`, 2026-12-04, 10:02 to 17:40 UTC: the `1_bf` job and 30 daily jobs, all done. `raw_port_events` was pinned as a copy; `segment_info` and `segs_activity` were read live, and the job history shows neither written while the run read them (writes at 02:13 and 03:20 UTC that day, next at 02:03 the following day).

- **Result.** 3,539,636 of 3,539,648 / 3,539,654 visits identical; 106 differ (0.003 %) on 87 vessels: 12 only in the backfill, 18 only in the incremental, 76 with other values (mostly events; a few end times, by up to 15 days). The build ends FAILURE because DIT exits 1 on a difference.
- **Every difference sits at a vessel's records of several segments at the same instant**, the one exception PR #184 documents (`CreateInOutEvents._one_record_per_instant`: the record kept is that of the segment with the most records in what the run walks, so a day and a month can keep different ones). About 700 of 1.7 million vessels have such instants in April; all 87 differing vessels are among them, and for 105 of the 106 visits the instant falls inside the visit or within 10 minutes of it (the last at 61 minutes). Such instants jump from 1 to 27 a day to 66 to 107 a day from 2026-04-22, when the AIS provider changed; a coincidence in time, not shown as the cause. A rule that does not depend on the range walked (the segment's id, or its first timestamp) would make the two agree; the PR states the exception as known.
- **The state carries every vessel ever seen, and each run writes a full snapshot.** The state table was 34.5 GiB after 30 daily runs, against 4.7 GiB for the month's visits. A vessel with no records keeps its state, and each run writes one partition holding all of them, with no partition expiration (`PortVisitsStateTableConfig`). Built from the full history, the state would hold about 45.7 million vessels (estimated from `segment_info`; the same count for 1 to 7 April gives 782,058 against the run's 781,972). Compute stays far below production's daily full recompute, but storage grows by a full copy per run. For the PR's author to judge; the design is theirs.
- **Each daily job is CPU-bound on one worker.** About 4.5 of 11 to 17 minutes is worker start and stop; in the jobs examined the autoscaler stayed at one worker (two on day 12) although four were allowed. A 16-vCPU worker (`--worker-machine-type e2-standard-16`) is estimated to cut a day to about 7 minutes; not tried.
- Cost: about 0.06 USD of Dataflow per daily job and 0.40 USD for the backfill at list prices, with Dataflow's shuffle discount; about 5 USD for the run.

### Not covered yet

- A `4_daily`-style mode (every day its own job), the strictest test of the hand-over; on the staging year it would be 366 jobs per variant.
- The cross-version wrapper with per-side flags (`dit.adjust`) for port visits; `@base` covers this PR.
- A later PR head: build its image, add its commit to `INCREMENTAL_COMMITS` (or pass `--assume-incremental-support`), and check that its read sites still match `temp_dataset_incremental.patch`.
- The drift spec compares the plain `full` job only. When composer adopts `--incremental`, the incremental variant's flags become the compared ones, as for the segmenter.

### Commands

```bash
DIT=<path to this repository>
cd "$PROJECTS/anchorages_pipeline"   # clean, merged into origin/main: runs the v5.0.1 image

# See the plan; creates nothing, reads no commit
dit run "$DIT/workflows/port_visits/ais.py" --dry-run

# Cheapest real run: one mode, one month of the staging datalake, no comparison
dit run "$DIT/workflows/port_visits/ais.py" --modes 1_bf --start 2026-06-01 --end 2026-06-30

# Mode equivalence, three modes in parallel, the default window (2025-05-01 to 2026-07-31)
dit run "$DIT/workflows/port_visits/ais.py" --parallel

# The same on the 2020 cohort, the default until 2026-12-10
dit run "$DIT/workflows/port_visits/ais.py" --cohort staging-2020 --parallel

# Step 1 alone: incrementality, compared on (identifier, timestamp)
dit run "$DIT/workflows/port_visits/ais.py" --steps thin_port_messages --parallel

# Step 1 loaded in 15 monthly slices at once, against one job (12 on --cohort staging-2020)
dit run "$DIT/workflows/port_visits/ais.py" --steps thin_port_messages --modes 1_bf,6_parallel

# Unmerged code: build its overlay image first
"$DIT/docker/overlays/pipe-anchorages-temp-dataset/build.sh" "$PROJECTS/anchorages_pipeline" <commit> <label> --push
dit run "$DIT/workflows/port_visits/ais.py" --image-tag <image> --worker-image <image>

# Local check of the working tree, no Dataflow
dit run "$DIT/workflows/port_visits/ais.py" --cohort staging-2020 --runner docker --build-from-source --modes 1_bf --start 2020-01-01 --end 2020-01-07
```

In Cloud Build, `make dit-cloud` from this repository's checkout. The Makefile sets the Beam pin (2.76.0) for this pipeline. The 2026-11-19 staging smoke (build `5f87695c`, run history below) as a pasteable command, with `PROJECTS` pointing at a directory holding a fresh, clean clone of `anchorages_pipeline` (so no untracked local files are uploaded) and `REF=v5.0.1`, a reviewed tag that therefore runs the default v5.0.1 overlay image:

```bash
CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= make dit-cloud \
    PROJECTS=/path/to/clean-clones PIPELINE=anchorages_pipeline REF=v5.0.1 \
    WORKFLOW=workflows/port_visits/ais.py \
    ARGS="--cohort staging-2020 --parallel --experiment-id pv-v501-smoke --worker-machine-type e2-standard-2 --disk-size-gb 25"
```

Run it as your own account (the empty `CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=`), and check `gcloud builds list` afterwards: a hung submission has been retried into a duplicate build before.

### Reading the result

- Each pair logs `compare <a> vs <b> -> rc=<n>`. `rc=0` is identical; anything else is a difference, and the workflow exits non-zero.
- A run with variants also logs `compare state <a> vs <b> -> <verdict>` and ends with a comparison summary, visits and state apart (see "Incremental port visits", What is compared).
- A single mode logs "no pair to compare" and exits 0. That is not a pass.
- `6_parallel` logs its verdict, the declaration it was judged against, and how Airflow may schedule the step as declared.
- Before reading IDENTICAL as a pass, check the window had rows: an empty table compares identical to another empty table.

## `cross_version_ais.py`: versions against each other

Runs `ais.py` once per binding (`--binding name=ref`, a git ref in `--pipeline-dir`) on the same pinned inputs, then diffs the bindings' outputs pairwise per mode. A difference is reported, not a failure. The exit code is non-zero only if a binding failed.

What is pinned depends on `--steps` (copies in `tech_great_expectations`, default 7-day expiry, refused above `--pin-max-gb`, default 1000):

| step | pinned |
|---|---|
| `thin_port_messages` | messages over `[--start, --end]` |
| `port_visits` | `segment_info` and `segs_activity` whole; with step 2 alone also `--thinned-message-table` over `[--start, --end]` |

Every copy's name ends in the pin stamp. The run logs it; `--reuse-pin <stamp>` reruns on the same copies.

The wrapper owns the inputs, dates, modes, steps, suffix and experiment id of every binding. The same flags passed as extras are dropped, so no binding can read an unpinned table.

Its bindings run plain modes only. `ais.py`'s variant flags (`--visits`, `--base-image`, `--compare`, `--assume-incremental-support`, `--thin-once`), `mode:visits` and `@base` entries in `--modes`, and `7_bfdrerun` are refused at argument parsing, before anything is pinned. Passed through, they would have reached every binding and failed only after the copies. `7_bfdrerun` adds nothing here: the bindings rebuild from `--start` in every job.

**Each binding needs its own image to test its own code.** A binding without `--binding-image-tag` / `--binding-worker-image` runs `ais.py`'s default image, v5.0.1, whatever its ref. Two such bindings run the same code, and their diff is empty by construction. A binding whose ref is not merged and that would run the default image fails at its start (sources already pinned; rerun with `--reuse-pin`).

```bash
dit run workflows/port_visits/cross_version_ais.py \
    --experiment-id my-change \
    --cohort staging-2020 \
    --binding before=v5.0.1 \
    --binding after=<branch or sha> \
    --binding-image-tag after=<overlay image> --binding-worker-image after=<overlay image> \
    --modes 1_bf --runner dataflow
```

Bindings run in parallel (`--sequential-bindings` opts out); their log lines are prefixed `[<name>]`. `--dry-run` sets up and removes the worktrees and dry-runs the copies, and runs nothing else. The summary at the end lists `IDENTICAL`, `DIFFERENT` or `SKIPPED` (a binding failed) per mode and pair.

## Production baseline (`--baseline-production`)

`cross_version_ais.py --baseline-production ais-v5-datalake --production-date D` runs only the candidate binding(s), on the inputs production read for day D, and diffs each against production's own output on `visit_id`. Production is not re-run. Mechanics, guards, costs and the first live run: [`docs/production-baseline-2026-10.md`](../../docs/production-baseline-2026-10.md).

What is specific to port visits:

- The run shape is fixed to production's: `--steps port_visits`, `--modes 1_bf`, `--start 2012-01-01`, `--end D`. Other values are refused, because open visits take their end and confidence from the end date.
- The target (`ProductionTarget` in `cross_version_ais.py`) is hand-written from composer and checked field by field by the drift check (12 fields, all matching in the local drift check of 2026-12-03 at composer `origin/main` 38c57d3cc). Since 2026-12-03 it reads `segment_info` from `gfw-int-ais-datalake.segments_v1` (the v3 `global-fishing-watch.pipe_ais_v3_published` table before) and names the daily run's sizing, e2-custom-4-10752 / 50 GB (e2-highmem-4 before). A production job that started before 2026-12-02 read the v3 table, so a baseline of it is refused before anything is pinned (`segment_info_since`, `segment_info_cutover_problem`). The message names the date and the v3 table. Why 2026-12-02, from production's job history (`world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries`, query jobs labelled `airflow_dag_id=core-ais-v5`, `stage=port_visits--v5-0-1` that reference a `segment_info` table, read 2026-12-03):
  - the daily jobs of 2026-11-29 03:24, 11-30 03:53 and 12-01 03:56 UTC read the v3 table;
  - an extra run on 2026-12-01 at 22:39 UTC, and the daily jobs of 12-02 03:33 and 12-03 03:27 UTC, read the datalake table.

  The date is right for every daily job. It refuses only the extra run of 2026-12-01, which errs on the safe side. No target describes the earlier lineage.
- Since v5.0.1, production's port-visits table requires a partition filter on `end_timestamp`. The pins and table-check handle it. Hand-written SQL on a v5.0.1 output, DIT's included, needs `WHERE (end_timestamp IS NULL OR end_timestamp IS NOT NULL)` to read every row.
- Production's job for D runs about three days after D. All four tables now sit in datasets with 168 hours of time travel (`gfw-int-ais-datalake.segments_v1` included, read 2026-12-03), so a run has about seven days from production's job start; with the v3 `segment_info` it had 48 hours. The run refuses to start if the pins would expire within `--production-margin-hours` (default 6).
- A full-history candidate run reads about 1.3 TB through the views, so it needs `--pin-max-gb 1300` and, to match production's speed, `--max-num-workers 100`. Both need the owner's go-ahead.

## Run history

Evidence recorded in this repository. Builds are Cloud Build ids; "run" is DIT's run id.

| date | what | id | result |
|---|---|---|---|
| 2026-05-15 | staging, three modes, v4 CLI, local temp-dataset patch | suffix `cb916bf_94dde7` | 3 of 3 pairs identical on `visit_id` |
| 2026-10-22 | first `make dit-cloud` cross-version attempt | build `d147efc5` | failed loading the workflow; fixed in `dit run` |
| 2026-10-22 | first v5 staging smoke | run `89744c79850f` | failed: overlay patch `21aed7a5` missed a read; fixed by `905dc761` |
| 2026-10-22 | staging smoke, three modes, v5 CLI, PR #176 overlay | run `99cc678ee30c` | 10,291 visits per mode, 0 differing rows |
| 2026-10 | staging cross-version, main b36aed6 vs PR 14b4be8 | build `1f7447b4` | step 1 identical; visits differ in 2 of 10,292 rows (same-second ties, intended by #176) |
| 2026-10 | September 2026, main vs PR | build `2a984881` | DIFFERENT, consistent with #176 |
| 2026-10 | Q3 2026, v4.6.4 vs PR | builds `0c6a46a6`, `77c967ef` | DIFFERENT, consistent with #176 |
| 2026-10-23 | September 2026 three-way, v4.6.4 on the same pins | build `ec8b6dae` | v4.6.4 vs main changes about 1,100 visits (mostly zero-duration ones), v4.6.4 vs the PR about 4,000. Rows with a duplicate `visit_id`: 2,302 for v4.6.4, 2,658 for main, 0 for the PR |
| 2026-10-23 | determinism, September, PR twice with `--no-cache` | build `8a1348d1` | three runs IDENTICAL (3,869,516 rows) |
| 2026-10-23 | production baseline dry run as `automated-testing@` | build `947240a8` | job found, all four time-travel reads dry-run |
| 2026-10-23 | production baseline, PR #176 vs production's 2026-10-20 output, full history | build `7781dd48` | DIFFERENT, consistent with #176. Production 412,190,532 rows (2,801 with a duplicate `visit_id`), the PR 412,181,996, all unique; 9,789 rows only in production (6,849 of them zero-duration), 1,361 only in the PR; 2,715 shared visits changed, 2,342 of them longer. Dataflow took 99 minutes at 100 × e2-standard-2. Breakdown in the baseline doc |
| 2026-11-19 | staging smoke on today's default image (`v5.0.1-767770f-temp-dataset-905dc761`), three modes, both steps, experiment `pv-v501-smoke`, e2-standard-2 / 25 GB passed explicitly (`--worker-machine-type`, `--disk-size-gb`) for this staging run, smaller than the production-mirrored default of e2-highmem-4 / 50 GB | build `5f87695c` | 18 Dataflow jobs done; 10,596 visits per mode; all three pairs IDENTICAL. Also showed private worker IPs and `automated-testing@` reading the v20260302 named-anchorages table |
| 2026-12-03 | PR #184 test (incremental port visits): base main a9a9d4c full rebuild against the PR head cd3f9b0 as `1_bf`, `1_bf:full-state`, `1_bf:incremental`, `2_bfd:incremental` and `7_bfdrerun:incremental`; staging 2020, `--steps port_visits --thin-once`, e2-standard-2 / 25 GB passed explicitly; laptop run from a clean clone at cd3f9b0, DIT at da28ec6 | run `a4e457827b92`, experiment `pr184` | 16 Dataflow jobs done in about 60 minutes. All 5 visits comparisons IDENTICAL (10,596 visits matched each). All 3 state comparisons of 2020-12-31 IDENTICAL (309 vessels each; `open_visits` excluded by table-check). The open visits compared by hand (a query over the four state views, `TO_JSON_STRING` of each vessel's `open_visits` ordered by `visit_id`, events included): 174 open visits, identical for all 309 vessels in every variant. Output expiry (#109) applied live: every output, views included, expires 2027-01-02 (30 days) |
| 2026-12-04 | PR #184 April 2026 production test: head cd3f9b0 `1_bf` against `2_bfd:incremental --tail-days 29`, `--steps port_visits` from pinned production `raw_port_events`, live datalake `segment_info` / `segs_activity`, production-mirrored sizing, cap 4; Cloud Build on `ditbox:py313` (#110), `BEAM_VERSION=2.78.0`, DIT at 93544fb | build `d76e37e4`, run `5d290ce2750a`, experiment `pr184-apr26b` | 31 Dataflow jobs done, 10:02 to 17:40 UTC. NOT IDENTICAL: 3,539,636 visits identical, 106 differ (0.003 %) on 87 vessels, every one at same-instant records of several segments, the exception the PR documents (§ "The April 2026 production test"). Inputs unchanged during the run (job history). State table 34.5 GiB after 30 runs vs 4.7 GiB of visits. Outputs expire 2027-01-03, the pin 2026-12-11 |
| 2026-12-09 | `cross_version_ais.py --dry-run --cohort staging-datalake`, one binding (v5.0.1), DIT 7618c66: access check | build `c6f37f8f` | passed: `automated-testing@` reads `measures_v1.messages_positions`, `segments_v1.segment_info` and `summarized_positions_v1.segs_activity`; the copies' dry runs estimate 4.21, 0.12 and 0.16 GB (June 2026) |
| 2026-12-09 | `ais.py --cohort staging-datalake --runner dataflow --parallel`, three modes, both steps, default v5.0.1 overlay image, production-mirrored sizing, DIT 7618c66; June 2026 (the window then, not today's default) | build `d3904432`, run `f4dfe24ef0dd` | 2 of 2 comparisons IDENTICAL (each mode against `1_bf`), 1,415 visits each; about 62 minutes. Outputs expire after 30 days. The run that decided the switch of the default (2026-12-10) |

The October runs predate v5.0.1 and used the October overlay images; the 2026-11-19 smoke and the 2026-12-09 datalake run are on today's default image. No run on the default window since 2026-12-10 (2025-05-01 to 2026-07-31) yet.

**Not run yet:**

- no production-baseline run since production moved to v5.0.1;
- `6_parallel` has never run (code and tests only, 2026-11-24);

## Known limits and open items

- A default run compares step 2's output only; step 1's incremental table is compared only with `--steps thin_port_messages`.
- `(identifier, timestamp)` as step 1's key is unique in practice, not by construction.
- Recorded open on 2026-10-23: table-check had no multiset comparison, so duplicate `visit_id`s in a baseline showed up as duplicate-key warnings rather than counted differences. Not rechecked against table-check v0.3.1, which fixed a pairing bug with duplicated keys.
- `thin_port_messages` is declared parallel-safe on the owner's claim; `port_visits` is `unknown` and not testable in slices.
- The drift check runs only when someone runs it.
- Production targets are hand-written; the core AIS v3 target is not built.
- Not covered: VMS port visits, AIS full-volume runs, voyages, `anchorages-visited-info`.
- When production bumps pipe-anchorages: rebuild the overlay image and bump the constants. Steps: overlay README § "Default image".
