# pipe-segment in DIT

Entry page for the segmenter. Commands and details:
[`RUN_INSTRUCTIONS.md`](RUN_INSTRUCTIONS.md). Framework concepts (pinning by
copy, run cache, drift check, per-side adjustments, orchestration
declarations) are explained in the repository's [`README.md`](../../README.md)
and [`docs/architecture.md`](../../docs/architecture.md); this page covers
only what is specific to pipe-segment.

## What pipe-segment does

pipe-segment turns normalized AIS messages into tracks. It cuts each vessel's
messages of a day into **fragments**, matches fragments across days into
**segments**, and writes every message with the segment it belongs to. Then
it works out, per segment and per vessel, the most likely identity.

Production runs it as six steps (the `segment.*` tasks of the AIS v3 DAG):

| Step | Kind | Reads | Writes |
|---|---|---|---|
| `segment` | Beam | normalized messages | `messages_segmented`, `segments`, `fragments` |
| `segment_identity` | Beam | `segments`, `fragments` | `segment_identity_daily` |
| `segment_vessel_daily` | BigQuery SQL | `segment_identity_daily` | `segment_vessel_daily` |
| `segment_info` | BigQuery SQL | `segment_identity_daily`, `segment_vessel_daily` | `segment_info` |
| `vessel_info` | BigQuery SQL | `segment_identity_daily`, `segment_vessel_daily` | `vessel_info` |
| `segment_vessel` | BigQuery SQL | `segment_vessel_daily` | `segment_vessel` |

`segment` carries state from day to day: a job continues the segments of the
day before its range. It has two segmenters:

- **full history** (pipe-segment's default): each job reads every stored
  fragment and matches them all again;
- **incremental** (`--incremental`, added in v5.1.0 by pipe-segment PR #227):
  each job starts from the stored segments of the day before its range.

The owner's statement that `segment` must run sequentially (no parallel
slices) is recorded in [`orchestration.py`](orchestration.py), as `claimed`,
not verified. `segment_vessel_daily` is `verified` since 2026-12-11 (parallel
slices allowed, for month slices; § "`6_parallel`: slices at the same time").
The other four steps are `unknown`. The segmenter's claim is about the jobs that
build one set of tables: `ais.py` runs its variants side by side by default
since 2026-12-10, but each variant has its own tables and runs its jobs in
order.

## Which versions production is configured for

Read from composer-dags-production's rendered DAG snapshots, which is what the
drift check reads. These are statements about the DAGs, not about a job that
ran.

| DAG | pipe-segment | `segment` passes `--incremental` | Since |
|---|---|---|---|
| AIS v3 (segment group) | v5.1.0 | yes | 2026-11-20 (composer PR #3145); v5.0.3 without the flag before |
| AIS v5 | none: waits for the v3 segment group and reads its tables | n/a | n/a |
| VMS v5 (own segment stage) | v5.0.3 | no (full history) | unchanged |

DIT mirrors the AIS v3 segment group. No DIT workflow mirrors the VMS segment
stage.

**Update 2026-12-09.** The table above is out of date. At composer
`origin/main` 728f967eb the AIS v3, AIS v5 and VMS v5 daily DAGs all run
pipe-segment v6.1.1, with the v6 command line (commands renamed, e.g.
`segment_vessel_daily` became `segment-vessel-daily`). The AIS v5 DAG has its
own segment group since composer PR #3175 (2026-12-01), writing to
`gfw-int-ais-datalake.segments_v1`. `ais.py` and `identity_match_key.py` still
drive v5.1.0, and both their drift specs drift (known, in
`tests/test_composer_drift_live.py`); porting them is a separate job.
`segment_vessel_daily.py` (below) drives v6.1.1, and its spec is in sync.

**The drift check caught the move to v5.1.0.** Composer PR #3145 merged on
2026-11-20 at 17:26 UTC; hours later the drift runner exited 1, with both
pipe-segment specs reporting the version on every step and `--incremental` on
`segment`. DIT followed the same day: the default image became the v5.1.0
overlay and `ais.py` defaults to the incremental segmenter. Since 2026-11-24
both specs compare `--incremental` (the base command line passes it, as the
DAG's task does) and accept the two table flags an incremental job adds as
DIT's own; `ais.py`'s full-history reference job leaves the flag out on
purpose. Before 2026-11-24 `identity_match_key` accepted `--incremental` as a
difference, because every binding ran full history. Each accepted difference
has its reason in [`composer_drift.py`](composer_drift.py). This is what the
DAG is configured for; whether a production run has executed with it was not
checked.

## DIT's default image

Both workflows default to **DIT's temp-dataset overlay of pipe-segment
v5.1.0**: `gcr.io/world-fishing-827/dit/pipe-segment:v5.1.0-4ddde03-temp-dataset-04b40b54`.
An overlay of v5.0.3 exists too. Digests, build steps and why the overlay is
needed: [overlay README](../../docker/overlays/pipe-segment-temp-dataset/README.md).

In short: Beam stages each BigQuery query result in a dataset, and pipe-segment
cannot be told which one. Beam then tries to create one, which DIT's service
account may not. The overlay reads the dataset from `DIT_BQ_TEMP_DATASET`,
which both workflows set from `--bq-temp-dataset`.

Image rules shared by both workflows:

- reviewed code (a commit merged into pipe-segment `origin/main`) runs the
  default image, whatever that commit is;
- unreviewed code on the default image is refused before anything is pinned;
- DIT never auto-builds a pipe-segment image (a plain build has no overlay).
  Build an overlay image of the commit with the overlay's `build.sh`.

## The two workflows

| | [`ais.py`](ais.py) | [`identity_match_key.py`](identity_match_key.py) |
|---|---|---|
| Question | Does `segment` write the same tables however the window is cut into jobs, and with either segmenter? | Do two refs of pipe-segment (or of gpsdio-segment, through a pipe-segment branch) write the same tables? |
| Kind | mode equivalence | cross-version A/B |
| Steps run | `segment` only | all six (or `segment` only with `--skip-downstream`) |
| Unit | a variant: (mode, segmenter, side) | a binding: `name=ref` |
| Code compared | one image, plus an optional earlier version (`@base`, `--base-image`) | one image per binding (`--binding-image`) |
| Different flags per side | no: both sides get the same flags | yes: declared and ad hoc adjustments |
| Tables compared | `segments`, `messages_segmented`, `fragments` | up to eight (one per output) |
| Exit code on a difference | 1 | 0 (differences are information); 1 only if a binding failed |
| Run so far | yes, six Cloud Build runs (below), the last on the staging datalake | one laptop smoke of `segment`, 2026-06-03, on v5.0.3; never on the overlay images; its `--dry-run` fails in Cloud Build (§ "Known limits") |
| Default source | the staging datalake since 2026-12-10 (`--cohort staging-2020` for the 2020 cohort) | the 2020 cohort |
| Units run at once | every variant side by side since 2026-12-10 (`--no-parallel`: one after the other); a variant's jobs in order; the first failure stops the others after their current job | bindings one after the other |

Use `ais.py` to test a change to how `segment` chains days (PR #227 was such a
change), or to compare two versions on `segment` alone. Use
`identity_match_key.py` when the downstream identity tables matter, when the
two sides need different flags, or for the gpsdio-segment identity-match-key
experiment it was written for.

Both read a pinned copy of the source, so a difference comes from the code.
Neither uses the run cache.

## `segment_vessel_daily.py`: one v6 step, base against head

Written on 2026-12-09 for pipe-segment PR #257 ("compute all days of
segment_vessel_daily in a single query", branch
`PIPELINE-4879-single-query-segment-vessel-daily`, head 9a1ca86), against
production's release v6.1.1 (81780b9, `origin/main` that day). It works for
any version with the v6 command line. Run in Cloud Build on the staging input
(2026-12-09) and on production's input (2026-12-10): 6 of 6 IDENTICAL both
times (§ "Run history"). It has no `--cohort`: its default input is the
staging datalake's table, and its own window (2024-12-25 to 2025-01-14) is
not the cohort's.

### What it tests

`pipe-segment segment-vessel-daily` reads `segment_identity_daily` and writes
`segment_vessel_daily`: for each day of its range, the identities of the
30-day window that ends on that day, and a vessel_id per segment. It deletes
the days of its range from its output table, then appends them. It is
BigQuery SQL run in the pipeline's container: no Beam, no Dataflow, no overlay.

v6.1.1 runs one query per day. The PR runs one query for the whole range,
repeating each input row for every day whose window contains it. The command
line is the same on both sides, so both get the same flags.

The unit is a variant: a mode and a side. Each variant writes its own table.

| Mode | Calls over the window |
|---|---|
| `1_bf` | one call over the whole window |
| `2_bfd` | one call up to the tail, then one call per tail day (`--tail-days`, default 3) |
| `3_bftruncate` | one call over the whole window, then the tail days again |
| `4_daily` | one call per day: production's daily path |
| `8_chunks` | consecutive chunks (`--chunks`, default `15d`, the VMS daily DAG's range; `month` cuts calendar months) |
| `6_parallel` | slices (`--slices`, default `month`) whose calls run at the same time, into one table; opt-in (§ "`6_parallel`: slices at the same time") |

A `--modes` entry ending in `@base` runs on `--base-image`, by default
production's own image of v6.1.1
(`us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-segment:v6.1.1`;
DIT only pulls it). The others run the head.

The default `--modes` is `1_bf@base,4_daily@base,1_bf,2_bfd,3_bftruncate,4_daily,8_chunks`.
Every variant is compared with the first, `1_bf@base` (`--compare all-pairs`
compares every pair). Any difference exits 1.

- `1_bf` against the reference is the PR's claim: the single query writes what
  the loop wrote.
- `4_daily`: production's daily run is unchanged. On the PR's code it is the
  new query with a one-day range, which the PR's own tests do not cover.
- `2_bfd`, `3_bftruncate`, `8_chunks`: the result does not depend on how the
  window is cut. A chunk edge inside a 30-day window is where a lookback error
  would show.
- `4_daily@base` is a determinism probe. In v6.1.1 a call over a range and a
  call per day run the same one-day query per day. If the two base variants
  differ, v6.1.1 is not deterministic on this input. One construct can make it
  so: the `LEAD` over each vessel's rows, ordered by `first_pos_timestamp`, has
  no tie-break (on both sides). The default window's input has 50 groups of
  tied rows (101 rows) among the rows that `LEAD` orders (query, 2026-12-09).
  Whether a tie changes a result is not known.

### `6_parallel`: slices at the same time

Added 2026-12-10 at the owner's request. Run the same day on the staging
datalake's 15 months, 15 month slices at once on each side: no difference, no
BigQuery limit error (Cloud Build `4aed1654`; "The 15-month run" below).

**Why the step may allow it.** At v6.1.1 and at the PR head (9a1ca86), each
day's output reads only `segment_identity_daily` over `[D - 29, D]`, never
the step's own output (`src/pipe_segment/pipelines/segment_vessel_daily/main.py`,
`assets/queries/segment_vessel_daily.sql.j2`, read with `git show`). So the
days are independent at the data level. This mode tests it.

**The declaration, since 2026-12-11** (owner decision): `allowed`,
independent of the previous run, `verified`, source Cloud Build `4aed1654` (the
15-month run below). Its scope: month slices of the staging datalake.
Slices within one month (which delete and append in one partition at once)
are untested; the plan still warns about them. Before the decision the entry
was `unknown` and `untested`.

**What it does.**

- The window is cut into slices by `--slices` (a `dit.slices` spec, default
  `month`). At least two, covering the window exactly once.
- Each slice is one call. Every slice writes into the variant's one table.
  Both sides may run it: `6_parallel` runs the head, `6_parallel@base`
  production's v6.1.1 image.
- `--max-concurrent-slices N` caps how many run at once. Default: all, at
  most 15: the most slices at once a run has shown without a BigQuery limit
  error (the 15-month run below). That is a measured floor, not a safe edge;
  the owner can change the default. More than 15 warns, more than 22 is
  refused (below). A cap makes the other slices wait, which weakens the test.
- It is compared with the reference only, `1_bf@base` by default, exactly, on
  `seg_id, ssvid, day`. `--compare all-pairs` applies to the other variants.
  The reference must run its calls in order, so `--modes` with `6_parallel`
  entries alone is refused.
- The outcome (identical, different, or a slice failed) is judged against
  the declaration (`dit.orchestration.judge`, [`docs/framework.md`](../../docs/framework.md)
  § 11). With `allowed`, identical passes, and a difference or a failed slice
  fails (exit 1): either the step has a defect under concurrent loads, or the
  declaration is wrong. (With `unknown`, as before 2026-12-11, the exit codes
  are the same and the log says how to record a passing run.) Nothing changes
  the declaration automatically.
- A failed slice does not stop the others. Once all are done, the failures
  are listed, the variant is neither checked nor compared, and its run-cache
  row is written with status `failed` (so `make dit-cancel` finds the table).
  The other variants still run and are compared. The summary says, per
  `6_parallel` variant, whether its exit code comes from failed slices or from
  a difference with the reference.
- A cancelled build or a Ctrl-C while slices wait for a free place asks the
  run to stop (`dit.runstate`): the waiting slices are not started, the
  running ones finish. A stop request left in the process from before is
  cleared once at the start of the run.
- With `--skip-comparisons`, a `6_parallel` variant whose slices all passed is
  neither compared nor judged, and the log says so; one with a failed slice is
  still judged (exit 1).
- It never reads the run cache: a concurrency outcome need not repeat, and a
  hit would report an older run's result as this run's. The slices are in
  its cache key.
- Every line a call's container writes starts with its variant, and for this
  mode its slice: `[6_parallel@base slice 3/15] ...`. (The prefix is new for
  every mode of this workflow; the calls and tables are unchanged.)
- `--slices` and `--max-concurrent-slices` without a `6_parallel` entry are
  refused, as in port visits.

**What slices can still collide on: the output table.** Each call creates the
table if needed, deletes its days with a DML `DELETE`, appends them with query
jobs (WRITE_APPEND; one query per day at v6.1.1, one per call at the PR head),
then updates the table's metadata (gfw-common v0.28.0 retries that update when
the table changed meanwhile). The table is partitioned by MONTH on `day`
(`table_config.py`). BigQuery's documented limits (read 2026-12-10 through
the documentation of [quotas](https://docs.cloud.google.com/bigquery/quotas) and of
[DML](https://docs.cloud.google.com/bigquery/docs/data-manipulation-language)):

| Limit | Value | What the workflow does |
|---|---|---|
| Mutating DML (`UPDATE`, `DELETE`, `MERGE`) running at once per table | 2 | |
| Mutating DML queued per table | 20; more fail: "Too many DML statements outstanding against table ..., limit is 20" | Refuses more than 22 slices at once per variant (`MAX_SLICES_IN_FLIGHT`). Default 15, the most a run has shown without a limit error: they fit in the queue even before any runs. Variants side by side (`--parallel`) write different tables, so they do not add up. |
| Concurrent mutating DML on the same partition | they conflict; BigQuery reruns a conflicting statement up to three times | Warns in the plan when two slices touch the same calendar month. Month slices touch none. |
| DML statements per table (quotas page) | 25 per 10 seconds | 22 DELETEs at most at once: under it. |
| Table updates per partitioned table (query jobs that append, DML, metadata) | 50 per 10 seconds; the error ("too many partitioned table update operations") is transient | Warns when more than 15 slices run at once, the most a run has shown without a rate-limit error: `4aed1654` ran 15 month slices of v6.1.1 (which appends one day per query, one query after the other; 457 day queries in all) on one table, at roughly 25 table updates per 10 seconds on average, half the limit. A measured floor, not a safe edge: a faster image or a denser window could exceed the limit at 15 or fewer slices, with no warning. A warning only. The BigQuery client restarts a query job that fails with `rateLimitExceeded` (read in google-cloud-bigquery 3.41.0; pipe-segment pins 3.40.1, not read). |
| Partition modifications per column-partitioned table (quotas page) | 30,000 per day; DML statements do not count toward it | One append per day of the window at most: 457 for the 15 months. |

What the 15-month run showed, with 15 month slices on one table (Cloud Build
`4aed1654`, its log): no DML conflict ("Could not serialize"), no "Too many DML
statements outstanding", no rate-limit error. gfw-common's metadata update
found the table changed 20 times ("Table changed while updating its metadata,
retrying": 18 in `6_parallel`, 2 in `6_parallel@base`) and recovered each
time within its roughly 120-second budget, so its 412 retry held with 15
slices. Above 15, up to the 22 the code allows, that margin is not measured:
the metadata-update retry, not the DML queue, may be what limits more slices
at once.

Still open: whether a `DELETE` that matches no row (the tables start empty)
counts as a mutation of its partition, and so can conflict. Month slices never
share a partition, so that run could not show it; slices that share a month
would (the plan warns about them).

**The 15-month run** (the staging datalake's window, 2025-05-01 to
2026-07-31; without `4_daily`, which would be 457 calls per daily variant):

```bash
make dit-cloud PROJECTS=/tmp/dit-projects PIPELINE=pipe-segment REQUIRE_CLEAN=1 \
    DITBOX=py313 BEAM_VERSION=2.78.0 \
    WORKFLOW=workflows/pipe_segment/segment_vessel_daily.py \
    ARGS="--experiment-id pr257 --start 2025-05-01 --end 2026-07-31 --parallel --modes 1_bf@base,1_bf,2_bfd,3_bftruncate,8_chunks,6_parallel@base,6_parallel"
```

Add `--dry-run` to `ARGS` first. It plans 71 calls in 7 variants (1, 1, 4, 4,
31 chunks of 15 days, and 15 month slices on each side) and 6 comparisons, all
with `1_bf@base`. The copy covers 2025-04-02 to 2026-07-31. Month slices share
no partition, and 15 at once is the default, so the plan warns about nothing.

**Run on 2026-12-10** (Cloud Build `4aed1654`, dry run `03b7a6a9` before it,
run `727a0df3fb4e`, experiment `pr257-dl15`, DIT 763df70; § "Run history"):
build 19:18 to 19:48 UTC, 30 minutes. All 6 comparisons IDENTICAL against
`1_bf@base`, 315,115 rows each; both `6_parallel` variants judged against the
declaration as it was then, `unknown`: exit 0, no difference. The copy was 0.23 GB (BigQuery
dry run). Times from the log:

| Variant | Calls | Time |
|---|---|---|
| `6_parallel@base` | 15 month slices at once, 457 v6.1.1 day queries in all | 19:19:43 to 19:22:44, about 3 minutes |
| `1_bf@base` | the same 457 day queries in one call, one after the other | about 19:19:43 to 19:47:00, about 27 minutes: the run's length |
| `6_parallel` | 15 slices at once on the PR's code, one query each | about 2 minutes |
| `1_bf` | one query on the PR's code | about 1.5 minutes |
| `8_chunks` | 31 calls in order | to 19:30:55 |

So 15 slices at once ran v6.1.1's 457 day queries about 9 times faster than
one call. On 2026-12-11 the owner recorded this run in `orchestration.py`:
`segment_vessel_daily` is `verified`, parallel slices allowed, for month
slices (above). A run judged against it now reads "pass" when identical.

### Input and pin

| Source | Flag | Size | Notes |
|---|---|---|---|
| `gfw-int-ais-staging-datalake.segments_v1.segment_identity_daily` | default | 2,579,891 rows, 1.64 GB | Written by pipe-segment v6.1.1. MONTH partitions on `summary_timestamp`, 2012-01 to 2026-11, clustered on it. About 340 vessels a day. Last modified 2026-12-06, so it may still change: the workflow pins it. |
| `gfw-int-ais-datalake.segments_v1.segment_identity_daily` | `--production-input` | 268.6 GB, 1.31 billion rows | What the AIS v5 DAG reads. Opt-in. |
| any other | `--source-table FQN` | | Must be partitioned on `summary_timestamp`. |

The input is copied once, before any call, over `[start - 29 days, end]` on
`summary_timestamp`. The lookback must be in the copy: without it both sides
would compute on truncated windows and could still agree. `--window-days N`
changes the window for every call and for the copy.

The copy's name holds a hash of the source's full name: the staging and
production inputs share their table name, and without it `--reuse-pin` with the
other source would read the first run's copy without a word. The copy is capped
at 50 GB by default (`--pin-max-gb`), not DIT's 1 TB, so a mistyped wide window
with `--production-input` is refused instead of copied.

Default window: 2024-12-25 to 2025-01-14, both included (21 days). It crosses a
month and a year boundary, so both `15d` and `month` chunks cut it in two. Every
day of it and of its lookback has rows (650 to 1,000 a day; query, 2026-12-09).
The copy is estimated at 0.074 GB (the workflow's `--dry-run`, 2026-12-09);
with `--production-input`, 4.9 GB.

### Outputs and checks

- Each variant writes
  `world-fishing-827.tech_great_expectations.segment_vessel_daily_<suffix>_<variant>`.
  The step deletes its range from whatever table it is given, so any other
  `--dest-dataset` is refused at argument parsing.
- The tables must be empty before the run.
- After the run each table must hold rows, and `seg_id, ssvid, day` must be
  unique in each (one small query per table). Otherwise nothing is compared and
  the run exits 1.
- The comparison is exact: `table-check`'s default float tolerances are
  switched off (`dit.compare.compare_tables(..., exact=True)`). The eight
  identity columns are non-repeated RECORDs, which `table-check` v0.3.1
  flattens and compares field by field.
- The summary prints DIFFERENT for any non-zero code from the comparison, as
  the other workflows do. That code can also mean the comparison itself failed
  (`table-check` could not run or wrote no summary); read the log before
  reading it as a difference.

### Images

The step needs no overlay, so this workflow uses the plain image rule, unlike
the two workflows above:

- reviewed code runs the default `--image-tag`, production's v6.1.1 image;
- unreviewed code (the PR) gets `gcr.io/world-fishing-827/dit/pipe-segment:dit-<commit>`,
  built from the commit by a kaniko Cloud Build (`dit.worker_image`), or reused
  when it exists;
- `--image-tag` is always respected; `--build-from-source` runs the working
  tree (head only; the base still runs its image).
- A dirty checkout is recorded as `HEAD` by the docker runner, with no snapshot,
  so the image lacks the uncommitted changes. The run warns loudly; commit them
  or pass `--build-from-source`. (`make dit-cloud` snapshots a dirty tree, so
  in Cloud Build the commit holds them.)

One refusal: reviewed code that is not the commit tagged v6.1.1, on the default
image. After the PR is merged, a clean `origin/main` is reviewed, and the head
would run production's v6.1.1: base and head would be the same code. The run
stops before pinning unless `--image-tag` names an image of that commit.

### Run cache and costs

Each variant goes through the run cache, one table per record. The key holds
the code (the head's commit and image digest; the base's image digest), the
window, every call's days and the pinned copy's name. So only a rerun with
`--reuse-pin <stamp>` can hit: after a new PR commit, the base variants are
reused and the head variants run again. Tables expire after 30 days. A base
variant's `dit_runs` row records the base image's provenance: for production's
image, v6.1.1's full commit id (81780b9c92c5...), reviewed, with no snapshot parent.

`--job-costs <run_id>` prints the bytes billed, slot time and elapsed time of
a run's BigQuery jobs, per side and mode, from
`world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries`. That log is
about 6 hours behind, so run it later. Each read is capped at 5 GB; a BigQuery
dry run of the query over its default search window (creation days 2026-12-06
to 2026-12-09, both included) estimated 0.48 GB. The PR reports bytes and wall
time only; slot time is what its repetition of rows (up to 30 times) costs.

### Running it for PR #257

Use a fresh clone at the PR head (a directory of its own, here
`/tmp/dit-projects`), so the build uploads no local files and no
snapshot is pushed. pipe-segment v6 needs Python 3.13 and Beam 2.78 in the
build:

```bash
git clone git@github.com:GlobalFishingWatch/pipe-segment.git /tmp/dit-projects/pipe-segment
git -C /tmp/dit-projects/pipe-segment fetch origin pull/257/head
git -C /tmp/dit-projects/pipe-segment checkout 9a1ca86
make dit-cloud PROJECTS=/tmp/dit-projects PIPELINE=pipe-segment REQUIRE_CLEAN=1 \
    DITBOX=py313 BEAM_VERSION=2.78.0 \
    WORKFLOW=workflows/pipe_segment/segment_vessel_daily.py \
    ARGS="--experiment-id pr257 --parallel"
```

The workflow is on DIT's `main` since 2026-12-09 (7618c66). Add `--dry-run` to
`ARGS` first to see the plan; it creates nothing. The build
first builds the PR's image (a nested kaniko build), then runs 54 calls in 7
variants and 6 comparisons. Add `--production-input` to read production's
table instead (pinned by copy too).

**Cost, estimated, not measured.** Default run on the staging datalake: at most
about 5 GB billed in BigQuery (74 queries and 54 deletes, each reading at most
the 0.074 GB copy or the small output table, with BigQuery's 10 MB minimum per
query, plus the checks and `table-check`), so a few US cents; no Dataflow. With
`--production-input` and the same modes: at most about 250 GB, about 1.6 USD on
demand; the copy's clustering should lower it. Measured build times: about 15
minutes on the staging input (with the kaniko build), about 12 minutes on
production's input (§ "Run history").

### Checked by the runs, and not

- Checked (2026-12-09/10): `automated-testing@` reads
  `gfw-int-ais-staging-datalake.segments_v1` and production's
  `gfw-int-ais-datalake.segments_v1.segment_identity_daily` (both pinned by copy
  as the build's identity); production's v6.1.1 image is pulled from Cloud
  Build's nested docker; the kaniko build of pipe-segment v6's `prod` stage
  succeeds (build `f031c51d`).
- **Finding about PR #257** (build `35efe14f`, 2026-12-10, outside the
  workflow: `pipe-segment segment-vessel-daily --dry-run` with each image, staging
  input, an output table that does not exist): v6.1.1 succeeds; the PR head
  fails at the delete with `NotFound` (table not found), so the PR's `--dry-run`
  needs an existing output table.
- Not checked separately: whether the default window's `LEAD` ties change any
  result (the comparisons are exact and IDENTICAL), and a range that starts on
  the table's first day (2012-01-01, empty lookback; possible with `--start`).
- Checked by `4aed1654` (2026-12-10): `6_parallel` on both sides, 15 month
  slices at once per table, identical to `1_bf@base`, with no BigQuery limit
  error, and gfw-common's 412 retry of the metadata update held (20 retries,
  all recovered). The owner recorded it on 2026-12-11: the step's declaration
  is `verified` (allowed, for month slices). Not checked: slices that share a
  month (whether a `DELETE` matching no row conflicts), more than 15 at once,
  a failed slice or a cancel on a real build (tested against mocks only).

## No satellite timing offsets in DIT

*This section is the canonical statement of the decision and its figures.
Other pages, such as `RUN_INSTRUCTIONS.md`, only summarise it; when the
decision or its figures change, update this section first.*

**DIT's segmenter workflows do not run pipe-segment's satellite timing
offsets** (owner decision, 2026-11-20). Production's `segment` task works out,
per receiver and hour, how far a satellite's clock is off, and drops the
messages of the hours above a threshold. A DIT run does neither: it passes none
of the four satellite flags and writes no offsets table. There is no option
for it. `identity_match_key.py` rejects the old `--include-satellite-offsets`
flag at argument parsing.

Why (measured or read on 2026-11-20):

- **The offsets must be computed from the full message feed, not from a test
  cohort.** The staging cohort's own offsets table
  (`pipe_ais_test_202408290000_published.satellite_timing_offsets`) was
  computed from the full feed when the cohort was built. Computed from the
  cohort's 142 vessels, the offsets come out different and noisy. For January
  2020: 990 receiver-hours above the segmenter's 30 s threshold, against 183
  in the cohort's table, with 39 in common. A run on them would drop the wrong
  messages.
- **The full feed is too large to read on every test run:** about 4.1 TB for
  2020.
- **pipe-segment has no option to read precomputed offsets.** `segment`
  computes them from three inputs and uses them in the same run (`pipeline.py`
  lines 195 to 222 at v5.0.3).
- Secondary: the satellite positions are date-sharded tables in another
  organisation (366 tables, 139 GB for 2020), and the offsets query reads its
  message source through a table wildcard that does not match a partitioned
  table.

What follows:

- On the 2020 staging cohort, DIT's `messages_segmented` keeps the messages
  the correction would drop: 1,361 receiver-hours in 2020, on 27 receivers and
  173 days, by the cohort's own offsets table. For those hours DIT's output is
  **not comparable with production's historical output**.
- **Comparisons between two DIT runs are not affected:** both sides run
  without the correction.
- The correction only ever applied to data that carries satellite receiver
  IDs. The current feed has none (since 2026-04-22), so production computes no
  offsets for current data either.
- The drift check accepts the four flags as differences of the `segment` step
  ([`composer_drift.py`](composer_drift.py)).

What would change this: an option in pipe-segment to read an offsets table
instead of computing one. Not planned work.

## Sources and sizes

| Source | Used by | Size (estimates from BigQuery dry runs, not billed bytes) | Notes |
|---|---|---|---|
| `gfw-int-ais-staging-datalake.vessel_transmissions_normalized_v1.messages` (staging datalake; `ais.py`'s default since 2026-12-10) | `ais.py` by default, `identity_match_key.py` with `--cohort staging-datalake` | Estimated: 26.88 GB pinned for the default window, 2025-05-01 to 2026-07-31; 2.59 GB for June 2026 (dry runs, 2026-12-10 and 12-09) | 500 vessels. Partitioned by day on `timestamp`, clustered on `ssvid`. Every day of the window has 275,336 to 781,571 rows. |
| `world-fishing-827.pipe_ais_test_202408290000_internal.normalized_messages` (2020 staging cohort; `--cohort staging-2020`) | `identity_match_key.py` by default, `ais.py` with `--cohort staging-2020` (its default until 2026-12-10) | Estimated: 10.7 MB for one day, 363 MB for January 2020, 3.78 GB for 2020 (dry runs, 2026-11-19/20) | 142 vessels; data is 2020 only, despite the 2024 snapshot date in the name. Partitioned by day on `timestamp`. Each day of January 2020 has 66,000 to 90,000 rows. |
| Production's normalized AIS messages (AIS datalake) | `ais.py` run `56af531e`, via `--source-normalized-table` | Estimated: 13.3 GB pinned for the 10 days (dry run, 2026-11-24); measured: 8.2 to 8.6 million messages a day | December 2012, 10 days: 81,357,979 rows in `messages_segmented` per variant. |

`--source-normalized-table` must be one table partitioned on `timestamp`: not a
view and not date-sharded tables. The incremental segmenter fails on a day
without messages, so every day of the window must have some.

**The staging datalake (`--cohort staging-datalake`; `ais.py`'s default since
2026-12-10).** Both workflows take it (`dit.cohorts`); an unset
`--source-normalized-table` then reads
`gfw-int-ais-staging-datalake.vessel_transmissions_normalized_v1.messages`,
the table the staging DAG gives pipe-segment v6.1.1. `ais.py` defaults to it
since the owner's decision of 2026-12-10, after its run of 2026-12-09 passed
(`fd41ed7b`, run history); its window defaults to the cohort's, 2025-05-01 to
2026-07-31, and `--cohort staging-2020` runs January 2020 of the 2020 cohort as
before. `identity_match_key.py` keeps the 2020 cohort, and `--date-range`
required.
- Schema fit at v5.1.0: `segment` reads `SELECT * EXCEPT (timestamp)` and keeps
  20 named fields (code reading), all present; the datalake has `class_b_cs_flag`
  where the 2020 cohort has `shard_date`, and v5.1.0 reads neither. The read and
  the days-count query dry-run (2026-12-09).
- Every day from 2012-01-01 to 2026-12-07 has messages; the default window's 457
  days have 275,336 to 781,571 each (192,421,113 in all, 421,054 a day on
  average), and June 2026 573,712 to 729,096 (average 652,785; partition
  metadata, `INFORMATION_SCHEMA.PARTITIONS`, read 2026-12-10), all from kpler
  (no receiver). Do not let a window reach the current day: the
  table gets a new day daily.
- Cost (dry runs): the copy of the default window is 26.88 GB, and a default run
  reads it four times in full-window jobs, about 135 GB in all. The run of
  2026-12-09 used June 2026: a 2.59 GB copy, about seven times the 2020 cohort's
  January. Both workflows pin by copy, so the table's changes do not reach a run.
- `ais.py` has no run cache, so the switch changes no cache key; it changes what
  a run without flags reads and over which days. Results from before the switch
  (January 2020 of the 2020 cohort) are not comparable with the new default's:
  other vessels, years and lineage.
- **Jobs and duration on the default window** (457 days). The default modes are
  10 jobs: `1_bf:full-history` 1, `1_bf:incremental` 1, `2_bfd:incremental` 4,
  `3_bftruncate:incremental` 4; four of them cover the whole window (or all but
  three days). `4_daily` is one job per day, 457 per variant. The variants run
  side by side by default (owner decision, 2026-12-10; `--no-parallel` runs
  them one after the other, and `--parallel` still names the default), and
  each job's cap comes from the vCPU budget (next item): 25 workers per job by
  default.
  - **Measured** (2026-12-10, both builds 9 of 9 IDENTICAL; run history
    below): with 25 workers per job (`e0f88d27`, the derived default passed
    explicitly) the build took **1 h 25 min**, a backfill job 44.9 to 51.7
    minutes and a one-day job 7.7 to 10.5; with 6 (`71f1a1fb`) the build took
    2 h 43 min, a backfill job 129.2 to 134.3 minutes and a one-day job 7.7 to
    8.7. A backfill job sped up 2.6 to 2.9 times for 4.2 times the vCPUs: part
    of the per-day cost does not scale (the BigQuery export at the start, the
    load jobs at the end, the shuffle). One-day jobs take about 8 minutes at
    either size: worker start-up and shutdown.
  - **The estimate** (`ESTIMATE_*` in `ais.py`), fitted to those 20 Dataflow
    jobs: 8 minutes per job, plus per day 0.034 minutes that do not scale and
    0.355 minutes at 16 vCPU that scale with 16 / the job's vCPUs, counted at
    most at 100 vCPU (`ESTIMATE_MAX_VCPUS`, the largest size measured; a larger
    job is estimated as if at 100, so a large explicit cap cannot silence the
    timeout warning). It gives a backfill job about 132 minutes at 24 vCPU and
    50 at 100, and the two builds' jobs 2.6 h and 1.2 h; a build adds about 7
    to 11 minutes of set-up, pin, gaps between a variant's jobs and the nine
    comparisons (each build's time minus its longest variant's jobs). For the
    default run: about **1.2 hours** of jobs side by side (1 h 25 min measured
    for the build), about 4.1 one after the other (100 workers per job,
    estimated as if at 100 vCPU), and `4_daily` alone about 62 hours, since
    its 457 jobs are mostly worker start and stop. The PR #227 test with the
    base on staging-2020's January (six variants, 16 workers per job, 45 jobs)
    is estimated at about 4.2 hours, mostly `4_daily`'s 31 jobs; the thin 2020
    cohort makes the per-day part high, the per-job part does not depend on it.
  - **Where it holds.** One window and one cohort. The per-day cost tracks the
    messages a day: the June 2026 run (`fd41ed7b`, 16 vCPU), on days of about
    570,000 to 730,000 messages (average about 650,000), took about 0.65
    minutes per day, against 0.39 at 16 vCPU here (421,054 a day on average);
    June's average day is 1.55 times the window's (1.36 to 1.73 by its lowest
    and highest day; partition metadata, read 2026-12-10). So the estimate is low
    for denser input (production's normalized messages are about 14 times
    denser per day; not run) and high for thinner. Linear in days is assumed
    between the one-day and the 457-day jobs. The fit rests on two vCPU sizes
    (24 and 100 per job) and two job lengths (1 and 454 to 457 days): an
    estimate below 24 vCPU (e.g. a cap of 4, about 3.5 hours side by side and
    about 13 with `--no-parallel`) and DirectRunner's per-day cost assume the
    scaled part grows as 1 / vCPU, and neither is measured.
  - The plan log (and `--dry-run`) states the window, the jobs per variant,
    this estimate and the Dataflow workers at once, and warns when a variant
    has more than 100 jobs, the estimate reaches 12 hours (naming
    `--start`/`--end` and `--modes`, and, with `--no-parallel`, dropping it),
    or an explicit `--max-num-workers` takes the run over the vCPU budget.
  - History: at the fixed cap of 4 of before 2026-12-10, the estimate of that
    day (6 minutes per job plus 0.65 per day, from the June 2026 run) gave
    about 5.4 hours side by side and about 21 one after the other, close to
    Cloud Build's 24-hour timeout, which is why the variants now run side by
    side.
- **Dataflow workers at once: the vCPU budget** (owner decision, 2026-12-10).
  Each job's cap is the run's vCPU budget (`--vcpu-budget`, else
  `DIT_VCPU_BUDGET`, else 400) divided by the variants that hold a Dataflow
  job at once and by the vCPUs per worker
  (`dit.workflow.worker_cap_from_budget`; [`docs/framework.md`](../../docs/framework.md)
  § 8). The default run: 400 // (4 variants x 4 vCPU on e2-standard-4) = **25
  workers per job**, 100 workers and 400 vCPU at once; `--no-parallel`, one
  job at a time with 100; the PR #227 test with the base, six variants, 16
  per job (96 workers, 384 vCPU). A variant whose jobs all run on DirectRunner
  (`--direct-runner-max-days`) does not count. `--max-num-workers` still wins
  (a run that then exceeds the budget warns), and `DIT_MAX_NUM_WORKERS_CEILING`
  still lowers the cap. Until 2026-12-10 the cap was a fixed 4, sized for the
  2020 cohort (142 vessels, about 75,000 messages a day); the datalake has 500
  vessels and about 421,000 messages a day on the default window's average, and
  in `71f1a1fb` (6 workers per job) the autoscaler went to the cap at once,
  every worker at 98 to 100 % CPU for hours. Memory stayed at about 3 to 4 of
  16 GiB per worker at 6 and at 25 workers. While both runs and production ran
  (13:40 UTC), the project's us-central1 CPU quota peaked at 1,212 of 1,780. A
  cap is a ceiling: Dataflow's
  autoscaler decides how many workers a job starts, so the 2020 cohort's small
  jobs are not expected to use 25. The AIS DAG caps its segment task at 50;
  `--no-parallel`'s 100 is above that, kept by the owner's decision of
  2026-12-10. Production's daily DAGs use up to about
  1,650 of the project's 1,780 vCPU around 03:00 to 05:00 UTC: do not start a
  default run then. Disks are not the limit: four jobs of 25 workers with 50 GB
  disks are about 5 TB, against 25 TB in use of a 150 TB limit (us-central1
  persistent disk, 2026-12-10 13:45 UTC; at most 39.7 TB over the 7 days
  before; Cloud Monitoring); the budget counts CPUs only. A machine type whose
  name states no vCPU count (e.g. `e2-medium`) is refused unless
  `--max-num-workers` is given, or no job runs on Dataflow (`--runner docker`,
  or every job on DirectRunner), where no cap is derived and the plan warns.
  The plan log states the workers, their vCPUs and the budget; the run log has
  a `vCPU budget:` line.
- **A failure stops the run.** Every variant checks the run's stop request
  (`dit.runstate`) before each job. The first variant to fail sets it, so the
  others finish their current job and submit no further one (a failed
  `1_bf:full-history` reference would make every comparison moot anyway).
  Then every variant's outcome is reported, each failure and each stopped
  variant, the run exits non-zero and nothing is compared. `dit run`'s SIGTERM
  handler sets the same request before it cancels the run's Dataflow jobs, so
  a variant between two jobs submits no new one (best effort: one that
  checked just before may still submit); a Ctrl-C sets it too. A stop never
  ends a running job: `cancel_run` cancels Dataflow jobs only, so a job on
  DirectRunner (`--direct-runner-max-days`) runs to its end first. Each line a
  variant's container writes starts with the variant's label
  (`[2_bfd:incremental] ...`).

Output tables go to `world-fishing-827.tech_great_expectations` by default
(`--dest-dataset`). They expire after 30 days (7 when a table of the record is
above 1 TiB; `--output-expiration-days` overrides); the pinned copy expires after 7
days by default.

## Run history

All runs of `ais.py`, in Cloud Build, on the overlay images, as the test
service account. Results checked with `table-check`. Then the runs of
`segment_vessel_daily.py` and the attempts of `identity_match_key.py`.

| Date | Build | What ran | Result |
|---|---|---|---|
| 2026-11-24 | `2e57a93b` | Default run: January 2020, 4 variants, 10 Dataflow jobs, 9 comparisons | All IDENTICAL. Rows per variant: `segments` 5,612, `messages_segmented` 2,068,881, `fragments` 5,612 |
| 2026-11-24 | `4bb84ec0` | pipe-segment PR #227 test with v5.0.3 as base: 6 variants, 45 jobs, 15 comparisons against `1_bf:full-history@base` | All IDENTICAL; the same row counts in all 6 variants |
| 2026-11-24 | `967b1030` | `--direct-runner-max-days 1`: 3 one-day jobs on DirectRunner in the container | IDENTICAL to a Dataflow reference on all three tables |
| 2026-11-24/25 | `56af531e` | Production input, 2012-12-01 to 2012-12-10, v5.0.3 (`@base`) against v5.1.0: 4 variants, 10 jobs, production machine type, worker cap 4, about 1 h 50 min | `segments` and `fragments` (1,031,761 rows) IDENTICAL. `messages_segmented` reported 2 differences, both on one `msgid` that two vessels share, with the same two rows in both versions: a pairing bug in `table-check` with duplicated keys |
| 2026-11-25 | `de4e5831` | Compare-only rerun of `56af531e` (`--skip-pipelines`) with `table-check` v0.3.1, which fixed that bug | All 9 comparisons IDENTICAL |
| 2026-12-09 | `fd41ed7b` | `--cohort staging-datalake`, default modes, pipe-segment v5.1.0 (default overlay image), run `0e45670146e4`, DIT 7618c66; June 2026 (the window then, not today's default); 4 variants, 10 jobs, sequential, about 2 h 30 min. Outputs expire after 30 days. The run that decided the switch of the default (2026-12-10) | 9 of 9 IDENTICAL. Rows per variant: `segments` 14,511, `messages_segmented` 18,572,846, `fragments` 14,511. A 30-day job took about 25 minutes, a one-day job about 8 |
| 2026-12-10 | `71f1a1fb` | The default window (2025-05-01 to 2026-07-31), default modes, the four variants side by side, pipe-segment v5.1.0 (4ddde03), run `62cb140831f1`, experiment `dl15-seg`, DIT 37a3e33, `--parallel --max-num-workers 6`, e2-standard-4; build 11:24 to 14:07 UTC, 2 h 43 min. Outputs expire 2027-01-09 | 9 of 9 IDENTICAL. Rows per variant: `messages_segmented` 182,907,423, `segments` 315,115, `fragments` 315,115. Backfill jobs 129.2 (`1_bf:full-history`), 134.3 (`1_bf`), 131.6 (`2_bfd`, 454 days), 131.0 (`3_bftruncate`) minutes; one-day jobs 7.7 to 8.7. Workers CPU-bound at 98 to 100 % throughout, memory about 3 to 4 of 16 GiB |
| 2026-12-10 | `e0f88d27` | The same with `--max-num-workers 25` (the derived default of the vCPU budget, passed explicitly before it was merged; side by side by default), run `03a4eba80898`, experiment `dl15-seg25`, DIT 2e08b12; build 13:11 to 14:36 UTC, 1 h 25 min. Outputs expire 2027-01-09 | 9 of 9 IDENTICAL, the same row counts. Backfill jobs 44.9, 50.9, 51.7, 50.4 minutes (2.6 to 2.9 times faster for 4.2 times the vCPUs); one-day jobs 7.7 to 10.5. Memory about 3 to 4 of 16 GiB per worker. The project's us-central1 CPU quota peaked at 1,212 of 1,780 while both runs and production ran (13:40 UTC) |

`segment_vessel_daily.py` (pipe-segment PR #257 head 9a1ca86 against production's
v6.1.1, `ditbox:py313`, `BEAM_VERSION=2.78.0`, `--parallel`; 2024-12-25 to
2025-01-14 and DIT 7618c66 unless the row says otherwise; outputs expire after
30 days):

| Date | Build | What ran | Result |
|---|---|---|---|
| 2026-12-09 | `b801cf2f` | Staging input (`gfw-int-ais-staging-datalake.segments_v1.segment_identity_daily`, pinned by copy), run `3be16a23757f`; the head's image auto-built in Cloud Build (kaniko build `f031c51d`), production's v6.1.1 image pulled; about 15 minutes | 6 of 6 IDENTICAL against `1_bf@base`, 15,291 rows each, tolerance 0, identity struct fields compared |
| 2026-12-10 | `0e5b7914` | `--production-input` (`gfw-int-ais-datalake.segments_v1.segment_identity_daily`, pinned by copy), run `52517343fed2`; about 12 minutes | 6 of 6 IDENTICAL, 8,816,151 rows each, tolerance 0 |
| 2026-12-10 | `35efe14f` | A check outside the workflow: two build steps run `pipe-segment segment-vessel-daily --dry-run` with each image, staging input, an output table that does not exist | v6.1.1 succeeds; the PR head fails at the delete with `NotFound`: its `--dry-run` needs an existing output table (a finding about PR #257) |
| 2026-12-10 | `4aed1654` (dry run `03b7a6a9` before it) | `6_parallel` on the staging datalake's 15 months, 2025-05-01 to 2026-07-31: run `727a0df3fb4e`, experiment `pr257-dl15`, DIT 763df70 (branch `feat/svd-parallel-slices`), head image `gcr.io/world-fishing-827/dit/pipe-segment:dit-9a1ca86`; staging input pinned by copy over 2025-04-02 to 2026-07-31 (0.23 GB, BigQuery dry run); `--modes 1_bf@base,1_bf,2_bfd,3_bftruncate,8_chunks,6_parallel@base,6_parallel`; build 19:18 to 19:48 UTC, 30 minutes. Outputs expire 2027-01-09 | 6 of 6 IDENTICAL against `1_bf@base`, 315,115 rows each; both `6_parallel` variants judged against the `unknown` declaration: exit 0, no difference. No BigQuery limit error (below) |

`identity_match_key.py`:

| Date | Build | What ran | Result |
|---|---|---|---|
| 2026-06-03 | none | laptop smoke of the `segment` step, on v5.0.3 | ran |
| 2026-12-09 | `c18ffe8f` | `--dry-run --cohort staging-datalake`, bindings `a=v5.1.0` and `b=v5.1.0` (`--allow-same-gpsdio-pin`), DIT 7618c66 | FAILED, not on access: it could not fetch pipe-segment's origin inside the build, treated v5.1.0 (4ddde03) as unreviewed and refused DIT's default overlay image |
| 2026-12-09 | `e76e42c0` | the same with that overlay image passed for both bindings (`--binding-image`) | FAILED the same way: the image passed is the default image itself, so a binding that seems unreviewed is still refused |

**Durations measured:** a one-day staging job takes about 6 minutes on
Dataflow (about 2 min starting workers, 1 min of work, 2 min 10 s stopping;
build `4bb84ec0`) and about 1.5 minutes on DirectRunner (build `967b1030`).
The production-input run took about 1 h 50 min.

**Costs:** none measured. The figures in `RUN_INSTRUCTIONS.md` are estimates.

**What the runs show.** On the 2020 staging cohort, on June 2026 of the staging
datalake and on ten days of production
input, v5.1.0's incremental segmenter writes the same three tables as its full
history, and v5.1.0 writes the same as v5.0.3 in full history. The array
columns of `segments` and `fragments` are compared as multisets by
`table-check`, so element order does not count as a difference.

## Known limits and open items

- **`identity_match_key.py` has not run on the overlay images.** Its argv,
  preflight and refusals are covered by tests with every cloud call mocked.
- **`identity_match_key.py` cannot run in Cloud Build today** (builds
  `c18ffe8f` and `e76e42c0`, 2026-12-09, `--dry-run`). Inside the build it
  cannot fetch pipe-segment's origin (the warning "could not fetch origin/main;
  treating <commit> as unreviewed"), so it treats every binding, even the
  reviewed tag v5.1.0, as unreviewed, and refuses DIT's default overlay image,
  also when that image is passed with `--binding-image`. Access was not the
  problem. Not fixed yet; until it is, the workflow runs from a laptop only,
  and it keeps the 2020 cohort as its default. (Read from `dit.snapshot`, not
  tested: `ais.py` passes because the laptop resolves its one commit's review
  status before the build and hands it over as `DIT_UNREVIEWED`; a binding's
  ref is judged inside the build.)
- **No comparison with production's own tables.** A DIT run starts from empty
  tables, applies no satellite offsets, and (in `identity_match_key.py`) sees
  only the run's days in `segment_vessel_daily`'s 30-day window. A
  production-baseline mode for pipe-segment does not exist.
- **No workflow for the VMS segment stage** (v5.0.3, full history).
- **No per-side adjustments in `ais.py`.** A base whose command line differs
  from the head's in more than the three incremental flags cannot run as
  `@base`; use `identity_match_key.py`.
- **No run cache.** Output tables expire (30 days, 7 above 1 TiB; since 2026-12-03);
  drop them by hand sooner if needed.
- **No parallel-slices mode** for either workflow; `segment` is declared
  sequential.
- **`--direct-runner-max-days`:** memory on the build machine with many
  DirectRunner jobs at once (the variants side by side, the default since
  2026-12-10) is not tested.
- **The duration estimate rests on one window and one cohort** (`71f1a1fb`
  and `e0f88d27`, 6 and 25 workers per job). Its per-day cost depends on the
  messages a day, so it is low for denser input; production's normalized
  messages have not been run on this window. More than 100 vCPU per job is
  not measured (`--no-parallel`'s 100 workers are estimated as if at 25). The
  stop on failure and on SIGTERM, and the labelled output, are tested with
  every cloud call mocked, not in a run.

## Files here

| File | What it is |
|---|---|
| [`ais.py`](ais.py) | Mode equivalence of `segment` |
| [`identity_match_key.py`](identity_match_key.py) | Cross-version A/B over the six steps; also holds the shared constants (default image, source, compare keys) |
| [`adjustments.py`](adjustments.py) | Declared per-side adjustments of pipe-segment's interface, and the version reads |
| [`segment_vessel_daily.py`](segment_vessel_daily.py) | Mode equivalence, base against head, of the v6 `segment-vessel-daily` step (pipe-segment PR #257 against v6.1.1) |
| [`composer_drift.py`](composer_drift.py) | Drift specs of both older workflows against the AIS v3 DAG, plus the frozen v5.0.3 spec, and of `segment_vessel_daily.py` against the AIS v5 DAG |
| [`orchestration.py`](orchestration.py) | Orchestration declarations of the six steps (`segment_vessel_daily` verified since 2026-12-11) |
| [`RUN_INSTRUCTIONS.md`](RUN_INSTRUCTIONS.md) | Setup, commands, how to read results, cleanup, troubleshooting |
