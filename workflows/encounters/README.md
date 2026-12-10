# `workflows/encounters/`: encounters (pipe-encounters)

DIT's tests of the encounters pipeline in `encounters_pipeline` (pipe-encounters). This page covers what is specific to encounters. Framework concepts (drift check, orchestration declarations, run modes, source targets) are explained in the top-level [`README.md`](../../README.md) and [`docs/architecture.md`](../../docs/architecture.md). The onboarding record of July 2026, with the smoke-by-smoke findings, is [`docs/encounters-onboarding-2026-07.md`](../../docs/encounters-onboarding-2026-07.md).

> **DIT is one CLI generation behind production.** DIT drives pipe-encounters **v4.4.0** (`create_raw_encounters` / `merge_encounters`). Production's v5 DAGs, AIS and VMS, run **v5.0.0** (`partial-encounters` / `encounters`), a rewrite with new commands, flags and date semantics. A DIT result says something about v4.4.0, not about what production runs today. See [Behind production](#behind-production).

> **`ais.py` defaults to the AIS staging datalake since 2026-12-10** (`--cohort staging-datalake`, over its window, 2025-05-01 to 2026-07-31), like the pipe-gaps, port-visits and `pipe_segment/ais.py` workflows. The owner decided the switch after its run on the datalake passed the same day (Cloud Build `c6deaf47`, [Run history](#run-history)). `--cohort staging-2020` gives exactly the run a run without flags was before: the 2020 staging cohort (`pipe_ais_test_202408290000`) over 2020-01-01 to 2020-12-31, the same argv for every job. Results from before the switch are not comparable with the new default's: other vessels, years and lineage (§ "Sources and guards").

## The pipeline

Two steps, the generation half of the encounter events. The product step (`product_events_encounter`) belongs to pipe-events and is out of scope.

| step (v4.4.0) | reads | writes | how it writes |
|---|---|---|---|
| `create_raw_encounters` | messages over `[start, end]` | raw encounters | deletes `DATE(start_time) BETWEEN start AND end`, then appends |
| `merge_encounters` | raw encounters from the history start, `segment_info`, spatial measures, bad segments | encounters | replaces the whole table (`WRITE_TRUNCATE`) |

Both date bounds are **inclusive** in v4.4.0: both queries filter with `BETWEEN` (read in the v4.4.0 source).

## Versions

| | version | commands | source |
|---|---|---|---|
| Production, AIS v5 DAG (`core.ais.v5`) | **v5.0.0** | `partial-encounters`, `encounters` | drift check at composer `origin/main` 85700ebc3, run locally on 2026-11-25 (reads the checkout with `git show` only) |
| Production, VMS v5 daily DAG | **v5.0.0** | same | same |
| AIS v3 DAG configuration | v4.4.0 | `create_raw_encounters`, `merge_encounters` | `Versions.DETECT_ENCOUNTERS` in composer's `dags/core/ais/v3.py`, same commit |
| **DIT** | **v4.4.0** CLI | `create_raw_encounters`, `merge_encounters` | `ais.DEFAULT_PIPELINE_VERSION`; image `ais.DEFAULT_OVERLAY_IMAGE` |

Since 2026-12-10 DIT's default `--image-tag` and `--worker-image` are **DIT's overlay of v4.4.0** (below), as in port visits, named by its digest (`gcr.io/world-fishing-827/dit/encounters@sha256:5edc1f29…`), so every run, pull and Dataflow worker gets exactly the recorded image even if the tag is moved. The tag given as a flag runs as that digest too. Until then they were the stock published v4.4.0 image, on the belief that it rejects `--temp_dataset`, which DIT always passes. It does not: v4.4.0 parses its options with `parse_known_args`, and Beam drops the unknown flag with a warning (checked offline in both images, 2026-12-10). On the stock image a Dataflow job fails later, at its first read, creating a staging dataset.

The default image holds v4.4.0 and nothing else, so a run that would execute it is refused before any cloud call (`check_images`) when the checkout is unreviewed (dirty, a DIT snapshot, or not merged into `origin/main`), or when it is reviewed code at another commit than v4.4.0's (`df93ee4`). `origin/main` holds v5.1.0, which this workflow does not drive. Nothing is auto-built: a plain build has no overlay. Explicit images (another value than the default) are always used.

The drift spec (`composer_drift.py`) compares both workflows with the v5 DAGs and is marked `in_sync=False`, so the drift is reported and does not fail the check. On 2026-11-25 it reports, for both steps of both workflows: version `v4.4.0 -> v5.0.0`, a different command, and flag differences that are indicative only.

### The overlay image

```
gcr.io/world-fishing-827/dit/encounters:v4.4.0-temp-dataset-d2536aaf
sha256:5edc1f29b0197cacfd71eeb9ef87bf39a70d3b38b64f4ced4796be4c919ce964
```

Built on 2026-07-30 `FROM` the published v4.4.0, with five patched files copied over the installed package so that both steps pass a named staging dataset to Beam. Same Beam (2.71.0) and entrypoint, so one image serves as submitter and worker. Without it, a Dataflow job whose workers run as `automated-testing@` fails creating `beam_temp_dataset_*`.

**The recipe is in [`docker/overlays/encounters-temp-dataset/`](../../docker/overlays/encounters-temp-dataset/README.md) since 2026-12-10.** The image was built from a scratch directory, and its patch was lost. It was read back from the image: the patch applied to v4.4.0's five files gives the image's files byte for byte, and the image's layers are the published image's plus the five copies and the self-check (`docker history`). `build.sh` rebuilds it under the hash of the committed patch, a new tag; it has not been run, and the default stays the image above.

## Workflows

| file | source target | default window | use it when |
|---|---|---|---|
| `ais.py` | AIS staging datalake (500 vessels, pipe5 lineage) since 2026-12-10; the 2020 staging cohort (142 vessels) with `--cohort staging-2020` | 2025-05-01 to 2026-07-31; 2020-01-01 to 2020-12-31 on the 2020 cohort | a check of re-run behaviour and determinism on AIS data dense enough to fill both tables |
| `vms.py` | VMS production tables | 2026-06-01 to 2026-06-07 | behaviour the 2020 AIS cohort cannot reach (dense tracks, hourly reporting; not measured on the datalake) |
| `composer_drift.py` | drift specs of both | | to see how far DIT is from production |
| `orchestration.py` | per-step parallel-loading declarations | | read only; no encounters workflow has a parallel mode |

`vms.py` reuses `ais.run(args)` and owns only its defaults and help. A test checks that its parser gives `run` every attribute it reads.

There is no cross-version wrapper and no run cache for encounters. To A/B two images, run the workflow twice with distinct `--binding-name` values (they go into the Dataflow job name and the `dit_binding` label; without them two runs with the same `--experiment-id` collide on the job name) and compare the tables yourself.

## Modes and comparisons

| mode | jobs per step |
|---|---|
| `1_bf` | one over `[start, end]` |
| `2_bfd` | one over `[start, end - tail_days]`, then one per tail day |
| `3_bftruncate` | one over `[start, end]`, then the same daily tail again |

In every slice, `create_raw_encounters` runs over the slice and `merge_encounters` rebuilds from `--start` to the slice's end, as production does. `--modes` selects a subset; `--parallel` runs the modes at once.

Both output tables are compared pairwise on `encounter_id`, and they catch different things:

| table | built | catches |
|---|---|---|
| `raw_encounters_<suffix>_<mode>` | slice by slice | **incrementality bugs**: a re-run that duplicates, drops or fails to replace rows. This is the discriminating comparison for re-run logic. |
| `encounters_<suffix>_<mode>` | rebuilt every call | **non-determinism**: the same inputs giving different output. Blind to incrementality by construction. |

A green merged result means "the recompute is reproducible", not "the modes agree".

`encounter_id` is `md5("encounter|<seg_1>|<seg_2>|<start_time>")`: unique, but a content hash. A changed encounter gets a new id, so table-check reports it as one row only in A and one only in B, not as a field difference. Do not read those rows as missing data.

## Sources and guards

| input | `ais.py` default (the staging datalake) | `ais.py --cohort staging-2020` | `vms.py` default | flag |
|---|---|---|---|---|
| messages | `measures_v1.messages_positions` | cohort `_internal.messages_positions` | VMS `messages_positions` | `--source-messages-fqn` |
| `segment_info` | `segments_v1.segment_info` | cohort `_published.segment_info` | VMS `segment_info` (a third project) | `--source-segment-info-fqn` |
| bad segments | `summarized_positions_v1.segs_activity` | cohort `_published.segs_activity` | VMS `segs_activity` | `--source-segs-activity-fqn` |
| spatial measures | a static production reference table, in no cohort | the same | the VMS version production uses | `--spatial-measures-fqn` |

`--ssvid-filter` (a subquery, a comma-separated list or `@path`) is passed to **both** steps. It is the cheapest way to shrink a run, and the preferred one on VMS.

**The staging datalake (`ais.py`'s default since 2026-12-10; `--cohort staging-datalake`, opt-in since 2026-12-09).** The three source flags left unset read `gfw-int-ais-staging-datalake.measures_v1.messages_positions`, `segments_v1.segment_info` and `summarized_positions_v1.segs_activity`, the tables the staging DAG gives encounters v5.0.0. The window defaults to the cohort's: 2025-05-01 to 2026-07-31 since 2026-12-10 (owner decision; June 2026 before). The owner switched the default after the run on it passed (`c6deaf47`, 2026-12-10, [Run history](#run-history)).
- Schema fit at v4.4.0: the raw step reads `lat`, `lon`, `speed`, `course`, `timestamp`, `seg_id` (and `ssvid` with a filter); the merge reads `seg_id`, `vessel_id` and `overlapping_and_short`. All present; the queries dry-run (2026-12-09). The raw step over the window is 11.30 GB (dry run, 2026-12-10); over June 2026 it was 1.24 GB.
- The spatial measures are not part of the cohort and keep their default. The staging DAG uses `global-fishing-watch.pipe_static.spatial_measures_clustered_v20260403`, which has the three columns v4.4.0 reads and is clustered: a merge dry run with it reads 0.08 GB against 26.6 GB with today's default (an underestimate, from a one-row stand-in). Its gridcode format against v4.4.0's was not checked, so it is not switched.
- No run cache, so the switch changes no cache key; it changes what a run without flags reads and over which days. The sources' last-modified times are checked before the comparison, with a warning when one changed during the run.
- A v4.4.0 result on these tables says nothing about v5.0.0, which production runs.
- Results on the 2020 cohort (every run before 2026-12-10, [Run history](#run-history)) are not comparable with the new default's: other vessels, years and lineage. `--cohort staging-2020` reproduces those runs: the same tables, dates and argv for every job (`tests/test_cohorts.py`).

Detection parameters default to production's: `--max-encounter-dist-km 0.5`, `--min-encounter-time-minutes 120`, `--min-hours-between-encounters 4`.

Checked before any cloud call: `--start` after `--end`, a negative `--tail-days`, and a tail longer than the window. An unknown mode in `--modes` is refused at parsing.

What the workflow does that production's DAG does not need:

- **Pre-creates both output tables** of every selected mode, MONTH-partitioned and clustered on `start_time`. Both v4.4.0 steps read their table's metadata before Beam creates it, which fails on a new table. The schemas are read out of the image, so they cannot drift from it.
- **Always passes `--labels`**, on every runner: v4.4.0 fails without them.
- **Sets `GOOGLE_CLOUD_PROJECT`** in the container: Beam's BigQuery write inside the container does not see `--project`.

Workers: `--max-num-workers` 50 (production's cap on the AIS DAGs), e2-highmem-4 and 50 GB on both steps (production's), private IPs. A Dataflow run on either staging cohort logs a hint to choose smaller machines. The datalake run of 2026-12-10 passed `--max-num-workers 10` (below).

### VMS specifics

- **The sources are production tables.** `messages_positions` is about 503 GB, but it is partitioned by month: the 7-day default reads less than the AIS default does. Widen the window on purpose, and prefer `--ssvid-filter`.
- **Three projects in two organisations.** Plain reads across organisations work; copies or snapshots into DIT's dataset would not, so `vms.py` pins nothing.
- **Not verified:** that `automated-testing@` can read the VMS projects. It has no direct binding there; access may come through a group. If a Dataflow run fails reading a source, the fix is an IAM grant. Laptop runs use the operator's credentials.

## Commands

The checkout must be at v4.4.0 (`git -C "$PROJECTS/encounters_pipeline" checkout v4.4.0`), or the image guard refuses the run on the default image (above). Untracked files do not count.

```bash
DIT=<path to this repository>
cd "$PROJECTS/encounters_pipeline"

# Densest window of the 2020 cohort; raw comparison is real, merged is 0 vs 0 here
dit run "$DIT/workflows/encounters/ais.py" --runner dataflow --cohort staging-2020 \
    --modes 1_bf,2_bfd --start 2020-01-19 --end 2020-01-22 --tail-days 1 \
    --experiment-id enc-smoke

# VMS week, a few co-located vessel pairs
dit run "$DIT/workflows/encounters/vms.py" --runner dataflow \
    --ssvid-filter '<ssvids>' --experiment-id enc-vms

# Local DirectRunner, same image; the staging dataset is then created with your credentials
dit run "$DIT/workflows/encounters/ais.py" --runner docker --cohort staging-2020 \
    --modes 1_bf --start 2020-01-19 --end 2020-01-22

# The plan, the checks and a BigQuery estimate for the default run (the staging
# datalake over 2025-05-01 to 2026-07-31); creates and submits nothing
dit run "$DIT/workflows/encounters/ais.py" --dry-run
```

A run without `--cohort`, `--start` and `--end` is the staging datalake over its 15-month window: 18 Dataflow jobs and at most 273.9 GB read (§ Cloud Build, which is where to run it). For a quick laptop check, name the 2020 cohort and a few days, as above, or narrow the window on the datalake.

The default image serves as both images. The submitter (`--image-tag`) must accept `--temp_dataset` too, so the overlay is needed there, not only on the workers. To run other code, pass an image of it as both flags (see the overlay's README).

`--dry-run` reads the commit without a snapshot, applies the image guard, logs every job (its window and Dataflow job name) and the comparisons, and checks with your identity: the images resolve (the default's tag to its recorded digest; a moved tag is only a warning, since the run uses the digest), the output schemas come out of the submitter image (a docker pull), the output and staging datasets exist, and BigQuery dry runs of the reads v4.4.0's queries make succeed. Their bytes give an estimate per mode and in total; the merge figure is an upper bound. It exits 1 when a check fails. Not checked: Dataflow and writes.

`--build-from-source` uses the compose service `dev` since 2026-12-10 (v4.4.0's `docker-compose.yaml`; `pipe_encounters` existed only up to v4.3.2), with the entrypoint `pipe-encounters`. That build has no overlay, so Beam creates its own staging dataset: it works with `--runner docker` and your credentials, not on Dataflow as `automated-testing@`. On Dataflow the image guard checks only the worker image, and the run and the dry run warn about the submitter; they do not refuse, since a service account that may create datasets would work. Read in the compose file, not run.

### Cloud Build

`make dit-cloud PIPELINE=encounters_pipeline` works since 2026-12-10. What it takes:

- **`REF=v4.4.0`.** The build installs that ref and records its commit. v4.4.0 requires Python >= 3.12 and pins Beam 2.71.0: the default ditbox, and the Makefile's `ENCOUNTERS_PIPELINE_BEAM_VERSION`, which `make` applies by itself. Without `REF` the build installs the uploaded working tree; `main` is v5.1.0 (Python >= 3.13, Beam ~=2.78), and the install fails. The workflow never imports the pipeline (the steps run in the overlay image, which the build's docker pulls); the install is what every build does.
- **A fresh clone as the source.** `make dit-cloud` uploads the whole checkout, untracked files included. A working checkout may hold large or private untracked files; a clone holds only the repository.
- **`--max-num-workers` in `ARGS`.** A local `DIT_MAX_NUM_WORKERS_CEILING` does not reach the build. With `--parallel` the three modes run at once, so the cap applies three times.

The default run, first as a dry run, then the paid run. Since 2026-12-10 it needs no `--cohort`, `--start` or `--end`: the staging datalake over 2025-05-01 to 2026-07-31 is the default. It ran this way as `c6deaf47` (with those three flags given explicitly, which was the same run).

```bash
SRC="$(mktemp -d)"
git clone --quiet --branch v4.4.0 git@github.com:GlobalFishingWatch/encounters_pipeline.git "$SRC/encounters_pipeline"
cd <path to this repository>

# 1. Dry run: the build's access (as automated-testing@), the guard, the plan and the estimate.
#    Free apart from a few build minutes; WAIT=1 streams the log; exit 1 if a check fails.
make dit-cloud PROJECTS="$SRC" PIPELINE=encounters_pipeline REF=v4.4.0 WAIT=1 \
    WORKFLOW=workflows/encounters/ais.py \
    ARGS="--experiment-id enc_datalake --max-num-workers 10 --parallel --dry-run"

# 2. The run: the same without --dry-run. Returns a build id; check gcloud builds list --ongoing.
make dit-cloud PROJECTS="$SRC" PIPELINE=encounters_pipeline REF=v4.4.0 \
    WORKFLOW=workflows/encounters/ais.py \
    ARGS="--experiment-id enc_datalake --max-num-workers 10 --parallel"
```

`--max-num-workers 10 --parallel` stays the recommended choice: it is what passed (`c6deaf47`, about 66 minutes), and it holds the run to 30 workers at once (three modes side by side, each job capped at 10). Without `--max-num-workers`, the run's vCPU budget (400 by default, since 2026-12-10; [`docs/framework.md`](../../docs/framework.md) § 8) lowers each job's cap from production's 50 to 33 when the three modes run side by side, so up to 99 workers (396 vCPU on e2-highmem-4) at once in `world-fishing-827`, whose regional quota production shares; before the budget it was up to 150 workers (600 vCPU). Without `--parallel` the modes run one after the other and the run takes longer. For June 2026, add `--start 2026-06-01 --end 2026-06-30`; for the 2020 cohort, `--cohort staging-2020`.

**Cost estimate.** 18 Dataflow jobs either way (9 per step: `1_bf` 1, `2_bfd` 4, `3_bftruncate` 4).

| | 2025-05-01 to 2026-07-31 (the default) | June 2026 |
|---|---|---|
| BigQuery, create jobs (messages over each slice) | 34.2 GB (11.30 + 11.41 + 11.52 per mode) | 4.0 GB |
| BigQuery, merge jobs (9 x 26.63 GB, an upper bound) | 239.7 GB | 239.7 GB |
| BigQuery, total | **273.9 GB** at most (0.249 TiB, $1.56 at the on-demand list price of $6.25 per TiB) | **243.7 GB** at most (0.222 TiB, $1.39) |
| Dataflow (rough estimate) | $2 to $10 | $2 to $5 |
| Cloud Build build VM (rough estimate) | about $1 to $2 | about $1 to $2 |

- BigQuery: from the workflow's `--dry-run`, run as the operator on 2026-12-10 with the build's commit (`DIT_PIPELINE_COMMIT=df93ee4`); every check passed. Not counted: the merges' reads of the run's own raw table, the pre-write deletes and the comparisons, all on small outputs. Whether `world-fishing-827` pays on demand was not checked.
- The merges dominate: each reads the whole spatial measures table, `segment_info` and `segs_activity`, whatever the window. The merge figure is an upper bound for those sources: the dry run uses a one-row stand-in for the raw table and counts the joined tables' columns whole; pruning at run time can only lower it. With the staging DAG's `global-fishing-watch.pipe_static.spatial_measures_clustered_v20260403` (`--spatial-measures-fqn`) the 15-month total would be 35.0 GB (dry run, same day). Its gridcode format against v4.4.0's was not checked, so the default is unchanged; the owner's call.
- Dataflow, not measured: e2-highmem-4 workers at about $0.34 per worker-hour (batch list prices for 4 vCPU and 32 GB, from memory), about 4 minutes of worker start and stop per job, 1 to 3 workers per job for 500 vessels. 5 to 30 worker-hours.
- Duration, measured once: with `--parallel` the longest mode runs 8 jobs in a row; the default run took about 66 minutes (`c6deaf47`, 18 jobs, `--max-num-workers 10`). The build's limit is 24 hours. The run's exact Dataflow cost was not read.

After the dry run: if it fails on a BigQuery read of a datalake table, `automated-testing@` lacks read access there (an IAM grant, not a workflow change). The Cloud Build dry run `145cad83` of 2026-12-10 read all three.

### Reading the result

- Each pair logs `compare [raw_encounters / detects incrementality bugs] ...` and `compare [encounters (merged) / detects non-determinism] ...` with `rc`. Non-zero is a difference; the workflow exits non-zero.
- A single mode logs "no pair to compare" and exits 0. That is not a pass.
- Check the row counts before reading IDENTICAL as a pass. The 2020 cohort has 2 to 3 co-located vessel pairs a day and many empty days; two empty tables compare identical. The datalake's default window filled both tables (raw 11,252 rows, merged 576, `c6deaf47`).

### Cross-tenant self-encounters (VMS)

The same vessel reported by two VMS tenants gets two `vessel_id`s and `ssvid`s, and can "encounter itself" (for example the same shipname under two flags). On a full-year 2025 VMS run, about 3.9% of encounters had the same shipname on both sides, and about 96% of those were across tenants. This is in the pipeline, not caused by DIT. When counting encounters, report with and without `v1_shipname = v2_shipname AND v1_tenant <> v2_tenant`.

## Run history

Recorded in this repository. All on v4.4.0. The first Cloud Build run is the last row.

| what | where | result |
|---|---|---|
| seven AIS smokes, published image | laptop, DirectRunner | six workflow defects found and fixed; attempt 7 (`1_bf,2_bfd`, 2020-01-19..22): raw 4 vs 4 rows identical, merged 0 vs 0 |
| AIS `1_bf`, published image | Dataflow job `2026-07-30_06_57_39-11212595608470669383` | failed: workers denied creating the staging dataset |
| AIS `1_bf`, overlay image | Dataflow, last job `2026-07-30_08_12_48-14117319945993493700` | done: raw 4 rows, merged 0 (one segment is a bad segment, correctly dropped). One mode, no comparison |
| VMS A/B of the interpolation-boundary fix, 4 vessel pairs, 2026-06-01..07 | laptop, DirectRunner | DIFFERENT, as the fix intends: raw 60 vs 60 rows, 4 changed; merged 6 vs 6, 1 changed. The same fix on AIS staging was IDENTICAL: the cohort cannot reach that case |
| VMS, all vessels, 2025, `1_bf`, A/B | Dataflow, about 76 min | source of the self-encounter figures above |
| 2026-12-10: AIS on the staging datalake, `--cohort staging-datalake --start 2025-05-01 --end 2026-07-31 --max-num-workers 10 --parallel`, three modes, overlay image by digest (`sha256:5edc1f29…`), DIT at 6fe5922 | Cloud Build `145cad83` (`--dry-run`: every check passed; at most 273.9 GB estimated) then `c6deaf47`, run `dc9b83289af2`, 18 Dataflow jobs, about 66 min | IDENTICAL: raw encounters 11,252 rows in all three modes (3 of 3 pairs), merged 576 rows (3 of 3 pairs). The first encounters run in Cloud Build, and the first Dataflow job on a digest-referenced image. The run that decided the switch of the default (owner, 2026-12-10); since then a run without `--cohort`, `--start` and `--end` reads the same tables over the same window |

The merged comparison was never exercised on the 2020 cohort with rows in both tables; the staging-datalake run of 2026-12-10 is the first with rows (576 merged encounters per mode). Every run before it is on the 2020 cohort or VMS, and not comparable with the new default's.

## Behind production

DIT drives v4.4.0; production runs v5.0.0. What differs, from the drift check and from reading v5.0.0 (not run):

- **Commands and flags.** `partial-encounters` and `encounters`; hyphenated flags (`--bq-in-*`, `--bq-out-*`, `--start-date`, `--end-date`); `--labels k=v k=v`.
- **Dates.** `--end-date` is exclusive in v5 ("Date ranges start at `--start-date` and end before `--end-date`"), as in pipe-anchorages v5.
- **Inputs.** VMS production passes `--max-gap-seconds-inclusive` to step 1 and no bad-segments filter to step 2; DIT's VMS workflow passes one. `--bad-segs` is optional in v5.
- **Image.** Python 3.12, Beam 2.76.0, a multi-stage Dockerfile with a Beam boot entrypoint; the compose services changed again.
- **Still no staging-dataset option.** v5.0.0 reads BigQuery through gfw-common's `ReadFromBigQuery.from_query` in both pipelines, with no temp dataset.

What catching up would take:

1. Port the two argv builders to the v5 CLI, with the exclusive end (`end + 1 day`, as `port_visits/ais.py` does) and the merge step's history start.
2. A source-built temp-dataset overlay for v5, like `docker/overlays/pipe-anchorages-temp-dataset/`, patching the two reads, with a self-check. The patch would live in this repository this time.
3. Replace the schema bootstrap: v5 ships its schemas as JSON, and `pipe_encounters.schemas.output`, which the bootstrap imports, no longer exists. v5 has a table configuration per pipeline that may create the tables itself (not checked).
4. Decide the VMS differences (`--max-gap-seconds-inclusive`, the bad-segments filter): mirror production or accept with a reason.
5. Make the default image the overlay of v5 (with `DEFAULT_PIPELINE_VERSION`, `DEFAULT_PIPELINE_COMMIT` and the Beam pin, which the image guard and `make dit-cloud` read; v5.1.0 needs `DITBOX=py313`), rename the steps in `orchestration.py`, and set the drift specs to `in_sync=True` once they pass.
6. Rerun the smokes, AIS and VMS, on Dataflow.

Until then, use these workflows only for questions about v4.4.0 behaviour, or as a template.

## Known limits and open items

- One generation behind production (above).
- The overlay's `build.sh` (2026-12-10) has not been run; its patch was checked against the image in use, file by file.
- One Cloud Build run so far (`c6deaf47`, 2026-12-10), the first on the default as a digest reference; its exact Dataflow cost was not read.
- No run cache, no cross-version wrapper, no parallel-slices mode. `orchestration.py` declares raw encounters as allowed to load slices in parallel, on the owner's claim (2026-11-24), not verified.
- Cleanup is partial: every job carries the `dit_run_id` label, so `make dit-cancel RUN_ID=<id>` cancels a run's Dataflow jobs, but without a run cache no `dit_runs` row records the output tables, so they are left for dropping by hand.
- The 2020 cohort is too sparse for the merged comparison. The staging datalake, the default since 2026-12-10, is not: 576 merged encounters per mode on its window.
- VMS read access for `automated-testing@` is not verified.
- Upstream items found during onboarding (labels without a `None` guard, a pre-write delete that is not awaited) were found in v4.4.0 and not checked against v5.0.0.
