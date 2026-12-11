# Orchestration modes

A pipeline step can be scheduled in many ways over the same days: one big backfill, a backfill and then daily runs, every day on its own, several slices at once, reruns of the last days. Production does all of these at some point: a backfill after a fix, the daily runs, a rerun after an outage. The output should not depend on which one ran.

DIT tests that claim. A **mode equivalence** run runs the same pipeline code on the same inputs over the same window several times, each time orchestrated in a different way (a **mode**), and compares the output tables. If two modes differ, the step is not safe to run that way in production, or the difference is a known exception that must be written down. Each mode targets one class of bug.

This page shows every mode on one small example, says what each one tests, and maps kinds of pipeline steps to the modes that matter for them. How a run compares tables and sets its exit code is in [`framework.md`](framework.md) § 4.

**What is checked.** `tests/test_orchestration_mode_figures.py` checks this page's statements about DIT against DIT's code: the days of every figure and worked example, and the defaults, comparisons and declarations its tables quote. What it says a pipeline's job reads, writes or deletes comes from DIT's records of each pipeline's code (module docstrings, per-pipeline pages); no run verified it.

Contents:

1. [How to read the figures](#how-to-read-the-figures)
2. [The modes at a glance](#the-modes-at-a-glance)
3. [The model step](#the-model-step)
4. [Backfill and daily runs](#backfill-and-daily-runs): `1_bf`, `2_bfd`, `3_bftruncate`, `7_bfdrerun`
5. [The window cut differently](#the-window-cut-differently): `4_daily`, `8_chunks`, `6_parallel`
6. [How pipe-gaps runs the daily modes](#how-pipe-gaps-runs-the-daily-modes), with `4_mutate_recover`
7. [Outage and recovery](#outage-and-recovery)
8. [What one job reads and writes](#what-one-job-reads-and-writes)
9. [Which modes matter for which step](#which-modes-matter-for-which-step)
10. [How the workflows differ](#how-the-workflows-differ)
11. [Glossary](#glossary)
12. [Regenerating the figures](#regenerating-the-figures)

## How to read the figures

- **One window everywhere**: ten days, D1 to D10. The **tail** is the last three days, D8 to D10 (`--tail-days 3`).
- **Days run left to right. Each row is one job**, in the order the jobs run, from top to bottom. A bar spans the days the job processes.
- **Plain blue**: days the mode writes for the first time. **Hatched orange**: days an earlier job of the same mode already wrote, written again. Every figure has its own legend for its other marks, and every figure is also described in a table.
- **Days are the days a job processes, both included.** Some workflows pass half-open dates instead: pipe-gaps' `mode_equivalence.py` and pipe-events would run these ten days as `--start D1 --end D11`. Port visits, pipe-segment, encounters and pipe-gaps' `outage_recovery.py` take `--start D1 --end D10`. See [How the workflows differ](#how-the-workflows-differ).

## The modes at a glance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/orchestration-modes/overview-dark.svg">
  <img alt="The seven main modes over the days D1 to D10, one row per job. 1_bf: one job over D1 to D10. 2_bfd: D1 to D7, then one job each for D8, D9 and D10. 3_bftruncate: D1 to D10, then D8, D9 and D10 again. 7_bfdrerun: as 2_bfd, then D8, D9 and D10 again. 4_daily: ten one-day jobs. 8_chunks: D1 to D4, D5 to D8, D9 to D10, one after the other. 6_parallel: the same three slices, submitted at once." src="img/orchestration-modes/overview-light.svg">
</picture>

<!-- table: glance -->
| Mode | Jobs over D1–D10 | What it models | Where |
|---|---|---|---|
| `1_bf` | 1: D1–D10 | One backfill. The reference the other modes are compared with. | every mode-equivalence workflow |
| `2_bfd` | 4: D1–D7, then D8, D9, D10 | A backfill, then the daily runs. | every one |
| `3_bftruncate` | 4: D1–D10, then D8, D9, D10 again | The daily runs rerunning days already written. | every one |
| `7_bfdrerun` | 7: `2_bfd`, then D8, D9, D10 again | Rerunning the last days after daily runs. | `port_visits/ais.py`, opt-in |
| `4_daily` | 10: one job per day | Every day boundary is a job boundary. | `pipe_segment/ais.py` (opt-in), `pipe_segment/segment_vessel_daily.py` |
| `8_chunks` | 3 in order: D1–D4, D5–D8, D9–D10 | A backfill cut into chunks. | `pipe_segment/segment_vessel_daily.py` |
| `6_parallel` | 3 at once: D1–D4, D5–D8, D9–D10 | A backfill that loads several slices at the same time. | `port_visits/ais.py`, step 1 only, opt-in; `pipe_segment/segment_vessel_daily.py`, opt-in |
| `4_mutate_recover` | 7: a backfill, daily runs for some vessels, daily runs for all | Data for some vessels arriving late. | `pipe_gaps/mode_equivalence.py`, opt-in |
| outage recovery | 3 stages, and one clean backfill (the oracle) | Days missed by an outage, then a recovery backfill. | `pipe_gaps/outage_recovery.py` |

- The number is part of the name, not an order. `4` is `4_daily` in the pipe-segment workflows and `4_mutate_recover` in pipe-gaps; `5` is pipe-gaps' outage workflow (`5_outage_recovery`, `5_outage_oracle`); later modes took numbers no workflow used (`6_parallel`, `7_bfdrerun`, `8_chunks`).
- `6_parallel` and `8_chunks` are drawn with slices of 4 days (`--slices 4d`, `--chunks 4d`). Their defaults are `month` and `15d`.
- Which pairs are compared: pipe-gaps, pipe-events and encounters compare every pair of modes. Port visits and both pipe-segment workflows compare each variant with the reference, the first one selected (`--compare reference`, their default), or every pair (`--compare all-pairs`). In every mode-equivalence workflow, any difference fails the run (a non-zero exit code).

<!-- fact: port_visits.ais DEFAULT_SLICES = "month" | Their defaults are `month` and `15d` -->
<!-- fact: pipe_segment.segment_vessel_daily chunks.text = "15d" | Their defaults are `month` and `15d` -->
<!-- fact: port_visits.ais compare = "reference" | (`--compare reference`, their default) -->
<!-- fact: pipe_segment.ais compare = "reference" | (`--compare reference`, their default) -->
<!-- fact: pipe_segment.segment_vessel_daily compare = "reference" | (`--compare reference`, their default) -->

## The model step

The worked examples use one model step unless they name another. It is the kind of step for which most modes matter, because it carries state from one day to the next:

- a job reads the input of its days, and the state left at the end of the day before its first day (for example, the segments still open at midnight);
- it deletes the rows of its days, then writes them;
- it leaves state for every day it writes.

pipe-segment's incremental segmenter works like this. Its state is the `segments` table, and a job reads the segments of the day before its range (`workflows/pipe_segment/ais.py`, module docstring, "Segmenters"). Other steps differ: [What one job reads and writes](#what-one-job-reads-and-writes) shows how.

## Backfill and daily runs

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/orchestration-modes/backfill-and-daily-dark.svg">
  <img alt="1_bf, 2_bfd, 3_bftruncate and 7_bfdrerun for a step that carries state. Arrows run from the day before each job's first day, in the row of the job that wrote it, into the job. After each rerun in 3_bftruncate and 7_bfdrerun, the later days are marked as built on the old version of the rerun day: D9 and D10 after the rerun of D8, D10 after the rerun of D9." src="img/orchestration-modes/backfill-and-daily-light.svg">
</picture>

The arrows are the handover: a job after the first reads the state an earlier job left for the day before its first day. The dashed cells after a rerun are days that were built on the old version of the day the rerun wrote again. They are right only if the rerun wrote that day exactly as before. That is why reruns go on, in order, to the end of the window: `dit.slices.check_chain` refuses a plan whose last job does not end on the window's last day (used by `pipe_segment/ais.py`, `segment_vessel_daily.py`, and the variants of `port_visits/ais.py` other than the plain ones).

### `1_bf`: one backfill

<!-- plan: generic 1_bf -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1–D10 | the input of D1–D10 | writes D1–D10 | nothing: no job follows |

`1_bf` is the reference: it has no job boundary inside the window, so no handover can go wrong. If the same code gives two different tables for the same input, suspect non-determinism. Two ways to see it: run `1_bf` again with `--no-cache`; or, in `segment_vessel_daily.py`, compare `4_daily@base` with `1_bf@base`, which run the same SQL per day in pipe-segment v6.1.1.

### `2_bfd`: a backfill, then daily jobs

<!-- plan: generic 2_bfd -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1–D7 | the input of D1–D7 | writes D1–D7 | the state of D7 |
| 2 | D8 | the input of D8; the state of D7, from job 1 | deletes D8 (still empty), writes D8 | the state of D8 |
| 3 | D9 | the input of D9; the state of D8, from job 2 | deletes D9 (still empty), writes D9 | the state of D9 |
| 4 | D10 | the input of D10; the state of D9, from job 3 | deletes D10 (still empty), writes D10 | the state of D10 |

**If `2_bfd` differs from `1_bf`, suspect the handover:** the state of the day before is read wrongly or not at all; something open across a job edge (a segment, gap, visit or encounter that spans midnight between D7 and D8) is closed, split or counted twice; a job needs more history than it reads.

### `3_bftruncate`: a full backfill, then the tail again

<!-- plan: generic 3_bftruncate -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1–D10 | the input of D1–D10 | writes D1–D10 | the state of every day |
| 2 | D8 | the input of D8; the state of D7, from job 1 | deletes D8, writes it again | D9 and D10 were built on the old D8 |
| 3 | D9 | the input of D9; the state of D8, from job 2 | deletes D9, writes it again | D10 was built on the old D9 |
| 4 | D10 | the input of D10; the state of D9, from job 3 | deletes D10, writes it again | nothing is left stale |

The name: a rerun first deletes ("truncates") the rows it is about to write. **If `3_bftruncate` differs from `1_bf`, suspect a rerun that is not idempotent:** duplicates, because the delete missed rows; lost rows, because the delete reached further than the job writes; a job that reads state written after its own days (a table of the current state rather than one row per day).

Port visits' incremental step (pipe-anchorages PR #184) keeps the state of a job's **last day only**. After job 1 there is no state of D7, so `port_visits/ais.py` refuses `3_bftruncate:incremental` before anything runs (`check_state_chain`). `7_bfdrerun` is the rerun test that works there.

### `7_bfdrerun`: `2_bfd`, then the tail again

<!-- plan: generic 7_bfdrerun -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1–D7 | the input of D1–D7 | writes D1–D7 | the state of D7 |
| 2 | D8 | the input of D8; the state of D7, from job 1 | writes D8 | the state of D8 |
| 3 | D9 | the input of D9; the state of D8, from job 2 | writes D9 | the state of D9 |
| 4 | D10 | the input of D10; the state of D9, from job 3 | writes D10 | the state of D10 |
| 5 | D8 | the input of D8; the state of D7, from job 1 | deletes D8, writes it again | D9 and D10 were built on the old D8 |
| 6 | D9 | the input of D9; the state of D8, from job 5 | deletes D9, writes it again | D10 was built on the old D9 |
| 7 | D10 | the input of D10; the state of D9, from job 6 | deletes D10, writes it again | nothing is left stale |

**If `7_bfdrerun` differs from `1_bf`, suspect the rerun path of a chain of daily jobs:** the hooks that delete what a rerun writes again leave duplicates or lose rows, or a rerun cannot find the state it needs. Port visits only, opt-in.

## The window cut differently

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/orchestration-modes/cuts-dark.svg">
  <img alt="4_daily: ten one-day jobs, each reading the state of the day before from the job above it. 8_chunks: D1 to D4, D5 to D8 and D9 to D10, one after the other, each reading the day before from the chunk above. 6_parallel: the same three slices in one row, submitted at once, with crosses at the two slice edges: no handover, because the slice before runs at the same time." src="img/orchestration-modes/cuts-light.svg">
</picture>

### `4_daily`: every day its own job

<!-- plan: generic 4_daily -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1 | the input of D1 | writes D1 | the state of D1 |
| 2 | D2 | the input of D2; the state of D1, from job 1 | writes D2 | the state of D2 |
| … | … | … | … | … |
| 10 | D10 | the input of D10; the state of D9, from job 9 | writes D10 | the state of D10 |

**If `4_daily` differs from `1_bf`, suspect the same as for `2_bfd`, at any day edge.** It is the strictest test of the handover, and the most expensive one: one job per day of the window, which is why `pipe_segment/ais.py` keeps it out of its default. In `segment_vessel_daily.py` it is production's daily path and part of the default.

### `8_chunks`: chunks, one after the other

Example step: pipe-segment's `segment-vessel-daily`. It carries no state from one call to the next, but it reads a look-back window: each day of a call summarises the input of that day and the 29 days before (`--window-days`, default 30; `workflows/pipe_segment/segment_vessel_daily.py`, module docstring).

<!-- fact: pipe_segment.segment_vessel_daily PIPELINE_WINDOW_DAYS = 30 | (`--window-days`, default 30; -->

<!-- plan: generic 8_chunks -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1–D4 | the input from 29 days before D1 to D4 | deletes D1–D4, writes them | nothing |
| 2 | D5–D8 | the input from 29 days before D5 to D8 | deletes D5–D8, writes them | nothing |
| 3 | D9–D10 | the input from 29 days before D9 to D10 | deletes D9–D10, writes them | nothing |

**If `8_chunks` differs from `1_bf`, suspect a chunk edge inside the look-back window**: a chunk that reads less history than one job over the window would; or logic that depends on the length of the range (pipe-segment PR #257 replaced one query per day with one query for the whole range, which is why this workflow exists). The default `--chunks` is `15d`, the range the VMS v5 daily DAG passes per call; `month` cuts the window as a backfill would. For a step that carries state, a chunk reads the state of the day before, as in `2_bfd`: the arrows in the figure.

<!-- fact: pipe_segment.segment_vessel_daily chunks.text = "15d" | The default `--chunks` is `15d` -->

### `6_parallel`: slices at once

Example step: port visits' step 1 (`port-state-transitions`, DIT's `thin_port_messages`). It reads the messages of exactly its days, handles each segment-day on its own, deletes its days and appends (the reason given in its declaration, `workflows/port_visits/orchestration.py`).

<!-- plan: generic 6_parallel -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| 1 | D1–D4 | the messages of D1–D4 | deletes D1–D4, appends | nothing |
| 2 | D5–D8 | the messages of D5–D8 | deletes D5–D8, appends | nothing |
| 3 | D9–D10 | the messages of D9–D10 | deletes D9–D10, appends | nothing |

All three jobs are submitted at once and write into one table, which is compared with `1_bf`'s. **If `6_parallel` differs from `1_bf`, or a slice fails, suspect concurrent writes into one table** (deletes and inserts on the same partition at the same time, or the create-table hook racing), **or a step that needs the slice before it**: such a step must run in order. A step that carries state cannot run this way at all: slice 2 would need the state of D4 while slice 1 is still writing it (the crosses in the figure).

The verdict is judged against the step's declaration ([`framework.md`](framework.md) § 11): a step declared forbidden is still run, as a negative test. Two workflows have the mode, both opt-in:

- port visits' step 1 (`--steps thin_port_messages`, with `1_bf` in `--modes`); details in [`workflows/port_visits/README.md`](../workflows/port_visits/README.md) § `6_parallel`;
- pipe-segment's `segment-vessel-daily` (`segment_vessel_daily.py`, on both sides: `6_parallel` and `6_parallel@base`), compared with the reference, `1_bf@base` by default. Each day reads only the input, never the step's own output, so the days are independent; what slices can still collide on is the output table's monthly partitions. The workflow refuses more slices at once than BigQuery's DML places per table, and warns when slices share a month. Its declaration is the first `verified` one: allowed, independent of the previous run, recorded by the owner from Cloud Build `4aed1654` (15 month slices of the staging datalake, identical to one call). Shown for month slices only. Details in [`workflows/pipe_segment/README.md`](../workflows/pipe_segment/README.md) § "`6_parallel`: slices at the same time".

## How pipe-gaps runs the daily modes

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/orchestration-modes/pipe-gaps-dark.svg">
  <img alt="pipe-gaps' 2_bfd, 3_bftruncate and 4_mutate_recover with --backfill-days 4. Each daily job covers four days ending on its new day: D5 to D8, D6 to D9, D7 to D10, with the earlier days hatched as written again. In 3_bftruncate the job over D5 to D8 leaves D9 and D10 missing, and the job over D6 to D9 leaves D10 missing, until the last job writes them again. In 4_mutate_recover three daily jobs read some vessels only, then the same three windows run for all vessels." src="img/orchestration-modes/pipe-gaps-light.svg">
</picture>

pipe-gaps (`raw-gaps`, v0.17.1) differs from the model step in four ways (`workflows/pipe_gaps/mode_equivalence.py`, `mode_windows`; `workflows/pipe_gaps/CLAUDE.md`):

- **Half-open dates.** A job gets `--start-date` and `--end-date` with the end excluded: `[D5, D9)` covers D5 to D8.
- **A daily job reaches back.** It covers `--backfill-days` days (default 4) that end on its new day. With `--backfill-days 1` its jobs are the model's (tested).
- **Its delete has no upper bound.** Before it writes, a job deletes the closed gaps that end on or after its start date and the open gaps that start on or after it (`gaps_delete.sql.j2`). So a job also deletes the days after its own range, and only a later job writes them again: the crossed cells. Every reprocess must therefore run to the most recent day.
- **What it reads.** The messages from one day before its start date (`--n-hours-before 12`, rounded up to whole days), and the open gaps the earlier jobs left in its own versioned table. Its state is the open gaps.

The figure and tables use `--tail-days 3` like every other figure; pipe-gaps' default is 4.

<!-- fact: pipe_gaps.mode_equivalence backfill_days = 4 | It covers `--backfill-days` days (default 4) -->
<!-- fact: pipe_gaps.mode_equivalence n_hours_before = 12 | (`--n-hours-before 12`, rounded up to whole days) -->
<!-- fact: pipe_gaps.mode_equivalence tail_days = 4 | pipe-gaps' default is 4 -->

### `2_bfd` in pipe-gaps

<!-- plan: pipe-gaps 2_bfd -->
| Job | Days | Passed as | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|---|
| 1 | D1–D7 | `[D1, D8)` | the messages from the day before D1 to D7 | deletes from D1 on; writes D1–D7 | open gaps |
| 2 | D5–D8 | `[D5, D9)` | the messages of D4–D8; open gaps from its table | deletes from D5 on; writes D5–D8 | open gaps |
| 3 | D6–D9 | `[D6, D10)` | the messages of D5–D9; open gaps | deletes from D6 on; writes D6–D9 | open gaps |
| 4 | D7–D10 | `[D7, D11)` | the messages of D6–D10; open gaps | deletes from D7 on; writes D7–D10 | open gaps |

**If it differs from `1_bf`, suspect the handover of open gaps**: each job reads them back from its own versioned table after its own delete, so a gap open at a job's start can be lost, closed twice or closed by the wrong message.

### `3_bftruncate` in pipe-gaps

<!-- plan: pipe-gaps 3_bftruncate -->
| Job | Days | Passed as | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|---|
| 1 | D1–D10 | `[D1, D11)` | the messages from the day before D1 to D10 | writes D1–D10 | open gaps |
| 2 | D5–D8 | `[D5, D9)` | the messages of D4–D8; open gaps | deletes from D5 on, D9 and D10 included; writes D5–D8 | D9 and D10 are missing |
| 3 | D6–D9 | `[D6, D10)` | the messages of D5–D9; open gaps | deletes from D6 on; writes D6–D9 | D10 is missing |
| 4 | D7–D10 | `[D7, D11)` | the messages of D6–D10; open gaps | deletes from D7 on; writes D7–D10 | nothing is missing |

This mode passes only because its last job reaches the end of the window. **If it differs from `1_bf`, suspect detection that depends on where a job starts**: for example which message closes a gap at a job's edge (the close-path and message-sort cases in [`workflows/pipe_gaps/README.md`](../workflows/pipe_gaps/README.md) § "What a difference means").

### `4_mutate_recover`: some vessels late

<!-- plan: pipe-gaps 4_mutate_recover -->
| Job | Days | Passed as | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|---|
| 1 | D1–D7 | `[D1, D8)` | the messages of every vessel | writes D1–D7 | open gaps |
| 2 | D5–D8 | `[D5, D9)` | the messages of the listed vessels only | deletes from D5 on, for every vessel; writes the listed vessels' gaps | the other vessels have no gaps from D5 on |
| 3 | D6–D9 | `[D6, D10)` | the listed vessels only | deletes from D6 on, every vessel; writes the listed vessels' gaps | as above |
| 4 | D7–D10 | `[D7, D11)` | the listed vessels only | deletes from D7 on, every vessel; writes the listed vessels' gaps | as above |
| 5 | D5–D8 | `[D5, D9)` | the messages of every vessel | deletes from D5 on; writes D5–D8 | D9 and D10 are missing |
| 6 | D6–D9 | `[D6, D10)` | every vessel | deletes from D6 on; writes D6–D9 | D10 is missing |
| 7 | D7–D10 | `[D7, D11)` | every vessel | deletes from D7 on; writes D7–D10 | nothing is missing |

The delete has no vessel filter; the messages query keeps only the listed vessels (`--ssvids`). It is compared with `1_bf` only. Opt-in: `--enable-pipeline-4`, with `--restricted-ssvids` or `--auto-restrict` (about half of the vessels whose gaps cannot trigger the bug it was written for). **If it differs from `1_bf`, suspect a run for all vessels that does not replace what the runs for some vessels left**, for example open gaps it reads back from them.

## Outage and recovery

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/orchestration-modes/outage-dark.svg">
  <img alt="pipe-gaps' outage recovery with a one-day outage on D8. Default: stage 1 over D1 to D7, stage 2 over D9 to D10, stage 3 over D8 to D10 with D9 and D10 written again. With --synthetic-outage, stage 2 instead runs D7 to D10 on a source without D8, then stage 3 rewrites D8 to D10 from the full source. The oracle is one job over D1 to D10 in its own table." src="img/orchestration-modes/outage-light.svg">
</picture>

`workflows/pipe_gaps/outage_recovery.py` simulates production's daily runs, an outage, and the recovery backfill an on-call engineer would launch, then compares the result with one clean backfill, the **oracle**. Its dates are inclusive. Over D1–D10 its stage dates take the shape of its defaults (`cohort_stage_dates`): stage 1 to D7, a one-day outage on D8, the end on D10. All three stages write into one table; the oracle writes into its own.

<!-- plan: outage-default -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| stage 1 | D1–D7 | the messages from the day before D1 to D7 | writes D1–D7 | open gaps |
| stage 2 | D9–D10 | the messages of D8–D10 | deletes from D9 on; writes D9–D10 | D8 is not processed yet |
| stage 3 | D8–D10 | the messages of D7–D10 | deletes from D8 on; writes D8–D10 | nothing |
| oracle | D1–D10 | the messages from the day before D1 to D10 | writes D1–D10, in its own table | nothing |

By default the outage is only a gap in the schedule: the source is not changed, and stage 2's one-day look-back even reads D8's messages. On a source that does not change, the workflow's page says the staged run then matches the oracle by construction. **Use `--synthetic-outage` for a meaningful test:**

<!-- plan: outage-synthetic -->
| Job | Days | Reads | Writes or deletes | Carries forward |
|---|---|---|---|---|
| stage 1 | D1–D7 | the messages from the day before D1 to D7, from a view without D8 | writes D1–D7 | open gaps |
| stage 2 | D7–D10 | the messages of D6–D10 from that view: none on D8 | deletes from D7 on; writes D7–D10 | gaps that bridge D8: too long |
| stage 3 | D8–D10 | the messages of D7–D10, from the full source | deletes from D8 on; writes D8–D10 | nothing |
| oracle | D1–D10 | the full source | writes D1–D10, in its own table | nothing |

**If the staged run differs from the oracle, suspect a recovery that does not undo what the outage left.** With `--recovery-buffer-days 0`, the default, stage 3's delete removes the wrong closed gaps (they end on or after D8) but not the open rows they started from before D8; the recovery must close those correctly. That is the code path of the bug class this workflow was built for (MAP-1676; the comment on `DEFAULT_RECOVERY_BUFFER_DAYS`). A buffer of one day or more widens the delete and hides it. Every recovery stage must end on the last day, as every pipe-gaps reprocess.

<!-- fact: pipe_gaps.outage_recovery recovery_buffer_days = 0 | With `--recovery-buffer-days 0`, the default -->

## What one job reads and writes

The same mode tests different things for different steps, because steps read and write differently. The figure takes one job, the daily job of `2_bfd` whose new day is D9, and shows it for six kinds of step.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/orchestration-modes/reads-and-writes-dark.svg">
  <img alt="One daily job, the one for D9, for six kinds of step. Per-day step: reads and writes D9. Look-back step: reads D9 and the 29 days before, writes D9. Incremental step: reads D9 and the state of D8, writes D9. Full-history step: reads D9 and every fragment written so far, writes D9. Full rebuild: reads from the start to D9 and rewrites D1 to D9. pipe-gaps: reads the messages of D5 to D9 and its open gaps, deletes from D6 on with no upper bound, writes D6 to D9." src="img/orchestration-modes/reads-and-writes-light.svg">
</picture>

<!-- table: reads-and-writes -->
| Kind of step | Examples | Reads | Writes or deletes | Carries to the next job |
|---|---|---|---|---|
| Per-day step | port visits step 1; `create_raw_encounters` | the input of D9 | deletes D9, writes D9 | nothing |
| Look-back step: a per-day step that reads a window of input | `segment-vessel-daily` | the input of D9 and the 29 days before | deletes D9, writes D9 | nothing |
| Incremental step | `segment --incremental`; `port-visits --incremental` | the input of D9; the state of D8 | deletes D9, writes D9 and its state | the state of D9 |
| Full-history step | `segment` without `--incremental` | the input of D9; every fragment written so far | deletes D9, writes D9 | its fragments |
| Full rebuild | port visits step 2 without the state flag; `merge_encounters` | its input from `--start` to D9 | replaces the whole table | nothing: the next job rebuilds it |
| pipe-gaps `raw-gaps` | its daily job `[D6, D10)` | the messages of D5–D9; the open gaps in its own table | deletes from D6 on, no upper bound; writes D6–D9 | open gaps |

Sources: `workflows/port_visits/README.md` § "The pipeline" and `ais.py` (`_visits_argv`), `workflows/encounters/README.md` (the steps table), `workflows/pipe_segment/ais.py` and `segment_vessel_daily.py` (module docstrings), `workflows/pipe_gaps/README.md` and `CLAUDE.md`.

## Which modes matter for which step

The last column is the step's declaration in `workflows/<pipeline>/orchestration.py`: whether date slices may load in parallel, whether a run depends on the run before it (when known), and the status of the evidence ([`framework.md`](framework.md) § 11).

<!-- table: steps -->
| Step | Carries from one job to the next | How a job writes | Modes that matter, and why | Declared |
|---|---|---|---|---|
| pipe-segment `segment`, incremental | open segments: the segments of the day before | clears its days, appends | `2_bfd` and `4_daily`: the handover at job edges. `3_bftruncate`: a rerun reads D7's segments again. The `segments` table is the discriminating one. | forbidden; depends on the previous run; claimed |
| pipe-segment `segment`, full history | every fragment written so far | clears its days, appends | As above. A table that already holds the window counts its fragments twice, so the tables must start empty. | forbidden; depends on the previous run; claimed |
| pipe-gaps `raw-gaps` | open gaps, read from its own versioned table | deletes from its start date on, no upper bound; appends | `2_bfd` and `3_bftruncate` (each daily job reaches back), outage recovery, `4_mutate_recover`. Every reprocess must run to the end. The owner's claim says "probably". | forbidden; depends on the previous run; claimed |
| port visits step 1, `port-state-transitions` | nothing: each segment-day on its own | deletes its days, appends | `3_bftruncate` (a rerun replaces its days), `6_parallel`. Compare it alone (`--steps thin_port_messages`): it is where an incrementality bug shows directly. | allowed; independent of the previous run; claimed |
| port visits step 2, `port-visits`, full | nothing between jobs: every job rebuilds from `--start` | replaces the whole table | Every mode gives it the same input, so a difference points to non-determinism, or to step 1. Slices would overwrite each other; `6_parallel` refuses it. | unknown; untested |
| port visits step 2, incremental (PR #184) | open visits: the state of a job's last day | deletes the visits it writes again; writes the state of its last day | `2_bfd`, `7_bfdrerun`. `3_bftruncate` is refused: no state of D7 exists. The claim is the PR's own contract. | forbidden; depends on the previous run; claimed |
| encounters `create_raw_encounters` | nothing | deletes the encounters that start in its days, appends | `3_bftruncate`. The raw table is the discriminating one for rerun logic. The workflow has no parallel mode. | allowed; independent of the previous run; claimed |
| encounters `merge_encounters` | nothing between jobs: rebuilds from the start | replaces the whole table | Shows non-determinism, not rerun bugs: "the recompute is reproducible", not "the modes agree". | unknown; untested |
| pipe-events `incremental_events` | the events merged so far | merges each slice into them; reads messages from one day before its slice | `2_bfd`, `3_bftruncate`. | forbidden; depends on the previous run; claimed |
| pipe-segment `segment-vessel-daily` (v6) | nothing; each day reads a 30-day window of input | deletes its days, appends | `8_chunks` (chunk edges inside the window), `4_daily` (production's daily path), `1_bf` (one query for the whole range in PR #257), `6_parallel` (it reads nothing of its own output; slices of whole months share no partition of its output table; verified for month slices by Cloud Build `4aed1654`, slices within one month untested). | allowed; independent of the previous run; verified |

For a new step, ask:

1. **Does a job read its own earlier output** (state, open items, events merged so far)? Then the handover is the risk: run `2_bfd` and `4_daily`, and a rerun mode (`3_bftruncate`, or `7_bfdrerun` if the step keeps the state of a job's last day only). Never load it in parallel slices: declare it forbidden, and run `6_parallel` only as a negative test.
2. **Does a job delete before it writes?** If the delete is bounded by its own days, `3_bftruncate` checks that a rerun replaces them cleanly. If it is not bounded (pipe-gaps), every rerun must reach the end of the window, and the days in between are missing until it does.
3. **Does a job read a look-back window?** Run `8_chunks` with chunk edges inside the window, and pin the source with the look-back included.
4. **Does every job rebuild its whole table from the start?** Then the modes agree almost by construction. Compare the table that feeds it, or look for non-determinism.
5. **Can slices load at once?** Only a step that reads nothing of its own output. Test it with `6_parallel` and record the result in the step's declaration.
6. **Does input arrive late or go missing?** Test the recovery, as `outage_recovery.py` and `4_mutate_recover` do for pipe-gaps.

## How the workflows differ

The figures show one shape per mode. The workflows implement the modes with these differences:

<!-- table: workflows -->
| Workflow | Dates | Modes | Default tail | A daily job covers | Compared |
|---|---|---|---|---|---|
| `pipe_gaps/mode_equivalence.py` | half-open | `1_bf`, `2_bfd`, `3_bftruncate`; `4_mutate_recover` with `--enable-pipeline-4` | 4 days | `--backfill-days` days (4) ending on its new day | the latest-state view, on `gap_id, start_timestamp`; every pair, `4_mutate_recover` with `1_bf` only |
| `pipe_gaps/outage_recovery.py` | inclusive | 3 stages, and the oracle | none | none | the staged run's latest-state view against the oracle's |
| `port_visits/ais.py` | inclusive | `1_bf`, `2_bfd`, `3_bftruncate`; `6_parallel` and `7_bfdrerun` opt-in; variants by visits value and side | 3 days | one day; step 2 without the state flag rebuilds from `--start` | the last selected step: visits on `visit_id`, or step 1's table on `identifier, timestamp`; for variants that write state, the state of the last day; reference or every pair |
| `pipe_segment/ais.py` | inclusive | `1_bf`, `2_bfd`, `3_bftruncate`; `4_daily` opt-in; variants by segmenter and side | 3 days | one day | `messages_segmented`, `fragments`, `segments` (the discriminating one); reference (`1_bf:full-history` by default) or every pair |
| `pipe_segment/segment_vessel_daily.py` | inclusive | `1_bf`, `2_bfd`, `3_bftruncate`, `4_daily`, `8_chunks`; `6_parallel` opt-in; variants by side | 3 days | one day | `segment_vessel_daily` on `seg_id, ssvid, day`, exactly; reference (`1_bf@base`) or every pair, `6_parallel` with the reference only |
| `pipe_events/fishing.py` | half-open | `1_bf`, `2_bfd`, `3_bftruncate` | 3 days | one day | the `_fishing_events` and `_product_events_fishing` views on `event_id`; every pair |
| `encounters/ais.py`, `encounters/vms.py` | inclusive | `1_bf`, `2_bfd`, `3_bftruncate` | 3 days | one day; `merge_encounters` rebuilds from `--start` | raw encounters (the discriminating one) and merged encounters, on `encounter_id`; every pair |

Also different between workflows, and not drawn:

- **Jobs per slice.** Port visits and encounters run two steps per slice (step 1 over the slice, step 2 over `[--start, slice end]` unless it is port visits' incremental variant). pipe-events runs a chain of four commands per slice, six container runs. pipe-gaps and pipe-segment run one job per slice.
- **What a job reads before its first day.** pipe-gaps and pipe-events read one day of messages before it; `segment-vessel-daily` 29 days of input; the incremental segmenter and incremental port visits the state of the day before; the full-history segmenter every fragment so far. Port visits' step 1 reads exactly its days.
- **Sources that move.** A workflow that pins its sources (the cross-version wrappers, `outage_recovery.py`, the pipe-segment workflows) gives every mode the same copy. The others read live, and record the sources' versions when a source may change ([`framework.md`](framework.md) § 3 and § 5).

## Glossary

<!-- table: glossary -->
| Term | Meaning |
|---|---|
| Window | The days a run covers, from `--start` to `--end`. Here D1 to D10. |
| Job | One run of the pipeline over a range of days. In port visits and encounters, one job per step. |
| Backfill | One job over many days, from the start of the window. |
| Daily job | A job with one new day. In pipe-gaps it also reaches back `--backfill-days` days. |
| Tail | The last `--tail-days` days of the window, run as daily jobs. Here D8 to D10. |
| Rerun | A job over days that an earlier job of the same mode already wrote. |
| Truncate | Deleting rows before writing them again. The reruns of `3_bftruncate` do this to days the backfill wrote. |
| Slice | The range of days of one job. In `6_parallel`, slices load at the same time. |
| Chunk | One of the consecutive slices of `8_chunks`, run in order. |
| State, open items | What a step carries from one day to the next: open segments, open gaps, open visits, events merged so far. |
| Handover | A job reading the state that an earlier job left for the day before its first day. |
| Stale | A day built on the old version of an earlier day that a rerun wrote again. Right only if the rerun wrote that day as before. |
| Reference | The variant the others are compared with: the first one selected, usually `1_bf`. |
| Oracle | In `outage_recovery.py`, the one clean backfill the staged run is compared with. |
| Variant | A mode together with a workflow's other choices: the segmenter (pipe-segment), the visits value (port visits), the side. |
| Side | `head`, the code under test, or `base` (`@base`, `--base-image`), an earlier version run in the same shape. |
| Discriminating table | The output table where the bug a mode targets shows directly: `segments` in pipe-segment, raw encounters, port visits' step 1 table. A table that every job rebuilds from the start agrees across modes almost by construction, and mostly shows non-determinism. |
| Half-open, inclusive | `[D1, D11)` excludes D11; inclusive `D1` to `D10` includes D10. The same ten days. |

## Regenerating the figures

The figures are SVG files written by a small script with no dependency outside the standard library and `dit.slices`:

```bash
python docs/img/orchestration-modes/generate.py          # writes the SVG files
python docs/img/orchestration-modes/generate.py --check  # exit 1 if a file is out of date
```

`tests/test_orchestration_mode_figures.py` checks:

- that the committed files equal the script's output;
- that every plan the script draws equals the plan the workflow computes itself (`mode_slices`, `plan_slices`, `mode_windows`, the `execute_*` functions);
- this page, through hidden markers (HTML comments, invisible on GitHub): every table carries one that names it, and the test fails on a table without a marker, a marker it cannot parse, or a marker without its table. Through them it checks the days of every worked example, the job counts at a glance, the rows of "What one job reads and writes" against the figure, the declarations against `orchestration.py`, and each workflow's default tail, default modes, reference and pairs compared against what its `parse_args` returns. A hidden fact marker beside each other default the page quotes names the workflow setting and the quoted words; the test checks both.

When a workflow's modes or defaults change, the tests fail until the script and this page follow.

Each figure exists twice, for GitHub's light and dark themes, and the page picks one with `<picture>` and `prefers-color-scheme`. The colours are the first three categorical slots of a palette checked for colour-blind safety in both themes. Colour is never the only signal: rewritten days are hatched, every bar has a text label, and the tables on this page hold the same information as the figures.
