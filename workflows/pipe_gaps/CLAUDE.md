# dit/workflows/pipe_gaps — workflow-author notes

The user-facing page (versions, modes, commands, run history) is
[`README.md`](README.md). This file holds the rules for changing the
workflows.

## Reprocess-to-end contract (load-bearing)

`pipe-gaps raw-gaps` (`detect` before v0.11.0) is NOT designed for
arbitrary mid-range backfills. Any reprocess implicitly commits to
overwriting the versioned gaps table (`<bq_out_gaps>_versioned`) from
`start_date` to `+∞`; sub-range backfills leak (rows past your
chosen `end_date` get deleted but never re-emitted until the next full
reprocess). The implementation lives in
`pipe-gaps/src/pipe_gaps/assets/queries/gaps_delete.sql.j2` — the
pre-write delete is unbounded on the right, which is the mechanism
by which a reprocess takes ownership of the tail:

```sql
DELETE FROM `<gaps table>`
WHERE (is_closed = TRUE  AND DATE(end_timestamp)   >= '<start_date>')
   OR (is_closed = FALSE AND DATE(start_timestamp) >= '<start_date>');
```

The query is the same at v0.10.0 and at v0.17.1 (the version the AIS v5 DAG is
configured for, and DIT's default worker image since 2026-11-27), read with `git show` on
2026-11-25 and again on 2026-11-27 (`git diff v0.10.0 v0.17.1` is empty
for `gaps_delete.sql.j2`). `test_real_pre_write_delete_has_no_upper_bound`
in `tests/test_pipe_gaps_raw_gaps.py` pins it against the installed
pipe-gaps where v0.17.1 is installed.

**This is by design.** Workflows here MUST respect it.

### Concrete rules for workflow authors

1. **Every "reprocess" / "recovery" / "backfill-after-something" stage
   ends at `--end` (the most-recent-data day).** Don't model a workflow
   that reprocesses an inner sub-range and expects pipe-gaps to leave
   surrounding rows alone — pipe-gaps doesn't, and the resulting
   `raw_gaps` state will diverge from the oracle even though the bug
   isn't in pipe-gaps' detection logic.

2. **An "outage" stage that's NOT a reprocess (i.e. a daily-DAG-cadence
   run that happens DURING the outage window) is allowed to have a
   narrow `end`.** Those represent the live daily DAG, which legitimately
   runs `[d-W, d]` windows where `d` is today's date. The constraint is
   strictly about the *reprocess* stage(s) — anything that's meant to
   "fix" prior output must extend to `--end`.

3. **`outage_recovery.py` Stage 3 (recovery) must end at `--end`.**
   Today this is satisfied: the recovery range is `[outage_start -
   recovery_buffer_days, end]` (the recovery stage runs `pipe-gaps
   raw-gaps --start-date <recovery_start> --end-date <end + 1>` against the
   pinned copy or, with `--no-pin`, the live source; `--no-pin` is refused
   since 2026-12-09 for any source that `dit.cohorts.is_frozen_source`
   rejects, so only a frozen cohort's tables or DIT pins are read live), which always
   terminates at `end`. Keep it
   that way in any redesign. The same applies to any future "recovery"
   / "fix" stage in any sibling workflow.

4. **`mode_equivalence.py`'s `bfd` / `bftruncate` / `mutate_recover`
   modes already terminate at `--end`.** Their multi-day-tail loops
   reach `end` on the last iteration. Don't introduce a mode whose
   final iteration falls short of `end`.

### Concrete rules for oracle design

The oracle is the "what would a clean single-shot run produce?" answer
the staged path is compared against. Per the contract above:

- The oracle is **always** `pipe-gaps raw-gaps --start-date start
  --end-date end+1` (single run, full range, frozen source). The
  workflow's `--end` is INCLUSIVE; pipe-gaps' `--end-date` is EXCLUSIVE
  (`messages.sql.j2` filters `DATE(timestamp) < end_date`), so
  `execute_outage_oracle` — like every staged stage — passes
  `end + 1 day`. (Before 2026-06-10 the workflow passed the inclusive
  dates verbatim and silently dropped each stage's final day.)
- A staged path that diverges from the oracle indicates a real bug in
  pipe-gaps' detection logic (e.g. the `get_first_message_inside_range`
  close-path issue documented in `docs/context.md`), NOT a
  contract-violation by the workflow.
- If you find yourself wanting an oracle that's "the staged path's last
  range run as a single-shot", you're designing a sub-range backfill —
  go back to step 1 above.

### Worked example

For `outage_recovery.py --cohort staging-2020` (one-day outage on
`2020-12-29`; the default until 2026-12-10. The default cohort is now the
staging datalake, whose window gives the same shape over 2025-05-01 to
2026-07-31, with the outage on 2026-07-29).
Workflow dates are inclusive; the pipeline ranges below show the
exclusive upper bound actually passed (`inclusive end + 1`):

```
Stage 1 (initial backfill):  pipe-gaps raw-gaps [2020-01-01, 2020-12-29)   → processes through 12-28
Stage 2 (post-outage):       pipe-gaps raw-gaps [2020-12-30, 2021-01-01)   → processes 12-30..12-31
Stage 3 (recovery):          pipe-gaps raw-gaps [2020-12-29, 2021-01-01)   ← reaches --end ✓
Oracle:                      pipe-gaps raw-gaps [2020-01-01, 2021-01-01)
```

Stage 3 starts at `outage_start` because the default
`--recovery-buffer-days` is 0 (the discriminating regression-test
setting — see the flag's help). A non-zero buffer shifts the recovery
start earlier (`outage_start - buffer`), which also widens the
pre-write DELETE enough to sweep the orphaned open-v1 seeds and mask
the MAP-1676 leftover class.

With `--synthetic-outage`, Stage 2 instead runs
`[2020-12-28, 2021-01-01)` against the outage-filtered view — a range
load that SPANS the missing day, modelling production's rolling-window
load (the detector bridges from the last 12-28 message to the first
12-30 message and emits the incorrect over-threshold gap). Without the
spanning range, filtering the source is a no-op: the stages would be
hiding rows their date ranges never query (issue #59).

Stage 3 reaches `--end` (`2020-12-31`, the most-recent-data day for
the staging cohort). After Stage 3, the staged run's latest-state view
should equal the oracle's; any divergence is a detection-logic bug worth
investigating.

A counter-example that would be wrong:

```
Stage 3 (WRONG):  pipe-gaps raw-gaps [2020-12-29, 2020-12-31)  ← stops before --end
```

This would delete every gap whose end/start was on `2020-12-29` or
later (including the rows for `2020-12-31`), then only re-emit rows
through `2020-12-30`. The `2020-12-31` rows that Stage 2 wrote are
gone, and the comparison to the oracle would FAIL — but for a
contract-violation reason, not a pipe-gaps bug. Don't do this.

### What this contract is NOT

- **Not a constraint on `start_date`.** Stage 1's start is freely
  chooseable. So is Stage 3's `outage_start - recovery_buffer_days`.
  The contract is about how far the reprocess EXTENDS (always to
  `--end`), not where it begins.

- **Not specific to `outage_recovery.py`.** Any future pipe-gaps
  workflow that includes a reprocess stage must obey the same shape.

- **Not enforced in code today.** The workflow's argparse doesn't reject
  a degenerate config that would violate the contract. That's a future
  guard worth adding if a foot-gun ever materialises; for now, code
  review on PRs in this directory is the enforcement.

## Source pinning in `outage_recovery.py` (2026-11-19, PIPELINE-4705)

`outage_recovery.py` copies its sources at run start
(`dit.bq.pin_source_into_experiment`). Every stage and the oracle read
the copies. `mode_equivalence.py` does not pin.

### What the copies must hold

The copies are windowed by what pipe-gaps reads. Read from pipe-gaps
v0.17.1, the default worker image (unchanged since v0.10.0):

- **Messages.** `messages.sql.j2` filters `DATE(timestamp) >= start_date
  AND DATE(timestamp) < end_date`. The start it gets is not the run's
  start: `RawGapsConfig.messages_query_start_date` subtracts
  `ceil(n_hours_before / 24)` days. A job over `[s, e)` reads the
  messages of `[s - lookback, e)`.
- **Segments.** The same query reads `seg_id` from the segments table
  with no date filter. The whole table is read, so the whole table is
  copied.
- **Open gaps.** The side input reads the run's own versioned table, not
  a source (DIT passes no `--bq-in-open-gaps`).

So the messages copy covers `[--start - lookback, --end]`
(`_messages_window`). Stage 1 and the oracle start at `--start`, and
every job ends at `--end`.

### Rules for workflow authors

1. **A new stage must read inside the window, or the window must
   grow.** A stage that starts before `--start`, or ends after `--end`,
   would read fewer rows from the copy than from the source, without an
   error. `test_the_messages_window_covers_what_every_stage_and_the_oracle_read`
   checks the stages there are; extend it with any new one.
2. **Re-read the pipe-gaps SQL when the default worker image moves.**
   The window encodes v0.17.1's lookback, the same as v0.10.0's. A later
   change to the lookback, or a new date-less
   read of the messages, would make the copy too small.
3. **The cache key holds the copies' names.** Anything new that changes
   what a job reads must show in the key: either through the names, or
   as a param of its own.
4. **`--synthetic-outage` filters the copy, not the source.** Stages 1
   and 2 read the view; stage 3 and the oracle read the unfiltered
   copy. With `--no-pin` the view filters the live source. `--no-pin` is
   refused for any source that `dit.cohorts.is_frozen_source` rejects (the
   staging datalake, production tables): only sources that do not change
   may be read live, since the jobs record no version of them.

### Worked example

`--cohort staging-2020` (the default until 2026-12-10), `--n-hours-before 12`:

```
messages copy:  DATE(timestamp) in [2019-12-31, 2021-01-01)   4.41 GB (the whole staging table)
segments copy:  all rows                                       4.1 MB
```

The default run since 2026-12-10, on the staging datalake (dry runs, 2026-12-10):

```
messages copy:  DATE(timestamp) in [2025-04-30, 2026-08-01)   17.8 GB of research_messages
segments copy:  all rows                                       0.16 GB
```

Names (`<stamp>` is the run's start time in UTC, e.g. `20261119t101500z`):

```
dit_exp_<experiment>_outage_messages_positions_20191231_20210101_<stamp>
dit_exp_<experiment>_outage_segs_activity_all_<stamp>
```

`--reuse-pin <stamp>` reads these again. It needs the same
`--experiment-id`, `--start`, `--end`, `--n-hours-before` and source
table names, since all of them are in the names. The outage dates and
the recovery buffer may differ.

## One job, `raw_gaps.py` (2026-11-27, pipe-gaps v0.17.1)

Both workflows run every pipe-gaps job through `raw_gaps.py`: the
namespace (`make_config`), the CLI argv (`cfg_to_cli_flags`), the
in-process pipeline (`build_pipeline_for`) and the runner dispatch
(`run_pipeline`). Its module docstring records what was read at v0.17.1.

### Rules for workflow authors

1. **The namespace's pipeline attributes are `RawGapsConfig` fields by
   name.** Anything only the runner reads goes in `RUNNER_ONLY_ATTRS`:
   `RawGapsConfig.from_namespace` is a frozen dataclass built from
   `vars(ns)`, and a stray attribute crashes it.
2. **Labels go in `cfg.labels` (a dict), never in `unknown_parsed_args`.**
   gfw-common's `PipelineFactory` passes `labels=config.labels` and spreads
   `unknown_parsed_args` into the same call.
3. **Compare the view, record both.** `bq_out_gaps` is the latest-state
   view; the rows are in `raw_gaps.versioned_table(view)`. A run-cache row
   lists the view first (what a hit returns) and the table after it
   (`raw_gaps.output_tables`), so `cancel_run` drops both.
4. **The open-gap hand-over is the job's own versioned table.** Every job
   of a mode or of the staged outage path writes to one view, so each job
   reads the open gaps the earlier jobs left. Giving jobs of one chain
   different `bq_out_gaps` would break the hand-over silently.
5. **An edit of `raw_gaps.py` changes both workflows' cache keys**
   (`raw_gaps.workflow_sha1` hashes the workflow file and this module).
6. **Re-read pipe-gaps when the default worker image moves**, and run
   `tests/test_pipe_gaps_raw_gaps.py` in a venv with that version
   installed: its tests marked `real_pipe_gaps` build the real config,
   parser and pipeline offline and skip everywhere else.
