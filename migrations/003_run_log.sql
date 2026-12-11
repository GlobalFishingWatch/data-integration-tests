-- Migration 003: the run log (owner request 2026-12-11).
-- See docs/run-log.md for the design and example queries; the code is
-- src/dit/runlog.py and src/dit/dataflow_jobs.py.
--
-- Apply once, as a user who may create tables in tech_great_expectations:
--   bq query --use_legacy_sql=false --project_id=world-fishing-827 \
--       < migrations/003_run_log.sql
--
-- Idempotent (CREATE TABLE IF NOT EXISTS). Until it is applied, runs go on as
-- before: the first write to a missing table fails, is logged once as a
-- warning, and the run log stays off for the rest of that run.
--
-- Two append-only tables, joined by invocation_id (one `dit run`). Rows are
-- written by streaming inserts and never updated. A row resent after a
-- transient failure keeps its insert id (row_id), but BigQuery deduplicates on
-- it for about a minute only, best effort: queries take one row per row_id. A few typed columns for
-- common queries; everything else in the JSON columns `config` and `details`,
-- so most additions need no migration. The writer passes
-- ignore_unknown_values, so code may write a new field before its column
-- exists; add the column here (ALTER TABLE ... ADD COLUMN IF NOT EXISTS) to
-- keep it. Never drop or rename a column in the release that adds it.
--
-- No expiry: a run writes a few kilobytes (about 10 rows plus one per
-- Dataflow job), so years of runs stay in the megabytes. Partitioned by day
-- of event_time.

CREATE TABLE IF NOT EXISTS `world-fishing-827.tech_great_expectations.dit_run_log` (
  invocation_id         STRING    NOT NULL OPTIONS(description = 'One `dit run`. Joins dit_run_units.'),
  row_id                STRING    OPTIONS(description = "The row's insert id. A resent row keeps it; BigQuery dedupes on it for about a minute only, so take one row per row_id."),
  event                 STRING    NOT NULL OPTIONS(description = 'started | run_context | finished | dataflow'),
  event_time            TIMESTAMP NOT NULL,
  parent_invocation_id  STRING    OPTIONS(description = 'The dit run that started this one, if any.'),
  workflow              STRING    OPTIONS(description = 'Path from workflows/, e.g. workflows/pipe_gaps/mode_equivalence.py'),
  pipeline              STRING,
  experiment_id         STRING,
  runtime               STRING    OPTIONS(description = 'cloud_build | local'),
  cloud_build_id        STRING,
  status                STRING    OPTIONS(description = 'finished: succeeded | failed | error | cancelled | interrupted'),
  exit_code             INT64,
  duration_s            FLOAT64,
  error_class           STRING,
  error_message         STRING,
  run_ids               ARRAY<STRING> OPTIONS(description = 'The dit_run_id label values (dit_runs.run_id).'),
  dit_commit            STRING,
  dit_ref               STRING,
  pipeline_commit       STRING,
  pipeline_ref          STRING,
  comparisons_identical INT64,
  comparisons_different INT64,
  comparisons_error     INT64,
  dataflow_jobs         INT64     OPTIONS(description = 'dataflow: jobs recorded in dit_run_units.'),
  argv                  ARRAY<STRING>,
  config                JSON      OPTIONS(description = 'finished: the parsed arguments as the workflow left them.'),
  details               JSON
)
PARTITION BY DATE(event_time)
CLUSTER BY workflow, invocation_id
OPTIONS (
  description = 'DIT run log, run level: one row per event of a `dit run`. See docs/run-log.md.'
);

CREATE TABLE IF NOT EXISTS `world-fishing-827.tech_great_expectations.dit_run_units` (
  invocation_id     STRING    NOT NULL OPTIONS(description = 'Joins dit_run_log.'),
  row_id            STRING    OPTIONS(description = "The row's insert id. A resent row keeps it; BigQuery dedupes on it for about a minute only, so take one row per row_id."),
  run_id            STRING    OPTIONS(description = 'The dit_run_id of the unit.'),
  event_time        TIMESTAMP NOT NULL,
  kind              STRING    NOT NULL OPTIONS(description = 'execution | comparison | dataflow_job'),
  workflow          STRING,
  unit              STRING    OPTIONS(description = 'Mode, variant or binding; "a vs b"; or the Dataflow job name.'),
  status            STRING    OPTIONS(description = 'execution: succeeded | failed | cached; comparison: identical | different | error; dataflow_job: the job state (done, failed, cancelled, ...)'),
  started_at        TIMESTAMP,
  finished_at       TIMESTAMP,
  duration_s        FLOAT64,
  output_tables     ARRAY<STRING>,
  table_a           STRING,
  table_b           STRING,
  verdict           STRING    OPTIONS(description = 'table-check verdict: PASS | FAIL'),
  rows_a            INT64,
  rows_b            INT64,
  rows_identical    INT64,
  rows_only_in_a    INT64,
  rows_only_in_b    INT64,
  rows_differing    INT64     OPTIONS(description = 'Rows in both with differences.'),
  job_id            STRING,
  region            STRING,
  machine_type      STRING,
  max_workers       INT64,
  peak_workers      INT64,
  vcpu_seconds      FLOAT64,
  memory_gb_seconds FLOAT64,
  pd_gb_seconds     FLOAT64,
  shuffle_gb        FLOAT64,
  details           JSON
)
PARTITION BY DATE(event_time)
CLUSTER BY kind, workflow, invocation_id
OPTIONS (
  description = 'DIT run log, unit level: executions, comparisons and Dataflow jobs of each `dit run`. See docs/run-log.md.'
);

-- row_id came after the first version of this file. CREATE TABLE IF NOT
-- EXISTS leaves a table from an earlier version as it is, so the column is
-- also added here; both statements are idempotent.
ALTER TABLE `world-fishing-827.tech_great_expectations.dit_run_log`
  ADD COLUMN IF NOT EXISTS row_id STRING OPTIONS(description = "The row's insert id. A resent row keeps it; BigQuery dedupes on it for about a minute only, so take one row per row_id.");

ALTER TABLE `world-fishing-827.tech_great_expectations.dit_run_units`
  ADD COLUMN IF NOT EXISTS row_id STRING OPTIONS(description = "The row's insert id. A resent row keeps it; BigQuery dedupes on it for about a minute only, so take one row per row_id.");
