# Run log (`tech_great_expectations.dit_run_log`, `dit_run_units`)

**Status:** built 2026-12-11 (owner request of the same day). Not yet run in Cloud Build; the two tables are created by `migrations/003_run_log.sql`, which the owner applies once. Code: `src/dit/runlog.py`, `src/dit/dataflow_jobs.py`.

Every `dit run` is recorded in BigQuery, for debugging, analysis and profiling: its whole configuration, how it ran, and what it found. Recording never changes a run: it never fails a run and never replaces its error. When it works it costs about a second per row written, up to 10 s before the workflow starts (in practice well under 2 s), and the Dataflow collection at the end (seconds; at most `DIT_RUN_LOG_DATAFLOW_SECONDS`: 120 s in Cloud Build, 30 s elsewhere). When BigQuery is unreachable it costs at most about a minute per table over the whole run, and a short outage loses no row.

**Merge gate.** The Cloud Build smoke test at the end of this page, run after the migration is applied, gates the merge of the pull request that adds the log.

## Contents

1. [Two tables](#two-tables)
2. [What is captured where](#what-is-captured-where)
3. [What each workflow records](#what-each-workflow-records)
4. [Robustness](#robustness)
5. [Dataflow jobs](#dataflow-jobs)
6. [Not collected, and why](#not-collected-and-why)
7. [Queries](#queries)
8. [Checking it in Cloud Build](#checking-it-in-cloud-build)

## Two tables

Both are append-only and joined by `invocation_id`, one per `dit run`. A row is never updated: a run killed before its end still leaves its `started` row, and `dit runlog enrich` appends rows rather than changing any. The full column list, with descriptions, is in `migrations/003_run_log.sql`.

**`dit_run_log`**, one row per event of an invocation (`event`):

| event | When | What it holds |
|---|---|---|
| `started` | `dit run`, before the workflow loads | argv (secrets redacted), `runtime` (`cloud_build` or `local`), `cloud_build_id`, `dit_commit`, `dit_ref`, `pipeline_ref`, `pipeline_commit` as passed by `make dit-cloud`; `details`: the `DIT_*` environment (including the build's substitutions), Python and package versions (Beam, table-check, the pipeline), `git` of the DIT checkout and of the working directory (commit, branch, `git describe --tags --always --dirty`, dirty flag, remote URL without credentials) |
| `run_context` | each `dit.workflow.resolve_run_context` | the run id (`run_ids`), the pipeline, its commit; `details`: the whole run context (reviewed or not, snapshot parent, worker image and digest, DIT commit) and the runner |
| `finished` | `dit run`, after the workflow ends, however it ends | `status`, `exit_code`, `duration_s`, `error_class`, `error_message`, `run_ids`, `experiment_id`, counts of comparisons (`comparisons_identical`, `_different`, `_error`); `config`: the parsed arguments as the workflow left them; `details`: unit counts, the traceback of an uncaught exception, the stop reason, `runlog.note` values |
| `dataflow` | after the Dataflow jobs are collected | `dataflow_jobs` (how many rows were written to `dit_run_units`); `details`: jobs listed and read, `complete`, problems, seconds, region, `collected_by` (`dit run` or `enrich`) |

`status` of a `finished` row: `succeeded` (exit code 0), `failed` (another exit code: a comparison differed, a refusal, an argument error), `error` (an uncaught exception), `cancelled` (SIGTERM), `interrupted` (Ctrl-C).

**`dit_run_units`**, one row per unit (`kind`):

| kind | Written by | `unit` | `status` | Typed columns |
|---|---|---|---|---|
| `execution` | `dit.workflow.run_with_cache`, `dit.workflow.outputs_expire` | the mode, variant or binding | `succeeded`, `failed`, `cached` | `output_tables`, times; `details`: cache outcome (`hit`, `miss`, `stale`, `bypass`), cache key, the cached run id, the error |
| `comparison` | `dit.compare.compare_tables` | `<table a> vs <table b>` (table names) | `identical`, `different`, `error` (no summary, or table-check could not start: the error is in `details`) | `table_a`, `table_b`, `verdict`, `rows_a`, `rows_b`, `rows_identical`, `rows_only_in_a`, `rows_only_in_b`, `rows_differing`; `details`: keys, `exact`, tolerances, table-check's exit code and its whole JSON summary (per-column counts and statistics, duplicate keys, schema drift; `sample_rows` left out) |
| `dataflow_job` | the end of `dit run`, `dit runlog enrich` | the job name | the job state (`done`, `failed`, `cancelled`, ...) | `job_id`, `region`, `machine_type`, `max_workers`, `peak_workers`, `vcpu_seconds`, `memory_gb_seconds`, `pd_gb_seconds`, `shuffle_gb`, `started_at` (creation), `finished_at`, `duration_s`; `details`: labels (`dit_mode`, `step`, `dit_slice_start`, ...), disk, initial workers, worker image, SDK version, all resource totals, worker pool start and stop (`startup_s`), per-step spans, per-stage timings, error messages |

Typed columns serve the common queries; everything else is in JSON (`config`, `details`), so most additions need no migration. Every row of both tables also holds `row_id`, its insert id: a row resent after a transient failure may appear twice, and queries take one row per `row_id` (see Robustness). The writer passes `ignore_unknown_values`, so code may write a field before its column exists; add the column to the migration to keep it.

No expiry: a run writes a few kilobytes (about ten rows plus one of about 12 KB per Dataflow job), so years of runs stay in the megabytes.

## What is captured where

| Where | What | Workflow edits |
|---|---|---|
| `dit run` (`src/dit/cli.py`) | `runlog.start` before the workflow loads; `runlog.finish` in a `finally`, with the result or the exception; the exception is re-raised unchanged and the exit code is the workflow's | none |
| `dit run` wraps the workflow module's `parse_args` (`runlog.capture_parse_args`) | the namespace it returns (or namespace and extra argv, for the cross-version wrappers), kept by reference, so the `finished` row shows it as the workflow left it: sources and dates filled from the cohort, worker caps, vCPU budget plan, the run context, source versions, pin names; and the module's `PIPELINE_NAME` | none |
| `dit.workflow.resolve_run_context` | a `run_context` row per run id | none |
| `dit.workflow.run_with_cache` | an `execution` row per mode or variant, with the cache outcome | none |
| `dit.workflow.outputs_expire` | an `execution` row per record of the workflows without the cache | none |
| `dit.compare.compare_tables` | a `comparison` row from table-check's JSON summary (the file it already writes with `--output-json`) | none |
| `runlog.note(key, value)` | anything else a workflow wants on its `finished` row (`details.notes`) | optional; no workflow uses it yet |

A process started by a `dit run` without going through `dit run` (the cross-version wrappers run each binding as `python <workflow>.py`) inherits `DIT_INVOCATION_ID` and logs its run contexts and units under the parent's invocation ("attached"). It also appends its run ids to a file named by `DIT_RUN_LOG_RUN_IDS_FILE`, so the parent's Dataflow collection finds its jobs. A `dit run` started by another `dit run` gets an invocation of its own, with `parent_invocation_id`.

Configuration, in short: argv (`started`), the parsed and resolved arguments (`finished.config`: input tables, windows, modes and variants selected, worker settings), the DIT commit, ref and `describe`, the pipeline commit and ref, images and digests (`run_context`), the Cloud Build id and the build's substitutions (`started.details.env`: `DIT_BUILD_WORKFLOW`, `DIT_BUILD_PIPELINE`, `DIT_BUILD_ARGS`, `DIT_BUILD_REF`, `DIT_BUILD_DIT_REF`, `DIT_BUILD_BEAM_VERSION`, `DIT_BUILD_DITBOX_IMAGE`, passed by `cloudbuild-dit.yaml`).

**Never recorded.** Credentials. The environment is an allowlist (`DIT_*` and `BUILD_ID`). Any key, flag or attribute whose name looks like a secret (`token`, `secret`, `passw`, `credential(s)`, `private`, `ssh`, `oauth`, `api_key`, `access_key`, `account_key`, `key_file`, and `auth`, `authorization` or `key` as words of their own: `key`, `ssh_key`, `private_key`, but not `cache_key` or `compare_keys`) has its value replaced by `<redacted>`, in the environment, argv (also the build's `DIT_BUILD_ARGS`, which is argv in one string) and the parsed arguments. Values are not scanned for secrets, but every recorded string loses a URL's user information (`https://user:token@host` becomes `https://host`). The home directory is written as `~`, and email addresses as `<email>`, except service accounts' and `git@` remotes (Google API errors name the caller's account). Of the working directory only its last component is kept; `started.details` also holds the process id.

**Recorded as given:** values that are work artifacts, even when they hold a person's name: a personal scratch dataset (`--dest-dataset`, `DIT_DEST_DATASET`), branch and ref names, experiment ids, table names. No host name or account email is recorded.

## What each workflow records

Every workflow gets its `started` and `finished` rows, with argv and its parsed arguments. Beyond that:

| Workflow | `run_context` | `execution` | `comparison` | `dataflow_job` |
|---|---|---|---|---|
| `pipe_gaps/mode_equivalence.py`, `outage_recovery.py` | yes | per mode or stage (run cache) | yes | yes (`dit_run_id` on every job) |
| `port_visits/ais.py` | yes | per variant (run cache) | yes, visits and state | yes |
| `port_visits/cross_version_ais.py` | from each binding (attached) | from each binding | yes, its own diffs and the bindings' | each binding's jobs |
| `pipe_segment/ais.py` | yes | per variant (`outputs_expire`) | yes | yes |
| `pipe_segment/segment_vessel_daily.py` | yes | per variant (run cache) | yes | none: no Dataflow job (its BigQuery jobs carry `dit_run_id`; see the join below) |
| `pipe_segment/identity_match_key.py` | per binding | per binding (`outputs_expire`) | yes | none: its jobs carry no `dit_run_id` label |
| `encounters/ais.py`, `encounters/vms.py` | yes | per mode (`outputs_expire`) | yes | yes |
| `pipe_events/fishing.py` | yes | per mode (`outputs_expire`) | yes | none: no Dataflow job |
| `pipe_events/cross_version_fishing.py` | from each binding (attached) | from each binding | yes | none |
| `composer_drift.py` and the drift specs | no | no | no | no |
| a `--dry-run` | no (it returns before `resolve_run_context`), except one per binding of `identity_match_key.py` | no | no | no |

No workflow file was changed for this.

## Robustness

- **Best effort everywhere.** Every function in `dit.runlog` catches its own errors (`Exception`) and logs a warning. `SystemExit` and `KeyboardInterrupt` (a second signal) are left alone.
- **Streaming inserts, not DML.** A row needs no query job (so it adds nothing to the BigQuery job metadata view), lands in about a second, and the 90-minute streaming buffer does not matter for rows that are never updated. `dit_runs` keeps DML because `cancel_run` updates it.
- **Bounded writes.** Each insert has a total deadline of 15 s: it runs in a daemon thread, abandoned at the deadline (the client's own timeout bounds each read, not the call). Writes are synchronous, on the thread that records (a parallel run's threads write their own rows); a healthy insert takes about a second. A single background writer thread was considered and left out: it adds a queue to drain at exit and on SIGTERM, for little gain over the rules below.
- **Requests within the streaming limits.** At most 100 rows and about 5 MB of JSON per request. BigQuery's limits (quotas page, "Streaming inserts > System limits", read 2026-12-11): 10 MB per HTTP request and per row, at most 50,000 rows per request with 500 recommended; the request is translated into an internal structure with its own limit, which "if you keep your HTTP requests to 10 MB or less" is unlikely to be hit. Half the request limit leaves room for that.
- **A bad row costs only itself.** Requests go with `skip_invalid_rows`, so a request's valid rows land even when one is rejected. A row rejected as `invalid` (a type, a missing required field, a malformed JSON value, a row too large) is dropped and logged at error level as `RUN LOG ROW REJECTED by <table>, dropped`, with the API's reason and the row's event or kind. Only two writes in a row with invalid rows switch the table off (then every row of that shape is rejected: a schema mismatch); a write counts once however many requests a backlog was split into, and a clean write in between resets the count. An error the writer cannot read (no usable row index, or no usable reason) drops nothing and counts nothing as landed: the rows it may concern are kept for the retry, with a warning.
- **Permanent and transient failures.** A permanent HTTP failure switches the table off for the rest of the process, with one message at error level (`RUN LOG: cannot write`): 400, 401, 403 or 404 (bad request, no credentials, no permission, no table), or no credentials at all. Anything else is transient (a timeout, a 5xx, a 429, a dropped connection, rows failing as `backendError`): the rows are kept (at most 500 per table; older ones beyond that are dropped with a warning naming how many), the table cools off for 60 s (a later request of the same write that goes through does not end it), and the next write after that sends the kept rows with its own. After 60 s spent in failed writes since the last write that landed, the table is switched off too: the budget bounds consecutive trouble, so short blips hours apart never add up. A transient failure of the `started` row therefore loses nothing and does not stop the Dataflow collection. The end of the run tries the run log and the held unit rows once more regardless of the cool-off, and after the collection sends what is still held, unless the table has just failed again; rows left over are named in a warning.
- **Duplicates are possible.** A resent row keeps its insert id, but BigQuery deduplicates on it "for up to one minute", best effort (streaming docs, read 2026-12-11), and the retry comes after a 60-second cool-off. So every row also carries its insert id as `row_id`, and the queries below take one row per `row_id` (or per invocation for run-level events).
- **Bounded start.** Before the workflow starts, the environment facts (git, package versions) get 5 s in all (each git call 2 s) and the `started` insert 5 s; a row that does not land is kept and sent with the next write.
- **The Dataflow collection has a deadline**: `DIT_RUN_LOG_DATAFLOW_SECONDS`, default 120 s in Cloud Build (`BUILD_ID` set) and 30 s elsewhere, where the wait at the end of a run is felt more; 0 skips it. Every HTTP call has a total deadline (20 s, and never past the budget) and runs in a daemon thread; the workers are daemon threads; so neither the run nor the interpreter's exit waits for a hung call. A page of the job list that gets no answer within its 20 s is tried once more; a second miss is reported as such in the `dataflow` row, apart from the budget running out (`list: out of time`). What it did not reach is reported in the `dataflow` row (`complete=false`) and can be collected later with `dit runlog enrich`. It is skipped when either table has been switched off in this process (before the migration is applied, for one), and while the unit table cools off after a write that just failed (the end of the run retries it first): its rows would go nowhere, or only pile up. The `dataflow` row then says so.
- **On SIGTERM** the handler cancels the jobs first (unchanged). While a stop is requested (SIGTERM, or a failed variant of `pipe_segment/ais.py`), unit rows are not written but kept: the blocks unwinding through `outputs_expire` would otherwise spend the grace period on them. `finish` then writes the `finished` row (`status=cancelled`, with a `dataflow` row saying the collection was skipped) first, the kept unit rows second, and nothing else. A row may still be lost if Cloud Build kills the process before those writes end (its grace period was not measured). A child process (attached) has no finish of its own, so it writes its rows at once.
- **Off** when no `dit run` started it (tests, a workflow called directly, `pytest`), for `--help`, and with `DIT_NO_RUN_LOG` set. `tests/conftest.py` replaces the writer and the Dataflow session for every test.
- **No new IAM.** Writing needs `bigquery.tables.updateData` on `tech_great_expectations` (the DML insert into `dit_runs` needs the same); reading Dataflow needs `dataflow.jobs.list`, `dataflow.jobs.get`, `dataflow.messages.list` and `dataflow.metrics.get`, which come with the role that submits jobs. That `automated-testing@` has each of them is inferred, not checked: a denied call shows as a warning or a problem in the `dataflow` row.
- **Laptop.** Writes use the operator's Application Default Credentials (`gcloud auth application-default login`), as the BigQuery client does today; gcloud's `auth/impersonate_service_account` setting does not apply to them.

## Dataflow jobs

At the end of a run with at least one run id and a Dataflow runner (not `docker` or `DirectRunner`), `dit.dataflow_jobs.collect` reads the run's jobs from the Dataflow API, read only:

1. **Find them.** Dataflow's list call does not return labels: checked on 2026-12-11 against `projects.locations.jobs.list` with every `view`. So a filter on a label, as in `gcloud dataflow jobs list --filter=labels.dit_run_id=...`, matches nothing (also checked, with gcloud 594.0.1, on a run whose jobs carry the label). The collection lists the region's jobs created in the run's window (from 5 minutes before its start to 5 minutes after its end) whose name starts with `dit-`, reads each (`jobs.get`, which returns labels) and keeps those whose `dit_run_id` is one of the run's ids. The region is the run's `--dataflow-region`, else `DIT_DATAFLOW_REGION`, else `us-central1`.

   **List order.** The REST reference of `projects.locations.jobs.list` says nothing about the order of the jobs (read 2026-12-11; it only says `pageSize` is capped by "an unspecified server-defined limit"). Observed the same day, read only, 10 pages of 100 jobs of `world-fishing-827` in `us-central1` (2026-11-23 to 2026-12-11; production's and DIT's jobs, all terminated at the time): newest first by `createTime`, with 28 inversions in 1,000 jobs, all under 0.8 s, one of them across a page boundary (page 3 began 0.35 s after page 2 ended). The evidence covers terminated jobs only: where running jobs fall in the order is unverified, which matters for `dit runlog enrich` on a run that is still going, and for a run's last jobs still being torn down when it ends. So the listing does not stop at the first page older than the window: it stops only after two pages in a row whose newest job is more than an hour older than the window, at the last page, after 50 pages, or at the deadline. About 100 jobs a day were created in the project then, so a day-long run lists about three pages more than it needs.
2. **Read them.** Per job, four GETs, each optional: the job (`view=JOB_VIEW_DESCRIPTION`: state, times, labels, worker pool, SDK version, stage names), its metrics (the job-level totals: vCPU seconds, memory MB-seconds, persistent disk GB-seconds, shuffle GB; final once the job is done), its execution details (each fused stage's start and end) and its messages at error level (autoscaling events, so the worker pool's start and stop and the peak number of workers, and the error messages). Eight jobs at a time.

Measured from a laptop on 2026-12-11, against the six jobs of one past run (`pipe_segment/ais.py`, 2026-12-10) in a 70-minute window: 400 jobs listed (with the stop rule above), 12 candidates read, 6 kept, 5.5 s in all, about 12 KB of row per job.

`dit runlog enrich <invocation_id>` collects again and appends the rows (`collected_by='enrich'`): for a run whose collection was cut short, cancelled, or killed. It reads the run ids, window and region from the run log (one small query, capped at 1 GB) unless `--run-id` and `--since` are given. Queries take each job's latest row (see below). Dataflow keeps job details for about 30 days (not checked here), so enrich soon.

## Not collected, and why

- **CPU and memory over time, worker counts over time** (Cloud Monitoring `timeSeries`). It needs another API and permission (`monitoring.timeSeries.list`, not checked for `automated-testing@`), one query per job and metric, aggregation choices, and its data ages out after six weeks. The job metrics above give what profiling and cost mostly need (vCPU, memory and disk totals, shuffle), and the autoscaling events give the peak number of workers. Recommended only if a question needs it: the console's job page shows the graphs, and `gcloud monitoring` can read them by job id from `dit_run_units`.
- **Per-stage element counts** (`jobs/<id>/metrics` per step). Large (560 KB uncompressed for a 4-minute job), and unreliable while a stage runs. The per-stage timings are kept; counts can be read later by job id.
- **GitHub pull requests.** Not cheap and robust from inside a build: the ditbox has no `gh`, the unauthenticated GitHub API allows 60 calls an hour per address, and a commit may belong to several pull requests or none. The commits and refs are recorded; a pull request is one call away: `gh api repos/GlobalFishingWatch/<repo>/commits/<sha>/pulls --jq '.[].number'`.
- **DIT's own BigQuery jobs by run** (pins, table-check's queries, the cache's DML). They carry no `dit_run_id` label, so the join with the job metadata view below does not find them. Adding labels to DIT's own query jobs is a small follow-up; for table-check it is an upstream ask (a `--labels` option in `table_identical_checks`).
- **BigQuery bytes and slots per query.** Already in `world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries` (about 6 hours behind); join on the label instead of copying.

## Queries

The tables are partitioned by day of `event_time`: filter on it. A run's rows are written within its duration plus a few minutes. A row resent after a transient failure may appear twice (BigQuery's deduplication on insert ids lasts about a minute, best effort), so the queries take one row per `row_id`, or one `finished` row per invocation.

**The last five runs of each workflow:**

```sql
WITH finished AS (
  SELECT *
  FROM `world-fishing-827.tech_great_expectations.dit_run_log`
  WHERE event = 'finished'
    AND DATE(event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY invocation_id ORDER BY event_time DESC) = 1
)
SELECT workflow, event_time, invocation_id, status, exit_code,
  ROUND(duration_s / 60, 1) AS minutes, cloud_build_id, experiment_id,
  comparisons_identical, comparisons_different, comparisons_error
FROM finished
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY workflow ORDER BY event_time DESC) <= 5
ORDER BY workflow, event_time DESC
```

**Failures, errors and cancellations of the last 30 days:**

```sql
SELECT event_time, workflow, invocation_id, status, exit_code, error_class, error_message,
  cloud_build_id, JSON_VALUE(details, '$.stop_reason') AS stop_reason
FROM `world-fishing-827.tech_great_expectations.dit_run_log`
WHERE event = 'finished' AND status != 'succeeded'
  AND DATE(event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
QUALIFY ROW_NUMBER() OVER (PARTITION BY invocation_id ORDER BY event_time DESC) = 1
ORDER BY event_time DESC
```

**Runs that started and never finished** (killed: Cloud Build timeout, lost machine):

```sql
SELECT s.event_time AS started, s.workflow, s.invocation_id, s.cloud_build_id, s.argv
FROM `world-fishing-827.tech_great_expectations.dit_run_log` AS s
LEFT JOIN `world-fishing-827.tech_great_expectations.dit_run_log` AS f
  ON f.invocation_id = s.invocation_id AND f.event = 'finished'
  AND DATE(f.event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 32 DAY)
WHERE s.event = 'started'
  AND DATE(s.event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
  AND s.event_time < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 25 HOUR)
  AND f.invocation_id IS NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY s.invocation_id ORDER BY s.event_time) = 1
ORDER BY started DESC
```

**One invocation, everything** (replace the id and the day):

```sql
(SELECT event_time, 'run' AS level, event AS what, status, duration_s,
   CAST(NULL AS STRING) AS unit
 FROM `world-fishing-827.tech_great_expectations.dit_run_log`
 WHERE invocation_id = 'abcdef123456' AND DATE(event_time) = '2026-12-11'
 QUALIFY ROW_NUMBER() OVER (PARTITION BY row_id ORDER BY event_time) = 1)
UNION ALL
(SELECT event_time, 'unit' AS level, kind AS what, status, duration_s, unit
 FROM `world-fishing-827.tech_great_expectations.dit_run_units`
 WHERE invocation_id = 'abcdef123456' AND DATE(event_time) = '2026-12-11'
 QUALIFY ROW_NUMBER() OVER (PARTITION BY row_id ORDER BY event_time) = 1)
ORDER BY event_time
```

**The configuration of a run:** `config` of its `finished` row, e.g. `JSON_VALUE(config, '$.cohort')`, `JSON_QUERY(config, '$.modes')`, `JSON_VALUE(config, '$.source_messages')`, `JSON_VALUE(config, '$.run_context.worker_image_digest')`.

**Comparisons that differed, with table-check's counts:**

```sql
SELECT u.event_time, u.workflow, u.invocation_id, u.unit, u.verdict, u.rows_a, u.rows_b,
  u.rows_only_in_a, u.rows_only_in_b, u.rows_differing,
  JSON_QUERY(u.details, '$.summary.failing_columns') AS failing_columns
FROM `world-fishing-827.tech_great_expectations.dit_run_units` AS u
WHERE u.kind = 'comparison' AND u.status != 'identical'
  AND DATE(u.event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
QUALIFY ROW_NUMBER() OVER (PARTITION BY u.row_id ORDER BY u.event_time) = 1
ORDER BY u.event_time DESC
```

**Dataflow durations and resources per workflow and mode** (each job's latest row: `enrich` may add one, and a resent row may appear twice):

```sql
WITH jobs AS (
  SELECT workflow, job_id, duration_s, vcpu_seconds, memory_gb_seconds, peak_workers,
    machine_type, JSON_VALUE(details, '$.labels.dit_mode') AS mode,
    SAFE_CAST(JSON_VALUE(details, '$.worker_pool.startup_s') AS FLOAT64) AS startup_s
  FROM `world-fishing-827.tech_great_expectations.dit_run_units`
  WHERE kind = 'dataflow_job'
    AND DATE(event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY event_time DESC) = 1
)
SELECT workflow, mode, machine_type, COUNT(*) AS jobs,
  ROUND(AVG(duration_s) / 60, 1) AS avg_minutes,
  ROUND(AVG(startup_s), 0) AS avg_startup_s,
  MAX(peak_workers) AS max_peak_workers,
  ROUND(SUM(vcpu_seconds) / 3600, 1) AS vcpu_hours,
  ROUND(SUM(memory_gb_seconds) / 3600, 1) AS memory_gb_hours
FROM jobs
GROUP BY workflow, mode, machine_type
ORDER BY workflow, mode, machine_type
```

**Execution time per mode or variant** (the workflow-side view, cache hits included):

```sql
WITH executions AS (
  SELECT workflow, unit, status, duration_s
  FROM `world-fishing-827.tech_great_expectations.dit_run_units`
  WHERE kind = 'execution'
    AND DATE(event_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY row_id ORDER BY event_time) = 1
)
SELECT workflow, unit, status, COUNT(*) AS runs, ROUND(AVG(duration_s) / 60, 1) AS avg_minutes
FROM executions
GROUP BY workflow, unit, status
ORDER BY workflow, unit, status
```

**BigQuery jobs of a run, from the job metadata view** (about 6 hours behind; filter on its `date`). The view's `labels` hold `dit_run_id` for the jobs a pipeline labels: pipe-gaps v0.17.1 labels its reads with DIT's labels (`read_from_bigquery_kwargs`, read at the tag), and `segment_vessel_daily.py` labels its query jobs. Whether pipe-anchorages, encounters and pipe-segment's Beam reads pass the Dataflow labels on to their BigQuery jobs was not checked; DIT's own jobs carry no label (see above). The view's part of this query, over two days, reads about 6 MB (dry run, 2026-12-11).

```sql
WITH runs AS (
  SELECT invocation_id, workflow, run_id
  FROM `world-fishing-827.tech_great_expectations.dit_run_log`
  CROSS JOIN UNNEST(run_ids) AS run_id
  WHERE event = 'finished' AND DATE(event_time) = '2026-12-11'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY invocation_id, run_id ORDER BY event_time) = 1
)
SELECT runs.workflow, runs.invocation_id, q.statement_type, COUNT(*) AS jobs,
  ROUND(SUM(q.total_bytes_billed) / 1e9, 2) AS gb_billed,
  ROUND(SUM(q.total_slot_ms) / 3.6e6, 2) AS slot_hours
FROM `world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries` AS q
CROSS JOIN UNNEST(q.labels) AS label
INNER JOIN runs ON label.key = 'dit_run_id' AND label.value = runs.run_id
WHERE q.date BETWEEN '2026-12-11' AND '2026-12-12'
GROUP BY runs.workflow, runs.invocation_id, q.statement_type
ORDER BY runs.workflow, runs.invocation_id, q.statement_type
```

**The run cache rows of a run** (`dit_runs.run_id` is one of `run_ids`):

```sql
WITH runs AS (
  SELECT invocation_id, run_id
  FROM `world-fishing-827.tech_great_expectations.dit_run_log`
  CROSS JOIN UNNEST(run_ids) AS run_id
  WHERE event = 'finished' AND DATE(event_time) = '2026-12-11'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY invocation_id, run_id ORDER BY event_time) = 1
)
SELECT runs.invocation_id, c.run_id, c.cache_key, c.status, c.output_tables, c.expires_at
FROM runs
INNER JOIN `world-fishing-827.tech_great_expectations.dit_runs` AS c ON c.run_id = runs.run_id
WHERE DATE(c.started_at) BETWEEN '2026-12-10' AND '2026-12-12'
```

## Checking it in Cloud Build

**This smoke test gates the merge** of the pull request that adds the log: nothing of the log has run in Cloud Build before it. Apply the migration first (`migrations/003_run_log.sql`). Then, from the branch:

```bash
# A dry run: started and finished rows only.
make dit-cloud DIT_REF=feat/run-log PIPELINE=pipe-gaps \
    WORKFLOW=workflows/pipe_gaps/mode_equivalence.py ARGS="--dry-run --modes 1_bf"

# A small real run: run_context, execution, comparison and dataflow_job rows.
make dit-cloud DIT_REF=feat/run-log PIPELINE=pipe-gaps \
    WORKFLOW=workflows/pipe_gaps/mode_equivalence.py \
    ARGS="--cohort staging-2020 --start 2020-01-01 --end 2020-01-08 --modes 1_bf,2_bfd --no-cache"
```

What to check, for each build:

- `dit_run_log` has a `started` and a `finished` row with the build's id in `cloud_build_id` and `runtime = 'cloud_build'`; `started.details.env` holds the `DIT_BUILD_*` substitutions; `dit_ref = 'feat/run-log'`.
- `dit_runs.cloud_build_id` of the real run's rows is the build id (the bug fixed here).
- The real run: a `run_context` row; two `execution` rows (`cache = 'bypass'`); one `comparison` row with row counts; one `dataflow_job` row per job with `vcpu_seconds`, `peak_workers` and stages, and a `dataflow` row with `complete = true` and no problems. A problem naming HTTP 403 means `automated-testing@` lacks a Dataflow read permission.
- `config` and `details` landed as JSON objects, not as rejected rows or strings: for every row of both builds, `JSON_TYPE(details) = 'object'`, and `JSON_TYPE(config) = 'object'` on the `finished` rows (`config` is NULL elsewhere):

  ```sql
  SELECT event, JSON_TYPE(config) AS config_type, JSON_TYPE(details) AS details_type,
    JSON_VALUE(config, '$.cohort') AS cohort
  FROM `world-fishing-827.tech_great_expectations.dit_run_log`
  WHERE DATE(event_time) = CURRENT_DATE() AND cloud_build_id = '<build id>'
  ORDER BY event_time
  ```

- The build log has no `RUN LOG ROW REJECTED` and no `RUN LOG: cannot write` line (both are logged at error level when they happen, so a rejected insert cannot pass unnoticed), and no `run log:` warning. The run's duration is not noticeably longer than before (the collection's seconds are in the `dataflow` row).
