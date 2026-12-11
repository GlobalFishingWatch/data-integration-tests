# Migrate integration tests to a shared repo: `data_integration_tests`

## Context

Three GFW data pipelines (`pipe-gaps`, `pipe-events`, `anchorages_pipeline`) duplicate or lack the same kind of integration test. The pipe-gaps repo recently grew a Python-first mode-equivalence test (`tests/integration/mode_equivalence.py`, branch `testing/orchestration_equivalence_integration_tests`); pipe-events has a bash-only ancestor of the same idea; `anchorages_pipeline` has no integration tests, and a new port-visits feature needs them next.

Goal: a standalone repo at `/mnt/encrypted_data/git/data_integration_tests` that **first** absorbs the existing pipe-gaps test and extracts its reusable parts (Phase 1 — the refactor), **then** builds port-visits tests on top of those extracted parts (Phase 2 — the new pipeline consumer that validates the abstractions), **then** absorbs pipe-events (Phase 3).

This ordering — refactor first, new consumer second — is the conservative path. The pipe-gaps test is already working code; lifting it forces only mechanical extraction. Port visits then becomes the first real test of whether the extracted helpers (`Runner`, `Compare`) generalise. If they don't, we find out before pipe-events is in the picture.

User-confirmed decisions:
- Phase 2 (port visits) ships **both AIS and VMS** workflows — production runs both. (VMS deferred 2026-10-23, see § Phase 2.)
- The `--runner=local` Python-import path **is dropped** in the migrated repo. Docker (DirectRunner-in-container) replaces it.
- Pipeline docker images are **published on a registry**; workflows reference tagged images. Build-from-source is not the Phase 1 default.

## Status

This doc is the design record: architecture, decisions, API contracts and the scope of each phase. It does not track status. Since 2026-10-23 the single status source is [`README.md`](../README.md) § Roadmap (the phase table plus the operational list below it). The PR-trigger arc has its own sequencing plan, [`pr-triggers-2026-06.md`](pr-triggers-2026-06.md).

Per-commit history of plan-doc evolution lives in `CLAUDE.md` § Plan changelog. User-facing change log lives in `CHANGELOG.md`.

For DIT as it is today, explained for a newcomer, read [`framework.md`](framework.md) (concepts and building blocks), [`composer-drift.md`](composer-drift.md) (the drift check) and [`usage.md`](usage.md) (install modes and scenarios, moved out of the README on 2026-11-25). This doc keeps the reasoning behind the decisions; parts of it describe plans that were later changed, and say so where they do.

## Architecture: three-repo split

Integration-test infrastructure is distributed across three repos by ownership. Aligning subagents on this boundary is the single most important alignment step before code lands.

**Processing repos** (`pipe-gaps`, `anchorages_pipeline`, `pipe-events`) own pipeline business logic, the CLI surface, and docker image publishing. They do **not** own integration-test orchestration code (Phase 1 evicts pipe-gaps' existing test; Phase 3 does the same for pipe-events' bash). They MAY carry an in-repo workflow file that imports `dit` as a library — see decision 7 — but the canonical home for long-lived equivalence tests is `data_integration_tests/`.

**`composer-dags-production`** owns the production parameter source-of-truth (`dags/core/{ais,vms,...}/v3.py` and friends), DAG topology, and the shared abstractions in `gfw/common/config/*` and `gfw/pipes/v3/*` (`PipelineConfig`, `Dataset`, `<Step>Config`, etc.). `dit` consumes composer-dags as a *data source* via the Phase 4 sync — never as a code dependency. No `import gfw.…` from `dit`.

**`data_integration_tests`** (this repo) owns the runners (`dit.runners.{docker,dataflow}`), the comparison shim (`dit.compare`, wrapping `table-check`), BQ/date utilities (`dit.bq`, `dit.dates`), the CLI (`dit run …`), and — from Phase 5 onward — mode generators (`dit.modes.{backfill,daily_tail,…}`) and a mutation library (`dit.mutations.*`). Per-pipeline workflow files live in `workflows/<pipeline>/`.

**`table_identical_checks`** (the `table-check` CLI, separate repo) is the comparison primitive. `dit.compare` is a thin subprocess wrapper; comparison features (new tolerances, output formats, dimensional breakdowns) go upstream there, not into `dit.compare`.

## Decisions (recommended)

1. **SCD-2 vs `WRITE_TRUNCATE` mismatch** is absorbed by the `Compare` helper as kwargs (`keys=`, `view_suffix=`). pipe-gaps/pipe-events pass `view_suffix="_last_versions"` and SCD-2 keys; port visits passes `view_suffix=""` and `keys=["visit_id"]`. **The kwargs are designed in Phase 1, even though only the SCD-2 shape is exercised then.** Phase 2 exercises the truncate shape and validates the design.
2. **pipe-events porting deferred to Phase 3.** Bash → Python + adding comparisons is a from-scratch rewrite; it isn't blocking either of the first two phases.
3. **Source repos lose their integration test files.** Phase 1 replaces `pipe-gaps/tests/integration/mode_equivalence.py` with a shim. Phase 3 does the same for `pipe-events/integration_tests/staging-bf_bfd_bftruncate.sh`.
4. **Cross-version testing via docker tags** from day one. Each workflow declares an `--image-tag` parameter.
5. **Phase 1 keeps fishing events and port visits in mind.** The extracted helpers must be parameterised enough to serve all three consumers, even though Phase 1 only exercises pipe-gaps. Concrete parameterisation points: `Compare.keys/view_suffix`, `Runner.image_tag`, no module-level constants for SA/region/temp-bucket/subnetwork (constructor parameters).
6. **`dit` is a library first, CLI second.** All functionality is importable Python (`dit.runners.docker.run(...)`, `dit.compare.compare_tables(...)`, etc.). The CLI (`dit run <workflow>`) is one consumer; processing repos can also `import dit` directly from a pytest target.
7. **Workflow file location policy.** Canonical home is `data_integration_tests/workflows/<pipeline>/`. Processing repos MAY carry in-repo workflows that import `dit` as a library — appropriate for one-off spikes or feature-specific tests — but **the same workflow must never exist in both places.** Long-lived equivalence tests live in `dit`. PR-triggered CI works for either: a centralised workflow is invoked from the processing repo's CI as `pipx install data-integration-tests && dit run workflows/<pipeline>/<workflow>.py --image-tag pr-${PR}`.
8. **Per-pipeline config dataclasses stay in `composer-dags`.** `GapsConfig`, `DetectPortVisitsConfig`, `FishingEventsConfig`, etc. remain in `gfw/pipes/v3/*` for the foreseeable future. `dit` reads parameter values from `params.yaml` (synced via Phase 4 pull) and never imports the dataclasses. This decouples `dit`'s code dependencies from composer-dags' structure; if those configs ever migrate, `dit` switches from YAML to imports without restructuring workflows.
9. **`dit.compare` is a thin shim.** It wraps `table-check summary` via subprocess. Comparison features go upstream into `table_identical_checks`, not into `dit.compare`.

## Repo layout (Phase 1, concrete)

```
/mnt/encrypted_data/git/data_integration_tests/
├── README.md                          # how to run; SA/perms checklist; image-tag conventions
├── pyproject.toml                     # package: data-integration-tests, console: dit
├── requirements.txt                   # click, pyyaml, google-cloud-bigquery (framework-only; workflow deps come from Makefile targets)
├── requirements-dev.txt               # pytest, ruff
├── Makefile                           # install-pipe-gaps / install-port-visits / install-pipe-events / install-all
├── .envrc.example                     # direnv template; sets PROJECTS for the Makefile
├── src/
│   └── dit/
│       ├── __init__.py
│       ├── cli.py                     # `dit run <workflow-path>` (click)
│       ├── runners/
│       │   ├── __init__.py
│       │   ├── base.py                # Runner protocol: run(image_tag, args, env) -> int
│       │   ├── docker.py              # `docker run --rm <image> <cmd...>`; unique compose project per call
│       │   └── dataflow.py            # in-process orchestrator; lock-split submission/wait
│       ├── compare.py                 # compare_tables(a, b, *, keys, view_suffix="") -> int
│       ├── bq.py                      # drop_tables(prefix); query helpers (e.g. for restricted ssvids)
│       └── dates.py                   # daterange_inclusive
└── workflows/
    └── pipe_gaps/
        ├── README.md
        └── mode_equivalence.py        # 4 modes + auto-restrict; calls dit.runners + dit.compare
```

Phase 2 adds `workflows/port_visits/{ais.py,vms.py,params.yaml}`. Phase 3 adds `workflows/pipe_events/fishing.py`.

Workflows are **Python files, not YAML or DSL**. Pipeline configs are Python dataclasses already; jump-to-definition is preserved. `params.yaml` (Phase 2 onward) exists only to hold AIS-vs-VMS parameter deltas in a place a future cron job can re-sync from `composer-dags-production`.

## Public API contracts (Phase 1)

Subagents working on Phase 1 build to these signatures. Treat them as the contract; deviations require updating this section first (and a Plan-changelog entry in `CLAUDE.md`).

### `dit.runners.base`

```python
class Runner(Protocol):
    def run(self, args: list[str], *, env: dict | None = None, **kwargs) -> int: ...
```

### `dit.runners.docker`

```python
def run(
    image_tag: str,
    args: list[str],
    *,
    env: dict | None = None,
    project_name: str | None = None,    # docker compose -p; auto-uniquified if None
    build_from_source: bool = False,    # opt-in fallback for unpublished images
    entrypoint: str | None = None,      # overrides image's default ENTRYPOINT
    volumes: Sequence[str] = (),        # -v mount specs (e.g. "gcp:/root/.config")
    service: str = "dev",               # compose service on the build_from_source path
    output_prefix: str | None = None,   # label every output line (2026-12-10); None: inherited
) -> int:
```

`output_prefix` (2026-12-10, additive): when set, the container's stdout and stderr are merged and every line goes to the caller's stderr with the prefix in front, so containers run side by side can be told apart (`pipe_segment/ais.py` passes `[<variant>] `). `None` keeps the inherited output, byte-identical for every other caller.

Source: `pipe-gaps/tests/integration/mode_equivalence.py` lines 257–281 (`_run_docker`). Each invocation gets a unique compose project name to avoid network races. `entrypoint` lets workflows override the image's default (pipe-gaps passes `entrypoint="pipe-gaps"` because its dev image has no baked-in entrypoint; pipe-events passes `entrypoint="pipe"` to reach its Python CLI behind the image's `scripts/run` ENTRYPOINT).

`volumes` (Phase 3) threads `-v` mount specs through to BOTH the `docker run` (published) and `docker compose run` (build-from-source) paths. pipe-events authenticates to GCP via a docker **named volume** `gcp` mounted at `/root/.config` (created out-of-band with `docker volume create gcp` + `gcloud auth login`); its workflow passes `volumes=["gcp:/root/.config"]`. The default empty tuple keeps the Beam consumers (pipe-gaps, port-visits) byte-identical — no `-v` flags are emitted unless requested.

`service` (Phase 3) names the compose service used on the build-from-source path (`docker compose run <service>` + `docker compose build <service>`). Defaults to `"dev"` (the Beam consumers' service); pipe-events' compose service is named `"pipeline"`.

### `dit.runners.dataflow`

```python
def run(
    args: list[str],
    *,
    image_tag: str | None,
    service_account: str,
    region: str,
    temp_bucket: str,
    subnetwork: str,
    bq_temp_dataset: str,
    env: dict | None = None,
    pipeline_builder: Callable[[Mapping[str, Any]], Any],
    dag_factory_cls: type | None = None,
) -> int:
```

Source: `mode_equivalence.py` lines 286–399 (`_run_dataflow`). Submission and wait must be split via an internal lock (`_DATAFLOW_SUBMIT_LOCK`); the `_DagFactoryWithTempDataset` override that injects a pre-existing temp dataset must port across.

Two parameters were added during Track 3 to make the runner pipeline-agnostic without re-importing pipe-gaps internals:

* `pipeline_builder` -- required callable. Given the merged Beam options mapping, the workflow returns a built `gfw.common.beam.pipeline.Pipeline`-shaped object (exposes `_pre_hooks`, `_post_hooks`, `apply_dag()`, `.pipeline.run()`). The runner does the lock-split submit/wait around whatever pipeline the workflow built.
* `dag_factory_cls` -- optional DAG factory class. When `bq_temp_dataset` is set, the runner subclasses it to add `temp_dataset` to the keyword arguments of its BigQuery reads (the `_DagFactoryWithTempDataset` pattern, ported as a generic wrapper). Since 2026-11-27 (pipe-gaps v0.17.1) it overrides the factory's `read_from_bigquery_kwargs` property and refuses a factory without one; until then it overrode `read_from_bigquery_factory`. The wrapped class is forwarded to `pipeline_builder` via the `dag_factory_cls` key in the options mapping; workflows that don't need temp-dataset injection can omit it and ignore the key.

`env` is reserved for parity with the `Runner` protocol but logged-and-ignored: the dataflow runner is in-process so there is no subprocess to forward env to.

### `dit.compare`

```python
def compare_tables(
    table_a: str,
    table_b: str,
    *,
    keys: Sequence[str],
    view_suffix: str = "",
    ignore_columns: Sequence[str] = (),
    tolerance: dict[str, float] | None = None,
) -> int:
```

Returns 0 on identical, non-zero on diff. Shells out to `table-check summary --table-a=… --table-b=…`. `keys` and `view_suffix` are required parameters (not pipe-gaps-specific defaults) — Phase 2 will pass `keys=["visit_id"], view_suffix=""`.

### `dit.bq`

```python
def drop_tables(prefix: str, *, project: str = "world-fishing-827") -> None: ...
def query_for_restricted_ssvids(
    reference_table: str,
    *,
    mid: date,
    backfill_days_w: int,
    seed: int = 42,
    project: str = "world-fishing-827",
) -> list[str]: ...
def snapshot_table(
    source_table: str,
    dest_table: str,
    *,
    as_of: datetime | None = None,
    expiration: datetime | None = None,
    project: str = "world-fishing-827",
    if_not_exists: bool = False,
) -> None: ...
def snapshot_dataset(
    source_dataset: str,
    dest_dataset: str,
    *,
    tables: Sequence[str] | None = None,
    as_of: datetime | None = None,
    expiration: datetime | None = None,
    project: str = "world-fishing-827",
) -> list[str]: ...
```

`drop_tables` requires the prefix to include project and dataset (`<proj>.<dataset>.<stem>`); it lists the dataset and drops every table/view starting with `<stem>`.

`query_for_restricted_ssvids` ports `compute_restricted_ssvids` (lines ~540–640): queries the reference `_last_versions` view for triggering closed gaps, picks ~|G|/2 non-triggering ssvids so the complement contains every triggering ssvid. The source's `n_hours_before` argument is dropped — it was unused at the call site and the source code itself logged it as such.

`snapshot_table` emits `CREATE SNAPSHOT TABLE [IF NOT EXISTS] <dest> CLONE <src> [FOR SYSTEM_TIME AS OF …] [OPTIONS(expiration_timestamp=…)]`. Used for source-data pinning so cross-version pipeline runs compare against frozen inputs instead of drifting upstream tables.

`snapshot_dataset` snapshots every table in `source_dataset` (or just `tables` if specified) into an existing `dest_dataset`. Idempotent — skips tables already present in dest; raises if dest dataset is missing. Returns the fully-qualified ids of the snapshots it created.

**Superseded for source pinning (2026-10-22).** Snapshots fail twice over: BigQuery refuses a snapshot of a table in another organisation (production sources are in org `115316357079`, `world-fishing-827` in `433637338589`), and a snapshot with an expiration needs `bigquery.tables.deleteSnapshot`, which no DIT identity has on `tech_great_expectations`. `pin_source_into_experiment(source_table, *, experiment_id, role, pinned_at, window=None, expiration_days=7, max_bytes=10**12, dry_run=False, project=…) -> str` pins by copying instead: `CREATE TABLE <dest> LIKE <src> OPTIONS(…) AS SELECT * FROM <src> WHERE <predicate>`. The predicate is the window, or without one `TRUE`; for a source partitioned on a column it is ``(`col` IS NULL OR `col` IS NOT NULL)`` (`all_rows_predicate`, 2026-11-19), which also passes a required partition filter and excludes no row. `pin_view_into_experiment` uses the same rule. `LIKE` keeps the source's partitioning and clustering; labels, description and partition expiration are overridden. The copy is dry-run and refused above `max_bytes`, and the job carries the same `maximum_bytes_billed`. The name ends in `_<window|all>_<pin stamp>`; `pinned_source_fqn` recomputes it and `require_pinned_source` checks an earlier run's copy before reuse. Time travel was rejected as the pin: on a table modified inside its time-travel window, any `FOR SYSTEM_TIME AS OF` read loses partition pruning (a dry run of one day of prod `messages_positions` estimates 470.9 GB instead of 15.5 GB). Consumers: `workflows/port_visits/cross_version_ais.py` and, since 2026-11-19, `workflows/pipe_events/cross_version_fishing.py`.

**View sources (2026-11-19, PIPELINE-4705).** BigQuery refuses `LIKE` on a view, so `pin_source_into_experiment` reads the source's type and copies a view with a plain `CREATE TABLE <dest> [PARTITION BY …] OPTIONS(…) AS SELECT * FROM <view> WHERE <predicate>`. Everything else is as for a table: name, labels, description, expiration, dry-run cap, `maximum_bytes_billed`. A whole copy of a view has no partitioning or clustering. A windowed copy is partitioned by month on the window column (TIMESTAMP, DATE or DATETIME; anything else is refused), so date-filtered readers still prune.

**Output expiry (2026-12-03, owner decision).** `output_expiration_days(sizes, *, by_size=OUTPUT_EXPIRATION_BY_SIZE, default=DEFAULT_OUTPUT_EXPIRATION_DAYS) -> int` (pure: more than 1 TiB, 7 days; else 30) and `set_output_expiration(fqns, *, days=None, now=None, client=None, project=…, dataset=EXPIRY_DATASET) -> OutputExpiration`: one expiry for every output of a run record, chosen by its largest table (views not counted) or fixed by `days`, set with `update_table(table, ["expires"])`. Only names in `dataset` (`world-fishing-827.tech_great_expectations`) are touched; the rest are reported as `outside`. Each table on its own: missing (at the read or the update) skipped, a precondition failure retried once after a fresh read, any other error reported in `failed`. Workflows call it through `dit.workflow.expire_outputs` / `outputs_expire`, which make it best effort, and `run_with_cache` applies it before writing the row (`output_expiration_days=`). `derived_source_fqn(source_table, *, experiment_id, role, project=…) -> str` (pure) names what `derived_source_into_experiment` creates, so a run record can list a view before it exists (port visits' views of the last day, in their variant's record). Design and trade-offs: CLAUDE.md Plan changelog, 2026-12-03; behaviour: [`framework.md`](framework.md) § 6, "Output expiry".

### `dit.dates`

```python
def daterange_inclusive(start: date, end: date) -> Iterator[date]: ...
```

Lifted from `mode_equivalence._daterange_inclusive`.

### `dit.slices` (2026-11-24)

```python
Slice = tuple[date, date]  # first and last day of one job, both included
def days(first: date, last: date) -> tuple[date, ...]: ...
def by_day(start, end) / by_week(start, end) / by_month(start, end) -> tuple[Slice, ...]: ...
def by_chunks(start, end, n: int) -> tuple[Slice, ...]: ...
def explicit(pairs) -> tuple[Slice, ...]: ...
def parse_spec(text: str) -> SliceSpec: ...   # "day" | "week" | "month" | "<N>d" | JSON [[first, last], ...]
def plan(spec: SliceSpec, start: date, end: date) -> tuple[Slice, ...]: ...
def check_partition(slices, *, start: date, end: date) -> None: ...  # covers the window exactly once
def check_chain(slices, *, start: date, end: date) -> None: ...      # jobs in order: no gap, ends on end (2026-12-02)
```

Pure; inclusive dates. Weeks are calendar weeks (Monday to Sunday), months calendar months, both cut at the window's ends. Consumers: pipe-segment's `4_daily` and daily tails, port visits' daily tails and its `--slices`. `check_chain` (lifted from `workflows/pipe_segment/ais.py` on 2026-12-02, with port visits' incremental variants as the second consumer): the first job starts the window, every later job starts no later than the day after the last day written, the last ends the window. It is the reprocess contract of the incremental pipelines DIT drives (pipe-segment PR #227, pipe-anchorages PR #184).

Lifted at the same time, for the same reason: `dit.bq.nonempty_tables(fqns)` (free metadata reads) and `dit.bq.require_empty_tables(fqns, *, why, nonempty=None)` (refuses tables that already hold rows), and `dit.workflow.comparison_pairs(variants, compare)` with `COMPARE_REFERENCE` / `COMPARE_ALL_PAIRS`. The variant types and their parsing stay in each workflow (copied, not lifted): the second axis differs (segmenter, visits).

### `dit.cohorts` (2026-12-09)

```python
@dataclass(frozen=True)
class Cohort: name, description, tables: Mapping[role, fqn], first_day, last_day,
              window: tuple[date, date], frozen: bool, vessels: int
    def table(role) -> str: ...  # KeyError naming the roles it has
    def has(role) -> bool: ...
STAGING_2020, STAGING_DATALAKE; COHORTS: Mapping[str, Cohort]
def get(name) -> Cohort: ...                                   # SystemExit naming the known ones
def add_cohort_arg(parser, *, default: str) -> None: ...       # --cohort
def fill_sources(args, cohort, sources: Mapping[dest, role | {cohort: role}], *, flags=None) -> None: ...
def fill_dates(args, cohort, *, defaults_cohort, defaults, start="start", end="end",
               end_exclusive=False) -> None: ...                # renamed from default_cohort, 2026-12-10
def source_versions(fqns) -> dict[str, str] | None: ...       # None when every source is frozen (cohort table or DIT pin); best effort
def warn_if_sources_changed(versions) -> list[str]: ...       # best effort; never fails a run
```

The two AIS staging cohorts as named source sets, recommended by `docs/workflow-reconciliation-2026-06.md` § 4 (option 2) and built when the second staging cohort arrived (the staging datalake, one dataset per stage). A workflow's source and date flags default to `None`; after parsing it fills what is unset from the cohort (explicit flags win). On `defaults_cohort`, the cohort the workflow's own date defaults were chosen for (`staging-2020` for every workflow older than cohorts), those defaults stay; on another cohort the dates are the cohort's `window`. So `--cohort staging-2020` is the run a workflow had before cohorts existed, whichever its default cohort is (since 2026-12-10 the staging datalake for the pipe-gaps, port-visits, `pipe_segment/ais.py` and `encounters/ais.py` workflows; window 2025-05-01 to 2026-07-31). A cohort that is not `frozen` is pinned by copy, or read live with `source_versions` in the run-cache key and `warn_if_sources_changed` before comparing. Roles name tables, not pipeline inputs; a workflow whose input differs per cohort maps it per cohort (pipe-gaps: `messages_positions` on the 2020 cohort, `research_messages` on the datalake). VMS and AIS production are not cohorts (yet): their workflows keep their own flags.

### `dit.orchestration` (2026-11-24)

```python
@dataclass(frozen=True)
class StepOrchestration: step, command, parallel_slices, depends_on_previous_run, status, source, reason
@dataclass(frozen=True)
class PipelineOrchestration: pipeline, steps
def judge(declaration: StepOrchestration, outcome: str) -> Judgement: ...  # verdict, exit_code, warning, message
def outcome_of(*, slices_failed: bool, compare_rc: int | None) -> str: ...
def airflow_guidance(declaration) -> str: ...
```

See § "Orchestration capabilities" below.

### `dit.runlog` and `dit.dataflow_jobs` (2026-12-11)

```python
# dit.runlog -- every function best effort: never raises an Exception
RUN_LOG_TABLE, RUN_UNITS_TABLE      # tech_great_expectations.dit_run_log, dit_run_units
def start(workflow_path, argv) -> str | None: ...              # dit run; the invocation id
def capture_parse_args(module) -> None: ...                    # dit run; keeps the parsed namespace
def finish(*, result=None, error=None) -> None: ...            # dit run; finished row + Dataflow jobs
def note_run_context(ctx, *, pipeline=None, runner=None) -> None: ...   # resolve_run_context
def record_execution(unit, *, run_id, status, started_at, finished_at=None,
                     output_tables=(), error=None, details=None) -> None: ...  # run_with_cache, outputs_expire
def record_comparison(table_a, table_b, *, rc, summary, started_at, finished_at=None,
                      details=None) -> None: ...               # compare_tables
def note(key, value) -> None: ...                              # a workflow's own extras
def enrich(invocation, *, run_ids=(), region=None, since=None, until=None,
           budget_s=600.0) -> int: ...                         # dit runlog enrich
# dit.dataflow_jobs -- read only
def collect(run_ids, *, region, since, until=None, budget_s=120.0) -> Collection: ...  # never raises
```

**Decisions** (owner request of 2026-12-11; record of why in the Plan changelog of the same day, design and queries in [`run-log.md`](run-log.md)):

- **New tables, not wider `dit_runs`.** `dit_runs` is the cache and the cleanup registry, written only by the four workflows with a cache, one row per cached unit; giving it run-level rows or other units would change what a cache lookup and `cancel_run` read. Two new tables: run level (`dit_run_log`) and unit level (`dit_run_units`), joined by `invocation_id`; `dit_runs` joins through `run_ids`.
- **Append-only event rows, never updated.** A killed run keeps its `started` row; nothing conflicts; `enrich` appends.
- **Streaming inserts**, not DML: no query job per row (the job metadata view stays clean), about a second per write, and the streaming buffer does not matter without updates. `ignore_unknown_values`, so code may write a field before its column exists.
- **Typed columns for common queries, JSON for the rest** (`config`, `details`): most additions need no migration.
- **Capture centrally.** `dit run` (start, finish, the parsed arguments through a wrapper around the module's `parse_args`) and the shared library calls every workflow already makes (`resolve_run_context`, `run_with_cache`, `outputs_expire`, `compare_tables`). No workflow file changes; `note` exists for later needs.
- **Bounded and best effort.** A write timeout and a circuit breaker per table; a deadline on the Dataflow collection; skipped on SIGTERM.
- **Tables from a migration** (`migrations/003_run_log.sql`, applied by the owner), as `dit_runs`; runs do no DDL. Until it is applied the first write fails once and the log stays off for that run.
- **Dataflow from the API, not gcloud**, through `google-auth`'s `AuthorizedSession`: four small GETs per job, eight jobs at a time. Jobs are found by listing the window's `dit-` jobs and reading their labels, because the list call returns none.
- **Not collected**: Cloud Monitoring time series, per-stage element counts, GitHub pull requests (reasons in [`run-log.md`](run-log.md) § "Not collected").

### Workflow entry-point convention

A workflow file is a Python module with a `main(argv: Sequence[str] | None = None) -> int` entry point. `dit run <path>` discovers and invokes it; an in-repo workflow can call its own `main()` from a pytest fixture without going through the CLI. Since 2026-12-11 `dit run` also wraps a module-level `parse_args`, when there is one, to keep the namespace it returns for the run log (`dit.runlog.capture_parse_args`), and reads a module-level `PIPELINE_NAME`.

## Phase 1 — Refactor: pipe-gaps moves to the shared repo

**Status:** see README § Roadmap, row 1.

**Scope.** Stand up the new repo. Port `mode_equivalence.py` from `pipe-gaps/tests/integration/` to `data_integration_tests/workflows/pipe_gaps/`. Extract runners (`docker`, `dataflow`), `compare_tables`, and `_daterange_inclusive` into `dit/`. Drop `--runner=local`. Replace pipe-gaps' file with a shim. Verify the four-mode equivalence test produces output identical to a pre-move reference run.

The extracted helpers are **designed for three consumers from day one** even though only pipe-gaps exercises them in Phase 1:
- `dit.compare.compare_tables(a, b, *, keys, view_suffix="", ignore_columns=())` — `keys` and `view_suffix` are required parameters, not pipe-gaps-specific defaults. Phase 2 will pass `keys=["visit_id"], view_suffix=""` for port visits.
- `dit.runners.docker.run(image_tag, args, env=None, project_name=None)` — `image_tag` is required. Defaults to a published tag; no build-from-source baked in. Phase 2 will pass a different tag for port visits.
- `dit.runners.dataflow.run(image_tag=None, args, ..., service_account=None, region=None, temp_bucket=None, subnetwork=None, bq_temp_dataset=None)` — Dataflow knobs are constructor parameters, not module constants.

**Deliverables.**
- `pyproject.toml` declaring `data-integration-tests` package and `dit` console script.
- `src/dit/runners/docker.py` modeled on `mode_equivalence._run_docker` (lines 257–281). Uses published image tag; keeps the unique `-p <name>-<uuid>` per-invocation compose project to avoid network races. Exposes `--build-from-source` as an explicit override for local dev (fallback when an image isn't published yet).
- `src/dit/runners/dataflow.py` ported from `_run_dataflow` (lines 286–399). Lock-split submission/wait pattern preserved. SA/region/temp-bucket/subnetwork as parameters.
- `src/dit/compare.py` with `compare_tables(...)` function. Same `subprocess.run(["table-check", "summary", ...])` shape as `mode_equivalence.compare_tables` (lines 632–650), parameterised on `keys` and `view_suffix`.
- `src/dit/bq.py` with `drop_tables(prefix)` and `query_for_restricted_ssvids(...)` (ported from `compute_restricted_ssvids`).
- `src/dit/dates.py` with `daterange_inclusive(start, end)` lifted from `mode_equivalence._daterange_inclusive`.
- `workflows/pipe_gaps/mode_equivalence.py` — port of the existing 898-line file minus `_run_local` (dropped) and the runner/compare internals (now in `dit/`). Keeps the 4-mode logic (`execute_bf` / `execute_bfd` / `execute_bftruncate` / `execute_mutate_recover`) and `compute_restricted_ssvids` callsite.
- In `pipe-gaps`: replace `tests/integration/mode_equivalence.py` with a 10-line shim that prints "moved to `data_integration_tests`; run `dit run workflows/pipe_gaps/mode_equivalence.py`" and exits 1. Update `CLAUDE.md` and any other internal docs.

**Out of scope for Phase 1.**
- No port-visits, no pipe-events.
- No `Phase`/`Mode`/`Mutation`/`Oracle` dataclasses. Workflows remain imperative scripts.
- No CI for workflows themselves; lint/unit tests on `src/dit/` only.
- No `composer-dags` sync; no `params.yaml` (no second-pipeline parameter delta to capture yet).

**Critical paths.**
- `/mnt/encrypted_data/git/pipe-gaps/tests/integration/mode_equivalence.py` (read for porting; replace with shim after) — runners (lines 207–209, 257–281, 286–399), modes (lines 430–476), `compute_restricted_ssvids`, `compare_tables` (lines 632–650).
- `/mnt/encrypted_data/git/data_integration_tests/src/dit/runners/{docker,dataflow}.py` (new).
- `/mnt/encrypted_data/git/data_integration_tests/src/dit/compare.py` (new).
- `/mnt/encrypted_data/git/data_integration_tests/workflows/pipe_gaps/mode_equivalence.py` (new).
- `/mnt/encrypted_data/git/pipe-gaps/CLAUDE.md` (update).

**Verification.** `dit run workflows/pipe_gaps/mode_equivalence.py --runner dataflow --parallel --enable-pipeline-4 --auto-restrict --start 2020-01-01 --end 2021-01-01 --tail-days 2 --suffix <hex>` produces output tables and `table-check` results identical to a pre-move reference run with the same arguments. Run both against the same suffix once during cutover and diff the resulting BQ tables to confirm byte-equivalence.

### Phase 1 subagent task breakdown

Five tracks. 1–3 are independent and parallelisable; 4 depends on 2+3; 5 depends on 4 having been verified once locally. Each subagent codes against the contracts in "Public API contracts (Phase 1)".

1. **Repo scaffolding.** `pyproject.toml` (package `data-integration-tests`, console script `dit`), `requirements.txt`, `requirements-dev.txt`, top-level `README.md`, package skeleton (`src/dit/__init__.py`, empty submodules), `dit run` CLI stub in `cli.py`. No business logic yet.
2. **Pure-Python utilities.** `dit/compare.py`, `dit/bq.py`, `dit/dates.py`. No Docker or Dataflow deps. Match the contracts. Unit tests where reasonable (`tests/test_dates.py` is the obvious one).
3. **Runners.** `dit/runners/base.py` (`Runner` Protocol), `dit/runners/docker.py` (port `_run_docker`), `dit/runners/dataflow.py` (port `_run_dataflow`, including `_DATAFLOW_SUBMIT_LOCK` and `_DagFactoryWithTempDataset`). Match the contracts.
4. **Pipe-gaps workflow port.** `workflows/pipe_gaps/mode_equivalence.py`. Port the four-mode logic (`execute_bf` / `execute_bfd` / `execute_bftruncate` / `execute_mutate_recover`) and the `compute_restricted_ssvids` callsite from the existing 949-line file, calling `dit.runners` and `dit.compare`. Drop `_run_local`. Conforms to the workflow entry-point convention (`def main(argv=None) -> int`).
5. **Cutover.** Replace `pipe-gaps/tests/integration/mode_equivalence.py` with a 10-line shim that prints "moved to `data_integration_tests`; run `dit run workflows/pipe_gaps/mode_equivalence.py`" and exits 1. Update `pipe-gaps/CLAUDE.md` and any internal docs that reference the old path. Run the verification command above.

## Phase 2 — Port visits

**Status:** see README § Roadmap, row 2. Scope change 2026-10-23 (owner, "wrapping up port visits on DIT for now"): the VMS workflow and AIS-full are deferred, so `vms.py` and `params.yaml` below are not built.

**Scope.** Build port-visits workflows for AIS and VMS, exercising the helpers extracted in Phase 1. This is the abstraction-validation step: if `dit.compare`'s `view_suffix=""` path doesn't work, or if `dit.runners.docker` can't accept a different image tag without surprise, Phase 1's design needs adjustment.

**Pipeline version and image (2026-11-19).** The workflows drive one pipe-anchorages CLI, that of v5.0.1, which production's `core.ais.v5` runs (`port-state-transitions` / `port-visits`). The v4 CLI and the `--pipeline-cli` switch are removed. The default image, for submitter and workers alike, is DIT's temp-dataset overlay build of v5.0.1, not an upstream image: upstream cannot name Beam's BigQuery staging dataset. The workflow never auto-builds an image, because a plain build has no overlay; for unreviewed code it refuses to run a default image and asks for an overlay image of that commit (`--image-tag` and `--worker-image`). DIT's step names stay `thin_port_messages` and `port_visits`.

`dit run workflows/port_visits/ais.py --start <date> --end <date> --suffix <hex> --parallel`:
1. Runs DIT's overlay image of pipe-anchorages v5.0.1 (`--image-tag` / `--worker-image` name another overlay image).
2. Runs three pipeline invocations in parallel: `_1_bf`, `_2_bfd`, `_3_bftruncate`.
3. Compares each mode with `1_bf`, two pairs, with `dit.compare.compare_tables(..., keys=["visit_id"], view_suffix="")` (`--compare reference`, the default since 2026-12-03; `--compare all-pairs` compares all three).
4. Returns 0 if every pair compared matches.

Optional: `--steps` selects the steps to run (default `thin_port_messages,port_visits`), and the modes compare the last selected step's output. `--steps port_visits --thinned-message-table=<FQN>` skips step 1 (`thin_port_messages`) and points step 2 (`port_visits`) at the supplied table. Used when the change under test lives only in step 2 — saves the dominant cost of running the thin step over full AIS data. `--steps thin_port_messages` runs step 1 alone and compares the thinned tables on `(identifier, timestamp)`. `cross_version_ais.py` exposes the same flags at the wrapper level and pins what the selected steps read, so both bindings see byte-identical input (with step 2 alone, a copy of the thinned table over the run's dates, and no `messages_positions`). Before 2026-10-22 the thinned table alone implied skipping step 1; now that has to be explicit.

`workflows/port_visits/vms.py` does the same with VMS-shape orchestration: 4-day window `[d-W, d)`, VMS-flavored param values from `params.yaml`. The two scripts share `params.yaml` and a local `_make_phase_call()` helper inside `workflows/port_visits/`. Code duplication between `ais.py` and `vms.py` is **deliberate** — two copies are not a framework; framework decisions wait for the third consumer (pipe-events in Phase 3).

**Deliverables.**
- `workflows/port_visits/ais.py` and `vms.py` (~120 lines each) — execute_bf/bfd/bftruncate logic adapted from `mode_equivalence` (lines 430–476), invoking `dit.runners.docker.run` against `gfw/pipe-anchorages:<tag>`.
- `workflows/port_visits/params.yaml` — two rows (AIS, VMS), columns: `min_gap_length`, `aggregate_segs_stabilization_days`, `generate_events`, `window_width_days`, `cadence`, `service_account`. Source-of-truth comments pointing at `composer-dags-production/dags/core/{ais,vms}/...`.
- Any adjustments to `dit.compare.compare_tables` or `dit.runners.docker.run` if Phase 1's design has rough edges when the second consumer arrives.
- `workflows/port_visits/README.md` — what each workflow tests, how to run, expected runtime.

**Critical paths.**
- `/mnt/encrypted_data/git/data_integration_tests/workflows/port_visits/ais.py` (new).
- `/mnt/encrypted_data/git/data_integration_tests/workflows/port_visits/vms.py` (new).
- `/mnt/encrypted_data/git/anchorages_pipeline/src/pipe_anchorages/cli/main.py` (read-only) — confirms CLI surface to invoke via docker.
- `/mnt/encrypted_data/git/anchorages_pipeline/docker-compose.yaml` (read-only) — confirms `gfw/pipe-anchorages` image identifier.
- `/mnt/encrypted_data/git/composer-dags-production/dags/core/{ais,vms}/...` (read-only) — source for `params.yaml`.

**Verification.** A teammate clones, follows `README.md`, runs `dit run workflows/port_visits/ais.py --image-tag <published-tag> --start 2024-01-01 --end 2024-02-01`, gets a green result (or surfaces a real bug). Same for VMS workflow. Tables created in `world-fishing-827.tech_great_expectations`.

## Cross-version experiments capability (landed 2026-05-15)

A capability not in the original Phase 1-7 numbering, emerged from the PIPELINE-1465 question: *"validate that a fix changes what we want it to change, and only that."* Sits architecturally between Phase 2 (validates abstractions on one pipeline) and Phases 6-7 (formalizes caching and golden tables).

**What it ships:**

- `dit.bq.snapshot_table` / `snapshot_dataset` — source-data pinning via BQ `CREATE SNAPSHOT TABLE`. Pipeline-agnostic (no source changes needed); persists beyond BQ's 7-day time-travel window; storage is delta-only.
- `--experiment-id <slug>` / `DIT_EXPERIMENT_ID` flag in workflows. Output-table suffix grows a leftmost slot so N runs cluster under one BQ-prefix-scannable name. Auto-default `solo_<6-hex>` keeps non-experiment runs disjoint.
- `workflows/port_visits/cross_version_ais.py` — orchestrator. Snapshot source datasets, run `ais.py` per binding inside a git worktree, diff outputs pairwise on `visit_id`. `--dry-run` validates orchestration without Dataflow cost.
- Structured Dataflow job names (`dit-<repo>-<step>-<exp>-<binding>-<mode>`) and dynamic BQ labels (`dit_repo`, `dit_step`, `dit_experiment_id`, `dit_binding`, `dit_mode`) propagating to both Dataflow jobs and the BQ tables they write.

**Where it goes beyond the original plan:**

- Treats source-data drift as a first-class concern. Phase 7 ("golden-table regression") didn't address how to keep input stable across compared runs; snapshots solve that. (2026-10-22: snapshots never worked after the June canonical-dataset migration and cannot cross organisations; `cross_version_ais.py` now pins with copies, `dit.bq.pin_source_into_experiment`. See the `dit.bq` contract above.)
- Provides the foundation for PR-tier CI (compare against baseline) and reference caching (Phase 7's golden-table becomes implementable on top of this).

**What it explicitly does NOT include yet:**

- **Reference catalog (deferred V2).** Today's cross-version runs both bindings every time. The optimisation that caches main's output as a no-TTL reference and lets PRs run only the candidate side is sketched in the 2026-05-15 Plan changelog and explicitly deferred until the 12-hour-run cost becomes operationally painful.
- **`--fail-on-diff` mode for PR gating.** Today's wrapper treats diff as information; PR-gating semantics flip this. One-flag addition when needed.
- **Pipe-gaps cross-version workflow.** None exists. Job names and the cleanup label are at parity (see Open items); a cross-version workflow for pipe-gaps would mirror `cross_version_ais.py` for the detect-gaps shape.
- **`--temp_dataset` for pipe-anchorages: no upstream PR (decision 2026-10-22, PIPELINE-4699).** The v4.6.4 CLI's `--temp_dataset` only ever existed on the local `anchorages_pipeline@dit-temp-dataset-support` branch, which the PIPELINE-1465 synthetic branches cherry-picked. For the v5 CLI, dit builds a test-only overlay image instead ([`docker/overlays/pipe-anchorages-temp-dataset/`](../docker/overlays/pipe-anchorages-temp-dataset/README.md)); it is never proposed upstream. Confirmed on 2026-11-19, when the v4 CLI was dropped and the overlay of v5.0.1 became the workflows' default image.

## Orchestration capabilities (2026-11-24)

**Question.** Which pipeline steps may load several date slices at the same time, and which carry state from one run to the next and must run one slice after the other? The answer decides how a step may be orchestrated, in an Airflow backfill and in a daily DAG. DIT records it per step and tests it.

**Declarations.** One file per pipeline, `workflows/<pkg>/orchestration.py`, holding a `dit.orchestration.PipelineOrchestration` of frozen `StepOrchestration`s. Per step:

| Field | Values | Meaning |
|---|---|---|
| `parallel_slices` | `allowed` / `forbidden` / `unknown` | may slices of one window load concurrently into one table |
| `depends_on_previous_run` | `True` / `False` / `None` | does a run read what the run before it wrote |
| `status` | `verified` / `claimed` / `untested` | `verified` names the Cloud Build id of the run that showed it; `claimed` names who claimed it and when |
| `reason` | text | why, with the code read and its tag where there is one |

Seeded on 2026-11-24 from the owner's statements, all `claimed`, source "owner, 2026-11-24, not verified":

| Pipeline | Step | Parallel slices | Depends on previous run |
|---|---|---|---|
| pipe-anchorages | `thin_port_messages` (`raw_port_events`) | allowed | no |
| encounters | `create_raw_encounters` | allowed | no |
| pipe-events | `incremental_events` | forbidden | yes |
| pipe-gaps | `detect` | forbidden ("probably", in the owner's words) | yes |
| pipe-segment | `segment` | forbidden | yes |

Every other onboarded step is `unknown` and `untested`, except pipe-segment's `segment_vessel_daily`: `verified` since 2026-12-11 (allowed, independent of the previous run; Cloud Build `4aed1654`; month slices). `research_messages` (pipe-research) was also named as allowed; DIT has no pipe-research workflow, so there is no file for it.

**Nothing records `verified` automatically.** A run's result reaches a declaration only by a human edit, naming the Cloud Build id.

**Mapping to Airflow** (`dit.orchestration.airflow_guidance`):

| Declaration | Airflow |
|---|---|
| `forbidden`, or depends on the previous run | `depends_on_past=True` on the task, `max_active_runs=1` on the DAG; a backfill runs its intervals one after the other, in date order |
| `allowed` and no dependency | a backfill may run several intervals at once (`max_active_runs > 1`, no `depends_on_past`); each interval rewrites only its own dates |
| `unknown` | treat as sequential until a test shows otherwise |

A step that recomputes its whole history on every run (port visits' step 2 writes with WRITE_TRUNCATE) has a third shape: in a backfill only the last interval's run matters, which is where `LatestOnlyOperator` fits. Not a field yet; the step's `reason` says so.

**The test: a parallel-slices mode.** The window is cut into slices by `dit.slices` (`--slices day|week|month|<N>d|<JSON list>`), every slice is its own job, all are submitted before any is awaited, and they write into one table. That table is compared with one job over the window (`1_bf`). The outcome (identical, different, or failed jobs) is judged against the declaration (`dit.orchestration.judge`):

- allowed: identical passes; a difference or a failed slice fails (exit 1);
- forbidden: the step is still run, as a negative test. A difference or failed jobs is "as declared" (exit 0; failed jobs are logged as a warning, since quota or permissions can fail them too); no difference is reported as "the declaration may be too strict" (exit 0, with a warning);
- unknown: the outcome is reported and the workflow's normal rule applies (a difference fails).

**First consumer:** `workflows/port_visits/ais.py`, mode `6_parallel`, step 1 only. Numbered 6 so it clashes with no mode of another workflow (4 and 5 are taken by pipe-gaps and pipe-segment). Step 2 is refused: it writes its whole table with WRITE_TRUNCATE (pipe-anchorages v5.0.1, `pipelines/port_visits/main.py`, read, not run), so slices would replace each other's output.

**Second consumer (2026-12-10):** `workflows/pipe_segment/segment_vessel_daily.py`, mode `6_parallel`, for pipe-segment's `segment-vessel-daily` step (declared `unknown` then), on both sides (`6_parallel@base` runs production's image). Each day reads only the input, never the step's output (v6.1.1 and PR #257's head, read), so the slices are independent at the data level; they can still collide on the output table's monthly partitions. It is compared with the run's reference (the first selected variant, which must run its calls in order), refuses more than 22 slices at once per table (BigQuery's 2 running and 20 queued mutating DML statements), and warns when slices share a month or when more than 15 run at once (50 table updates per 10 seconds per partitioned table; 15 is the most a run has shown without a rate-limit error, a measured floor, not a safe edge). Run on 2026-12-10 on the staging datalake's 15 months (Cloud Build `4aed1654`): 15 month slices at once on each side, identical to `1_bf@base`, no BigQuery limit error. **Owner decision (2026-12-11):** recorded by hand: `segment_vessel_daily` is `verified`, parallel slices `allowed`, independent of the previous run, source Cloud Build `4aed1654`; the first verified declaration. Scope: month slices on staging; slices within one month (which share a partition) are untested.

**Candidate next consumers** (not decided): encounters' raw step (allowed), and the forbidden ones as negative tests (segmenter, incremental fishing events, gaps). Each takes the mode in its own workflow and reuses `dit.slices` and `judge`.

## Per-side adjustments: bindings that differ in their interface (2026-11-24)

A cross-version workflow gives every binding the same command line, the same inputs and the same outputs. That holds only while the refs share an interface. pipe-segment PR #227 (v5.1.0) is the first case in hand: v5.1.0's `segment` declares `--incremental`, `--in_segments_table` and `--in_fragments_table`; v5.0.3's does not (compare `src/pipe_segment/cli/commands/segment.py` at the two tags). Port visits v4 to v5 was the hard form (other commands, flags, date convention) and was solved by dropping v4.

**Owner direction (2026-11-24).** By default every parameter is the same on both sides. Adjusting a parameter on one side (remove, add, rename) must be easy. Table interfaces may change too (two inputs become one), so the design cannot stop at flags. Checking only the newest interface against production is a risk.

**What stays shared in a run, and is not adjustable:** the DIT checkout, the experiment id, the date window, the pin stamp, the destination dataset, and the comparison tool. Everything that faces the pipeline may differ per side.

**Layers over one base** (`src/dit/adjust.py`, pure, stdlib plus `dit.composer`):

| Layer | What | Where | Selected by |
|---|---|---|---|
| 0. Base | The workflow's builders. Mirrors production today. | `workflows/<pkg>/*.py` | always |
| 1. Declared | Edits that hold for a range of pipeline versions. | `workflows/<pkg>/adjustments.py` | the binding's ref: its CLI source first, its version second |
| 2. Ad hoc | Edits for one run, for a ref whose change is not released. | `--binding-adjust NAME=<step>:<op>:<flag>[=<value>]` | the operator |

- **Interface** (`adjust.Interface`, frozen): per step the command tokens; `inputs` as `Input(role, source, window)`; `outputs` as `Output(name, table, keys, meaning)`.
- **An adjustment is a pure `Interface -> Interface`**, built from edits: flag edits `remove`, `add`, `rename`, `set`, `command` (placed on a step with `on_step`); table edits `add_input`, `remove_input`, `replace_inputs`, `rename_output`, `add_output`, `remove_output`, `set_keys`. `Adjustment(edits, applies, reason)`; layers apply in order and a later one wins.
- **No adjustment means byte-identical tokens**: the same tokens in the same order and spelling. An edit rewrites only the tokens of the flag it names.
- **A stale rule is loud.** An edit that finds nothing to change raises: remove, rename or set of an absent flag, add of a present one, a table edit naming an unknown input or output.
- **Placeholders**: `{out.<name>}` is the binding's own table of output `<name>`, `{in.<role>}` the pinned copy of input `<role>`.
- **Ad hoc edits are flag edits only.** Table edits are declared in code.

**Table rules.**
- **Pinning.** The union of all sides' inputs is pinned once, at the one pin stamp. Each side reads its own inputs' copies through `{in.<role>}`.
- **Comparison by output name.** A rename is an edit. An output only one side writes is listed as not compared, never dropped. A compared pair must have equal keys on both sides after edits, or the run refuses before pinning.
- **Lineage is the operator's claim.** When the sides read different source tables, DIT cannot show they hold the same data; the run log says so, naming the tables.
- **No real case yet.** No pipeline DIT covers changes its tables between two versions today. The table edits are tested with synthetic interfaces only.

**Preflight**, per binding, before anything is pinned: every pipeline flag of the adjusted argv must be declared in that ref's CLI source, read with `git show`. Beam's options are exempt on Beam steps only (pipe-segment: `adjustments.BEAM_OPTIONS`, `drift.DATAFLOW_OWNED_FLAGS` plus eight more, worked out by reading both command modules at v5.0.3 and v5.1.0). This targets the dangerous failure: pipe-segment parses with `parse_known_args` and hands unknown flags to Beam, which ignores them, so a wrong flag runs silently without effect. A static read of source, not a run of the CLI.

**Drift check of older layers.** `drift.WorkflowSpec.composer_ref` freezes a spec at one composer commit, whatever ref the run reads. Each declared adjustment for an older version names the composer commit at which production last ran that version (`adjustments.FROZEN_AT`); base plus adjustment must be in sync there. Production cannot move a fixed commit, so this is a regression test of DIT: it runs in the opt-in `tests/test_composer_drift_live.py` and with the runner's `--frozen`, not in the default output.

**Removal rule for old layers** (owner decision, 2026-11-24). A declared adjustment, and its frozen spec, is kept only while its version is production's current or previous one, and deleted after that.

**Where the rules live: two stages** (owner decision, 2026-11-24).
1. **Now:** in DIT, one file per pipeline (`workflows/<pkg>/adjustments.py`), keyed by version range and always edited at its newest state. Adding a rule for an old version never means checking that version out or committing on top of it.
2. **Later ([PIPELINE-4819](https://globalfishingwatch.atlassian.net/browse/PIPELINE-4819)):** each pipeline repo carries a file describing its own DIT interface, so a repo maintains exactly one, for its own version. DIT reads it at each binding's ref (`git show <ref>:<path>`), as it already reads a ref's CLI source for the preflight. Layer 0 then comes from each side's ref instead of DIT's checkout. Refs older than the file fall back to DIT's version-range table, which from then on only shrinks; the removal rule above applies to that fallback alone.

Set aside: a separate rules repository tracking each pipeline repo's versions (a third repository to keep in sync, nothing gained over a file in DIT), and git notes on pipeline commits (not fetched or pushed by default, poor tooling).

**First consumer:** `workflows/pipe_segment/identity_match_key.py`. Its base passes `--incremental` and its two tables to `segment`, as the AIS v3 DAG does since composer PR #3145 (2026-11-20). One declared adjustment removes the three for a binding whose `segment` does not declare `--incremental` (below v5.1.0). Its frozen spec checks v5.0.3 at composer `cb0c9a3b7930`, the first parent of PR #3145's merge. The other cross-version workflows (`port_visits/cross_version_ais.py`, `pipe_events/cross_version_fishing.py`, `pipe_gaps/outage_recovery.py`) keep their own pin specs until they are ported; the hard-form users (encounters v4.4 to v5, pipe-events v4 to v9) come with their ports.

## Runtime & CI

Originally the orchestrator ran on the user's laptop. Babysitting a 12-hour cross-version run is impractical (suspending the laptop kills the run). Design settled on **Cloud Build** for both ad-hoc and PR-triggered runs. The ad-hoc path (items 1-3 below) landed 2026-05-15; items 4-6 are still open (status: README § Roadmap).

**Why Cloud Build:** GFW already uses it (per `anchorages_pipeline/cloudbuild/`); 24h step timeout covers AIS-full; serverless billing (~$4/day worst case for a 24h run; dominated by Dataflow worker-hours anyway); native docker host; auth via build-step SA; triggerable three ways without code change (`gcloud builds submit` ad-hoc, GitHub webhook for PRs, Cloud Scheduler for nightly).

**Architecture — centralized yaml, per-pipeline triggers.** The boundary tracks decision 7 (pipeline repos own *what gets tested when*; dit owns *how the test runs*):

- **`data_integration_tests/cloudbuild-dit.yaml`** is the single source of truth. Parameterised by substitutions (workflow path, experiment-id, bindings, etc.). Evolves frequently as the framework matures; one PR updates every consumer.
- **Each pipeline repo owns its own Cloud Build trigger** (Terraform-managed inline-config, or a thin delegating yaml — implementation detail per team). The trigger references dit's canonical yaml content (synced via `scripts/sync-cloud-build-triggers.sh` when the yaml changes). PR status checks fire from the pipeline repo's trigger, so they land in the right repo's UI.
- **Ad-hoc / CLI usage needs no per-pipeline trigger:** `gcloud builds submit --config=data_integration_tests/cloudbuild-dit.yaml --source=<pipeline-dir>` works from anywhere. Same yaml, different entry point.

This lets dit ship and be useful with zero pipeline-repo changes (the ad-hoc path). Per-pipeline triggers come as each pipeline becomes cross-version-ready — anchorages_pipeline first (has Terraform-managed triggers already + cross-version capability today), pipe-gaps after its cross-version parity work, pipe-events after Phase 3.

**What needs to land** (rough estimate: half a day of plumbing for the ad-hoc path; per-pipeline triggers added afterward as opt-in):

1. ✅ **`ditbox` container image** at `gcr.io/world-fishing-827/dit/ditbox:<tag>` (see [`docs/conventions.md`](conventions.md) for the namespace rationale; original target `gfw-int-infrastructure/core/ditbox` was unreachable from our IAM and got moved to the dit-namespaced wf827 path) — Python 3.11 + git + gcloud (incl. `bq`) + docker CLI + `dit`'s runtime deps pre-cached. Built via `docker/ditbox/Dockerfile` + `docker/ditbox/cloudbuild.yaml`; published via `make publish-ditbox`. **Landed 2026-05-15.** Deliberately does NOT bake in dit itself or pipeline deps — both install per-run from the cloudbuild yaml so iteration on either stays fast (revised from the original plan after discussion).
2. ✅ **`cloudbuild-dit.yaml`** in `data_integration_tests` — parameterised single yaml driven by substitutions (`_WORKFLOW`, `_PIPELINE`, `_ARGS`, `_REF`, `_DIT_REF`); 24h timeout; runs as `automated-testing@`. **Landed 2026-05-15.** Now that dit is public on GitHub, the step `git clone`s dit fresh per run — no source-bundling needed.
3. ✅ **`make dit-cloud`** target — wraps `gcloud builds submit --source=$(PROJECTS)/$(PIPELINE) --config=cloudbuild-dit.yaml`. The pipeline checkout flows through as the build source (including any uncommitted tracked changes via gcloud's source-upload). **Landed 2026-05-15.** Plus `.gcloudignore` to exclude venvs / pyc / sa.json / .envrc from uploads.
4. **`scripts/sync-cloud-build-triggers.sh`** — propagates the canonical yaml content into each registered pipeline repo's trigger config when the yaml changes. Optional in the first cut (ad-hoc path doesn't need it).
5. **Per-pipeline trigger** — added in each pipeline repo's existing Terraform / Cloud Build config (e.g. `anchorages_pipeline/cloudbuild/main.tf`). One trigger per pipeline; references the synced yaml; fires on PR events. Pipeline-team-owned; opt-in.
6. **Result reporting.** Cloud Build URL on submit; Slack/email on completion; PR comment with diff summary in PR-mode (later).

**Latency budget for on-demand runs:** laptop submit ~15-30 sec; first Dataflow job running 3-5 min from keystroke (cold), 1-2 min (warm).

**Tiered trigger plan** (after Cloud Build is in place):

- Cheap PR tier: AIS-staging cohort on every PR with a `src/**.py` change, paths-filtered. ~30 min wall clock, ~$5.
- Heavy tier: AIS-full + VMS on `dit:full` label or `/dit run-full` comment. 6-12h.
- Nightly/scheduled: full-cohort against main; Slack on drift.

**Stretch (Phase 6.5-ish): async orchestration.** Decouple submit-from-wait so the babysitter becomes ephemeral and the runtime question disappears. Substantial refactor; out of scope until Cloud Build runtime is in production and the 24h-job pattern is what's actually hurting.

## Phase 3 — pipe-events port + framework extraction decision

**Scope.** Port `staging-bf_bfd_bftruncate.sh` to `workflows/pipe_events/fishing.py`. Add the comparisons that the bash never had. Then look at all three consumers and decide whether to extract `Phase`/`Mode`/`Oracle` dataclasses.

**Decision rule.** Open `workflows/pipe_gaps/mode_equivalence.py`, `workflows/port_visits/{ais,vms}.py`, and `workflows/pipe_events/fishing.py` side-by-side. If `execute_bf` / `execute_bfd` / `execute_bftruncate` are ≥80% identical: extract `dit.phases.backfill(...)` and `dit.phases.daily_tail(...)` per the vision doc. If they look meaningfully different per pipeline (which is plausible given pipe-events' BQ-session model vs Beam): record the explicit deferral in `dit/phases.py` (or `workflows/README.md`) and don't extract. Three is the right number to decide.

**Deliverables.**
- `workflows/pipe_events/fishing.py` — calls `dit.runners.docker.run(...)` against `gfw/pipe-events:<tag>`. Adds automated comparisons. ✓ landed 2026-05-29.
- Replacement shim in `pipe-events/integration_tests/` (the bash originals are `pipe3-bf_bfd_bftruncate.sh` + the `*_async.sh` variants; there is no exact `staging-bf_bfd_bftruncate.sh`). **Follow-up — NOT done in the Phase 3 PR.** That is a separate processing-repo change; this PR touches only the dit repo (per the "stay clear of pipeline repos beyond fix branches" working agreement). Owner: whoever lands the pipe-events-side shim.
- `dit/phases.py` if extraction warranted → **deferred** (see § Framework-extraction decision below; recorded in `workflows/README.md`).

**Refined plan (2026-05-29).** Reading the bash original (`pipe3-bf_bfd_bftruncate.sh`) confirms the **same bf / bfd / bftruncate** shape (full backfill; backfill-to-tail + daily loop; full + daily-loop-truncate), each driving `scripts/generate_incremental_fishing_events.sh --pipeline_prefix <mode> --start_d --end_d --source_pipe_dataset ...`. Crucially the **bash does no comparison** — it writes three prefixed outputs for manual inspection. So Phase 3's value-add is the automated comparison it never had.

**Comparison shape — CORRECTED (2026-05-29, Phase 3 implementation).** An earlier draft of this plan said the comparison was SCD-2 (`compare_tables(view_suffix="_last_versions", keys=[...])`, like pipe-gaps). That was wrong. The fishing-events schema (`assets/bigquery/fishing-events-4-authorization-schema.json`) is keyed by **`event_id`** with NO SCD-2 columns (no `valid_from` / `valid_to` / `is_current`) and there is no `_last_versions` view (none exists in `assets/` or `pipe_events/`). Versioning is **table-level**: each run writes a date-suffixed `{prefix}_fishing_events_v{YYYYMMDD}` table plus a `{prefix}_fishing_events` view pointing at the latest. So the cross-mode comparison is the **truncate shape** — `compare_tables(a, b, keys=("event_id",), view_suffix="")`, exactly like port-visits, NOT pipe-gaps. The workflow compares the `_fishing_events` **view** (which abstracts each mode's differing `_v{date}` suffix — different modes end at different dates) and, as a second target, the `_product_events_fishing` (restrictive) view. See `workflows/pipe_events/fishing.py`.

pipe-events is **structurally different from the other two consumers**, which is the whole point of it being the third:
- **BQ-SQL pipeline, not Beam/Dataflow** — runs BQ jobs orchestrated by a container, using `_SESSION.*` temp tables for isolation (so `--parallel` is safe). It's a **docker-runner** consumer with **no Dataflow worker image** and no Beam submitter-vs-worker split.

**Harness-fit findings (the 3-consumer signal — decide deliberately):**
- `dit.workflow.add_infra_args` bundles Dataflow knobs (`--dataflow-region/temp-bucket/subnetwork`) a BQ-SQL pipeline doesn't use → either split it into `add_dataset_args` + `add_dataflow_args`, or pipe-events skips it.
- The run-cache key's `worker_image_digest` is Dataflow-shaped and doesn't map to a build-from-source BQ-SQL run (code identity is `pipeline_commit` + the container image) → **defer caching for pipe-events** (ship uncached, like port-visits initially); settle the docker-runner cache-key shape separately.
- `resolve_run_context` otherwise fits — `ensure_worker_image` no-ops for the docker runner, and it still records `pipeline_commit`/`unreviewed` for provenance.

**Framework-extraction decision (2026-05-29) — DEFERRED, do not extract `dit.phases`.** Putting `execute_bf/bfd/bftruncate` from all three consumers side-by-side (Beam-in-process / Beam-via-container / BQ-SQL-via-container): the per-slice **execution** bodies are <20% similar (different runners, step counts — 1 vs 2 vs 4 — table-naming, and arg shapes). The genuinely-shared part is only the **date-slice arithmetic**, but even that diverges in the daily-window definition: pipe-gaps subtracts `backfill_days_w` to build each daily slice (`[d - W, d)`); port-visits and pipe-events use 1-day slices (`[d, d+1)` / single-day-end). A `dit.phases` yielding `(start, end)` slices would save ~6 lines per workflow at the cost of a leaky abstraction that must model three different daily-window conventions. **Verdict: keep the three `execute_*` explicit; revisit only if a fourth consumer shares one of the existing daily-window shapes exactly.** Full reasoning recorded in `workflows/README.md`. Three was the right number to decide — and the decision is "the shapes are different enough to keep them explicit." **Revisit conditions met (2026-10-23):** encounters' slicing is identical to port-visits', and a third cross-version wrapper exists. The planned extraction order is in `workflows/README.md`; nothing is extracted yet.

**Open investigations — RESOLVED (2026-05-29).** (1) **Container entrypoint:** the image bakes `scripts/run` as ENTRYPOINT; the bash overrides it with `--entrypoint pipe` (the `pipe = pipe_events.cli:main` console script) and runs against the `pipeline` compose service. The dit workflow uses `dit_docker.run(entrypoint="pipe", service="pipeline", volumes=["gcp:/root/.config"])`. (2) **Output keys:** NOT SCD-2 — keyed by `event_id`, table-level versioning, compared via the latest-version view (see the Comparison shape correction above). (3) **Contract audit + adoption matrix:** updated in `docs/pipeline-contract.md` in the Phase 3 PR. **Estimated effort** was ~2–3 days; landed in one branch (commits A–E) after M5b.

## Phase 4+ vision (one paragraph each)

**Phase 4 — `composer-dags` sync.** `dit sync-params --from <composer-dags-checkout>` parses production DAGs and regenerates `params.yaml` rows so AIS/VMS shapes never drift between integration tests and prod. Trigger condition: a real prod-vs-test param drift bug. (Met by the pipe-anchorages v5 CLI drift. The 2026-10-23 spike found the data source: composer's CI-checked render snapshots, read without importing composer. The proposed order, a version-drift check before any params file, is in `docs/composer-snapshots-2026-10.md` § 7. That check landed on 2026-11-19 for every workflow: `dit.drift` and one spec per workflow compare version, command and flags with the snapshots, § 8 of the same doc. It detects drift; it does not sync anything, so the params file is still open.)

**Phase 5 — Mutation library.** Promote `restrict_ssvids` (currently `compute_restricted_ssvids` inside pipe-gaps' workflow) plus `drop_messages`, `shift_timestamps`, `set_segment_flag` into `dit.mutations` once a second consumer needs the same input-transform mechanism. Cap at ~5.

**Phase 6 — Phase sharing / hash-based caching.** Hash `(image-tag, phase-config, mutation-set)`; second invocation of an identical phase is a `BQ COPY` instead of a re-run. Cuts wall-clock for CI/PR validation. Build only when the duplicate-run cost matters operationally.

**Phase 7 — Golden-table regression mode.** Per-workflow reference `_1_bf` table keyed by `(image-tag, params-hash, date-range)`; future runs assert byte-equivalence vs the golden table. Cheap PR-validation regression check; doesn't replace the four-mode test on `main`.

## Next steps (design intent only; status moved to README § Roadmap on 2026-10-23)

This section used to be the rolling priority list (last rewritten 2026-05-22). It drifted from README § Roadmap, so status and priority now live only there, and the PR-trigger arc is sequenced in [`pr-triggers-2026-06.md`](pr-triggers-2026-06.md). Other docs refer to the items below by their 2026-05-22 numbers, so the numbers are kept; each item records what was designed, not where it stands.

1. **Content-addressable run cache (`tech_great_expectations.dit_runs`).** Scaffolding, BQ read, BQ write (DML INSERT), workflow integration, cleanup control plane (`cancel_run`, `make dit-cancel`) and the SIGTERM trap in `dit run`: milestones M1-M6. Design: [`docs/run-cache.md`](run-cache.md); milestone tracker: [`docs/run-cache-impl.md`](run-cache-impl.md). Replaces the previously-aspirational Phase 7 "golden table" concept.
2. **`dit.report` module + GitHub Check Run integration.** New `dit.report.VerdictReport` dataclass (hoisted out of `dit.compare`'s return value), `dit.report.github.post_check_run(report, repo, sha, token)`. Posts a typed Check Run from inside the same Python process that ran the comparisons — no log parsing, no Cloud Function, no second CI system. Cloud Build env vars supply the PR head SHA; Secret Manager supplies a GitHub App token. Markdown-rendering `output.summary` carries the results table + run context.
3. **Per-pipeline PR triggers.** Pipe-gaps first (most-verified), then anchorages, then events. Trigger config lives in each pipeline repo; references `cloudbuild-dit.yaml` from the dit checkout. Path filters (`src/**`, `transforms/**`) gate cheap PRs; `dit:run` label is the manual escape-hatch override. `ready_for_review` event handling so draft PRs don't fire. PR run composes the cache (#1) + reporter (#2): cache-lookup main's 1_bf, run the PR's 1_bf, diff, post Check Run.
3.5. **LLM PR-relevance pre-filter** (negative-signal-only). GitHub Models step in each pipeline repo's PR-trigger workflow trims docstring-only / formatting-only / test-only PRs that path filters can't distinguish from real changes. Two-phase rollout (log-only audit → enforce only after zero false negatives over ≥50 PRs). Fail-open at every step; humans escalate via `dit:run` label, never via the LLM. Design sketch: [`docs/llm-pr-gating.md`](llm-pr-gating.md).
4. **Track 5 cutover** — replace `pipe-gaps/tests/integration/mode_equivalence.py` with a thin shim importing from dit.
5. **`dit v0.1.0` release tag.** First versioned release; precondition for the long-term "pipeline repos own their own workflow files; import dit as a library" shape. The release commits dit to a semver-versioned public API surface. When to tag relative to the PR triggers is an open owner decision (see `pr-triggers-2026-06.md` T4 and the last item of README § Roadmap).
6. **~~Upstream the `--temp_dataset` pipe-anchorages PR.~~** Dropped 2026-10-22: a test-only overlay image replaces it (see § Cross-version experiments capability).
7. **VMS port-visits workflow** — `workflows/port_visits/vms.py`. Near-copy of `ais.py` with VMS-shape source datasets and VMS-specific param overrides from `composer-dags-production/dags/core/vms/`. Deferred 2026-10-23 (owner).
8. **AIS-full port-visits cohort.** Multi-year data. First real motivation for Cloud Run jobs migration (Cloud Build's 30-concurrent-build slot ceiling becomes a real constraint once full-cohort PR runs are routine). Deferred 2026-10-23 (owner).
9. **Phase 3 — pipe-events port** + framework-extraction decision based on three-consumer evidence. See § Phase 3.

Longer-term, no committed timeline:

- **Workflow-location transition** — once `dit v0.1+` ships and the API surface is stable, pipeline repos start hosting their own `integration_tests/<workflow>.py` that imports dit; the dit-side files become shims or get dropped. Tracks decision 6 (library-first) to its conclusion.
- **Cloud Run jobs migration** — when sustained per-PR concurrent runs exceed Cloud Build's 30-build quota. Same containerised Python; ~no code rewrite. Cloud Build kept for ad-hoc + PR-triggered runs at lower concurrency.
- **Phases 4, 5, 6, 7** — each waits for the trigger condition we identified for it. Note: Phase 6 (phase sharing) and Phase 7 (golden-table mode) are largely subsumed by item 1's run cache; the residual scope is per-phase granularity (smaller than the full workflow run as the cache unit) and is opt-in if the cost ratio becomes painful.

## Open items (resolved or accepted as risks)

- ✅ Port-visits scope (Phase 2): AIS + VMS.
- ✅ Local-Python runner: dropped in Phase 1.
- ✅ Image-tag convention: published images.
- ✅ **`pipe-gaps` published image availability** (Phase 1 prereq): resolved by making `--build-from-source` the default for pipe-gaps' workflow.
- ✅ **Port-visits expected-equivalence** (Phase 2 risk): AIS-staging is mode-equivalent on `visit_id` (verified 2026-05-15, 3/3 pairwise green).
- ✅ **`table-check` distribution**: declared in `requirements.txt` as a git dependency on `table_identical_checks` (2026-05-15), so `pip install` brings it.
- ✅ **pipe-anchorages `--temp_dataset`**: no upstream PR (decision 2026-10-22, PIPELINE-4699). The v4 patch stays a local branch; v5 runs use the test-only overlay image in `docker/overlays/pipe-anchorages-temp-dataset/`.
- ✅ **Runtime is the laptop**: the Cloud Build ad-hoc path (`make dit-cloud`) landed 2026-05-15. PR triggers are still open; see § Runtime & CI.
- ✅ **Pipe-gaps labels/job-name parity**: `workflows/pipe_gaps/mode_equivalence.py` builds its Dataflow job names with `dit.job_names.make_job_name` (2026-05-21, #10) and stamps the per-run labels `dit_run_id`, `dit_commit_sha`, `dit_worker_image_tag`, `dit_launched_by` (`_dit_run_labels`, 2026-05-29, #30), so `cancel_run` finds its jobs. Not at parity, and not needed for cleanup: port-visits' per-job labels (`dit_repo`, `dit_step`, `dit_experiment_id`, `dit_mode`, iteration and slice labels).

## Critical files referenced

- `/mnt/encrypted_data/git/pipe-gaps/tests/integration/mode_equivalence.py` — runners, modes, `compute_restricted_ssvids`, `compare_tables`. Phase 1 lifts directly.
- `/mnt/encrypted_data/git/anchorages_pipeline/src/pipe_anchorages/cli/main.py` — port-visits CLI surface (Phase 2).
- `/mnt/encrypted_data/git/anchorages_pipeline/docker-compose.yaml` — `gfw/pipe-anchorages` image identifier (Phase 2).
- `/mnt/encrypted_data/git/pipe-gaps/docs/integration-test-framework-vision.md` — destination architecture; consult before Phase 3 framework-extraction decision.
- `/mnt/encrypted_data/git/pipe-events/integration_tests/staging-bf_bfd_bftruncate.sh` — bash original, replaced in Phase 3.
- `/mnt/encrypted_data/git/composer-dags-production/dags/core/{ais,vms}/...` — production parameter source (Phase 2 onward).

## Verification per phase

**Phase 1:** pipe-gaps four-mode test produces output identical to a pre-move reference run on the same suffix/date-range. Repo is fully standalone (no symlinks back to pipe-gaps; no path-dependent imports). The `dit/` helpers are designed for three consumers' shapes, not just pipe-gaps' shape — verifiable by code review of `compare.py`'s signature and `runners/docker.py`'s parameterisation.

**Phase 2:** Both AIS and VMS port-visits workflows run end-to-end, produce comparison results, return 0 (or surface a real bug). The truncate-shape comparison path (`view_suffix=""`) works without modification to Phase 1's `compare.py`. If it doesn't: that's the abstraction-validation feedback Phase 1 was set up to receive, and `compare.py` gets adjusted before Phase 3.

**Phase 3:** pipe-events workflow runs with automated comparisons (strict improvement over bash-only). Framework-extraction decision recorded explicitly in `dit/phases.py` (if extracted) or `workflows/README.md` (if explicitly deferred).
