"""Shared workflow-harness plumbing for dit integration-test workflows.

Every workflow under ``workflows/`` uses this module (it was lifted out of
``pipe_gaps/mode_equivalence.py`` and ``port_visits/ais.py``). They need the
same scaffolding around their pipeline-specific logic:

* per-user infra knobs (DIT_* env-backed defaults + the argparse flags that
  override them), plus the Dataflow worker cap (``--max-num-workers`` over a
  per-workflow default, lowered by the ``DIT_MAX_NUM_WORKERS_CEILING`` env var),
  the vCPU budget of a run (``--vcpu-budget``, ``DIT_VCPU_BUDGET``, default
  400), private worker IPs, and the optional worker sizing
  (``--worker-machine-type``, ``--disk-size-gb``);
* the ``--experiment-id`` slug (validation, auto-default, argparse flag);
* the ``main()`` preamble that resolves the committed pipeline ref, classifies
  it as reviewed/unreviewed, ensures a worker image exists, and stamps the
  per-run lineage context (run id, dit commit, worker-image digest);
* the run-cache wrapper that turns an ``execute_*`` call into a
  cache-lookup-or-recompute (adopted by pipe-gaps ``mode_equivalence`` and
  ``outage_recovery`` and by port-visits ``ais``; the pipe-events,
  pipe-segment and encounters workflows have no cache integration);
* the expiry of every output table a run writes (``expire_outputs``,
  ``outputs_expire``, ``--output-expiration-days``), which ``run_with_cache``
  applies itself and the workflows without the cache call directly.

Everything pipeline-specific (the phase/mode logic, output-table FQN builders,
compare keys, ``DEFAULT_WORKER_IMAGE``, ``--bq-temp-dataset``,
``canonical_params_dict``) stays in the individual workflow files.
"""

from __future__ import annotations

import argparse
import contextlib
import itertools
import logging
import os
import re
import subprocess
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, fields, replace
from datetime import datetime, timezone
from typing import Any, Optional

from dit import runlog
from dit.cache import (
    STATUS_FAILED,
    STATUS_SUCCEEDED,
    CachedRun,
    CacheKey,
    compute_cache_key,
    expires_at_for,
    read_cache,
    resolve_worker_image_to_digest,
    verify_tables_exist,
    write_cache,
)
from dit.git_info import git_info
from dit.runstate import get_active_run_id, set_active_run_id
from dit.snapshot import is_unreviewed, resolve_pipeline_commit, snapshot_parent
from dit.worker_image import ensure_pipeline_image

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# (a) Infra-knob defaults + args
# --------------------------------------------------------------------------
# Per-user infra knobs: defaults below, override via DIT_* env vars or CLI flags.
# These five are IDENTICAL in both workflows. --bq-temp-dataset is NOT here:
# it's workflow-local (each consumer defines its own DEFAULT_BQ_TEMP_DATASET).
DEFAULT_DEST_DATASET = os.environ.get("DIT_DEST_DATASET", "tech_great_expectations")
DEFAULT_DATAFLOW_SA = os.environ.get(
    "DIT_DATAFLOW_SA", "automated-testing@world-fishing-827.iam.gserviceaccount.com"
)
DEFAULT_DATAFLOW_REGION = os.environ.get("DIT_DATAFLOW_REGION", "us-central1")
DEFAULT_DATAFLOW_TEMP_BUCKET = os.environ.get("DIT_DATAFLOW_TEMP_BUCKET", "pipe-temp-us-central-ttl7")
DEFAULT_DATAFLOW_SUBNETWORK = os.environ.get(
    "DIT_DATAFLOW_SUBNETWORK", "regions/us-central1/subnetworks/gfw-internal-us-central1"
)


def add_dataset_args(parser: argparse.ArgumentParser) -> None:
    """Add the dataset-shaped infra knob that EVERY consumer uses.

    Adds ``--dest-dataset`` (output dataset) only -- runner-agnostic. A BQ-SQL
    pipeline (pipe-events) needs it but none of the Dataflow knobs, incl.
    ``--service-account`` (that is the Dataflow worker SA; pipe-events
    authenticates via the mounted ``gcp`` ADC volume, not an SA flag), so it
    calls this and skips :func:`add_dataflow_args`.

    Does NOT add ``--bq-temp-dataset`` -- that is workflow-local (each Beam
    consumer defines its own DEFAULT_BQ_TEMP_DATASET).
    """
    parser.add_argument("--dest-dataset", default=DEFAULT_DEST_DATASET,
                        help="BQ dataset for output tables; env-var fallback DIT_DEST_DATASET.")
    add_output_expiration_arg(parser)


#: The flag that replaces the expiry rule of a run's output tables.
OUTPUT_EXPIRATION_FLAG = "--output-expiration-days"


def _output_expiration_days(value: str) -> int:
    return _int_at_least(value, name=OUTPUT_EXPIRATION_FLAG, minimum=1)


def add_output_expiration_arg(parser: argparse.ArgumentParser) -> None:
    """Add ``--output-expiration-days N`` (N >= 1, default: the rule).

    Every output table a run writes expires (:func:`expire_outputs`); the flag
    replaces the size rule for this run. Runner-only: it changes when a table
    goes, not what it holds, so it enters no cache key. Added by
    :func:`add_dataset_args`; a workflow with its own ``--dest-dataset`` calls
    it itself.
    """
    parser.add_argument(
        OUTPUT_EXPIRATION_FLAG, type=_output_expiration_days, default=None, metavar="N",
        help="Days every output table of this run keeps (BigQuery expiration, set once "
             "the run's tables are written). Default: by the size of the largest table "
             "of each run record, 7 days above 1 TiB, else 30 (dit.bq."
             "OUTPUT_EXPIRATION_BY_SIZE). A view gets its tables' expiry. Only tables in "
             "world-fishing-827.tech_great_expectations get one; outputs in any other "
             "dataset are left alone. Not part of any cache key.",
    )


def add_dataflow_args(parser: argparse.ArgumentParser) -> None:
    """Add the Dataflow knobs the Beam consumers use.

    Adds ``--service-account`` (the SA Dataflow workers run as),
    ``--dataflow-region``, ``--dataflow-temp-bucket``, ``--dataflow-subnetwork``.
    A BQ-SQL pipeline (pipe-events) runs no Dataflow and authenticates via the
    mounted ``gcp`` ADC volume, so it must NOT add these.
    """
    parser.add_argument("--service-account", default=DEFAULT_DATAFLOW_SA)
    parser.add_argument("--dataflow-region", default=DEFAULT_DATAFLOW_REGION)
    parser.add_argument("--dataflow-temp-bucket", default=DEFAULT_DATAFLOW_TEMP_BUCKET)
    parser.add_argument("--dataflow-subnetwork", default=DEFAULT_DATAFLOW_SUBNETWORK)


def add_infra_args(parser: argparse.ArgumentParser) -> None:
    """Add the full infra-knob set used by the Beam workflows.

    Composition of :func:`add_dataset_args` + :func:`add_dataflow_args`, so
    the namespace is identical to the pre-split helper: ``--dest-dataset``,
    ``--service-account``, ``--dataflow-region``, ``--dataflow-temp-bucket``,
    ``--dataflow-subnetwork``. The pipe-gaps, port-visits ``ais`` and
    encounters workflows call this; pipe-events calls only
    :func:`add_dataset_args` (no Dataflow knobs).
    """
    add_dataset_args(parser)
    add_dataflow_args(parser)


# --------------------------------------------------------------------------
# (a2) Dataflow worker cap (PIPELINE-4701)
# --------------------------------------------------------------------------
# world-fishing-827 is also the execution project of production Dataflow jobs
# (e.g. core.ais.v5.backfill), so an uncapped dit run competes with production
# for regional CPU and IP quota. Every Dataflow workflow takes --max-num-workers
# through these helpers, each with its own default. The cap is runner-only: it
# never changes output, so it stays out of every cache key.
#
# The effective cap follows the usual override order, the more specific setting
# winning (resolve_max_num_workers):
#   1. --max-num-workers N on the command line, even above the ceiling and the
#      vCPU budget;
#   2. else the lowest of the default, DIT_MAX_NUM_WORKERS_CEILING (when that
#      env var is set) and the per-job cap the run's vCPU budget allows
#      (section a3b; when the workflow applies it). Both only lower a default,
#      never raise one. A workflow with no default of its own (pipe-segment's
#      mode equivalence) takes the lower of the ceiling and the budget's cap;
#   3. else the workflow's (or the step's) default.

MAX_NUM_WORKERS_FLAG = "--max-num-workers"
MAX_NUM_WORKERS_CEILING_ENV = "DIT_MAX_NUM_WORKERS_CEILING"

#: Where an effective cap came from; logged once per run.
CAP_FROM_CLI = "cli"
CAP_FROM_CEILING = "ceiling"
CAP_FROM_BUDGET = "budget"
CAP_FROM_DEFAULT = "default"


@dataclass(frozen=True)
class WorkerCap:
    """An effective Dataflow worker cap (``None``: dit emits none) and its source."""

    workers: int | None
    source: str


def _int_at_least(value: str, *, name: str, minimum: int) -> int:
    """``value`` as an integer of at least ``minimum``; ``SystemExit`` naming
    ``name`` otherwise."""
    try:
        number = int(value)
    except ValueError:
        raise SystemExit(f"error: {name} must be an integer; got {value!r}.") from None
    if number < minimum:
        raise SystemExit(f"error: {name} must be >= {minimum}; got {number}.")
    return number


def _positive_int(value: str, *, name: str) -> int:
    """``value`` as an integer of at least 1; ``SystemExit`` naming ``name`` otherwise."""
    return _int_at_least(value, name=name, minimum=1)


def max_num_workers_type(value: str) -> int:
    """argparse ``type`` for ``--max-num-workers``: an integer of at least 1.

    Raises ``SystemExit`` with the reason, like :func:`validate_experiment_id`,
    so a bad value fails before any cloud call.
    """
    return _positive_int(value, name=MAX_NUM_WORKERS_FLAG)


def max_num_workers_ceiling(environ: Mapping[str, str] = os.environ) -> int | None:
    """The validated ``DIT_MAX_NUM_WORKERS_CEILING``, or ``None`` when unset or empty.

    Read when a run starts (not at import), and validated like the flag, so a
    bad value fails before any cloud call.
    """
    raw = environ.get(MAX_NUM_WORKERS_CEILING_ENV, "").strip()
    return _positive_int(raw, name=MAX_NUM_WORKERS_CEILING_ENV) if raw else None


def resolve_max_num_workers(
    cli: int | None, ceiling: int | None, default: int | None, budget: int | None = None,
) -> WorkerCap:
    """The effective cap from the flag, the ceiling, the default and the
    budget's per-job cap. Pure.

    The explicit flag wins outright, even above the ceiling and the budget.
    Otherwise the ceiling and the budget's cap each lower the default and
    never raise it; with no default of its own (``None``), the lower of the
    two is the cap. On a tie the default is kept, then the ceiling. Otherwise
    the default applies. Every workflow and pipe-segment step resolves through
    here, so none can order them differently.
    """
    if cli is not None:
        return WorkerCap(cli, CAP_FROM_CLI)
    limits = [
        (workers, source)
        for workers, source in ((ceiling, CAP_FROM_CEILING), (budget, CAP_FROM_BUDGET))
        if workers is not None
    ]
    # min keeps the first of equal values: the ceiling before the budget.
    lowest = min(limits, key=lambda limit: limit[0], default=None)
    if lowest is not None and (default is None or lowest[0] < default):
        return WorkerCap(*lowest)
    return WorkerCap(default, CAP_FROM_DEFAULT)


def worker_cap(
    cli: int | None,
    *,
    default: int | None,
    budget: int | None = None,
    environ: Mapping[str, str] = os.environ,
) -> WorkerCap:
    """:func:`resolve_max_num_workers` with the ceiling read from ``environ``.

    Workflows call it in ``parse_args`` on the parsed ``--max-num-workers``;
    ``budget`` is the per-job cap of the run's vCPU budget (section a3b), or
    ``None`` when the workflow does not apply one.
    """
    return resolve_max_num_workers(cli, max_num_workers_ceiling(environ), default, budget)


def describe_worker_cap(cap: WorkerCap) -> str:
    """E.g. ``"4 (default)"``, ``"10 (ceiling)"``, ``"25 (budget)"``, ``"30 (cli)"``."""
    shown = "unset" if cap.workers is None else str(cap.workers)
    return f"{shown} ({cap.source})"


def log_worker_caps(caps: Mapping[str, WorkerCap]) -> None:
    """Log each scope's effective cap and its source. Call once per run."""
    logger.info(
        "Dataflow worker cap: %s",
        ", ".join(f"{scope} {describe_worker_cap(cap)}" for scope, cap in caps.items()),
    )


def add_max_num_workers_arg(
    parser: argparse.ArgumentParser,
    *,
    default: int | None,
    help_detail: str = "",
    default_text: str | None = None,
) -> None:
    """Add ``--max-num-workers`` (the Dataflow autoscaling ceiling per job).

    The parsed value is ``None`` unless the flag is given, so that
    :func:`worker_cap` can tell an explicit value from the default; resolve it
    with ``worker_cap(args.max_num_workers, default=...)`` (or the budget
    helpers of section a3b) and emit the result with
    :func:`max_num_workers_options`. ``default`` is the workflow's cap, shown
    in the help, or ``None`` when it has none of its own. ``help_detail`` says
    what the default is sized for, or what applies when it is ``None``.
    ``default_text`` replaces the help's default clause, for a workflow whose
    default is derived (pipe-segment's mode equivalence, from the budget).
    """
    shown = "unset" if default is None else str(default)
    clause = default_text or (
        f"Default: {shown}, lowered (never raised) to ${MAX_NUM_WORKERS_CEILING_ENV} "
        f"when that is set, and to what the run's {VCPU_BUDGET_FLAG} allows per job."
    )
    parser.add_argument(
        MAX_NUM_WORKERS_FLAG, type=max_num_workers_type, default=None,
        help=(
            f"Dataflow autoscaling ceiling per job (Beam's --max_num_workers). "
            f"{clause} An explicit value wins over all of them. Dataflow runner only. "
            f"It does not affect output, so it is not part of the cache key."
            + (f" {help_detail}" if help_detail else "")
        ),
    )


def max_num_workers_options(max_num_workers: int | None) -> list[str]:
    """Beam option tokens for the cap: ``["--max_num_workers=N"]``, or ``[]``
    when ``max_num_workers`` is ``None``."""
    if max_num_workers is None:
        return []
    return [f"--max_num_workers={max_num_workers}"]


# --------------------------------------------------------------------------
# (a3) Dataflow worker IPs and sizing
# --------------------------------------------------------------------------
# Every DIT Dataflow job runs with private worker IPs, as production does.
# DIT's subnetwork reaches Google's APIs without external IPs, so a public IP
# buys nothing and uses up external-IP quota that production shares. Each
# workflow emits NO_PUBLIC_IPS_OPTION in its Dataflow options; pipe-gaps goes
# through gfw-common, whose own default is already private (see
# workflows/pipe_gaps/mode_equivalence.py).
#
# The worker machine type and boot disk size (--worker-machine-type,
# --disk-size-gb) default to PRODUCTION's sizing for the production step each
# workflow step mirrors (owner rule, 2026-10-23). Each workflow holds them as a
# hand-written per-step constant citing composer-dags-production's rendered
# snapshots, until PIPELINE-4700 reads them from composer as data. Production
# machine types cost more per worker-hour than a small run needs, so a run
# that keeps them on non-production data (the AIS staging cohort) logs a cost
# hint (log_production_sizing_hint): overriding is encouraged there. Worker
# caps are separate (section (a2)) and do not follow this rule.
#
# Sizing changes how fast a job runs and whether it runs out of memory, never
# what it writes: output must not depend on it, so it stays out of every cache
# key, like the worker cap.
#
# The more specific setting wins, field by field (resolve_worker_sizing):
#   1. the flag on the command line;
#   2. else the step's production-mirrored default (with --baseline-production,
#      the production target's);
#   3. else nothing is emitted (production passes no sizing for that step).

NO_PUBLIC_IPS_OPTION = "--no_use_public_ips"
WORKER_MACHINE_TYPE_FLAG = "--worker-machine-type"
DISK_SIZE_GB_FLAG = "--disk-size-gb"
#: Dataflow's smallest accepted boot disk is 10 GB.
MIN_DISK_SIZE_GB = 10

#: Beam's flag for the machine type. gfw-common merges options by option
#: name, so the in-process pipe-gaps path passes the alias ``--machine_type``.
MACHINE_TYPE_OPTION = "--worker_machine_type"


@dataclass(frozen=True)
class WorkerSizing:
    """A Dataflow worker machine type and boot disk size in GB. A ``None``
    field is not emitted, so the pipeline CLI's own default applies."""

    machine_type: str | None = None
    disk_size_gb: int | None = None


#: Neither field set: dit emits no sizing option.
UNSET_WORKER_SIZING = WorkerSizing()


def machine_type_type(value: str) -> str:
    """argparse ``type`` for ``--worker-machine-type``: a non-empty string,
    stripped. Raises ``SystemExit`` before any cloud call otherwise."""
    machine_type = value.strip()
    if not machine_type:
        raise SystemExit(
            f"error: {WORKER_MACHINE_TYPE_FLAG} must be a non-empty machine type; got {value!r}."
        )
    return machine_type


def disk_size_gb_type(value: str) -> int:
    """argparse ``type`` for ``--disk-size-gb``: an integer of at least
    :data:`MIN_DISK_SIZE_GB`. Raises ``SystemExit`` otherwise."""
    return _int_at_least(value, name=DISK_SIZE_GB_FLAG, minimum=MIN_DISK_SIZE_GB)


def _describe_defaults(defaults: Mapping[str, WorkerSizing], field: str, unit: str = "") -> str:
    """One field of per-step defaults for a help text: ``"e2-highmem-4"`` when
    every step agrees, else ``"segment e2-standard-4, segment_info unset"``."""
    def shown(value: object) -> str:
        return "unset" if value is None else f"{value}{unit}"

    values = {step: getattr(sizing, field) for step, sizing in defaults.items()}
    if len(set(values.values())) == 1:
        return shown(next(iter(values.values())))
    return ", ".join(f"{step} {shown(value)}" for step, value in values.items())


def add_worker_sizing_args(
    parser: argparse.ArgumentParser,
    *,
    defaults: Mapping[str, WorkerSizing] | None,
    help_detail: str = "",
) -> None:
    """Add ``--worker-machine-type`` and ``--disk-size-gb``, both ``None``
    unless given. Read them with :func:`worker_sizing_from_args`, resolve them
    against each step's default with :func:`resolve_worker_sizing`, and emit
    the result with :func:`worker_sizing_options`.

    ``defaults`` maps each step to its production-mirrored sizing, shown in
    the help; ``None`` when the workflow has none of its own, in which case
    ``help_detail`` must say what applies."""
    rule = (
        "An explicit value wins; on non-production data (e.g. the AIS staging cohort) "
        "pass a smaller one to save cost. Dataflow runner only. It changes speed and "
        "out-of-memory behaviour, never output, so it is not part of the cache key."
        + (f" {help_detail}" if help_detail else "")
    )

    def default_clause(field: str, unit: str = "") -> str:
        if defaults is None:
            return ""
        return f"Default, mirroring production: {_describe_defaults(defaults, field, unit)}. "

    parser.add_argument(
        WORKER_MACHINE_TYPE_FLAG, type=machine_type_type, default=None,
        help=(f"Dataflow worker machine type (Beam's --worker_machine_type). "
              f"{default_clause('machine_type')}{rule}"),
    )
    parser.add_argument(
        DISK_SIZE_GB_FLAG, type=disk_size_gb_type, default=None,
        help=(f"Dataflow worker boot disk size in GB (Beam's --disk_size_gb), at least "
              f"{MIN_DISK_SIZE_GB}. {default_clause('disk_size_gb', ' GB')}{rule}"),
    )


def worker_sizing_from_args(args: argparse.Namespace) -> WorkerSizing:
    """The sizing given on the command line (``None`` where a flag is absent)."""
    return WorkerSizing(machine_type=args.worker_machine_type, disk_size_gb=args.disk_size_gb)


def resolve_worker_sizing(
    cli: WorkerSizing, default: WorkerSizing = UNSET_WORKER_SIZING,
) -> WorkerSizing:
    """Field by field, an explicit value wins over the default. Pure."""
    return replace(default, **{
        field.name: getattr(cli, field.name)
        for field in fields(cli)
        if getattr(cli, field.name) is not None
    })


def worker_sizing_options(
    sizing: WorkerSizing, *, machine_type_option: str = MACHINE_TYPE_OPTION,
) -> list[str]:
    """Beam option tokens for the set fields, e.g.
    ``["--worker_machine_type=e2-highmem-4", "--disk_size_gb=50"]``; ``[]``
    when neither is set."""
    return [
        *([f"{machine_type_option}={sizing.machine_type}"] if sizing.machine_type else []),
        *([f"--disk_size_gb={sizing.disk_size_gb}"] if sizing.disk_size_gb is not None else []),
    ]


def worker_sizing_argv(sizing: WorkerSizing) -> list[str]:
    """dit flags for the set fields, to forward the sizing to another dit
    workflow (``cross_version_ais.py`` to every binding's ``ais.py``)."""
    return [
        *([WORKER_MACHINE_TYPE_FLAG, sizing.machine_type] if sizing.machine_type else []),
        *([DISK_SIZE_GB_FLAG, str(sizing.disk_size_gb)] if sizing.disk_size_gb is not None else []),
    ]


def describe_worker_sizing(sizing: WorkerSizing) -> str:
    """E.g. ``"machine type e2-highmem-4, disk 50 GB"``; ``unset`` for a
    ``None`` field."""
    disk = "unset" if sizing.disk_size_gb is None else f"{sizing.disk_size_gb} GB"
    return f"machine type {sizing.machine_type or 'unset'}, disk {disk}"


def log_worker_sizings(sizings: Mapping[str, WorkerSizing]) -> None:
    """Log each scope's sizing. Call once per run."""
    logger.info(
        "Dataflow worker sizing: %s",
        "; ".join(f"{scope} {describe_worker_sizing(s)}" for scope, s in sizings.items()),
    )


#: Dataset prefix of the AIS staging cohort (pipe_ais_test_<snapshot date>,
#: README § Source data targets): the non-production source the cost hint
#: looks for.
STAGING_DATASET_PREFIX = "pipe_ais_test_"
#: Projects that hold staging data only (``dit.cohorts.STAGING_DATALAKE``).
STAGING_PROJECTS = ("gfw-int-ais-staging-datalake",)


def is_staging_source(table: str) -> bool:
    """Whether ``table`` (``project.dataset.table``) is staging data: the 2020
    AIS staging cohort, or the staging datalake (since 2026-12-09)."""
    parts = table.split(".")
    return len(parts) == 3 and (
        parts[1].startswith(STAGING_DATASET_PREFIX) or parts[0] in STAGING_PROJECTS
    )


def production_sizing_hint(
    cli: WorkerSizing,
    sizings: Mapping[str, WorkerSizing],
    sources: Sequence[str | None],
) -> str | None:
    """The cost hint for a run that keeps a production-mirrored sizing on
    non-production sources, or ``None``. Pure.

    ``cli`` is the sizing given on the command line, ``sizings`` each step's
    resolved sizing, ``sources`` the tables the run reads (``None`` entries are
    ignored). A field counts as production-mirrored when the flag is absent and
    a step's default sets it."""
    staging = sorted({s for s in sources if s and is_staging_source(s)})
    mirrored = {
        step: sizing for step, sizing in sizings.items()
        if any(getattr(cli, f.name) is None and getattr(sizing, f.name) is not None
               for f in fields(sizing))
    }
    if not staging or not mirrored:
        return None
    steps = "; ".join(f"{step} {describe_worker_sizing(s)}" for step, s in mirrored.items())
    more = f" and {len(staging) - 1} more" if len(staging) > 1 else ""
    return (
        f"cost hint: the Dataflow worker sizing mirrors production ({steps}), but this "
        f"run reads non-production data ({staging[0]}{more}). Production machine types "
        f"cost more per worker-hour than a small run needs: consider a smaller "
        f"{WORKER_MACHINE_TYPE_FLAG} / {DISK_SIZE_GB_FLAG}. Output does not depend on them."
    )


def log_production_sizing_hint(
    cli: WorkerSizing,
    sizings: Mapping[str, WorkerSizing],
    sources: Sequence[str | None],
) -> None:
    """Log :func:`production_sizing_hint` as a warning when there is one.
    Never prompts or blocks."""
    hint = production_sizing_hint(cli, sizings, sources)
    if hint is not None:
        logger.warning(hint)


def long_job_memory_hint(
    cli: WorkerSizing,
    *,
    step: str,
    sizing: WorkerSizing,
    data_sources: Sequence[str | None],
    longest_job_days: int,
    sized_for_days: int,
    suggested_machine_type: str,
) -> str | None:
    """The warning for a job longer than its mirrored machine type was sized
    for, on data outside the staging cohort, or ``None``. Pure.

    The opposite case of :func:`production_sizing_hint`: production sizes some
    steps for its daily job (``sized_for_days`` days), and a DIT job over more
    days of production-scale data may need more memory. It fires when
    ``step``'s machine type is its mirrored default (``cli`` sets none and
    ``sizing`` does), a table of ``data_sources`` is not in the staging cohort
    (``None`` entries are ignored), and ``longest_job_days`` exceeds
    ``sized_for_days``."""
    outside = sorted({s for s in data_sources if s and not is_staging_source(s)})
    if (cli.machine_type is not None or sizing.machine_type is None or not outside
            or longest_job_days <= sized_for_days):
        return None
    return (
        f"memory hint: {step} runs a job of {longest_job_days} days on data outside the "
        f"staging cohort ({outside[0]}) on {sizing.machine_type}, the machine type mirrored "
        f"from production's daily run, which is sized for {sized_for_days} day(s). "
        f"Consider {WORKER_MACHINE_TYPE_FLAG} {suggested_machine_type}, production's "
        f"choice for longer jobs. Output does not depend on it."
    )


# --------------------------------------------------------------------------
# (a3b) vCPU budget of a run (owner decision, 2026-12-10)
# --------------------------------------------------------------------------
# A worker cap bounds one job. A run may hold several jobs at once (variants
# side by side, modes with --parallel, bindings in parallel), so its total
# use of the project's regional CPU quota is the cap times the jobs at once
# times the vCPUs per worker. world-fishing-827 ("gfw-google", us-central1)
# has a CPUS quota of 1,780; production's own use peaks near 1,650 vCPU
# around 03:00 to 05:00 UTC (the daily DAGs) and is about 600 to 850 in the
# day (Cloud Monitoring's quota metrics, read 2026-12-10). The budget is the
# most vCPUs one DIT run's Dataflow jobs may use at once: --vcpu-budget N,
# else $DIT_VCPU_BUDGET, else 400.
#
# Per job, the budget allows budget // (jobs at once x vCPUs per worker)
# workers (budget_worker_cap). How a workflow uses it:
#   * pipe-segment's mode equivalence derives its default cap from it
#     (worker_cap_from_budget): 25 workers per job for the default run's four
#     variants side by side on e2-standard-4, 100 with --no-parallel;
#   * every other Dataflow workflow takes it as a ceiling only
#     (worker_cap_within_budget): it lowers a default cap that would make the
#     run exceed the budget and never raises one. Their default runs are under
#     the budget, so their caps do not change.
# An explicit --max-num-workers wins over the budget, as over the ceiling; a
# run that then exceeds the budget logs a warning (vcpu_budget_warning) and
# is never refused. Runner-only, like the cap: not part of any cache key.

VCPU_BUDGET_FLAG = "--vcpu-budget"
VCPU_BUDGET_ENV = "DIT_VCPU_BUDGET"
DEFAULT_VCPU_BUDGET = 400

#: Where a run's budget came from; logged once per run.
BUDGET_FROM_CLI = "cli"
BUDGET_FROM_ENV = "env"
BUDGET_FROM_DEFAULT = "default"


def vcpu_budget_type(value: str) -> int:
    """argparse ``type`` for ``--vcpu-budget``: an integer of at least 1.
    Raises ``SystemExit`` before any cloud call otherwise."""
    return _positive_int(value, name=VCPU_BUDGET_FLAG)


def vcpu_budget_from_env(environ: Mapping[str, str] = os.environ) -> int | None:
    """The validated ``DIT_VCPU_BUDGET``, or ``None`` when unset or empty.

    Read when a run parses its arguments (not at import), and validated like
    the flag, so a bad value fails before any cloud call."""
    raw = environ.get(VCPU_BUDGET_ENV, "").strip()
    return _positive_int(raw, name=VCPU_BUDGET_ENV) if raw else None


def resolve_vcpu_budget(
    cli: int | None, environ: Mapping[str, str] = os.environ,
) -> tuple[int, str]:
    """``(budget, source)``: the flag, else ``DIT_VCPU_BUDGET``, else 400."""
    if cli is not None:
        return cli, BUDGET_FROM_CLI
    from_env = vcpu_budget_from_env(environ)
    if from_env is not None:
        return from_env, BUDGET_FROM_ENV
    return DEFAULT_VCPU_BUDGET, BUDGET_FROM_DEFAULT


def add_vcpu_budget_arg(parser: argparse.ArgumentParser, *, help_detail: str = "") -> None:
    """Add ``--vcpu-budget N`` (``None`` unless given). Resolve it with the
    budget helpers below, which read ``DIT_VCPU_BUDGET`` when it is absent."""
    parser.add_argument(
        VCPU_BUDGET_FLAG, type=vcpu_budget_type, default=None, metavar="N",
        help=(
            f"Most vCPUs this run's Dataflow jobs may use at once, all jobs together "
            f"(worker cap x jobs at once x vCPUs per worker). Default "
            f"${VCPU_BUDGET_ENV}, else {DEFAULT_VCPU_BUDGET}. world-fishing-827 shares "
            f"its regional CPU quota (1,780) with production, whose daily DAGs use up to "
            f"about 1,650 vCPU around 03:00 to 05:00 UTC: avoid large runs then. An "
            f"explicit {MAX_NUM_WORKERS_FLAG} wins over the budget (a run that then "
            f"exceeds it logs a warning). Dataflow runner only; not part of the cache key."
            + (f" {help_detail}" if help_detail else "")
        ),
    )


#: A custom machine type: an optional series, ``custom``, the vCPUs and the
#: memory in MB, optionally ``-ext`` (``e2-custom-4-10752``, ``custom-2-12288``,
#: ``n2-custom-8-65536-ext``).
_CUSTOM_MACHINE_RE = re.compile(r"^(?:[a-z][a-z0-9]*-)?custom-(\d+)-\d+(?:-ext)?$")
#: A predefined machine type: series, class, vCPUs, optionally a suffix
#: (``e2-standard-4``, ``n2-highmem-8``, ``c3-standard-4-lssd``).
_PREDEFINED_MACHINE_RE = re.compile(r"^[a-z][a-z0-9]*-[a-z]+-(\d+)(?:-[a-z0-9]+)?$")


def machine_vcpus(machine_type: str | None) -> int:
    """vCPUs per worker of a Compute Engine machine type, read from its name. Pure.

    ``e2-standard-4`` 4, ``e2-highmem-2`` 2, ``e2-custom-4-10752`` 4,
    ``n2-standard-8`` 8, ``custom-2-12288`` 2. Raises ``ValueError`` for
    ``None`` and for a name that states no vCPU count, such as the shared-core
    ``e2-medium`` or a custom shared-core type (``e2-custom-medium-4096``):
    the budget cannot be checked without one."""
    name = (machine_type or "").strip()
    match = _CUSTOM_MACHINE_RE.match(name) or _PREDEFINED_MACHINE_RE.match(name)
    if not match or int(match.group(1)) < 1:
        shown = "no machine type" if not name else f"machine type {name!r}"
        raise ValueError(
            f"the vCPUs per worker of {shown} cannot be read from its name (expected "
            f"e.g. e2-standard-4 or e2-custom-4-10752)"
        )
    return int(match.group(1))


def budget_worker_cap(budget: int, *, jobs_at_once: int, vcpus_per_worker: int) -> int:
    """Workers per job that keep ``jobs_at_once`` concurrent jobs within
    ``budget`` vCPUs: ``budget // (jobs_at_once x vcpus_per_worker)``, at least
    1 (a budget too small even for one worker per job is reported by
    :func:`vcpu_budget_warning`). Pure."""
    if jobs_at_once < 1 or vcpus_per_worker < 1:
        raise ValueError(
            f"jobs_at_once and vcpus_per_worker must be >= 1; got {jobs_at_once} and "
            f"{vcpus_per_worker}"
        )
    return max(1, budget // (jobs_at_once * vcpus_per_worker))


@dataclass(frozen=True)
class VcpuBudget:
    """A run's vCPU budget, what it allows and the cap it led to.

    ``jobs_at_once`` is the most Dataflow jobs the run holds at once (0: none,
    then the budget does not apply). ``vcpus_per_worker`` is the largest vCPU
    count among the run's machine types, ``None`` when one of them names none
    (``unreadable`` then says why). ``budget_cap`` is the per-job cap the budget
    allows (:func:`budget_worker_cap`), ``None`` when it could not be worked
    out. ``cap`` is the effective cap. ``lifted_by`` names the flag that lifted
    the budget: its per-job cap is still worked out, but not applied."""

    budget: int
    budget_source: str
    jobs_at_once: int
    vcpus_per_worker: int | None
    budget_cap: int | None
    cap: WorkerCap
    unreadable: str | None = None
    lifted_by: str | None = None

    @property
    def peak_vcpus(self) -> int | None:
        """The most vCPUs the run's jobs may use at once with the effective
        cap, or ``None`` when that cannot be worked out."""
        if self.cap.workers is None or self.vcpus_per_worker is None or not self.jobs_at_once:
            return None
        return self.cap.workers * self.jobs_at_once * self.vcpus_per_worker


def _largest_vcpus(machine_types: Sequence[str | None]) -> tuple[int | None, str | None]:
    """``(largest vCPUs, None)`` over ``machine_types``, or ``(None, reason)``
    when one of them (or the list) names no vCPU count."""
    try:
        return max(machine_vcpus(m) for m in (list(machine_types) or [None])), None
    except ValueError as exc:
        return None, str(exc)


def worker_cap_within_budget(
    cli: int | None,
    *,
    default: int | None,
    vcpu_budget: int | None,
    jobs_at_once: int,
    machine_types: Sequence[str | None],
    environ: Mapping[str, str] = os.environ,
    lifted_by: str | None = None,
) -> VcpuBudget:
    """A workflow's cap with the run's vCPU budget as a ceiling only.

    ``cli`` is the parsed ``--max-num-workers``, ``vcpu_budget`` the parsed
    ``--vcpu-budget``, ``jobs_at_once`` the most Dataflow jobs the run holds at
    once, ``machine_types`` those its jobs may run on (the largest counts). The
    budget's per-job cap lowers the default like ``DIT_MAX_NUM_WORKERS_CEILING``
    and never raises it; the flag wins (:func:`resolve_max_num_workers`). With
    no Dataflow job (``jobs_at_once`` 0), or a machine type whose vCPUs its
    name does not state, the budget is not applied and the cap is what it was
    (:func:`vcpu_budget_warning` says so for the latter). ``lifted_by``, a
    flag the run was given (port visits' ``--allow-many-workers``), lifts the
    budget: the cap is the flag, else the default lowered by the ceiling, and
    :func:`vcpu_budget_warning` warns when the run then exceeds the budget."""
    budget, source = resolve_vcpu_budget(vcpu_budget, environ)
    vcpus, unreadable = (None, None) if jobs_at_once < 1 else _largest_vcpus(machine_types)
    budget_cap = (
        None if vcpus is None
        else budget_worker_cap(budget, jobs_at_once=jobs_at_once, vcpus_per_worker=vcpus)
    )
    applied = None if lifted_by else budget_cap
    cap = worker_cap(cli, default=default, budget=applied, environ=environ)
    return VcpuBudget(
        budget, source, max(jobs_at_once, 0), vcpus, budget_cap, cap, unreadable, lifted_by,
    )


def worker_cap_from_budget(
    cli: int | None,
    *,
    vcpu_budget: int | None,
    jobs_at_once: int,
    machine_type: str | None,
    environ: Mapping[str, str] = os.environ,
) -> VcpuBudget:
    """A workflow's cap derived from the run's vCPU budget: the budget's per-job
    cap is the default, lowered by ``DIT_MAX_NUM_WORKERS_CEILING``; the flag wins.

    For a workflow sized by the budget (pipe-segment's mode equivalence).
    ``jobs_at_once`` below 1 (no Dataflow job) counts as one, so the cap is
    still defined. A machine type whose vCPUs its name does not state raises
    ``SystemExit`` naming the fix, unless the flag sets the cap or no job runs
    on Dataflow (``jobs_at_once`` below 1): then no budget cap is derived (the
    cap is the flag, else the ceiling, else unset) and
    :func:`vcpu_budget_warning` says so."""
    budget, source = resolve_vcpu_budget(vcpu_budget, environ)
    vcpus, unreadable = _largest_vcpus([machine_type])
    if vcpus is None:
        if cli is None and jobs_at_once >= 1:
            raise SystemExit(
                f"error: {unreadable}, so the worker cap cannot be derived from the vCPU "
                f"budget. Pass {MAX_NUM_WORKERS_FLAG} N to set it, or a machine type whose "
                f"name states its vCPUs."
            )
        cap = worker_cap(cli, default=None, environ=environ)
        return VcpuBudget(budget, source, max(jobs_at_once, 0), None, None, cap, unreadable)
    jobs = max(jobs_at_once, 1)
    budget_cap = budget_worker_cap(budget, jobs_at_once=jobs, vcpus_per_worker=vcpus)
    cap = worker_cap(cli, default=None, budget=budget_cap, environ=environ)
    return VcpuBudget(budget, source, max(jobs_at_once, 0), vcpus, budget_cap, cap)


def describe_vcpu_budget(plan: VcpuBudget) -> str:
    """The run log's line on the budget. Pure. E.g. ``"vCPU budget: 400
    (default); 4 Dataflow job(s) at once x 4 vCPU per worker allow 25 workers
    per job; worker cap 25 (budget): up to 400 vCPU at once"``."""
    head = f"vCPU budget: {plan.budget} ({plan.budget_source})"
    if not plan.jobs_at_once:
        return f"{head}; no Dataflow job, so it does not apply"
    if plan.vcpus_per_worker is None:
        return f"{head}; not applied: {plan.unreadable}"
    lifted = f", not applied ({plan.lifted_by} lifts the budget)" if plan.lifted_by else ""
    return (
        f"{head}; {plan.jobs_at_once} Dataflow job(s) at once x {plan.vcpus_per_worker} vCPU "
        f"per worker allow {plan.budget_cap} worker(s) per job{lifted}; worker cap "
        f"{describe_worker_cap(plan.cap)}: up to {plan.peak_vcpus} vCPU at once"
    )


def vcpu_budget_warning(plan: VcpuBudget) -> str | None:
    """The warning for a run that may exceed its budget, or whose budget could
    not be checked; ``None`` otherwise. Pure. Never a refusal: an explicit
    ``--max-num-workers`` wins, a flag in ``plan.lifted_by`` lifts the budget,
    and a budget too small for one worker per job still runs one."""
    if not plan.jobs_at_once:
        if plan.vcpus_per_worker is None and plan.unreadable:
            return (
                f"vCPU budget: not applied: {plan.unreadable}. No job runs on Dataflow, so "
                f"no cap is derived from the budget; a run with Dataflow jobs needs "
                f"{MAX_NUM_WORKERS_FLAG} or a machine type whose name states its vCPUs."
            )
        return None
    if plan.vcpus_per_worker is None:
        return (
            f"vCPU budget: not checked: {plan.unreadable}. The run's jobs may use more than "
            f"{plan.budget} vCPU at once; set {MAX_NUM_WORKERS_FLAG} with that in mind."
        )
    peak = plan.peak_vcpus
    if peak is None or peak <= plan.budget:
        return None
    if plan.lifted_by and plan.cap.source != CAP_FROM_CLI:
        return (
            f"vCPU budget lifted by {plan.lifted_by}: {plan.jobs_at_once} Dataflow job(s) at "
            f"once x {plan.cap.workers} worker(s) = up to "
            f"{plan.jobs_at_once * plan.cap.workers} workers, x {plan.vcpus_per_worker} vCPU = "
            f"up to {peak} vCPU at once, above the budget of {plan.budget}, which would allow "
            f"{plan.budget_cap} worker(s) per job. world-fishing-827 shares its regional CPU "
            f"quota with production."
        )
    why = (
        f"an explicit {MAX_NUM_WORKERS_FLAG} {plan.cap.workers} wins over the budget"
        if plan.cap.source == CAP_FROM_CLI else
        "even one worker per job exceeds it"
    )
    return (
        f"vCPU budget exceeded: {plan.jobs_at_once} Dataflow job(s) at once x "
        f"{plan.cap.workers} worker(s) x {plan.vcpus_per_worker} vCPU = up to {peak} vCPU, "
        f"above the budget of {plan.budget} ({why}). world-fishing-827 shares its regional "
        f"CPU quota with production. Lower {MAX_NUM_WORKERS_FLAG}, run fewer jobs at once, "
        f"or raise {VCPU_BUDGET_FLAG} if you mean it."
    )


def log_vcpu_budget(plans: Mapping[str, VcpuBudget]) -> None:
    """Log each scope's budget line, and its warning when there is one. Call
    once per run, next to :func:`log_worker_caps`."""
    for scope, plan in plans.items():
        prefix = "" if len(plans) == 1 else f"{scope}: "
        logger.info("%s%s", prefix, describe_vcpu_budget(plan))
        warning = vcpu_budget_warning(plan)
        if warning is not None:
            logger.warning("%s%s", prefix, warning)


# --------------------------------------------------------------------------
# (a4) DirectRunner for short jobs of a Dataflow run (owner request, 2026-11-24)
# --------------------------------------------------------------------------
#
# A Dataflow job spends about two minutes starting workers and two stopping
# them, whatever its size. On a small cohort a one-day job does about a
# minute of work inside a six-minute job. ``--direct-runner-max-days N`` runs
# every job covering N days or fewer on Beam's DirectRunner, inside the same
# container that would otherwise submit it, and leaves longer jobs on
# Dataflow. Chosen by hand: DIT does not judge when the two runners agree.
# The run's own comparison checks it, whenever a short job's output is
# compared with a longer job's on Dataflow.

RUNNER_DATAFLOW = "dataflow"
RUNNER_DOCKER = "docker"


def _positive_days(value: str) -> int:
    return _int_at_least(value, name="--direct-runner-max-days", minimum=1)


def add_direct_runner_max_days_arg(
    parser: argparse.ArgumentParser, *, help_detail: str = "",
) -> None:
    """Add ``--direct-runner-max-days`` (default ``None``: every job on the
    run's ``--runner``). ``help_detail`` is appended to the help (default:
    nothing, the help unchanged)."""
    parser.add_argument(
        "--direct-runner-max-days", type=_positive_days, default=None, metavar="N",
        help="With --runner dataflow: run every job that covers N days or fewer on "
             "DirectRunner inside the container instead of submitting it to Dataflow; "
             "longer jobs stay on Dataflow. Meant for small inputs, such as the staging "
             "cohort's daily jobs, where Dataflow's start-up and shutdown (about four "
             "minutes a job) dwarf the work. DirectRunner runs the same code in one "
             "process; DIT does not check that both runners give the same output, but "
             "the run's comparison does whenever such a job is compared with a longer "
             "one on Dataflow. Default: off." + (f" {help_detail}" if help_detail else ""),
    )


def runner_for_days(runner: str, days: int, direct_runner_max_days: int | None) -> str:
    """The runner one job runs on: ``runner``, except a Dataflow run's job of
    at most ``direct_runner_max_days`` days, which runs on DirectRunner
    (``RUNNER_DOCKER``). Pure."""
    if runner == RUNNER_DATAFLOW and direct_runner_max_days is not None \
            and days <= direct_runner_max_days:
        return RUNNER_DOCKER
    return runner


def check_direct_runner_max_days(runner: str, direct_runner_max_days: int | None) -> None:
    """Refuse ``--direct-runner-max-days`` on a run that is not on Dataflow,
    where it would change nothing and so read as if it had."""
    if direct_runner_max_days is not None and runner != RUNNER_DATAFLOW:
        raise SystemExit(
            f"error: --direct-runner-max-days moves short jobs of a Dataflow run to "
            f"DirectRunner; with --runner {runner} every job already runs there."
        )


# --------------------------------------------------------------------------
# (b) Experiment-id helpers
# --------------------------------------------------------------------------
# BQ-table-name-safe slug; max 32 chars. Compiled once.
EXPERIMENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")


def default_experiment_id() -> str:
    """Auto-generate a per-invocation experiment id when none is provided.

    The literal ``solo_`` prefix marks "not part of a cross-version
    experiment" so BQ filtering can ignore them.
    """
    return f"solo_{uuid.uuid4().hex[:6]}"


def validate_experiment_id(value: str) -> str:
    if not EXPERIMENT_ID_RE.match(value):
        raise SystemExit(
            f"error: invalid --experiment-id {value!r}: must match "
            f"{EXPERIMENT_ID_RE.pattern} (BQ-table-name safe; max 32 chars)."
        )
    return value


def add_experiment_id_arg(parser: argparse.ArgumentParser) -> None:
    """Add ``--experiment-id`` (with env-var fallback + auto-default)."""
    env_experiment_id = os.environ.get("DIT_EXPERIMENT_ID") or None
    parser.add_argument(
        "--experiment-id",
        type=validate_experiment_id,
        default=(
            validate_experiment_id(env_experiment_id)
            if env_experiment_id
            else default_experiment_id()
        ),
        help="Slug prepended to the output-table suffix (<experiment_id>_<commit>_<uuid>) "
             "for cross-version run linkage. Env-var fallback DIT_EXPERIMENT_ID. "
             "Auto-default solo_<6-hex> when unset. Regex ^[a-z0-9][a-z0-9_-]{0,31}$. "
             "Bypassed entirely when --suffix is set.",
    )


# --------------------------------------------------------------------------
# (b2) Mode-subset selection
# --------------------------------------------------------------------------
# Shared by every mode-family workflow (pipe-gaps mode_equivalence,
# port-visits ais, pipe-events fishing, encounters ais/vms) plus the
# cross_version_ais and cross_version_fishing wrappers. Identical
# parse-and-validate needs -> shared, per the duplicate-until-3 rule.

def parse_modes(raw: str, *, choices: Sequence[str]) -> list[str]:
    """Parse a comma-separated ``--modes`` value into a validated list.

    Returns the selection in **``choices`` order**, not CLI order, so
    ``--modes 3_bftruncate,1_bf`` and ``--modes 1_bf,3_bftruncate`` produce
    identical run order, comparison-pair order, and log output. Duplicates
    collapse. Whitespace around names is tolerated.

    Raises ``SystemExit`` (argparse-style) on an unknown or empty selection,
    naming the valid choices -- a typo'd mode silently running nothing would
    look exactly like a passing run.
    """
    return parse_choice_list(raw, choices=choices, flag="--modes", noun="mode")


def parse_choice_list(
    raw: str, *, choices: Sequence[str], flag: str, noun: str,
) -> list[str]:
    """Parse a comma-separated selection from ``choices`` (e.g. ``--steps``).

    Same rules as :func:`parse_modes`, which delegates here: the result is in
    ``choices`` order, duplicates collapse, surrounding whitespace is
    tolerated, and an empty or unknown selection raises ``SystemExit`` naming
    ``flag`` and the valid choices.
    """
    requested = [m.strip() for m in raw.split(",") if m.strip()]
    if not requested:
        raise SystemExit(
            f"error: {flag} must name at least one {noun}; valid: {','.join(choices)}"
        )
    choices_set = set(choices)
    requested_set = set(requested)
    # Report unknowns in the order given, so the message echoes what was typed.
    unknown = [m for m in requested if m not in choices_set]
    if unknown:
        raise SystemExit(
            f"error: unknown {noun}(s) {','.join(unknown)}; "
            f"valid: {','.join(choices)}"
        )
    return [m for m in choices if m in requested_set]


def add_modes_arg(
    parser: argparse.ArgumentParser,
    *,
    choices: Sequence[str],
    cached: bool = True,
    help_suffix: str = "",
    default: Sequence[str] | None = None,
) -> None:
    """Add ``--modes`` (comma-separated subset; defaults to all of ``choices``).

    ``default`` names the modes a run without the flag executes, when that is
    not all of them: a workflow with an expensive opt-in mode (pipe-segment's
    ``4_daily``, one job per day of the window) keeps it out of the default.

    The value stays a raw string on the namespace; call :func:`parse_modes`
    to validate it (workflows do this in their ``parse_args`` so a bad value
    fails before any cloud call).

    ``cached`` describes whether THIS workflow runs its modes through the run
    cache, because that changes what a subset actually buys the user: with a
    cache, a subset now is reused by a larger selection later; without one
    (pipe-events has no cache integration) a subset only saves time and cost
    on this invocation. Claiming the cache behaviour unconditionally would make
    the CLI help wrong for that consumer -- Copilot review on PR #71.
    """
    entries = tuple(choices if default is None else default)
    # A default may hold entries that are not plain modes (pipe-segment's
    # ``1_bf:full-history``). Then it is neither "all" nor a subset "of" the
    # modes, and the note only lists them -- Copilot review on PR #96.
    default_note = (
        "(all)" if entries == tuple(choices)
        else f"(of {','.join(choices)})" if set(entries) <= set(choices)
        else f"(modes: {','.join(choices)})"
    )
    default = ",".join(entries)
    reuse_note = (
        "Modes are cached independently, so running a subset now and more "
        "later reuses the earlier modes' output."
        if cached else
        "This workflow has no run cache, so a subset saves time and cost on "
        "this invocation only -- a later run re-executes the modes it needs."
    )
    parser.add_argument(
        "--modes", default=default,
        help=(
            f"Comma-separated subset of modes to run. Default: {default} {default_note}. "
            f"Use a subset for a cheap smoke (e.g. --modes {choices[0]}); "
            f"comparisons run only for pairs where both modes ran, and a "
            f"single-mode run performs no comparison at all. {reuse_note}"
            + (f" {help_suffix}" if help_suffix else "")
        ),
    )


# --------------------------------------------------------------------------
# (b3) Which variants are compared
# --------------------------------------------------------------------------
# Lifted from workflows/pipe_segment/ais.py (2026-12-02) when port visits'
# variants became the second consumer. A workflow's variants arrive in its
# canonical order; the first is the reference.

#: ``--compare``: each variant against the reference (the first selected), or
#: every pair. Owner decision for the segmenter, 2026-11-24: the reference by
#: default. A difference between two non-reference variants shows as a
#: difference of at least one of them from the reference, so every pair adds
#: comparisons to read, not findings; it stays available to tell which of two
#: variants moved. Either way a run passes only if every variant equals every
#: other, since table-check's verdict is an equality.
COMPARE_REFERENCE = "reference"
COMPARE_ALL_PAIRS = "all-pairs"
COMPARE_CHOICES = (COMPARE_REFERENCE, COMPARE_ALL_PAIRS)


def comparison_pairs(variants: Sequence[Any], compare: str = COMPARE_REFERENCE) -> list[tuple]:
    """The pairs compared: each variant with the reference (the first), or
    every pair with the reference's pairs first. Empty for fewer than two.
    Pure; works on any sequence (variants, labels, table names).

    Two edge cases differ from the copy in ``workflows/pipe_segment/ais.py``
    this was lifted from, neither reachable through that workflow's argparse
    (its ``--modes`` refuses an empty selection, ``--compare`` has ``choices``):
    an empty ``variants`` returns ``[]`` with ``reference`` (the copy raised
    ``ValueError`` unpacking it), and an unknown ``compare`` raises
    ``ValueError`` (the copy treated any value but ``all-pairs`` as
    ``reference``)."""
    if compare not in COMPARE_CHOICES:
        raise ValueError(f"compare {compare!r}; valid: {', '.join(COMPARE_CHOICES)}")
    if compare == COMPARE_ALL_PAIRS:
        return list(itertools.combinations(variants, 2))
    if not variants:
        return []
    reference, *others = variants
    return [(reference, other) for other in others]


# --------------------------------------------------------------------------
# (c) RunContext + resolve_run_context — the shared main() preamble
# --------------------------------------------------------------------------

def dit_commit() -> str:
    """Short git SHA of the dit checkout the workflow was loaded from.

    Best-effort — returns ``"unknown"`` outside a git repo (e.g. when
    dit is pip-installed from a tarball). The value is recorded for
    provenance only; it does NOT feed into the cache key (dit
    refactors shouldn't invalidate cache entries).
    """
    try:
        import dit
        # dit/__init__.py -> dit/ -> src/ -> repo root
        dit_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(dit.__file__))))
        return subprocess.check_output(
            ["git", "-C", dit_root, "rev-parse", "--short", "HEAD"],
            text=True, stderr=subprocess.DEVNULL,
        ).strip()
    except (subprocess.CalledProcessError, FileNotFoundError, ImportError):
        return "unknown"


@dataclass
class RunContext:
    """Per-``main()`` lineage context resolved once at the start of a run.

    Stamped onto the workflow's argparse namespace so downstream code (suffix
    building, cache wrapper, BQ labels) reads it from one place.
    """

    pipeline_commit: str
    unreviewed: bool
    pipeline_commit_parent: str | None
    worker_image: str
    worker_image_digest: str
    run_id: str
    dit_commit: str


def resolve_run_context(
    *,
    repo_dir: str,
    pipeline_name: str,
    runner: str,
    require_clean: bool,
    suffix: Optional[str],
    worker_image: str,
    default_worker_image: str,
    resolve_digest: bool = True,
    build_from_source: bool = False,
    check_images: Callable[[str, bool], None] | None = None,
) -> RunContext:
    """Resolve the committed ref, worker image, and per-run lineage context.

    Replicates the shared ``main()`` preamble of both workflows:

    * ``suffix is not None`` -> manual / cross-version escape hatch: record
      git state as-is (no auto-snapshot), classifying unreviewed when the tree
      is dirty OR the commit isn't merged into origin/main. Using only the
      dirty bit here would let a clean-but-unmerged worktree skip the
      worker-image auto-build.
    * otherwise -> ``resolve_pipeline_commit`` (auto-snapshots a dirty dataflow
      run + pushes; the cloud path supplies DIT_PIPELINE_COMMIT instead).

    Then resolves the snapshot parent, ensures a worker image exists (closing
    the submitter-vs-worker gap for unreviewed code), and generates the run id +
    dit commit.

    ``resolve_digest`` (default True): resolve the worker image to a
    content-addressable digest (falling back to the tag form on failure, with a
    warning). Set False for callers with no run-cache integration (e.g.
    pipe-events, pipe-segment, encounters) — the digest is unused there, so
    skipping the ~1-2s gcloud describe keeps the run-context resolution
    side-effect-free for them.

    ``build_from_source`` (default False): the docker-runner caller is opting
    out of registry-image consumption (the runner will build the container
    from the working tree via ``docker compose``, ignoring ``image_tag``).
    When True, :func:`ensure_pipeline_image` is bypassed entirely — no
    unnecessary kaniko build is incurred for an image the runner won't pull.
    Beam consumers don't pass this; default False keeps their behaviour
    unchanged.

    ``check_images`` (default None): the workflow takes over the image policy.
    It is called as ``check_images(pipeline_commit, unreviewed)`` once the
    commit is resolved, before any registry lookup, image build or digest
    resolution, and raises ``SystemExit`` to refuse the run. With it set, no
    image is ever auto-built and ``worker_image`` is used as given. For a
    workflow whose default image an auto-build cannot replace: port visits'
    default is a DIT overlay image, and a build from plain source has no
    overlay.
    """
    if suffix is not None:
        pipeline_commit, dirty = git_info(repo_dir)
        unreviewed = dirty or is_unreviewed(pipeline_commit, repo_dir)
    else:
        pipeline_commit, unreviewed = resolve_pipeline_commit(
            repo_dir, pipeline_name, runner=runner, require_clean=require_clean,
        )

    # For snapshot runs, record the HEAD the dirty tree was based on (parsed
    # from the snapshot commit message); None for real/main commits. M-pivot-3.
    pipeline_commit_parent = snapshot_parent(pipeline_commit, repo_dir)

    # Ensure a registry-pullable pipeline image exists for whatever consumer
    # will execute it. M-pivot-4 closes the submitter-vs-worker gap: if the
    # run executes unreviewed code against the default canonical image, the
    # consumer would otherwise run the stale published code, so we auto-build
    # a content-addressable image from the source. Same trigger for both
    # consumers (Beam workers + dit's docker runner). No-op for reviewed code
    # or an explicit override. Done before the digest resolution so the cache
    # key reflects the image actually used.
    #
    # ``build_from_source=True`` short-circuits the auto-build entirely: the
    # docker runner will build the container from the working tree via
    # compose and ignore ``image_tag``, so the kaniko submit would be wasted.
    #
    # ``check_images`` replaces the auto-build with the workflow's own check
    # (see the docstring): it refuses or returns, and nothing is built.
    if check_images is not None:
        check_images(pipeline_commit, unreviewed)
    elif not build_from_source:
        worker_image = ensure_pipeline_image(
            pipeline=pipeline_name,
            repo_dir=repo_dir,
            commit=pipeline_commit,
            unreviewed=unreviewed,
            worker_image=worker_image,
            default_worker_image=default_worker_image,
        )

    run_id = uuid.uuid4().hex[:12]
    # Publish for `dit run`'s SIGTERM handler (see dit.runstate): a cancelled
    # build -- Cloud Build cancellation, or a force-push to a triggered PR --
    # needs this id to cancel the Dataflow jobs this run is about to submit.
    # Set BEFORE the digest resolution and job submission below, so the window
    # in which a cancellation could leak an unlabelled job stays minimal.
    set_active_run_id(run_id)
    dc = dit_commit()
    if resolve_digest:
        # resolve_worker_image_to_digest is a one-off ~1-2s gcloud call;
        # fall back to the tag form if it fails (no cache hits then, but
        # the run still produces output).
        try:
            worker_image_digest = resolve_worker_image_to_digest(worker_image)
        except RuntimeError as e:
            logger.warning(
                "could not resolve %s to a digest (%s); falling back to tag form. "
                "Cache lookups will likely miss.",
                worker_image, e,
            )
            worker_image_digest = worker_image
    else:
        # No run-cache integration on this path -> the digest is unused; skip
        # the gcloud describe and record the tag form.
        worker_image_digest = worker_image

    logger.info(
        "run_id=%s pipeline_commit=%s%s dit_commit=%s",
        run_id, pipeline_commit,
        " (UNREVIEWED)" if unreviewed else "",
        dc,
    )

    ctx = RunContext(
        pipeline_commit=pipeline_commit,
        unreviewed=unreviewed,
        pipeline_commit_parent=pipeline_commit_parent,
        worker_image=worker_image,
        worker_image_digest=worker_image_digest,
        run_id=run_id,
        dit_commit=dc,
    )
    # The run log's run_context row (best effort; a no-op outside `dit run`).
    runlog.note_run_context(ctx, pipeline=pipeline_name, runner=runner)
    return ctx


# --------------------------------------------------------------------------
# (d0) Expiry of a run's output tables (owner decision 2026-12-03)
# --------------------------------------------------------------------------

def expire_outputs(
    fqns: Sequence[str], *, days: int | None = None, label: str = "",
) -> datetime | None:
    """Give the outputs of one run record one expiry (``dit.bq.
    set_output_expiration``: by the largest table's size, or ``days``).
    Returns the expiry (UTC) when at least one table got it, else ``None``.

    Only tables in the DIT dataset (``dit.bq.EXPIRY_DATASET``) are touched;
    any other name is skipped with a warning, so a run pointed at another
    dataset never gives an existing table an expiry. Best effort: a table
    whose expiry cannot be set (permission, BigQuery error) is named in a
    warning, the others are still set, and nothing raises, so it cannot fail
    a run or replace the run's own error. The log names every table that got
    the expiry and every one that did not, with why. Call it once a record's
    tables are all written: a later ``CREATE OR REPLACE`` of a table would
    drop its expiry. ``label`` names the record in the log (a mode, a variant,
    a binding).
    """
    unique = [fqn for fqn in dict.fromkeys(fqns) if fqn]
    if not unique:
        return None
    from dit import bq as dit_bq  # google-cloud-bigquery only when used

    named = f"{label}: " if label else ""
    keep = "it keeps no expiry from DIT and stays until dropped (make dit-cancel, or by hand)"
    try:
        result = dit_bq.set_output_expiration(unique, days=days)
    except Exception as exc:  # best effort, by contract
        logger.warning("%sexpiry step failed as a whole, no table of the record got an "
                       "expiry (%s: %s): %s; %s",
                       named, type(exc).__name__, exc, ", ".join(unique), keep)
        return None
    for fqn in result.outside:
        logger.warning(
            "%sno expiry for %s: not in %s, the only dataset whose tables DIT gives an "
            "expiry (it may not be DIT's table)", named, fqn, dit_bq.EXPIRY_DATASET,
        )
    for fqn, error in result.failed:
        logger.warning("%scould not set the expiry of table %s (%s); the record's other "
                       "tables are unaffected; %s", named, fqn, error, keep)
    if result.missing:
        logger.info("%sno expiry for %s: does not exist", named, ", ".join(result.missing))
    if not result.tables:
        return None
    how = (
        f"{OUTPUT_EXPIRATION_FLAG} {result.days}" if result.overridden
        else f"{result.days} days, largest table {result.largest_bytes / 2**30:.1f} GiB"
    )
    logger.info("%soutputs expire %s (%s): %s", named, result.expires.isoformat(),
                how, ", ".join(result.tables))
    return result.expires


@contextlib.contextmanager
def outputs_expire(
    fqns: Sequence[str], *, days: int | None = None, label: str = "",
    log_unit: bool = True,
) -> Iterator[None]:
    """Run the block, then :func:`expire_outputs` on ``fqns``, whether the block
    succeeded or raised: a failed run's tables expire too. The expiry is best
    effort, so the block's own exception is the one that propagates.

    On SIGTERM, ``dit run`` calls ``cancel_run`` first and then exits through
    this block: tables ``cancel_run`` dropped are skipped as missing.

    The block is one unit of the run (a mode, variant or binding of the
    workflows without the run cache), so it also writes the run log's
    ``execution`` row: ``label``, the outputs, its time and whether it raised
    (:func:`dit.runlog.record_execution`; best effort, a no-op outside ``dit
    run``). ``log_unit=False`` leaves that to the caller (``run_with_cache``
    writes its own, with the cache outcome)."""
    started_at = datetime.now(timezone.utc)
    error: BaseException | None = None
    try:
        yield
    except BaseException as exc:
        error = exc
        raise
    finally:
        expire_outputs(fqns, days=days, label=label)
        if log_unit:
            runlog.record_execution(
                label or "outputs", run_id=get_active_run_id(),
                status=runlog.UNIT_FAILED if error is not None else runlog.UNIT_SUCCEEDED,
                started_at=started_at, output_tables=fqns, error=error,
            )


# --------------------------------------------------------------------------
# (d) run_with_cache — the generic cache wrapper
# --------------------------------------------------------------------------

def add_no_cache_arg(parser: argparse.ArgumentParser) -> None:
    """Add ``--no-cache``: recompute instead of reusing a cached output.

    Shared by the three run-cache consumers (pipe-gaps mode_equivalence and
    outage_recovery, port-visits ais). Without it, a repeat run with the same
    cache key returns the earlier run's table, so a determinism check (same
    code, same input, run twice) would compare a table with itself.
    """
    parser.add_argument(
        "--no-cache", action="store_true",
        help="Skip the run-cache lookup and recompute every mode, e.g. to check "
             "that a repeat run on the same inputs gives the same output. The run "
             "is still recorded in dit_runs (cleanup and provenance).",
    )


def run_with_cache(
    execute_fn: Callable[..., None],
    *,
    ctx: RunContext,
    workflow: str,
    pipeline: str,
    experiment_id: str,
    cache_key: CacheKey,
    output_fqn: str,
    execute_kwargs: dict[str, Any],
    extra_output_tables: Sequence[str] = (),
    log_label: str = "",
    use_cache: bool = True,
    record_failures: tuple[type[BaseException], ...] = (),
    output_expiration_days: int | None = None,
) -> str:
    """Wrap an ``execute_*`` call with cache lookup + record-on-miss.

    Returns the FQN of the output table to use for downstream comparisons:

    * On cache **hit** (matching key + all recorded output tables verified to
      still exist): skip ``execute_fn`` entirely; return the cached row's
      ``output_tables[0]`` (the cached comparison FQN, which differs from the
      current run's ``output_fqn`` because of the per-run UUID suffix).
    * On cache **miss** or **stale** (row exists but some table expired): call
      ``execute_fn(**execute_kwargs)``; write a :class:`CachedRun` row with the
      current run's metadata; return ``output_fqn``.

    ``output_fqn`` is the **comparison** FQN -- always recorded FIRST in the
    row's ``output_tables`` list, so a cache hit's ``output_tables[0]`` is the
    table to compare. ``extra_output_tables`` are additional artefacts the run
    produced (e.g. port-visits' per-mode thinned ``port_events_*`` intermediate)
    that must be tracked for cleanup (``cancel_run`` deletes every recorded
    output table) but are NOT comparison targets. They participate in
    existence-verification on a hit (a missing intermediate is a stale entry)
    and in the cache row's TTL (:func:`expires_at_for` over all outputs).
    pipe-gaps passes none -> byte-identical single-element ``output_tables``.

    The cache row is written for **every** completed run, including unreviewed
    (snapshot / dirty-tree) ones. Post M-pivot-3 ``read_cache`` no longer
    filters on ``unreviewed_code``: the cache key is content-addressable on
    ``pipeline_commit`` (a real or deterministic-snapshot SHA), so a snapshot
    row is a legitimate hit for a repeat run of the same uncommitted code.
    ``unreviewed_code`` is informational only.

    ``use_cache=False`` (``--no-cache``) skips the lookup and always
    recomputes; the row is still written, so cleanup and provenance see the
    run, and as the newest row for its key it is what later lookups return.

    ``record_failures`` (default none): exception types after which the row
    is still written, with ``status='failed'``, before the exception is
    re-raised. For an execution that can fail after writing part of its
    tables (port visits' parallel slices): ``cancel_run`` finds the row by
    run id and drops them. ``read_cache`` returns succeeded rows only, so a
    failed row is never a hit. Any other exception writes no row, as before.

    Expiry (owner decision 2026-12-03): once ``execute_fn`` returns or raises,
    and before the row is written, every output of the row gets one expiry
    (:func:`expire_outputs`: by the size of the largest table, or
    ``output_expiration_days``, the run's ``--output-expiration-days``). So
    :func:`expires_at_for` reads it into the row, and the cache entry lives as
    long as its tables. Best effort: a failure to set it is a warning. A cache
    hit leaves the existing tables' expiry alone.

    The caller builds the :class:`CacheKey` (using its own
    ``canonical_params_dict`` + workflow-file sha1) and passes it in, so this
    wrapper has no dependency on a workflow-specific argparse namespace.
    """
    computed_key = compute_cache_key(cache_key)
    key_short = computed_key[:12]
    # Optional caller-supplied label (e.g. the mode) for log readability;
    # padded to match the historical aligned "mode=<...> key=" log shape.
    label = f"mode={log_label:<16} " if log_label else ""

    cached = read_cache(computed_key) if use_cache else None
    if not use_cache:
        logger.info("cache BYPASS %skey=%s (--no-cache); recomputing", label, key_short)
    if cached is not None:
        # Empty output_tables on a "succeeded" row is a degenerate state
        # (shouldn't happen given our write path, but guard against it
        # in case future runs / manual seeds write malformed rows -- the
        # vacuous `all([]) == True` would otherwise step into an
        # IndexError on `cached.output_tables[0]`).
        if cached.output_tables and all(verify_tables_exist(cached.output_tables)):
            logger.info(
                "cache HIT  %skey=%s -> %s",
                label, key_short, cached.output_tables[0],
            )
            runlog.record_execution(
                log_label or key_short, run_id=ctx.run_id, status=runlog.UNIT_CACHED,
                started_at=datetime.now(timezone.utc), output_tables=cached.output_tables,
                details={"cache": "hit", "cache_key": computed_key,
                         "cached_run_id": getattr(cached, "run_id", None)},
            )
            return cached.output_tables[0]
        reason = "empty output_tables" if not cached.output_tables else "tables expired"
        logger.info(
            "cache STALE %skey=%s (%s); recomputing",
            label, key_short, reason,
        )

    # Comparison FQN first (output_tables[0] is what a future hit returns),
    # then any extra artefacts (deduped, order-preserving) so cleanup can drop
    # every table this run produced -- not just the comparison target.
    output_tables = [output_fqn]
    for fqn in extra_output_tables:
        if fqn not in output_tables:
            output_tables.append(fqn)

    def record(status: str, started_at: datetime) -> None:
        write_cache(_cached_run(
            ctx=ctx, computed_key=computed_key, workflow=workflow, pipeline=pipeline,
            experiment_id=experiment_id, cache_key=cache_key, output_tables=output_tables,
            started_at=started_at, status=status,
        ))

    started_at = datetime.now(timezone.utc)
    # The run log's execution row (best effort; a no-op outside `dit run`).
    outcome = "bypass" if not use_cache else ("stale" if cached is not None else "miss")

    def log_unit(error: BaseException | None) -> None:
        runlog.record_execution(
            log_label or key_short, run_id=ctx.run_id,
            status=runlog.UNIT_FAILED if error is not None else runlog.UNIT_SUCCEEDED,
            started_at=started_at, output_tables=output_tables, error=error,
            details={"cache": outcome, "cache_key": computed_key},
        )

    try:
        # The expiry is set on leaving the block, success or not, so the row
        # written below (succeeded or failed) reads it through expires_at_for.
        with outputs_expire(output_tables, days=output_expiration_days,
                            label=log_label or key_short, log_unit=False):
            execute_fn(**execute_kwargs)
    except BaseException as exc:
        # The cleanup row first (cancel_run needs it), the log row after.
        if isinstance(exc, record_failures):
            _record_failed_run(record, started_at, label=label, key_short=key_short,
                               run_id=ctx.run_id)
        log_unit(exc)
        raise
    record(STATUS_SUCCEEDED, started_at)
    log_unit(None)
    logger.info(
        "cache MISS %skey=%s -> wrote run %s",
        label, key_short, ctx.run_id,
    )
    return output_fqn


def _record_failed_run(
    record: Callable[[str, datetime], None], started_at: datetime, *,
    label: str, key_short: str, run_id: str,
) -> None:
    """Write the ``status='failed'`` row of :func:`run_with_cache` after one of
    its ``record_failures``. The run may have written part of its tables. A
    failed row is never a cache hit (read_cache takes succeeded rows only), but
    cancel_run finds it by run id, so `make dit-cancel` can drop those tables.
    Writing the row must not replace the run's own error: if it fails too
    (BigQuery, auth), log that; the caller re-raises the original."""
    try:
        record(STATUS_FAILED, started_at)
    except Exception:
        logger.exception(
            "cache FAILED %skey=%s: could not write the failed row of run %s; "
            "its tables are not registered for `make dit-cancel`",
            label, key_short, run_id,
        )
    else:
        logger.info("cache FAILED %skey=%s -> wrote run %s (status=%s)",
                    label, key_short, run_id, STATUS_FAILED)


def _cached_run(
    *,
    ctx: RunContext,
    computed_key: str,
    workflow: str,
    pipeline: str,
    experiment_id: str,
    cache_key: CacheKey,
    output_tables: list[str],
    started_at: datetime,
    status: str,
) -> CachedRun:
    """The ``dit_runs`` row of one finished execution (``run_with_cache``)."""
    return CachedRun(
        run_id=ctx.run_id,
        cache_key=computed_key,
        workflow=workflow,
        pipeline=pipeline,
        experiment_id=experiment_id,
        pipeline_commit=ctx.pipeline_commit,
        # ctx.unreviewed: True when the code isn't merged into origin/main
        # (snapshot / dirty / unmerged commit via is_unreviewed). See M-pivot-4.
        unreviewed_code=ctx.unreviewed,
        pipeline_commit_parent=ctx.pipeline_commit_parent,
        dit_commit=ctx.dit_commit,
        workflow_file_sha1=cache_key.workflow_file_sha1,
        worker_image=ctx.worker_image,
        params=cache_key.params,
        output_tables=output_tables,
        # Always empty: neither runner captures submitted job ids. cancel_run
        # finds a run's jobs by the dit_run_id label instead (M5a), so the
        # column is not needed for cleanup.
        dataflow_job_ids=[],
        cloud_build_id=os.environ.get("BUILD_ID"),
        started_at=started_at,
        finished_at=datetime.now(timezone.utc),
        status=status,
        expires_at=expires_at_for(output_tables),
    )
