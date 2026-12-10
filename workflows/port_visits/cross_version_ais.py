"""Cross-version experiment for pipe-anchorages port-visits (AIS).

Pins the source data by copying it at run start, runs
``workflows/port_visits/ais.py`` once per pipeline-version binding (with each
binding pointed at the pinned copies), and then diffs corresponding output
tables pairwise across bindings. Diff results are reported but do not fail the
run — the *point* of cross-version testing is to surface behaviour change, so
a non-empty diff is information, not error.

Example: compare the version production runs (v5.0.1, ``ais.py``'s default
image) with a fix branch::

    dit run workflows/port_visits/cross_version_ais.py \\
        --experiment-id pipeline-4690 \\
        --binding before=v5.0.1 \\
        --binding after=<branch or sha> \\
        --binding-image-tag after=<overlay image of that commit> \\
        --binding-worker-image after=<overlay image of that commit> \\
        --modes 1_bf --runner dataflow

The sources and dates follow ``ais.py``'s ``--cohort`` rule: by default
the AIS staging datalake's three tables over its window (2025-05-01 to
2026-07-31, since 2026-12-10); ``--cohort staging-2020`` pins the 2020
cohort's over 2020, as every run did before.

Both flags are needed for ``after``. ``ais.py`` drives the current
pipe-anchorages CLI only (the v4 CLI and ``--pipeline-cli`` were removed on
2026-11-19), and its default image is DIT's overlay of v5.0.1. A binding
whose ref is not merged into ``origin/main`` and that would run that default
image fails at its start, before any cloud call, with the build command
(``docker/overlays/pipe-anchorages-temp-dataset/build.sh``). The sources are
already pinned by then; rerun with ``--reuse-pin <stamp>``.

Steps:

1. Verify every binding's git ref exists in ``$PROJECTS/anchorages_pipeline``.
2. Pin what the selected ``--steps`` read with
   ``dit.bq.pin_source_into_experiment``: copy it into
   ``<project>.tech_great_expectations`` (default 7-day TTL), keeping the
   sources' partitioning and clustering:

   * ``thin_port_messages``: ``messages_positions`` over ``[--start, --end]``
     (the only range it reads);
   * ``port_visits``: ``segment_info`` and ``segs_activity`` whole (it joins
     and filters them without a date range), and without step 1 its input
     ``--thinned-message-table`` over ``[--start, --end]``.

   Every copy's name ends in the pin stamp (the run's start time in UTC,
   e.g. ``20261022t171500z``). ``--reuse-pin <stamp>`` reuses an earlier
   run's copies instead, e.g. on a retry. Pinning replaced BigQuery
   snapshots in 2026-10: BigQuery refuses a snapshot of a table in another
   organisation, and no DIT identity may create one with an expiration.
3. For each binding (in parallel by default; ``--sequential-bindings`` opts out):
   ``git worktree add`` a temp dir at the ref, invoke ``ais.py`` from that
   worktree with M4's per-table FQN flags (``--source-messages-fqn``,
   ``--source-segment-info-fqn``, ``--source-segs-activity-fqn``) pointing
   at the pinned copies; the pinned ``--start`` / ``--end``; a
   binding-scoped ``--suffix``; and optionally
   a per-binding ``--worker-image`` (from ``--binding-worker-image NAME=IMAGE``)
   and submitter ``--image-tag`` (from ``--binding-image-tag NAME=IMAGE``; the
   DIT overlay image must be both, since the staging dataset is set at
   pipeline construction). Each subprocess's stdout/stderr is line-prefixed
   ``[<binding>] `` so parallel runs interleave readably. Each binding gets
   its share of the run's vCPU budget as ``--vcpu-budget`` (the budget
   divided by the bindings that run at once; ``bindings_vcpu_budget``), which
   its ``ais.py`` applies as a ceiling on its own jobs (since 2026-12-10).
4. For each mode in ``--modes`` and each pair of bindings, compare the
   corresponding outputs of the last selected step:
   ``port_visits_<exp>-<binding>_<mode>`` on ``visit_id``, or with ``--steps
   thin_port_messages`` ``port_events_<exp>-<binding>_<mode>`` on
   ``(identifier, timestamp)``. Pairs touching a binding that failed
   (rc != 0) are SKIPPED, not diffed.

The overall exit code is non-zero iff any binding failed; an individual
binding failure does not abort siblings.

Production baseline (``--baseline-production``, PIPELINE-4703): instead of a
baseline binding, compare each binding with the table production wrote.
Production itself is not re-run. The run needs ``--production-date D``, finds
production's Dataflow job for D, and pins with time-travel views
(``dit.bq.pin_view_into_experiment``, no copies):

* production's inputs as of the job's creation (its thinned table over
  ``[history start, D]``, ``segment_info`` and ``segs_activity`` whole), which
  every binding reads;
* production's output as of the job's end, which every binding is diffed
  against on ``visit_id``.

It runs what production runs (``--steps port_visits``, ``--modes 1_bf``,
``--start`` at the history start, ``--end D``), on production's worker sizing
(the target's machine type and disk; ``--worker-machine-type`` /
``--disk-size-gb`` override either), and refuses to start unless
every pin stays inside its source's time-travel window for
``--production-margin-hours`` more, or if an input changed while production
ran. Example, PR #176 against the AIS v5 datalake run for 2026-10-20::

    dit run workflows/port_visits/cross_version_ais.py \\
        --experiment-id pipeline-4690-prod \\
        --baseline-production ais-v5-datalake --production-date 2026-10-20 \\
        --binding pr=<sha> --binding-worker-image pr=<image> \\
        --binding-image-tag pr=<image> \\
        --pin-max-gb 1300 --max-num-workers 100 --runner dataflow

``--dry-run`` skips the ``ais.py`` invocations and the diff phase, and only
dry-runs the copies or views (reporting their bytes against the
``--pin-max-gb`` cap), but still performs worktree setup/teardown and, with
``--baseline-production``, the job lookup and time-travel checks — useful for
validating the orchestration without burning Dataflow or BigQuery cost.

Note on cross-version semantics: ``ais.py``'s default ``--image-tag`` and
``--worker-image`` are one fixed image, DIT's overlay of pipe-anchorages
v5.0.1. A binding without overrides runs that image whatever its ref is, as
long as the ref is merged into ``origin/main``; two such bindings run the SAME
code and their diff is empty by construction. To compare other code, build an
overlay image of each binding's commit
(``docker/overlays/pipe-anchorages-temp-dataset/build.sh``, which pushes under
``gcr.io/world-fishing-827/dit/``) and pass it as ``--binding-image-tag`` and
``--binding-worker-image``.
"""
from __future__ import annotations

import argparse
import dataclasses
import itertools
import logging
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence

from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import production as dit_production
from dit.workflow import (
    DISK_SIZE_GB_FLAG,
    MAX_NUM_WORKERS_FLAG,
    UNSET_WORKER_SIZING,
    VCPU_BUDGET_FLAG,
    WORKER_MACHINE_TYPE_FLAG,
    WorkerSizing,
    add_vcpu_budget_arg,
    add_worker_sizing_args,
    log_production_sizing_hint,
    log_worker_sizings,
    machine_vcpus,
    max_num_workers_ceiling,
    parse_choice_list,
    parse_modes,
    resolve_vcpu_budget,
    resolve_worker_sizing,
    worker_sizing_argv,
    worker_sizing_from_args,
)

# ais.py owns the canonical mode and step sets, date defaults, step rules and
# comparison keys; import them so the two can't drift.
from workflows.port_visits.ais import (
    COMPARE_KEYS_BY_STEP,
    DEFAULT_COHORT,
    MODE_BF,
    MODE_BFDRERUN,
    PIPELINE_CLI_REMOVED,
    SIDE_SEPARATOR,
    STEM_COHORT,
    STEP_THIN,
    STEP_VISITS,
    VARIANT_FLAGS,
    resolve_cohort,
    validate_steps,
)
from workflows.port_visits.ais import DEFAULT_END as AIS_DEFAULT_END
from workflows.port_visits.ais import DEFAULT_START as AIS_DEFAULT_START
from workflows.port_visits.ais import MODE_PARALLEL as AIS_MODE_PARALLEL
from workflows.port_visits.ais import SELECTABLE_MODES as AIS_SELECTABLE_MODES
from workflows.port_visits.ais import SELECTABLE_STEPS as AIS_SELECTABLE_STEPS
from workflows.port_visits.ais import STEP_WORKER_SIZING as AIS_STEP_WORKER_SIZING

logger = logging.getLogger(__name__)


PROJECT = "world-fishing-827"
DEFAULT_DEST_DATASET = os.environ.get("DIT_DEST_DATASET", "tech_great_expectations")
DEFAULT_SOURCE_DATASET_STEM = "pipe_ais_test_202408290000"
DEFAULT_MODES = "1_bf,2_bfd,3_bftruncate"
DEFAULT_PROJECTS_DIR = os.environ.get("PROJECTS") or str(Path(__file__).resolve().parents[2].parent)
DEFAULT_PIPELINE_DIR = os.path.join(DEFAULT_PROJECTS_DIR, "anchorages_pipeline")
DEFAULT_PIN_EXPIRATION_DAYS = 7
DEFAULT_PIN_MAX_GB = dit_bq.DEFAULT_PIN_MAX_BYTES / 1e9

AIS_WORKFLOW = Path(__file__).with_name("ais.py")

#: Defaults of the flags that shape the run, applied after parsing.
_RUN_SHAPE_DEFAULTS = {
    "start": AIS_DEFAULT_START,
    "end": AIS_DEFAULT_END,
    "modes": DEFAULT_MODES,
    "steps": ",".join(AIS_SELECTABLE_STEPS),
}


# --------------------------------------------------------------------------
# Production baselines (PIPELINE-4703)
# --------------------------------------------------------------------------
#
# With --baseline-production, no baseline binding runs: each binding's output
# is compared with the table production wrote, and the binding reads the
# inputs production read. Both are pinned with time-travel views at the
# moments production's Dataflow job started (inputs) and finished (output).

#: Expected candidate run time, so the inputs' time-travel window must stay
#: open at least this much longer. Production's own job takes ~1.5 h at 100
#: workers; the diff and DIT's own steps add time.
DEFAULT_PRODUCTION_MARGIN_HOURS = 6.0


@dataclasses.dataclass(frozen=True)
class ProductionTarget:
    """Where a production port-visits run reads and writes, and how to find
    its Dataflow job for day D.

    Hand-written from composer-dags-production; reading it from composer as
    data is PIPELINE-4700's question.
    """
    name: str
    dataflow_project: str
    dataflow_region: str
    job_name_prefix: str
    output_table: str
    thinned_table: str
    segment_info_table: str
    segs_activity_table: str
    history_start: date
    deployed_version: str
    worker_machine_type: str
    disk_size_gb: int
    #: The first day (UTC) on which a production job is taken to have read
    #: ``segment_info_table``, and the table production read before it. A
    #: baseline for a job that started earlier is refused
    #: (:func:`segment_info_cutover_problem`): it would pin another lineage
    #: than production read. ``None``: no cutover.
    segment_info_since: Optional[date] = None
    segment_info_before: Optional[str] = None

    def job_name(self, production_date: date) -> str:
        return f"{self.job_name_prefix}{production_date:%Y%m%d}"

    @property
    def worker_sizing(self) -> WorkerSizing:
        """Production's worker sizing, which every binding mirrors unless
        ``--worker-machine-type`` / ``--disk-size-gb`` say otherwise."""
        return WorkerSizing(
            machine_type=self.worker_machine_type, disk_size_gb=self.disk_size_gb,
        )


#: From composer-dags-production origin/main 9f214877b (2026-11-19):
#: dags/core/ais/v5.py (project, tables, Versions.ANCHORAGES = v5.0.1, history
#: start) and gfw/pipes/core/anchorages/v5.py (PortVisitsConfig: the
#: port-visits task runs over [2012-01-01, D+1), a full load; the pipeline
#: writes it with WRITE_TRUNCATE). Updated from origin/main 38c57d3cc
#: (2026-12-02):
#:
#: * segment_info: the datalake table ``segments_v1.segment_info``, which
#:   core.ais.v5 builds itself since composer PR #3175 (merged 2026-12-01: the
#:   DAG runs the segmenter, and port visits reads
#:   ``segment_config.outputs.segment_info``). Before, the v3 table in
#:   ``global-fishing-watch.pipe_ais_v3_published``. Table metadata, read
#:   2026-12-03: the datalake table was created 2026-12-01 and last modified
#:   2026-12-03; the v3 table was last modified 2026-12-01.
#:   ``segment_info_since`` is 2026-12-02. Production's job history
#:   (``world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries``,
#:   query jobs labelled airflow_dag_id=core-ais-v5 and
#:   stage=port_visits--v5-0-1 that reference a segment_info table, read
#:   2026-12-03): the daily jobs of 2026-11-29 03:24, 11-30 03:53 and 12-01
#:   03:56 UTC read the v3 table; an extra run on 2026-12-01 22:39 UTC and the
#:   daily jobs of 12-02 03:33 and 12-03 03:27 UTC read the datalake table. So
#:   the date is right for every daily job and refuses only the extra run of
#:   12-01 22:39, which errs on the safe side.
#: * Worker sizing: core.ais.v5 gives port visits ``DataVolume.MEDIUM``, so
#:   PortVisitsTaskConfig.machine_types[MEDIUM], e2-custom-4-10752 (composer PR
#:   #3172; the rendered snapshot tests/render_dags/snapshots/core_ais_v5.py,
#:   task port_visits.detect_port_visits, passes
#:   --worker_machine_type=e2-custom-4-10752 --disk_size_gb=50). Before,
#:   PortVisitsConfig.worker_machine_type, e2-highmem-4.
#:
#: composer_drift.py checks every field against the snapshot.
PRODUCTION_TARGETS = {
    target.name: target
    for target in (
        ProductionTarget(
            name="ais-v5-datalake",
            dataflow_project="world-fishing-827",
            dataflow_region="us-central1",
            job_name_prefix="core-ais-v5--port-visits-detect-port-visits--",
            output_table="gfw-int-ais-datalake.port_visits_v1.port_visits",
            thinned_table="gfw-int-ais-datalake.port_visits_v1.raw_port_events",
            segment_info_table="gfw-int-ais-datalake.segments_v1.segment_info",
            segs_activity_table="gfw-int-ais-datalake.summarized_positions_v1.segs_activity",
            history_start=date(2012, 1, 1),
            deployed_version="pipe-anchorages v5.0.1",
            worker_machine_type="e2-custom-4-10752",
            disk_size_gb=50,
            segment_info_since=date(2026, 12, 2),
            segment_info_before="global-fishing-watch.pipe_ais_v3_published.segment_info",
        ),
    )
}


def segment_info_cutover_problem(
    target: ProductionTarget, inputs_as_of: datetime,
) -> Optional[str]:
    """Why a baseline of the production job that read its inputs at
    ``inputs_as_of`` cannot use ``target``, or ``None``. Pure.

    The target names the ``segment_info`` table production reads since
    ``target.segment_info_since``; a job that started earlier read
    ``target.segment_info_before``. Pinning the newer table as of the earlier
    moment would be another lineage than production's, or a time-travel read
    from before the table existed."""
    since = target.segment_info_since
    started = inputs_as_of.astimezone(timezone.utc)
    if since is None or started.date() >= since:
        return None
    return (
        f"error: production's job started at {started.isoformat()}, before "
        f"{since.isoformat()}, when target {target.name} starts reading segment_info "
        f"from {target.segment_info_table}. Production read "
        f"{target.segment_info_before or 'another table'} until then, so a baseline of "
        f"this job would not pin the lineage production read. Pick a --production-date "
        f"whose job started on or after {since.isoformat()}; no target describes the "
        f"earlier lineage."
    )


# --------------------------------------------------------------------------
# Argparse
# --------------------------------------------------------------------------

#: Why ``7_bfdrerun`` is refused here. Every binding's step 2 is a full rebuild
#: from --start in every job, so the mode's last job gives the same visits as
#: ``3_bftruncate``'s; it adds a rerun test only to ais.py's incremental variants,
#: which this wrapper does not run.
BFDRERUN_REFUSED = (
    f"--modes {MODE_BFDRERUN} is not supported by the cross-version wrapper: its bindings "
    f"rebuild from --start in every job, so it adds nothing to 3_bftruncate here. It is the "
    f"rerun test of incremental port visits; run workflows/port_visits/ais.py with "
    f"{MODE_BFDRERUN}:incremental directly"
)


def refuse_variant_args(modes: Optional[str], extras: Sequence[str]) -> None:
    """Refuse ais.py's variants (pipe-anchorages PR #184 support), before anything
    is pinned. Its bindings run ``ais.py`` with plain modes only.

    * ``--modes`` entries with ``:<visits>`` or ``@base``;
    * ais.py's variant flags (``ais.VARIANT_FLAGS``) among the extras, which this
      wrapper would otherwise hand to every binding.
    """
    entries = [e.strip() for e in (modes or "").split(",") if e.strip()]
    qualified = [e for e in entries if ":" in e or SIDE_SEPARATOR in e]
    given = [
        flag for flag in VARIANT_FLAGS
        if any(token == flag or token.startswith(f"{flag}=") for token in extras)
    ]
    if not (qualified or given):
        return
    what = ", ".join([*(f"--modes {e}" for e in qualified), *given])
    raise SystemExit(
        f"{what}: ais.py's variants (visits, @base, --thin-once, --compare) are not "
        f"supported by the cross-version wrapper, which runs plain modes in every binding. "
        f"Run workflows/port_visits/ais.py directly: it compares a base version with "
        f"--base-image and '{SIDE_SEPARATOR}base' entries (workflows/port_visits/README.md, "
        f"'Incremental port visits')."
    )


def parse_args(argv: Optional[Sequence[str]] = None) -> tuple[argparse.Namespace, list[str]]:
    p = argparse.ArgumentParser(
        description="Cross-version experiment for pipe-anchorages port-visits.",
    )
    p.add_argument("--experiment-id", required=True,
                   help="Slug for the experiment; appears in pinned-copy names and output-table suffixes.")
    # Removed 2026-10: a copy cannot be taken at a past time without time
    # travel, and time travel loses partition pruning on tables modified
    # inside their time-travel window. Rejected explicitly, so an old
    # invocation fails here rather than leaking into ais.py's extras.
    p.add_argument("--pin-source-at", help=argparse.SUPPRESS)
    # Removed 2026-11-19 with the pipe-anchorages v4 CLI. Rejected here, before
    # anything is pinned, rather than in every binding's ais.py afterwards.
    # nargs="?" so a bare --pipeline-cli is rejected with the same message as
    # --pipeline-cli v4, not with argparse's "expected one argument".
    p.add_argument("--pipeline-cli", nargs="?", const="", default=None,
                   help=argparse.SUPPRESS)
    p.add_argument("--binding", action="append", required=True, dest="bindings",
                   help="`name=ref` pair, repeatable. Both must be valid git refs in --pipeline-dir.")
    # --start / --end / --modes / --steps default to None and are filled in
    # after parsing (_RUN_SHAPE_DEFAULTS), so --baseline-production can tell
    # a value the user typed from a default.
    p.add_argument("--start", default=None,
                   help=f"Inclusive start date, forwarded to every binding and used to window the "
                        f"pinned messages. Default: the cohort's window; {AIS_DEFAULT_START} on "
                        f"{STEM_COHORT}.")
    p.add_argument("--end", default=None,
                   help=f"Inclusive end date, forwarded to every binding and used to window the "
                        f"pinned messages. Default: the cohort's window; {AIS_DEFAULT_END} on "
                        f"{STEM_COHORT}.")
    p.add_argument("--modes", default=None,
                   help=f"Comma-separated mode names whose output tables get diffed pairwise. Default {DEFAULT_MODES}.")
    p.add_argument("--steps", default=None,
                   help=f"Comma-separated pipeline steps every binding runs (ais.py's --steps; "
                        f"default {','.join(AIS_SELECTABLE_STEPS)}). Decides what is pinned and "
                        f"which output is diffed (the last step's). {STEP_VISITS} alone needs "
                        f"--thinned-message-table.")
    p.add_argument("--pipeline-dir", default=DEFAULT_PIPELINE_DIR,
                   help="anchorages_pipeline checkout used for git worktrees.")
    dit_cohorts.add_cohort_arg(p, default=DEFAULT_COHORT)
    # Parsed as None when not typed, so --baseline-production can refuse any
    # typed --cohort, the default's name included; filled after parsing.
    p.set_defaults(cohort=None)
    p.add_argument("--source-dataset-stem", default=None,
                   help=f"Source dataset stem (in world-fishing-827) to pin from; the "
                        f"--source-*-fqn "
                        f"flags override single tables. Default {DEFAULT_SOURCE_DATASET_STEM}, "
                        f"with --cohort {STEM_COHORT} only; refused with any other --cohort, "
                        f"the default {DEFAULT_COHORT} included.")
    p.add_argument("--source-messages-fqn", default=None,
                   help="Source messages_positions table to pin, e.g. a production table in another "
                        "organisation. Default: derived from --source-dataset-stem, or the "
                        "cohort's table.")
    p.add_argument("--source-segment-info-fqn", default=None,
                   help="Source segment_info table to pin. Default: derived from "
                        "--source-dataset-stem, or the cohort's table.")
    p.add_argument("--source-segs-activity-fqn", default=None,
                   help="Source segs_activity table to pin. Default: derived from "
                        "--source-dataset-stem, or the cohort's table.")
    p.add_argument("--dest-dataset", default=DEFAULT_DEST_DATASET,
                   help="BQ dataset holding the output tables produced by each binding's ais.py run.")
    p.add_argument("--reuse-pin", default=None, metavar="STAMP",
                   help="Reuse the pinned copies of an earlier run with the same --experiment-id, "
                        "--start, --end and sources instead of copying again. STAMP is the pin "
                        "stamp that run logged (e.g. 20261022t171500z). Fails if any copy is missing.")
    p.add_argument("--pin-expiration-days", type=int, default=DEFAULT_PIN_EXPIRATION_DAYS,
                   help=f"Days until the pinned copies expire. Default {DEFAULT_PIN_EXPIRATION_DAYS}.")
    p.add_argument("--pin-max-gb", type=float, default=DEFAULT_PIN_MAX_GB,
                   help=f"Refuse to pin a source whose copy would process more than this many GB "
                        f"(10^9 bytes), checked by a dry run. Default {DEFAULT_PIN_MAX_GB:g}.")
    p.add_argument("--dry-run", action="store_true",
                   help="Skip ais.py invocations and pairwise diffs; dry-run the copies only "
                        "(nothing is created); still sets up and tears down worktrees.")
    p.add_argument("--sequential-bindings", action="store_true",
                   help="Run bindings serially instead of the default (parallel). Useful when debugging a single binding's logs without interleave.")
    p.add_argument("--binding-worker-image", action="append", default=[],
                   dest="binding_worker_images",
                   help="`name=image` pair, repeatable. Overrides --worker-image (passed to ais.py) for that one binding. "
                        "Lets cross-version actually exercise per-binding worker code, which the default static --worker-image does not. "
                        "Pass the same overlay image as --binding-image-tag. "
                        "Bindings without an override use ais.py's default, DIT's overlay of the "
                        "pipe-anchorages version production runs; ais.py refuses that default for "
                        "a ref not merged into origin/main.")
    p.add_argument("--binding-image-tag", action="append", default=[],
                   dest="binding_image_tags",
                   help="`name=image` pair, repeatable. Overrides --image-tag (the SUBMITTER image "
                        "ais.py runs to build and submit the Beam graph) for that one binding. Needed "
                        "together with --binding-worker-image: the DIT overlay image must also be "
                        "the submitter, since the BigQuery staging dataset is set at pipeline "
                        "construction. Bindings without an override use ais.py's --image-tag.")
    p.add_argument("--thinned-message-table", default=None,
                   help="Fully-qualified BQ table holding pre-thinned port messages (e.g. "
                        "production's raw_port_events); only with --steps port_visits. The wrapper "
                        "pins it over [--start, --end], then passes the pinned copy to every "
                        "binding's ais.py as --thinned-message-table, so no binding runs step 1 "
                        "(thin_port_messages) -- saves the dominant cost when the change under "
                        "test is in step 2 only -- and messages_positions is not pinned. The "
                        "wrapper exclusively owns this knob in cross-version runs: any "
                        "user-supplied --thinned-message-table in extras is ALWAYS dropped (even "
                        "when this wrapper flag is unset), so the user can't inject an unpinned "
                        "table and bypass the pin.")
    p.add_argument("--baseline-production", choices=sorted(PRODUCTION_TARGETS), default=None,
                   help="Compare every binding with this production target's own output instead "
                        "of with another binding. The bindings read the inputs production read, "
                        "pinned by time-travel views at the start of production's Dataflow job for "
                        "--production-date, and are diffed against production's output pinned at "
                        "the job's end. Runs what production runs: --steps port_visits, --modes "
                        "1_bf, full history up to the production date. Takes no --cohort and no "
                        "source flag: the target defines every input.")
    p.add_argument("--production-date", default=None, metavar="YYYY-MM-DD",
                   help="Day D of the production run to compare with (its Dataflow job is named "
                        "<prefix>YYYYMMDD and runs a few days after D).")
    p.add_argument("--production-inputs-as-of", default=None, metavar="TIMESTAMP",
                   help="Pin production's inputs as of this ISO timestamp instead of its job's "
                        "creation time.")
    p.add_argument("--production-output-as-of", default=None, metavar="TIMESTAMP",
                   help="Pin production's output as of this ISO timestamp instead of the time its "
                        "job finished.")
    p.add_argument("--production-margin-hours", type=float, default=DEFAULT_PRODUCTION_MARGIN_HOURS,
                   help=f"Refuse to start unless the pinned production data stays readable through "
                        f"time travel for at least this many more hours. Default "
                        f"{DEFAULT_PRODUCTION_MARGIN_HOURS:g}.")
    # The wrapper owns the sizing (rather than passing it through as an extra)
    # so --baseline-production can default it to the target's and the values
    # are validated before anything is pinned.
    add_worker_sizing_args(
        p, defaults=None,
        help_detail="Forwarded to every binding's ais.py. Default: ais.py's, which mirrors "
                    "production per step; with --baseline-production, the production "
                    "target's.",
    )
    # The wrapper owns the budget too: its bindings run side by side, so each
    # gets its share (bindings_vcpu_budget), forwarded as ais.py's flag.
    add_vcpu_budget_arg(
        p,
        help_detail="Shared by the bindings that run at once: each binding's ais.py gets "
                    "its share as --vcpu-budget (the whole budget with "
                    "--sequential-bindings or one binding).",
    )
    args, ais_extra_args = p.parse_known_args(argv)
    if args.pin_source_at is not None:
        raise SystemExit(
            "--pin-source-at was removed: sources are now pinned by copying them at run "
            "start. Drop the flag; to reuse an earlier run's copies, pass --reuse-pin <stamp>."
        )
    if args.pipeline_cli is not None:
        raise SystemExit(PIPELINE_CLI_REMOVED)
    del args.pipeline_cli
    if args.baseline_production is not None:
        # Production's own inputs, set by the target; no cohort is resolved,
        # so no cohort table can reach the pins, the log or the bindings.
        _apply_production_mode(args)
    elif any(v is not None for v in (args.production_date, args.production_inputs_as_of,
                                     args.production_output_as_of)):
        raise SystemExit("--production-* flags need --baseline-production")
    else:
        # The cohort fills the sources and dates left unset (ais.py's rule; the
        # bindings then get the pinned copies by their per-table flags).
        if args.cohort is None:
            args.cohort = DEFAULT_COHORT
        resolve_cohort(args)
    for attr, default in _RUN_SHAPE_DEFAULTS.items():
        if getattr(args, attr) is None:
            setattr(args, attr, default)
    args.bindings = [_parse_binding(b) for b in args.bindings]
    # ais.py's variant flags and qualified --modes entries are refused here,
    # before anything is pinned: passed through, every binding would fail on
    # them only after the copies.
    refuse_variant_args(args.modes, ais_extra_args)
    # Validate against ais.py's selectable modes -- previously any string
    # was accepted, so a typo silently produced zero diff pairs (which
    # reads identically to "everything matched").
    args.modes = parse_modes(args.modes, choices=AIS_SELECTABLE_MODES)
    if AIS_MODE_PARALLEL in args.modes:
        # ais.py compares 6_parallel with 1_bf within one binding and judges it
        # against the step's declaration; diffing it across bindings is not
        # defined yet.
        raise SystemExit(
            f"--modes {AIS_MODE_PARALLEL} is not supported by the cross-version wrapper; "
            f"run workflows/port_visits/ais.py with it directly"
        )
    if MODE_BFDRERUN in args.modes:
        raise SystemExit(BFDRERUN_REFUSED)
    args.steps = parse_choice_list(
        args.steps, choices=AIS_SELECTABLE_STEPS, flag="--steps", noun="step",
    )
    validate_steps(args.steps, args.thinned_message_table)
    args.start = _parse_date("--start", args.start)
    args.end = _parse_date("--end", args.end)
    if args.end < args.start:
        raise SystemExit(f"--end {args.end} is before --start {args.start}")
    if args.reuse_pin is not None:
        try:
            dit_bq.parse_pin_stamp(args.reuse_pin)
        except ValueError as exc:
            raise SystemExit(f"--reuse-pin: {exc}") from exc
    if args.pin_max_gb <= 0:
        raise SystemExit(f"--pin-max-gb must be > 0; got {args.pin_max_gb}")
    # Every binding's ais.py inherits DIT_MAX_NUM_WORKERS_CEILING (and gets any
    # --max-num-workers as an extra); check the env var before anything is pinned.
    max_num_workers_ceiling()
    # The flag, else DIT_VCPU_BUDGET (validated here, before anything is
    # pinned), else the default; split among the bindings that run at once.
    args.vcpu_budget, args.vcpu_budget_source = resolve_vcpu_budget(args.vcpu_budget)
    args.vcpu_budget_share = bindings_vcpu_budget(
        args.vcpu_budget, bindings=len(args.bindings), sequential=args.sequential_bindings,
    )
    # Field by field: the flag > the production target's sizing > unset, which
    # leaves each binding's ais.py on its own production-mirrored default.
    args.cli_worker_sizing = worker_sizing_from_args(args)
    args.worker_sizing = resolve_worker_sizing(
        args.cli_worker_sizing,
        PRODUCTION_TARGETS[args.baseline_production].worker_sizing
        if args.baseline_production is not None else UNSET_WORKER_SIZING,
    )
    args.binding_worker_images = dict(_parse_binding(b) for b in args.binding_worker_images)
    args.binding_image_tags = dict(_parse_binding(b) for b in args.binding_image_tags)
    _binding_names = {n for n, _ in args.bindings}
    for flag, overrides in (
        ("--binding-worker-image", args.binding_worker_images),
        ("--binding-image-tag", args.binding_image_tags),
    ):
        _unknown = set(overrides) - _binding_names
        if _unknown:
            raise SystemExit(
                f"{flag} references unknown binding(s): {sorted(_unknown)}; "
                f"declared bindings: {sorted(_binding_names)}"
            )
    return args, ais_extra_args


def bindings_vcpu_budget(budget: int, *, bindings: int, sequential: bool) -> int:
    """Each binding's share of the run's vCPU budget: the budget divided by the
    bindings that run at once (all of them, unless ``--sequential-bindings``
    or there is one), at least 1. Each binding's ais.py applies its share to
    its own jobs (``dit.workflow.worker_cap_within_budget``). Pure."""
    at_once = 1 if sequential or bindings <= 1 else bindings
    return max(1, budget // at_once)


def _apply_production_mode(args: argparse.Namespace) -> None:
    """Set and check what --baseline-production implies, before the generic
    parsing runs: the target defines the inputs, and the run must be the one
    production does (step 2 alone, one full-history recompute up to day D),
    or its output cannot match production's.

    A flag left unset takes the production value; one set to anything else
    is an error rather than silently replaced.
    """
    target = PRODUCTION_TARGETS[args.baseline_production]
    if args.production_date is None:
        raise SystemExit(
            "--baseline-production needs --production-date (day D of the production run)"
        )
    production_date = _parse_date("--production-date", args.production_date)
    conflicts = [
        flag for flag, value in (
            ("--thinned-message-table", args.thinned_message_table),
            ("--source-messages-fqn", args.source_messages_fqn),
            ("--source-segment-info-fqn", args.source_segment_info_fqn),
            ("--source-segs-activity-fqn", args.source_segs_activity_fqn),
            ("--reuse-pin", args.reuse_pin),
        )
        if value is not None
    ]
    if args.source_dataset_stem is not None:
        conflicts.append("--source-dataset-stem")
    # Any typed --cohort, staging-datalake included (parse_args leaves it None
    # when not typed): a cohort names staging tables, and production mode
    # reads production's own.
    if args.cohort is not None:
        conflicts.append("--cohort")
    if conflicts:
        no_cohort = (
            " (it pins production's own inputs and takes no --cohort)"
            if "--cohort" in conflicts else ""
        )
        raise SystemExit(
            f"--baseline-production {target.name} defines its own inputs and pins; "
            f"drop {', '.join(conflicts)}{no_cohort}"
        )
    fixed = (
        ("--steps", "steps", STEP_VISITS),
        ("--modes", "modes", MODE_BF),
        ("--start", "start", target.history_start.isoformat()),
        ("--end", "end", production_date.isoformat()),
    )
    for flag, attr, required in fixed:
        value = getattr(args, attr)
        if value is None:
            setattr(args, attr, required)
        elif value != required:
            raise SystemExit(
                f"--baseline-production runs what production runs: {flag} must be "
                f"{required}, got {value}"
            )
    args.production_date = production_date
    args.production_inputs_as_of = _parse_timestamp(
        "--production-inputs-as-of", args.production_inputs_as_of,
    )
    args.production_output_as_of = _parse_timestamp(
        "--production-output-as-of", args.production_output_as_of,
    )
    args.thinned_message_table = target.thinned_table
    args.source_segment_info_fqn = target.segment_info_table
    args.source_segs_activity_fqn = target.segs_activity_table


def _parse_timestamp(flag: str, s: Optional[str]) -> Optional[datetime]:
    """An ISO timestamp with an explicit zone (``Z`` or an offset), or None."""
    if s is None:
        return None
    try:
        parsed = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SystemExit(f"{flag}: invalid ISO timestamp {s!r}") from exc
    if parsed.tzinfo is None:
        raise SystemExit(f"{flag}: {s!r} needs a time zone, e.g. 2026-10-22T07:53:20Z")
    if parsed.microsecond:
        raise SystemExit(f"{flag}: {s!r} must be whole seconds (the pin's precision)")
    return parsed


def _parse_binding(spec: str) -> tuple[str, str]:
    if "=" not in spec:
        raise SystemExit(f"--binding must be name=ref; got: {spec!r}")
    name, ref = spec.split("=", 1)
    if not name or not ref:
        raise SystemExit(f"--binding must be name=ref with both parts non-empty; got: {spec!r}")
    return name, ref


def _parse_date(flag: str, s: str) -> date:
    try:
        return date.fromisoformat(s)
    except ValueError as exc:
        raise SystemExit(f"{flag}: invalid date {s!r}; expected YYYY-MM-DD") from exc


# --------------------------------------------------------------------------
# Pre-flight: verify refs
# --------------------------------------------------------------------------

def _verify_refs(pipeline_dir: str, bindings: list[tuple[str, str]]) -> None:
    if not Path(pipeline_dir, ".git").exists():
        raise SystemExit(f"--pipeline-dir {pipeline_dir} is not a git repo.")
    for name, ref in bindings:
        result = subprocess.run(
            ["git", "-C", pipeline_dir, "rev-parse", "--verify", "--quiet", ref + "^{commit}"],
            capture_output=True, text=True,
        )
        if result.returncode != 0:
            raise SystemExit(
                f"binding {name!r} ref {ref!r} not found in {pipeline_dir}. "
                f"Fetch it first (e.g. `git -C {pipeline_dir} fetch origin {ref}`)."
            )
        logger.info("binding %s: ref %s resolves to %s", name, ref, result.stdout.strip())


# --------------------------------------------------------------------------
# Pin the sources (copies in tech_great_expectations, dit.bq.pin_source_into_experiment)
# --------------------------------------------------------------------------

# Roles in the pinned-copy names. Keeping the sources and the optional
# thinned table in DIFFERENT roles prevents a name collision when a caller
# supplies a --thinned-message-table whose basename matches a source's
# (e.g. "messages_positions").
_SOURCE_PIN_ROLE = "cross_version"
_THINNED_PIN_ROLE = "cross_version_thinned"

# Time column of messages_positions and of the thinned table. Both
# pipe-anchorages CLIs read them by DATE(timestamp) over the run's dates.
_WINDOW_COLUMN = "timestamp"


@dataclasses.dataclass(frozen=True)
class _PinnedSources:
    """What every binding reads: the pinned copies and the inclusive date
    range the windowed copies cover. Threaded through `_run_binding` ->
    `_ais_args_for_binding`, which forwards `start` / `end` too, so a
    binding cannot run over dates its copies don't hold.

    A field is None when no selected step reads it: `messages_positions`
    without step 1, `segment_info` / `segs_activity` without step 2, and
    `thinned` unless step 2 runs alone. Frozen so nothing changes the pins
    between pinning and the `ais.py` invocations.

    `production_output` is set only with --baseline-production: production's
    output pinned as of the end of its run, which every binding is diffed
    against. No binding reads it.
    """
    start: date
    end: date
    messages_positions: Optional[str] = None
    segment_info: Optional[str] = None
    segs_activity: Optional[str] = None
    thinned: Optional[str] = None
    production_output: Optional[str] = None


@dataclasses.dataclass(frozen=True)
class _PinSpec:
    """One source to pin: the `_PinnedSources` field it fills, the table to
    copy, its role, and its window (None = whole table)."""
    field: str
    source_table: str
    role: str
    window: Optional[dit_bq.SourceWindow]


def _source_tables(
    args: argparse.Namespace,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """(messages_positions, segment_info, segs_activity) FQNs to pin: each
    `--source-*-fqn` override, else derived from `--source-dataset-stem`.

    None when neither is set: with --baseline-production no cohort is resolved
    and the target sets only what step 2 reads, so the messages are None (step
    1 never runs there)."""
    stem = args.source_dataset_stem

    def table(fqn: Optional[str], half: str, name: str) -> Optional[str]:
        if fqn:
            return fqn
        return f"{PROJECT}.{stem}_{half}.{name}" if stem else None

    return (
        table(args.source_messages_fqn, "internal", "messages_positions"),
        table(args.source_segment_info_fqn, "published", "segment_info"),
        table(args.source_segs_activity_fqn, "published", "segs_activity"),
    )


def _pin_specs(args: argparse.Namespace) -> list[_PinSpec]:
    """What the selected steps read, so what a run pins: step 1 reads
    `messages_positions` over the run's dates; step 2 reads `segment_info` and
    `segs_activity` whole (no date range) and, without step 1, the
    `--thinned-message-table` over the run's dates."""
    messages, segment_info, segs_activity = _source_tables(args)
    window = dit_bq.SourceWindow(
        column=_WINDOW_COLUMN, start=args.start, end=args.end + timedelta(days=1),
    )
    thin_reads = [_PinSpec("messages_positions", messages, _SOURCE_PIN_ROLE, window)]
    external_thinned = (
        [] if STEP_THIN in args.steps
        else [_PinSpec("thinned", args.thinned_message_table, _THINNED_PIN_ROLE, window)]
    )
    visits_reads = [
        *external_thinned,
        _PinSpec("segment_info", segment_info, _SOURCE_PIN_ROLE, None),
        _PinSpec("segs_activity", segs_activity, _SOURCE_PIN_ROLE, None),
    ]
    return [
        *(thin_reads if STEP_THIN in args.steps else []),
        *(visits_reads if STEP_VISITS in args.steps else []),
    ]


def _pin_sources(
    args: argparse.Namespace, pinned_at: datetime, *, reuse: bool,
) -> _PinnedSources:
    """Pin every `_pin_specs` source under the stamp of `pinned_at`, or with
    `reuse`, check that an earlier run's copies under that stamp exist.

    All copies share one stamp, so `--reuse-pin <stamp>` can recompute
    every name. A reused copy must match this run's experiment id, role,
    window and source table name, since all of them are in the name.
    """
    def pin(spec: _PinSpec) -> str:
        if reuse:
            return dit_bq.require_pinned_source(
                dit_bq.pinned_source_fqn(
                    spec.source_table,
                    experiment_id=args.experiment_id,
                    role=spec.role,
                    pinned_at=pinned_at,
                    window=spec.window,
                    project=PROJECT,
                ),
                project=PROJECT,
            )
        return dit_bq.pin_source_into_experiment(
            spec.source_table,
            experiment_id=args.experiment_id,
            role=spec.role,
            pinned_at=pinned_at,
            window=spec.window,
            expiration_days=args.pin_expiration_days,
            max_bytes=int(args.pin_max_gb * 1e9),
            dry_run=args.dry_run,
            project=PROJECT,
        )

    pinned = {spec.field: pin(spec) for spec in _pin_specs(args)}
    for field, fqn in pinned.items():
        logger.info("pinned %s: %s", field, fqn)
    return _PinnedSources(start=args.start, end=args.end, **pinned)


# Roles of the production pins; distinct from the copies' roles above.
_PRODUCTION_INPUT_ROLE = "production_input"
_PRODUCTION_OUTPUT_ROLE = "production_output"


def _production_times(
    args: argparse.Namespace, target: ProductionTarget,
) -> tuple[datetime, datetime]:
    """(inputs as of, output as of): the creation and finish times of
    production's Dataflow job for --production-date, unless both are given
    explicitly. The job's creation precedes its BigQuery reads and its
    finish follows its write; table metadata can't stand in, since the job
    touches its output table's description when it starts."""
    inputs_as_of = args.production_inputs_as_of
    output_as_of = args.production_output_as_of
    if inputs_as_of is None or output_as_of is None:
        run = dit_production.find_dataflow_job(
            project=target.dataflow_project,
            region=target.dataflow_region,
            name=target.job_name(args.production_date),
            created_after=dit_production.default_created_after(args.production_date),
        )
        logger.info("production job: %s (%s)", run.job_id, run.name)
        inputs_as_of = inputs_as_of or run.create_time
        output_as_of = output_as_of or run.end_time
    if output_as_of < inputs_as_of:
        raise SystemExit(
            f"production output pin {output_as_of.isoformat()} is before its inputs pin "
            f"{inputs_as_of.isoformat()}"
        )
    return inputs_as_of, output_as_of


def _check_inputs_unchanged_during_run(
    specs: Sequence[_PinSpec], inputs_as_of: datetime, output_as_of: datetime,
) -> None:
    """Refuse when an input was modified while production ran: pinning it
    at the job's start would then be ambiguous. A change after the run is
    fine, since time travel returns the earlier state. Only the latest
    modification is visible, so an earlier change inside the run that was
    followed by a later one goes unnoticed."""
    changed = [
        (spec.source_table, modified)
        for spec in specs
        for modified in [dit_bq.table_last_modified(spec.source_table, project=PROJECT)]
        if inputs_as_of < modified <= output_as_of
    ]
    if changed:
        details = ", ".join(f"{table} at {modified.isoformat()}" for table, modified in changed)
        raise SystemExit(
            f"inputs changed while production ran ({inputs_as_of.isoformat()} .. "
            f"{output_as_of.isoformat()}): {details}. Which state production read is "
            f"unknown. If you know when it read them, pass that time as "
            f"--production-inputs-as-of."
        )


def _pin_production(args: argparse.Namespace, target: ProductionTarget) -> _PinnedSources:
    """Pin production's inputs as of its job's start and its output as of
    the job's end, as time-travel views (no copies), after checking both stay
    readable for the run and that no input changed during production's run."""
    inputs_as_of, output_as_of = _production_times(args, target)
    # Before any time-travel check or pin: a job from before the target's
    # segment_info cutover read another table.
    problem = segment_info_cutover_problem(target, inputs_as_of)
    if problem:
        raise SystemExit(problem)
    specs = [
        dataclasses.replace(spec, role=_PRODUCTION_INPUT_ROLE) for spec in _pin_specs(args)
    ]
    deadline = min(
        dit_bq.check_time_travel(
            table, as_of=as_of, margin_hours=args.production_margin_hours, project=PROJECT,
        )
        for table, as_of in (
            *((spec.source_table, inputs_as_of) for spec in specs),
            (target.output_table, output_as_of),
        )
    )
    _check_inputs_unchanged_during_run(specs, inputs_as_of, output_as_of)
    logger.info(
        "production baseline %s, day %s, %s: inputs as of %s, output as of %s; "
        "readable through time travel until %s",
        target.name, args.production_date, target.deployed_version,
        inputs_as_of.isoformat(), output_as_of.isoformat(), deadline.isoformat(),
    )

    def view(
        source_table: str, role: str, as_of: datetime,
        window: Optional[dit_bq.SourceWindow],
    ) -> str:
        return dit_bq.pin_view_into_experiment(
            source_table,
            experiment_id=args.experiment_id,
            role=role,
            as_of=as_of,
            window=window,
            expiration_days=args.pin_expiration_days,
            max_bytes=int(args.pin_max_gb * 1e9),
            dry_run=args.dry_run,
            project=PROJECT,
        )

    pinned = {
        spec.field: view(spec.source_table, spec.role, inputs_as_of, spec.window)
        for spec in specs
    }
    # The output is pinned whole (no window). Production's port-visits table
    # requires a partition filter since pipe-anchorages v5.0.1, which rejects
    # WHERE TRUE; dit.bq filters on the partition column without excluding a
    # row, inside the view, so readers of the view need no filter of their own.
    production_output = view(target.output_table, _PRODUCTION_OUTPUT_ROLE, output_as_of, None)
    for field, fqn in {**pinned, "production_output": production_output}.items():
        logger.info("pinned %s: %s", field, fqn)
    return _PinnedSources(
        start=args.start, end=args.end, production_output=production_output, **pinned,
    )


# --------------------------------------------------------------------------
# Per-binding run via git worktree
# --------------------------------------------------------------------------

def _ais_args_for_binding(
    extra_args: list[str],
    *,
    pinned: _PinnedSources,
    suffix: str,
    experiment_id: str,
    binding_name: str,
    modes: Sequence[str],
    steps: Sequence[str] = AIS_SELECTABLE_STEPS,
    worker_image: Optional[str] = None,
    image_tag: Optional[str] = None,
    worker_sizing: WorkerSizing = UNSET_WORKER_SIZING,
    vcpu_budget: int | None = None,
) -> list[str]:
    """Strip user-supplied overrides for fields the wrapper owns, then
    re-inject the wrapper's values.

    ``worker_sizing`` is the wrapper's resolved sizing (its own flags, else
    the production target's), emitted as ais.py's ``--worker-machine-type`` /
    ``--disk-size-gb`` for each field that is set.

    ``vcpu_budget`` is the binding's share of the run's vCPU budget
    (:func:`bindings_vcpu_budget`), emitted as ais.py's ``--vcpu-budget``
    when given.

    ``steps`` must be the selection ``pinned`` was built for: each source
    flag is emitted only when it was pinned.

    ``--image-tag`` (the submitter image) follows the same rule as
    ``--worker-image``: dropped from the extras and re-injected only when the
    wrapper has a per-binding value (``--binding-image-tag``).

    The pinned copies live in ``tech_great_expectations`` (not in a
    ``<stem>_internal`` / ``<stem>_published`` shape that
    ``--source-dataset-stem`` could address), so M4's per-table FQN flags
    (``--source-messages-fqn`` / ``--source-segment-info-fqn`` /
    ``--source-segs-activity-fqn``) are the only way to route ais.py at
    them. ``--start`` / ``--end`` come from the pin too: the windowed
    copies hold only those dates.

    ``--suffix`` controls table names; ``--experiment-id`` +
    ``--binding-name`` flow into Dataflow job names and BQ labels.
    ``--worker-image`` is dropped only when a wrapper-supplied value is
    present -- otherwise ais.py's default wins (no override, no drop).
    """
    # --thinned-message-table, --source-* and the dates are ALWAYS dropped
    # in cross-version runs -- the wrapper exclusively owns these knobs (it
    # pinned the inputs and knows the copies' FQNs and window). A
    # user-supplied --source-messages-fqn (etc.) in extra_args could
    # otherwise leak an unpinned table into one binding, defeating the
    # cross-version pin.
    drop_kvs = {
        "--source-dataset-stem",
        "--source-messages-fqn",
        "--source-segment-info-fqn",
        "--source-segs-activity-fqn",
        "--start", "--end",
        "--suffix", "--experiment-id", "--binding-name",
        "--thinned-message-table",
        # --modes is the wrapper's own flag (it selects which modes to run
        # AND which to diff); a user extra must not desync the two halves.
        # --steps likewise also decides what is pinned and diffed.
        "--modes", "--steps",
        # The wrapper's own sizing and budget flags (parse_args consumes them,
        # so they reach here only from a direct caller).
        WORKER_MACHINE_TYPE_FLAG, DISK_SIZE_GB_FLAG, VCPU_BUDGET_FLAG,
    }
    if worker_image is not None:
        drop_kvs = drop_kvs | {"--worker-image"}
    if image_tag is not None:
        drop_kvs = drop_kvs | {"--image-tag"}
    out: list[str] = []
    skip_next = False
    for arg in extra_args:
        if skip_next:
            skip_next = False
            continue
        if arg in drop_kvs:
            skip_next = True
            continue
        if any(arg.startswith(k + "=") for k in drop_kvs):
            continue
        out.append(arg)
    out.extend([
        # Per-table FQN overrides (M4 of canonical-dataset migration) point
        # ais.py at the pinned copies in tech_great_expectations. Each
        # binding reads the SAME copies so any output divergence is
        # attributable to pipeline code, not source-data drift. Each one is
        # emitted below only when a selected step reads it.
        "--start", pinned.start.isoformat(),
        "--end", pinned.end.isoformat(),
        "--steps", ",".join(steps),
        # Forward the mode selection so each binding RUNS only the modes we
        # will diff. Before ais.py grew --modes, a --modes subset narrowed the
        # diff set only -- every binding still ran all three, so the flag
        # saved nothing on the expensive half.
        "--modes", ",".join(modes),
        "--suffix", suffix,
        "--experiment-id", experiment_id,
        "--binding-name", binding_name,
        # No --allow-dirty-tree needed: --suffix makes ais.py record git state
        # as-is (the worktree is a committed ref) and skip the auto-snapshot path.
    ])
    if worker_image is not None:
        out.extend(["--worker-image", worker_image])
    if image_tag is not None:
        out.extend(["--image-tag", image_tag])
    out.extend(worker_sizing_argv(worker_sizing))
    if vcpu_budget is not None:
        out.extend([VCPU_BUDGET_FLAG, str(vcpu_budget)])
    pinned_flags = (
        ("--source-messages-fqn", pinned.messages_positions),
        ("--source-segment-info-fqn", pinned.segment_info),
        ("--source-segs-activity-fqn", pinned.segs_activity),
        ("--thinned-message-table", pinned.thinned),
    )
    out.extend(
        token for flag, fqn in pinned_flags if fqn is not None for token in (flag, fqn)
    )
    return out


def _binding_sizings(args: argparse.Namespace) -> dict[str, WorkerSizing]:
    """What every binding's ais.py runs each selected step on: the wrapper's
    resolved sizing, else ais.py's production-mirrored step default."""
    return {
        step: resolve_worker_sizing(args.worker_sizing, AIS_STEP_WORKER_SIZING[step])
        for step in args.steps
    }


def _extra_flag_value(extra_args: Sequence[str], flag: str) -> str | None:
    """The value the bindings' ais.py gets for ``flag`` from the extras (last
    one wins, as in argparse), as ``--flag V`` or ``--flag=V``; ``None`` when
    absent."""
    # Each arg with the one after it (None after the last).
    pairs = zip(extra_args, [*extra_args[1:], None], strict=False)
    values = [
        arg.split("=", 1)[1] if arg.startswith(f"{flag}=") else following
        for arg, following in pairs
        if arg.startswith(f"{flag}=") or (arg == flag and following is not None)
    ]
    return values[-1] if values else None


def _extra_runner(extra_args: Sequence[str]) -> str:
    """The ``--runner`` the bindings' ais.py gets from the extras (last one
    wins, as in argparse); ais.py's default ``dataflow`` when absent."""
    return _extra_flag_value(extra_args, "--runner") or "dataflow"


def bindings_budget_warning(
    args: argparse.Namespace, extra_args: Sequence[str],
) -> str | None:
    """The warning for bindings that together may exceed the whole vCPU budget,
    or ``None``. Pure.

    Each binding's ais.py checks only its own share. With an explicit
    ``--max-num-workers`` (passed through to every binding, which wins over
    its share; e.g. a production baseline's 100), the bindings at once x the
    jobs each runs at once (its modes with ``--parallel``, else one) x the
    workers x the largest vCPUs per worker of their machine types can exceed
    the budget without any binding warning about the total. A warning only,
    never a refusal. ``None`` on DirectRunner, without an explicit cap, or when
    a machine type's vCPUs cannot be read."""
    raw = _extra_flag_value(extra_args, MAX_NUM_WORKERS_FLAG)
    if raw is None or _extra_runner(extra_args) != "dataflow":
        return None
    try:
        workers = int(raw)
        vcpus = max(machine_vcpus(s.machine_type) for s in _binding_sizings(args).values())
    except ValueError:
        return None
    bindings = 1 if args.sequential_bindings or len(args.bindings) <= 1 else len(args.bindings)
    jobs = len(args.modes) if "--parallel" in extra_args else 1
    total = bindings * jobs * workers * vcpus
    if total <= args.vcpu_budget:
        return None
    return (
        f"vCPU budget exceeded across bindings: {bindings} binding(s) at once x {jobs} "
        f"Dataflow job(s) each x {workers} worker(s) ({MAX_NUM_WORKERS_FLAG}, which wins "
        f"over each binding's share of {args.vcpu_budget_share}) x {vcpus} vCPU = up to "
        f"{total} vCPU, above the budget of {args.vcpu_budget}. world-fishing-827 shares its "
        f"regional CPU quota with production. Lower {MAX_NUM_WORKERS_FLAG}, pass "
        f"--sequential-bindings, or raise {VCPU_BUDGET_FLAG} if you mean it."
    )


def _stream_prefixed(stream, prefix: str, sink) -> None:
    """Reader thread: copies lines from ``stream`` to ``sink`` with ``prefix``.
    Python's stdout is GIL-protected at the per-write level, so concurrent
    reader threads on different subprocesses interleave cleanly at line
    granularity."""
    try:
        for line in iter(stream.readline, ""):
            sink.write(f"{prefix}{line}")
            sink.flush()
    finally:
        stream.close()


def _run_binding(
    *,
    name: str,
    ref: str,
    experiment_id: str,
    pinned: _PinnedSources,
    suffix: str,
    modes: Sequence[str],
    steps: Sequence[str],
    pipeline_dir: str,
    ais_extra_args: list[str],
    dry_run: bool,
    worker_image: Optional[str] = None,
    image_tag: Optional[str] = None,
    worker_sizing: WorkerSizing = UNSET_WORKER_SIZING,
    vcpu_budget: int | None = None,
) -> int:
    worktree_dir = tempfile.mkdtemp(prefix=f"dit-xv-{name}-")
    try:
        subprocess.run(
            ["git", "-C", pipeline_dir, "worktree", "add", "--force", worktree_dir, ref],
            check=True, capture_output=True, text=True,
        )
        logger.info("binding %s: worktree at %s @ %s", name, worktree_dir, ref)

        argv = _ais_args_for_binding(
            ais_extra_args,
            pinned=pinned, suffix=suffix,
            experiment_id=experiment_id, binding_name=name,
            modes=modes,
            steps=steps,
            worker_image=worker_image,
            image_tag=image_tag,
            worker_sizing=worker_sizing,
            vcpu_budget=vcpu_budget,
        )
        cmd = [sys.executable, str(AIS_WORKFLOW), *argv]
        logger.info("binding %s: invoking %s", name, " ".join(shlex.quote(c) for c in cmd))
        if worker_image is not None:
            logger.info("binding %s: --worker-image override -> %s", name, worker_image)
        if image_tag is not None:
            logger.info("binding %s: --image-tag override -> %s", name, image_tag)

        if dry_run:
            logger.info("binding %s: --dry-run set; skipping ais.py invocation", name)
            return 0

        # Stream subprocess output with a [binding-name] prefix so parallel
        # runs interleave readably. stderr is merged into stdout to keep
        # ordering coherent.
        prefix = f"[{name}] "
        env = {**os.environ}
        proc = subprocess.Popen(
            cmd, cwd=worktree_dir, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1,
        )
        reader = threading.Thread(
            target=_stream_prefixed,
            args=(proc.stdout, prefix, sys.stderr),
            daemon=True,
        )
        reader.start()
        rc = proc.wait()
        reader.join()
        return rc
    finally:
        # `git worktree remove --force` works even if the worktree path was modified.
        subprocess.run(
            ["git", "-C", pipeline_dir, "worktree", "remove", "--force", worktree_dir],
            check=False, capture_output=True,
        )
        # Tolerate residue if git's bookkeeping somehow left files behind.
        shutil.rmtree(worktree_dir, ignore_errors=True)
        logger.info("binding %s: worktree torn down", name)


# --------------------------------------------------------------------------
# Pairwise diffs
# --------------------------------------------------------------------------

#: Output table prefix per step, as ais.py names them.
_OUTPUT_PREFIX_BY_STEP = {STEP_THIN: "port_events", STEP_VISITS: "port_visits"}


def _output_table(dest_dataset: str, suffix: str, mode: str, step: str) -> str:
    """A binding's output of ``step`` for ``mode``."""
    return f"{PROJECT}.{dest_dataset}.{_OUTPUT_PREFIX_BY_STEP[step]}_{suffix}_{mode}"


def _compare_outputs(table_a: str, table_b: str, step: str) -> int:
    """table-check two outputs of ``step`` on that step's key."""
    return dit_compare.compare_tables(
        table_a, table_b, keys=list(COMPARE_KEYS_BY_STEP[step]), view_suffix="",
    )


def _diff_pair(
    *, dest_dataset: str, a_suffix: str, b_suffix: str, mode: str, step: str,
) -> int:
    """Diff two bindings' outputs of ``step`` on that step's key."""
    return _compare_outputs(
        _output_table(dest_dataset, a_suffix, mode, step),
        _output_table(dest_dataset, b_suffix, mode, step),
        step,
    )


_SKIPPED = -1  # sentinel rc for diff pairs we couldn't run

#: The production side's name in diff results (--baseline-production).
_PRODUCTION_SIDE = "production"


def _run_production_diffs(
    *,
    modes: list[str],
    step: str,
    suffix_by_binding: dict[str, str],
    dest_dataset: str,
    failed_bindings: set[str],
    production_output: str,
) -> dict[tuple[str, str, str], int]:
    """Diff every binding's ``step`` output with production's pinned output,
    per mode. The binding is table A and production table B, so table-check's
    "only in A" rows are the candidate's and "only in B" rows production's."""
    def diff(mode: str, name: str) -> int:
        if name in failed_bindings:
            logger.info("diff mode=%s %s vs %s -> SKIPPED (binding %s failed)",
                        mode, name, _PRODUCTION_SIDE, name)
            return _SKIPPED
        rc = _compare_outputs(
            _output_table(dest_dataset, suffix_by_binding[name], mode, step),
            production_output,
            step,
        )
        verdict = "IDENTICAL" if rc == 0 else f"DIFFERENT (table-check rc={rc})"
        logger.info("diff mode=%s %s vs %s -> %s", mode, name, _PRODUCTION_SIDE, verdict)
        return rc

    return {
        (mode, name, _PRODUCTION_SIDE): diff(mode, name)
        for mode in modes
        for name in suffix_by_binding
    }


def _run_diffs(
    *,
    modes: list[str],
    step: str,
    suffix_by_binding: dict[str, str],
    dest_dataset: str,
    failed_bindings: set[str],
) -> dict[tuple[str, str, str], int]:
    """Diff every pair of bindings' ``step`` outputs, per mode."""
    results: dict[tuple[str, str, str], int] = {}
    bindings = list(suffix_by_binding.keys())
    for mode in modes:
        for a, b in itertools.combinations(bindings, 2):
            if a in failed_bindings or b in failed_bindings:
                results[(mode, a, b)] = _SKIPPED
                failed_side = a if a in failed_bindings else b
                logger.info("diff mode=%s %s vs %s -> SKIPPED (binding %s failed)",
                            mode, a, b, failed_side)
                continue
            rc = _diff_pair(
                dest_dataset=dest_dataset,
                a_suffix=suffix_by_binding[a],
                b_suffix=suffix_by_binding[b],
                mode=mode,
                step=step,
            )
            results[(mode, a, b)] = rc
            verdict = "IDENTICAL" if rc == 0 else f"DIFFERENT (table-check rc={rc})"
            logger.info("diff mode=%s %s vs %s -> %s", mode, a, b, verdict)
    return results


def _summarize(results: dict[tuple[str, str, str], int]) -> str:
    lines = ["", "Cross-version diff summary:"]
    for (mode, a, b), rc in results.items():
        if rc == _SKIPPED:
            verdict = "SKIPPED"
        elif rc == 0:
            verdict = "IDENTICAL"
        else:
            verdict = "DIFFERENT"
        lines.append(f"  mode={mode}  {a} vs {b}  -> {verdict}  (rc={rc})")
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def _pin(args: argparse.Namespace) -> _PinnedSources:
    """Pin what the bindings read: with --baseline-production, production's
    inputs and output as time-travel views; otherwise copies of the sources,
    or an earlier run's copies with --reuse-pin."""
    if args.baseline_production is not None:
        return _pin_production(args, PRODUCTION_TARGETS[args.baseline_production])
    reuse = args.reuse_pin is not None
    pinned_at = (
        dit_bq.parse_pin_stamp(args.reuse_pin) if reuse
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    logger.info("pin stamp: %s (%s)", dit_bq.format_pin_stamp(pinned_at),
                "reusing an earlier run's copies" if reuse else "new copies")
    logger.info("pinning: %s (copies in %s.tech_great_expectations)",
                ", ".join(spec.source_table for spec in _pin_specs(args)), PROJECT)
    pinned = _pin_sources(args, pinned_at, reuse=reuse)
    if not reuse and not args.dry_run:
        logger.info("to rerun on these copies, pass --reuse-pin %s",
                    dit_bq.format_pin_stamp(pinned_at))
    return pinned


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args, ais_extra_args = parse_args(argv)

    logger.info("experiment_id: %s", args.experiment_id)
    if args.baseline_production is not None:
        logger.info("baseline: production %s for %s", args.baseline_production,
                    args.production_date)
    logger.info("date range (inclusive): %s -> %s", args.start, args.end)
    logger.info("bindings: %s", args.bindings)
    logger.info("modes: %s", args.modes)
    logger.info("steps: %s", ",".join(args.steps))
    logger.info("pipeline_dir: %s", args.pipeline_dir)
    binding_sizings = _binding_sizings(args)
    log_worker_sizings({f"every binding's {step}": s for step, s in binding_sizings.items()})
    logger.info(
        "vCPU budget: %d (%s); each binding's ais.py gets %d as --vcpu-budget (%s)",
        args.vcpu_budget, args.vcpu_budget_source, args.vcpu_budget_share,
        "one binding at a time" if args.sequential_bindings or len(args.bindings) == 1
        else f"{len(args.bindings)} bindings side by side",
    )
    budget_warning = bindings_budget_warning(args, ais_extra_args)
    if budget_warning is not None:
        logger.warning("%s", budget_warning)
    if _extra_runner(ais_extra_args) == "dataflow":
        # The bindings read pinned copies, which no longer look like staging
        # tables, so the hint is given here, on the sources pinned from.
        log_production_sizing_hint(
            args.cli_worker_sizing, binding_sizings,
            [spec.source_table for spec in _pin_specs(args)],
        )

    _verify_refs(args.pipeline_dir, args.bindings)
    pinned = _pin(args)

    # Each binding gets a deterministic suffix the diff step can address.
    suffix_by_binding = {
        name: f"{args.experiment_id}-{name}" for name, _ in args.bindings
    }

    def _invoke(name: str, ref: str) -> tuple[str, int]:
        rc = _run_binding(
            name=name, ref=ref,
            experiment_id=args.experiment_id,
            pinned=pinned,
            suffix=suffix_by_binding[name],
            modes=args.modes,
            steps=args.steps,
            pipeline_dir=args.pipeline_dir,
            ais_extra_args=ais_extra_args,
            dry_run=args.dry_run,
            worker_image=args.binding_worker_images.get(name),
            image_tag=args.binding_image_tags.get(name),
            worker_sizing=args.worker_sizing,
            vcpu_budget=args.vcpu_budget_share,
        )
        return name, rc

    rc_by_binding: dict[str, int] = {}
    if args.sequential_bindings or len(args.bindings) == 1:
        logger.info("running %d binding(s) sequentially", len(args.bindings))
        for name, ref in args.bindings:
            n, rc = _invoke(name, ref)
            rc_by_binding[n] = rc
    else:
        logger.info("running %d bindings in parallel", len(args.bindings))
        with ThreadPoolExecutor(max_workers=len(args.bindings)) as ex:
            for n, rc in ex.map(lambda nr: _invoke(*nr), args.bindings):
                rc_by_binding[n] = rc

    failed_bindings = {n for n, rc in rc_by_binding.items() if rc != 0}
    for name, rc in rc_by_binding.items():
        if rc != 0:
            logger.error("binding %s failed with rc=%d", name, rc)

    if args.dry_run:
        logger.info("--dry-run set; skipping diffs.")
        return 1 if failed_bindings else 0

    production_results = (
        _run_production_diffs(
            modes=args.modes,
            step=args.steps[-1],
            suffix_by_binding=suffix_by_binding,
            dest_dataset=args.dest_dataset,
            failed_bindings=failed_bindings,
            production_output=pinned.production_output,
        )
        if pinned.production_output is not None else {}
    )
    results = {
        **production_results,
        **_run_diffs(
            modes=args.modes,
            step=args.steps[-1],
            suffix_by_binding=suffix_by_binding,
            dest_dataset=args.dest_dataset,
            failed_bindings=failed_bindings,
        ),
    }
    print(_summarize(results), file=sys.stderr)
    return 1 if failed_bindings else 0


if __name__ == "__main__":
    sys.exit(main())
