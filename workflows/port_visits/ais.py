"""Mode equivalence integration test for pipe-anchorages port-visits (AIS staging).

Drives the two-step port-visits pipeline (``thin_port_messages`` -> ``port_visits``,
pipe-anchorages' ``port-state-transitions`` -> ``port-visits``) three different
ways ("modes") and asserts all three produce identical output on the per-mode
``port_visits_..._<mode>`` BQ tables. Any divergence between modes signals
non-determinism in the pipeline or a bug in the partitioned-write / re-run
logic.

Modes (each gets its own UUID-suffixed output table; compared pairwise at the
end):

* ``_1_bf``: a single thin+visits over ``[start, end]``. Range-mode oracle.
* ``_2_bfd``: thin+visits ending ``tail_days`` short, then per-day thin+visits
  for each tail day. Mirrors steady-state daily reprocessing.
* ``_3_bftruncate``: a full thin+visits over the whole range, then the same
  per-day re-runs as ``_2_bfd``. Tests that re-running already-processed days
  truncates partitions cleanly.

* ``_6_parallel`` (opt-in, step 1 only): the window cut into slices
  (``--slices``, default ``month``), every slice its own Dataflow job, all
  submitted at once into the one table of the mode, then compared with
  ``_1_bf``. It tests whether ``thin_port_messages`` may load slices in
  parallel, as a backfill with several concurrent intervals would. The
  verdict is judged against the step's declaration in
  ``workflows/port_visits/orchestration.py`` (``dit.orchestration.judge``):
  allowed and identical passes; allowed and different, or a failed slice,
  fails. Needs ``--steps thin_port_messages`` and ``1_bf`` in ``--modes``.
  Step 2 is refused: it writes its whole table with WRITE_TRUNCATE
  (pipe-anchorages v5.0.1 ``pipelines/port_visits/main.py``), so slices would
  replace each other's output. The mode never reads the run cache (a hit
  would report an older run's concurrency as this one's); its ``dit_runs``
  row is still written, for cleanup: with ``status='succeeded'`` when every
  slice succeeded, and with ``status='failed'`` when a slice failed
  (``ParallelSlicesFailed``), so ``make dit-cancel RUN_ID=<run id>`` drops a
  partly filled table too. The parallel jobs together may use ``slices in
  flight x --max-num-workers`` workers; above 100 the run is refused unless
  ``--allow-many-workers`` (:func:`check_total_workers`).

* ``_7_bfdrerun`` (opt-in): ``_2_bfd``, then the tail days rerun one by one,
  in order, through the end. The rerun test of the incremental visits axis
  (below).

There is no ``_4_mutate_recover`` mode here -- that was pipe-gaps' Bug A
trigger and doesn't apply to port-visits. The numbers 4 and 5 are taken by
modes of other workflows (pipe-gaps, pipe-segment), so the parallel mode is 6
everywhere.

Variants: mode, visits, side (pipe-anchorages PR #184)
------------------------------------------------------
PR #184 (PIPELINE-4845) adds an incremental mode to ``port-visits``:
``--incremental``, a state table (``--bq-out-port-visits-state``,
``--bq-in-port-visits-state``) and two pre-hooks. Built against its head
2bc6bde (2026-12-02), retargeted to head cd3f9b0 (2026-12-03), read and not
run. A run is a list of *variants*, modelled on the
segmenter's (``workflows/pipe_segment/ais.py``, PR #227):

* **visits** (``--visits``, or ``mode:visits`` in ``--modes``): ``full``
  (default; today's rebuild from ``--start``, no state flag), ``full-state``
  (the same rebuild through the PR's resumable DAG, also writing the state of
  its last day: the PR's bootstrap) and ``incremental`` (each job over its own
  slice, from the state of the day before).
* **side**: a ``--modes`` entry ending in ``@base`` runs on ``--base-image``,
  an overlay image of the PR's base (pipe-anchorages main a9a9d4c, tag
  v5.1.1), as submitter and worker; the others on ``--image-tag`` /
  ``--worker-image``, the head.

The head's ``full`` variant of a mode is *plain*: its tables, job names,
labels and cache key are those the mode had before (``1_bf``, not
``1_bf_full``), so every earlier invocation, the drift spec and the
cross-version wrapper run unchanged. Other variants are tagged
``<mode>_fs`` / ``<mode>_inc``, and ``_base`` on the base side.

How an incremental chain bootstraps: its first job passes ``--incremental``
too, on empty tables. ``verify_prior_state_hook`` then finds no state for the
day before and no visits up to it, takes it as the first run of the history
and starts from an empty state (``pipelines/port_visits/hooks.py``). The
PR's own bootstrap, a full run with the state flag, is the ``full-state``
variant; its state of the last day is compared with the incremental ones, so
"a full-state bootstrap then incremental days" is covered by transitivity.

Checks before anything is pinned or run, all without a cloud call:

* every plan of a variant that is not plain chains (``dit.slices.check_chain``:
  no gap, reruns continue to the end, the PR's reprocess contract);
* an incremental variant finds the state of the day before every job
  (:func:`check_state_chain`). The PR writes the state of a job's last day
  only, so ``3_bftruncate:incremental`` is refused: after one job over the
  window there is no state of the day before a tail day. ``7_bfdrerun`` is
  the rerun test that works;
* ``full-state`` and ``incremental`` need an image known to hold the PR's
  flags (:func:`check_incremental_support`): its tag names the PR head's
  commit (build.sh puts it there), or ``--assume-incremental-support``.
  pipe-anchorages accepts unknown flags (``allow_unknown=True``), so on older
  code the job would silently run a full rebuild;
* at run start, the visits and state tables of every variant that writes
  state must be empty (``require_empty_outputs``, ``dit.bq``).

Comparison: the visits tables of all sequential variants, on ``visit_id``,
each with the first (``--compare reference``, the default since 2026-12-03;
``1_bf:full@base`` when selected) or every pair (``--compare all-pairs``, the
default until then). The state
tables of the variants that write state (head only: the base has none) are
compared on ``(ssvid, vessel_id, as_of_date)``, through views of the window's
last day (``compare_state``). Any difference fails the run. A known
difference, stated by the PR's author: vessels with records of several
segments at the same instant keep the record of the segment with the most
records in the range walked, so incremental day by day can differ from a full
rebuild. Check that first when a difference appears; it is not accepted
beforehand.

Step 2's input when no variant runs step 1 (``--steps port_visits``):

* ``--thin-once``: step 1 once over the window, on the head's images, into
  ``port_events_<suffix>_input``, read by every variant. For the staging
  cohort, whose ``raw_port_events`` exists only as 365 legacy date-sharded
  tables (``bq ls``, 2026-12-02), which DIT does not read. Its cache key is
  that of ``--steps thin_port_messages --modes 1_bf``, the same job.
* ``--thinned-message-table``: read as given by plain variants (the
  cross-version wrapper passes a copy it made); a run with any other variant
  pins it by copy first (``dit.bq.pin_source_into_experiment``, over
  ``[--start, --end]``, ``--reuse-pin``), so it cannot move under variants
  run over hours.

Only plain variants read the run cache; the others write their rows (with
the state table and, when the state is compared, the view of the last day)
for cleanup only. Every output is in a run record: a variant's visits,
thinned and state tables and its view in the variant's, the ``--thin-once``
table in its own. Each record's outputs get one expiry when it is done
(``dit.workflow.run_with_cache``; ``--output-expiration-days``). The pinned
copy of ``--thinned-message-table`` is in no record and keeps its own
``--pin-expiration-days``. The incremental step is declared
sequential in ``workflows/port_visits/orchestration.py``
(``port_visits[incremental]``, claimed by the PR).

``--dry-run`` prints the configuration and every mode's jobs (slice, job name)
and returns before anything is resolved, pinned, built or submitted. It does
not read the pipeline commit and does not run the image guard.

Steps (``--steps``, default both, in pipeline order):

* ``thin_port_messages``: messages -> thinned port messages (production's
  ``raw_port_events``), written to ``port_events_<suffix>_<mode>``.
* ``port_visits``: thinned port messages -> visits, written to
  ``port_visits_<suffix>_<mode>``.

``--steps port_visits`` skips step 1 and requires ``--thinned-message-table``
as step 2's input, e.g. production's ``raw_port_events`` for a change that
lives in step 2 only, or ``--thin-once`` (step 1 once for every variant).
``--steps thin_port_messages`` runs step 1 alone. The modes compare the output of the LAST selected step: visits on ``visit_id``,
or thinned messages on ``(identifier, timestamp)``. That key was unique in
every mode of the 2026-10-22 staging smoke; it is not guaranteed (a segment
could hold two messages in one second), but it serves for QA.

Date semantics: ``--start`` and ``--end`` are **inclusive on both ends**.
pipe-anchorages' ``--end-date`` is exclusive, so the workflow passes
``end + 1 day`` (``_exclusive_end``). (Pipe-gaps' workflow uses half-open
dates, matching detect-gaps' CLI.)

The pipeline CLI is the one production runs: pipe-anchorages v5.0.1
(``core.ais.v5``, since 2026-11-04). Its commands are
``port-state-transitions`` / ``port-visits``, with ``--bq-in-*`` /
``--bq-out-*`` flags, the exclusive ``--end-date`` and a required
``--labels`` on every runner. The CLI of v4.6.4 and before
(``thin_port_messages`` / ``port_visits``, underscore flags) and the
``--pipeline-cli`` switch were removed on 2026-11-19. DIT's own step names
stay ``thin_port_messages`` and ``port_visits``.

Images. pipe-anchorages has no option to name Beam's BigQuery staging
dataset, and DIT's service account may not create one. So the default
``--image-tag`` (submitter) and ``--worker-image`` (Dataflow workers) are a
DIT-built overlay of v5.0.1 (``docker/overlays/pipe-anchorages-temp-dataset/``).
The workflow hands it the dataset through the ``DIT_BQ_TEMP_DATASET``
container env var. The overlay must be both submitter and worker.

The default image holds v5.0.1 and nothing else. For a checkout that is
unreviewed (dirty, a snapshot, or not merged into ``origin/main``), a run
that would execute the default image refuses to start (``check_images``):
build an overlay image of that commit with the overlay's ``build.sh`` and
pass it as ``--image-tag`` and ``--worker-image``. DIT never auto-builds an
image for this workflow, because a plain build has no overlay.
``--runner docker --build-from-source`` runs the working tree locally and
needs no image; that build has no overlay either, so Beam creates its own
staging dataset with the operator's credentials.

The default ``--runner=dataflow`` submits to Dataflow from inside the
container (the same pattern composer uses). ``--runner=docker`` runs
DirectRunner inside the container for fast local sanity checks. Both go
through ``dit.runners.docker`` -- the Dataflow submission is opaque to the
runner, which only owns the docker process; gfw-common's ``Pipeline`` waits
for the batch job.

Dataflow jobs always run with private worker IPs (``--no_use_public_ips``,
as production). The worker sizing mirrors production's daily AIS run by
default (``STEP_WORKER_SIZING``: e2-custom-4-10496 for step 1, e2-custom-4-10752
for step 2, 50 GB on both), in place of
gfw-common's default (e2-standard-2 and 25 GB). ``--worker-machine-type`` /
``--disk-size-gb`` override it; a run on the staging cohort logs a hint to do
so, since production machine types cost more per worker-hour than it needs.

This is the **abstraction-validation step** for Phase 2: first real exercise
of ``dit.compare.compare_tables(view_suffix="", keys=["visit_id"])``
(truncate shape, not SCD-2) and the docker runner's ``entrypoint`` extension
(pipe-anchorages' dev image needs ``--entrypoint pipe-anchorages``).
"""
from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import functools
import logging
import os
import re
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence

from dit import adjust
from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import orchestration as dit_orchestration
from dit import slices as dit_slices
from dit import workflow as dit_workflow
from dit.cache import CacheKey, resolve_worker_image_to_digest, sha1_of_workflow_file
from dit.dataflow_paths import dataflow_staging_location, dataflow_temp_location
from dit.job_names import make_job_name
from dit.runners import docker as dit_docker
from dit.workflow import (
    CAP_FROM_BUDGET,
    COMPARE_ALL_PAIRS,
    COMPARE_CHOICES,
    COMPARE_REFERENCE,
    NO_PUBLIC_IPS_OPTION,
    WorkerSizing,
    comparison_pairs,
    add_experiment_id_arg,
    add_infra_args,
    add_max_num_workers_arg,
    add_modes_arg,
    add_no_cache_arg,
    add_vcpu_budget_arg,
    add_worker_sizing_args,
    log_production_sizing_hint,
    log_vcpu_budget,
    log_worker_caps,
    long_job_memory_hint,
    log_worker_sizings,
    max_num_workers_options,
    parse_choice_list,
    resolve_run_context,
    resolve_worker_sizing,
    worker_cap,
    worker_cap_within_budget,
    worker_sizing_from_args,
    worker_sizing_options,
)
from workflows.port_visits import orchestration as pv_orchestration

logger = logging.getLogger(__name__)

# Pipeline repo name; namespaces auto-snapshot refs
# (refs/dit-snapshots/<PIPELINE_NAME>/<sha>).
PIPELINE_NAME = "anchorages_pipeline"

# Compute once at import time; the dit-side cache buster (workflow-file edits
# invalidate the cache, pure dit.* refactors don't).
WORKFLOW_FILE_SHA1 = sha1_of_workflow_file(__file__)

#: The workflow name recorded on every CachedRun row.
WORKFLOW_NAME = "workflows/port_visits/ais.py"

# Mode labels. Single source of truth shared by execute_* and the cache key.
MODE_BF = "1_bf"
MODE_BFD = "2_bfd"
MODE_BFTRUNCATE = "3_bftruncate"
#: N slices submitted at once into one table, compared with MODE_BF. Step 1
#: only. Numbered 6 so it clashes with no mode of another workflow
#: (pipe-gaps' 4_mutate_recover and 5_outage_*, pipe-segment's 4_daily).
MODE_PARALLEL = "6_parallel"
#: ``2_bfd``, then the tail days rerun one by one, in order, through the end.
#: Opt-in. With the incremental visits axis it is the rerun test that
#: ``3_bftruncate`` cannot be: an incremental job needs the state of the day
#: before its range, and pipe-anchorages PR #184 writes the state of a job's
#: last day only, so after one job over the whole window there is no state of
#: the day before a tail day (``check_state_chain``). Numbered 7: 4 to 6 are
#: taken by modes of other workflows or this one.
MODE_BFDRERUN = "7_bfdrerun"

#: Modes whose output depends on ``tail_days`` (the daily-slice modes).
#: ``MODE_BF`` runs a single big range and ignores it, so ``tail_days`` must
#: NOT contribute to BF's cache key (else a ``--tail-days`` change would
#: needlessly invalidate BF, matching the pipe-gaps mode-aware rule).
_MODES_USING_TAIL = frozenset({MODE_BFD, MODE_BFTRUNCATE, MODE_BFDRERUN})

#: Modes selectable via --modes, in canonical order.
SELECTABLE_MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_PARALLEL, MODE_BFDRERUN)

#: What a run without --modes executes: the parallel mode is opt-in (it needs
#: --steps thin_port_messages), and so is 7_bfdrerun.
DEFAULT_MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE)

#: The modes whose jobs run one after the other; their variants are compared
#: with each other (``--compare``). MODE_PARALLEL is compared with MODE_BF
#: only, and judged against the step's declaration.
SEQUENTIAL_MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_BFDRERUN)

#: --compare when the flag is not given: each variant with the reference, the
#: first selected. Owner decision, 2026-12-03, as in the segmenter (2026-11-24):
#: a difference between two non-reference variants shows as a difference of at
#: least one of them from the reference, so every pair adds comparisons to read,
#: not findings. A default run compares 1_bf with 2_bfd and with 3_bftruncate,
#: two pairs where it compared three until then; ``--compare all-pairs`` brings
#: back the third, to tell which of two non-reference variants moved.
DEFAULT_COMPARE = COMPARE_REFERENCE

#: --slices when 6_parallel is selected and the flag is not given: the 12
#: calendar months of the default window.
DEFAULT_SLICES = dit_slices.KIND_MONTH

# Step names (DIT's standard, kept from the pipe-anchorages v4 CLI; the
# pipeline's own commands are port-state-transitions and port-visits). Also
# used in Dataflow job names and the dit_step label. Selectable via --steps,
# in pipeline order.
STEP_THIN = "thin_port_messages"
STEP_VISITS = "port_visits"
SELECTABLE_STEPS = (STEP_THIN, STEP_VISITS)

# How step 2 runs (``--visits``, or ``mode:visits`` in ``--modes``). Read at
# pipe-anchorages PR #184 head 2bc6bde (``pipelines/port_visits/main.py``), unchanged
# at head cd3f9b0, not run:
#
# * ``full``: no state flag. pipe-anchorages' DAG without a state table
#   (``_linear_dag``), a full rebuild from ``--start`` with WRITE_TRUNCATE:
#   today's behaviour, and the argv of every run before the axis existed.
# * ``full-state``: a full rebuild from ``--start`` that also writes the state of
#   its last day (``--bq-out-port-visits-state``), through the resumable DAG
#   with no state to read. The PR's bootstrap: "If --bq-out-port-visits-state is
#   given, a full run also writes the state, which bootstraps the table."
# * ``incremental``: ``--incremental`` with the state table as output and
#   input. A job reads the port state transitions of its own range and the
#   state of the day before it, appends its visits after deleting the ones it
#   writes again (``delete_port_visits_hook``), and writes the state of its last
#   day.
VISITS_FULL = "full"
VISITS_FULL_STATE = "full-state"
VISITS_INCREMENTAL = "incremental"
#: In canonical order: full first, so that a full variant sorts first in its
#: mode and side, and can be the reference.
VISITS = (VISITS_FULL, VISITS_FULL_STATE, VISITS_INCREMENTAL)
DEFAULT_VISITS = VISITS_FULL

#: Each visits value's short form in table names, job names and labels. Empty
#: for ``full``, so a plain variant's tables and jobs keep the names they had
#: before the axis existed.
_VISITS_TAGS = {VISITS_FULL: "", VISITS_FULL_STATE: "fs", VISITS_INCREMENTAL: "inc"}

#: Which code a variant runs on. ``head`` is the run's own images (``--image-tag``,
#: ``--worker-image``); ``base`` is ``--base-image``, an earlier pipe-anchorages
#: version to compare against. A ``--modes`` entry ends in ``@base`` to run on it.
SIDE_HEAD = "head"
SIDE_BASE = "base"
#: Base first, so that a base variant sorts first within its mode and can be the
#: reference.
SIDES = (SIDE_BASE, SIDE_HEAD)
SIDE_SEPARATOR = "@"

#: This workflow's flags for variants. ``cross_version_ais.py`` refuses them,
#: and refuses ``mode:visits`` and ``@base`` entries in its ``--modes``: its
#: bindings run plain variants only, and it would otherwise hand the flags to
#: every binding, which would fail only after the sources are pinned.
VARIANT_FLAGS = (
    "--visits", "--base-image", "--compare", "--assume-incremental-support", "--thin-once",
)


# --------------------------------------------------------------------------
# Constants / defaults
# --------------------------------------------------------------------------

PROJECT = "world-fishing-827"
REPO_NAME = "anchorages-pipeline"

# Short step labels for Dataflow job names (the cap at 63 chars constrains
# composition). The full step name is used in the dit_step label, which has
# more room.
_JOB_STEP_NAMES = {
    STEP_THIN: "thin",
    STEP_VISITS: "visits",
}

# Per-user infra knobs identical to both workflows (--dest-dataset,
# --service-account, --dataflow-*) live in dit.workflow; add_infra_args wires
# them onto the parser. --bq-temp-dataset is workflow-specific and stays here.
#
# Pre-existing BQ dataset Beam uses as its temp dataset for ReadFromBigQuery
# EXPORT staging; lets the SA skip bigquery.datasets.create. Inherits
# ${PROJECT}.${DIT_DEST_DATASET} unless overridden.
DEFAULT_BQ_TEMP_DATASET = os.environ.get(
    "DIT_BQ_TEMP_DATASET", f"{PROJECT}.{dit_workflow.DEFAULT_DEST_DATASET}"
)

# Workflow-specific defaults (no env var; one-off overrides via CLI flag).
# The 2020 staging cohort (--cohort staging-2020): 2020-01-01 -> 2020-12-31,
# reduced AIS data. The default until 2026-12-10; see DEFAULT_COHORT below.
DEFAULT_SOURCE_DATASET_STEM = "pipe_ais_test_202408290000"

# Per-table FQN defaults, derived from the stem default for byte-identical
# back-compat. Callers can override each table individually via the
# `--source-*-fqn` flags below -- useful for cross_version_ais.py (M5),
# which snapshots into the canonical `tech_great_expectations` dataset
# (NOT the stem-with-halves convention) and needs to pass per-table FQNs
# that don't follow the `<stem>_internal.X` / `<stem>_published.Y` shape.
# When none of the override flags are set, the workflow resolves the same
# FQNs the stem-derivation produced before M4.
DEFAULT_SOURCE_MESSAGES_FQN = (
    f"{PROJECT}.{DEFAULT_SOURCE_DATASET_STEM}_internal.messages_positions"
)
DEFAULT_SOURCE_SEGMENT_INFO_FQN = (
    f"{PROJECT}.{DEFAULT_SOURCE_DATASET_STEM}_published.segment_info"
)
DEFAULT_SOURCE_SEGS_ACTIVITY_FQN = (
    f"{PROJECT}.{DEFAULT_SOURCE_DATASET_STEM}_published.segs_activity"
)

# --cohort (dit.cohorts). The 2020 cohort keeps the stem path above, so a run
# with --cohort staging-2020 resolves the same tables as a run without flags
# did before 2026-12-10. Another cohort fills the three per-table flags left
# unset; its datasets follow no stem, so --source-dataset-stem with it is
# refused. The staging datalake holds the three tables the staging DAG gives
# pipe-anchorages v5.0.1 (the port-visits tables' descriptions, read
# 2026-12-09); both steps' queries dry-run on them. It is the default since
# 2026-12-10, after a run on it passed (Cloud Build d3904432, 2026-12-09: two
# comparisons IDENTICAL).
DEFAULT_COHORT = dit_cohorts.STAGING_DATALAKE.name
#: The cohort whose tables follow DEFAULT_SOURCE_DATASET_STEM, and whose dates
#: are DEFAULT_START / DEFAULT_END.
STEM_COHORT = dit_cohorts.STAGING_2020.name
COHORT_SOURCES: dict[str, dit_cohorts.RoleSpec] = {
    "source_messages_fqn": dit_cohorts.ROLE_MESSAGES_POSITIONS,
    "source_segment_info_fqn": dit_cohorts.ROLE_SEGMENT_INFO,
    "source_segs_activity_fqn": dit_cohorts.ROLE_SEGS_ACTIVITY,
}


def resolve_cohort(args: argparse.Namespace) -> dit_cohorts.Cohort:
    """Fill the source and date attributes left unset from ``--cohort``.

    Shared with cross_version_ais.py, whose source and date flags mean the
    same. On staging-2020 the stem stays the source (the per-table flags keep
    ``None`` unless given) and the dates are the 2020 ones; on another cohort,
    the default one included, a typed ``--source-dataset-stem`` is an error.
    """
    cohort = dit_cohorts.get(args.cohort)
    if cohort.name == STEM_COHORT:
        if args.source_dataset_stem is None:
            args.source_dataset_stem = DEFAULT_SOURCE_DATASET_STEM
    else:
        if args.source_dataset_stem is not None:
            raise SystemExit(
                f"--source-dataset-stem names {STEM_COHORT}-shaped datasets; "
                f"cohort {cohort.name} has none. Pass --cohort {STEM_COHORT} with it, "
                f"or use the --source-*-fqn flags."
            )
        dit_cohorts.fill_sources(
            args, cohort, COHORT_SOURCES,
            flags={dest: "--" + dest.replace("_", "-") for dest in COHORT_SOURCES},
        )
    dit_cohorts.fill_dates(
        args, cohort, defaults_cohort=STEM_COHORT, defaults=(DEFAULT_START, DEFAULT_END),
    )
    return cohort


# Global anchorages reference (not staging-specific), read by step 1. The
# version production v5 reads: composer-dags-production origin/main 9f214877b
# (2026-11-19), dags/core/ais/v5.py (NAMED_ANCHORAGES) and, in that same repo,
# the rendered snapshot tests/render_dags/snapshots/core_ais_v5.py, task
# port_visits.detect_port_events (--bq-in-named-anchorages). Until 2026-10-23
# dit defaulted to
# world-fishing-827.anchorages.named_anchorages_v20240117, the latest version
# when the workflow was written; keeping it in sync by hand is the source drift
# PIPELINE-4700 wants automated.
DEFAULT_NAMED_ANCHORAGES = "global-fishing-watch.anchorages.named_anchorages_v20260302"

# The dates on staging-2020 (STEM_COHORT); any other cohort defaults to its
# window (dit.cohorts.fill_dates).
DEFAULT_START = "2020-01-01"   # inclusive
DEFAULT_END = "2020-12-31"     # inclusive
DEFAULT_TAIL_DAYS = 3

# Dataflow autoscaling ceiling. Without one, Dataflow scales up to the project's
# quota, and world-fishing-827 is also the execution project of prod's
# core.ais.v5.backfill, so an uncapped dit run competes with prod for regional
# CPU and IP quota. The default fits the 2020 staging cohort (142 ssvid); pass a
# larger value for production slices (e.g. 16 for one month of AIS). Prod runs
# the full-history port-visits step with 100 (core.ais.v3) or 250 (v5 backfill).
# The flag, the DIT_MAX_NUM_WORKERS_CEILING env var and the emission are shared
# (dit.workflow, PIPELINE-4701); choosing the right scale per job is a
# follow-up under the DIT epic PIPELINE-4698.
DEFAULT_MAX_NUM_WORKERS = 4

# Worker sizing per step, mirroring production's daily AIS run (owner rule
# 2026-10-23; the cap above does not follow it). composer-dags-production
# origin/main 38c57d3cc (2026-12-02, PR #3172), read as data:
#
# * Production sizes a task's workers by the data volume its DAG gives the
#   stage (gfw/common/config/sizing.py, ``DataVolume``): ``TaskConfig.machine_types``
#   maps each volume to a machine type. For port visits
#   (gfw/pipes/core/anchorages/v5.py): PortStateTransitionsTaskConfig LOW
#   e2-custom-4-9216, MEDIUM e2-custom-4-10496, HIGH e2-highmem-4;
#   PortVisitsTaskConfig LOW e2-custom-4-5120, MEDIUM e2-custom-4-10752, HIGH
#   e2-highmem-4. Disk stays DataflowConfig's 50 GB.
# * core.ais.v5 (daily) gives port visits MEDIUM, core.ais.v5.backfill HIGH,
#   core.vms.v5.daily LOW. Rendered snapshots: core_ais_v5.py tasks
#   port_visits.detect_port_events (one day) and port_visits.detect_port_visits
#   (2012-01-01 to the run's day, a full rebuild) pass the MEDIUM types.
#
# DIT mirrors the daily AIS choice, MEDIUM, for every job: its staging cohort is
# AIS, and the production baseline's target is the daily run. Production's choice
# is the DAG's, not the job's: the backfill's step 2 spans the same history as
# the daily's and still gets HIGH, so the length of a DIT job cannot tell which
# to mirror. HIGH is also, by composer's own docstring, the machine types from
# before the sizing, not measured. A long step-1 job on production data can pass
# --worker-machine-type e2-highmem-4, the backfill's. Hand-written until
# PIPELINE-4700 reads it from composer.
STEP_WORKER_SIZING = {
    STEP_THIN: WorkerSizing(machine_type="e2-custom-4-10496", disk_size_gb=50),
    STEP_VISITS: WorkerSizing(machine_type="e2-custom-4-10752", disk_size_gb=50),
}

#: Step 1's mirrored machine type is production's daily one: sized for a job of
#: one day (composer's comment: a peak of 7.7 GB of its 10.25 GB, AIS). A longer
#: step-1 job on data outside the staging cohort logs a warning suggesting the
#: backfill's machine type (``step1_memory_hint``).
STEP1_SIZED_FOR_DAYS = 1
BACKFILL_MACHINE_TYPE = "e2-highmem-4"

#: The pipe-anchorages version production runs (core.ais.v5: Versions.ANCHORAGES
#: in composer-dags-production's dags/core/ais/v5.py, v5.0.1 since 2026-11-04)
#: and the default image holds. composer_drift.py compares it with the image
#: tag of production's tasks.
DEFAULT_PIPELINE_VERSION = "v5.0.1"

#: The default image: pipe-anchorages DEFAULT_PIPELINE_VERSION (commit 767770f)
#: with DIT's temp-dataset overlay (patch 905dc761), built by
#: docker/overlays/pipe-anchorages-temp-dataset/build.sh and listed in that
#: directory's README. Production's own image cannot be the default: upstream
#: has no way to name Beam's BigQuery staging dataset, and DIT's service
#: account may not create one. When production bumps its version: build the
#: overlay image of the new tag, then bump both constants here (and
#: ANCHORAGES_PIPELINE_BEAM_VERSION in the Makefile, if the Beam pin moved).
DEFAULT_OVERLAY_IMAGE = (
    f"gcr.io/world-fishing-827/dit/pipe-anchorages:"
    f"{DEFAULT_PIPELINE_VERSION}-767770f-temp-dataset-905dc761"
)

#: Submitter image: ``docker run`` builds and submits the Beam graph in it. The
#: overlay sets the staging dataset at pipeline construction, so the submitter
#: must be an overlay image too.
DEFAULT_IMAGE_TAG = DEFAULT_OVERLAY_IMAGE

#: Dataflow worker container image (``--sdk_container_image``): workers
#: unpickle DoFns from pipe_anchorages.*, so it must hold the same code as the
#: submitter.
DEFAULT_WORKER_IMAGE = DEFAULT_OVERLAY_IMAGE

#: Where the overlay images are built; named in the refusal of check_images.
OVERLAY_DIR = "docker/overlays/pipe-anchorages-temp-dataset"

#: Shown when a caller still passes the removed ``--pipeline-cli`` flag; shared
#: with cross_version_ais.py, which rejects it before anything is pinned.
PIPELINE_CLI_REMOVED = (
    "--pipeline-cli was removed (2026-11-19): the port-visits workflows drive only the "
    "current pipe-anchorages CLI (port-state-transitions / port-visits), on a DIT overlay "
    "image by default. Drop the flag."
)

# Comparison contract for port-visits (truncate shape, no SCD-2).
COMPARE_KEYS = ("visit_id",)
COMPARE_VIEW_SUFFIX = ""

# Comparison key of the thinned port messages (step 1's output). Not proven
# unique -- a segment could hold two messages in one second -- but unique in
# every mode of the 2026-10-22 staging smoke and good enough for QA.
THIN_COMPARE_KEYS = ("identifier", "timestamp")

#: Comparison key per step output; a run compares its last step's output.
COMPARE_KEYS_BY_STEP = {STEP_THIN: THIN_COMPARE_KEYS, STEP_VISITS: COMPARE_KEYS}

#: Container env var the DIT overlay patch reads to pass ``temp_dataset`` to
#: Beam's ReadFromBigQuery (see docker/overlays/pipe-anchorages-temp-dataset/).
TEMP_DATASET_ENV = "DIT_BQ_TEMP_DATASET"

#: Laptop-mode GCP credentials: the ``gcp`` docker named volume holding the
#: gcloud config / ADC, mounted at the image's ``$HOME/.config`` (root). Same
#: spec as encounters, pipe-events and pipe-segment. Without it a published-
#: image ``docker run`` has no credentials; only the compose path
#: (``--build-from-source``) mounted it, via pipe-anchorages' compose file.
#: Cloud mode (``DIT_CLOUD_MODE``) drops it in ``dit.runners.docker``.
GCP_VOLUME = "gcp:/root/.config"

# Labels on every pipe-anchorages job, on every runner: --labels is a required
# option of the pipe-anchorages CLI. Production passes one --labels flag with
# space-separated pairs; the repeated --labels=k=v form used here parses to the
# same mapping (gfw-common's labels option accumulates).
_STATIC_LABELS = (
    "--labels=environment=integration_test",
    "--labels=resource_creator=dit",
    "--labels=project=core_pipeline",
    "--labels=workflow=port_visits_ais",
    "--labels=stage=testing",
)


def _max_num_workers(args: argparse.Namespace) -> int:
    """The Dataflow worker cap; defaults for Namespaces built without it."""
    return getattr(args, "max_num_workers", DEFAULT_MAX_NUM_WORKERS)


def _worker_sizing(args: argparse.Namespace, step: str) -> WorkerSizing:
    """The worker sizing of ``step``: as resolved in :func:`parse_args`, or
    production's default for Namespaces built without it."""
    return getattr(args, "worker_sizings", STEP_WORKER_SIZING)[step]


def _exclusive_end(inclusive_end: date) -> str:
    """pipe-anchorages' exclusive ``--end-date`` for an inclusive last day."""
    return (inclusive_end + timedelta(days=1)).isoformat()


# --------------------------------------------------------------------------
# Suffix
# --------------------------------------------------------------------------

def _resolve_suffix(args: argparse.Namespace) -> str:
    """Build the output-table suffix from the already-resolved commit.

    ``main()`` resolves ``args.commit_sha`` once (auto-snapshotting a dirty
    dataflow run via dit.snapshot) before calling this. Every run executes a
    committed ref (real or snapshot), so the suffix is always
    ``<experiment_id>_<commit>_<uuid>`` -- the legacy ``_dirty`` marker was
    dropped in M-pivot-4. ``--suffix`` bypasses everything.
    """
    if args.suffix:
        return args.suffix
    return f"{args.experiment_id}_{args.commit_sha}_{uuid.uuid4().hex[:6]}"


# --------------------------------------------------------------------------
# Beam pipeline-options assembly
# --------------------------------------------------------------------------

_DIGEST_RE = re.compile(r"@sha\d{3}:[0-9a-f]+$", re.IGNORECASE)
_UNSAFE_LABEL_CHAR_RE = re.compile(r"[^a-z0-9_-]")


def _worker_image_tag(image: str) -> str:
    """Extract the tag portion of a docker image ref.

    Handles both shapes:
      foo/bar:tag                      -> "tag"
      foo/bar:tag@sha256:abc...        -> "tag"  (digest stripped first)
      foo/bar@sha256:abc...            -> "latest"  (digest-only, no tag)
      foo/bar                          -> "latest"  (no tag, no digest)
    """
    # Strip any trailing @<digest> before extracting the tag, otherwise the
    # final ':' in the digest gets mistaken for a tag separator.
    image = _DIGEST_RE.sub("", image)
    return image.rsplit(":", 1)[-1] if ":" in image else "latest"


def _safe_label_value(value: str) -> str:
    """Coerce arbitrary strings into BQ-label-safe form.

    BQ label values are restricted to ASCII ``[a-z0-9_-]`` (max 63 chars).
    Non-ASCII letters that ``str.isalnum()`` accepts are NOT allowed by BQ,
    so we use an explicit ASCII-only character-class via regex.
    """
    return _UNSAFE_LABEL_CHAR_RE.sub("-", value.lower())[:63]


def _make_job_name(
    args: argparse.Namespace,
    *,
    step: str,
    mode: str,
    iteration: int,
    total_iterations: int,
) -> str:
    """Thin adapter over ``dit.job_names.make_job_name`` that pulls the
    workflow-specific repo + step abbreviation from local constants and
    threads the ``args`` namespace's experiment_id/binding_name through."""
    return make_job_name(
        repo=REPO_NAME,
        step=_JOB_STEP_NAMES.get(step, step),
        experiment_id=args.experiment_id,
        mode=mode,
        binding=args.binding_name or None,
        iteration=iteration,
        total_iterations=total_iterations,
    )


def _dynamic_labels(
    args: argparse.Namespace,
    *,
    step: str,
    mode: str,
    iteration: int,
    total_iterations: int,
    slice_start: date,
    slice_end: date,
    variant: Optional[Variant] = None,
) -> list[str]:
    """Per-invocation labels. Propagated by Beam to the Dataflow job and (via
    pipe-anchorages' BigQueryHelper) to every BQ table written in this run.

    A variant that is not plain adds ``dit_visits`` and ``dit_side``; a plain
    one's labels are those every job had before the visits axis existed.

    Mix of per-run statics (set once in main(): run_id, commit_sha, worker
    image tag, launched_by) and per-iteration values (slice dates, iteration
    counter).

    Free-form-text values (experiment_id, commit_sha, worker_image_tag,
    launched_by, binding_name) pass through ``_safe_label_value()`` to enforce
    BQ's ``[a-z0-9_-]{1,63}`` constraint. Values that are statically guaranteed
    label-safe (``REPO_NAME``, ``step``, ``mode``, integer counters,
    ISO-date strings, hex ``run_id``) skip the sanitiser for clarity."""
    labels = [
        f"--labels=dit_repo={REPO_NAME}",
        f"--labels=dit_step={step}",
        f"--labels=dit_experiment_id={_safe_label_value(args.experiment_id)}",
        f"--labels=dit_mode={mode}",
        f"--labels=dit_iteration={iteration}",
        f"--labels=dit_total_iterations={total_iterations}",
        f"--labels=dit_slice_start={slice_start.isoformat()}",
        f"--labels=dit_slice_end={slice_end.isoformat()}",
        f"--labels=dit_run_id={args.run_id}",
        f"--labels=dit_commit_sha={_safe_label_value(args.commit_sha)}",
        f"--labels=dit_worker_image_tag={_safe_label_value(args.worker_image_tag)}",
        f"--labels=dit_launched_by={_safe_label_value(args.launched_by)}",
    ]
    if args.binding_name:
        labels.append(f"--labels=dit_binding={_safe_label_value(args.binding_name)}")
    if variant is not None and not variant.plain:
        labels += [f"--labels=dit_visits={variant.visits}", f"--labels=dit_side={variant.side}"]
    return labels


def _dataflow_pipeline_options(
    args: argparse.Namespace,
    *,
    step: str,
    mode: str,
    iteration: int,
    total_iterations: int,
    slice_start: date,
    slice_end: date,
    variant: Optional[Variant] = None,
) -> list[str]:
    """Dataflow options of one job. ``variant`` (default: the plain variant of
    ``mode``) names the job and its worker image."""
    variant = variant or Variant(mode)
    _, worker_image = variant_images(args, variant)
    return [
        "--runner=DataflowRunner",
        f"--project={PROJECT}",
        f"--region={args.dataflow_region}",
        f"--service_account_email={args.service_account}",
        f"--temp_location={dataflow_temp_location(args.dataflow_temp_bucket)}",
        f"--staging_location={dataflow_staging_location(args.dataflow_temp_bucket)}",
        f"--subnetwork={args.dataflow_subnetwork}",
        # Private worker IPs, as production; see dit.workflow (a3).
        NO_PUBLIC_IPS_OPTION,
        # Bound autoscaling; see DEFAULT_MAX_NUM_WORKERS.
        *max_num_workers_options(_max_num_workers(args)),
        # Machine type and disk: production's unless overridden; see STEP_WORKER_SIZING.
        *worker_sizing_options(_worker_sizing(args, step)),
        f"--sdk_container_image={worker_image}",
        "--job_name=" + _make_job_name(
            args, step=step, mode=variant.tag,
            iteration=iteration, total_iterations=total_iterations,
        ),
        *_STATIC_LABELS,
        *_dynamic_labels(
            args, step=step, mode=mode,
            iteration=iteration, total_iterations=total_iterations,
            slice_start=slice_start, slice_end=slice_end, variant=variant,
        ),
    ]


def _directrunner_pipeline_options(args: argparse.Namespace, **label_kwargs) -> list[str]:
    """DirectRunner options: labels (a required option) plus a project and
    temp_location, which Beam's BigQuery read needs on any runner."""
    return [
        "--runner=DirectRunner",
        f"--project={PROJECT}",
        f"--temp_location={dataflow_temp_location(args.dataflow_temp_bucket)}",
        *_STATIC_LABELS,
        *_dynamic_labels(args, **label_kwargs),
    ]


def _pipeline_options(
    args: argparse.Namespace,
    *,
    step: str,
    mode: str,
    iteration: int,
    total_iterations: int,
    slice_start: date,
    slice_end: date,
    variant: Optional[Variant] = None,
) -> list[str]:
    label_kwargs = dict(
        step=step, mode=mode,
        iteration=iteration, total_iterations=total_iterations,
        slice_start=slice_start, slice_end=slice_end, variant=variant,
    )
    return (
        _dataflow_pipeline_options(args, **label_kwargs) if args.runner == "dataflow"
        else _directrunner_pipeline_options(args, **label_kwargs)
    )


# --------------------------------------------------------------------------
# Table names
# --------------------------------------------------------------------------

def _internal_dataset(stem: str) -> str:
    return f"{stem}_internal"


def _published_dataset(stem: str) -> str:
    return f"{stem}_published"


def _messages_table(args: argparse.Namespace) -> str:
    """Resolved FQN of the source messages_positions table.

    Per-table override (``--source-messages-fqn``) wins; otherwise derives
    from ``--source-dataset-stem`` for byte-identical back-compat. M4 of
    the canonical-dataset migration.

    Truthiness check on the override -- treating ``""`` as unset matches
    other optional string args in this module (``thinned_message_table``)
    and avoids generating invalid SQL (``FROM `` ``) if a caller
    accidentally passes ``--source-messages-fqn ''``. (Copilot review on
    PR #62.)
    """
    if args.source_messages_fqn:
        return args.source_messages_fqn
    return f"{PROJECT}.{_internal_dataset(args.source_dataset_stem)}.messages_positions"


def _segment_info_table(args: argparse.Namespace) -> str:
    """Resolved FQN of the source segment_info table. See ``_messages_table``."""
    if args.source_segment_info_fqn:
        return args.source_segment_info_fqn
    return f"{PROJECT}.{_published_dataset(args.source_dataset_stem)}.segment_info"


def _segs_activity_table(args: argparse.Namespace) -> str:
    """Resolved FQN of the source segs_activity table. See ``_messages_table``."""
    if args.source_segs_activity_fqn:
        return args.source_segs_activity_fqn
    return f"{PROJECT}.{_published_dataset(args.source_dataset_stem)}.segs_activity"


def _live_sources(args: argparse.Namespace) -> list[str]:
    """The cohort-role sources the selected steps read live (not the named
    anchorages, a versioned reference table, nor a --thinned-message-table)."""
    sources = []
    if STEP_THIN in args.steps:
        sources.append(_messages_table(args))
    if STEP_VISITS in args.steps:
        sources += [_segment_info_table(args), _segs_activity_table(args)]
    return sources


def _bad_segs_sql(args: argparse.Namespace) -> str:
    return (
        f"(SELECT DISTINCT seg_id "
        f"FROM `{_segs_activity_table(args)}` "
        f"WHERE overlapping_and_short)"
    )


def _thinned_table(args: argparse.Namespace, suffix: str, mode: str) -> str:
    return f"{PROJECT}.{args.dest_dataset}.port_events_{suffix}_{mode}"


def _visits_table(args: argparse.Namespace, suffix: str, mode: str) -> str:
    return f"{PROJECT}.{args.dest_dataset}.port_visits_{suffix}_{mode}"


def _state_table(args: argparse.Namespace, suffix: str, tag: str) -> str:
    """The state table of the variant tagged ``tag`` (pipe-anchorages PR #184's
    ``--bq-out-port-visits-state``)."""
    return f"{PROJECT}.{args.dest_dataset}.port_visits_state_{suffix}_{tag}"


#: The tag of the table ``--thin-once`` writes: ``port_events_<suffix>_input``.
INPUT_TAG = "input"


def _thinned_input(args: argparse.Namespace) -> Optional[str]:
    """What step 2 reads when step 1 is not among a variant's steps: the
    ``--thin-once`` table or the pinned copy of ``--thinned-message-table``
    (both set on ``args`` in :func:`main`), else ``--thinned-message-table``
    as given."""
    return getattr(args, "thinned_input", None) or args.thinned_message_table


def validate_steps(
    steps: Sequence[str], thinned_message_table: Optional[str], *, thin_once: bool = False,
) -> None:
    """Reject step selections whose step-2 input is missing or ambiguous.

    Skipping step 1 needs ``--thinned-message-table`` as step 2's input, or
    ``--thin-once``, which runs step 1 once for every variant to read; running
    step 1 in every variant makes either meaningless (step 2 reads step 1's
    output), so it is an error rather than silently ignored. Shared with
    ``cross_version_ais.py``, which validates its own ``--steps`` the same way
    (it has no ``--thin-once``).
    """
    if thin_once and thinned_message_table:
        raise SystemExit(
            "--thin-once writes step 2's input, and --thinned-message-table names one: "
            "pass one of them"
        )
    if STEP_THIN not in steps and not (thinned_message_table or thin_once):
        raise SystemExit(
            f"--steps {','.join(steps)} skips {STEP_THIN}: pass "
            f"--thinned-message-table as {STEP_VISITS}' input, or --thin-once"
        )
    if STEP_THIN in steps and thinned_message_table:
        raise SystemExit(
            f"--thinned-message-table replaces {STEP_THIN}'s output; it needs "
            f"--steps {STEP_VISITS}"
        )
    if STEP_THIN in steps and thin_once:
        raise SystemExit(
            f"--thin-once runs {STEP_THIN} once for every variant to read; it needs "
            f"--steps {STEP_VISITS}"
        )


# --------------------------------------------------------------------------
# Variants: (mode, visits, side)
# --------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Variant:
    """One way to run the window: how it is cut into jobs (mode), how step 2
    runs (visits) and on which code (side). The unit that is run and compared.

    The head's ``full`` variant of a mode is *plain*: its label, tables, job
    names, labels and cache key are those the mode had before the visits axis
    existed (2026-12-02), so every earlier invocation runs unchanged.
    """

    mode: str
    visits: str = VISITS_FULL
    side: str = SIDE_HEAD

    @property
    def plain(self) -> bool:
        return self.visits == VISITS_FULL and self.side == SIDE_HEAD

    @property
    def writes_state(self) -> bool:
        """Passes ``--bq-out-port-visits-state``: ``full-state`` and ``incremental``."""
        return self.visits in (VISITS_FULL_STATE, VISITS_INCREMENTAL)

    @property
    def incremental(self) -> bool:
        """Passes ``--incremental``: each job reads the state of the day before it."""
        return self.visits == VISITS_INCREMENTAL

    @property
    def label(self) -> str:
        """As typed in ``--modes`` and shown in logs: ``1_bf`` for a plain variant,
        ``2_bfd:incremental``, ``1_bf:full@base``."""
        if self.plain:
            return self.mode
        own = f"{self.mode}:{self.visits}"
        return own if self.side == SIDE_HEAD else f"{own}{SIDE_SEPARATOR}{self.side}"

    @property
    def tag(self) -> str:
        """Safe for table names, job names and labels: ``1_bf`` for a plain variant,
        ``2_bfd_inc``, ``1_bf_base``."""
        own = (
            self.mode if self.visits == VISITS_FULL
            else f"{self.mode}_{_VISITS_TAGS[self.visits]}"
        )
        return own if self.side == SIDE_HEAD else f"{own}_{self.side}"


#: Every variant, in canonical order: by mode, then by side (base first), then by
#: visits (full first). The first selected one is the reference of the visits
#: comparison: ``1_bf:full@base`` when selected, else ``1_bf``.
ALL_VARIANTS = tuple(
    Variant(mode, visits, side)
    for mode in SELECTABLE_MODES for side in SIDES for visits in VISITS
)


def _split_entry(entry: str) -> tuple[str, Optional[str], str]:
    """One ``--modes`` entry, ``mode[:visits][@side]``, as ``(mode, visits or None,
    side)``. Nothing is validated here."""
    own, at, side = entry.partition(SIDE_SEPARATOR)
    mode, colon, visits = own.partition(":")
    return (
        mode.strip(),
        visits.strip() if colon else None,
        side.strip() if at else SIDE_HEAD,
    )


def parse_variants(raw_modes: str, raw_visits: str) -> list[Variant]:
    """The variants ``--modes`` and ``--visits`` select, in canonical order.

    A bare mode takes every value of ``raw_visits``; ``mode:visits`` names its
    own. Either form may end in ``@base`` to run on ``--base-image``. Duplicates
    collapse. An unknown or empty selection raises ``SystemExit`` naming the
    valid choices, before any cloud call: a typo that ran nothing would read as
    a passing run.

    Copied from ``workflows/pipe_segment/ais.py`` (``parse_variants``), not
    lifted: the grammar is the same, but the second axis, its names, tags,
    labels and messages are each workflow's own, and a parameterised lift would
    be longer than the copy.
    """
    visits_values = parse_choice_list(
        raw_visits, choices=VISITS, flag="--visits", noun="visits value",
    )
    entries = [entry.strip() for entry in raw_modes.split(",") if entry.strip()]
    parts = [_split_entry(entry) for entry in entries]
    valid = (
        f"valid modes: {','.join(SELECTABLE_MODES)}, each optionally followed by "
        f"':' and one of {','.join(VISITS)}, and then optionally by "
        f"'{SIDE_SEPARATOR}{SIDE_BASE}' to run on --base-image"
    )
    if not parts:
        raise SystemExit(f"error: --modes must name at least one mode; {valid}")
    unknown = [
        entry for entry, (mode, own, side) in zip(entries, parts, strict=True)
        if mode not in SELECTABLE_MODES
        or (own is not None and own not in VISITS)
        or side not in SIDES
    ]
    if unknown:
        raise SystemExit(f"error: unknown mode(s) {','.join(unknown)}; {valid}")
    selected = {
        Variant(mode, visits, side)
        for mode, own, side in parts
        for visits in (visits_values if own is None else [own])
    }
    return [variant for variant in ALL_VARIANTS if variant in selected]


def check_variants(variants: Sequence[Variant], steps: Sequence[str]) -> None:
    """Refuse variants that cannot run with ``steps``. No cloud call.

    * ``6_parallel`` tests step 1's parallel loading and is compared with the
      plain ``1_bf``: it takes neither a visits value nor ``@base``.
    * A visits value other than ``full`` changes step 2 only, so it needs
      ``port_visits`` in ``--steps``.
    """
    parallel = [v.label for v in variants if v.mode == MODE_PARALLEL and not v.plain]
    if parallel:
        raise SystemExit(
            f"error: {', '.join(parallel)}: {MODE_PARALLEL} tests {STEP_THIN} loading slices "
            f"in parallel and takes no visits value and no '{SIDE_SEPARATOR}{SIDE_BASE}'"
        )
    stateful = [v.label for v in variants if v.visits != VISITS_FULL]
    if stateful and STEP_VISITS not in steps:
        raise SystemExit(
            f"error: {', '.join(stateful)} change how {STEP_VISITS} runs, and --steps "
            f"{','.join(steps)} does not run it"
        )


def check_state_chain(slices: Sequence[dit_slices.Slice], *, start: date) -> None:
    """Raise ``ValueError`` unless every job of an incremental chain finds the
    state of the day before its range. Pure.

    pipe-anchorages PR #184 writes the state of a job's last day only
    (``delete_events_hook`` on ``[end - 1, end)`` in ``main.py``; ``as_of_date``
    is ``end_date - 1`` in ``dag.py``), and ``verify_prior_state_hook`` refuses an
    incremental job when the day before its range has no state but earlier
    visits exist. So the first job starts the window on empty tables (the hook
    then passes: no state and no visits), and every later job must start on the
    day after the last day of an earlier job. ``dit.slices.check_chain`` checks
    the rest (no gap, reruns continue to the end).
    """
    state_days: set[date] = set()
    for index, (first, last) in enumerate(slices, start=1):
        day_before = first - timedelta(days=1)
        if index == 1 and first != start:
            raise ValueError(
                f"the first job starts on {first}, not on the window's first day {start}"
            )
        if index > 1 and day_before not in state_days:
            raise ValueError(
                f"job {index} [{first}, {last}] needs the state of {day_before}, and no earlier "
                f"job ends on that day: a job writes the state of its last day only "
                f"(pipe-anchorages PR #184), so this incremental job would be refused by "
                f"verify_prior_state_hook"
            )
        state_days.add(last)


#: Why 6_parallel is refused for step 2; read, not run, at pipe-anchorages v5.0.1.
PARALLEL_STEP2_REFUSED = (
    f"{MODE_PARALLEL} is defined for {STEP_THIN} only: pass --steps {STEP_THIN}. "
    f"{STEP_VISITS} reads its input from the start date on and writes its whole output "
    f"table with WRITE_TRUNCATE (pipe-anchorages v5.0.1, pipelines/port_visits/main.py), "
    f"so slices loaded in parallel would each replace the others' output."
)


def _positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a whole number, got {value!r}") from None
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {number}")
    return number


def validate_parallel(
    *,
    modes: Sequence[str],
    steps: Sequence[str],
    slices: Optional[str],
    max_concurrent_slices: Optional[int],
    window: Optional[tuple[date, date]],
) -> tuple[dit_slices.Slice, ...]:
    """The slices of ``6_parallel``, or ``()`` when it is not selected. Pure.

    ``window`` is the inclusive ``(start, end)`` of the run; ``None`` when the
    mode is not selected, since the dates are then not needed (``ValueError``
    if the mode is selected without them: a caller's error).

    ``SystemExit`` when the selection cannot test anything: step 2 selected,
    no ``1_bf`` to compare with, a spec that does not cover the window exactly
    once, a single slice (the same job as ``1_bf``), or the parallel flags
    without the mode (they would read as if slices had been tested).
    """
    if MODE_PARALLEL not in modes:
        given = [flag for flag, value in (("--slices", slices),
                                          ("--max-concurrent-slices", max_concurrent_slices))
                 if value is not None]
        if given:
            raise SystemExit(f"{' and '.join(given)} need {MODE_PARALLEL} in --modes")
        return ()
    if list(steps) != [STEP_THIN]:
        raise SystemExit(PARALLEL_STEP2_REFUSED)
    if MODE_BF not in modes:
        raise SystemExit(
            f"{MODE_PARALLEL} is compared with {MODE_BF} (one job over the window): add "
            f"{MODE_BF} to --modes"
        )
    if window is None:
        raise ValueError(f"{MODE_PARALLEL} is selected but no window was given")
    start, end = window
    if end < start:
        raise SystemExit(f"--end {end} is before --start {start}")
    try:
        planned = dit_slices.plan(dit_slices.parse_spec(slices or DEFAULT_SLICES), start, end)
        dit_slices.check_partition(planned, start=start, end=end)
    except ValueError as exc:
        raise SystemExit(f"--slices: {exc}") from None
    if len(planned) < 2:
        raise SystemExit(
            f"--slices gives one slice over [{start}, {end}]: that is the same job as "
            f"{MODE_BF}, so nothing would be tested. Choose a spec with at least two slices."
        )
    return planned


#: Most Dataflow workers the parallel slices may ask for together without
#: ``--allow-many-workers`` (owner-proposed threshold, 2026-11-25; adjustable).
#: ``world-fishing-827`` shares its regional Dataflow quota with production.
PARALLEL_MAX_TOTAL_WORKERS = 100


def slices_in_flight(slices: Sequence[dit_slices.Slice], max_concurrent: Optional[int]) -> int:
    """How many slices of ``6_parallel`` run at a time. Pure."""
    return min(len(slices), max_concurrent or len(slices))


def describe_parallel_workers(
    in_flight: int,
    max_num_workers: int,
    *,
    lowered_from: int | None = None,
    vcpu_budget: int | None = None,
) -> str:
    """The parallel slices' worker bound, as one line for the plan. Pure.

    ``lowered_from`` is the cap before the vCPU budget lowered it (``None``:
    the budget did not); the line then says so, and that
    ``--allow-many-workers`` does not lift the budget."""
    total = in_flight * max_num_workers
    if lowered_from is not None and lowered_from != max_num_workers:
        per_slice = (
            f"{max_num_workers} worker(s) per slice (the vCPU budget of {vcpu_budget} lowered "
            f"the cap from {lowered_from}; --allow-many-workers does not lift the budget: "
            f"pass --vcpu-budget or --max-num-workers to change it)"
        )
    else:
        per_slice = f"--max-num-workers {max_num_workers}"
    return (
        f"workers: {in_flight} slice(s) in flight x {per_slice} = up to {total} at once "
        f"(refused above {PARALLEL_MAX_TOTAL_WORKERS} without --allow-many-workers)"
    )


def budget_lowered_cap(args: argparse.Namespace) -> dict:
    """``describe_parallel_workers``' keywords for ``args``: the cap before the
    vCPU budget and the budget, when the budget set the cap; else none."""
    cap = getattr(args, "worker_cap", None)
    if cap is None or cap.source != CAP_FROM_BUDGET:
        return {}
    return {"lowered_from": getattr(args, "pre_budget_max_num_workers", None),
            "vcpu_budget": args.vcpu_budget}


def check_total_workers(*, in_flight: int, max_num_workers: int, allow: bool) -> None:
    """Refuse a ``6_parallel`` run whose slices together may ask for more than
    ``PARALLEL_MAX_TOTAL_WORKERS`` Dataflow workers, unless ``allow``. Pure.

    Each slice is its own job with ``--max-num-workers``, so the bound is
    their product. Other modes run with ``--parallel`` add one job each on top.
    """
    total = in_flight * max_num_workers
    if total <= PARALLEL_MAX_TOTAL_WORKERS or allow:
        return
    raise SystemExit(
        f"{MODE_PARALLEL}: {in_flight} slice(s) in flight x --max-num-workers "
        f"{max_num_workers} = up to {total} Dataflow workers at once, above "
        f"{PARALLEL_MAX_TOTAL_WORKERS}. world-fishing-827 shares its regional Dataflow quota "
        f"with production, so a run this wide could slow production's jobs. Lower "
        f"--max-concurrent-slices or --max-num-workers, or pass --allow-many-workers if "
        f"you mean it."
    )


def _last_step(args: argparse.Namespace) -> str:
    """The step whose output a run produces and compares."""
    return args.steps[-1]


def _output_table(args: argparse.Namespace, suffix: str, mode: str) -> str:
    """This run's comparison target for ``mode``: the last step's output."""
    if _last_step(args) == STEP_VISITS:
        return _visits_table(args, suffix, mode)
    return _thinned_table(args, suffix, mode)


# --------------------------------------------------------------------------
# Slice runner: thin -> visits
# --------------------------------------------------------------------------

def _run_slice(
    args: argparse.Namespace,
    *,
    mode: str,
    slice_start: date,
    slice_end: date,
    suffix: str,
    iteration: int,
    total_iterations: int,
    variant: Optional[Variant] = None,
) -> None:
    """One slice = one thin_port_messages call + one port_visits call.

    For a ``full`` or ``full-state`` variant, port_visits' --start-date is the
    workflow's --start (pipeline-level data_available_from); it does a full
    recompute over [start, slice_end] on every call, matching production
    semantics. An ``incremental`` variant's port_visits runs over the slice
    only, from the state of the day before (pipe-anchorages PR #184).

    ``variant`` (default: the plain variant of ``mode``) chooses the images,
    the visits flags and the tables (``port_*_<suffix>_<variant tag>``).

    ``iteration`` is 1-indexed within the mode; ``total_iterations`` is the
    number of slices the mode will run. Both flow into the Dataflow job name
    (as ``-N-M`` suffix) and BQ labels for per-iteration provenance.

    Only the steps in ``args.steps`` run. Without step 1 (``--steps
    port_visits``), step 2 reads ``args.thinned_message_table`` instead of the
    per-mode ``port_events_<suffix>_<mode>`` table the workflow would normally
    produce. This is the supported way to run dit against a change that lives
    only in step 2 -- avoids re-thinning AIS data that step 1 has already
    produced upstream (e.g. in prod). Without step 2 (``--steps
    thin_port_messages``), the slice ends after step 1.
    """
    variant = variant or Variant(mode)
    name = variant.label
    image_tag, _ = variant_images(args, variant)
    if STEP_THIN not in args.steps:
        thinned_input = _thinned_input(args)
        logger.info(
            "thin_port_messages SKIPPED for mode=%s slice=[%s, %s] iter=%d/%d -- using external table %s",
            name, slice_start, slice_end, iteration, total_iterations, thinned_input,
        )
    else:
        thin_args = _thin_argv(
            args, suffix=suffix, mode=mode, slice_start=slice_start, slice_end=slice_end,
            iteration=iteration, total_iterations=total_iterations, variant=variant,
        )
        logger.info("thin_port_messages %s [%s, %s] iter=%d/%d",
                    name, slice_start, slice_end, iteration, total_iterations)
        rc = dit_docker.run(image_tag, thin_args, **_docker_run_kwargs(args))
        if rc != 0:
            raise SystemExit(
                f"thin_port_messages failed (rc={rc}, mode={name}, slice=[{slice_start}, {slice_end}])"
            )
        thinned_input = _thinned_table(args, suffix, variant.tag)

    if STEP_VISITS not in args.steps:
        return

    visits_args = _visits_argv(
        args, suffix=suffix, mode=mode, thinned_input=thinned_input, slice_end=slice_end,
        iteration=iteration, total_iterations=total_iterations,
        variant=variant, slice_start=slice_start,
    )
    logger.info("port_visits %s [%s, %s] iter=%d/%d",
                name, slice_start if variant.incremental else args.start, slice_end,
                iteration, total_iterations)
    rc = dit_docker.run(image_tag, visits_args, **_docker_run_kwargs(args))
    if rc != 0:
        raise SystemExit(
            f"port_visits failed (rc={rc}, mode={name}, slice_end={slice_end})"
        )


def _docker_run_kwargs(args: argparse.Namespace) -> dict:
    """Keyword arguments for ``dit_docker.run``. Every call mounts the GCP
    credentials volume and hands the BigQuery staging dataset to the DIT
    overlay patch inside the container (upstream has no option for it)."""
    return {
        "entrypoint": "pipe-anchorages",
        "build_from_source": args.build_from_source,
        "volumes": [GCP_VOLUME],
        "container_env": {TEMP_DATASET_ENV: args.bq_temp_dataset},
    }


def _thin_argv(
    args: argparse.Namespace,
    *,
    suffix: str,
    mode: str,
    slice_start: date,
    slice_end: date,
    iteration: int,
    total_iterations: int,
    variant: Optional[Variant] = None,
) -> list[str]:
    """argv for step 1 (``thin_port_messages``, the pipeline's
    ``port-state-transitions``) over the inclusive slice
    ``[slice_start, slice_end]``. ``mode`` is the variant's mode, or the tag of
    a job that belongs to no variant (``--thin-once``'s ``input``)."""
    variant = variant or Variant(mode)
    return [
        "port-state-transitions",
        f"--start-date={slice_start.isoformat()}",
        f"--end-date={_exclusive_end(slice_end)}",
        f"--bq-in-named-anchorages={args.named_anchorages}",
        f"--bq-in-messages={_messages_table(args)}",
        f"--bq-out-port-state-transitions={_thinned_table(args, suffix, variant.tag)}",
        *_pipeline_options(
            args, step=STEP_THIN, mode=mode,
            iteration=iteration, total_iterations=total_iterations,
            slice_start=slice_start, slice_end=slice_end, variant=variant,
        ),
    ]


def _state_flags(args: argparse.Namespace, suffix: str, variant: Variant) -> list[str]:
    """pipe-anchorages PR #184's flags for ``variant``: none for ``full``; the state
    table as output for ``full-state``; for ``incremental`` also as input, and
    ``--incremental``.

    ``--bq-in-port-visits-state`` defaults to the output table in the PR
    (``PortVisitsConfig.in_state_table``); it is passed anyway, so the argv says
    where the state comes from and a change of that default cannot move it (as
    the segmenter's ``--in_segments_table``)."""
    if not variant.writes_state:
        return []
    state = _state_table(args, suffix, variant.tag)
    flags = [f"--bq-out-port-visits-state={state}"]
    if variant.incremental:
        flags += [f"--bq-in-port-visits-state={state}", "--incremental"]
    return flags


def _visits_argv(
    args: argparse.Namespace,
    *,
    suffix: str,
    mode: str,
    thinned_input: str,
    slice_end: date,
    iteration: int,
    total_iterations: int,
    variant: Optional[Variant] = None,
    slice_start: Optional[date] = None,
) -> list[str]:
    """argv for step 2 (``port_visits``, the pipeline's ``port-visits``).

    ``full`` and ``full-state`` variants recompute over ``[args.start,
    slice_end]`` inclusive, as production does; an ``incremental`` variant runs
    over ``[slice_start, slice_end]`` from the state of the day before. A plain
    variant's argv is the one every job had before the visits axis existed
    (``tests/test_port_visits_incremental.py`` pins it)."""
    variant = variant or Variant(mode)
    if variant.incremental:
        if slice_start is None:
            raise ValueError(f"{variant.label}: an incremental job needs its slice start")
        start_text, label_start = slice_start.isoformat(), slice_start
    else:
        start_text, label_start = args.start, _parse_date(args.start)
    return [
        "port-visits",
        f"--start-date={start_text}",
        f"--end-date={_exclusive_end(slice_end)}",
        f"--bq-in-port-state-transitions={thinned_input}",
        f"--bq-in-segment-info={_segment_info_table(args)}",
        f"--bq-out-port-visits={_visits_table(args, suffix, variant.tag)}",
        *_state_flags(args, suffix, variant),
        f"--bad-segs={_bad_segs_sql(args)}",
        *_pipeline_options(
            args, step=STEP_VISITS, mode=mode,
            iteration=iteration, total_iterations=total_iterations,
            slice_start=label_start, slice_end=slice_end, variant=variant,
        ),
    ]


# --------------------------------------------------------------------------
# Modes
# --------------------------------------------------------------------------

def _parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def mode_slices(
    mode: str, start: date, end: date, tail_days: int,
    parallel_slices: Sequence[dit_slices.Slice] = (),
) -> tuple[dit_slices.Slice, ...]:
    """The inclusive date range of each job of ``mode`` over ``[start, end]``. Pure.

    The sequential modes run their slices in this order; ``6_parallel``'s
    slices (``parallel_slices``, from ``--slices``) are submitted at once.
    The daily tails come from ``dit.slices.by_day``.
    """
    tail = dit_slices.by_day(end - timedelta(days=tail_days - 1), end)
    if mode == MODE_BF:
        return ((start, end),)
    if mode == MODE_BFD:
        return ((start, end - timedelta(days=tail_days)), *tail)
    if mode == MODE_BFTRUNCATE:
        return ((start, end), *tail)
    if mode == MODE_PARALLEL:
        return tuple(parallel_slices)
    if mode == MODE_BFDRERUN:
        return ((start, end - timedelta(days=tail_days)), *tail, *tail)
    raise ValueError(f"unknown mode {mode!r}")


def _slices_of(args: argparse.Namespace, mode: str) -> tuple[dit_slices.Slice, ...]:
    return mode_slices(
        mode, _parse_date(args.start), _parse_date(args.end), args.tail_days,
        getattr(args, "parallel_slices", ()),
    )


def check_plan(
    variant: Variant, slices: Sequence[dit_slices.Slice], *, start: date, end: date,
) -> None:
    """``ValueError`` unless ``variant``'s jobs can run in this order. Pure.

    Every sequential variant must chain (``dit.slices.check_chain``): the first
    job starts the window, no gap, reruns continue to the end. That is the
    reprocess contract of PR #184 ("rerunning the past means rerunning up to the
    present"), and for the full variants it costs nothing: every default mode
    passes. An incremental variant must also find the state of the day before
    every job (:func:`check_state_chain`), which ``3_bftruncate`` does not.
    """
    dit_slices.check_chain(slices, start=start, end=end)
    if variant.incremental:
        check_state_chain(slices, start=start)


def _run_in_order(
    args: argparse.Namespace, suffix: str, mode: str, variant: Optional[Variant] = None,
) -> None:
    """Run ``mode``'s slices one after the other; the first failure stops it.
    ``variant`` defaults to the plain variant of ``mode``."""
    slices = _slices_of(args, mode)
    for iteration, (first, last) in enumerate(slices, start=1):
        _run_slice(args, mode=mode, slice_start=first, slice_end=last, suffix=suffix,
                   iteration=iteration, total_iterations=len(slices), variant=variant)


def execute_bf(args: argparse.Namespace, suffix: str) -> None:
    _run_in_order(args, suffix, MODE_BF)


def execute_bfd(args: argparse.Namespace, suffix: str) -> None:
    _run_in_order(args, suffix, MODE_BFD)


def execute_bftruncate(args: argparse.Namespace, suffix: str) -> None:
    _run_in_order(args, suffix, MODE_BFTRUNCATE)


def execute_bfdrerun(args: argparse.Namespace, suffix: str) -> None:
    _run_in_order(args, suffix, MODE_BFDRERUN)


def execute_variant(args: argparse.Namespace, suffix: str, *, variant: Variant) -> None:
    """Run a sequential variant that is not plain: its mode's slices in order.

    A variant whose state is compared (:func:`compared_state_variants`) then
    creates its view of the window's last day (:func:`_create_state_view`).
    The view is one of the variant's run-record outputs (:func:`_run_with_cache`),
    so it gets the record's expiry with the variant's tables and ``make
    dit-cancel`` drops it with them. A failed job raises before the view."""
    _run_in_order(args, suffix, variant.mode, variant)
    if variant in compared_state_variants(args.variants):
        _create_state_view(args, suffix, variant)


class ParallelSlicesFailed(Exception):
    """At least one slice of ``6_parallel`` failed. Every slice was awaited;
    ``failures`` describes each failed one."""

    def __init__(self, failures: Sequence[str], total: int) -> None:
        self.failures = tuple(failures)
        self.total = total
        super().__init__(
            f"{len(self.failures)} of {total} parallel slice(s) failed: " + "; ".join(self.failures)
        )


def execute_parallel(args: argparse.Namespace, suffix: str) -> None:
    """Submit every slice of ``6_parallel`` at once, then await them all.

    Each slice is its own ``thin_port_messages`` job (own job name, slice
    labels, ``--max-num-workers`` each), writing into the mode's one table.
    ``--max-concurrent-slices`` caps how many run at a time; by default all
    do, which is the point of the test. A failed slice does not stop the
    others; once all are done, ``ParallelSlicesFailed`` lists the failures.
    """
    slices = _slices_of(args, MODE_PARALLEL)
    total = len(slices)
    concurrent_slices = min(total, getattr(args, "max_concurrent_slices", None) or total)
    logger.info(
        "%s: %d slice(s), %d submitted at once%s", MODE_PARALLEL, total, concurrent_slices,
        "" if concurrent_slices == total else " (capped by --max-concurrent-slices)",
    )

    def one(iteration: int, piece: dit_slices.Slice) -> None:
        _run_slice(args, mode=MODE_PARALLEL, slice_start=piece[0], slice_end=piece[1],
                   suffix=suffix, iteration=iteration, total_iterations=total)

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrent_slices) as pool:
        futures = {
            pool.submit(one, iteration, piece): (iteration, piece)
            for iteration, piece in enumerate(slices, start=1)
        }
        concurrent.futures.wait(futures)
    failures = [
        f"slice {iteration}/{total} [{piece[0]}, {piece[1]}]: {future.exception()}"
        for future, (iteration, piece) in sorted(futures.items(), key=lambda item: item[1][0])
        if future.exception() is not None
    ]
    for failure in failures:
        logger.error("%s %s", MODE_PARALLEL, failure)
    if failures:
        raise ParallelSlicesFailed(failures, total)


# --------------------------------------------------------------------------
# Run cache integration (M5b of dit.cache rollout; see docs/run-cache-impl.md)
# --------------------------------------------------------------------------

def _submitter_image_identity(args: argparse.Namespace) -> dict:
    """Cache-key contribution that content-addresses the **submitter** image.

    SOUNDNESS (M5 fix): a port-visits run loads pipe-anchorages code in TWO
    places, both of which determine output:

    * the **submitter** image (``args.image_tag``, run by ``dit_docker.run``)
      builds and submits the Beam graph -- the pipeline-construction code; and
    * the **worker** image (``--sdk_container_image={args.worker_image}``) runs
      the DoFns on Dataflow.

    The cache key already content-addresses the worker image (via
    ``worker_image_digest``) and the local source (via ``pipeline_commit``).
    Without the submitter image too, two runs with the SAME worker image + SAME
    local commit but DIFFERENT submitter images would collide on a wrong cache
    hit. So the submitter image's identity must be in the key. Two cases:

    * ``build_from_source=True`` -- the submitter image is built fresh from the
      local worktree, so its content is already captured by ``pipeline_commit``
      (a real or deterministic-snapshot SHA). No extra field needed; we record
      a marker so a build-from-source run and a published-image run at the same
      commit still differ in the key (they are different artefacts).
    * ``build_from_source=False`` -- the submitter is the published
      ``args.image_tag``. We add its resolved digest (``submitter_image_digest``,
      stamped on ``args`` in :func:`main` via the same
      :func:`resolve_worker_image_to_digest` machinery the worker image uses).
      If resolution failed, ``main`` stamps the raw tag string instead so
      different tags at least don't collide (logged there as tag-based).

    Mode-independent (the submitter image is identical across modes), so this
    sits outside the ``_MODES_USING_TAIL`` branch.
    """
    if args.build_from_source:
        return {"submitter_build_from_source": True}
    # Published submitter image: digest (preferred) or raw tag (fallback),
    # stamped on args in main(). getattr keeps the compare-only / test paths
    # that never call main() working (they don't hit a real submitter image).
    return {
        "submitter_image_digest": getattr(
            args, "submitter_image_digest", args.image_tag
        )
    }


def canonical_params_dict(
    args: argparse.Namespace, mode: str, variant: Optional[Variant] = None,
) -> dict:
    """Output-affecting params for a port-visits mode-equivalence run.

    ``variant`` (default: the plain variant of ``mode``): a variant that is not
    plain adds ``visits``, ``side`` and, on the base side, ``base_image``, so
    its row can never be a hit for a plain variant. A plain variant's key is
    the one the mode had before the visits axis existed.

    Mode-aware (matches pipe-gaps): only the fields each mode actually
    consumes contribute to its cache key. The daily-slice modes
    (``2_bfd`` / ``3_bftruncate``) read ``tail_days``; ``1_bf`` runs a single
    big range and ignores it, so including ``tail_days`` in BF's key would
    invalidate its cache on every ``--tail-days`` change for no behavioural
    reason.

    Output content depends on: the mode, the inclusive date window, the
    three RESOLVED source-table FQNs (`messages_positions`,
    `segment_info`, `segs_activity` — derived from
    ``--source-dataset-stem`` by default, overridable per table via the
    ``--source-{messages,segment-info,segs-activity}-fqn`` flags; the
    cache key is on the resolved FQN, NOT the stem or which CLI shape
    produced it, so two runs pointing at the same three tables share a
    cache row regardless of which knob they used), the named-anchorages
    reference, the **submitter image identity** (see
    :func:`_submitter_image_identity` -- the pipeline-construction code that
    builds/submits the Beam graph; mode-independent), the selected steps
    (only when not both), and -- with ``--steps port_visits`` --
    ``thinned_message_table`` (step 2 reads pre-thinned messages from that
    table, which changes what step 2 sees). Each source is in the key only
    when a selected step reads it. Excludes plumbing (datasets,
    regions, SAs), naming (experiment_id, suffix, binding), and runner-only
    knobs (worker_image is in the key via ``worker_image_digest`` on the
    CacheKey itself; ``parallel``, the worker cap and the worker sizing don't
    affect output). NOTE: ``image_tag``
    is NOT a pure runner-only knob -- it IS the submitter image, so its
    identity is folded in via ``_submitter_image_identity`` above.
    """
    # Cache key includes the RESOLVED source FQNs, not the stem-with-halves
    # shorthand. Two runs that point at the same three tables -- one via
    # --source-dataset-stem, one via the three per-table --source-*-fqn
    # overrides -- must share a cache row. Two runs with DIFFERENT effective
    # source tables (e.g. cross_version_ais.py routing each binding at its
    # own snapshot FQNs) must NOT. Storing resolved FQNs answers both.
    # M4 of canonical-dataset migration: cache-key shape change. First run
    # after merge misses; subsequent runs converge.
    #
    # Step-aware like the modes: a field is in the key only when a selected
    # step reads it (step 1: messages + named anchorages; step 2: segment_info,
    # segs_activity, and the external thinned table when step 1 is skipped).
    # With both steps every field is present and the key is unchanged.
    params: dict = {
        "mode": mode,
        "start": args.start,
        "end": args.end,
        **_submitter_image_identity(args),
    }
    if STEP_THIN in args.steps:
        params["source_messages_fqn"] = _messages_table(args)
        params["named_anchorages"] = args.named_anchorages
    if STEP_VISITS in args.steps:
        params["source_segment_info_fqn"] = _segment_info_table(args)
        params["source_segs_activity_fqn"] = _segs_activity_table(args)
        # What step 2 reads when step 1 is skipped: --thinned-message-table, or
        # its pinned copy, or the --thin-once table (the same value as before
        # those existed when neither is in use).
        params["thinned_message_table"] = _thinned_input(args)
    # The steps decide which table a row's output is, so a subset must not
    # share a row with a full run. Added only for subsets, so every
    # both-steps key stays byte-identical.
    if list(args.steps) != list(SELECTABLE_STEPS):
        params["steps"] = list(args.steps)
    # Sources outside a frozen cohort are read live: their last-modified times
    # (of the sources the selected steps read; see _live_sources) are in the
    # key. None on the 2020 cohort, so its keys are unchanged.
    versions = getattr(args, "source_versions", None)
    if versions:
        params["source_versions"] = dict(sorted(versions.items()))
    if mode in _MODES_USING_TAIL:
        params["tail_days"] = args.tail_days
    if mode == MODE_PARALLEL:
        # The slices decide the jobs; the concurrency cap does not change what
        # is written, only how many jobs overlap, so it stays out.
        params["slices"] = [
            [first.isoformat(), last.isoformat()] for first, last in _slices_of(args, mode)
        ]
    variant = variant or Variant(mode)
    if not variant.plain:
        params["visits"] = variant.visits
        params["side"] = variant.side
        if variant.side == SIDE_BASE:
            params["base_image"] = args.base_image
    # No pipeline-CLI field: there is one CLI. Until 2026-11-19 v5 rows carried
    # ``pipeline_cli: v5`` to keep them apart from v4 rows. Dropping it cannot
    # make a new run hit an old v4 row: the key also holds this file's sha1,
    # which that change moved, so every earlier row misses.
    return params


def _build_cache_key(
    args: argparse.Namespace, mode: str, variant: Optional[Variant] = None,
) -> CacheKey:
    """Compose a :class:`CacheKey` for the given mode from the stamped
    ``args`` context (commit + worker-image digest resolved in :func:`main`)."""
    return CacheKey(
        pipeline_commit=args.commit_sha,
        worker_image_digest=args.worker_image_digest,
        workflow_file_sha1=WORKFLOW_FILE_SHA1,
        params=canonical_params_dict(args, mode, variant),
    )


def _run_with_cache(
    args: argparse.Namespace, mode: str, suffix: str, execute_fn,
    variant: Optional[Variant] = None,
) -> str:
    """Workflow-local adapter over :func:`dit.workflow.run_with_cache`.

    Builds the mode-aware :class:`CacheKey` and threads the per-run
    :class:`RunContext` (stamped on ``args`` in :func:`main`) + the
    port-visits workflow/pipeline identity into the generic wrapper. Returns
    the FQN of the last step's output to compare (cached on hit, freshly
    computed on miss).

    With both steps, the chain (thin_port_messages -> port_visits) produces TWO
    tables per mode: the visits table (the comparison target, passed as
    ``output_fqn``) and the per-mode thinned ``port_events_<suffix>_<mode>``
    intermediate. Both are recorded on the cache row so ``cancel_run`` cleans
    up both -- otherwise the intermediate is orphaned. With one step there is
    one table of ours: the thinned table for ``--steps thin_port_messages``,
    the visits table for ``--steps port_visits`` (whose input is the caller's
    ``--thinned-message-table``, never a cleanup target).

    ``variant`` (default: the plain variant of ``mode``) names the tables. A
    variant that writes state records its state table too, and, when its state
    is compared, its view of the window's last day (:func:`_state_view`, created
    by :func:`execute_variant`). So every output of the variant is one record:
    one expiry for all of them (``run_with_cache``, by the largest table, or
    ``--output-expiration-days``), and ``make dit-cancel`` drops all of them.
    Only plain variants read the cache: the others hand back more tables than
    the cache returns (the state table), or run another image (``@base``).
    Their rows are still written, for cleanup, under keys no plain variant can
    hit.
    """
    variant = variant or Variant(mode)
    cache_key = _build_cache_key(args, mode, variant)
    output_fqn = _output_table(args, suffix, variant.tag)
    extra_output_tables = (
        *((_thinned_table(args, suffix, variant.tag),)
          if list(args.steps) == list(SELECTABLE_STEPS) else ()),
        *((_state_table(args, suffix, variant.tag),) if variant.writes_state else ()),
        *((_state_view(args, suffix, variant),)
          if variant in compared_state_variants(getattr(args, "variants", ())) else ()),
    )
    return dit_workflow.run_with_cache(
        execute_fn,
        ctx=args.run_context,
        workflow=WORKFLOW_NAME,
        pipeline=PIPELINE_NAME,
        experiment_id=args.experiment_id,
        cache_key=cache_key,
        output_fqn=output_fqn,
        execute_kwargs={"args": args, "suffix": suffix},
        extra_output_tables=extra_output_tables,
        log_label=variant.label,
        # The parallel mode tests concurrent loads, whose outcome need not
        # repeat: a hit would report an older run's result as this run's. It
        # never reads the cache; its row is still written, for cleanup, also
        # when a slice failed (status 'failed'), since the table then holds
        # the slices that succeeded.
        use_cache=(
            dit_cohorts.use_run_cache(args.no_cache, getattr(args, "source_versions", None))
            and mode != MODE_PARALLEL and variant.plain
        ),
        record_failures=(ParallelSlicesFailed,) if mode == MODE_PARALLEL else (),
        output_expiration_days=getattr(args, "output_expiration_days", None),
    )


# --------------------------------------------------------------------------
# Comparisons
# --------------------------------------------------------------------------

def compare_all(
    mode_fqns: dict[str, str],
    modes: Sequence[str],
    keys: Sequence[str] = COMPARE_KEYS,
    compare: str = DEFAULT_COMPARE,
) -> int:
    """Compare the selected variants' output tables on ``keys``: each with the
    first, the reference (``reference``, this workflow's default), or every
    pair (``all-pairs``); ``dit.workflow.comparison_pairs``.

    ``mode_fqns`` maps each variant's tag (a plain variant's tag is its mode)
    to the FQN to compare -- the cached-or-fresh table returned by the cache
    wrapper (a cache hit reuses a prior run's UUID-suffixed table, so the FQN
    is NOT derivable from the current run's ``suffix`` alone). The tables are
    the last selected step's output, and ``keys`` its key
    (``COMPARE_KEYS_BY_STEP``); the default is the visits key.
    """
    # Pairs over the SELECTED variants only -- comparing against one that
    # never ran would diff an absent table and report a spurious difference.
    # ``modes`` arrives in canonical order (parse_variants), so pair order is
    # stable regardless of the order given on the command line.
    pairs = comparison_pairs(list(modes), compare)
    if not pairs:
        # Single-mode run (the cheap smoke shape). Say so explicitly rather
        # than returning a clean 0 that reads like a passed equivalence
        # assertion which actually never ran.
        only = modes[0]
        logger.info(
            "only one mode selected (%s) -- no pair to compare. Its output "
            "table is %s. Add a second mode to --modes to get a comparison.",
            only, mode_fqns[only],
        )
        return 0
    overall = 0
    for a, b in pairs:
        rc = dit_compare.compare_tables(
            mode_fqns[a],
            mode_fqns[b],
            keys=keys,
            view_suffix=COMPARE_VIEW_SUFFIX,
        )
        logger.info("compare %s vs %s -> rc=%s", a, b, rc)
        overall = overall or rc
    return overall


#: Key of the state table: one row per vessel and day. Read, not run, at PR #184
#: head 2bc6bde and again at cd3f9b0, where the three key columns are REQUIRED in
#: the schema: ``ResumeVessel`` emits at most one state row per element, and its
#: input is grouped by ``(ssvid, vessel_id)`` (``ShrinkGroupBy`` in ``dag.py``,
#: and ``CoGroupByKey`` on the same key for an incremental run); every row of a
#: run has ``as_of_date = end_date - 1``, and the run first deletes that day's
#: rows (``delete_events_hook`` with ``PortVisitsStateTableConfig.delete_query``).
STATE_COMPARE_KEYS = ("ssvid", "vessel_id", "as_of_date")


def state_variants(variants: Sequence[Variant]) -> list[Variant]:
    """The variants whose state tables are compared: the sequential ones that
    write state, all on the head (the base side is refused one). The first is
    the reference of the state comparison."""
    return [v for v in variants if v.writes_state and v.mode in SEQUENTIAL_MODES]


def compared_state_variants(variants: Sequence[Variant]) -> list[Variant]:
    """The variants whose state is compared: :func:`state_variants` when there
    are at least two, else none (one has nothing to be compared with)."""
    writers = state_variants(variants)
    return writers if len(writers) > 1 else []


def _state_view_role(end: date) -> str:
    """Role of the views of the last day, in their names: ``state_<YYYYMMDD>``,
    so a view of another day never shares a name with this one."""
    return f"state_{end:%Y%m%d}"


def _state_view(args: argparse.Namespace, suffix: str, variant: Variant) -> str:
    """Name of ``variant``'s view of the window's last day, in
    ``tech_great_expectations``. Pure (``dit.bq.derived_source_fqn``)."""
    return dit_bq.derived_source_fqn(
        _state_table(args, suffix, variant.tag),
        experiment_id=args.experiment_id,
        role=_state_view_role(_parse_date(args.end)),
        project=PROJECT,
    )


def _create_state_view(args: argparse.Namespace, suffix: str, variant: Variant) -> str:
    """Create ``variant``'s view of the window's last day if it does not exist
    (``dit.bq.derived_source_into_experiment``: ``CREATE VIEW IF NOT EXISTS``,
    filtering the state table's partition column, which it requires) and
    return its name, :func:`_state_view`.

    The view is created with the helper's own 7-day expiration. In a run it is
    one of the variant's record outputs, so the record's expiry replaces that
    once the variant is done (:func:`execute_variant`)."""
    end = _parse_date(args.end)
    return dit_bq.derived_source_into_experiment(
        _state_table(args, suffix, variant.tag),
        experiment_id=args.experiment_id,
        role=_state_view_role(end),
        where_clause=f"as_of_date = '{end.isoformat()}'",
        project=PROJECT,
    )


#: A comparison's verdict, from ``dit.compare.compare_tables``'s return value:
#: 0 identical, 1 different (row counts from table-check's JSON), anything else
#: an error (table-check wrote no summary; it exits 2 on errors since v0.3.0).
VERDICT_IDENTICAL = "IDENTICAL"
VERDICT_DIFFERENT = "DIFFERENT"
VERDICT_ERROR = "ERROR"


def verdict_of(rc: int) -> str:
    """The verdict of one ``compare_tables`` return value. Pure."""
    return {0: VERDICT_IDENTICAL, 1: VERDICT_DIFFERENT}.get(rc, VERDICT_ERROR)


#: Why a state verdict is weaker evidence than a visits verdict. Read in
#: table-check v0.3.1 (``backend/schema.py``, the version ``requirements.txt``
#: pins), not run:
#:
#: * ``open_visits`` is a REPEATED RECORD whose rows hold a REPEATED ``events``
#:   record. ``_classify_array_field`` marks an array whose element has a
#:   REPEATED child UNSUPPORTED, and unsupported columns are left out of the
#:   comparison with a warning. So the state verdict does not cover the open
#:   visits at all.
#: * ``active_port`` is a nullable RECORD of three scalars since PR #184's head
#:   cd3f9b0 (three nullable columns before). A non-repeated RECORD is
#:   flattened to ``active_port.s2id``, ``.lat`` and ``.lon``, each compared
#:   NULL-safe; the sub-fields' REQUIRED mode does not enter the query.
#: * ``last_timestamp`` round-trips through float seconds
#:   (``vessel_state.to_seconds``) when a vessel's state is carried over a day.
STATE_COMPARE_CAVEAT = (
    "table-check leaves out the state table's open_visits (a REPEATED RECORD holding "
    "a REPEATED events record; it warns that the column is unsupported), so the state "
    "verdict covers ssvid, vessel_id, as_of_date, last_state, last_timestamp, "
    "last_seg_id and active_port, not the open visits; last_timestamp round-trips "
    "through float seconds. An ERROR after identical visits is a DIT/table-check "
    "matter, not a pipeline finding, and a DIFFERENT must be read row by row (float "
    "precision) before it counts as one"
)

#: (label a, label b) -> verdict of the state comparison of that pair.
StateVerdicts = dict[tuple[str, str], str]


def compare_state(args: argparse.Namespace, suffix: str) -> StateVerdicts:
    """Compare the state of the window's last day between the variants that
    write state (:func:`state_variants`), on ``STATE_COMPARE_KEYS``, and return
    each pair's verdict. Logged apart from the visits comparisons (``compare
    state ...``), so a state result is never read as a visits result.

    A multi-job variant's state table holds the last day of each of its jobs;
    only the window's last day is the same for every variant, so each table is
    read through a view of that day (:func:`_state_view`). The view filters the
    partition column, which the state table requires
    (``require_partition_filter``).

    In a run each variant created its own view, as one of its record's outputs
    (:func:`execute_variant`), so nothing is created here. With
    ``--skip-pipelines`` (an earlier run's tables) a missing view is created
    here (:func:`_create_state_view`); it belongs to no record and keeps the
    derived-view helper's own 7 days, like a pinned copy.

    The base side writes no state, so the plain full variants and the base are
    compared on visits only. See ``STATE_COMPARE_CAVEAT`` for how far a state
    verdict goes.
    """
    writers = compared_state_variants(args.variants)
    if not writers:
        lone = state_variants(args.variants)
        if lone:
            logger.info("only one variant writes state (%s): no state comparison",
                        lone[0].label)
        return {}
    end = _parse_date(args.end)
    view_of = _create_state_view if args.skip_pipelines else _state_view
    views = {variant.label: view_of(args, suffix, variant) for variant in writers}
    logger.info("state of %s compared on %s (%s); caveat: %s", end,
                ",".join(STATE_COMPARE_KEYS), args.compare, STATE_COMPARE_CAVEAT)
    verdicts: StateVerdicts = {}
    for a, b in comparison_pairs([v.label for v in writers], args.compare):
        rc = dit_compare.compare_tables(
            views[a], views[b], keys=STATE_COMPARE_KEYS, view_suffix=COMPARE_VIEW_SUFFIX,
        )
        verdicts[(a, b)] = verdict_of(rc)
        logger.info("compare state %s vs %s -> %s (rc=%s)", a, b, verdicts[(a, b)], rc)
    return verdicts


def summarize_comparisons(
    *, visits_pairs: int, visits_rc: int, state: StateVerdicts, end: str,
) -> list[str]:
    """The exit summary: the visits verdict and the state verdicts, apart. Pure.

    A state ERROR or DIFFERENT after identical visits gets its own line saying
    what it is likely to be (``STATE_COMPARE_CAVEAT``), so it is not reported as
    a pipeline finding."""
    lines = ["comparison summary:"]
    if visits_pairs:
        lines.append(f"  visits ({visits_pairs} pair(s)): "
                     + ("IDENTICAL" if visits_rc == 0 else
                        f"NOT IDENTICAL (rc={visits_rc}; see the 'compare ... vs ...' lines)"))
    if state:
        counts = {v: sum(x == v for x in state.values())
                  for v in (VERDICT_IDENTICAL, VERDICT_DIFFERENT, VERDICT_ERROR)}
        lines.append(f"  state of {end} ({len(state)} pair(s)): "
                     + ", ".join(f"{n} {v}" for v, n in counts.items() if n))
        lines += [f"    {a} vs {b}: {v}" for (a, b), v in state.items()]
        if visits_rc == 0 and counts[VERDICT_ERROR]:
            lines.append("  the visits agree and the state comparison FAILED TO RUN: a "
                         "DIT/table-check matter, not a pipeline finding")
        if counts[VERDICT_DIFFERENT] or counts[VERDICT_ERROR]:
            lines.append(f"  state caveat: {STATE_COMPARE_CAVEAT}")
    return lines


# --------------------------------------------------------------------------
# Step 2's input when no variant runs step 1
# --------------------------------------------------------------------------

#: Role of the pinned copy of ``--thinned-message-table``, in its name. Not
#: cross_version_ais.py's ``cross_version_thinned``: the two never share a copy.
THINNED_PIN_ROLE = "port_visits_thinned"
#: Column of the thinned messages step 2 filters on (``port_state_transitions.sql.j2``:
#: ``DATE(timestamp) >= start_date AND DATE(timestamp) < end_date``).
THINNED_WINDOW_COLUMN = "timestamp"
DEFAULT_PIN_EXPIRATION_DAYS = 7
DEFAULT_PIN_MAX_GB = dit_bq.DEFAULT_PIN_MAX_BYTES / 1e9


def pins_thinned_input(args: argparse.Namespace) -> bool:
    """Whether the run pins ``--thinned-message-table`` before its variants.

    A run whose variants go beyond the plain ones (another visits value, or the
    base side) compares several versions and states of step 2, run over hours,
    on one input: it must not move under them, so the table is copied once at
    run start (``dit.bq.pin_source_into_experiment``), as the cross-version
    wrapper does for its bindings. A run of plain variants reads the table as
    given, as it always did: the cross-version wrapper hands it a copy it made
    itself.
    """
    return (
        STEP_THIN not in args.steps
        and bool(args.thinned_message_table)
        and any(not v.plain for v in args.variants)
    )


def _thinned_window(args: argparse.Namespace) -> dit_bq.SourceWindow:
    """The days every job of the run reads: ``[--start, --end]``, inclusive."""
    return dit_bq.SourceWindow(
        THINNED_WINDOW_COLUMN, _parse_date(args.start), _parse_date(args.end) + timedelta(days=1),
    )


def _pin_thinned_input(args: argparse.Namespace) -> str:
    """Copy ``--thinned-message-table`` over the run's window, or with
    ``--reuse-pin`` check that an earlier run's copy exists. Returns the copy."""
    reuse = args.reuse_pin is not None
    pinned_at = (
        dit_bq.parse_pin_stamp(args.reuse_pin) if reuse
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    window = _thinned_window(args)
    if reuse:
        copy = dit_bq.require_pinned_source(
            dit_bq.pinned_source_fqn(
                args.thinned_message_table, experiment_id=args.experiment_id,
                role=THINNED_PIN_ROLE, pinned_at=pinned_at, window=window, project=PROJECT,
            ),
            project=PROJECT,
        )
    else:
        copy = dit_bq.pin_source_into_experiment(
            args.thinned_message_table,
            experiment_id=args.experiment_id,
            role=THINNED_PIN_ROLE,
            pinned_at=pinned_at,
            window=window,
            expiration_days=args.pin_expiration_days,
            max_bytes=int(args.pin_max_gb * 1e9),
            project=PROJECT,
        )
        logger.info("to rerun on this copy, pass --reuse-pin %s",
                    dit_bq.format_pin_stamp(pinned_at))
    logger.info("step 2 input: %s, pinned as %s", args.thinned_message_table, copy)
    return copy


def _thin_once_args(args: argparse.Namespace) -> argparse.Namespace:
    """``args`` as a run of step 1 alone over the window would have them: the
    namespace :func:`canonical_params_dict` keys the ``--thin-once`` job on, so
    that it shares its cache row with ``--steps thin_port_messages --modes 1_bf``,
    which runs the same job."""
    return argparse.Namespace(**{**vars(args), "steps": [STEP_THIN],
                                 "thinned_message_table": None, "thinned_input": None})


def execute_thin_once(args: argparse.Namespace, suffix: str) -> None:
    """The ``--thin-once`` job: step 1 once over ``[--start, --end]``, on the head's
    images, into ``port_events_<suffix>_input``."""
    argv = _thin_argv(
        args, suffix=suffix, mode=INPUT_TAG, slice_start=_parse_date(args.start),
        slice_end=_parse_date(args.end), iteration=1, total_iterations=1,
    )
    logger.info("thin_port_messages once for every variant: [%s, %s] -> %s",
                args.start, args.end, _thinned_table(args, suffix, INPUT_TAG))
    rc = dit_docker.run(args.image_tag, argv, **_docker_run_kwargs(args))
    if rc != 0:
        raise SystemExit(
            f"thin_port_messages (--thin-once) failed (rc={rc}); no variant was run"
        )


def _thin_once(args: argparse.Namespace, suffix: str) -> str:
    """Run (or reuse from the run cache) the ``--thin-once`` job; returns its table.

    The table is its own run record, so ``run_with_cache`` gives it its expiry
    once the job is done (the variants only read it), with
    ``--output-expiration-days`` passed on as for every variant."""
    key = CacheKey(
        pipeline_commit=args.commit_sha,
        worker_image_digest=args.worker_image_digest,
        workflow_file_sha1=WORKFLOW_FILE_SHA1,
        params=canonical_params_dict(_thin_once_args(args), MODE_BF),
    )
    return dit_workflow.run_with_cache(
        execute_thin_once,
        ctx=args.run_context,
        workflow=WORKFLOW_NAME,
        pipeline=PIPELINE_NAME,
        experiment_id=args.experiment_id,
        cache_key=key,
        output_fqn=_thinned_table(args, suffix, INPUT_TAG),
        execute_kwargs={"args": args, "suffix": suffix},
        log_label=f"{STEP_THIN} (--thin-once)",
        use_cache=dit_cohorts.use_run_cache(
            args.no_cache, getattr(args, "source_versions", None),
        ),
        output_expiration_days=getattr(args, "output_expiration_days", None),
    )


def resolve_thinned_input(args: argparse.Namespace, suffix: str) -> Optional[str]:
    """Step 2's input for every variant when none runs step 1, set on ``args``
    as ``thinned_input``: the ``--thin-once`` table, the pinned copy of
    ``--thinned-message-table`` (:func:`pins_thinned_input`), or the table as
    given. ``None`` when the variants run step 1 themselves."""
    if STEP_THIN in args.steps:
        return None
    if args.thin_once:
        args.thinned_input = _thin_once(args, suffix)
    elif pins_thinned_input(args):
        args.thinned_input = _pin_thinned_input(args)
    return _thinned_input(args)


def judge_parallel(
    args: argparse.Namespace,
    mode_fqns: dict[str, str],
    failure: Optional[ParallelSlicesFailed],
) -> dit_orchestration.Judgement:
    """Compare ``6_parallel`` with ``1_bf`` and judge the outcome against the
    declaration of the step it ran (``workflows/port_visits/orchestration.py``).

    A failed slice skips the comparison (the table holds only part of the
    window) and is judged as such, also under ``--skip-comparisons``.
    """
    declaration = pv_orchestration.ORCHESTRATION.step(_last_step(args))
    compare_rc = None
    if failure is None:
        compare_rc = dit_compare.compare_tables(
            mode_fqns[MODE_BF], mode_fqns[MODE_PARALLEL],
            keys=COMPARE_KEYS_BY_STEP[_last_step(args)], view_suffix=COMPARE_VIEW_SUFFIX,
        )
        logger.info("compare %s vs %s -> rc=%s", MODE_BF, MODE_PARALLEL, compare_rc)
    outcome = dit_orchestration.outcome_of(slices_failed=failure is not None, compare_rc=compare_rc)
    judgement = dit_orchestration.judge(declaration, outcome)
    log = logger.warning if judgement.warning or judgement.exit_code else logger.info
    log("%s: %s -- %s", MODE_PARALLEL, judgement.verdict, judgement.message)
    log("%s: Airflow, as declared: %s", MODE_PARALLEL,
        dit_orchestration.airflow_guidance(declaration))
    return judgement


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Mode equivalence integration test for pipe-anchorages port-visits (AIS staging).",
    )
    p.add_argument("--runner", choices=["dataflow", "docker"], default="dataflow",
                   help="dataflow: submit DataflowRunner from inside the container (default). "
                        "docker: run DirectRunner inside the container (for local sanity checks).")
    # Infra knobs identical to both workflows (--dest-dataset, --service-account,
    # --dataflow-*) come from dit.workflow.add_infra_args (called below).
    p.add_argument("--bq-temp-dataset", default=DEFAULT_BQ_TEMP_DATASET,
                   help="Pre-existing BQ dataset for Beam EXPORT staging; "
                        "env-var fallback DIT_BQ_TEMP_DATASET (defaults to "
                        "${PROJECT}.${DIT_DEST_DATASET}). Passed to the overlay image as "
                        "the DIT_BQ_TEMP_DATASET container env var; pipe-anchorages has no "
                        "option for it.")
    # Removed 2026-11-19 with the v4 CLI. Rejected explicitly, with the reason,
    # so an old invocation does not fail on a bare "unrecognized arguments".
    # nargs="?" so a bare --pipeline-cli is rejected with the same message as
    # --pipeline-cli v4, not with argparse's "expected one argument".
    p.add_argument("--pipeline-cli", nargs="?", const="", default=None,
                   help=argparse.SUPPRESS)
    dit_cohorts.add_cohort_arg(p, default=DEFAULT_COHORT)
    p.add_argument("--source-dataset-stem", default=None,
                   help=f"Staging dataset stem (default {DEFAULT_SOURCE_DATASET_STEM}, with "
                        f"--cohort {STEM_COHORT} only); "
                        "_internal and _published are appended to derive the three source "
                        "table FQNs. Per-table overrides via --source-{messages,segment-info,"
                        "segs-activity}-fqn take precedence when set. Refused with any other "
                        f"--cohort, the default {DEFAULT_COHORT} included: their tables follow "
                        "no stem.")
    # Per-table FQN overrides (M4 of canonical-dataset migration). Default None
    # so absence triggers stem-derivation in the helpers; explicit FQNs win.
    # cross_version_ais.py (M5) uses these to point at snapshots in
    # tech_great_expectations that don't follow the stem-with-halves shape.
    p.add_argument("--source-messages-fqn", default=None,
                   help="Fully-qualified `<project>.<dataset>.<table>` for the messages-positions "
                        "input; overrides --source-dataset-stem-based derivation for this table only. "
                        "The basename does not have to be `messages_positions` -- the workflow "
                        "treats whatever table you pass as the equivalent input. "
                        f"Default: the cohort's (on {STEM_COHORT} stem-derived, "
                        f"{DEFAULT_SOURCE_MESSAGES_FQN}).")
    p.add_argument("--source-segment-info-fqn", default=None,
                   help="Fully-qualified `<project>.<dataset>.<table>` for the segment-info "
                        "input; overrides --source-dataset-stem-based derivation for this table only. "
                        f"Default: the cohort's (on {STEM_COHORT} stem-derived, "
                        f"{DEFAULT_SOURCE_SEGMENT_INFO_FQN}).")
    p.add_argument("--source-segs-activity-fqn", default=None,
                   help="Fully-qualified `<project>.<dataset>.<table>` for the segs-activity "
                        "input (used by --bad-segs filtering); overrides --source-dataset-stem-based "
                        "derivation for this table only. "
                        f"Default: the cohort's (on {STEM_COHORT} stem-derived, "
                        f"{DEFAULT_SOURCE_SEGS_ACTIVITY_FQN}).")
    p.add_argument("--named-anchorages", default=DEFAULT_NAMED_ANCHORAGES,
                   help=f"Named-anchorages reference table step 1 reads. Default: "
                        f"{DEFAULT_NAMED_ANCHORAGES}, the version production v5 reads. "
                        f"Part of step 1's cache key.")
    p.add_argument("--start", default=None,
                   help=f"Inclusive start date (also pipeline data_available_from). Default: "
                        f"{DEFAULT_START} on {STEM_COHORT}, else the cohort's window.")
    p.add_argument("--end", default=None,
                   help=f"Inclusive end date. Default: {DEFAULT_END} on {STEM_COHORT}, "
                        f"else the cohort's window.")
    p.add_argument("--tail-days", type=int, default=DEFAULT_TAIL_DAYS,
                   help="Number of tail days for bfd / bftruncate iteration.")
    add_max_num_workers_arg(
        p, default=DEFAULT_MAX_NUM_WORKERS,
        help_detail="The default is sized for the 2020 staging cohort; e.g. 16 for one "
                    "month of production AIS, 100 for production's full-history step.",
    )
    add_vcpu_budget_arg(
        p,
        help_detail=f"Here it only lowers the default cap when the run's jobs at once "
                    f"would exceed it: a job at the default cap uses up to 16 vCPU (4 "
                    f"workers of 4 vCPU), so only a run with more than 25 jobs at once is "
                    f"lowered, which takes {MODE_PARALLEL}'s slices. Its refusal above "
                    f"{PARALLEL_MAX_TOTAL_WORKERS} "
                    f"workers (--allow-many-workers) is checked first, on the cap before "
                    f"the budget.",
    )
    add_worker_sizing_args(p, defaults=STEP_WORKER_SIZING)
    p.add_argument("--image-tag", default=DEFAULT_IMAGE_TAG,
                   help=f"Submitter image: builds and submits the Beam graph. Default: DIT's "
                        f"overlay of pipe-anchorages {DEFAULT_PIPELINE_VERSION}, the version "
                        f"production runs ({DEFAULT_IMAGE_TAG}). For other code, pass an overlay "
                        f"image of that commit, built with {OVERLAY_DIR}/build.sh, here and as "
                        f"--worker-image.")
    p.add_argument("--worker-image", default=DEFAULT_WORKER_IMAGE,
                   help="Dataflow worker container image, passed to Beam as "
                        "--sdk_container_image. Default: the same overlay image as --image-tag. "
                        "Must hold the same code as the submitter.")
    p.add_argument("--build-from-source", action="store_true",
                   help="Run `docker compose run dev` on the working tree instead of --image-tag. "
                        "That build has no temp-dataset overlay: fine with --runner docker, but on "
                        "Dataflow Beam will try to create its own staging dataset, which DIT's "
                        "service account may not.")
    p.add_argument("--suffix", default=None,
                   help="Output-table suffix; auto-generated from git HEAD when omitted.")
    add_experiment_id_arg(p)
    add_no_cache_arg(p)
    p.add_argument("--binding-name", default="",
                   help="Optional binding label (e.g. 'before', 'after') used by the "
                        "cross-version wrapper. Surfaces in Dataflow job names and BQ labels "
                        "(dit_binding=<name>). Empty when running standalone.")
    p.add_argument("--steps", default=",".join(SELECTABLE_STEPS),
                   help=f"Comma-separated pipeline steps to run, in pipeline order "
                        f"(default {','.join(SELECTABLE_STEPS)}). {STEP_VISITS} alone needs "
                        f"--thinned-message-table as its input; {STEP_THIN} alone stops after "
                        f"step 1. The modes compare the last step's output: visits on "
                        f"{','.join(COMPARE_KEYS)}, thinned messages on "
                        f"{','.join(THIN_COMPARE_KEYS)}.")
    p.add_argument("--thinned-message-table", default=None,
                   help="Fully-qualified BQ table holding pre-thinned port messages (e.g. "
                        "production's raw_port_events), read by step 2 (port_visits) instead of "
                        "the per-mode port_events_<suffix>_<mode>. Only with --steps port_visits. "
                        "Useful when the change under test is in step 2 only (e.g. PORT_GAP_BEGIN "
                        "anchorage fixes) -- saves the dominant cost of running the thin step on "
                        "full AIS data. Cross-version runs pin it (cross_version_ais.py copies "
                        "it at run start).")
    p.add_argument("--require-clean", action="store_true",
                   help="Error on a dirty tree instead of auto-snapshotting "
                        "(for CI / strict-provenance callers).")
    p.add_argument("--skip-pipelines", action="store_true",
                   help="Skip the pipeline phase; only run comparisons.")
    p.add_argument("--skip-comparisons", action="store_true",
                   help="Skip the comparison phase; only run pipelines.")
    p.add_argument("--parallel", action="store_true",
                   help="Run the three modes' pipelines in parallel threads (each submits Dataflow concurrently).")
    # Infra knobs: --dest-dataset, --service-account, --dataflow-region,
    # --dataflow-temp-bucket, --dataflow-subnetwork (identical to both workflows).
    p.add_argument("--slices", default=None,
                   help=f"With {MODE_PARALLEL} only: how the window is cut into slices loaded in "
                        f"parallel. {dit_slices.SPEC_HELP} Default {DEFAULT_SLICES}. The slices "
                        f"must cover the window exactly once and be at least two. Slices that "
                        f"share a month partition run their deletes and inserts on it "
                        f"concurrently, and BigQuery may fail some when its DML queue fills.")
    p.add_argument("--max-concurrent-slices", type=_positive_int, default=None,
                   help=f"With {MODE_PARALLEL} only: how many slices run at a time. Default: all "
                        f"of them, which is what the test is about; a cap makes later slices "
                        f"wait for earlier ones.")
    p.add_argument("--allow-many-workers", action="store_true",
                   help=f"With {MODE_PARALLEL} only: allow the slices in flight together to ask "
                        f"for more than {PARALLEL_MAX_TOTAL_WORKERS} Dataflow workers (slices in "
                        f"flight x --max-num-workers). Refused without it: world-fishing-827 "
                        f"shares its regional Dataflow quota with production. It does not lift "
                        f"the vCPU budget (--vcpu-budget, default "
                        f"{dit_workflow.DEFAULT_VCPU_BUDGET}): without an explicit "
                        f"--max-num-workers the budget then lowers each slice's cap so the "
                        f"slices fit in it (e.g. 40 slices of 4 vCPU per worker: 2 workers "
                        f"each), and the plan log says so. Pass --vcpu-budget or "
                        f"--max-num-workers to change that.")
    p.add_argument("--dry-run", action="store_true",
                   help="Print the configuration and every variant's jobs, then stop. Nothing "
                        "is resolved, pinned, built, submitted or compared; the pipeline commit "
                        "is not read and the image guard does not run.")
    p.add_argument("--visits", default=DEFAULT_VISITS,
                   help=f"Comma-separated ways to run {STEP_VISITS} for the --modes entries that "
                        f"name none: {', '.join(VISITS)}. Default {DEFAULT_VISITS}: today's full "
                        f"rebuild, with no state flag. {VISITS_FULL_STATE}: the full rebuild that "
                        f"also writes the state of its last day (pipe-anchorages PR #184's "
                        f"bootstrap). {VISITS_INCREMENTAL}: each job runs over its own slice "
                        f"from the state of the day before (--incremental). The last two need an "
                        f"image of PR #184 (see --assume-incremental-support).")
    p.add_argument("--base-image", default=None, metavar="IMAGE",
                   help=f"Image of an earlier pipe-anchorages version, run by the --modes entries "
                        f"that end in '{SIDE_SEPARATOR}{SIDE_BASE}' as submitter and worker image, "
                        f"e.g. --modes {MODE_BF}:{VISITS_FULL}{SIDE_SEPARATOR}{SIDE_BASE},"
                        f"{MODE_BF}:{VISITS_INCREMENTAL}. An overlay image built with "
                        f"{OVERLAY_DIR}/build.sh. No default. Both sides read the same input and "
                        f"get the same flags.")
    p.add_argument("--compare", choices=COMPARE_CHOICES, default=DEFAULT_COMPARE,
                   help=f"{COMPARE_REFERENCE}: compare each variant with the reference, the "
                        f"first selected (default; a run of the default modes compares "
                        f"{MODE_BF} with {MODE_BFD} and with {MODE_BFTRUNCATE}). "
                        f"{COMPARE_ALL_PAIRS}: compare every pair of variants, to tell which of "
                        f"two non-reference variants moved (the default until 2026-12-03); the "
                        f"verdict is the same. The state tables are compared the same way among "
                        f"the variants that write state.")
    p.add_argument("--assume-incremental-support", action="store_true",
                   help="Accept an image DIT cannot tell holds pipe-anchorages PR #184's "
                        "--incremental and state flags (its tag names neither a known commit of "
                        "the PR nor a release with them). Without it such an image is refused for "
                        "the full-state and incremental variants: pipe-anchorages ignores flags "
                        "it does not know.")
    p.add_argument("--thin-once", action="store_true",
                   help=f"With --steps {STEP_VISITS}: run {STEP_THIN} once over the window, on "
                        f"the head's images, into port_events_<suffix>_{INPUT_TAG}, and give that "
                        f"table to every variant as its input. For a source with no partitioned "
                        f"thinned-messages table: the staging cohort's raw_port_events exists "
                        f"only as legacy date-sharded tables, which DIT does not read.")
    p.add_argument("--reuse-pin", default=None, metavar="STAMP",
                   help="Reuse the pinned copy of --thinned-message-table an earlier run with the "
                        "same --experiment-id and window made, instead of copying again. STAMP "
                        "is the pin stamp that run logged. Only where the run pins (a variant "
                        "other than the plain ones, reading --thinned-message-table).")
    p.add_argument("--pin-expiration-days", type=int, default=DEFAULT_PIN_EXPIRATION_DAYS,
                   help=f"Days until the pinned copy expires. "
                        f"Default {DEFAULT_PIN_EXPIRATION_DAYS}.")
    p.add_argument("--pin-max-gb", type=float, default=DEFAULT_PIN_MAX_GB,
                   help=f"Refuse to pin --thinned-message-table if the copy would process more "
                        f"than this many GB (10^9 bytes), checked by a dry run. Default "
                        f"{DEFAULT_PIN_MAX_GB:g}.")
    add_infra_args(p)
    add_modes_arg(
        p, choices=SELECTABLE_MODES, default=DEFAULT_MODES,
        help_suffix=(
            f"{MODE_PARALLEL} is opt-in: it needs --steps {STEP_THIN} and {MODE_BF}, and is "
            f"compared with {MODE_BF} only. {MODE_BFDRERUN} is opt-in: {MODE_BFD}, then the tail "
            f"days rerun in order. An entry may name how {STEP_VISITS} runs, "
            f"mode:{'|'.join(VISITS)} (e.g. {MODE_BFD}:{VISITS_INCREMENTAL}); a bare mode takes "
            f"every value of --visits. Either may end in '{SIDE_SEPARATOR}{SIDE_BASE}' to run on "
            f"--base-image. Only the plain variants (the head's {VISITS_FULL}) use the run cache."
        ),
    )
    args = p.parse_args(argv)
    if args.pipeline_cli is not None:
        raise SystemExit(PIPELINE_CLI_REMOVED)
    del args.pipeline_cli
    resolve_cohort(args)
    # Validate before any cloud call: a typo'd mode that silently ran
    # nothing would look exactly like a passing run.
    args.variants = parse_variants(args.modes, args.visits)
    # The distinct modes, in canonical order: what every mode-level check and
    # the parallel mode read. For plain variants it is --modes as before.
    args.modes = list(dict.fromkeys(variant.mode for variant in args.variants))
    args.steps = parse_choice_list(
        args.steps, choices=SELECTABLE_STEPS, flag="--steps", noun="step",
    )
    validate_steps(args.steps, args.thinned_message_table, thin_once=args.thin_once)
    check_variants(args.variants, args.steps)
    check_base_side(args)
    if args.tail_days < 0:
        raise SystemExit(
            f"--tail-days must be >= 0; got {args.tail_days}. "
            "Negative values produce nonsensical iteration counts and invert "
            "the daily-tail date range."
        )
    try:
        start, end = _parse_date(args.start), _parse_date(args.end)
    except ValueError as exc:
        raise SystemExit(f"--start / --end: {exc}") from None
    plain_modes = [variant.mode for variant in args.variants if variant.plain]
    args.parallel_slices = validate_parallel(
        modes=plain_modes, steps=args.steps, slices=args.slices,
        max_concurrent_slices=args.max_concurrent_slices,
        window=(start, end) if MODE_PARALLEL in plain_modes else None,
    )
    # Every sequential plan of a variant that is not plain must chain, and its
    # job names must fit, before anything runs. Plain variants keep the checks
    # they had (none here): they rebuild from --start in every job, and the
    # drift spec parses them over a one-day window, where 2_bfd's backfill is
    # empty.
    for variant in args.variants:
        if variant.plain or variant.mode not in SEQUENTIAL_MODES:
            continue
        slices = mode_slices(variant.mode, start, end, args.tail_days)
        try:
            check_plan(variant, slices, start=start, end=end)
            for step in args.steps:
                _make_job_name(args, step=step, mode=variant.tag,
                               iteration=len(slices), total_iterations=len(slices))
        except ValueError as exc:
            hint = (
                f"\nhint: {MODE_BFTRUNCATE} cannot run incrementally (the default --modes holds "
                f"it); pass --modes {MODE_BF},{MODE_BFD},{MODE_BFDRERUN} for the incremental "
                f"rerun test"
                if variant.incremental and variant.mode == MODE_BFTRUNCATE else ""
            )
            raise SystemExit(f"error: {variant.label}: {exc}{hint}") from None
    if args.reuse_pin is not None:
        if not pins_thinned_input(args):
            raise SystemExit(
                "--reuse-pin: this run pins nothing. Only a run with a variant other than the "
                "plain ones that reads --thinned-message-table copies it."
            )
        try:
            dit_bq.parse_pin_stamp(args.reuse_pin)
        except ValueError as exc:
            raise SystemExit(f"--reuse-pin: {exc}") from exc
    if args.pin_max_gb <= 0:
        raise SystemExit(f"--pin-max-gb must be > 0; got {args.pin_max_gb}")
    if args.pin_expiration_days < 1:
        raise SystemExit(f"--pin-expiration-days must be >= 1; got {args.pin_expiration_days}")
    # The parallel slices' bound is checked on the cap before the vCPU budget
    # (flag > ceiling env var > default), as it was before the budget existed;
    # see dit.workflow.resolve_max_num_workers. The plan log names it when the
    # budget then lowers the cap (describe_parallel_workers).
    args.pre_budget_max_num_workers = worker_cap(
        args.max_num_workers, default=DEFAULT_MAX_NUM_WORKERS).workers
    if args.parallel_slices:
        check_total_workers(
            in_flight=slices_in_flight(args.parallel_slices, args.max_concurrent_slices),
            max_num_workers=args.pre_budget_max_num_workers,
            allow=args.allow_many_workers,
        )
    elif args.allow_many_workers:
        raise SystemExit(f"--allow-many-workers needs {MODE_PARALLEL} in --modes")
    # Per step and field: flag > production's sizing (resolve_worker_sizing).
    args.cli_worker_sizing = worker_sizing_from_args(args)
    args.worker_sizings = {
        step: resolve_worker_sizing(args.cli_worker_sizing, default)
        for step, default in STEP_WORKER_SIZING.items()
    }
    # Flag > min(default, ceiling env var, the vCPU budget's per-job cap); see
    # dit.workflow.worker_cap_within_budget. The budget only lowers the cap.
    args.vcpu_budget_plan = worker_cap_within_budget(
        args.max_num_workers, default=DEFAULT_MAX_NUM_WORKERS,
        vcpu_budget=args.vcpu_budget, jobs_at_once=dataflow_jobs_at_once(args),
        machine_types=[s.machine_type for s in args.worker_sizings.values()],
    )
    args.vcpu_budget = args.vcpu_budget_plan.budget
    args.worker_cap = args.vcpu_budget_plan.cap
    args.max_num_workers = args.worker_cap.workers
    return args


def dataflow_jobs_at_once(args: argparse.Namespace) -> int:
    """The most Dataflow jobs a run holds at once, for the vCPU budget. Pure.

    ``6_parallel`` holds its slices in flight; any other variant one job (its
    steps and slices run in turn, ``--thin-once`` before the variants). With
    ``--parallel`` the variants add up, else the largest counts. None on the
    docker runner or with ``--skip-pipelines``."""
    if args.runner != "dataflow" or args.skip_pipelines:
        return 0
    in_flight = (
        slices_in_flight(args.parallel_slices, args.max_concurrent_slices)
        if args.parallel_slices else 0
    )
    per_variant = [
        in_flight if variant.plain and variant.mode == MODE_PARALLEL else 1
        for variant in args.variants
    ]
    return sum(per_variant) if args.parallel else max(per_variant, default=1)


def variant_images(args: argparse.Namespace, variant: Variant) -> tuple[str, str]:
    """``(submitter image, worker image)`` of ``variant``. A base variant runs
    ``--base-image`` as both: the two must hold the same code, and an overlay
    image serves as either."""
    if variant.side == SIDE_BASE:
        return args.base_image, args.base_image
    return args.image_tag, args.worker_image


def _head_runs(args: argparse.Namespace) -> bool:
    """Whether any job runs on the head's images: a head variant, or ``--thin-once``."""
    variants = getattr(args, "variants", None) or [Variant(m) for m in args.modes]
    return any(v.side == SIDE_HEAD for v in variants) or getattr(args, "thin_once", False)


def _images_executed(
    args: argparse.Namespace, side: str = SIDE_HEAD,
) -> tuple[tuple[str, str], ...]:
    """``(flag, image)`` for each image the jobs of ``side`` execute.

    Head: the submitter image runs unless ``--build-from-source`` replaces it,
    and the worker image runs only on Dataflow. Base: ``--base-image`` is both.
    A compare-only run executes none, and neither does a side with no job.
    """
    if args.skip_pipelines:
        return ()
    if side == SIDE_BASE:
        base = any(v.side == SIDE_BASE for v in getattr(args, "variants", ()))
        return (("--base-image", args.base_image),) if base else ()
    if not _head_runs(args):
        return ()
    candidates = (
        ("--image-tag", args.image_tag, not args.build_from_source),
        ("--worker-image", args.worker_image, args.runner == "dataflow"),
    )
    return tuple((flag, image) for flag, image, executed in candidates if executed)


def _default_images_executed(args: argparse.Namespace) -> tuple[str, ...]:
    """The image flags still at the default whose image this run executes.

    The submitter image runs unless ``--build-from-source`` replaces it. The
    worker image runs only on Dataflow. A compare-only run executes neither,
    and neither does a run whose variants all run on ``--base-image``.
    """
    defaults = {"--image-tag": DEFAULT_IMAGE_TAG, "--worker-image": DEFAULT_WORKER_IMAGE}
    return tuple(flag for flag, image in _images_executed(args) if image == defaults[flag])


def check_images(args: argparse.Namespace, pipeline_commit: str, unreviewed: bool) -> None:
    """Refuse a run that would execute the default image on code it does not hold.

    The default image is pipe-anchorages ``DEFAULT_PIPELINE_VERSION`` with
    DIT's temp-dataset overlay. For unreviewed code (a dirty tree, a DIT
    snapshot, a commit not merged into ``origin/main``) it is the wrong code.
    The shared harness would replace a default worker image with a kaniko
    build of the commit, but that build is plain source: no overlay, so Beam
    would try to create its own BigQuery staging dataset and the Dataflow job
    would fail (``bigquery.datasets.create`` denied). The submitter would also
    stay on the default image, a different commit than the workers.

    So nothing is auto-built for this workflow (``resolve_run_context`` calls
    this in place of the auto-build), and the run stops here, before any
    registry, Cloud Build, BigQuery or Dataflow call. Reviewed code runs the
    default image; explicit images are always respected.
    """
    flags = _default_images_executed(args)
    if not (unreviewed and flags):
        return
    raise SystemExit(
        f"error: this pipe-anchorages checkout is unreviewed (commit {pipeline_commit}: a "
        f"dirty tree, a DIT snapshot, or not merged into origin/main), and the run would "
        f"execute DIT's default image for {' and '.join(flags)}:\n"
        f"  {DEFAULT_OVERLAY_IMAGE}\n"
        f"That image holds pipe-anchorages {DEFAULT_PIPELINE_VERSION} with DIT's temp-dataset "
        f"overlay, not this code. DIT does not auto-build an image for port visits: a plain "
        f"build has no overlay, and its Dataflow job would fail creating a BigQuery staging "
        f"dataset. Choose one:\n"
        f"  - build an overlay image of the commit and pass it as BOTH --image-tag and "
        f"--worker-image:\n"
        f"      {OVERLAY_DIR}/build.sh <pipe-anchorages dir> {pipeline_commit} <label> --push\n"
        f"    (build.sh builds a commit; uncommitted changes are in it only if "
        f"{pipeline_commit} is a DIT snapshot)\n"
        f"  - check the working tree locally, without Dataflow: --runner docker "
        f"--build-from-source (no overlay there either: Beam creates its own staging "
        f"dataset, with your credentials)\n"
        f"  - run pipe-anchorages {DEFAULT_PIPELINE_VERSION} itself: use a clean checkout of a "
        f"commit merged into origin/main"
    )


def step1_memory_hint(args: argparse.Namespace) -> Optional[str]:
    """The memory warning for this run's step 1, or ``None``
    (``dit.workflow.long_job_memory_hint``). Pure on ``args``.

    Only for Dataflow runs that run step 1: selected in ``--steps``, or once
    over the window with ``--thin-once`` (the two exclude each other). The data
    is the messages table; the named anchorages are a production reference
    table even in a default run, so they do not count. The job length is the
    longest step-1 slice of the selected modes, or the window for
    ``--thin-once``."""
    if args.runner != "dataflow" or not (STEP_THIN in args.steps or args.thin_once):
        return None
    slices = (
        ((_parse_date(args.start), _parse_date(args.end)),) if args.thin_once
        else tuple(s for mode in args.modes for s in _slices_of(args, mode))
    )
    longest = max((last - first).days + 1 for first, last in slices)
    return long_job_memory_hint(
        args.cli_worker_sizing,
        step=STEP_THIN,
        sizing=args.worker_sizings[STEP_THIN],
        data_sources=[_messages_table(args)],
        longest_job_days=longest,
        sized_for_days=STEP1_SIZED_FOR_DAYS,
        suggested_machine_type=BACKFILL_MACHINE_TYPE,
    )


def check_base_side(args: argparse.Namespace) -> None:
    """Refuse a selection of ``@base`` variants that cannot run as asked. No
    cloud call. (As the segmenter's ``check_base_side``.)

    * ``@base`` needs ``--base-image``: there is no default, since the base is
      whichever earlier version the test is about.
    * ``--base-image`` without an ``@base`` entry would run nothing on it, and
      the run would read as if the base had been compared.
    * ``--build-from-source`` runs the working tree, which is the head.
    """
    base = [v.label for v in args.variants if v.side == SIDE_BASE]
    if args.base_image and not base:
        raise SystemExit(
            f"error: --base-image is given, but no --modes entry ends in "
            f"'{SIDE_SEPARATOR}{SIDE_BASE}', so nothing would run on it. Add one, e.g. "
            f"{MODE_BF}:{VISITS_FULL}{SIDE_SEPARATOR}{SIDE_BASE}."
        )
    if not base:
        return
    if args.build_from_source:
        raise SystemExit(
            f"error: --build-from-source runs the working tree, and {', '.join(base)} "
            f"must run the base image. Run the head from an image too (--image-tag and "
            f"--worker-image), or drop the '{SIDE_SEPARATOR}{SIDE_BASE}' entries."
        )
    if not args.base_image and not args.skip_pipelines:
        raise SystemExit(
            f"error: {', '.join(base)} run on --base-image, and none is given. Pass an "
            f"overlay image of the base version, built with:\n"
            f"  {OVERLAY_DIR}/build.sh <pipe-anchorages dir> <commit or tag> <label> --push"
        )


# --------------------------------------------------------------------------
# --incremental needs an image that knows it
# --------------------------------------------------------------------------
#
# pipe-anchorages' command line is built with allow_unknown=True (cli/main.py at
# main a9a9d4c), so on code without PR #184 the state flags and --incremental
# would not fail. Inferred, not run: the job would run today's full rebuild and
# write no state, "incremental against full" would compare full with full and
# pass. So every image that runs a variant passing those flags must be known to
# hold them, before any cloud call.

#: pipe-anchorages commits known to have port-visits' ``--incremental`` and state
#: flags: the heads of PR #184 this workflow was checked against, newest first.
#: cd3f9b0 (2026-12-03) is the current one; 2bc6bde (2026-12-02), the head the
#: workflow was written against, has the same flags and stays accepted. Between
#: the two only the state table's schema changed (REQUIRED fields, ``active_port``
#: a RECORD); within one run every variant that writes state runs the same head
#: image, so its state tables share one schema. A later head is a follow-up: add
#: its commit here, or pass ``--assume-incremental-support``.
INCREMENTAL_COMMITS = (
    "cd3f9b07c34b3d6a4a72e78c8e9e2712a68879a1",
    "2bc6bde34acea80ca508afd22b656dedc4954b04",
)

#: The first pipe-anchorages release with them, once PR #184 is released. None
#: until then: no release has them (v5.1.1, a9a9d4c, is the PR's base).
INCREMENTAL_SINCE: Optional[tuple[int, int, int]] = None

#: The flags of PR #184 the variants pass, and the ones a working tree's
#: ``port-visits`` command must declare for ``--build-from-source``.
INCREMENTAL_FLAGS = ("--incremental", "--bq-out-port-visits-state", "--bq-in-port-visits-state")

#: Where a pipe-anchorages checkout declares the ``port-visits`` command's flags.
_PORT_VISITS_COMMAND_FILE = Path("src/pipe_anchorages/cli/commands/port_visits.py")

#: build.sh's tag: ``<label>-<commit7>-temp-dataset-<patch8>``.
_OVERLAY_TAG_RE = re.compile(r"-(?P<commit>[0-9a-f]{7})-temp-dataset-[0-9a-f]{8}$")
#: A tag that starts with a version, e.g. ``v5.1.1-a9a9d4c-...`` or ``v5.0.1``.
_VERSION_TAG_RE = re.compile(r"^v?(\d+)\.(\d+)\.(\d+)(?!\d)")

_INCREMENTAL_WHY = (
    "pipe-anchorages accepts flags it does not know (allow_unknown=True), so on code "
    "without PR #184 the job would ignore them, run today's full rebuild and write no "
    "state: an incremental variant would be compared as full against full."
)


def image_commit(image: str) -> Optional[str]:
    """The 7-character commit a DIT overlay image's tag names, or ``None``."""
    found = _OVERLAY_TAG_RE.search(_worker_image_tag(image))
    return found.group("commit") if found else None


def image_version(image: str) -> Optional[tuple[int, int, int]]:
    """The pipe-anchorages version an image's tag starts with, or ``None``."""
    found = _VERSION_TAG_RE.match(_worker_image_tag(image))
    if not found:
        return None
    major, minor, patch = (int(part) for part in found.groups())
    return major, minor, patch


def image_knows_incremental(image: str) -> bool:
    """Whether ``image`` is known to hold PR #184's flags: its tag names a commit of
    ``INCREMENTAL_COMMITS``, or a release at or after ``INCREMENTAL_SINCE``.

    It trusts the tag's text. ``build.sh`` builds ``git archive <commit>`` and puts
    that commit's first seven characters in the tag, so a tag DIT built names the
    code the image holds; a tag written by hand could lie. The image's
    ``dit.pipeline_commit`` label, which holds the full commit, is not read: that
    would need a registry or docker call before any check could run."""
    commit = image_commit(image)
    if commit and any(known.startswith(commit) for known in INCREMENTAL_COMMITS):
        return True
    version = image_version(image)
    return INCREMENTAL_SINCE is not None and version is not None and version >= INCREMENTAL_SINCE


def check_incremental_support(args: argparse.Namespace, repo_dir: str) -> None:
    """Refuse a variant that passes PR #184's flags (``full-state``,
    ``incremental``) unless every image it runs is known to hold them. No cloud
    call: image tags and, with ``--build-from-source``, one local file.

    Checked per side: the base runs ``full`` only as long as no ``@base`` entry
    names another visits value. ``--assume-incremental-support`` accepts an
    image DIT cannot tell holds the flags (a later PR head, another build).
    """
    if args.skip_pipelines:
        return
    for side in SIDES:
        stateful = [v.label for v in args.variants if v.writes_state and v.side == side]
        if stateful:
            _check_incremental_support(args, repo_dir, side, stateful)


def _check_incremental_support(
    args: argparse.Namespace, repo_dir: str, side: str, stateful: Sequence[str],
) -> None:
    selected = f"{', '.join(stateful)} pass{'es' if len(stateful) == 1 else ''} PR #184's flags"
    if args.build_from_source and side == SIDE_HEAD:
        command_file = Path(repo_dir) / _PORT_VISITS_COMMAND_FILE
        declared = (
            adjust.declared_flags(command_file.read_text()) if command_file.is_file()
            else frozenset()
        )
        missing = [flag for flag in INCREMENTAL_FLAGS if flag not in declared]
        if missing:
            raise SystemExit(
                f"error: {selected}, and with --build-from-source the working tree's "
                f"{command_file} declares no {', '.join(missing)}. {_INCREMENTAL_WHY}"
            )
    for flag, image in _images_executed(args, side):
        if image_knows_incremental(image):
            continue
        if args.assume_incremental_support:
            logger.warning(
                "%s %s: DIT cannot tell that it holds pipe-anchorages PR #184's flags; taking "
                "them on your word (--assume-incremental-support).", flag, image,
            )
            continue
        commit, version = image_commit(image), image_version(image)
        found = ", ".join(filter(None, (
            f"commit {commit}" if commit else "",
            f"version v{'.'.join(map(str, version))}" if version else "",
        ))) or "no commit or version in its tag"
        raise SystemExit(
            f"error: {selected} (--incremental, the state table), and {flag} {image} is not "
            f"known to hold them ({found}; known: PR #184 head "
            f"{', '.join(c[:7] for c in INCREMENTAL_COMMITS)}"
            + (f", or v{'.'.join(map(str, INCREMENTAL_SINCE))} and later" if INCREMENTAL_SINCE
               else "; no release has them yet")
            + f"). {_INCREMENTAL_WHY} Build an overlay image of the PR head "
            f"({OVERLAY_DIR}/build.sh <pipe-anchorages dir> <commit> <label> --push), run "
            f"this side with '{VISITS_FULL}' only, or pass --assume-incremental-support if "
            f"the image is known to hold the flags."
        )


def _source_tables_read(args: argparse.Namespace) -> list[str | None]:
    """The tables the selected steps read (for the staging-cost hint)."""
    step1 = STEP_THIN in args.steps or args.thin_once
    return [
        *([_messages_table(args), args.named_anchorages] if step1 else []),
        *([args.thinned_message_table, _segment_info_table(args), _segs_activity_table(args)]
          if STEP_VISITS in args.steps else []),
    ]


_EMPTY_OUTPUTS_WHY = (
    "A variant that writes state must start from empty tables: an incremental job reads "
    "its own state table and deletes from its own visits table before it appends "
    "(pipe-anchorages PR #184). Use another --suffix (or none), drop the tables, or pass "
    "--skip-pipelines to compare them as they are."
)


def require_empty_outputs(args: argparse.Namespace, suffix: str) -> None:
    """Refuse to run a variant that writes state when its tables already hold rows.

    The visits and state tables of every ``full-state`` and ``incremental``
    variant must start empty: the first incremental job takes "no state and no
    visits" as the first run of the history (``verify_prior_state_hook``), and
    rows of another run would be read as this run's history. That happens only
    when ``--suffix`` names an earlier run's tables: a generated suffix is new.

    Plain and ``full`` variants are not checked: they rebuild their table with
    WRITE_TRUNCATE and read none of their own rows, and the cross-version
    wrapper reruns them under fixed suffixes. The read is
    ``dit.bq.require_empty_tables`` (free metadata reads).
    """
    fqns = [
        fqn for variant in args.variants if variant.writes_state
        for fqn in (_visits_table(args, suffix, variant.tag),
                    _state_table(args, suffix, variant.tag))
    ]
    if fqns:
        dit_bq.require_empty_tables(fqns, why=_EMPTY_OUTPUTS_WHY, project=PROJECT)


#: How a dry run names a table whose suffix is not known yet.
_PLAN_SUFFIX = "<suffix>"


def _describe_job(variant: Variant, index: int, first: date, args: argparse.Namespace) -> str:
    """What a job of a variant writing state reads as state (for the plan)."""
    if not variant.writes_state:
        return ""
    if not variant.incremental:
        return "; full rebuild, writes the state of its last day"
    if index == 1:
        return "; empty state (its tables are empty), writes the state of its last day"
    return f"; reads the state of {first - timedelta(days=1)}, writes the state of its last day"


def describe_plan(args: argparse.Namespace) -> list[str]:
    """Every selected variant's jobs and the comparisons that follow, as lines.
    Pure. A plain variant's lines are those its mode had before the visits axis."""
    def jobs(variant: Variant) -> list[str]:
        slices = _slices_of(args, variant.mode)
        how = ("submitted at once, " if variant.mode == MODE_PARALLEL else "in order, ") + (
            f"{len(slices)} job(s) per step")
        head = (
            f"mode {variant.mode}: {how}" if variant.plain else
            f"variant {variant.label}: {how}; image {variant_images(args, variant)[0]}"
            + (f"; state {_state_table(args, _PLAN_SUFFIX, variant.tag)}"
               if variant.writes_state else "")
        )
        return [head] + [
            f"  {iteration}/{len(slices)} [{first}, {last}] "
            + " ".join(
                _make_job_name(args, step=step, mode=variant.tag, iteration=iteration,
                               total_iterations=len(slices))
                for step in args.steps
            )
            + _describe_job(variant, iteration, first, args)
            for iteration, (first, last) in enumerate(slices, start=1)
        ]

    lines: list[str] = []
    if STEP_THIN not in args.steps:
        if args.thin_once:
            job = _make_job_name(args, step=STEP_THIN, mode=INPUT_TAG,
                                 iteration=1, total_iterations=1)
            lines.append(
                f"input: {STEP_THIN} once over [{args.start}, {args.end}] on {args.image_tag} "
                f"into {_thinned_table(args, _PLAN_SUFFIX, INPUT_TAG)} ({job}), "
                f"read by every variant"
            )
        elif pins_thinned_input(args):
            lines.append(
                f"input: {args.thinned_message_table} pinned by copy over [{args.start}, "
                f"{args.end}] (role {THINNED_PIN_ROLE}"
                + (f", reusing the copy of {args.reuse_pin}" if args.reuse_pin else "")
                + "), read by every variant"
            )
        else:
            lines.append(f"input: {args.thinned_message_table}, read as given")
    sequential = [v for v in args.variants if v.mode in SEQUENTIAL_MODES]
    pairs = comparison_pairs([v.label for v in sequential], args.compare)
    keys = ",".join(COMPARE_KEYS_BY_STEP[_last_step(args)])
    lines += [line for variant in args.variants for line in jobs(variant)]
    lines += [f"compare {a} vs {b} on {keys}" for a, b in pairs]
    lines += [
        f"compare state {a} vs {b} on {','.join(STATE_COMPARE_KEYS)} "
        f"(as_of_date = {args.end})"
        for a, b in comparison_pairs([v.label for v in state_variants(args.variants)], args.compare)
    ]
    if MODE_PARALLEL in args.modes:
        declaration = pv_orchestration.ORCHESTRATION.step(_last_step(args))
        lines += [
            f"compare {MODE_BF} vs {MODE_PARALLEL} on {keys}, judged against the declaration: "
            f"{_last_step(args)} parallel slices {declaration.parallel_slices} "
            f"({declaration.status}, {declaration.source or 'no source'})",
            f"slices ({args.slices or DEFAULT_SLICES}): {dit_slices.describe(args.parallel_slices)}",
            describe_parallel_workers(
                slices_in_flight(args.parallel_slices, args.max_concurrent_slices),
                args.max_num_workers, **budget_lowered_cap(args),
            ),
        ]
    return lines


def _dry_run(args: argparse.Namespace) -> int:
    """Log the plan; create nothing (no commit, image, pin, job or comparison)."""
    logger.info("dry run: nothing is resolved or created")
    logger.info("experiment_id: %s; steps: %s; window (inclusive): %s -> %s; runner: %s",
                args.experiment_id, ",".join(args.steps), args.start, args.end, args.runner)
    if any(not v.plain for v in args.variants) or args.thin_once:
        jobs = sum(len(_slices_of(args, v.mode)) for v in args.variants) * len(args.steps)
        logger.info("%d variant(s), %d pipeline job(s)%s; compare: %s; tables named with %s",
                    len(args.variants), jobs + int(args.thin_once),
                    " (one of them --thin-once)" if args.thin_once else "",
                    args.compare, _PLAN_SUFFIX)
        for side in reversed(SIDES):
            for flag, image in _images_executed(args, side):
                logger.info("%s: %s", flag, image)
    for line in describe_plan(args):
        logger.info("%s", line)
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    repo_dir = os.getcwd()
    # No cloud call: image tags and, with --build-from-source, one local file.
    check_incremental_support(args, repo_dir)

    if args.dry_run:
        return _dry_run(args)

    # Resolve the committed ref, worker image, and per-run lineage context in
    # one shot via the shared workflow harness (no-dirty-tree policy + the
    # --suffix manual/cross-version escape hatch live in dit.workflow). Pass
    # `args.suffix or None` so a falsy suffix (the default None or an empty
    # string) routes through the auto-snapshot path -- matching this workflow's
    # historical truthy `if args.suffix:` check. resolve_digest=True (M5b):
    # the run cache keys on the worker-image digest, so we resolve it here.
    ctx = resolve_run_context(
        repo_dir=repo_dir,
        pipeline_name=PIPELINE_NAME,
        runner=args.runner,
        require_clean=args.require_clean,
        suffix=args.suffix or None,
        worker_image=args.worker_image,
        default_worker_image=DEFAULT_WORKER_IMAGE,
        # Run-cache wired in M5b: resolve the worker image to a content-
        # addressable digest so :tag retags invalidate the cache cleanly.
        # Falls back to the tag form on failure (cache misses, run still works).
        resolve_digest=True,
        # No auto-build for this workflow: a plain build cannot replace the
        # overlay default. Unreviewed code on a default image is refused.
        check_images=functools.partial(check_images, args),
    )
    if args.build_from_source and args.runner == "dataflow" and not args.skip_pipelines:
        logger.warning(
            "--build-from-source submits from a plain build of the working tree, without "
            "the temp-dataset overlay. Beam will try to create its own BigQuery staging "
            "dataset as %s; DIT's default service account may not. Prefer an overlay "
            "image of the commit as --image-tag (%s/build.sh).",
            args.service_account, OVERLAY_DIR,
        )
    args.run_context = ctx
    args.commit_sha = ctx.pipeline_commit
    args.unreviewed = ctx.unreviewed
    args.worker_image = ctx.worker_image
    args.worker_image_digest = ctx.worker_image_digest
    args.run_id = ctx.run_id
    # Read live, so record what the sources are now (None on a frozen cohort).
    args.source_versions = dit_cohorts.source_versions(_live_sources(args))

    # SOUNDNESS (Fix 1): the submitter image (args.image_tag, run by
    # dit_docker.run to build/submit the Beam graph) is a second code source
    # that determines output, alongside the worker image. For a published
    # submitter image (no --build-from-source) resolve it to a content-
    # addressable digest the same way resolve_run_context resolves the worker
    # image, so two different published submitter images don't collide on a
    # cache hit. build_from_source folds into pipeline_commit instead (the
    # image is built from the worktree) -- see _submitter_image_identity.
    if not args.build_from_source:
        try:
            args.submitter_image_digest = resolve_worker_image_to_digest(args.image_tag)
        except RuntimeError as e:
            logger.warning(
                "could not resolve submitter image %s to a digest (%s); the "
                "cache key falls back to the raw tag string for this run "
                "(tag-based, NOT digest-based -- a :tag retag won't invalidate "
                "the cache). Different tags still don't collide.",
                args.image_tag, e,
            )
            args.submitter_image_digest = args.image_tag

    suffix = _resolve_suffix(args)

    # Per-invocation lineage attributes, computed once and stashed on args so
    # every Dataflow job + BQ output table from this run shares them. See
    # the dit_run_id / dit_commit_sha / dit_worker_image_tag / dit_launched_by
    # labels in _dynamic_labels. run_id comes from the resolved RunContext;
    # the worker-image tag + launched-by are port-visits-specific label fields.
    args.worker_image_tag = _worker_image_tag(args.worker_image)
    args.launched_by = os.environ.get("USER", "unknown")

    logger.info("experiment_id: %s", args.experiment_id)
    logger.info("suffix: %s", suffix)
    logger.info("run_id: %s  commit_sha: %s  worker_image_tag: %s  launched_by: %s",
                args.run_id, args.commit_sha, args.worker_image_tag, args.launched_by)
    logger.info("steps: %s (comparing %s output on %s)", ",".join(args.steps),
                _last_step(args), ",".join(COMPARE_KEYS_BY_STEP[_last_step(args)]))
    if STEP_THIN in args.steps or args.thin_once:
        logger.info("source messages:     %s", _messages_table(args))
    if STEP_THIN not in args.steps:
        logger.info("thinned input:       %s", (
            f"port_events_<suffix>_{INPUT_TAG} (--thin-once)" if args.thin_once
            else f"{args.thinned_message_table}"
                 + (" (pinned by copy at run start)" if pins_thinned_input(args) else "")))
    if STEP_VISITS in args.steps:
        logger.info("source segment_info: %s", _segment_info_table(args))
        logger.info("source segs_activity: %s", _segs_activity_table(args))
    logger.info("date range (inclusive): %s -> %s, tail_days=%d", args.start, args.end, args.tail_days)
    logger.info("runner: %s", args.runner)
    if any(not v.plain for v in args.variants):
        logger.info("variants: %s (compare: %s)",
                    ", ".join(v.label for v in args.variants), args.compare)
    if not args.build_from_source:
        logger.info("submitter image: %s", args.image_tag)
    if args.runner == "dataflow":
        logger.info("worker image:    %s", args.worker_image)
    if args.base_image:
        logger.info("base image:      %s", args.base_image)
    log_worker_caps({"every job": args.worker_cap})
    if getattr(args, "vcpu_budget_plan", None) is not None:
        log_vcpu_budget({"every job": args.vcpu_budget_plan})
    # --thin-once runs step 1 too (once, on step 1's sizing).
    steps_run = [*([STEP_THIN] if args.thin_once else []), *args.steps]
    selected_sizings = {step: args.worker_sizings[step] for step in steps_run}
    log_worker_sizings(selected_sizings)
    if args.runner == "dataflow":
        log_production_sizing_hint(
            args.cli_worker_sizing, selected_sizings, _source_tables_read(args),
        )
        memory_hint = step1_memory_hint(args)
        if memory_hint:
            logger.warning(memory_hint)

    # Per-variant FQN to compare, by variant tag (a plain variant's tag is its
    # mode). Default to this run's freshly-suffixed output tables (the last
    # step's); the cache wrapper overwrites each with the cached FQN on a hit.
    # This default is also what the --skip-pipelines (compare-only) path uses:
    # the user pre-populated those tables, so we compare them directly without
    # consulting the cache.
    mode_fqns: dict[str, str] = {
        **{mode: _output_table(args, suffix, mode) for mode in SELECTABLE_MODES},
        **{v.tag: _output_table(args, suffix, v.tag) for v in args.variants},
    }
    if MODE_PARALLEL in args.modes:
        logger.info("%s slices (%s): %s", MODE_PARALLEL, args.slices or DEFAULT_SLICES,
                    dit_slices.describe(args.parallel_slices))
        logger.info("%s %s", MODE_PARALLEL, describe_parallel_workers(
            slices_in_flight(args.parallel_slices, args.max_concurrent_slices),
            args.max_num_workers, **budget_lowered_cap(args),
        ))
    parallel_failure: Optional[ParallelSlicesFailed] = None

    def run_variant(variant: Variant, fn) -> str:
        """The variant's table to compare. A failed parallel slice is recorded,
        not raised: it is an outcome judged against the declaration."""
        nonlocal parallel_failure
        try:
            return _run_with_cache(args, variant.mode, suffix, fn, variant=variant)
        except ParallelSlicesFailed as exc:
            parallel_failure = exc
            return mode_fqns[variant.tag]

    if not args.skip_pipelines:
        # Variants that write state start from empty tables; then step 2's
        # input, when no variant runs step 1 (--thin-once, or a pinned copy).
        require_empty_outputs(args, suffix)
        resolve_thinned_input(args, suffix)
        # Each variant flows through the run cache: an identical
        # (commit, worker-image digest, workflow-file sha1, params) tuple
        # reuses a prior run's visits table instead of re-submitting Dataflow
        # (plain variants only; see _run_with_cache). run_with_cache returns
        # the FQN to compare (cached on hit, fresh on miss).
        # --modes gates which variants actually run. Each is cached
        # independently, so a later run adding a mode reuses the earlier
        # modes' output tables rather than recomputing them.
        _execs_by_mode = {
            MODE_BF: execute_bf,
            MODE_BFD: execute_bfd,
            MODE_BFTRUNCATE: execute_bftruncate,
            MODE_PARALLEL: execute_parallel,
            MODE_BFDRERUN: execute_bfdrerun,
        }
        variant_execs = [
            (v, _execs_by_mode[v.mode] if v.plain
             else functools.partial(execute_variant, variant=v))
            for v in args.variants
        ]
        skipped = [m for m in SELECTABLE_MODES if m not in args.modes]
        if skipped:
            logger.info(
                "--modes: running %s; skipping %s",
                ",".join(v.label for v in args.variants), ",".join(skipped),
            )
        if args.parallel:
            with concurrent.futures.ThreadPoolExecutor(max_workers=len(variant_execs)) as pool:
                future_to_variant = {
                    pool.submit(run_variant, variant, fn): variant
                    for variant, fn in variant_execs
                }
                for fut in concurrent.futures.as_completed(future_to_variant):
                    mode_fqns[future_to_variant[fut].tag] = fut.result()
        else:
            for variant, fn in variant_execs:
                mode_fqns[variant.tag] = run_variant(variant, fn)

    judgement = (
        judge_parallel(args, mode_fqns, parallel_failure)
        if MODE_PARALLEL in args.modes and (parallel_failure or not args.skip_comparisons)
        else None
    )
    parallel_rc = judgement.exit_code if judgement else 0
    if args.skip_comparisons:
        return parallel_rc
    dit_cohorts.warn_if_sources_changed(getattr(args, "source_versions", None))
    sequential = [v.tag for v in args.variants if v.mode in SEQUENTIAL_MODES]
    sequential_rc = (
        compare_all(mode_fqns, sequential, keys=COMPARE_KEYS_BY_STEP[_last_step(args)],
                    compare=args.compare)
        if len(sequential) > 1 or MODE_PARALLEL not in args.modes else 0
    )
    state = compare_state(args, suffix)
    # A state difference or error fails the run too, but the summary keeps it
    # apart from the visits verdict (STATE_COMPARE_CAVEAT).
    state_rc = int(any(verdict != VERDICT_IDENTICAL for verdict in state.values()))
    if state or any(not v.plain for v in args.variants):
        summary = summarize_comparisons(
            visits_pairs=len(comparison_pairs(sequential, args.compare)),
            visits_rc=sequential_rc, state=state, end=args.end,
        )
        log = logger.warning if sequential_rc or state_rc else logger.info
        for line in summary:
            log("%s", line)
    return sequential_rc or state_rc or parallel_rc


if __name__ == "__main__":
    sys.exit(main())
