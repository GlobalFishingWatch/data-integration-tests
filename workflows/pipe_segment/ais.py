"""Mode equivalence integration test for pipe-segment's ``segment`` step (AIS staging).

Runs the segmenter over one date window in several shapes and asserts that
every shape writes the same ``messages_segmented``, ``fragments`` and
``segments`` tables. The segmenter keeps state from day to day (which segment
a day's fragments continue, and each segment's running counts), so "one job
over the window equals one job per day" is the comparison most likely to find
something.

Run in Cloud Build on the overlay images, 2026-11-24/25, all IDENTICAL: the
default run (2e57a93b), the PR #227 test with the v5.0.3 base (4bb84ec0),
short jobs on DirectRunner (967b1030) and ten days of production input
(56af531e, compared again as de4e5831). Results:
``workflows/pipe_segment/README.md``. What the docstrings say about
pipe-segment was read from its code at v5.0.3 (f4d39fe) and v5.1.0 (4ddde03),
with file and line; what is inferred is labelled.

The unit: (mode, segmenter)
---------------------------
A **mode** is how the window is cut into jobs. A **segmenter** is which of
pipe-segment's two segmenters each job runs. One (mode, segmenter) pair is a
*variant*: it has its own three output tables and its jobs run one after the
other.

Since 2026-12-10 the variants run side by side by default, one thread each
(``--no-parallel`` runs them one after the other). Only the variants: the jobs
of one variant still run in order, as the segmenter's state from day to day
requires, and no two variants share a table. Each line a variant's container
writes starts with the variant's label.

Workers: the vCPU budget (since 2026-12-10)
-------------------------------------------
Each job's worker cap comes from the run's vCPU budget (``--vcpu-budget``,
else ``DIT_VCPU_BUDGET``, else 400; ``dit.workflow`` section a3b): the
budget divided by the variants that hold a Dataflow job at once and by the
vCPUs per worker of the machine type. The default run's four variants side by
side on e2-standard-4 get 25 workers per job (100 workers, 400 vCPU at
once); ``--no-parallel`` gives one job at a time 100. ``--max-num-workers``
still wins, and ``DIT_MAX_NUM_WORKERS_CEILING`` still lowers the cap; a run
whose explicit cap exceeds the budget logs a plan warning. The cap it
replaces, a fixed 4, was sized for the 2020 cohort. On the staging datalake's
default window (500 vessels, about 421,000 messages a day on average) two
runs of 2026-12-10 measured it, both 9 of 9 IDENTICAL: with 6 workers per job
(Cloud Build 71f1a1fb) every worker was CPU-bound at 98 to 100 %, a backfill
job took about 131 minutes and the build 2 h 43 min; with 25 (e0f88d27, the
derived default) a backfill job took about 50 minutes and the build 1 h 25
min; memory stayed at about 3 to 4 of 16 GiB per worker at both sizes. By the
rough estimate below (``estimate_plan_hours``, fitted to those two runs,
counting at most 100 vCPU per job), the default run's jobs take about 1.2
hours side by side and about 4.1 one after the other; a build adds about 10
minutes. A cap is a ceiling: Dataflow's autoscaler decides how many workers a
job starts. With a machine type whose name states no vCPU count, the run is
refused unless ``--max-num-workers`` is given, or no job runs on Dataflow
(``--runner docker``, or every job on DirectRunner): then no cap is derived
and the plan warns.

The first failure stops the run: every variant checks the run's stop request
(``dit.runstate``) before each job, the failed variant sets it, and the others
submit no job after their current one. Then every variant's outcome is
reported (``raise_on_failures``: each failure and each stopped variant), the
run exits non-zero, and nothing is compared. ``dit run``'s SIGTERM handler
sets the same request before it cancels the run's Dataflow jobs, so a variant
between two jobs submits no new one (best effort: one that checked just before
may still submit); a Ctrl-C of the main thread sets it too. A stop never ends
a job that is running: ``cancel_run`` cancels Dataflow jobs only, so with
``--direct-runner-max-days`` a job running on DirectRunner in its container
finishes first, and the stop waits for it.

Modes (``--modes``):

* ``1_bf``: one job over ``[start, end]``. The reference shape.
* ``2_bfd``: one job over ``[start, end - tail_days]``, then one job per day
  for the last ``tail_days`` days. Mirrors a backfill followed by daily runs.
* ``3_bftruncate``: one job over ``[start, end]``, then the last ``tail_days``
  days rerun one by one, in order. Tests that rerunning days replaces them
  cleanly.
* ``4_daily``: every day of the window as its own job, in order. The
  strictest test of the chaining: every day boundary is a job boundary. It is
  a mode of its own, not ``--tail-days`` set to the window, because
  ``--tail-days`` applies to every mode of a run, and the test that needs
  "every day" also needs "backfill, then three days" in the same run. It is
  not in the default ``--modes``: on the default window (the staging
  datalake's, 2025-05-01 to 2026-07-31) it is 457 jobs, on staging-2020's
  January 31.

Segmenters (``--segmenter``, default ``incremental``):

* ``incremental``: pipe-segment's ``--incremental`` (v5.1.0, pipe-segment PR
  #227). Each job starts from the segments of the day before its date range
  (``pipeline.py`` lines 159 to 171 at v5.1.0). The AIS v3 DAG passes it since
  2026-11-20 (composer-dags-production PR #3145), which is why it is the
  default here. That is what the DAG is configured for; no production run was
  looked at.
* ``full-history``: pipe-segment's own default, what the AIS DAG passed until
  then and what the VMS v5 DAG, on v5.0.3, still does. Each job reads every
  fragment in its fragments table and matches them all again
  (``transform/full_history_segments.py`` lines 62 to 69 at v5.1.0;
  ``pipeline.py`` at v5.0.3).

``--modes`` entries are variants. A bare mode (``2_bfd``) takes every
segmenter of ``--segmenter``; a qualified one (``1_bf:full-history``) names
its own. So ``--segmenter full-history,incremental`` runs the cross product,
and a list of qualified entries runs exactly the pairs named. One flag holds
the unit, because the cross product is not always what a test needs: the
pipe-segment PR #227 test is five of the eight pairs (44 jobs on
staging-2020's January, where the cross product is 80).

The default ``--modes`` is ``1_bf:full-history,1_bf,2_bfd,3_bftruncate``:
with the default segmenter, the three incremental shapes and full history in
one job. Full history in one job is the reference because it carries no state
between jobs at all: every segment is matched from the window's fragments in
one pass. A run of incremental shapes alone would only show that incremental
agrees with itself. ``1_bf:incremental`` separates "the incremental matching
differs" from "the hand-over between jobs differs". Ten jobs on the default
window.

A third part of the unit: the side (``@base``)
----------------------------------------------
A ``--modes`` entry may end in ``@base``. That variant runs on
``--base-image``, an overlay image of an earlier pipe-segment version, as
submitter and worker image; every other variant runs on the run's own images
(the head). So one run can hold three sides of a change such as PR #227: the
base version, the head in the base's mode, and the head in its new mode::

    --modes 1_bf:full-history@base,1_bf:full-history,1_bf:incremental \\
    --base-image <v5.0.3 overlay>

Without the base, "full history equals incremental" is tested on the head
alone, and a change to code both segmenters share would go unseen. PR #227
touched such code (``pipeline.py``, ``transform/read_messages.py``,
``transform/create_segments.py``; ``git diff --stat v5.0.3 v5.1.0``).

* Both sides read the same pinned copy and get the same flags. Nothing is
  added or removed for the older version: a base variant in full history
  passes exactly what a head variant in full history passes. That is enough
  for v5.0.3 against v5.1.0, whose command lines differ only in the three
  flags ``incremental`` adds. A base whose command line differs in another
  way needs per-side adjustments, which this workflow does not have yet.
* A base variant has its own three tables (tag ``…_base``) and sorts first
  within its mode, so ``1_bf:full-history@base`` is the reference when it is
  selected.
* There is no default base image: the base is whichever version the test is
  about. ``@base`` without ``--base-image`` is refused, and so is
  ``--base-image`` without an ``@base`` entry, which would read as a compared
  base. ``--build-from-source`` is refused with ``@base``: the working tree is
  the head.
* ``incremental`` is checked per side (next section but one). A base older
  than v5.1.0 runs full history only.
* The schema definitions of the three tables are the same in both tags
  (``schemas/message_schema.py``, ``schemas/segment_schema.py`` and
  ``transform/fragment.py`` are not in ``git diff v5.0.3 v5.1.0``). Read from
  the code; no table was written.

What the workflow guarantees about the chain
--------------------------------------------
From the PR's notes and the code:

* **A variant's tables start empty and are read by that variant only.** Table
  names end in ``<suffix>_<variant>``, and a run refuses to start if one of
  them already holds rows. A full-history job reads its whole fragments table
  with no date bound (``transform/read_fragments.py`` lines 26 to 41: no
  condition when ``start_date`` is ``None``). Pointed at a table that already
  holds the window, it counts those fragments twice: the PR's author got
  doubled message counts that way.
* **Jobs of a variant are consecutive.** Every job after the first starts no
  later than the day after the last day written, and the last job ends on the
  window's last day (``check_chain``). An incremental job needs the segments
  of the day before its range and fails if they are missing while earlier
  fragments exist (``hooks.py``, ``verify_prior_segments_hook``); the first
  job, on empty tables, starts from an empty state.
* **A rerun rewrites only its date range** (``pipeline.py`` lines 196 to 212
  at v5.1.0 clear the range, then the job appends). So ``3_bftruncate``
  reruns the last days in order, through the end of the window.
* **Every day of the window has messages.** An incremental job fails
  otherwise (``hooks.py``, ``verify_messages_exist_hook``). Every day of the
  staging datalake's window has messages (DAY partitions, read 2026-12-10),
  and staging-2020's January's 31 days each hold 66,000 to 90,000 rows
  (partition metadata, 2026-11-20).

``--incremental`` needs an image that knows it
----------------------------------------------
pipe-segment's command line hands every flag it does not know to Beam
(``cli/main.py`` line 47, ``parse_known_args``; ``pipeline.py``,
``PipelineOptions(beam_args)``). So on an image older than v5.1.0,
``--incremental`` would not fail. Inferred, not run: the job would run the
full-history segmenter, and "incremental against full history" would compare
full history with itself and pass. The workflow therefore refuses
``incremental`` before any cloud call unless every image that runs an
incremental variant says it is v5.1.0 or later (per side: the head's images
for the head's variants, ``--base-image`` for the ``@base`` ones). It reads that from the image tag, which must
start with the pipe-segment version (the overlay's ``build.sh`` label, e.g.
``v5.1.0-4ddde03-temp-dataset-…``). A tag that names no version is refused
too; ``--assume-incremental-support`` overrides that for an image known to
hold the flag. With ``--build-from-source`` the submitter is the working
tree, and the check reads its ``segment`` command for the flag.

The default image knows the flag. The refusal is for an explicit older image,
e.g. the overlay of v5.0.3 to test the version the VMS DAG pins: such a run
must name full history for every entry (``--segmenter full-history``).

Comparison
----------
The three tables are compared between each variant and the reference, the first
selected (``--compare reference``, the default; ``--compare all-pairs`` compares
every pair) with ``dit.compare``, on the keys ``identity_match_key.py`` uses.
They are not equally telling:

* ``segments`` is the **discriminating** one. A row holds the ``seg_id`` a
  fragment was matched to and the segment's cumulative count, identities and
  destinations. Both come from earlier days: from the fragment history in the
  full-history segmenter, from the stored rows of the day before in the
  incremental one.
* ``messages_segmented`` discriminates on ``seg_id`` only: each message gets
  the ``seg_id`` of its fragment.
* ``fragments`` is a **weak** detector of chaining errors. A fragment is built
  from one vessel's messages of one day (``pipeline.py`` lines 326 to 336 at
  v5.1.0) and from no other day's state. It differs between variants only if
  fragmenting is not deterministic or a clear-and-append went wrong.

The array columns (``identities`` and ``destinations`` in ``fragments``; the
four ``daily_*`` and ``cumulative_*`` columns in ``segments``) are
``ARRAY<STRUCT<...>>`` of scalars (``schemas/segment_schema.py``,
``transform/fragment.py``). ``table-check`` compares such columns as
multisets, so the order of their elements does not count as a difference.

Any difference fails the run (exit 1), as in the other mode-equivalence
workflows.

Sources, images, cache
----------------------
* **Source.** ``normalized_messages`` is pinned by copy over the window
  before any job runs (``dit.bq.pin_source_into_experiment``, shared with
  ``identity_match_key.py``). Every job reads the copy.
* **No satellite timing offsets, ever** (owner decision, 2026-11-20). The
  statement and its reasons are in ``identity_match_key.py``'s module
  docstring and hold for this workflow unchanged: no job passes any of the
  four satellite flags, and there is no flag to ask for them.
* **Images.** pipe-segment has no option to name the dataset Beam stages
  query results in, and DIT's service account may not create one. The default
  ``--image-tag`` and ``--worker-image`` are therefore a DIT overlay of
  v5.1.0, the version the AIS v3 DAG is configured for
  (``docker/overlays/pipe-segment-temp-dataset/``; shared with
  ``identity_match_key.py``). The workflow hands the
  overlay its dataset through the ``DIT_BQ_TEMP_DATASET`` container variable.
  As for port visits, DIT never auto-builds an image for this workflow (a
  plain build has no overlay), and a run that would execute the default image
  on unreviewed code refuses to start (``check_images``).
* **Short jobs on DirectRunner** (``--direct-runner-max-days N``, off by
  default). A Dataflow job spends about two minutes starting workers and two
  stopping them; a one-day job of the staging cohort does about a minute of
  work (measured on build 4bb84ec0, 2026-11-24). With the flag, every job of
  N days or fewer runs on DirectRunner inside the container, and longer jobs
  stay on Dataflow. Set by hand: DIT does not judge when the runners agree.
  The comparison checks it whenever a short job's variant is compared with a
  reference on Dataflow. Ran inside Cloud Build on 2026-11-24 (build
  967b1030): three one-day jobs on DirectRunner, about 1.5 minutes each,
  identical to a Dataflow reference on all three tables. Not tested: memory
  on the build machine when the variants, side by side (the default), run
  many such jobs at once.
* **No run cache.** A variant writes three comparison tables and the cache
  hands back one, so every run recomputes what it selects.

``--dry-run`` reports the pin estimate, the planned jobs and the comparisons,
and creates nothing.

Dates: ``--start`` and ``--end`` are inclusive, like pipe-segment's
``--date_range``.

Example (the default: full history in one job against three incremental
shapes, on the staging datalake over 2025-05-01 to 2026-07-31, 10 jobs, the
four variants side by side; the default cohort until 2026-12-10 was
staging-2020, January 2020, and the variants ran one after the other unless
``--parallel`` was given)::

    dit run workflows/pipe_segment/ais.py --experiment-id segment-modes

Example (the pipe-segment PR #227 test, 44 jobs on staging-2020's January;
``4_daily`` makes it 457 jobs per variant on the datalake's window; see
RUN_INSTRUCTIONS.md)::

    dit run workflows/pipe_segment/ais.py --experiment-id pr227 --cohort staging-2020 \\
        --modes 1_bf:full-history,2_bfd:full-history,2_bfd,3_bftruncate,4_daily

Example (the same test with the base version as a sixth variant and the
reference, 45 jobs)::

    dit run workflows/pipe_segment/ais.py --experiment-id pr227 \\
        --cohort staging-2020 \\
        --modes 1_bf:full-history@base,1_bf:full-history,2_bfd:full-history,2_bfd,3_bftruncate,4_daily \\
        --base-image <v5.0.3 overlay>

Example (the version the VMS DAG pins, which has no incremental segmenter)::

    dit run workflows/pipe_segment/ais.py --experiment-id segment-v503 \\
        --segmenter full-history --modes 1_bf,2_bfd,3_bftruncate \\
        --image-tag <v5.0.3 overlay> --worker-image <v5.0.3 overlay>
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
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path

# Not used here since nonempty_tables moved to dit.bq; kept so that
# `ais.bigquery` stays the module the tests patch.
from google.cloud import bigquery  # noqa: F401

from dit import adjust
from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import runstate
from dit import slices as dit_slices
from dit import workflow as dit_workflow
from dit.job_names import make_job_name
from dit.runners import docker as dit_docker
from dit.snapshot import resolve_pipeline_commit
from dit.workflow import (
    add_dataset_args,
    add_direct_runner_max_days_arg,
    check_direct_runner_max_days,
    add_experiment_id_arg,
    add_max_num_workers_arg,
    add_modes_arg,
    add_vcpu_budget_arg,
    add_worker_sizing_args,
    describe_vcpu_budget,
    log_production_sizing_hint,
    log_worker_caps,
    log_worker_sizings,
    parse_choice_list,
    resolve_run_context,
    resolve_worker_sizing,
    runner_for_days,
    worker_cap_from_budget,
    worker_sizing_from_args,
)
from workflows.pipe_segment import adjustments
from workflows.pipe_segment import identity_match_key as imk

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Constants / defaults
# --------------------------------------------------------------------------

PIPELINE_NAME = imk.PIPELINE_NAME
PROJECT = imk.PROJECT

#: The one pipe-segment command this workflow runs; also its Dataflow job-name
#: step and its ``step`` label.
STEP = "segment"

MODE_BF = "1_bf"
MODE_BFD = "2_bfd"
MODE_BFTRUNCATE = "3_bftruncate"
MODE_DAILY = "4_daily"

#: Modes selectable via --modes, in canonical order.
SELECTABLE_MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_DAILY)

SEGMENTER_FULL_HISTORY = "full-history"
SEGMENTER_INCREMENTAL = "incremental"

#: Segmenters selectable via --segmenter, in canonical order: full history
#: first, so that the reference variant sorts first.
SEGMENTERS = (SEGMENTER_FULL_HISTORY, SEGMENTER_INCREMENTAL)

#: The segmenter of a ``--modes`` entry that names none: the one the AIS v3
#: DAG's ``segment`` task passes. Its rendered snapshot (core_ais_v3 of
#: composer-dags-production at e4cb29361, read 2026-11-20) has
#: ``--incremental`` since that repository's PR #3145, merged the same day.
#: The VMS v5 DAG's task passes none. This is the DAGs' configuration, not a
#: record of what a production run did.
DEFAULT_SEGMENTER = SEGMENTER_INCREMENTAL

#: What a run without --modes executes: full history in one job, the
#: reference, and the three cheap shapes with the default segmenter. With the
#: default segmenter that is four variants and ten jobs on any window of four
#: days or more. ``4_daily`` is one job per day (457 on the staging datalake's
#: window, 31 on staging-2020's January), so it is opt-in.
DEFAULT_MODES = (
    f"{MODE_BF}:{SEGMENTER_FULL_HISTORY}", MODE_BF, MODE_BFD, MODE_BFTRUNCATE,
)

#: Which code a variant runs on. ``head`` is the run's own images
#: (``--image-tag``, ``--worker-image``); ``base`` is ``--base-image``, an
#: earlier pipe-segment version to compare against. A ``--modes`` entry ends in
#: ``@base`` to run on the base image.
SIDE_HEAD = "head"
SIDE_BASE = "base"

#: Sides in canonical order: base first, so that a base variant, when one is
#: selected, sorts first within its mode and can be the reference.
SIDES = (SIDE_BASE, SIDE_HEAD)

SIDE_SEPARATOR = "@"

#: Each segmenter's short form in table names, job names and compose project
#: names, where ``-`` and ``:`` are not safe everywhere.
_SEGMENTER_TAGS = {SEGMENTER_FULL_HISTORY: "full", SEGMENTER_INCREMENTAL: "inc"}

#: The first pipe-segment version whose ``segment`` command knows
#: ``--incremental`` (pipe-segment PR #227, released as v5.1.0). Shared with
#: the cross-version workflow's declared adjustment.
INCREMENTAL_SINCE = adjustments.INCREMENTAL_SINCE

#: The dates on staging-2020 (any other cohort defaults to its window):
#: January 2020, 363 MB to pin (dry run, 2026-11-20), and each of its 31 days
#: has rows (66,000 to 90,000; partition metadata, same day). The cohort's
#: name carries its snapshot date; its data is 2020.
DEFAULT_START = "2020-01-01"   # inclusive
DEFAULT_END = "2020-01-31"     # inclusive
DEFAULT_TAIL_DAYS = 3

#: --cohort (dit.cohorts). The staging datalake's normalized messages are the
#: table its DAG gives pipe-segment v6.1.1; v5.1.0's read fits them (it keeps
#: 20 named fields; the datalake has class_b_cs_flag where the 2020 cohort has
#: shard_date, neither read; dry runs 2026-12-09). Pinned by copy either way.
#: Every day of its window has messages (DAY partitions, read 2026-12-10), so
#: the incremental segmenter finds every day. The default since 2026-12-10,
#: after a run on it passed (Cloud Build fd41ed7b, 2026-12-09, over June 2026:
#: nine comparisons IDENTICAL).
DEFAULT_COHORT = dit_cohorts.STAGING_DATALAKE.name
COHORT_SOURCES: dict[str, dit_cohorts.RoleSpec] = {
    "source_normalized_table": dit_cohorts.ROLE_NORMALIZED_MESSAGES,
}

#: The Dataflow worker cap per job has no fixed default since 2026-12-10
#: (owner decision): it is derived from the run's vCPU budget
#: (``--vcpu-budget``, default ``dit.workflow.DEFAULT_VCPU_BUDGET``, 400),
#: as budget // (variants with a Dataflow job running at once x vCPUs per
#: worker) (``dit.workflow.worker_cap_from_budget``). The default run's four
#: variants side by side on e2-standard-4 get 25 workers per job, 100 with
#: ``--no-parallel``. The fixed default of 4 it replaces was sized for the
#: staging cohort (142 vessels, about 75,000 messages a day); the staging
#: datalake has 500 vessels and, over its default window, about 421,000
#: messages a day on average. A run of 2026-12-10 on it (Cloud Build 71f1a1fb,
#: 6 workers per job) held every worker at 98 to 100 % CPU, evenly spread; the
#: same run with 25 (e0f88d27) took 1 h 25 min where it took 2 h 43 min, with
#: about 3 to 4 of 16 GiB of memory per worker at both sizes. The AIS DAG caps
#: its segment task at 50 (``identity_match_key.STEP_MAX_NUM_WORKERS``);
#: ``--no-parallel``'s 100 is above that, kept by the owner's decision of
#: 2026-12-10.

#: Whether the variants run side by side (``--parallel``, the default since
#: 2026-12-10) or one after the other (``--no-parallel``). On the staging
#: datalake's default window the default run takes about 1.2 hours side by side
#: (25 workers per job) and about 4.1 one after the other (100 workers per job,
#: estimated as if at 100 vCPU) by the rough estimate (``estimate_plan_hours``).
#: The jobs of one variant always run in order.
DEFAULT_PARALLEL = True

#: Worker sizing, mirroring production's segment task (owner rule,
#: 2026-10-23); shared with ``identity_match_key.py``.
STEP_WORKER_SIZING = {STEP: imk.STEP_WORKER_SIZING[STEP]}

#: The pipe-segment version the default image holds, the overlay directory and
#: the default overlay image (built 2026-11-24): one definition for both
#: pipe-segment workflows, in ``identity_match_key.py``, which holds the
#: citations. ``composer_drift.py`` compares the version with the image tag of
#: the DAG's task.
DEFAULT_PIPELINE_VERSION = imk.DEFAULT_PIPELINE_VERSION
OVERLAY_DIR = imk.OVERLAY_DIR
DEFAULT_OVERLAY_IMAGE = imk.DEFAULT_OVERLAY_IMAGE

#: Submitter image: ``docker run`` builds and submits the Beam graph in it. The
#: overlay sets the staging dataset at pipeline construction, so the submitter
#: must be an overlay image.
DEFAULT_IMAGE_TAG = DEFAULT_OVERLAY_IMAGE

#: Dataflow worker image (``--sdk_container_image``): the workers run the
#: transforms the submitter pickled, so it must hold the same code.
DEFAULT_WORKER_IMAGE = DEFAULT_OVERLAY_IMAGE

#: Container variable the overlay patch reads, and the default dataset it
#: names (see OVERLAY_DIR); shared with ``identity_match_key.py``.
TEMP_DATASET_ENV = imk.TEMP_DATASET_ENV
DEFAULT_BQ_TEMP_DATASET = imk.DEFAULT_BQ_TEMP_DATASET

#: pipe-segment's ``--runner`` value for each of this workflow's runners.
_BEAM_RUNNER = {"dataflow": "dataflow", "docker": "DirectRunner"}

#: The tables a variant writes, in the order they are compared, each with what
#: a difference in it means. ``segments`` first: it is the discriminating one.
COMPARED_TABLES = (
    ("segments",
     "DISCRIMINATING: seg_id carried from day to day, cumulative counts and identities"),
    ("messages_segmented",
     "discriminating for seg_id only: each message carries its fragment's seg_id"),
    ("fragments",
     "weak: built per vessel and day, no state from other days; differs only on "
     "nondeterminism or a broken clear-and-append"),
)
assert {name for name, _ in COMPARED_TABLES} == set(imk.SEGMENT_OUTPUT_TABLES)

COMPARE_VIEW_SUFFIX = ""


# --------------------------------------------------------------------------
# Variants: (mode, segmenter, side)
# --------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Variant:
    """One way to run the window: how it is cut into jobs, which segmenter
    each job runs, and on which code. The unit that is run and compared."""

    mode: str
    segmenter: str
    side: str = SIDE_HEAD

    @property
    def label(self) -> str:
        """As typed in ``--modes`` and shown in logs: ``2_bfd:incremental``,
        ``1_bf:full-history@base``."""
        own = f"{self.mode}:{self.segmenter}"
        return own if self.side == SIDE_HEAD else f"{own}{SIDE_SEPARATOR}{self.side}"

    @property
    def tag(self) -> str:
        """Safe for table names, job names and labels: ``2_bfd_inc``,
        ``1_bf_full_base``."""
        own = f"{self.mode}_{_SEGMENTER_TAGS[self.segmenter]}"
        return own if self.side == SIDE_HEAD else f"{own}_{self.side}"


#: Every variant, in canonical order: by mode, then by side (base first), then
#: by segmenter. The first selected one is the reference:
#: ``1_bf:full-history@base`` when selected, else ``1_bf:full-history``.
ALL_VARIANTS = tuple(
    Variant(mode, segmenter, side)
    for mode in SELECTABLE_MODES for side in SIDES for segmenter in SEGMENTERS
)


def _split_entry(entry: str) -> tuple[str, str | None, str]:
    """One ``--modes`` entry, ``mode[:segmenter][@side]``, as
    ``(mode, segmenter or None, side)``. Nothing is validated here."""
    own, at, side = entry.partition(SIDE_SEPARATOR)
    mode, colon, segmenter = own.partition(":")
    return (
        mode.strip(),
        segmenter.strip() if colon else None,
        side.strip() if at else SIDE_HEAD,
    )


def parse_variants(raw_modes: str, raw_segmenters: str) -> list[Variant]:
    """The variants ``--modes`` and ``--segmenter`` select, in canonical order.

    A bare mode takes every segmenter of ``raw_segmenters``; ``mode:segmenter``
    names its own. Either form may end in ``@base`` to run on ``--base-image``.
    Duplicates collapse. An unknown or empty selection raises ``SystemExit``
    naming the valid choices, before any cloud call: a typo that ran nothing
    would read as a passing run.
    """
    segmenters = parse_choice_list(
        raw_segmenters, choices=SEGMENTERS, flag="--segmenter", noun="segmenter",
    )
    entries = [entry.strip() for entry in raw_modes.split(",") if entry.strip()]
    parts = [_split_entry(entry) for entry in entries]
    valid = (
        f"valid modes: {','.join(SELECTABLE_MODES)}, each optionally followed by "
        f"':' and one of {','.join(SEGMENTERS)}, and then optionally by "
        f"'{SIDE_SEPARATOR}{SIDE_BASE}' to run on --base-image"
    )
    if not parts:
        raise SystemExit(f"error: --modes must name at least one mode; {valid}")
    # Reported as typed, so the message echoes the command line.
    unknown = [
        entry for entry, (mode, own, side) in zip(entries, parts, strict=True)
        if mode not in SELECTABLE_MODES
        or (own is not None and own not in SEGMENTERS)
        or side not in SIDES
    ]
    if unknown:
        raise SystemExit(f"error: unknown mode(s) {','.join(unknown)}; {valid}")
    selected = {
        Variant(mode, segmenter, side)
        for mode, own, side in parts
        for segmenter in (segmenters if own is None else [own])
    }
    return [variant for variant in ALL_VARIANTS if variant in selected]


# --------------------------------------------------------------------------
# The plan: which jobs a variant runs, over which days
# --------------------------------------------------------------------------

Slice = dit_slices.Slice  # first and last day of one job, both included

#: Every day from ``first`` to ``last``, both included (``dit.slices.days``).
_days = dit_slices.days


def plan_slices(mode: str, start: date, end: date, tail_days: int) -> tuple[Slice, ...]:
    """The date range of each job of ``mode`` over ``[start, end]``, in run order. Pure.

    The daily slices come from ``dit.slices.by_day``, the generator port
    visits' ``--slices day`` uses too."""
    tail = dit_slices.by_day(end - timedelta(days=tail_days - 1), end)
    if mode == MODE_BF:
        return ((start, end),)
    if mode == MODE_BFD:
        return ((start, end - timedelta(days=tail_days)), *tail)
    if mode == MODE_BFTRUNCATE:
        return ((start, end), *tail)
    if mode == MODE_DAILY:
        return dit_slices.by_day(start, end)
    raise ValueError(f"unknown mode {mode!r}")


#: Raise ``ValueError`` unless the jobs can run in this order on tables that
#: start empty and end up holding ``[start, end]``: the incremental segmenter
#: reads the segments of the day before a job's range, the full-history one
#: the fragments up to it (``dit.slices.check_chain``, lifted from here on
#: 2026-12-02 when port visits' incremental mode became a second consumer).
check_chain = dit_slices.check_chain


@dataclasses.dataclass(frozen=True)
class Job:
    """One ``segment`` invocation of a variant: its place in the variant's
    run order and its inclusive date range."""

    variant: Variant
    iteration: int
    total: int
    start: date
    end: date

    @property
    def first(self) -> bool:
        """The variant's first job: its tables are empty."""
        return self.iteration == 1

    @property
    def days(self) -> int:
        """Days the job covers, both ends included."""
        return (self.end - self.start).days + 1


def plan_jobs(variant: Variant, start: date, end: date, tail_days: int) -> tuple[Job, ...]:
    """The jobs of ``variant`` over ``[start, end]``, in run order. Pure.
    ``ValueError`` if they would not chain (``check_chain``)."""
    slices = plan_slices(variant.mode, start, end, tail_days)
    check_chain(slices, start=start, end=end)
    return tuple(
        Job(variant, iteration, len(slices), first, last)
        for iteration, (first, last) in enumerate(slices, start=1)
    )


def _plans(args: argparse.Namespace) -> dict[Variant, tuple[Job, ...]]:
    """Every selected variant's jobs."""
    start, end = args.date_range
    return {v: plan_jobs(v, start, end, args.tail_days) for v in args.variants}


# --------------------------------------------------------------------------
# The size of a plan: job counts, a rough duration, warnings
# --------------------------------------------------------------------------

#: Rough duration of one Dataflow job, for the plan's log and warnings only:
#:
#:     minutes = ESTIMATE_DATAFLOW_JOB_MINUTES + days * (
#:         ESTIMATE_UNSCALED_MINUTES_PER_DAY
#:         + ESTIMATE_SCALED_MINUTES_PER_DAY * ESTIMATE_REFERENCE_VCPUS / job vCPUs)
#:
#: Fitted (least squares over their 20 Dataflow jobs) to the two runs of
#: 2026-12-10 on the staging datalake's default window (2025-05-01 to
#: 2026-07-31, 457 days, 192,421,113 normalized messages: 421,054 a day on
#: average, by the partition metadata read 2026-12-10), default modes, four
#: variants side by side, e2-standard-4:
#: Cloud Build 71f1a1fb with 6 workers per job (24 vCPU) and e0f88d27 with 25
#: (100 vCPU). Backfill jobs took 129.2 to 134.3 minutes at 24 vCPU and 44.9
#: to 51.7 at 100; one-day jobs 7.7 to 10.5 at either size. So:
#:
#: * about 8 minutes per job do not depend on its days (worker start-up and
#:   shutdown; the one-day jobs);
#: * about 0.034 minutes per day do not scale with vCPUs (the BigQuery export
#:   at the start, the load jobs at the end, the shuffle): a backfill job sped
#:   up 2.6 to 2.9 times for 4.2 times the vCPUs;
#: * about 0.355 minutes per day at 16 vCPU scale with 16 / job vCPUs (the
#:   workers were CPU-bound at 98 to 100 % throughout at 6 workers).
#:
#: The per-day cost tracks the number of messages a day: the June 2026 run
#: (fd41ed7b, cap 4, 16 vCPU), on days of about 570,000 to 730,000 messages
#: (average about 650,000, 1.55 times this window's average day; partition
#: metadata of the normalized messages, read 2026-12-10), took about 0.65
#: minutes per day, against 0.39 here (0.034 + 0.355). So the
#: estimate is low for denser input (production's normalized messages are
#: about 14 times denser per day) and high for thinner (the 2020 cohort).
#:
#: The fit rests on two vCPU sizes (24 and 100 per job) and two job lengths (1
#: and 454 to 457 days). Below 24 vCPU (e.g. a cap of 4: about 3.5 h for the
#: default run side by side, about 13 h with --no-parallel) and for
#: DirectRunner's per-day cost, the estimate assumes the scaled part grows as
#: 1 / vCPU; neither is measured.
ESTIMATE_DATAFLOW_JOB_MINUTES = 8.0
ESTIMATE_UNSCALED_MINUTES_PER_DAY = 0.034
ESTIMATE_SCALED_MINUTES_PER_DAY = 0.355

#: The vCPUs ``ESTIMATE_SCALED_MINUTES_PER_DAY`` is stated at: 4 workers of
#: e2-standard-4. A job's scaled part is that times 16 / its vCPUs.
ESTIMATE_REFERENCE_VCPUS = 16

#: One DirectRunner job (``--direct-runner-max-days``): about 1.5 minutes of
#: start and stop (a one-day job of the 2020 cohort, build 967b1030), plus the
#: per-day cost at the reference 16 vCPU (not measured beyond one day).
ESTIMATE_DIRECT_JOB_MINUTES = 1.5

#: The most vCPUs per job the scaling counts: 100, the largest size measured
#: (Cloud Build e0f88d27: 25 workers of e2-standard-4, the default run's). A
#: job above it (a large explicit cap, or --no-parallel's 100 workers) is
#: estimated as if at 100 vCPU: no run has measured a speed-up beyond that,
#: and without a floor a large cap would drive the estimate to the fixed 8
#: minutes and silence the timeout warning.
ESTIMATE_MAX_VCPUS = 100

#: Cloud Build's timeout for a DIT run (``cloudbuild-dit.yaml``, 86400 s).
CLOUD_BUILD_TIMEOUT_HOURS = 24
#: The plan warns when its rough duration reaches this share of the timeout.
TIMEOUT_WARNING_SHARE = 0.5
#: The plan warns when a variant has more jobs than this (``4_daily`` over the
#: staging datalake's 457-day window has 457).
LARGE_VARIANT_JOBS = 100


def estimate_job_minutes(runner: str, days: int, job_vcpus: int | None = None) -> float:
    """Rough minutes of one job of ``days`` days on ``runner``. On Dataflow
    with ``job_vcpus`` (the job's cap x vCPUs per worker) the scaled per-day
    part is multiplied by ``ESTIMATE_REFERENCE_VCPUS / min(job_vcpus,
    ESTIMATE_MAX_VCPUS)``; without it, it is taken at the reference 16 vCPU.
    On DirectRunner both per-day parts are taken at the reference. Pure."""
    if runner == "docker":
        return ESTIMATE_DIRECT_JOB_MINUTES + days * (
            ESTIMATE_UNSCALED_MINUTES_PER_DAY + ESTIMATE_SCALED_MINUTES_PER_DAY
        )
    scale = (
        ESTIMATE_REFERENCE_VCPUS / min(job_vcpus, ESTIMATE_MAX_VCPUS) if job_vcpus else 1.0
    )
    return ESTIMATE_DATAFLOW_JOB_MINUTES + days * (
        ESTIMATE_UNSCALED_MINUTES_PER_DAY + ESTIMATE_SCALED_MINUTES_PER_DAY * scale
    )


def job_vcpus(args: argparse.Namespace) -> int | None:
    """vCPUs one Dataflow job may use: its cap x vCPUs per worker, or ``None``
    when either is unknown. Pure."""
    plan = getattr(args, "vcpu_budget_plan", None)
    vcpus = plan.vcpus_per_worker if plan is not None else None
    if vcpus is None or args.max_num_workers is None:
        return None
    return args.max_num_workers * vcpus


def estimate_plan_hours(
    args: argparse.Namespace, plans: dict[Variant, tuple[Job, ...]],
) -> float:
    """Rough hours of the run's jobs: a variant's jobs run one after the other.
    The variants run side by side by default (then the longest variant counts),
    one after the other with ``--no-parallel`` (then they add up). Each
    Dataflow job's per-day part scales with its cap's vCPUs
    (``estimate_job_minutes``). Comparisons and the pin are left out. Pure."""
    vcpus = job_vcpus(args)
    per_variant = [
        sum(estimate_job_minutes(job_runner(args, job), job.days, vcpus) for job in jobs) / 60
        for jobs in plans.values()
    ]
    if not per_variant:
        return 0.0
    return max(per_variant) if args.parallel else sum(per_variant)


def describe_concurrency(args: argparse.Namespace) -> str:
    """How the variants run, as the plan's log and warnings name it. Pure."""
    if args.parallel:
        return "with the variants side by side (the default)"
    return "with the variants one after the other (--no-parallel)"


def dataflow_jobs_at_once(args: argparse.Namespace, plans: dict[Variant, tuple[Job, ...]]) -> int:
    """The most Dataflow jobs the run holds at once: one per variant with a
    Dataflow job when the variants run side by side, at most one when they run
    one after the other. A variant whose jobs all run on DirectRunner holds
    none. What the vCPU budget is divided by. Pure."""
    on_dataflow = sum(
        any(job_runner(args, job) == dit_workflow.RUNNER_DATAFLOW for job in jobs)
        for jobs in plans.values()
    )
    return on_dataflow if args.parallel else min(on_dataflow, 1)


def peak_dataflow_workers(args: argparse.Namespace, plans: dict[Variant, tuple[Job, ...]]) -> int:
    """The most Dataflow workers the run's jobs may hold at once: the worker cap
    times the Dataflow jobs at once (``dataflow_jobs_at_once``). Pure."""
    jobs = dataflow_jobs_at_once(args, plans)
    return args.max_num_workers * jobs if jobs else 0


#: vCPUs per worker read from a machine type's name (``dit.workflow``; moved
#: there on 2026-12-10 for the vCPU budget). Raises ``ValueError`` for a name
#: that states none.
machine_vcpus = dit_workflow.machine_vcpus


def describe_peak_workers(
    args: argparse.Namespace, plans: dict[Variant, tuple[Job, ...]],
) -> str:
    """The plan log's line on the Dataflow workers at once, with their vCPUs
    when the segment step's machine type names them, and the vCPU budget. Pure."""
    peak = peak_dataflow_workers(args, plans)
    how = "one job per variant side by side" if args.parallel else "one job at a time"
    cap = args.worker_cap
    shown = "unset" if cap.workers is None else cap.workers
    line = (f"Dataflow workers at once: up to {peak} ({how}, each job capped at "
            f"{shown}, {_CAP_ORIGINS.get(cap.source, cap.source)})")
    machine = args.worker_sizings[STEP].machine_type
    try:
        vcpus = machine_vcpus(machine)
    except ValueError:
        vcpus = None
    if peak and vcpus:
        line += f"; {machine}: up to {peak * vcpus} vCPU"
        plan = getattr(args, "vcpu_budget_plan", None)
        if plan is not None:
            line += f" of a budget of {plan.budget}"
    return line


#: Where a job's cap came from, as the plan log says it.
_CAP_ORIGINS = {
    dit_workflow.CAP_FROM_BUDGET: "from the vCPU budget",
    dit_workflow.CAP_FROM_CLI: "from --max-num-workers",
    dit_workflow.CAP_FROM_CEILING: f"from ${dit_workflow.MAX_NUM_WORKERS_CEILING_ENV}",
    dit_workflow.CAP_FROM_DEFAULT: "the default",
}


def plan_warnings(args: argparse.Namespace, plans: dict[Variant, tuple[Job, ...]]) -> list[str]:
    """Warnings about the size of the plan: a variant with more than
    ``LARGE_VARIANT_JOBS`` jobs, a rough duration that could approach Cloud
    Build's timeout, and Dataflow jobs that together may exceed the vCPU
    budget (``dit.workflow.vcpu_budget_warning``). Each names what narrows the
    run. Pure."""
    start, end = args.date_range
    days = (end - start).days + 1
    warnings = [
        f"variant {variant.label} has {len(jobs)} jobs ({variant.mode} over the window's "
        f"{days} days): narrow the window with --start/--end, or leave {variant.mode} out "
        f"of --modes"
        for variant, jobs in plans.items()
        if len(jobs) > LARGE_VARIANT_JOBS
    ]
    hours = estimate_plan_hours(args, plans)
    if hours >= CLOUD_BUILD_TIMEOUT_HOURS * TIMEOUT_WARNING_SHARE:
        fixes = (
            "narrow the window with --start/--end, or select fewer variants with --modes"
            if args.parallel else
            "drop --no-parallel, narrow the window with --start/--end, or select fewer "
            "variants with --modes"
        )
        warnings.append(
            f"the plan's rough duration, about {hours:.0f} h {describe_concurrency(args)}, "
            f"could approach Cloud Build's {CLOUD_BUILD_TIMEOUT_HOURS} h timeout: {fixes}"
        )
    plan = getattr(args, "vcpu_budget_plan", None)
    budget_warning = dit_workflow.vcpu_budget_warning(plan) if plan is not None else None
    if budget_warning is not None:
        warnings.append(budget_warning)
    return warnings


# --------------------------------------------------------------------------
# Names
# --------------------------------------------------------------------------

def _resolve_suffix(args: argparse.Namespace) -> str:
    """``<experiment_id>_<commit>_<uuid>``, or ``--suffix`` as given."""
    if args.suffix:
        return args.suffix
    return f"{args.experiment_id}_{args.commit_sha}_{uuid.uuid4().hex[:6]}"


def _table(args: argparse.Namespace, table: str, suffix: str, variant: Variant) -> str:
    """FQN of one of ``variant``'s output tables:
    ``<project>.<dataset>.<table>_<suffix>_<variant tag>``."""
    return imk._output_prefix(
        table, dest_dataset=args.dest_dataset, suffix=f"{suffix}_{variant.tag}",
    )


def _tables(args: argparse.Namespace, suffix: str, variant: Variant) -> dict[str, str]:
    """``variant``'s three output tables, by table name."""
    return {table: _table(args, table, suffix, variant) for table in imk.SEGMENT_OUTPUT_TABLES}


def _job_name(experiment_id: str, job: Job) -> str:
    """``dit-pipe-segment-segment-<experiment>-<variant>-<N>-<M>``; the
    experiment id is shortened when the name would pass 63 characters."""
    return make_job_name(
        repo=PIPELINE_NAME, step=STEP, experiment_id=experiment_id,
        mode=job.variant.tag, iteration=job.iteration, total_iterations=job.total,
    )


def _labels(args: argparse.Namespace, job: Job) -> list[str]:
    """``--labels`` of one job. pipe-segment requires them on every runner
    (``identity_match_key._step_labels``) and puts them on the tables it
    creates, its query jobs and the Dataflow job. No value may hold ``=``:
    pipe-segment splits each entry on it.

    ``dit_run_id`` is what ``make dit-cancel`` and the SIGTERM trap of
    ``dit run`` find a run's Dataflow jobs by.
    """
    variant = job.variant
    return [
        "--labels=environment=develop",
        "--labels=resource_creator=dit",
        f"--labels=step={STEP}",
        f"--labels=experiment_id={imk._safe_label_value(args.experiment_id)}",
        "--labels=dit_workflow=pipe_segment_ais",
        f"--labels=dit_mode={variant.mode}",
        f"--labels=dit_segmenter={variant.segmenter}",
        f"--labels=dit_side={variant.side}",
        f"--labels=dit_iteration={job.iteration}",
        f"--labels=dit_total_iterations={job.total}",
        f"--labels=dit_slice_start={job.start.isoformat()}",
        f"--labels=dit_slice_end={job.end.isoformat()}",
        f"--labels=dit_run_id={imk._safe_label_value(args.run_id)}",
        f"--labels=dit_commit_sha={imk._safe_label_value(args.commit_sha)}",
    ]


# --------------------------------------------------------------------------
# argv of one job
# --------------------------------------------------------------------------

def _segmenter_flags(args: argparse.Namespace, suffix: str, variant: Variant) -> list[str]:
    """The flags that select the segmenter. None for full history, which is
    pipe-segment's default.

    ``--in_segments_table`` and ``--in_fragments_table`` name the variant's
    own tables. Those are pipe-segment's defaults too (``pipeline.py`` lines
    137 to 149 at v5.1.0); they are passed so the argv says where the state
    comes from, and so a change of default upstream cannot move it.
    """
    if variant.segmenter != SEGMENTER_INCREMENTAL:
        return []
    return imk._incremental_flags(
        dest_dataset=args.dest_dataset, suffix=f"{suffix}_{variant.tag}",
    )


def variant_images(args: argparse.Namespace, variant: Variant) -> tuple[str, str]:
    """``(submitter image, worker image)`` of ``variant``. A base variant runs
    ``--base-image`` as both: the two must hold the same code, and an overlay
    image serves as either."""
    if variant.side == SIDE_BASE:
        return args.base_image, args.base_image
    return args.image_tag, args.worker_image


def job_runner(args: argparse.Namespace, job: Job) -> str:
    """``dataflow`` or ``docker`` (DirectRunner in the container) for ``job``:
    the run's ``--runner``, except a short job of a Dataflow run under
    ``--direct-runner-max-days``."""
    return runner_for_days(args.runner, job.days, args.direct_runner_max_days)


def segment_argv(
    args: argparse.Namespace, job: Job, *, suffix: str, pinned: imk._PinnedSources,
) -> list[str]:
    """argv of ``pipe-segment segment`` for ``job``. Pure.

    Built by ``identity_match_key._segment_args``, so a full-history job has
    the flags of that workflow's ``segment`` step, which mirror production's
    task: the same options, no satellite flag. What differs is DIT's own: the
    tables, the labels, the job name, and the date range of the job.
    """
    variant = job.variant
    _, worker_image = variant_images(args, variant)
    return imk._segment_args(
        pinned=pinned,
        dest_dataset=args.dest_dataset,
        suffix=f"{suffix}_{variant.tag}",
        experiment_id=args.experiment_id,
        binding_name=variant.tag,
        date_range=(job.start, job.end),
        runner=_BEAM_RUNNER[job_runner(args, job)],
        worker_image=worker_image,
        ssvid_filter_query=args.ssvid_filter_query,
        service_account=args.service_account,
        max_num_workers=args.max_num_workers,
        worker_sizing=args.worker_sizings[STEP],
        build_from_source=args.build_from_source,
        labels=_labels(args, job),
        job_name=_job_name(args.experiment_id, job),
        extra_flags=_segmenter_flags(args, suffix, variant),
    )


def describe_job(args: argparse.Namespace, job: Job, *, suffix: str) -> str:
    """One line saying what ``job`` covers, reads and writes (for the plan)."""
    variant = job.variant
    tables = _tables(args, suffix, variant)
    days = (job.end - job.start).days + 1
    span = (f"{job.start}" if days == 1 else f"{job.start}..{job.end}") + f" ({days}d)"
    day_before = job.start - timedelta(days=1)
    if variant.segmenter == SEGMENTER_INCREMENTAL:
        state = (
            "an empty state (its tables are empty)" if job.first
            else f"the segments and fragments of {day_before} in its own tables"
        )
    else:
        state = (
            "no fragment history (its tables are empty)" if job.first
            else f"every fragment in {tables['fragments']}"
        )
    where = "on Dataflow" if job_runner(args, job) == "dataflow" else "on DirectRunner"
    return (
        f"{variant.label} job {job.iteration}/{job.total}: {span} {where}; reads the pinned "
        f"messages of that range and {state}; clears and writes that range"
    )


# --------------------------------------------------------------------------
# Running
# --------------------------------------------------------------------------

def _docker_run_kwargs(args: argparse.Namespace, variant: Variant) -> dict:
    """Keyword arguments for ``dit_docker.run``.

    ``GOOGLE_CLOUD_PROJECT``: Beam's BigQuery write builds its own client and
    takes the project from the environment (see
    ``identity_match_key._run_pipe_subcommand``). ``DIT_BQ_TEMP_DATASET``: the
    overlay patch stages every query read in that existing dataset.
    ``output_prefix``: every line the container writes carries the variant's
    label, since the variants run side by side by default and their output
    would otherwise interleave unlabelled.
    """
    return {
        "container_env": {
            "GOOGLE_CLOUD_PROJECT": PROJECT,
            TEMP_DATASET_ENV: args.bq_temp_dataset,
        },
        "entrypoint": imk.CLI_ENTRYPOINT,
        "volumes": [imk.GCP_VOLUME],
        "service": imk.COMPOSE_SERVICE,
        "build_from_source": args.build_from_source,
        "project_name": _compose_project_name(args.experiment_id, variant),
        "output_prefix": f"[{variant.label}] ",
    }


def _compose_project_name(experiment_id: str, variant: Variant) -> str:
    """``dit-pipe-segment-<experiment id>-<variant tag>``: names the run's
    compose project and container, so two runs of the same variant from
    different experiments are told apart in ``docker ps`` and in the network
    names. The runner appends a random suffix per call on top, so concurrent
    calls never share a project either way.

    Compose project names take lowercase letters, digits, ``-`` and ``_``,
    starting with a letter or digit. The prefix starts with a letter, an
    experiment id matches ``EXPERIMENT_ID_RE`` (at most 32 such characters)
    and a variant tag is built from the same set; anything else is replaced
    by ``-`` all the same. Compose documents no length limit for a project
    name."""
    raw = f"dit-pipe-segment-{experiment_id}-{variant.tag}"
    return re.sub(r"[^a-z0-9_-]", "-", raw.lower())


class VariantStopped(Exception):
    """A variant submitted no further job: a stop was requested
    (``dit.runstate.request_stop``) by another variant's failure, by
    ``dit run``'s SIGTERM handler or by an interrupt of the main thread."""


def _raise_if_stopped(variant: Variant, job: Job) -> None:
    """``VariantStopped`` before ``job`` when the run's stop was requested."""
    reason = runstate.stop_requested()
    if reason is not None:
        raise VariantStopped(
            f"{variant.label} stopped before job {job.iteration}/{job.total} "
            f"[{job.start}, {job.end}] ({reason}); its tables hold the days "
            f"written so far."
        )


def run_variant(
    args: argparse.Namespace, variant: Variant, *, suffix: str, pinned: imk._PinnedSources,
) -> None:
    """Run ``variant``'s jobs one after the other. Each job reads what the
    jobs before it wrote, so the first failure ends the variant
    (``SystemExit``). Before each job it checks the run's stop request
    (``dit.runstate.stop_requested``) and, when one is set, submits nothing
    more (``VariantStopped``). The variant's three tables are one record: they
    expire together once its last job is done, or failed, or the variant
    stopped (``dit.workflow.outputs_expire``)."""
    start, end = args.date_range
    image_tag, _ = variant_images(args, variant)
    jobs = plan_jobs(variant, start, end, args.tail_days)
    # Checked before the expiry block too: a variant stopped before its first
    # job (a queued one with --no-parallel) created no table, so it reads no
    # table metadata either.
    _raise_if_stopped(variant, jobs[0])
    with dit_workflow.outputs_expire(
        list(_tables(args, suffix, variant).values()),
        days=getattr(args, "output_expiration_days", None), label=variant.label,
    ):
        for job in jobs:
            _raise_if_stopped(variant, job)
            logger.info("%s", describe_job(args, job, suffix=suffix))
            rc = dit_docker.run(
                image_tag,
                segment_argv(args, job, suffix=suffix, pinned=pinned),
                **_docker_run_kwargs(args, variant),
            )
            if rc != 0:
                raise SystemExit(
                    f"segment failed (rc={rc}): {variant.label} job "
                    f"{job.iteration}/{job.total} [{job.start}, {job.end}]. The variant's "
                    f"later jobs were not run; its tables hold the days written so far."
                )


OUTCOME_PASSED = "passed"
OUTCOME_FAILED = "failed"
OUTCOME_STOPPED = "stopped"


@dataclasses.dataclass(frozen=True)
class VariantOutcome:
    """How one variant's jobs ended: ``passed``; ``failed``, with the error;
    or ``stopped``, when it submitted no further job after a stop request."""

    variant: Variant
    status: str
    detail: str = ""


def _run_one(run, variant: Variant) -> VariantOutcome:
    """Run one variant (in a worker thread) and return how it ended.

    Its failure asks the run's other variants to stop
    (``dit.runstate.request_stop``) before this thread takes any further
    variant, so the others submit no job after their current one and a
    queued variant submits none at all. Signals are delivered to the main
    thread only, so catching ``SystemExit`` here never swallows ``dit run``'s
    SIGTERM exit."""
    try:
        run(variant)
    except VariantStopped as exc:
        logger.warning("variant %s: %s", variant.label, exc)
        return VariantOutcome(variant, OUTCOME_STOPPED, str(exc))
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - every outcome is reported
        runstate.request_stop(f"variant {variant.label} failed")
        detail = str(exc) or type(exc).__name__
        logger.error("variant %s failed; the other variants submit no further job. %s",
                     variant.label, detail)
        return VariantOutcome(variant, OUTCOME_FAILED, detail)
    logger.info("variant %s: every job done", variant.label)
    return VariantOutcome(variant, OUTCOME_PASSED)


def run_variants(args: argparse.Namespace, run) -> list[VariantOutcome]:
    """Run every selected variant through ``run`` (``run_variant`` bound to
    the run's suffix and pin) and return their outcomes in variant order.

    Side by side (``--parallel``, the default) every variant gets a thread;
    with ``--no-parallel`` one thread takes them in order. Either way the
    variants run in worker threads, so the main thread only waits: a SIGTERM
    (``dit run``'s handler, which requests the stop and then exits) or a
    Ctrl-C ends the wait, the wait requests the stop ("interrupted") and
    re-raises, and leaving the pool waits for the variants, which submit
    nothing more. The first failure stops the others after their current job
    (``_run_one``). A stop request left from before is cleared first."""
    runstate.clear_stop()
    workers = len(args.variants) if args.parallel else 1
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_run_one, run, variant) for variant in args.variants]
        try:
            outcomes = {
                outcome.variant: outcome
                for outcome in (f.result() for f in concurrent.futures.as_completed(futures))
            }
        except BaseException:
            # Raised in the main thread while it waits: Ctrl-C
            # (KeyboardInterrupt) or a SystemExit (SIGTERM's handler, which
            # has already requested the stop; the first reason is kept).
            # Leaving the pool waits for the variants, so ask them to submit
            # nothing more, then re-raise: an interrupt is not a variant's
            # failure.
            runstate.request_stop("interrupted")
            raise
    return [outcomes[variant] for variant in args.variants]


def raise_on_failures(outcomes: Sequence[VariantOutcome]) -> None:
    """Log every variant's outcome and raise ``SystemExit`` naming every
    failure and every stopped variant, when there is any; nothing is
    compared then. Returns when every variant passed."""
    bad = [o for o in outcomes if o.status != OUTCOME_PASSED]
    if not bad:
        return
    lines = [
        f"  {o.status.upper()} {o.variant.label}" + (f": {o.detail}" if o.detail else "")
        for o in outcomes
    ]
    failed = sum(o.status == OUTCOME_FAILED for o in outcomes)
    stopped = sum(o.status == OUTCOME_STOPPED for o in outcomes)
    head = (f"{failed} variant(s) failed and {stopped} stopped before their next job; "
            f"nothing was compared. Every variant:")
    for line in [head, *lines]:
        logger.error("%s", line)
    raise SystemExit("\n".join([head, *lines]))


#: Those of ``fqns`` that exist and hold rows; free metadata reads
#: (``dit.bq.nonempty_tables``, lifted from here on 2026-12-02).
nonempty_tables = dit_bq.nonempty_tables

_EMPTY_OUTPUTS_WHY = (
    "Every variant must start from empty tables: a job reads its own "
    "fragments and segments tables as its history. Use another --suffix (or "
    "none), drop the tables, or pass --skip-pipelines to compare them as they are."
)


def require_empty_outputs(args: argparse.Namespace, suffix: str) -> None:
    """Refuse to run a variant whose output tables already hold rows.

    A variant's tables must start empty. A full-history job reads every
    fragment in its fragments table, and an incremental job starts from the
    stored segments, so rows left by another run would be read as this run's
    history. That happens only when ``--suffix`` names an earlier run's
    tables: a generated suffix is new. The refusal is
    ``dit.bq.require_empty_tables``; ``nonempty_tables`` is looked up here at
    call time.
    """
    fqns = [
        fqn for variant in args.variants for fqn in _tables(args, suffix, variant).values()
    ]
    dit_bq.require_empty_tables(fqns, why=_EMPTY_OUTPUTS_WHY, nonempty=nonempty_tables)


# --------------------------------------------------------------------------
# Comparison
# --------------------------------------------------------------------------

#: (table, variant a, variant b) -> table-check verdict (0 identical, else different).
Verdicts = dict[tuple[str, Variant, Variant], int]


#: ``--compare``: each variant against the reference (the first selected), or
#: every pair. Owner decision, 2026-11-24: the reference by default. A
#: difference between two non-reference variants shows as a difference of at
#: least one of them from the reference, so every pair adds jobs to read, not
#: findings; it stays available to tell which of two variants moved. The
#: choices and ``comparison_pairs`` are ``dit.workflow``'s (lifted from here on
#: 2026-12-02, with port visits as the second consumer).
COMPARE_REFERENCE = dit_workflow.COMPARE_REFERENCE
COMPARE_ALL_PAIRS = dit_workflow.COMPARE_ALL_PAIRS
COMPARE_CHOICES = dit_workflow.COMPARE_CHOICES
DEFAULT_COMPARE = COMPARE_REFERENCE

#: The pairs compared: each variant with the reference, or every pair with
#: the reference's pairs first.
comparison_pairs = dit_workflow.comparison_pairs


def compare_all(args: argparse.Namespace, suffix: str) -> Verdicts:
    """Compare the three tables for each pair of ``--compare``."""
    verdicts: Verdicts = {}
    for table, meaning in COMPARED_TABLES:
        for a, b in comparison_pairs(args.variants, args.compare):
            rc = dit_compare.compare_tables(
                _table(args, table, suffix, a),
                _table(args, table, suffix, b),
                keys=imk.COMPARE_KEYS[table],
                view_suffix=COMPARE_VIEW_SUFFIX,
            )
            verdicts[(table, a, b)] = rc
            logger.info("compare [%s / %s] %s vs %s -> rc=%s",
                        table, meaning, a.label, b.label, rc)
    return verdicts


def summarize(verdicts: Verdicts) -> str:
    """The verdicts as a table, discriminating comparison first."""
    lines = ["", "pipe-segment mode-equivalence summary:"]
    lines += [
        f"  {table:<18}  {a.label} vs {b.label}  -> "
        f"{'IDENTICAL' if rc == 0 else 'DIFFERENT'}"
        for (table, a, b), rc in verdicts.items()
    ]
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Images
# --------------------------------------------------------------------------

#: The pipe-segment version an image's tag starts with, or ``None``
#: (``adjustments.image_pipeline_version``, shared with the cross-version
#: workflow).
image_pipeline_version = adjustments.image_pipeline_version


def _images_executed(
    args: argparse.Namespace, side: str = SIDE_HEAD,
) -> tuple[tuple[str, str], ...]:
    """``(flag, image)`` for each image the variants of ``side`` execute.

    Head: the submitter image runs unless ``--build-from-source`` replaces it,
    and the worker image runs only on Dataflow. Base: ``--base-image`` is both.
    A compare-only run executes none, and neither does a side with no variant
    selected.
    """
    if args.skip_pipelines or not any(v.side == side for v in args.variants):
        return ()
    if side == SIDE_BASE:
        return (("--base-image", args.base_image),)
    on_dataflow = any(
        job_runner(args, job) == "dataflow"
        for variant, jobs in _plans(args).items() if variant.side == SIDE_HEAD
        for job in jobs
    )
    candidates = (
        ("--image-tag", args.image_tag, not args.build_from_source),
        ("--worker-image", args.worker_image, on_dataflow),
    )
    return tuple((flag, image) for flag, image, executed in candidates if executed)


def _default_images_executed(args: argparse.Namespace) -> tuple[str, ...]:
    """The image flags still at the default whose image this run executes."""
    defaults = {"--image-tag": DEFAULT_IMAGE_TAG, "--worker-image": DEFAULT_WORKER_IMAGE}
    return tuple(flag for flag, image in _images_executed(args) if image == defaults[flag])


def check_images(args: argparse.Namespace, pipeline_commit: str, unreviewed: bool) -> None:
    """Refuse a run that would execute the default image on code it does not hold.

    The same guard as port visits' (``workflows/port_visits/ais.py``), for the
    same reason. The default image is pipe-segment ``DEFAULT_PIPELINE_VERSION``
    with DIT's temp-dataset overlay. For unreviewed code (a dirty tree, a DIT
    snapshot, a commit not merged into ``origin/main``) it is the wrong code,
    and the shared harness would replace a default worker image with a kaniko
    build of plain source: no overlay, so Beam would try to create its own
    BigQuery staging dataset and the Dataflow job would fail. So nothing is
    auto-built for this workflow (``resolve_run_context`` calls this in place
    of the auto-build), and the run stops here, before any registry, Cloud
    Build, BigQuery or Dataflow call. Reviewed code runs the default image;
    explicit images are always respected.
    """
    flags = _default_images_executed(args)
    if not (unreviewed and flags):
        return
    raise SystemExit(
        f"error: this pipe-segment checkout is unreviewed (commit {pipeline_commit}: a "
        f"dirty tree, a DIT snapshot, or not merged into origin/main), and the run would "
        f"execute DIT's default image for {' and '.join(flags)}:\n"
        f"  {DEFAULT_OVERLAY_IMAGE}\n"
        f"That image holds pipe-segment {DEFAULT_PIPELINE_VERSION} with DIT's temp-dataset "
        f"overlay, not this code. DIT does not auto-build an image for this workflow: a "
        f"plain build has no overlay, and its Dataflow job would fail creating a BigQuery "
        f"staging dataset. Choose one:\n"
        f"  - build an overlay image of the commit and pass it as BOTH --image-tag and "
        f"--worker-image:\n"
        f"      {OVERLAY_DIR}/build.sh <pipe-segment dir> {pipeline_commit} <label> --push\n"
        f"    (build.sh builds a commit; uncommitted changes are in it only if "
        f"{pipeline_commit} is a DIT snapshot)\n"
        f"  - check the working tree locally, without Dataflow: --runner docker "
        f"--build-from-source (no overlay there either: Beam creates its own staging "
        f"dataset, with your credentials)\n"
        f"  - run pipe-segment {DEFAULT_PIPELINE_VERSION} itself: use a clean checkout of a "
        f"commit merged into origin/main"
    )


#: Where a pipe-segment checkout declares the ``segment`` command's flags.
_SEGMENT_COMMAND_FILE = Path("src/pipe_segment/cli/commands/segment.py")

_INCREMENTAL_WHY = (
    "pipe-segment hands flags it does not know to Beam, which ignores them, so on older "
    "code --incremental would not fail: the job would run the full-history segmenter and "
    "the comparison with full history would pass without testing anything."
)


_version_text = adjustments.version_text


def check_base_side(args: argparse.Namespace) -> None:
    """Refuse a selection of ``@base`` variants that cannot run as asked. No
    cloud call.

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
            f"{MODE_BF}:{SEGMENTER_FULL_HISTORY}{SIDE_SEPARATOR}{SIDE_BASE}."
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
            f"  {OVERLAY_DIR}/build.sh <pipe-segment dir> <commit or tag> <label> --push\n"
            f"with a label that starts with the version (e.g. v5.0.3), so that DIT can "
            f"tell which flags the image knows."
        )


def check_incremental_support(args: argparse.Namespace, repo_dir: str) -> None:
    """Refuse ``incremental`` unless every image that runs an incremental
    variant is known to know ``--incremental``. No cloud call: image tags and
    one local file. Checked per side: a base image older than the flag is fine
    as long as every ``@base`` entry names full history.

    * An image whose tag starts with a version older than
      ``INCREMENTAL_SINCE`` is refused.
    * An image whose tag names no version is refused unless
      ``--assume-incremental-support`` is given.
    * With ``--build-from-source`` the submitter is the working tree at
      ``repo_dir``; its ``segment`` command must declare the flag.

    ``incremental`` is the default segmenter and the default image knows the
    flag, so a default run passes. What is refused is an older or unversioned
    image given by flag while an incremental variant is still selected for it.
    """
    if args.skip_pipelines:
        return
    for side in SIDES:
        incremental = [
            v.label for v in args.variants
            if v.segmenter == SEGMENTER_INCREMENTAL and v.side == side
        ]
        if incremental:
            _check_incremental_support(args, repo_dir, side, incremental)


def _check_incremental_support(
    args: argparse.Namespace, repo_dir: str, side: str, incremental: Sequence[str],
) -> None:
    """``check_incremental_support`` for the incremental variants of one side."""
    since = _version_text(INCREMENTAL_SINCE)
    selected = f"the {SEGMENTER_INCREMENTAL} segmenter ({', '.join(incremental)})"
    image_flags = "--base-image" if side == SIDE_BASE else "--image-tag and --worker-image"
    full_history_only = (
        f"name full history in every '{SIDE_SEPARATOR}{SIDE_BASE}' entry (e.g. "
        f"{MODE_BF}:{SEGMENTER_FULL_HISTORY}{SIDE_SEPARATOR}{SIDE_BASE})"
        if side == SIDE_BASE else
        f"run this image with full history only (--segmenter "
        f"{SEGMENTER_FULL_HISTORY}, and no ':{SEGMENTER_INCREMENTAL}' entry in --modes)"
    )

    if args.build_from_source:
        command_file = Path(repo_dir) / _SEGMENT_COMMAND_FILE
        # The same static read the cross-version workflow's preflight makes of a
        # ref (dit.adjust.declared_flags), here of the working tree's file.
        declared = command_file.is_file() and "--incremental" in adjust.declared_flags(
            command_file.read_text())
        if not declared:
            raise SystemExit(
                f"error: {selected} with --build-from-source needs a pipe-segment working "
                f"tree at {since} or later, and {command_file} declares no --incremental "
                f"flag. {_INCREMENTAL_WHY}"
            )

    for flag, image in _images_executed(args, side):
        version = image_pipeline_version(image)
        if version is not None and version >= INCREMENTAL_SINCE:
            continue
        if version is None and args.assume_incremental_support:
            logger.warning(
                "%s %s: the tag names no pipe-segment version; taking its --incremental "
                "support on your word (--assume-incremental-support).", flag, image,
            )
            continue
        found = (
            f"holds pipe-segment {_version_text(version)}" if version is not None
            else "has a tag that does not start with a pipe-segment version, so DIT "
                 "cannot tell what it holds"
        )
        way_out = (
            f"Choose one: {full_history_only}; "
            f"or pass an overlay image of {since} or later as {image_flags} "
            f"({OVERLAY_DIR}/build.sh <pipe-segment dir> <commit> <label> "
            f"--push, with a label that starts with the version, e.g. {since}; the default "
            f"image is one)"
            + ("." if version is not None
               else "; or pass --assume-incremental-support if the image is known to "
                    "hold the flag.")
        )
        raise SystemExit(
            f"error: {selected} needs pipe-segment {since} or later, and {flag} "
            f"{image} {found}. {_INCREMENTAL_WHY} {way_out}"
        )


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def _parse_date(value: str, flag: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise SystemExit(f"{flag}: invalid date {value!r}: {exc}") from exc


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Mode equivalence integration test for pipe-segment's segment step "
                    "(AIS staging).",
    )
    p.add_argument("--runner", choices=["dataflow", "docker"], default="dataflow",
                   help="dataflow: submit to Dataflow from inside the container (default). "
                        "docker: DirectRunner inside the container, for local checks.")
    add_modes_arg(
        p, choices=SELECTABLE_MODES, default=DEFAULT_MODES, cached=False,
        help_suffix=(
            f"An entry is a mode, run with every segmenter of --segmenter, or "
            f"mode:segmenter (e.g. {MODE_BF}:{SEGMENTER_FULL_HISTORY}) for exactly that "
            f"pair. The default is full history in one job, the reference, and three "
            f"shapes of the default segmenter. {MODE_DAILY} runs every day of the window "
            f"as its own job and is not in the default. The three tables are compared "
            f"with the reference variant, the first selected (see --compare)."
        ),
    )
    p.add_argument("--segmenter", default=DEFAULT_SEGMENTER,
                   help=f"Comma-separated segmenters for the --modes entries that name "
                        f"none: {', '.join(SEGMENTERS)}. Default: {DEFAULT_SEGMENTER}, which "
                        f"the AIS DAG's segment task passes: pipe-segment's --incremental, "
                        f"which needs an image of {_version_text(INCREMENTAL_SINCE)} or later "
                        f"(the default image is one). {SEGMENTER_FULL_HISTORY} passes no flag; "
                        f"it is pipe-segment's own default and what the VMS DAG runs with.")
    p.add_argument("--assume-incremental-support", action="store_true",
                   help="Accept an image whose tag names no pipe-segment version for an "
                        "incremental variant. Without it such an image is refused: on code "
                        "older than v5.1.0, --incremental is silently ignored.")
    p.add_argument("--compare", choices=COMPARE_CHOICES, default=DEFAULT_COMPARE,
                   help=f"{COMPARE_REFERENCE}: compare each variant with the reference, the "
                        f"first selected (default). {COMPARE_ALL_PAIRS}: compare every pair of "
                        f"variants, to tell which of two non-reference variants moved.")
    dit_cohorts.add_cohort_arg(p, default=DEFAULT_COHORT)
    p.add_argument("--start", default=None,
                   help=f"First day of the window, inclusive. Default {DEFAULT_START} on "
                        f"{dit_cohorts.STAGING_2020.name}, else the cohort's window.")
    p.add_argument("--end", default=None,
                   help=f"Last day of the window, inclusive. Default {DEFAULT_END} on "
                        f"{dit_cohorts.STAGING_2020.name}, else the cohort's window.")
    p.add_argument("--tail-days", type=int, default=DEFAULT_TAIL_DAYS,
                   help=f"Days at the end of the window that {MODE_BFD} and "
                        f"{MODE_BFTRUNCATE} run one job each. Default {DEFAULT_TAIL_DAYS}.")
    p.add_argument("--source-normalized-table", default=None,
                   help=f"Normalized AIS messages, pinned by copy over the window. Default: "
                        f"the cohort's ({DEFAULT_COHORT}: "
                        f"{dit_cohorts.STAGING_DATALAKE.table(dit_cohorts.ROLE_NORMALIZED_MESSAGES)}"
                        f"; {dit_cohorts.STAGING_2020.name}: "
                        f"{imk.DEFAULT_SRC_NORMALIZED_TABLE}). Must be one "
                        f"table partitioned on `timestamp`: not a view, not date-sharded "
                        f"tables. Every day of the window must have messages.")
    p.add_argument("--reuse-pin", default=None, metavar="STAMP",
                   help="Reuse the pinned copy of an earlier run with the same "
                        "--experiment-id, window and source instead of copying again. "
                        "STAMP is the pin stamp that run logged (e.g. 20261120t101500z).")
    p.add_argument("--pin-expiration-days", type=int, default=imk.DEFAULT_PIN_EXPIRATION_DAYS,
                   help=f"Days until the pinned copy expires. Default "
                        f"{imk.DEFAULT_PIN_EXPIRATION_DAYS}.")
    p.add_argument("--pin-max-gb", type=float, default=imk.DEFAULT_PIN_MAX_GB,
                   help=f"Refuse to pin a source whose copy would process more than this "
                        f"many GB (10^9 bytes), checked by a dry run. Default "
                        f"{imk.DEFAULT_PIN_MAX_GB:g}.")
    p.add_argument("--ssvid-filter-query", default=None,
                   help="Optional vessel filter, forwarded as segment's --ssvid_filter_query "
                        "(comma-separated double-quoted ssvids). For small local runs.")
    p.add_argument("--image-tag", default=DEFAULT_IMAGE_TAG,
                   help=f"Submitter image: builds and submits the Beam graph. Default: DIT's "
                        f"overlay of pipe-segment {DEFAULT_PIPELINE_VERSION}, the version "
                        f"the AIS DAG is configured for ({DEFAULT_IMAGE_TAG}). For other code, "
                        f"pass an "
                        f"overlay image of that commit, built with {OVERLAY_DIR}/build.sh, "
                        f"here and as --worker-image.")
    p.add_argument("--worker-image", default=DEFAULT_WORKER_IMAGE,
                   help="Dataflow worker image, passed to Beam as --sdk_container_image. "
                        "Default: the same overlay image as --image-tag. Must hold the same "
                        "code as the submitter.")
    p.add_argument("--base-image", default=None, metavar="IMAGE",
                   help=f"Image of an earlier pipe-segment version, run by the --modes "
                        f"entries that end in '{SIDE_SEPARATOR}{SIDE_BASE}' as submitter and "
                        f"worker image, e.g. --modes "
                        f"{MODE_BF}:{SEGMENTER_FULL_HISTORY}{SIDE_SEPARATOR}{SIDE_BASE},"
                        f"{MODE_BF}:{SEGMENTER_FULL_HISTORY},{MODE_BF}. An overlay image "
                        f"built with {OVERLAY_DIR}/build.sh. No default. Both sides read the "
                        f"same pinned copy and get the same flags; a base older than "
                        f"{_version_text(INCREMENTAL_SINCE)} runs full history only.")
    p.add_argument("--build-from-source", action="store_true",
                   help="Run `docker compose run dev` on the working tree instead of "
                        "--image-tag. That build has no temp-dataset overlay: fine with "
                        "--runner docker, but on Dataflow Beam will try to create its own "
                        "staging dataset, which DIT's service account may not.")
    p.add_argument("--bq-temp-dataset", default=DEFAULT_BQ_TEMP_DATASET,
                   help="Existing BigQuery dataset Beam stages query results in; env-var "
                        "fallback DIT_BQ_TEMP_DATASET (default ${PROJECT}.${DIT_DEST_DATASET}). "
                        "Passed to the overlay image as the DIT_BQ_TEMP_DATASET container "
                        "variable; pipe-segment has no option for it.")
    p.add_argument("--service-account", default=dit_workflow.DEFAULT_DATAFLOW_SA,
                   help="Service account the Dataflow workers run as; env-var fallback "
                        "DIT_DATAFLOW_SA.")
    add_dataset_args(p)
    add_max_num_workers_arg(
        p, default=None,
        default_text=(
            "Default: derived from --vcpu-budget, as the budget divided by the variants "
            "with a Dataflow job running at once and by the vCPUs per worker (25 for the "
            "default run's four variants side by side on e2-standard-4, 100 with "
            "--no-parallel), lowered (never raised) to $DIT_MAX_NUM_WORKERS_CEILING when "
            "that is set."
        ),
        help_detail="The AIS DAG caps its segment task at 50; --no-parallel's 100 is above "
                    "that, by the owner's decision (2026-12-10).",
    )
    add_vcpu_budget_arg(
        p,
        help_detail="Here it sets each job's worker cap when --max-num-workers is not given.",
    )
    add_worker_sizing_args(p, defaults=STEP_WORKER_SIZING)
    add_direct_runner_max_days_arg(
        p,
        help_detail="With the variants side by side (the default), several DirectRunner "
                    "jobs may run at once on the machine that runs this workflow (in Cloud "
                    "Build, the build machine); their memory there is untested.",
    )
    p.add_argument("--suffix", default=None,
                   help="Output-table suffix; generated from the experiment id, the "
                        "pipe-segment commit and a random part when omitted. A run refuses "
                        "tables that already hold rows.")
    add_experiment_id_arg(p)
    p.add_argument("--require-clean", action="store_true",
                   help="Error on a dirty tree instead of auto-snapshotting.")
    p.add_argument("--skip-pipelines", action="store_true",
                   help="Skip the jobs; only compare the tables of --suffix (required).")
    p.add_argument("--skip-comparisons", action="store_true",
                   help="Skip the comparison phase; only run the jobs.")
    p.add_argument("--parallel", action=argparse.BooleanOptionalAction,
                   default=DEFAULT_PARALLEL,
                   help="Run the variants side by side, one thread each (the default); "
                        "--no-parallel runs them one after the other. The jobs of one "
                        "variant always run one after the other. Side by side, up to one "
                        "Dataflow job per variant runs at once, each up to --max-num-workers "
                        "workers (by default the vCPU budget shared among them), and each "
                        "line a container writes starts with its variant's label. When one "
                        "variant fails, the others finish their current job and submit no "
                        "further one; every variant's outcome is reported, the run exits "
                        "non-zero and nothing is compared. On the default window the default "
                        "run takes about 1.2 h side by side and about 4.1 h one after the "
                        "other (a rough estimate, with the caps the default budget gives).")
    p.add_argument("--dry-run", action="store_true",
                   help="Report the pin estimate (a BigQuery dry run, checked against "
                        "--pin-max-gb), the planned jobs and the comparisons, and stop. "
                        "Creates nothing: no copy, no table, no image, no job.")
    args = p.parse_args(argv)
    cohort = dit_cohorts.get(args.cohort)
    dit_cohorts.fill_sources(args, cohort, COHORT_SOURCES)
    dit_cohorts.fill_dates(
        args, cohort, defaults_cohort=dit_cohorts.STAGING_2020.name,
        defaults=(DEFAULT_START, DEFAULT_END),
    )

    args.variants = parse_variants(args.modes, args.segmenter)
    check_base_side(args)
    check_direct_runner_max_days(args.runner, args.direct_runner_max_days)
    args.date_range = (_parse_date(args.start, "--start"), _parse_date(args.end, "--end"))
    start, end = args.date_range
    if end < start:
        raise SystemExit(
            f"--start ({args.start}) must be <= --end ({args.end}); both are inclusive."
        )
    if not 0 <= args.tail_days <= (end - start).days:
        raise SystemExit(
            f"--tail-days must be between 0 and the window's length minus one "
            f"({(end - start).days} for [{args.start}, {args.end}]); got {args.tail_days}."
        )
    if args.reuse_pin is not None:
        try:
            dit_bq.parse_pin_stamp(args.reuse_pin)
        except ValueError as exc:
            raise SystemExit(f"--reuse-pin: {exc}") from exc
    if args.pin_max_gb <= 0:
        raise SystemExit(f"--pin-max-gb must be > 0; got {args.pin_max_gb}")
    if args.pin_expiration_days < 1:
        raise SystemExit(f"--pin-expiration-days must be >= 1; got {args.pin_expiration_days}")
    if args.skip_pipelines and not args.suffix:
        raise SystemExit(
            "--skip-pipelines compares the tables of an earlier run: pass its --suffix."
        )
    if args.skip_pipelines and args.dry_run:
        raise SystemExit("--dry-run plans the jobs; it has nothing to do with --skip-pipelines.")
    # Every plan must chain, and every job name must fit, before anything runs.
    try:
        plans = _plans(args)
        for jobs in plans.values():
            for job in jobs:
                _job_name(args.experiment_id, job)
    except ValueError as exc:
        raise SystemExit(f"error: {exc}") from exc
    # Per field: flag > production's sizing (resolve_worker_sizing).
    args.cli_worker_sizing = worker_sizing_from_args(args)
    args.worker_sizings = {
        step: resolve_worker_sizing(args.cli_worker_sizing, default)
        for step, default in STEP_WORKER_SIZING.items()
    }
    # Flag > min(the budget's per-job cap, ceiling env var); see
    # dit.workflow.worker_cap_from_budget. The budget is shared by the
    # variants that hold a Dataflow job at once.
    args.vcpu_budget_plan = worker_cap_from_budget(
        args.max_num_workers, vcpu_budget=args.vcpu_budget,
        jobs_at_once=dataflow_jobs_at_once(args, plans),
        machine_type=args.worker_sizings[STEP].machine_type,
    )
    args.vcpu_budget = args.vcpu_budget_plan.budget
    args.worker_cap = args.vcpu_budget_plan.cap
    args.max_num_workers = args.worker_cap.workers
    return args


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def log_plan(args: argparse.Namespace, suffix: str) -> None:
    """Log every variant's tables and jobs, and the comparisons that follow."""
    plans = _plans(args)
    pairs = comparison_pairs(args.variants, args.compare)
    logger.info(
        "plan: %d variant(s), %d segment job(s), %d comparison(s) (%d pair(s) x %d tables)",
        len(plans), sum(map(len, plans.values())), len(pairs) * len(COMPARED_TABLES),
        len(pairs), len(COMPARED_TABLES),
    )
    start, end = args.date_range
    logger.info("plan window: %s..%s (%d days, cohort %s)",
                start, end, (end - start).days + 1, args.cohort)
    logger.info("jobs per variant: %s",
                ", ".join(f"{v.label} {len(jobs)}" for v, jobs in plans.items()))
    logger.info(
        "rough duration of the jobs: about %.1f h %s (fitted to the two runs of "
        "2026-12-10 on the datalake's 15-month window, linear in days and dense input "
        "costing more per day; a build adds about 10 minutes of set-up, pin and "
        "comparisons; ESTIMATE_* in workflows/pipe_segment/ais.py)",
        estimate_plan_hours(args, plans), describe_concurrency(args),
    )
    logger.info("%s", describe_peak_workers(args, plans))
    for warning in plan_warnings(args, plans):
        logger.warning("plan size: %s", warning)
    if args.direct_runner_max_days is not None:
        local = sum(job_runner(args, job) == "docker" for jobs in plans.values() for job in jobs)
        logger.info(
            "--direct-runner-max-days %d: %d job(s) on DirectRunner, %d on Dataflow",
            args.direct_runner_max_days, local, sum(map(len, plans.values())) - local,
        )
    for variant, jobs in plans.items():
        logger.info("variant %s: %d job(s); image %s; tables %s",
                    variant.label, len(jobs), variant_images(args, variant)[0],
                    ", ".join(_tables(args, suffix, variant).values()))
        for job in jobs:
            logger.info("  %s", describe_job(args, job, suffix=suffix))
    if not pairs:
        logger.info(
            "only one variant selected (%s): no pair to compare. Add a second entry to "
            "--modes, or a second --segmenter, to get a comparison.", args.variants[0].label,
        )
        return
    logger.info(
        "reference: %s (%s)", args.variants[0].label,
        "every variant is compared with it" if args.compare == COMPARE_REFERENCE
        else "its pairs are compared first; every pair is compared",
    )
    for table, meaning in COMPARED_TABLES:
        logger.info("compare %s on %s, %d pair(s): %s",
                    table, ",".join(imk.COMPARE_KEYS[table]), len(pairs), meaning)


def _log_configuration(args: argparse.Namespace) -> None:
    start, end = args.date_range
    logger.info("experiment_id: %s", args.experiment_id)
    logger.info("variants: %s", ", ".join(v.label for v in args.variants))
    logger.info("window (inclusive): %s -> %s (%d days), tail_days=%d",
                start, end, (end - start).days + 1, args.tail_days)
    logger.info("source: %s", args.source_normalized_table)
    logger.info("runner: %s", args.runner)
    for side in reversed(SIDES):
        for flag, image in _images_executed(args, side):
            logger.info("%s: %s", flag, image)
    log_worker_caps({"every job": args.worker_cap})
    # The budget's warning, when there is one, is a plan warning (log_plan).
    logger.info("%s", describe_vcpu_budget(args.vcpu_budget_plan))
    log_worker_sizings(args.worker_sizings)
    if args.runner == "dataflow":
        log_production_sizing_hint(
            args.cli_worker_sizing, args.worker_sizings, [args.source_normalized_table],
        )


def _dry_run(args: argparse.Namespace, repo_dir: str) -> int:
    """Report what a run would do; create nothing.

    The commit is read without snapshotting (``runner="docker"`` never
    snapshots), so for a dirty tree it is HEAD, where a real Dataflow run
    would first snapshot and push the tree and use that commit. The pin is a
    BigQuery dry run of the copy statement.
    """
    commit, unreviewed = resolve_pipeline_commit(
        repo_dir, PIPELINE_NAME, runner="docker", require_clean=False,
    )
    check_images(args, commit, unreviewed)
    args.commit_sha, args.run_id = commit, "dry-run"
    suffix = _resolve_suffix(args)
    logger.info("dry run: nothing is created. commit %s%s; suffix %s%s",
                commit, " (UNREVIEWED)" if unreviewed else "", suffix,
                "" if args.suffix else " (the last part is random per run)")
    require_empty_outputs(args, suffix)
    imk._pin(args)
    log_plan(args, suffix)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    repo_dir = os.getcwd()

    _log_configuration(args)
    # No cloud call yet: image tags and, with --build-from-source, one local file.
    check_incremental_support(args, repo_dir)

    if args.dry_run:
        return _dry_run(args, repo_dir)

    ctx = resolve_run_context(
        repo_dir=repo_dir,
        pipeline_name=PIPELINE_NAME,
        runner=args.runner,
        require_clean=args.require_clean,
        suffix=args.suffix or None,
        worker_image=args.worker_image,
        default_worker_image=DEFAULT_WORKER_IMAGE,
        # No run cache here, so the worker-image digest is unused.
        resolve_digest=False,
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
    args.worker_image = ctx.worker_image
    args.run_id = ctx.run_id

    suffix = _resolve_suffix(args)
    logger.info("suffix: %s  run_id: %s  commit: %s%s", suffix, args.run_id, args.commit_sha,
                " (UNREVIEWED)" if ctx.unreviewed else "")
    log_plan(args, suffix)

    if not args.skip_pipelines:
        require_empty_outputs(args, suffix)
        pinned = imk._pin(args)
        run = functools.partial(run_variant, args, suffix=suffix, pinned=pinned)
        raise_on_failures(run_variants(args, run))

    if args.skip_comparisons or len(args.variants) < 2:
        return 0
    verdicts = compare_all(args, suffix)
    print(summarize(verdicts), file=sys.stderr)
    return int(any(rc != 0 for rc in verdicts.values()))


if __name__ == "__main__":
    sys.exit(main())
