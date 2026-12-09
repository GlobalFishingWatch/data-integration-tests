"""Mode equivalence, base against head, of pipe-segment's ``segment-vessel-daily`` step.

Written for pipe-segment PR #257 ("compute all days of segment_vessel_daily
in a single query", head 9a1ca86) against production's release v6.1.1
(81780b9, pipe-segment ``origin/main`` on 2026-12-09). It works for any
pipe-segment version with the v6 command line.

Nothing here has run yet. What the docstrings say about pipe-segment was read
from its code with ``git show`` / ``git diff`` (v6.1.1 and the PR head); what
they say about production was read from composer-dags-production's rendered
DAG snapshots (``dit composer-dag``). Inferences are labelled.

The step
--------
``pipe-segment segment-vessel-daily`` reads ``segment_identity_daily`` and
writes ``segment_vessel_daily``: for each day of ``[--start-date, --end-date)``
it summarises the identities of the window of ``--window-days`` (default 30)
days that ends on that day, and gives each segment of the day a vessel_id. It
creates the output table if needed, deletes the days of its range, then
appends them. It is BigQuery SQL run by the container: no Beam, no Dataflow,
no temp dataset (``pipelines/segment_vessel_daily/main.py`` at v6.1.1).

* **v6.1.1** runs one query per day of the range (a loop).
* **PR #257** runs one query for the whole range: each input row is repeated
  for every day of the range whose window contains it (``target_day``), and
  every aggregation, the ``LEAD`` and both joins are keyed by that day. The
  command line does not change (``git diff v6.1.1 origin/pr-257 -- src/``).

Production runs v6.1.1 with one day per call in the AIS v5 DAG (snapshot
``core_ais_v5``, task ``segment.segment_vessel_daily``), a 15-day range per
call in the VMS v5 daily DAG, and a multi-month range in the AIS v5 backfill
DAG. These are the DAGs' configuration, not a record of production runs.

The unit: (mode, side)
----------------------
A *variant* is a mode (how the window is cut into calls) and a side (which
code runs). Each variant writes its own output table; its calls run one after
the other.

Modes (``--modes``):

* ``1_bf``: one call over ``[start, end]``. On the PR's code this is the new
  single query over the whole range.
* ``2_bfd``: one call over ``[start, end - tail_days]``, then one call per
  day for the last ``tail_days`` days: daily runs on top of a range-written
  table.
* ``3_bftruncate``: one call over ``[start, end]``, then the last
  ``tail_days`` days again, one by one: delete-then-append on days already
  written must give the same rows.
* ``4_daily``: one call per day: production's daily path. On the PR's code it
  is the new query with a one-day range, a shape the PR's own tests do not
  cover.
* ``8_chunks``: consecutive chunks of the window (``--chunks``, default
  ``15d``, the VMS daily DAG's range; ``month`` cuts calendar months, as a
  backfill is cut). Each chunk must read its own 29-day lookback, so a chunk
  edge inside a window is where a lookback error would show. (The number 8:
  modes 4 to 7 are taken in other workflows.)

Sides (a ``--modes`` entry ends in ``@base`` for the base):

* ``head``: the run's own code, ``--image-tag``. Default: production's image,
  so reviewed code at v6.1.1 runs it; unreviewed code (the PR) gets an image
  built from its commit (below).
* ``base``: ``--base-image``. Default: production's own image of v6.1.1,
  ``us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-segment:v6.1.1``,
  the artifact production runs. DIT only reads it (pulls it); it pushes
  nothing there.

Both sides read the same pinned copy and get the same command line: the PR
does not change it, so no per-side adjustment is needed.

The default ``--modes`` is ``1_bf@base,4_daily@base,1_bf,2_bfd,3_bftruncate,
4_daily,8_chunks``. The reference is the first selected variant,
``1_bf@base``: production's code over the whole window. Every other variant is
compared with it (``--compare reference``; ``all-pairs`` compares every pair).

* ``1_bf`` against the reference is the PR's headline: the single query
  writes what the loop wrote.
* ``4_daily`` against it: production's daily run is unchanged.
* ``2_bfd``, ``3_bftruncate`` and ``8_chunks``: the PR's result does not
  depend on how the window is cut.
* ``4_daily@base`` is a determinism probe. In v6.1.1 a call over a range runs
  the same one-day query per day as a call per day does, so the two base
  variants run identical SQL in different jobs. If they differ, the base is
  not deterministic, and a head difference must be read with that in mind.
  One construct can make it so: ``LEAD(first_pos_timestamp) OVER (PARTITION
  BY ssvid ORDER BY first_pos_timestamp)`` has no tie-break, on both sides.
  The default window's input has 50 groups of tied rows among the rows the
  overlap test uses (101 rows; query of 2026-12-09 on the staging datalake).
  Whether a tie changes a result depends on the rows; it is not known.

Any difference fails the run (exit 1), as in the other mode-equivalence
workflows.

Input and pin
-------------
Default input: ``gfw-int-ais-staging-datalake.segments_v1.segment_identity_daily``,
a staging datalake written by pipe-segment v6.1.1 (2,579,891 rows, 1.64 GB,
MONTH partitions on ``summary_timestamp`` from 2012-01 to 2026-11, clustered on
it; last modified 2026-12-06, so it may still change). ``--production-input``
reads production's table instead
(``gfw-int-ais-datalake.segments_v1.segment_identity_daily``, 268.6 GB);
``--source-table`` reads any other.

The input is pinned by copy before any call runs
(``dit.bq.pin_source_into_experiment``), over ``[start - (window_days - 1),
end]`` on ``summary_timestamp``. The lookback must be in the copy: without it
both sides would compute on truncated windows and could still agree. Every
call of every variant reads the copy. Its name holds a hash of the source's
full name (``pin_role``), since the staging and production inputs share their
table name; so ``--reuse-pin`` cannot pick up another source's copy. The copy
is capped at 50 GB by default (``--pin-max-gb``), well above the default
window's 4.9 GB on production's input.

Default window: 2024-12-25 to 2025-01-14, both included (21 days). It crosses
a month and a year boundary, so ``month`` chunks cut it in two, and its two
15-day chunks put a chunk edge inside the 30-day window. Every day of it and
of its lookback has rows (about 340 vessels and 650 to 1,000 rows a day,
2026-12-09). The copy is estimated at 74 MB (dry run, 2026-12-09).

Outputs and checks
------------------
* Each variant writes
  ``world-fishing-827.tech_great_expectations.segment_vessel_daily_<suffix>_<variant>``.
  The step deletes ``[start, end)`` from whatever table it is given, so any
  ``--dest-dataset`` other than ``tech_great_expectations`` is refused at
  argument parsing, before anything runs.
* The tables must be empty before the run (``dit.bq.require_empty_tables``):
  only an earlier run's ``--suffix`` can name existing tables.
* After the run every compared table must hold rows, and the keys ``seg_id,
  ssvid, day`` must be unique in each (one small query per table). A zero-row
  run proves nothing, and duplicated keys make table-check pair rows wrongly.
* The comparison is exact: table-check's default float tolerances (1e-15
  absolute, 1e-12 relative) are switched off (``dit.compare``'s ``exact``).
  The query adds no floats: counts are integer sums, timestamps MIN and MAX,
  each ``freq`` one division of two integers. The eight identity columns are
  non-repeated RECORDs, which table-check v0.3.1 flattens and compares field
  by field.

Images
------
The step needs no overlay: it stages nothing in a temp dataset. So the image
policy is the plain one, as for pipe-events (``dit.worker_image``):

* reviewed code (a commit merged into pipe-segment ``origin/main``) runs the
  default ``--image-tag``, production's v6.1.1 image;
* unreviewed code runs ``gcr.io/world-fishing-827/dit/pipe-segment:dit-<commit>``,
  built from the commit by a kaniko Cloud Build (the Dockerfile's ``prod``
  stage), or reused when it exists;
* an explicit ``--image-tag`` is always respected; ``--build-from-source``
  runs the working tree through ``docker compose`` (head only).

The docker runner records a dirty checkout as ``HEAD`` and makes no snapshot,
so an image of that commit lacks the uncommitted changes. The run then warns
loudly (``dit.git_info.warn_if_image_misses_dirty_tree``); only
``--build-from-source`` runs them.

This differs from DIT's two other pipe-segment workflows, which default to an
overlay image and never auto-build: their Beam steps need the overlay.

One refusal: reviewed code that is not v6.1.1 on the default image. Once the
PR is merged, a clean checkout of ``origin/main`` is reviewed, and the head
would run production's v6.1.1 image: base and head would be the same code
and the run would pass without testing anything. So a run on reviewed code
whose commit is not the one tagged v6.1.1 in the checkout stops before
pinning, unless ``--image-tag`` names its image. When the tag cannot be read
there, the run warns and goes on.

Run cache
---------
Each variant goes through ``dit.workflow.run_with_cache``: one output table
per record. The key holds the code (the head's commit and image digest; for
the base, its image digest), this file's sha1, and the parameters that decide
the output: the side, the window, every call's range and the pinned copy's
name. A new pin has a new name, so only a rerun with ``--reuse-pin`` can hit:
after a new PR commit, the base variants hit and the head variants run again.
``--no-cache`` recomputes. A head built from the working tree never reads the
cache (an uncommitted change is not in the key); its row is still written.
A base variant's row records the base image's provenance, not the
checkout's: v6.1.1's commit, reviewed, for production's image
(``base_provenance``).
Every record's table gets an expiry (30 days, 7 above 1 TiB).

Cloud Build
-----------
The build installs the pipeline checkout, and pipe-segment v6 requires Python
3.13 and Beam 2.78: run with ``DITBOX=py313 BEAM_VERSION=2.78.0``. The command
for PR #257 is in ``workflows/pipe_segment/README.md``.

Dates: ``--start`` and ``--end`` are inclusive, as in DIT's other
pipe-segment workflow; each call gets ``--end-date`` one day after its last
day, since pipe-segment's end is exclusive.

``--dry-run`` reports the image plan, the pin estimate, every call and the
comparisons, and creates nothing. ``--job-costs RUN_ID`` reads the bytes
billed and slot time of an earlier run's BigQuery jobs from the query log
(about 6 hours behind) and runs nothing else.

Example (the default: the PR's code in five shapes against v6.1.1)::

    dit run workflows/pipe_segment/segment_vessel_daily.py --experiment-id pr257 --parallel
"""
from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import functools
import hashlib
import logging
import os
import re
import subprocess
import sys
import uuid
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone

from google.cloud import bigquery

from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import git_info as dit_git_info
from dit import slices as dit_slices
from dit import workflow as dit_workflow
from dit.cache import CacheKey, resolve_worker_image_to_digest, sha1_of_workflow_file
from dit.runners import docker as dit_docker
from dit.snapshot import resolve_pipeline_commit
from dit.worker_image import pipeline_image_tag
from dit.workflow import (
    add_dataset_args,
    add_experiment_id_arg,
    add_modes_arg,
    add_no_cache_arg,
    resolve_run_context,
)

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Constants / defaults
# --------------------------------------------------------------------------

PIPELINE_NAME = "pipe-segment"
WORKFLOW_NAME = "workflows/pipe_segment/segment_vessel_daily.py"
#: The run cache's buster: an edit of this file invalidates its rows.
WORKFLOW_FILE_SHA1 = sha1_of_workflow_file(__file__)

PROJECT = "world-fishing-827"

#: DIT's step id (labels, logs) and pipe-segment's command for it.
STEP = "segment_vessel_daily"
COMMAND = "segment-vessel-daily"
CLI_ENTRYPOINT = "pipe-segment"

#: The pipe-segment release production's DAGs run (core_ais_v5,
#: core_ais_v5_backfill and core_vms_v5_daily at composer 728f967eb,
#: 2026-12-09), and its image. The image exists (read 2026-12-09); DIT only
#: pulls it.
PRODUCTION_VERSION = "v6.1.1"
PRODUCTION_IMAGE = (
    "us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-segment:" + PRODUCTION_VERSION
)
#: The commit tagged PRODUCTION_VERSION (``git rev-parse v6.1.1^{commit}``,
#: 2026-12-09): what a base row on PRODUCTION_IMAGE records. The full id, as
#: run rows record their commits elsewhere.
PRODUCTION_COMMIT = "81780b9c92c512a7f9d10d8609179117dac49d46"

#: The head's default image: production's. Reviewed code at v6.1.1 runs it;
#: unreviewed code gets an image built from its commit instead.
DEFAULT_IMAGE_TAG = PRODUCTION_IMAGE

#: The base's default image: production's release.
DEFAULT_BASE_IMAGE = PRODUCTION_IMAGE

#: The compose service of ``--build-from-source`` (pipe-segment's
#: ``docker-compose.yaml``: ``dev``, built from the ``dev`` stage) and the
#: named volume that holds the laptop's credentials.
COMPOSE_SERVICE = "dev"
GCP_VOLUME = "gcp:/root/.config"

#: The default input: the AIS staging datalake's table, as ``dit.cohorts``
#: names it. Written by pipe-segment v6.1.1. 2,579,891 rows, 1.64 GB, MONTH
#: partitions on summary_timestamp (2012-01 to 2026-11), clustered on it; last
#: modified 2026-12-06 (bq show and INFORMATION_SCHEMA.PARTITIONS, 2026-12-09).
DEFAULT_SOURCE_TABLE = dit_cohorts.STAGING_DATALAKE.table(dit_cohorts.ROLE_SEGMENT_IDENTITY_DAILY)

#: Production's input, what the AIS v5 DAG's task reads: 268.6 GB, 1.31
#: billion rows, same partitioning (bq show, 2026-12-09). Opt-in only.
PRODUCTION_SOURCE_TABLE = "gfw-int-ais-datalake.segments_v1.segment_identity_daily"

#: The column the step filters its input on, and the pin's window column.
SOURCE_WINDOW_COLUMN = "summary_timestamp"

#: The role in the pinned copy's name, before the source's hash (``pin_role``).
PIN_ROLE = "segment_vessel_daily"
DEFAULT_PIN_EXPIRATION_DAYS = 7
#: Cap of the copy, lower than DIT's 1 TB default: the default window's copy
#: is 0.074 GB on the staging datalake and 4.9 GB on production's input (dry
#: runs, 2026-12-09), so a mistyped wide window with --production-input is
#: refused instead of copied. --pin-max-gb raises it.
DEFAULT_PIN_MAX_GB = 50.0

#: pipe-segment's default ``--window-days`` (v6.1.1 and the PR head,
#: ``cli/commands/segment_vessel_daily.py``). The pin's lookback uses it
#: unless ``--window-days`` is given.
PIPELINE_WINDOW_DAYS = 30

#: Default window, both days included: 21 days across a month and a year
#: boundary. Every day of it and of its lookback has rows in the staging
#: datalake (2026-12-09).
DEFAULT_START = "2024-12-25"
DEFAULT_END = "2025-01-14"
DEFAULT_TAIL_DAYS = 3

#: Chunks of ``8_chunks``: 15 days, the range the VMS v5 daily DAG passes per
#: call (core_vms_v5_daily, 2026-12-09).
DEFAULT_CHUNKS = "15d"

MODE_BF = "1_bf"
MODE_BFD = "2_bfd"
MODE_BFTRUNCATE = "3_bftruncate"
MODE_DAILY = "4_daily"
MODE_CHUNKS = "8_chunks"

#: Modes selectable via --modes, in canonical order.
MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_DAILY, MODE_CHUNKS)

#: The modes that read --tail-days.
MODES_WITH_TAIL = (MODE_BFD, MODE_BFTRUNCATE)

SIDE_HEAD = "head"
SIDE_BASE = "base"
#: Base first, so that a base variant sorts first within its mode and
#: ``1_bf@base`` is the reference when selected.
SIDES = (SIDE_BASE, SIDE_HEAD)
SIDE_SEPARATOR = "@"

#: What a run without --modes executes: production's code over the whole
#: window (the reference) and per day (a determinism probe), and the head in
#: every shape.
DEFAULT_MODES = (
    f"{MODE_BF}{SIDE_SEPARATOR}{SIDE_BASE}",
    f"{MODE_DAILY}{SIDE_SEPARATOR}{SIDE_BASE}",
    MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_DAILY, MODE_CHUNKS,
)

#: The output table's name stem.
OUTPUT_TABLE = "segment_vessel_daily"

#: One row per segment, vessel and day: the query's final grouping is by
#: (target_day, ssvid, seg_id), and only rows whose day equals target_day are
#: kept. The keys identity_match_key.py compares this table on.
COMPARE_KEYS = ("seg_id", "ssvid", "day")

#: Cap of the key-uniqueness query of one output table. It reads three
#: columns; a production-input run of a few weeks reads well under 1 GB.
KEY_CHECK_MAX_BYTES = 10 * 10**9

#: ``--compare`` choices (``dit.workflow``).
COMPARE_REFERENCE = dit_workflow.COMPARE_REFERENCE
COMPARE_ALL_PAIRS = dit_workflow.COMPARE_ALL_PAIRS
COMPARE_CHOICES = dit_workflow.COMPARE_CHOICES

#: Stands for the commit in a base variant's cache key: the base runs
#: ``--base-image`` whatever the checkout holds, so the image digest alone
#: names its code.
BASE_SIDE_COMMIT = "base-image"

#: The query log ``--job-costs`` reads: every project's BigQuery jobs, with
#: their labels; about 6 hours behind.
QUERY_LOG = "world-fishing-827.tech_dq_monitoring.v_all_gcp_projects_queries"
#: A BigQuery dry run of ``job_costs_query`` over the default search window
#: (creation days 2026-12-06 to 2026-12-09, both included) estimated 0.48 GB
#: (2026-12-09).
JOB_COSTS_MAX_BYTES = 5 * 10**9
DEFAULT_JOB_COSTS_DAYS = 3
#: A run id, as ``resolve_run_context`` makes it.
RUN_ID_RE = re.compile(r"^[0-9a-f]{12}$")

#: What --suffix may hold: it ends up in table names.
SUFFIX_RE = re.compile(r"^[A-Za-z0-9_-]{1,200}$")
_TABLE_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")


# --------------------------------------------------------------------------
# Variants: (mode, side)
# --------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Variant:
    """How the window is cut into calls, and on which code they run."""

    mode: str
    side: str = SIDE_HEAD

    @property
    def label(self) -> str:
        """As typed in ``--modes``: ``4_daily``, ``1_bf@base``."""
        return self.mode if self.side == SIDE_HEAD else f"{self.mode}{SIDE_SEPARATOR}{self.side}"

    @property
    def tag(self) -> str:
        """Safe for table names and labels: ``4_daily``, ``1_bf_base``."""
        return self.mode if self.side == SIDE_HEAD else f"{self.mode}_{self.side}"


#: Every variant in canonical order: by mode, then base before head.
ALL_VARIANTS = tuple(Variant(mode, side) for mode in MODES for side in SIDES)


def parse_variants(raw: str) -> list[Variant]:
    """The variants ``--modes`` selects (``mode[@base]``), in canonical order.
    Duplicates collapse. An empty or unknown entry raises ``SystemExit``
    naming the valid choices, before any cloud call: a typo that ran nothing
    would read as a passing run."""
    entries = [entry.strip() for entry in raw.split(",") if entry.strip()]
    valid = (
        f"valid modes: {','.join(MODES)}, each optionally followed by "
        f"'{SIDE_SEPARATOR}{SIDE_BASE}' to run on --base-image"
    )
    if not entries:
        raise SystemExit(f"error: --modes must name at least one mode; {valid}")

    def split(entry: str) -> tuple[str, str]:
        mode, at, side = entry.partition(SIDE_SEPARATOR)
        return mode.strip(), side.strip() if at else SIDE_HEAD

    parts = {entry: split(entry) for entry in entries}
    unknown = [
        entry for entry, (mode, side) in parts.items() if mode not in MODES or side not in SIDES
    ]
    if unknown:
        raise SystemExit(f"error: unknown mode(s) {','.join(unknown)}; {valid}")
    selected = {Variant(mode, side) for mode, side in parts.values()}
    return [variant for variant in ALL_VARIANTS if variant in selected]


# --------------------------------------------------------------------------
# The plan: which calls a variant runs, over which days
# --------------------------------------------------------------------------

Slice = dit_slices.Slice  # first and last day of one call, both included


def plan_slices(
    mode: str, start: date, end: date, *, tail_days: int, chunks: dit_slices.SliceSpec,
) -> tuple[Slice, ...]:
    """The days of each call of ``mode`` over ``[start, end]``, in run order. Pure.
    ``--tail-days 0`` gives no tail: ``2_bfd`` and ``3_bftruncate`` are then
    one call over the window, as ``1_bf``."""
    def tail() -> tuple[Slice, ...]:
        return dit_slices.by_day(end - timedelta(days=tail_days - 1), end)

    if mode == MODE_BF:
        return ((start, end),)
    if mode == MODE_BFD:
        return ((start, end - timedelta(days=tail_days)), *tail())
    if mode == MODE_BFTRUNCATE:
        return ((start, end), *tail())
    if mode == MODE_DAILY:
        return dit_slices.by_day(start, end)
    if mode == MODE_CHUNKS:
        return dit_slices.plan(chunks, start, end)
    raise ValueError(f"unknown mode {mode!r}")


@dataclasses.dataclass(frozen=True)
class Job:
    """One call of a variant: its place in the variant's order and its days."""

    variant: Variant
    iteration: int
    total: int
    start: date
    end: date

    @property
    def end_exclusive(self) -> date:
        """pipe-segment's ``--end-date``: the day after the last day."""
        return self.end + timedelta(days=1)

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1


def plan_jobs(
    variant: Variant, start: date, end: date, *, tail_days: int, chunks: dit_slices.SliceSpec,
) -> tuple[Job, ...]:
    """The calls of ``variant`` over ``[start, end]``, in run order. Pure.

    ``ValueError`` unless they cover the window with no gap and end on its
    last day (``dit.slices.check_chain``). The step carries no state from one
    call to the next (each reads only the input), so the order does not
    matter for its output; the check is what guarantees that every day of
    the window is written."""
    slices = plan_slices(variant.mode, start, end, tail_days=tail_days, chunks=chunks)
    dit_slices.check_chain(slices, start=start, end=end)
    return tuple(
        Job(variant, iteration, len(slices), first, last)
        for iteration, (first, last) in enumerate(slices, start=1)
    )


def _plans(args: argparse.Namespace) -> dict[Variant, tuple[Job, ...]]:
    start, end = args.date_range
    return {
        variant: plan_jobs(variant, start, end, tail_days=args.tail_days, chunks=args.chunks)
        for variant in args.variants
    }


def window_days(args: argparse.Namespace) -> int:
    """The window every call uses: ``--window-days``, else pipe-segment's default."""
    return args.window_days if args.window_days is not None else PIPELINE_WINDOW_DAYS


def pin_window(start: date, end: date, days: int) -> dit_bq.SourceWindow:
    """What the calls over ``[start, end]`` read: ``[start - (days - 1), end]``
    on ``summary_timestamp``, as the half-open window of the copy. Pure.

    v6.1.1 reads ``[day - (days - 1), day]`` for each day; the PR reads the
    union of those for its range in one query
    (``segment_vessel_daily.sql.j2``). Either way no call reads outside
    this."""
    return dit_bq.SourceWindow(
        column=SOURCE_WINDOW_COLUMN,
        start=start - timedelta(days=days - 1),
        end=end + timedelta(days=1),
    )


# --------------------------------------------------------------------------
# Names and labels
# --------------------------------------------------------------------------

def _resolve_suffix(args: argparse.Namespace) -> str:
    """``<experiment_id>_<commit>_<uuid>``, or ``--suffix`` as given."""
    if args.suffix:
        return args.suffix
    return f"{args.experiment_id}_{args.commit_sha}_{uuid.uuid4().hex[:6]}"


def output_table(args: argparse.Namespace, suffix: str, variant: Variant) -> str:
    """``<project>.<dataset>.segment_vessel_daily_<suffix>_<variant tag>``.
    ``ValueError`` for a name BigQuery would read as something else."""
    name = f"{OUTPUT_TABLE}_{suffix.replace('-', '_')}_{variant.tag}"
    if not _TABLE_NAME_RE.match(name):
        raise ValueError(f"unsafe output table name {name!r}")
    return f"{PROJECT}.{args.dest_dataset}.{name}"


def _label_value(value: str) -> str:
    """``value`` as a BigQuery label value: ``[a-z0-9_-]``, at most 63 characters."""
    return re.sub(r"[^a-z0-9_-]", "-", value.lower())[:63]


def job_labels(args: argparse.Namespace, job: Job) -> list[str]:
    """``--labels`` of one call, one ``--labels=k=v`` per pair. pipe-segment
    requires them (gfw-common's ``labels_option``, ``required=True``) and puts
    them on its query jobs and its output table. ``dit_run_id`` is what
    ``--job-costs`` finds a run's jobs by."""
    variant = job.variant
    pairs = (
        ("environment", "develop"),
        ("resource_creator", "dit"),
        ("step", STEP),
        ("experiment_id", _label_value(args.experiment_id)),
        ("dit_workflow", "pipe_segment_segment_vessel_daily"),
        ("dit_mode", variant.mode),
        ("dit_side", variant.side),
        ("dit_iteration", str(job.iteration)),
        ("dit_total_iterations", str(job.total)),
        ("dit_slice_start", job.start.isoformat()),
        ("dit_slice_end", job.end.isoformat()),
        ("dit_run_id", _label_value(args.run_id)),
        ("dit_commit_sha", _label_value(args.commit_sha)),
    )
    return [f"--labels={key}={value}" for key, value in pairs]


# --------------------------------------------------------------------------
# argv of one call
# --------------------------------------------------------------------------

def job_argv(args: argparse.Namespace, job: Job, *, suffix: str, source: str) -> list[str]:
    """``pipe-segment segment-vessel-daily`` for ``job``, after the entrypoint. Pure.

    In the order production's task passes them (core_ais_v5): labels,
    ``--no-rich-logging``, ``--project``, the dates, the input, the output.
    ``--window-days`` only when given: production passes none. pipe-segment
    rejects unknown flags in this command (``allow_unknown=False``), so a
    wrong flag fails the call instead of being ignored."""
    return [
        COMMAND,
        *job_labels(args, job),
        "--no-rich-logging",
        f"--project={PROJECT}",
        f"--start-date={job.start.isoformat()}",
        f"--end-date={job.end_exclusive.isoformat()}",
        f"--bq-in-segment-identity-daily={source}",
        f"--bq-out-segment-vessel-daily={output_table(args, suffix, job.variant)}",
        *([f"--window-days={args.window_days}"] if args.window_days is not None else []),
    ]


def describe_job(args: argparse.Namespace, job: Job, *, suffix: str) -> str:
    """One line saying what ``job`` covers, reads and writes (for the plan)."""
    span = (f"{job.start}" if job.days == 1 else f"{job.start}..{job.end}") + f" ({job.days}d)"
    lookback = job.start - timedelta(days=window_days(args) - 1)
    return (
        f"{job.variant.label} call {job.iteration}/{job.total}: {span}; reads the copy over "
        f"{lookback}..{job.end}; deletes and writes those days of "
        f"{output_table(args, suffix, job.variant)}"
    )


# --------------------------------------------------------------------------
# Running
# --------------------------------------------------------------------------

def variant_image(args: argparse.Namespace, variant: Variant) -> str:
    """The image ``variant`` runs: ``--base-image`` for the base, the head's
    resolved image otherwise."""
    return args.base_image if variant.side == SIDE_BASE else args.image_tag


def _from_source(args: argparse.Namespace, variant: Variant) -> bool:
    """Whether ``variant`` runs the working tree (``--build-from-source``,
    head only)."""
    return variant.side == SIDE_HEAD and args.build_from_source


def _compose_project_name(experiment_id: str, variant: Variant) -> str:
    """``dit-pipe-segment-svd-<experiment id>-<variant tag>``, in the
    characters compose accepts; the runner adds a random part per call."""
    raw = f"dit-pipe-segment-svd-{experiment_id}-{variant.tag}"
    return re.sub(r"[^a-z0-9_-]", "-", raw.lower())


def _docker_run_kwargs(args: argparse.Namespace, variant: Variant) -> dict:
    """Keyword arguments of ``dit_docker.run``. The project is passed on the
    command line (``--project``); pipe-segment builds its BigQuery client
    with it, so no container variable is needed."""
    return {
        "entrypoint": CLI_ENTRYPOINT,
        "volumes": [GCP_VOLUME],
        "service": COMPOSE_SERVICE,
        "build_from_source": _from_source(args, variant),
        "project_name": _compose_project_name(args.experiment_id, variant),
    }


class JobFailed(SystemExit):
    """A call exited non-zero. A ``SystemExit``, so the run ends with its
    message; the variant's run record is still written (``RECORDED_FAILURES``)."""


#: Failures after which a variant's row is written with status ``failed``, so
#: ``make dit-cancel`` finds the table it may have half written.
RECORDED_FAILURES: tuple[type[BaseException], ...] = (Exception, JobFailed)


def run_variant(args: argparse.Namespace, variant: Variant, *, suffix: str, source: str) -> None:
    """Run ``variant``'s calls one after the other; the first failure ends it."""
    start, end = args.date_range
    image = variant_image(args, variant)
    for job in plan_jobs(variant, start, end, tail_days=args.tail_days, chunks=args.chunks):
        logger.info("%s", describe_job(args, job, suffix=suffix))
        rc = dit_docker.run(
            image, job_argv(args, job, suffix=suffix, source=source),
            **_docker_run_kwargs(args, variant),
        )
        if rc != 0:
            raise JobFailed(
                f"segment-vessel-daily failed (rc={rc}): {variant.label} call "
                f"{job.iteration}/{job.total} [{job.start}, {job.end}]. Its later calls were "
                f"not run; its table holds what the calls before it wrote."
            )


# --------------------------------------------------------------------------
# Run cache
# --------------------------------------------------------------------------

def canonical_params_dict(args: argparse.Namespace, variant: Variant, *, source: str) -> dict:
    """What decides a variant's output, besides its code: the side, the
    window, every call's days (which hold ``--tail-days`` and ``--chunks``),
    the window length and the pinned copy's name (experiment id, source
    table, window and pin stamp). Runner-only settings are left out."""
    start, end = args.date_range
    jobs = plan_jobs(variant, start, end, tail_days=args.tail_days, chunks=args.chunks)
    params: dict = {
        "mode": variant.mode,
        "side": variant.side,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "slices": tuple([job.start.isoformat(), job.end.isoformat()] for job in jobs),
        "window_days": args.window_days,
        "source": source,
    }
    if _from_source(args, variant):
        params["build_from_source"] = True
    return params


def cache_key(args: argparse.Namespace, variant: Variant, *, source: str) -> CacheKey:
    """The run-cache key of ``variant``. The head is named by its commit and
    image digest; the base by its image digest alone (``BASE_SIDE_COMMIT``)."""
    params = canonical_params_dict(args, variant, source=source)
    if variant.side == SIDE_BASE:
        return CacheKey(
            pipeline_commit=BASE_SIDE_COMMIT, worker_image_digest=args.base_image_digest,
            workflow_file_sha1=WORKFLOW_FILE_SHA1, params=params,
        )
    return CacheKey(
        pipeline_commit=args.commit_sha, worker_image_digest=args.head_image_digest,
        workflow_file_sha1=WORKFLOW_FILE_SHA1, params=params,
    )


def base_provenance(base_image: str) -> tuple[str, bool]:
    """``(pipeline_commit, unreviewed)`` that a base variant's ``dit_runs``
    row records. Pure.

    The table was written by the base image, not by the checkout, so the
    row must not carry the checkout's commit. Production's default image is
    the release v6.1.1: its commit, reviewed. Of any other ``--base-image``
    DIT knows neither commit nor review state: ``BASE_SIDE_COMMIT``, and
    unreviewed, as ``dit.snapshot.is_unreviewed`` answers when unsure."""
    if base_image == PRODUCTION_IMAGE:
        return PRODUCTION_COMMIT, False
    return BASE_SIDE_COMMIT, True


def variant_context(args: argparse.Namespace, variant: Variant):
    """The run context a variant's row is written from. A base variant's
    replaces the commit, review state, snapshot parent and image with the
    base image's (:func:`base_provenance`); the run id stays the run's, so
    ``make dit-cancel`` finds every row of the run."""
    ctx = args.run_context
    if variant.side != SIDE_BASE:
        return ctx
    commit, unreviewed = base_provenance(args.base_image)
    return dataclasses.replace(
        ctx, pipeline_commit=commit, unreviewed=unreviewed, pipeline_commit_parent=None,
        worker_image=args.base_image, worker_image_digest=args.base_image_digest,
    )


def run_variant_cached(
    args: argparse.Namespace, variant: Variant, *, suffix: str, source: str,
) -> str:
    """Run ``variant`` through the run cache; return the table to compare
    (an earlier run's on a hit). A base variant's row records the base
    image's provenance (:func:`variant_context`)."""
    ctx = variant_context(args, variant)
    return dit_workflow.run_with_cache(
        run_variant,
        ctx=ctx,
        workflow=WORKFLOW_NAME,
        pipeline=PIPELINE_NAME,
        experiment_id=args.experiment_id,
        cache_key=cache_key(args, variant, source=source),
        output_fqn=output_table(args, suffix, variant),
        execute_kwargs={"args": args, "variant": variant, "suffix": suffix, "source": source},
        log_label=variant.label,
        use_cache=not args.no_cache and not _from_source(args, variant),
        record_failures=RECORDED_FAILURES,
        output_expiration_days=args.output_expiration_days,
    )


def run_all(args: argparse.Namespace, *, suffix: str, source: str) -> dict[Variant, str]:
    """Every selected variant, in order or in parallel threads; returns each
    variant's table to compare. In parallel, the others run to completion
    before a failure is raised."""
    run = functools.partial(run_variant_cached, args, suffix=suffix, source=source)
    if not args.parallel:
        return {variant: run(variant) for variant in args.variants}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(args.variants)) as pool:
        futures = {variant: pool.submit(run, variant) for variant in args.variants}
    return {variant: future.result() for variant, future in futures.items()}


def _image_digest(image: str) -> str:
    """``image`` as a digest for the cache key, or the tag when that fails."""
    try:
        return resolve_worker_image_to_digest(image)
    except RuntimeError as exc:
        logger.warning("could not resolve %s to a digest (%s); the cache key uses the tag, "
                       "so a moved tag could give a wrong hit. Pass --no-cache in doubt.",
                       image, exc)
        return image


# --------------------------------------------------------------------------
# Tables before and after
# --------------------------------------------------------------------------

#: Those of ``fqns`` that exist and hold rows (free metadata reads).
nonempty_tables = dit_bq.nonempty_tables

_EMPTY_OUTPUTS_WHY = (
    "A variant writes into an empty table of its own. A table that already holds rows was "
    "written by an earlier run with this --suffix: days outside the window would stay and "
    "show as differences, and the step would delete that run's rows of the window. Use "
    "another --suffix (or none), drop the tables, or pass --skip-pipelines to compare them "
    "as they are."
)


def require_empty_outputs(args: argparse.Namespace, suffix: str) -> None:
    """Refuse to run when one of the variants' tables already holds rows."""
    dit_bq.require_empty_tables(
        [output_table(args, suffix, variant) for variant in args.variants],
        why=_EMPTY_OUTPUTS_WHY, nonempty=nonempty_tables,
    )


def duplicate_keys_query(fqn: str) -> str:
    """How many ``(seg_id, ssvid, day)`` keys occur more than once in ``fqn``. Pure."""
    keys = ", ".join(COMPARE_KEYS)
    return (
        f"SELECT COUNT(*) AS duplicated_keys FROM ("
        f"SELECT {keys}, COUNT(*) AS n FROM `{fqn}` GROUP BY {keys} HAVING COUNT(*) > 1)"
    )


def count_duplicate_keys(fqn: str) -> int:
    """Run :func:`duplicate_keys_query`, capped at ``KEY_CHECK_MAX_BYTES``."""
    client = bigquery.Client(project=PROJECT)
    job = client.query(
        duplicate_keys_query(fqn),
        job_config=bigquery.QueryJobConfig(maximum_bytes_billed=KEY_CHECK_MAX_BYTES),
    )
    (row,) = list(job.result())
    return int(row["duplicated_keys"])


def output_problems(tables: Mapping[Variant, str]) -> list[str]:
    """What makes the comparison of ``tables`` meaningless: a table without
    rows, or with duplicated keys. Empty when there is nothing."""
    unique = list(dict.fromkeys(tables.values()))
    with_rows = set(nonempty_tables(unique, project=PROJECT))
    problems = [
        f"{variant.label}: {fqn} holds no rows; a run on zero rows proves nothing"
        for variant, fqn in tables.items() if fqn not in with_rows
    ]
    duplicated = {fqn: count_duplicate_keys(fqn) for fqn in unique if fqn in with_rows}
    problems += [
        f"{variant.label}: {fqn} has {duplicated[fqn]} key(s) ({', '.join(COMPARE_KEYS)}) that "
        f"occur more than once; table-check cannot pair its rows"
        for variant, fqn in tables.items() if duplicated.get(fqn)
    ]
    return problems


# --------------------------------------------------------------------------
# Comparison
# --------------------------------------------------------------------------

#: (variant a, variant b) -> table-check verdict (0 identical, else different).
Verdicts = dict[tuple[Variant, Variant], int]


def compare_all(args: argparse.Namespace, tables: Mapping[Variant, str]) -> Verdicts:
    """Compare the pairs of ``--compare`` on the keys, exactly."""
    verdicts: Verdicts = {}
    for a, b in dit_workflow.comparison_pairs(args.variants, args.compare):
        rc = dit_compare.compare_tables(tables[a], tables[b], keys=COMPARE_KEYS, exact=True)
        verdicts[(a, b)] = rc
        logger.info("compare %s vs %s -> rc=%s", a.label, b.label, rc)
    return verdicts


def summarize(verdicts: Verdicts) -> str:
    lines = ["", "pipe-segment segment-vessel-daily summary:"]
    lines += [
        f"  {a.label} vs {b.label}  -> {'IDENTICAL' if rc == 0 else 'DIFFERENT'}"
        for (a, b), rc in verdicts.items()
    ]
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Images
# --------------------------------------------------------------------------

def _has_side(args: argparse.Namespace, side: str) -> bool:
    return any(variant.side == side for variant in args.variants)


def planned_head_image(args: argparse.Namespace, commit: str, unreviewed: bool) -> str:
    """What the head would run, as ``resolve_run_context`` resolves it, for
    the plan of a dry run. Pure."""
    if args.build_from_source:
        return "the working tree, built by docker compose (--build-from-source)"
    if args.image_tag != DEFAULT_IMAGE_TAG:
        return args.image_tag
    if unreviewed:
        return (f"{pipeline_image_tag(PIPELINE_NAME, commit)} (built from commit {commit} "
                f"unless it exists)")
    return DEFAULT_IMAGE_TAG


def _tag_commit(repo_dir: str, tag: str) -> str | None:
    """The full commit ``tag`` names in the checkout, or ``None``."""
    result = subprocess.run(
        ["git", "-C", repo_dir, "rev-parse", "--verify", "--quiet", f"{tag}^{{commit}}"],
        capture_output=True, text=True, check=False,
    )
    return (result.stdout.strip() or None) if result.returncode == 0 else None


def check_reviewed_head(
    args: argparse.Namespace, *, commit: str, unreviewed: bool, head_image: str,
    tag_commit: str | None,
) -> None:
    """Refuse a head that would run production's image on code that is not
    production's release. Pure apart from the log.

    Reviewed code runs the default image whatever its commit. When that
    commit is not the one tagged ``PRODUCTION_VERSION`` (e.g. ``origin/main``
    after the PR is merged), the head would run v6.1.1, the base's code, and
    the run would pass without testing the checkout. Nothing to check for
    unreviewed code (its image is built from its commit), an explicit
    ``--image-tag``, ``--build-from-source``, a run without head variants or
    a compare-only run."""
    if (args.skip_pipelines or args.build_from_source or unreviewed
            or head_image != DEFAULT_IMAGE_TAG or not _has_side(args, SIDE_HEAD)):
        return
    if tag_commit is None:
        logger.warning(
            "cannot read tag %s in the pipe-segment checkout: not checked that the reviewed "
            "commit %s is the code of the head's image %s", PRODUCTION_VERSION, commit,
            DEFAULT_IMAGE_TAG,
        )
        return
    # A commit is matched by prefix (a short sha), never by fewer than 7 characters.
    if len(commit) >= 7 and tag_commit.startswith(commit):
        return
    raise SystemExit(
        f"error: the pipe-segment checkout is reviewed code at {commit}, not "
        f"{PRODUCTION_VERSION} ({tag_commit[:12]}), and the head would run DIT's default image, "
        f"production's {PRODUCTION_VERSION}:\n  {DEFAULT_IMAGE_TAG}\n"
        f"The head would run the base's code, and the comparison would test nothing. Choose "
        f"one:\n"
        f"  - pass an image of {commit} as --image-tag (a release image, or one built from the "
        f"commit);\n"
        f"  - check out {PRODUCTION_VERSION} to compare the release with itself;\n"
        f"  - run the working tree with --build-from-source."
    )


def check_base_image(args: argparse.Namespace) -> None:
    """``--base-image`` given without an ``@base`` entry would run nothing on
    it, and the run would read as if a base had been compared."""
    if args.base_image_given and not _has_side(args, SIDE_BASE):
        raise SystemExit(
            f"error: --base-image is given, but no --modes entry ends in "
            f"'{SIDE_SEPARATOR}{SIDE_BASE}', so nothing would run on it. Add one, e.g. "
            f"{MODE_BF}{SIDE_SEPARATOR}{SIDE_BASE}."
        )


def _no_images(pipeline_commit: str, unreviewed: bool) -> None:
    """``check_images`` of a run that executes no head image (compare-only, or
    base variants only): nothing to build."""


# --------------------------------------------------------------------------
# Pin
# --------------------------------------------------------------------------

def pin_role(source_table: str) -> str:
    """The role in the copy's name: ``PIN_ROLE`` and 8 hex characters of the
    sha1 of the source's full name. Pure.

    A copy's name holds only the source's table name, and the staging and
    production inputs are both ``segment_identity_daily``. Without the hash,
    ``--reuse-pin`` with another source would find the first run's copy and
    read it silently, and the run cache, keyed by the copy's name, would mix
    the two."""
    digest = hashlib.sha1(source_table.encode("utf-8")).hexdigest()[:8]
    return f"{PIN_ROLE}_{digest}"


def _pin(args: argparse.Namespace) -> str:
    """Copy the input over :func:`pin_window` at run start, or with
    ``--reuse-pin`` check an earlier run's copy. With ``--dry-run`` the copy
    is only dry-run. Returns the copy's name."""
    start, end = args.date_range
    window = pin_window(start, end, window_days(args))
    role = pin_role(args.source_table)
    reuse = args.reuse_pin is not None
    pinned_at = (
        dit_bq.parse_pin_stamp(args.reuse_pin) if reuse
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    logger.info("pin stamp: %s (%s); source %s over [%s, %s) on %s",
                dit_bq.format_pin_stamp(pinned_at), "reused" if reuse else "a new copy",
                args.source_table, window.start, window.end, window.column)
    if reuse:
        name = dit_bq.pinned_source_fqn(
            args.source_table, experiment_id=args.experiment_id, role=role,
            pinned_at=pinned_at, window=window, project=PROJECT,
        )
        return dit_bq.require_pinned_source(name, project=PROJECT)
    copy = dit_bq.pin_source_into_experiment(
        args.source_table,
        experiment_id=args.experiment_id,
        role=role,
        pinned_at=pinned_at,
        window=window,
        expiration_days=args.pin_expiration_days,
        max_bytes=int(args.pin_max_gb * 1e9),
        dry_run=args.dry_run,
        project=PROJECT,
    )
    if not args.dry_run:
        logger.info("pinned: %s; to rerun on this copy, pass --reuse-pin %s",
                    copy, dit_bq.format_pin_stamp(pinned_at))
    return copy


# --------------------------------------------------------------------------
# Job costs from the query log
# --------------------------------------------------------------------------

def job_costs_query() -> str:
    """Bytes billed, slot time and elapsed time of a run's BigQuery jobs, per
    side, mode and statement, from ``QUERY_LOG``. Parameters: ``@run_id``,
    ``@first_day``, ``@last_day`` (days of the jobs' creation, both
    included). Pure."""
    def label(key: str) -> str:
        return f"(SELECT l.value FROM UNNEST(labels) AS l WHERE l.key = '{key}')"

    return (
        f"SELECT {label('dit_side')} AS side, {label('dit_mode')} AS mode, statement_type, "
        f"COUNT(*) AS jobs, SUM(total_bytes_billed) AS bytes_billed, "
        f"SUM(total_slot_ms) AS slot_ms, "
        f"SUM(TIMESTAMP_DIFF(end_time, start_time, MILLISECOND)) AS elapsed_ms "
        f"FROM `{QUERY_LOG}` "
        f"WHERE DATE(creation_time) BETWEEN @first_day AND @last_day "
        f"AND EXISTS (SELECT 1 FROM UNNEST(labels) AS l "
        f"WHERE l.key = 'dit_run_id' AND l.value = @run_id) "
        f"GROUP BY side, mode, statement_type "
        f"ORDER BY side, mode, statement_type"
    )


def job_costs_window(today: date, days: int) -> tuple[date, date]:
    """The creation days searched: the last ``days`` days through today. Pure."""
    return today - timedelta(days=days), today


def report_job_costs(run_id: str, *, days: int, today: date | None = None) -> int:
    """Print a run's job costs from the query log. Reads up to
    ``JOB_COSTS_MAX_BYTES``. The log is about 6 hours behind, so a fresh run
    shows nothing yet."""
    first, last = job_costs_window(today or datetime.now(timezone.utc).date(), days)
    client = bigquery.Client(project=PROJECT)
    rows = list(client.query(
        job_costs_query(),
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=JOB_COSTS_MAX_BYTES,
            query_parameters=[
                bigquery.ScalarQueryParameter("run_id", "STRING", run_id),
                bigquery.ScalarQueryParameter("first_day", "DATE", first),
                bigquery.ScalarQueryParameter("last_day", "DATE", last),
            ],
        ),
    ).result())
    print(format_job_costs(run_id, rows, first, last))
    return 0


def format_job_costs(run_id: str, rows: Sequence[Mapping], first: date, last: date) -> str:
    """The rows of :func:`job_costs_query` as a table with totals. Pure."""
    head = f"BigQuery jobs of run {run_id}, created {first}..{last} ({QUERY_LOG}):"
    if not rows:
        return (f"{head}\n  none found. The log is about 6 hours behind; widen "
                f"--job-costs-days for an older run.")
    lines = [head, f"  {'side':<5} {'mode':<13} {'statement':<10} {'jobs':>5} "
                   f"{'GB billed':>10} {'slot s':>9} {'elapsed s':>10}"]

    def number(row: Mapping, key: str) -> int:
        return int(row[key] or 0)

    for row in rows:
        side, mode, statement = (row[key] or "-" for key in ("side", "mode", "statement_type"))
        lines.append(
            f"  {side:<5} {mode:<13} {statement:<10} "
            f"{number(row, 'jobs'):>5} {number(row, 'bytes_billed') / 1e9:>10.3f} "
            f"{number(row, 'slot_ms') / 1e3:>9.1f} {number(row, 'elapsed_ms') / 1e3:>10.1f}"
        )
    total = {key: sum(number(row, key) for row in rows)
             for key in ("jobs", "bytes_billed", "slot_ms", "elapsed_ms")}
    lines.append(
        f"  {'total':<30} {total['jobs']:>5} {total['bytes_billed'] / 1e9:>10.3f} "
        f"{total['slot_ms'] / 1e3:>9.1f} {total['elapsed_ms'] / 1e3:>10.1f}"
    )
    return "\n".join(lines)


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
        description="Mode equivalence, base against head, of pipe-segment's "
                    "segment-vessel-daily step.",
    )
    add_modes_arg(
        p, choices=MODES, default=DEFAULT_MODES, cached=True,
        help_suffix=(
            f"An entry is a mode, run on the head, or mode{SIDE_SEPARATOR}{SIDE_BASE} to run "
            f"on --base-image. Every variant is compared with the first selected, by default "
            f"{MODE_BF}{SIDE_SEPARATOR}{SIDE_BASE} (see --compare). {MODE_CHUNKS} cuts the "
            f"window as --chunks says."
        ),
    )
    p.add_argument("--compare", choices=COMPARE_CHOICES, default=COMPARE_REFERENCE,
                   help=f"{COMPARE_REFERENCE}: each variant with the first selected (default). "
                        f"{COMPARE_ALL_PAIRS}: every pair.")
    p.add_argument("--start", default=DEFAULT_START,
                   help=f"First day of the window, inclusive. Default {DEFAULT_START}.")
    p.add_argument("--end", default=DEFAULT_END,
                   help=f"Last day of the window, inclusive (each call gets --end-date the day "
                        f"after its last day). Default {DEFAULT_END}.")
    p.add_argument("--tail-days", type=int, default=DEFAULT_TAIL_DAYS,
                   help=f"Days at the end of the window that {MODE_BFD} and {MODE_BFTRUNCATE} "
                        f"run one call each. Default {DEFAULT_TAIL_DAYS}.")
    p.add_argument("--chunks", default=DEFAULT_CHUNKS,
                   help=f"How {MODE_CHUNKS} cuts the window: {dit_slices.SPEC_HELP} Default "
                        f"{DEFAULT_CHUNKS}, the range the VMS v5 daily DAG passes per call.")
    p.add_argument("--window-days", type=int, default=None, metavar="N",
                   help=f"Passed to every call of both sides as --window-days, and used for the "
                        f"pin's lookback. Default: not passed; pipe-segment's default, "
                        f"{PIPELINE_WINDOW_DAYS}, as production runs it.")
    source = p.add_mutually_exclusive_group()
    source.add_argument("--source-table", default=None, metavar="FQN",
                        help=f"segment_identity_daily to read, pinned by copy. Default: "
                             f"{DEFAULT_SOURCE_TABLE} (the AIS staging datalake). Must be "
                             f"partitioned on {SOURCE_WINDOW_COLUMN}.")
    source.add_argument("--production-input", action="store_true",
                        help=f"Pin production's input instead: {PRODUCTION_SOURCE_TABLE}, what "
                             f"the AIS v5 DAG reads (268.6 GB in all; the default window's copy "
                             f"is estimated at 4.9 GB). Reads production; writes only the copy "
                             f"in {dit_bq.EXPIRY_DATASET}.")
    p.add_argument("--reuse-pin", default=None, metavar="STAMP",
                   help="Reuse the copy of an earlier run with the same --experiment-id, "
                        "window and source (STAMP is the pin stamp it logged, e.g. "
                        "20261209t101500z). Needed for a cache hit.")
    p.add_argument("--pin-expiration-days", type=int, default=DEFAULT_PIN_EXPIRATION_DAYS,
                   help=f"Days until the copy expires. Default {DEFAULT_PIN_EXPIRATION_DAYS}.")
    p.add_argument("--pin-max-gb", type=float, default=DEFAULT_PIN_MAX_GB,
                   help=f"Refuse a copy above this many GB, checked by a dry run. Default "
                        f"{DEFAULT_PIN_MAX_GB:g}.")
    p.add_argument("--image-tag", default=DEFAULT_IMAGE_TAG,
                   help=f"The head's image. Default: production's {PRODUCTION_VERSION} "
                        f"({DEFAULT_IMAGE_TAG}) for reviewed code at {PRODUCTION_VERSION}; for "
                        f"unreviewed code an image is built from the commit instead.")
    p.add_argument("--base-image", default=None, metavar="IMAGE",
                   help=f"The image the '{SIDE_SEPARATOR}{SIDE_BASE}' entries run. Default: "
                        f"production's {PRODUCTION_VERSION} ({DEFAULT_BASE_IMAGE}).")
    p.add_argument("--build-from-source", action="store_true",
                   help="Run the head from the working tree (docker compose, service dev) "
                        "instead of an image. The base still runs --base-image.")
    add_dataset_args(p)
    add_no_cache_arg(p)
    add_experiment_id_arg(p)
    p.add_argument("--suffix", default=None,
                   help="Output-table suffix; generated from the experiment id, the "
                        "pipe-segment commit and a random part when omitted. '-' becomes "
                        "'_' in table names, so a-b and a_b name the same tables. Run one "
                        "run per suffix at a time: two runs that start together can both "
                        "find the tables empty and overwrite each other's days.")
    p.add_argument("--require-clean", action="store_true",
                   help="Error on a dirty tree instead of recording HEAD as unreviewed.")
    p.add_argument("--skip-pipelines", action="store_true",
                   help="Run nothing; check and compare the tables of --suffix (required).")
    p.add_argument("--skip-comparisons", action="store_true",
                   help="Only run the calls: no checks of the tables, no comparison.")
    p.add_argument("--parallel", action="store_true",
                   help="Run the variants in parallel threads; the calls of one variant "
                        "always run in order. When one fails, the others still finish before "
                        "the error is raised, and nothing is compared.")
    p.add_argument("--dry-run", action="store_true",
                   help="Report the images, the pin estimate (a BigQuery dry run), every call "
                        "and the comparisons, and stop. Creates nothing.")
    p.add_argument("--job-costs", default=None, metavar="RUN_ID",
                   help=f"Run nothing; print bytes billed, slot time and elapsed time of the "
                        f"BigQuery jobs of run RUN_ID (its 12-hex run_id), per side and mode, "
                        f"from {QUERY_LOG}. That log is about 6 hours behind.")
    p.add_argument("--job-costs-days", type=int, default=DEFAULT_JOB_COSTS_DAYS, metavar="N",
                   help=f"With --job-costs: search jobs created in the last N days. Default "
                        f"{DEFAULT_JOB_COSTS_DAYS}.")
    args = p.parse_args(argv)

    if args.job_costs is not None:
        if not RUN_ID_RE.match(args.job_costs):
            raise SystemExit(f"--job-costs: {args.job_costs!r} is not a run id (12 hex characters)")
        if args.job_costs_days < 1:
            raise SystemExit(f"--job-costs-days must be >= 1; got {args.job_costs_days}")
        return args

    args.variants = parse_variants(args.modes)
    args.base_image_given = args.base_image is not None
    args.base_image = args.base_image or DEFAULT_BASE_IMAGE
    check_base_image(args)
    args.source_table = (
        PRODUCTION_SOURCE_TABLE if args.production_input
        else args.source_table or DEFAULT_SOURCE_TABLE
    )
    args.date_range = (_parse_date(args.start, "--start"), _parse_date(args.end, "--end"))
    start, end = args.date_range
    if end < start:
        raise SystemExit(f"--start ({args.start}) must be <= --end ({args.end}); both inclusive.")
    if any(v.mode in MODES_WITH_TAIL for v in args.variants) and not (
            0 <= args.tail_days <= (end - start).days):
        raise SystemExit(
            f"--tail-days must be between 0 and the window's length minus one "
            f"({(end - start).days} for [{args.start}, {args.end}]); got {args.tail_days}."
        )
    try:
        args.chunks = dit_slices.parse_spec(args.chunks)
    except ValueError as exc:
        raise SystemExit(f"--chunks: {exc}") from exc
    if args.window_days is not None and args.window_days < 1:
        raise SystemExit(f"--window-days must be >= 1; got {args.window_days}")
    if args.reuse_pin is not None:
        try:
            dit_bq.parse_pin_stamp(args.reuse_pin)
        except ValueError as exc:
            raise SystemExit(f"--reuse-pin: {exc}") from exc
    if args.pin_max_gb <= 0:
        raise SystemExit(f"--pin-max-gb must be > 0; got {args.pin_max_gb}")
    if args.pin_expiration_days < 1:
        raise SystemExit(f"--pin-expiration-days must be >= 1; got {args.pin_expiration_days}")
    if args.suffix is not None and not SUFFIX_RE.match(args.suffix):
        raise SystemExit(
            f"--suffix {args.suffix!r}: letters, digits, '_' and '-' only; it ends up in table "
            f"names."
        )
    if args.skip_pipelines and not args.suffix:
        raise SystemExit(
            "--skip-pipelines compares the tables of an earlier run: pass its --suffix."
        )
    if args.skip_pipelines and args.dry_run:
        raise SystemExit("--dry-run plans the calls; it has nothing to do with --skip-pipelines.")
    # The step deletes [start, end) from whatever output it is given.
    if f"{PROJECT}.{args.dest_dataset}" != dit_bq.EXPIRY_DATASET:
        raise SystemExit(
            f"error: --dest-dataset {args.dest_dataset!r}: this workflow writes only to "
            f"{dit_bq.EXPIRY_DATASET}. The step deletes the days of its range from whatever "
            f"table it is given, so an output elsewhere could be someone else's table. "
            f"(DIT_DEST_DATASET sets the default.)"
        )
    try:
        _plans(args)
    except ValueError as exc:
        raise SystemExit(f"error: {exc}") from exc
    return args


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def log_plan(
    args: argparse.Namespace, suffix: str, *, source: str, head_image: str,
    show_argv: bool = False,
) -> None:
    """Log every variant's table, image and calls, and the comparisons."""
    plans = _plans(args)
    pairs = dit_workflow.comparison_pairs(args.variants, args.compare)
    logger.info("plan: %d variant(s), %d call(s), %d comparison(s); every call reads %s",
                len(plans), sum(map(len, plans.values())), len(pairs), source)
    for variant, jobs in plans.items():
        image = args.base_image if variant.side == SIDE_BASE else head_image
        logger.info("variant %s: %d call(s); image %s; table %s",
                    variant.label, len(jobs), image, output_table(args, suffix, variant))
        for job in jobs:
            logger.info("  %s", describe_job(args, job, suffix=suffix))
            if show_argv:
                logger.info("    %s %s", CLI_ENTRYPOINT,
                            " ".join(job_argv(args, job, suffix=suffix, source=source)))
    if not pairs:
        logger.info("only one variant selected (%s): no pair to compare.",
                    args.variants[0].label)
        return
    logger.info("reference: %s; %s pair(s) compared exactly on %s",
                args.variants[0].label, len(pairs), ", ".join(COMPARE_KEYS))


def _log_configuration(args: argparse.Namespace) -> None:
    start, end = args.date_range
    logger.info("experiment_id: %s", args.experiment_id)
    logger.info("variants: %s", ", ".join(v.label for v in args.variants))
    logger.info("window (inclusive): %s -> %s (%d days); tail_days=%d; chunks=%s; window_days=%s",
                start, end, (end - start).days + 1, args.tail_days, args.chunks.text,
                window_days(args))
    logger.info("source: %s", args.source_table)
    if _has_side(args, SIDE_BASE):
        logger.info("base image: %s", args.base_image)


def _dry_run(args: argparse.Namespace, repo_dir: str) -> int:
    """Report what a run would do; create nothing. The commit is read without
    a snapshot (the docker runner never makes one), and no image is built."""
    commit, unreviewed = resolve_pipeline_commit(
        repo_dir, PIPELINE_NAME, runner="docker", require_clean=False,
    )
    args.commit_sha, args.run_id = commit, "dry-run"
    if _has_side(args, SIDE_HEAD):
        dit_git_info.warn_if_image_misses_dirty_tree(
            repo_dir, commit=commit, build_from_source=args.build_from_source,
        )
    head_image = planned_head_image(args, commit, unreviewed)
    check_reviewed_head(
        args, commit=commit, unreviewed=unreviewed, head_image=head_image,
        tag_commit=_tag_commit(repo_dir, PRODUCTION_VERSION),
    )
    suffix = _resolve_suffix(args)
    logger.info("dry run: nothing is created. commit %s%s; suffix %s%s",
                commit, " (UNREVIEWED)" if unreviewed else "", suffix,
                "" if args.suffix else " (the last part is random per run)")
    require_empty_outputs(args, suffix)
    source = _pin(args)
    log_plan(args, suffix, source=source, head_image=head_image, show_argv=True)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    if args.job_costs is not None:
        return report_job_costs(args.job_costs, days=args.job_costs_days)
    repo_dir = os.getcwd()
    _log_configuration(args)
    if args.dry_run:
        return _dry_run(args, repo_dir)

    runs_head = _has_side(args, SIDE_HEAD) and not args.skip_pipelines
    ctx = resolve_run_context(
        repo_dir=repo_dir,
        pipeline_name=PIPELINE_NAME,
        runner="docker",
        require_clean=args.require_clean,
        suffix=args.suffix or None,
        worker_image=args.image_tag,
        default_worker_image=DEFAULT_IMAGE_TAG,
        # The head's image digest is in its cache key.
        resolve_digest=runs_head and not args.build_from_source,
        build_from_source=args.build_from_source,
        # Unreviewed code on the default image gets an image built from its
        # commit (dit.worker_image), unless no head image runs at all.
        check_images=None if runs_head else _no_images,
    )
    args.run_context = ctx
    args.commit_sha = ctx.pipeline_commit
    args.run_id = ctx.run_id
    args.image_tag = ctx.worker_image
    args.head_image_digest = ctx.worker_image_digest
    if runs_head:
        # The docker runner records a dirty tree as HEAD and makes no snapshot.
        dit_git_info.warn_if_image_misses_dirty_tree(
            repo_dir, commit=ctx.pipeline_commit, build_from_source=args.build_from_source,
        )
    check_reviewed_head(
        args, commit=ctx.pipeline_commit, unreviewed=ctx.unreviewed, head_image=ctx.worker_image,
        tag_commit=_tag_commit(repo_dir, PRODUCTION_VERSION),
    )
    # After resolve_run_context, args.image_tag is the image the head runs.
    head_image = planned_head_image(args, ctx.pipeline_commit, unreviewed=False)
    if runs_head and _has_side(args, SIDE_BASE) and head_image == args.base_image:
        logger.warning("the head and the base run the same image (%s): the @base variants "
                       "repeat the head's calls", args.base_image)

    suffix = _resolve_suffix(args)
    logger.info("suffix: %s  run_id: %s  commit: %s%s", suffix, args.run_id, args.commit_sha,
                " (UNREVIEWED)" if ctx.unreviewed else "")

    if args.skip_pipelines:
        tables = {variant: output_table(args, suffix, variant) for variant in args.variants}
    else:
        require_empty_outputs(args, suffix)
        args.base_image_digest = (
            _image_digest(args.base_image) if _has_side(args, SIDE_BASE) else args.base_image
        )
        source = _pin(args)
        log_plan(args, suffix, source=source, head_image=head_image)
        tables = run_all(args, suffix=suffix, source=source)

    if args.skip_comparisons:
        return 0
    problems = output_problems(tables)
    if problems:
        logger.error("the tables cannot be compared:\n  %s", "\n  ".join(problems))
        return 1
    if len(args.variants) < 2:
        logger.info("only one variant (%s): its table %s holds rows and unique keys; no pair "
                    "to compare.", args.variants[0].label, tables[args.variants[0]])
        return 0
    verdicts = compare_all(args, tables)
    print(summarize(verdicts), file=sys.stderr)
    return int(any(rc != 0 for rc in verdicts.values()))


if __name__ == "__main__":
    sys.exit(main())
