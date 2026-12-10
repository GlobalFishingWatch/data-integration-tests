"""Outage-recovery integration test for the pipe-gaps raw-gaps pipeline.

Reproduces the divergence between (a) a long history of daily incremental
runs interrupted by an outage and then "fixed" by a recovery backfill, and
(b) a clean single-shot backfill over the same range. Where pipe-gaps
mishandles the recovery, the two states differ; that difference is the bug
class this workflow locks in.

Written for pipe-gaps v0.17.1 (``raw_gaps.DEFAULT_WORKER_IMAGE``); one job is
``workflows/pipe_gaps/raw_gaps.py``, shared with ``mode_equivalence.py``.

Scenario
--------
The production shape is:

1. The pipe-gaps daily DAG runs normally as incrementals for a long time.
2. At some point an outage interrupts daily runs for one or more days.
   By default this is simulated by simply SKIPPING the daily runs for
   those days (the source is NOT mutated). With ``--synthetic-outage``
   (M6b, issue #59) the outage is additionally simulated in the SOURCE
   DATA: stages 1+2 read a derived view with the outage dates filtered
   out -- the source as it looked DURING the outage -- which is what
   actually makes the bug class reachable on the frozen 2020 staging
   cohort (without it, every stage reads the full source and the staged
   run trivially matches the oracle).
3. The daily DAG resumes after the outage and keeps running through to
   the most recent day. The SCD-2 ``raw_gaps`` table now reflects "all
   days processed, except the outage days were never seen at their
   normal cadence".
4. A recovery backfill is launched. It runs the pipeline **daily-by-daily
   from ``outage_start - recovery_buffer_days`` to the most recent day**
   against the same (now-healthy) source. The intent is that the final
   SCD-2 state matches what a clean single-shot backfill over
   ``[start, most_recent_day]`` would produce.

Stages
------
1. **Initial backfill** ``[start, backfill_end]`` (one big run).
   Represents all prior daily DAG history condensed into one chunk.
2. **Post-outage continuation** ``[outage_end + 1, end]`` (one big run).
   Represents the daily DAG resuming after the outage. The outage
   period ``[outage_start, outage_end]`` is implicitly skipped --
   no stage writes for those dates until Stage 3.
3. **Recovery backfill** ``[outage_start - recovery_buffer_days, end]``
   (one big run). The on-call's reprocess-from-before-outage-to-current.
   Per the pipe-gaps reprocess-to-end contract
   (see ``workflows/pipe_gaps/CLAUDE.md``), this MUST extend to ``end``.

All three stages write ``WRITE_APPEND`` to the same versioned table
(``<view>_versioned``). The oracle is a single-shot backfill ``[start, end]``
against the same source, into its own. Comparison is on the two latest-state
views (``bq_out_gaps``) via ``dit.compare.compare_tables``.

The view drops closed gaps of ``duration_h <= min_gap_length``
(``GapsLatestViewConfig``), "to exclude invalid gaps produced during
reprocessing". That filter is how pipe-gaps fixed the MAP-1676 class
(pipe-gaps fdc7336, first in v0.10.1): the sub-threshold closed gaps a
recovery leaves behind stay in the versioned table and are hidden from the
view. The comparison reads the views, so it checks what consumers read: a
regression of the filter shows, leftovers in the versioned table alone do
not. That is deliberate (owner decision, 2026-12-02): the versioned table is
an intermediate output, and only what downstream reads matters, so it is not
compared.

Total: 3 staged Dataflow jobs + 1 oracle = 4 jobs per run.

Mechanism
---------
The sources are pinned by copying them at run start
(``dit.bq.pin_source_into_experiment``, PIPELINE-4705), into
``world-fishing-827.tech_great_expectations``. The copies keep the
sources' partitioning and clustering, so pipe-gaps reads them as it reads
the sources and does not know the difference. What is copied is what
pipe-gaps reads over the whole run (read from pipe-gaps v0.17.1, the
default worker image; ``messages.sql.j2`` and the message query are the
same as at v0.10.0, ``git diff v0.10.0 v0.17.1``):

* the messages over ``[--start - lookback, --end]``. pipe-gaps filters
  them by ``DATE(timestamp)`` and starts ``ceil(--n-hours-before / 24)``
  days before a run's start date (``messages_query_start_date``). Stage 1
  and the oracle start at ``--start`` and every job ends at ``--end``, so
  this window covers every stage;
* the segments whole: pipe-gaps reads them without a date filter.

Every copy's name ends in the pin stamp (the run's start time in UTC,
e.g. ``20261119t101500z``):
``dit_exp_<experiment_id>_outage_<source table>_<window or all>_<stamp>``.
``--reuse-pin <stamp>`` reads an earlier run's copies instead of copying
again. ``--no-pin`` reads the live sources. ``--pin-max-gb`` caps the
bytes one copy may process, and ``--pin-expiration-days`` sets the
copies' expiration. ``--dry-run`` reports each copy's bytes against the
cap and stops: it creates nothing and runs no pipeline.

Copies replaced BigQuery snapshots here on 2026-11-19. Snapshots failed on
every path: BigQuery refuses a snapshot of a table in another
organisation, and no DIT identity may create one with an expiration in
``tech_great_expectations``. ``--pin-at``, ``--snapshot-dest-project``,
``--snapshot-expiration-days``, ``--skip-snapshots`` and ``--no-snapshot``
are gone; each is rejected with the flag that replaces it.

One pin is enough because the outage is simulated by skipping runs, not
by pinning the source twice. With ``--synthetic-outage`` the workflow
also derives an outage-filtered VIEW of the pinned messages
(``dit.bq.derived_source_into_experiment``, issue #59): stages 1 and 2
read the view, stage 3 and the oracle read the unfiltered copy. Pin and
filter are separate layers: the filter goes on top of whichever messages
table the run reads (a new copy, a reused one, or with ``--no-pin`` the
live source). The view's name holds the outage dates and the name of the
table it filters, so other dates or another pin derive a new view.

Expected results
----------------
Verified live (issue #59 2x2 matrix, 2026-06-10), with
``--synthetic-outage --recovery-buffer-days 0`` on the staging cohort:

* Stage 2 (bridging range over the filtered view) creates the wrong
  over-threshold gaps + their open-v1 seeds for the boundary-geometry
  vessels (68 + 72 on the default one-day outage) -- identically on all
  pipe-gaps versions; the simulation is version-independent.
* **Pre-MAP-1676 pipe-gaps** (e.g. ``6cd6706``): the recovery orphans
  the open-v1 seeds (DELETE removes closed gaps with
  ``end_timestamp >= start_date`` but not opens with
  ``start_timestamp < start_date``), then the self-fed open-gaps side
  input closes them WITHOUT re-checking ``min_gap_length`` -> 58
  sub-threshold closed gaps survive -> **RED** (staged row count exceeds
  the oracle's; asymmetric only-in-staged keys).
* **Post-MAP-1676 pipe-gaps** (main >= ``81118be``): the same orphaned
  seeds are handled correctly -> zero outage-class leftovers ->
  **GREEN** on the outage class.
* All runs additionally carry the known close-path non-determinism
  (~45/45 symmetric key drift + msgid/coordinate value diffs) -- a
  separate pipe-gaps issue, NOT outage-related. The workflow's verdict
  is zero-diff, so runs stay RED until that issue is also fixed or
  tolerated in the comparison; attribute via the table-check summary
  before reading a RED as an outage regression.
* ``--recovery-buffer-days >= 1`` widens the recovery's DELETE to sweep
  the open-v1 seeds too, masking the outage class entirely (clean on
  both fixed and broken code) -- which is why 0 is the default.

Defaults
--------
Following dit's staging-by-default convention (``README.md`` "Source
data targets"), the workflow defaults to the AIS staging datalake
(``--cohort staging-datalake``, since 2026-12-10): its
``research_messages`` and ``segs_activity``, over the cohort's window
(``cohort_stage_dates``: Stage 1 from 2025-05-01 to 2026-07-28, a one-day
outage on 2026-07-29, the end on 2026-07-31). ``--cohort staging-2020``
runs the ``pipe_ais_test_202408290000`` cohort over 2020, as every run
did before; its copies are about 4.4 GB of messages and 4 MB of segments
(dry runs, 2026-11-19).

The 2020 cohort is frozen 2020 AIS data; an outage in 2020 means a
gap in the daily DAG schedule, not new source-side data evolution. To
exercise prod-VMS, where late arrivals do change the source, pass
``--source-messages`` and ``--source-segments``. A copy only reads its
source, so a source in another organisation needs no extra flag.

Source-table requirements
-------------------------
``--source-messages`` and ``--source-segments`` must be tables, not
views: ``CREATE TABLE ... LIKE`` does not accept a view. The staging
defaults and the prod-VMS tables
(``gfw-int-vms-v3.pipe_vms_v3_internal.{research_messages,segs_activity}``)
are tables. The published view ``pipe_vms_v4_published.segs_activity``
is not a valid choice. The messages must have a ``timestamp`` column,
which pipe-gaps filters on.
"""

from __future__ import annotations

import argparse
import dataclasses
import importlib
import logging
import math
import os
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import workflow as dit_workflow
from dit.cache import CacheKey
from dit.workflow import (
    add_experiment_id_arg,
    add_infra_args,
    add_max_num_workers_arg,
    add_no_cache_arg,
    add_vcpu_budget_arg,
    add_worker_sizing_args,
    log_production_sizing_hint,
    log_vcpu_budget,
    log_worker_caps,
    log_worker_sizings,
    resolve_run_context,
    worker_cap_within_budget,
    worker_sizing_from_args,
)

# Reused workflow-wide constants. See mode_equivalence.py for full doc.
from workflows.pipe_gaps.mode_equivalence import (
    DEFAULT_BQ_TEMP_DATASET,
    DEFAULT_FILTER_GOOD_SEG,
    DEFAULT_MAX_NUM_WORKERS,
    DEFAULT_MIN_GAP_LENGTH,
    DEFAULT_N_HOURS_BEFORE,
    DEFAULT_WINDOW_PERIOD_D,
    MAX_NUM_WORKERS_HELP_DETAIL,
    RUNNERS,
    VCPU_BUDGET_HELP_DETAIL,
    run_machine_types,
)

# One raw-gaps job (config, argv, in-process pipeline, runner dispatch),
# shared with mode_equivalence.py; written for pipe-gaps v0.17.1.
from workflows.pipe_gaps import raw_gaps
from workflows.pipe_gaps.raw_gaps import (
    DEFAULT_IMAGE_TAG,
    DEFAULT_WORKER_IMAGE,
    PIPELINE_NAME,
    PROJECT,
    STEP_WORKER_SIZING,
)
from workflows.pipe_gaps.raw_gaps import dit_run_labels as _dit_run_labels
from workflows.pipe_gaps.raw_gaps import job_name as _job_name
from workflows.pipe_gaps.raw_gaps import make_config as _make_config
from workflows.pipe_gaps.raw_gaps import resolve_suffix as _resolve_suffix
from workflows.pipe_gaps.raw_gaps import run_pipeline as _run_pipeline

# The 2020 staging cohort's two tables (--cohort staging-2020; the default
# until 2026-12-10, now the staging datalake's, below). See the README's
# "Source data targets" section for the table inventory. To
# exercise the actual prod-VMS bug shape (e.g. the 9cc... case), override
# explicitly with ``--source-messages gfw-int-vms-v3.pipe_vms_v3_internal.research_messages``
# and ``--source-segments gfw-int-vms-v3.pipe_vms_v3_internal.segs_activity``.
# The pinned copies land in world-fishing-827 either way: a copy only reads
# its source, which works across organisations.
DEFAULT_SOURCE_MESSAGES = (
    f"{PROJECT}.pipe_ais_test_202408290000_internal.messages_positions"
)
DEFAULT_SOURCE_SEGMENTS = (
    f"{PROJECT}.pipe_ais_test_202408290000_published.segs_activity"
)

# --cohort (dit.cohorts): the same source roles as mode_equivalence.py
# (research_messages on the staging datalake, the table its DAG and
# production's give pipe-gaps). Both sources are pinned by copy, so a cohort
# that is not frozen is fine; --no-pin on one is refused. The datalake is the
# default since 2026-12-10, after a run on it passed (Cloud Build cbaf5f56,
# 2026-12-09: recovery against the oracle IDENTICAL).
DEFAULT_COHORT = dit_cohorts.STAGING_DATALAKE.name
COHORT_SOURCES: dict[str, dit_cohorts.RoleSpec] = {
    "source_messages": {
        dit_cohorts.STAGING_2020.name: dit_cohorts.ROLE_MESSAGES_POSITIONS,
        dit_cohorts.STAGING_DATALAKE.name: dit_cohorts.ROLE_RESEARCH_MESSAGES,
    },
    "source_segments": dit_cohorts.ROLE_SEGS_ACTIVITY,
}

# Mode labels. Single workflow, two output tables (the staged run and the
# oracle); modes follow the ``5_*`` namespace so they sort after the
# mode_equivalence modes 1-4.
MODE_OUTAGE_RECOVERY = "5_outage_recovery"
MODE_OUTAGE_ORACLE = "5_outage_oracle"


# Defaults of the pinned copies, as in cross_version_ais.py: seven days is
# long enough for a multi-day reproduction session and short enough to bound
# the storage of stale experiments; the cap is dit.bq's 1 TB per copy.
DEFAULT_PIN_EXPIRATION_DAYS = 7
DEFAULT_PIN_MAX_GB = dit_bq.DEFAULT_PIN_MAX_BYTES / 1e9

# The stage dates on staging-2020. On any other cohort they take the same
# shape over its window (cohort_stage_dates); on the staging datalake, the
# default since 2026-12-10, Stage 1 is 2025-05-01 to 2026-07-28, a one-day
# outage on 2026-07-29 and the end on 2026-07-31.
#
# Stage 1 covers the full year [2020-01-01, 2020-12-28] (the
# condensed-DAG-history backfill). The outage + recovery geometry is
# tight (Dec 28-31): one-day outage on Dec 29, post-outage continuation
# on Dec 30-31, recovery on Dec 28-31. A default run therefore costs
# roughly one full-year backfill (Stage 1) plus three short stages, and
# finishes in well under an hour on a single Dataflow worker while
# exercising the 3-stage shape end-to-end. The 2020-01-01 start matches
# ``mode_equivalence.py``
# (``DEFAULT_START = "2020-01-01"``) so both workflows hit the same cohort
# data; the cohort name ``pipe_ais_test_202408290000`` is the snapshot
# date, NOT the data date.
DEFAULT_START = "2020-01-01"
DEFAULT_BACKFILL_END = "2020-12-28"
DEFAULT_OUTAGE_START = "2020-12-29"  # one-day outage by default; same as outage_end
DEFAULT_OUTAGE_END = "2020-12-29"
DEFAULT_END = "2020-12-31"

# The stage dates attribute names, in order.
_STAGE_DATE_DESTS = ("start", "backfill_end", "outage_start", "outage_end", "end")


def cohort_stage_dates(cohort: dit_cohorts.Cohort) -> tuple[str, ...]:
    """The default stage dates on ``cohort``: the shape of the 2020 defaults
    over the cohort's window. Stage 1 from the window's first day to three days
    before its last, a one-day outage two days before the last, the end on the
    last day. On the 2020 cohort's window (the year 2020) this is exactly the
    ``DEFAULT_*`` dates above. Pure."""
    first, last = cohort.window
    outage = last - timedelta(days=2)
    return tuple(d.isoformat() for d in (
        first, last - timedelta(days=3), outage, outage, last,
    ))


def _stage_default_help(dest: str) -> str:
    """The help text's default of one stage date: on the default cohort, and
    on staging-2020."""
    index = _STAGE_DATE_DESTS.index(dest)
    on_2020 = (DEFAULT_START, DEFAULT_BACKFILL_END, DEFAULT_OUTAGE_START,
               DEFAULT_OUTAGE_END, DEFAULT_END)[index]
    on_default = cohort_stage_dates(dit_cohorts.get(DEFAULT_COHORT))[index]
    return f"Default: {on_default} on {DEFAULT_COHORT}, {on_2020} on staging-2020."


# 0 is the DISCRIMINATING setting (verified by the issue #59 2x2 matrix):
# with the recovery starting exactly at outage_start, the pre-write DELETE
# removes the wrong CLOSED gaps (end_timestamp >= start_date) but orphans
# their open-v1 seeds (start_timestamp < start_date); the self-fed
# open-gaps side input then exercises the close-recovery path on the
# orphans -- the code path where the MAP-1676 bug class lived (sub-threshold
# closes during reprocessing; RED on pipe-gaps 6cd6706, GREEN on 81118be).
# buffer >= 1 widens the DELETE to sweep the seeds too, masking the class.
DEFAULT_RECOVERY_BUFFER_DAYS = 0

# Role in the pinned copies' names, which live in
# ``world-fishing-827.tech_great_expectations``:
# ``dit_exp_<experiment>_outage_<source table>_<window or all>_<stamp>``.
# One role for both sources. The outage is simulated by skipping daily runs,
# not by pinning the sources at two different times, so one pin is enough.
PIN_ROLE = "outage"

# Time column of the messages source. pipe-gaps filters the messages on
# DATE(timestamp) (assets/queries/messages.sql.j2), so the copy is windowed
# on the same column.
MESSAGES_WINDOW_COLUMN = "timestamp"

COMPARE_KEYS = ("gap_id", "start_timestamp")

# Cache buster for the dit-side run cache. Covers raw_gaps.py too, where the
# job's config lives.
WORKFLOW_FILE_SHA1 = raw_gaps.workflow_sha1(__file__)
WORKFLOW_NAME = "workflows/pipe_gaps/outage_recovery.py"

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Pin the sources (copies in tech_great_expectations, dit.bq.pin_source_into_experiment)
# --------------------------------------------------------------------------
#
# Same shape as workflows/port_visits/cross_version_ais.py. What is copied is
# what pipe-gaps reads over the whole run, read from pipe-gaps v0.17.1
# (DEFAULT_WORKER_IMAGE; unchanged since v0.10.0):
#
# * Messages: assets/queries/messages.sql.j2 filters
#   ``DATE(timestamp) >= start_date AND DATE(timestamp) < end_date``, and the
#   DAG factory passes ``RawGapsConfig.messages_query_start_date`` as the
#   start: the run's start date minus ``ceil(n_hours_before / 24)`` days. So a
#   job over ``[s, e)`` reads the messages of ``[s - lookback, e)``.
# * Segments: the same query reads ``seg_id`` from the segments table with no
#   date filter (only ``good_seg2``), so the whole table is read. The optional
#   stabilization hook (``good_seg_stabilization_days``, off here) reads it
#   whole too.
# * The open-gaps side input reads the run's own versioned table, not a source.


@dataclasses.dataclass(frozen=True)
class _PinSpec:
    """One source to pin: the table to copy and its window (None = whole table)."""
    source_table: str
    window: dit_bq.SourceWindow | None


def _messages_window(start: date, end: date, n_hours_before: int) -> dit_bq.SourceWindow:
    """The messages every stage and the oracle read, as one window.

    ``start`` and ``end`` are the workflow's inclusive ``--start`` / ``--end``.
    Each job reads from its own start minus the lookback, up to its inclusive
    end. Stage 1 and the oracle start at ``start``, no stage starts earlier
    (``parse_args`` checks the recovery buffer), and every job ends at or
    before ``end``. So ``[start - lookback, end]`` covers all of them. The
    lookback is pipe-gaps' own formula.
    """
    lookback = timedelta(days=math.ceil(n_hours_before / 24))
    return dit_bq.SourceWindow(
        column=MESSAGES_WINDOW_COLUMN,
        start=start - lookback,
        end=end + timedelta(days=1),
    )


def _pin_specs(args: argparse.Namespace) -> tuple[_PinSpec, _PinSpec]:
    """(messages, segments): the messages over the run's read window, the
    segments whole.

    Both use ``PIN_ROLE``. Their names cannot collide even if the two sources
    share a table name: the messages' name holds a window, the segments'
    holds ``all``.
    """
    window = _messages_window(
        date.fromisoformat(args.start), date.fromisoformat(args.end), args.n_hours_before,
    )
    return (
        _PinSpec(args.source_messages, window),
        _PinSpec(args.source_segments, None),
    )


def _pin_sources(
    args: argparse.Namespace, pinned_at: datetime, *, reuse: bool,
) -> tuple[str, str]:
    """Pin both sources under the stamp of ``pinned_at`` and return
    ``(messages, segments)``, the tables every job reads. With ``reuse``,
    check that an earlier run's copies under that stamp exist instead.

    Both copies share one stamp, so ``--reuse-pin <stamp>`` can recompute
    both names. A reused copy must match this run's experiment id, window
    and source table name, since all of them are in the name. With
    ``args.dry_run`` the copies are only dry-run: their bytes are checked
    against the cap and nothing is created.
    """
    def pin(spec: _PinSpec) -> str:
        if reuse:
            return dit_bq.require_pinned_source(
                dit_bq.pinned_source_fqn(
                    spec.source_table,
                    experiment_id=args.experiment_id,
                    role=PIN_ROLE,
                    pinned_at=pinned_at,
                    window=spec.window,
                    project=PROJECT,
                ),
                project=PROJECT,
            )
        return dit_bq.pin_source_into_experiment(
            spec.source_table,
            experiment_id=args.experiment_id,
            role=PIN_ROLE,
            pinned_at=pinned_at,
            window=spec.window,
            expiration_days=args.pin_expiration_days,
            max_bytes=int(args.pin_max_gb * 1e9),
            dry_run=args.dry_run,
            project=PROJECT,
        )

    messages, segments = (pin(spec) for spec in _pin_specs(args))
    logger.info("pinned messages: %s", messages)
    logger.info("pinned segments: %s", segments)
    return messages, segments


def _pin(args: argparse.Namespace) -> tuple[str, str]:
    """Copy the sources at run start, or with ``--reuse-pin`` reuse an
    earlier run's copies. Returns ``(messages, segments)``."""
    reuse = args.reuse_pin is not None
    pinned_at = (
        dit_bq.parse_pin_stamp(args.reuse_pin) if reuse
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    logger.info("pin stamp: %s (%s)", dit_bq.format_pin_stamp(pinned_at),
                "reusing an earlier run's copies" if reuse else "new copies")
    logger.info("pinning: %s (copies in %s.%s)",
                ", ".join(spec.source_table for spec in _pin_specs(args)),
                PROJECT, dit_bq.CANONICAL_DATASET)
    pinned = _pin_sources(args, pinned_at, reuse=reuse)
    if not reuse and not args.dry_run:
        logger.info("to rerun on these copies, pass --reuse-pin %s",
                    dit_bq.format_pin_stamp(pinned_at))
    return pinned


def _resolve_sources(args: argparse.Namespace) -> tuple[str, str]:
    """The ``(messages, segments)`` tables every stage and the oracle read:
    the pinned copies, or with ``--no-pin`` the live sources."""
    if args.no_pin:
        logger.warning(
            "--no-pin: every job reads the live %s and %s. Safe only while the "
            "sources do not change; on a moving source the 3+1 jobs would each "
            "read a different state.",
            args.source_messages, args.source_segments,
        )
        return args.source_messages, args.source_segments
    return _pin(args)


# --------------------------------------------------------------------------
# Synthetic outage (M6b -- issue #59)
# --------------------------------------------------------------------------
#
# The 3-stage shape simulates an outage by SKIPPING stage writes for the
# outage dates -- but every stage still reads the full source, so on a
# frozen source (the staging cohort) no stage ever sees the
# outage-shaped source divergence the workflow's bug class needs: the
# daily DAG running AT cadence against a source with a hole, writing a
# wrong long gap that the recovery must later reconcile. `--synthetic-
# outage` closes that gap by deriving a view of the messages source with
# the outage dates filtered OUT (via dit.bq.derived_source_into_
# experiment, the M6a helper); stages 1+2 read the filtered view, while
# stage 3 (recovery) + the oracle read the unfiltered source. The two
# mechanisms COMPOSE: the pin fixes the source as of run start
# (meaningful on evolving sources), the filter mutates what stages see
# (meaningful everywhere); the filter applies on top of whichever messages
# table the run reads (a new copy, a --reuse-pin copy, or the --no-pin
# live source).
#
# Only the MESSAGES source is filtered. The segments input
# (segs_activity) is a per-segment summary used for good-seg filtering;
# a real outage would eventually dent it too, but the bug-trigger
# geometry is about message gaps, and filtering segments would need a
# different (non-`timestamp`) predicate shape. Known simplification --
# revisit if the cloud smoke shows segment-side artefacts.

def _synthetic_outage_where_clause(outage_start: date, outage_end: date) -> str:
    """SQL WHERE body excluding the outage window (inclusive both ends).

    `timestamp` is the universal message-timestamp column across GFW
    messages tables (staging cohort + prod research_messages).
    """
    return (
        f"DATE(timestamp) NOT BETWEEN "
        f"'{outage_start.isoformat()}' AND '{outage_end.isoformat()}'"
    )


def _synthetic_outage_role(outage_start: date, outage_end: date) -> str:
    """Role for the derived view, encoding the outage geometry.

    Encoding the dates in the role (hence in the view name) means a
    re-run with the same --experiment-id but DIFFERENT outage dates
    derives a NEW view instead of silently reusing the old one with the
    stale filter baked in. The view's name also ends in the name of the
    table it filters, and a pinned copy's name holds its pin stamp, so a
    new pin derives a new view too. Re-runs with the SAME geometry on the
    same table (``--reuse-pin``) hit `IF NOT EXISTS` and are idempotent.
    """
    return f"outage_filtered_{outage_start:%Y%m%d}_{outage_end:%Y%m%d}"


def _derive_synthetic_outage_view(
    args: argparse.Namespace,
    *,
    source_messages_fqn: str,
    outage_start: date,
    outage_end: date,
) -> str:
    """Create (idempotently) the outage-filtered view over the resolved
    messages table (the pinned copy, or with ``--no-pin`` the live source)
    and return its FQN. Stages 1+2 read this; stage 3 + the oracle keep
    reading ``source_messages_fqn`` unfiltered.

    The view lives next to the copies and expires with them
    (``--pin-expiration-days``). On a ``--reuse-pin`` rerun the existing
    view is kept, with the expiration its first run gave it.
    """
    filtered_fqn = dit_bq.derived_source_into_experiment(
        source_messages_fqn,
        experiment_id=args.experiment_id,
        role=_synthetic_outage_role(outage_start, outage_end),
        where_clause=_synthetic_outage_where_clause(outage_start, outage_end),
        expiration_days=args.pin_expiration_days,
        project=PROJECT,
    )
    logger.info(
        "synthetic outage: stages 1+2 read %s (messages with "
        "[%s, %s] filtered out); stage 3 + oracle read %s unfiltered",
        filtered_fqn, outage_start.isoformat(), outage_end.isoformat(),
        source_messages_fqn,
    )
    return filtered_fqn


# --------------------------------------------------------------------------
# Stage execution
# --------------------------------------------------------------------------


def execute_outage_recovery(
    runner: str,
    *,
    base_cfg: dict,
    start: date,
    backfill_end: date,
    outage_start: date,
    outage_end: date,
    end: date,
    recovery_buffer_days: int,
    output: str,
    experiment_id: str,
    image_tag: str,
    filtered_messages: Optional[str] = None,
) -> None:
    """Three-stage outage simulation writing to a single SCD-2 ``output`` table.

    Stage 1 (initial backfill): one big slice ``[start, backfill_end]``.
        Represents all prior daily DAG history condensed into one
        chunk -- writes the initial set of gaps that the recovery will
        clobber and reload.
    Stage 2 (post-outage continuation): one big slice
        ``[outage_end + 1, end]``. Represents the daily DAG resuming
        after the outage. The outage period ``[outage_start, outage_end]``
        is implicitly skipped -- no stage writes for those dates until
        the recovery in Stage 3. **Synthetic-outage variant**: with
        ``filtered_messages`` set, Stage 2 instead runs
        ``[outage_start - 1, end]`` -- a range load that SPANS the outage
        window against the filtered source, modelling production's
        rolling-window load (e.g. VMS's 4-day window) whose date range
        covers the missing day(s). The bridge day (``outage_start - 1``)
        guarantees the detector pairs the last pre-outage message with
        the first post-outage one and emits the incorrect over-threshold
        gap.
    Stage 3 (recovery backfill): one big slice
        ``[outage_start - recovery_buffer_days, end]``. The on-call's
        reprocess-from-before-outage-to-current. Per the pipe-gaps
        reprocess-to-end contract (see ``workflows/pipe_gaps/CLAUDE.md``),
        this MUST extend to ``end`` -- the pre-write delete in
        ``gaps_delete.sql.j2`` is unbounded on the right, so any recovery
        whose ``end_date`` falls short would leak rows for everything
        past that ``end_date`` (i.e. ``(recovery_end_date, +∞)``,
        which would include the workflow's ``end`` whenever the recovery
        stops before it).

    All stage boundary dates above are INCLUSIVE; each pipeline
    invocation converts to pipe-gaps' exclusive upper bound by passing
    ``<inclusive end> + 1 day``.

    By default all three stages read the same source (the outage is
    simulated by skipping date ranges only), so ``base_cfg`` is a single
    kwargs dict. With ``filtered_messages`` set (the ``--synthetic-outage``
    path, M6b), stages 1+2 read THAT as their ``bq_in_messages``
    (a derived view with the outage dates filtered out -- they see the
    source as it would have looked DURING the outage), while stage 3
    keeps ``base_cfg``'s unfiltered messages (the recovery runs after the
    source healed). That source-level divergence between the pre-recovery
    stages and the recovery is what actually triggers the workflow's bug
    class on a frozen source.
    """
    one_day = timedelta(days=1)

    # Stages 1+2 read the outage-filtered view when the synthetic-outage
    # path is active; stage 3 (recovery) always reads base_cfg's
    # unfiltered messages.
    stage12_cfg = dict(base_cfg)
    if filtered_messages is not None:
        stage12_cfg["bq_in_messages"] = filtered_messages

    # All workflow-level dates are INCLUSIVE; pipe-gaps' --date-range upper
    # bound is EXCLUSIVE (messages.sql.j2 filters DATE(timestamp) <
    # end_date), so every pipeline invocation passes <inclusive end> + 1.
    # Before this conversion the workflow silently dropped each stage's
    # final day (verified live: zero gaps on the cohort's last data day
    # despite 62k source messages -- see issue #59 debugging).

    # Stage 1: initial backfill [start, backfill_end] inclusive.
    cfg = _make_config(
        start=start, end=backfill_end + one_day, bq_out_gaps=output,
        job_name=_job_name(experiment_id, MODE_OUTAGE_RECOVERY, 1, 3),
        **stage12_cfg,
    )
    _run_pipeline(runner, cfg, image_tag)

    # Stage 2: post-outage continuation.
    #   Schedule-skip mode:    [outage_end + 1, end]   -- the DAG resumes
    #     after the outage; the outage dates were simply never run.
    #   Synthetic-outage mode: [outage_start - 1, end] -- the DAG's first
    #     post-outage run is a range load spanning the missing day(s)
    #     (production rolling-window shape, e.g. VMS's 4-day window); the
    #     filtered source returns nothing for the outage dates, so the
    #     detector bridges from the last pre-outage message to the first
    #     post-outage one and emits the incorrect over-threshold gap --
    #     the bug surface this workflow exists to catch. Without the
    #     spanning range the filter is a no-op: it hides rows the stage's
    #     date range never queries (issue #59 feedback).
    if filtered_messages is not None:
        stage2_start = outage_start - one_day
    else:
        stage2_start = outage_end + one_day
    cfg = _make_config(
        start=stage2_start, end=end + one_day, bq_out_gaps=output,
        job_name=_job_name(experiment_id, MODE_OUTAGE_RECOVERY, 2, 3),
        **stage12_cfg,
    )
    _run_pipeline(runner, cfg, image_tag)

    # Stage 3: recovery backfill [outage_start - buffer, end] inclusive.
    recovery_start_day = outage_start - timedelta(days=recovery_buffer_days)
    cfg = _make_config(
        start=recovery_start_day, end=end + one_day, bq_out_gaps=output,
        job_name=_job_name(experiment_id, MODE_OUTAGE_RECOVERY, 3, 3),
        **base_cfg,
    )
    _run_pipeline(runner, cfg, image_tag)


def execute_outage_oracle(
    runner: str,
    *,
    base_cfg: dict,
    start: date,
    end: date,
    output: str,
    experiment_id: str,
    image_tag: str,
) -> None:
    """Single-shot backfill ``[start, end]`` (inclusive) against the
    unfiltered pinned source.

    The ground-truth answer the staged ``execute_outage_recovery`` should
    match: what a clean one-shot run over the full range would produce
    on a healthy source. ``end`` is inclusive at the workflow level and
    converted to pipe-gaps' exclusive upper bound (``end + 1 day``) here,
    matching the staged stages.
    """
    cfg = _make_config(
        start=start, end=end + timedelta(days=1), bq_out_gaps=output,
        job_name=_job_name(experiment_id, MODE_OUTAGE_ORACLE, 1, 1),
        **base_cfg,
    )
    _run_pipeline(runner, cfg, image_tag)


# --------------------------------------------------------------------------
# Cache integration (parallels mode_equivalence.py)
# --------------------------------------------------------------------------


# Keys that only affect the staged 3-stage run, not the single-shot oracle.
# Stripped from the oracle's cache key so iterating on outage geometry
# (or the recovery buffer, or whether the outage is synthetic) doesn't
# needlessly invalidate the oracle. `synthetic_outage` is recovery-only
# because the oracle always reads the UNFILTERED source -- its output is
# invariant to the flag.
_RECOVERY_ONLY_KEYS = frozenset({
    "backfill_end",
    "outage_start",
    "outage_end",
    "recovery_buffer_days",
    "synthetic_outage",
})


def canonical_params_dict(args: argparse.Namespace, mode: str) -> dict[str, Any]:
    """Output-affecting params for a pipe-gaps outage-recovery run.

    The pinned inputs are identified by the copies' names
    (``pinned_messages``, ``pinned_segments``): the tables the jobs read.
    ``main`` sets them on ``args`` once the sources are resolved. A name
    holds the experiment id, the source's table name, the window and the
    pin stamp, so:

    * a ``--reuse-pin`` rerun recomputes the same names and hits the cache;
    * a new pin has a new stamp, so new names, and misses. Its copies were
      taken at another time and may hold other data;
    * with ``--no-pin`` both are ``None``. Live reads of the same sources
      share cache rows: the flag is for sources that do not change, and
      then the output does not depend on when they were read. Pass
      ``--no-cache`` when that may not hold.

    The stamp alone would not do: copies of two experiments can carry the
    same stamp and still be two copy jobs. The source FQNs stay in the key
    because a copy's name holds only the source's table name.

    ``--max-num-workers``, ``--worker-machine-type``, ``--disk-size-gb``,
    ``--pin-max-gb`` and ``--pin-expiration-days`` do not change the output
    and are not in the key.
    """
    params: dict[str, Any] = {
        "mode": mode,
        "start": args.start,
        "backfill_end": args.backfill_end,
        "outage_start": args.outage_start,
        "outage_end": args.outage_end,
        "end": args.end,
        "recovery_buffer_days": args.recovery_buffer_days,
        "min_gap_length": args.min_gap_length,
        "n_hours_before": args.n_hours_before,
        "window_period_d": args.window_period_d,
        "filter_good_seg": (args.filter_good_seg == "True"),
        "skip_open_gaps": bool(args.skip_open_gaps),
        # Normalised so order-of-CLI-input doesn't dent the hit rate.
        # An empty string -> empty list (no ssvid filter, the default).
        "ssvids": sorted(
            s.strip() for s in (args.ssvids or "").split(",") if s.strip()
        ),
        "source_messages": args.source_messages,
        "source_segments": args.source_segments,
        # The pinned copies the jobs read; both None for --no-pin live
        # reads. See the docstring.
        "pinned_messages": args.pinned_messages,
        "pinned_segments": args.pinned_segments,
        # M6b: when set, stages 1+2 read a derived view of the messages
        # source with the outage dates filtered OUT (real source-data
        # divergence, not just stage-skipping). Same geometry with vs
        # without the filter produces different staged output, so the
        # flag is in the recovery key; the oracle reads the unfiltered
        # source either way, so _RECOVERY_ONLY_KEYS drops it there. The
        # WHERE clause itself is fully determined by (synthetic_outage,
        # outage_start, outage_end) which are all in the key already --
        # no need to store the SQL string.
        "synthetic_outage": bool(args.synthetic_outage),
    }
    if mode == MODE_OUTAGE_ORACLE:
        for k in _RECOVERY_ONLY_KEYS:
            params.pop(k, None)
    return params


def _build_cache_key(args: argparse.Namespace, mode: str) -> CacheKey:
    return CacheKey(
        pipeline_commit=args.pipeline_commit,
        worker_image_digest=args.worker_image_digest,
        workflow_file_sha1=WORKFLOW_FILE_SHA1,
        params=canonical_params_dict(args, mode),
    )


def _run_with_cache(
    execute_fn: Callable[..., None],
    *,
    args: argparse.Namespace,
    mode: str,
    output_fqn: str,
    execute_kwargs: dict[str, Any],
) -> str:
    cache_key = _build_cache_key(args, mode)
    return dit_workflow.run_with_cache(
        execute_fn,
        ctx=args.run_context,
        workflow=WORKFLOW_NAME,
        pipeline="pipe-gaps",
        experiment_id=args.experiment_id,
        cache_key=cache_key,
        output_fqn=output_fqn,
        # The versioned table behind the view: recorded so cleanup drops it.
        extra_output_tables=raw_gaps.output_tables(output_fqn)[1:],
        execute_kwargs=execute_kwargs,
        log_label=mode,
        use_cache=not args.no_cache,
        # A stage that fails part-way is recorded too, so cleanup finds its tables.
        record_failures=raw_gaps.RECORDED_FAILURES,
        output_expiration_days=getattr(args, "output_expiration_days", None),
    )


# --------------------------------------------------------------------------
# CLI / main
# --------------------------------------------------------------------------


#: Flags removed with snapshot pinning (PIPELINE-4705), and what to do
#: instead. Still parsed, hidden, so an old invocation fails with this
#: message and not with argparse's "unrecognized arguments".
REMOVED_FLAGS = {
    "--pin-at": "sources are pinned by copying them at run start, and a copy "
                "cannot be taken at a past time. Drop the flag.",
    "--snapshot-dest-project": "pinned copies always land in "
                               f"{PROJECT}.{dit_bq.CANONICAL_DATASET}; a copy only "
                               "reads its source, so a source in another "
                               "organisation needs no flag. Drop it.",
    "--snapshot-expiration-days": "use --pin-expiration-days.",
    "--skip-snapshots": "use --reuse-pin <stamp>, with the pin stamp the "
                        "earlier run logged.",
    "--no-snapshot": "use --no-pin.",
}


def _removed_flag_dest(flag: str) -> str:
    return "removed_" + flag.lstrip("-").replace("-", "_")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
    p.add_argument("--runner", choices=list(RUNNERS), default="dataflow")
    dit_cohorts.add_cohort_arg(p, default=DEFAULT_COHORT)
    p.add_argument(
        "--source-messages", default=None,
        help=f"Messages table to pin (a table, not a view, with a `timestamp` "
             f"column). Copied over [--start minus pipe-gaps' lookback, --end]. "
             f"Default: the cohort's (staging-2020: {DEFAULT_SOURCE_MESSAGES}; "
             f"staging-datalake: its research_messages)",
    )
    p.add_argument(
        "--source-segments", default=None,
        help=f"Segments table to pin (a table, not a view). Copied whole. "
             f"Default: the cohort's (staging-2020: {DEFAULT_SOURCE_SEGMENTS})",
    )
    p.add_argument(
        "--start", default=None,
        help=(f"Inclusive start of the initial backfill (Stage 1). "
              f"{_stage_default_help('start')} On any cohort but staging-2020 the "
              f"five stage dates default to the same shape over its window "
              f"(cohort_stage_dates)."),
    )
    p.add_argument(
        "--backfill-end", default=None,
        help=(f"Inclusive end of the initial backfill (Stage 1). The "
              f"outage period starts at --outage-start (which must be "
              f"strictly greater than this); any days between this and "
              f"--outage-start aren't written by any stage until the "
              f"recovery backfill covers them (Stage 3 starts at "
              f"--outage-start - --recovery-buffer-days). For the canonical "
              f"shape, set --outage-start = this + 1 (adjacent). "
              f"{_stage_default_help('backfill_end')}"),
    )
    p.add_argument(
        "--outage-start", default=None,
        help=(f"First day of the simulated outage (no daily run for this "
              f"or any subsequent day until --outage-end). "
              f"{_stage_default_help('outage_start')}"),
    )
    p.add_argument(
        "--outage-end", default=None,
        help=(f"Last day of the simulated outage (inclusive). Set equal "
              f"to --outage-start for a one-day outage. "
              f"{_stage_default_help('outage_end')}"),
    )
    p.add_argument(
        "--end", default=None,
        help=(f"Inclusive endpoint of the post-outage continuation "
              f"(Stage 2), the recovery backfill (Stage 3), and the "
              f"oracle. {_stage_default_help('end')}"),
    )
    p.add_argument(
        "--recovery-buffer-days", type=int,
        default=DEFAULT_RECOVERY_BUFFER_DAYS,
        help=(f"Stage 3 (recovery) starts at "
              f"``outage_start - recovery_buffer_days``. 0 (the default) is "
              f"the discriminating regression-test setting: the recovery's "
              f"pre-write DELETE then orphans the open-v1 seeds of any wrong "
              f"gaps starting before the outage, exercising the close-recovery "
              f"path where the MAP-1676 bug class lived. Values >= 1 widen "
              f"the DELETE to sweep the seeds too, masking that class "
              f"(verified by the issue #59 2x2 matrix). "
              f"Default: {DEFAULT_RECOVERY_BUFFER_DAYS}."),
    )
    p.add_argument(
        "--reuse-pin", default=None, metavar="STAMP",
        help=("Reuse the pinned copies of an earlier run with the same "
              "--experiment-id, --start, --end, --n-hours-before and sources "
              "instead of copying again. STAMP is the pin stamp that run "
              "logged (e.g. 20261119t101500z). Fails if a copy is missing. "
              "The outage dates may differ: they do not change what is copied."),
    )
    p.add_argument(
        "--no-pin", action="store_true",
        help=("Do not pin: every job reads the live --source-messages and "
              "--source-segments. Use ONLY when the sources do not change "
              "during the run. The 2020 staging cohort (`pipe_ais_test_*`, 2020 "
              "AIS data; --cohort staging-2020) is the canonical case. On the "
              "default cohort, prod-VMS or any other "
              "moving source the 3+1 jobs would each read a different state: "
              "refused since 2026-12-09 for any source that is not a frozen "
              "cohort's table or a DIT pin (dit.cohorts.is_frozen_source), "
              "e.g. the staging datalake. The pin flags are then ignored. The run cache "
              "treats live reads of the same sources as the same inputs; "
              "pass --no-cache if the source may have changed since."),
    )
    p.add_argument(
        "--pin-expiration-days", type=int, default=DEFAULT_PIN_EXPIRATION_DAYS,
        help=(f"Days until the pinned copies, and the --synthetic-outage "
              f"view, expire. Default {DEFAULT_PIN_EXPIRATION_DAYS}."),
    )
    p.add_argument(
        "--pin-max-gb", type=float, default=DEFAULT_PIN_MAX_GB,
        help=(f"Refuse to pin a source whose copy would process more than "
              f"this many GB (10^9 bytes), checked by a dry run. Default "
              f"{DEFAULT_PIN_MAX_GB:g}."),
    )
    p.add_argument(
        "--dry-run", action="store_true",
        help=("Dry-run the copies only: report each copy's estimated bytes "
              "against --pin-max-gb, then stop. Nothing is created, and no "
              "pipeline and no comparison runs. With --reuse-pin it checks "
              "that the copies exist. Where pipe-gaps v0.17.x is installed, "
              "each job's config and DAG are also built offline."),
    )
    for removed in REMOVED_FLAGS:
        # nargs="?" so the flag is rejected with its own message whether or
        # not a value follows it.
        p.add_argument(removed, nargs="?", const="", default=None,
                       dest=_removed_flag_dest(removed), help=argparse.SUPPRESS)
    p.add_argument("--ssvids", default="",
                   help="Comma-separated ssvids to restrict to; empty = all.")
    p.add_argument("--min-gap-length", type=float, default=DEFAULT_MIN_GAP_LENGTH)
    p.add_argument("--n-hours-before", type=int, default=DEFAULT_N_HOURS_BEFORE)
    p.add_argument("--window-period-d", type=int, default=DEFAULT_WINDOW_PERIOD_D)
    p.add_argument("--filter-good-seg", default=str(DEFAULT_FILTER_GOOD_SEG),
                   choices=["True", "False"])
    p.add_argument("--skip-open-gaps", action="store_true")
    p.add_argument("--suffix", default=None)
    add_experiment_id_arg(p)
    add_no_cache_arg(p)
    p.add_argument("--require-clean", action="store_true")
    p.add_argument("--skip-pipelines", action="store_true")
    p.add_argument("--skip-comparisons", action="store_true")
    p.add_argument("--parallel", "--async", dest="parallel", action="store_true",
                   help=("Run the oracle concurrently with the 3-stage staged "
                         "path (they're independent: different output tables, "
                         "oracle reads the unfiltered source). The 3 staged "
                         "jobs remain sequential among themselves. Mirrors "
                         "mode_equivalence's --parallel. Wall-clock roughly "
                         "max(staged chain, oracle) instead of the sum."))
    p.add_argument("--synthetic-outage", action="store_true",
                   help=("Simulate the outage in the SOURCE DATA, not just in the "
                         "stage schedule: derive a view of the messages source with "
                         "[--outage-start, --outage-end] filtered out (via "
                         "dit.bq.derived_source_into_experiment; lands next to the "
                         "pinned copies in tech_great_expectations, same TTL). Stages 1+2 "
                         "read the filtered view -- they see the source as it looked "
                         "DURING the outage; stage 3 (recovery) + the oracle read the "
                         "unfiltered source -- the recovery runs after the source "
                         "healed. This is what actually triggers the workflow's bug "
                         "class on a frozen source (issue #59): without it, every "
                         "stage reads the full source and the staged run trivially "
                         "matches the oracle. Composes with all three source paths "
                         "(a new pin / --reuse-pin / --no-pin); the filter "
                         "applies on top of whichever messages table the run reads. "
                         "Only the messages source is filtered (the segments input is "
                         "a per-segment summary; known simplification). The cache key "
                         "gains a `synthetic_outage=true` marker (recovery mode only "
                         "-- the oracle's output is invariant to the flag)."))
    add_infra_args(p)
    add_max_num_workers_arg(
        p, default=DEFAULT_MAX_NUM_WORKERS, help_detail=MAX_NUM_WORKERS_HELP_DETAIL,
    )
    add_vcpu_budget_arg(p, help_detail=VCPU_BUDGET_HELP_DETAIL)
    add_worker_sizing_args(p, defaults=STEP_WORKER_SIZING)
    p.add_argument("--bq-temp-dataset", default=DEFAULT_BQ_TEMP_DATASET)
    p.add_argument("--image-tag", default=DEFAULT_IMAGE_TAG)
    p.add_argument("--worker-image", default=DEFAULT_WORKER_IMAGE)

    args = p.parse_args(argv)

    for removed, instead in REMOVED_FLAGS.items():
        if getattr(args, _removed_flag_dest(removed)) is not None:
            p.error(f"{removed} was removed with snapshot pinning (PIPELINE-4705): {instead}")
        delattr(args, _removed_flag_dest(removed))

    cohort = dit_cohorts.get(args.cohort)
    dit_cohorts.fill_sources(args, cohort, COHORT_SOURCES)
    # staging-2020 keeps the dates it had before cohorts existed (the same as
    # its cohort_stage_dates); any other cohort gets the shape over its window.
    stage_defaults = (
        (DEFAULT_START, DEFAULT_BACKFILL_END, DEFAULT_OUTAGE_START, DEFAULT_OUTAGE_END,
         DEFAULT_END)
        if cohort.name == dit_cohorts.STAGING_2020.name else cohort_stage_dates(cohort)
    )
    for dest, value in zip(_STAGE_DATE_DESTS, stage_defaults):
        if getattr(args, dest) is None:
            setattr(args, dest, value)
    # --no-pin reads the sources live and records no version, so only sources
    # that do not change may go unpinned: a frozen cohort's tables or DIT's own
    # pins. Whatever the --cohort, a datalake or production table is refused.
    changing = [
        s for s in (args.source_messages, args.source_segments)
        if not dit_cohorts.is_frozen_source(s)
    ]
    if args.no_pin and changing:
        p.error(
            f"--no-pin reads the sources live, and these may change during the run: "
            f"{', '.join(changing)}. Pin them (the default)."
        )

    # Cross-validate stage boundaries:
    #     start <= backfill_end < outage_start <= outage_end < end
    # ``outage_start == outage_end`` is allowed (one-day outage).
    try:
        start_d = date.fromisoformat(args.start)
        backfill_end_d = date.fromisoformat(args.backfill_end)
        outage_start_d = date.fromisoformat(args.outage_start)
        outage_end_d = date.fromisoformat(args.outage_end)
        end_d = date.fromisoformat(args.end)
    except ValueError as exc:
        p.error(f"invalid date in stage-boundary args: {exc}")

    if not (start_d <= backfill_end_d
            < outage_start_d <= outage_end_d
            < end_d):
        p.error(
            "date boundaries must satisfy "
            "start <= backfill_end < outage_start <= outage_end < end; "
            f"got start={args.start}, backfill_end={args.backfill_end}, "
            f"outage_start={args.outage_start}, outage_end={args.outage_end}, "
            f"end={args.end}."
        )

    if args.recovery_buffer_days < 0:
        p.error(
            f"--recovery-buffer-days must be >= 0; got "
            f"{args.recovery_buffer_days}."
        )

    # Stage 3 (recovery) starts at outage_start - recovery_buffer_days.
    # If recovery_buffer_days > (outage_start - start), Stage 3 starts
    # BEFORE the modelled history and reprocesses dates the oracle
    # ([start, end]) never covered -- so comparisons would diverge for
    # configuration reasons, not for the bug surface the workflow exists
    # to test. Fail fast with an actionable message. (Copilot review on
    # PR #63.) Users who genuinely want recovery to extend earlier can
    # move --start back; the contract is "every reprocess covers the
    # full modeled history forward to --end".
    max_buffer = (outage_start_d - start_d).days
    if args.recovery_buffer_days > max_buffer:
        p.error(
            f"--recovery-buffer-days ({args.recovery_buffer_days}) must "
            f"be <= (outage_start - start).days ({max_buffer}); otherwise "
            f"Stage 3 starts before --start ({args.start}) and reprocesses "
            f"dates the oracle never covered. Move --start earlier if "
            f"you want a deeper recovery window."
        )

    # 0 or a negative value would give the copies an expiration in the
    # past; fail early with an actionable message.
    if args.pin_expiration_days < 1:
        p.error(
            f"--pin-expiration-days must be >= 1; got {args.pin_expiration_days}."
        )
    if args.pin_max_gb <= 0:
        p.error(f"--pin-max-gb must be > 0; got {args.pin_max_gb}.")
    if args.reuse_pin is not None:
        try:
            dit_bq.parse_pin_stamp(args.reuse_pin)
        except ValueError as exc:
            p.error(f"--reuse-pin: {exc}")

    # --no-pin (live reads) and --reuse-pin (an earlier run's copies) both
    # decide what the jobs read and contradict each other. Reject the pair
    # at parse time so an ambiguous combination can't reach the read path.
    # (Copilot review on PR #63, for the flags' predecessors.)
    if args.no_pin and args.reuse_pin is not None:
        p.error(
            "--no-pin and --reuse-pin are mutually exclusive. --no-pin reads "
            "the live sources (nothing is copied or reused); --reuse-pin "
            "reads the copies of an earlier run with the same "
            "--experiment-id. Pick one."
        )

    # What the jobs read, for the cache key. main() sets both once the
    # sources are resolved; they stay None for --no-pin live reads.
    args.pinned_messages = None
    args.pinned_segments = None

    # The explicit sizing flags only; each job resolves its default by its
    # length (raw_gaps.sizing_for_job), as in mode_equivalence.py.
    args.cli_worker_sizing = worker_sizing_from_args(args)
    # Flag > min(default, ceiling env var, the vCPU budget's per-job cap); see
    # dit.workflow.worker_cap_within_budget. The budget only lowers the cap.
    args.vcpu_budget_plan = worker_cap_within_budget(
        args.max_num_workers, default=DEFAULT_MAX_NUM_WORKERS,
        vcpu_budget=args.vcpu_budget, jobs_at_once=dataflow_jobs_at_once(args),
        machine_types=run_machine_types(args.cli_worker_sizing),
    )
    args.vcpu_budget = args.vcpu_budget_plan.budget
    args.worker_cap = args.vcpu_budget_plan.cap
    args.max_num_workers = args.worker_cap.workers
    return args


def dataflow_jobs_at_once(args: argparse.Namespace) -> int:
    """The most Dataflow jobs a run holds at once, for the vCPU budget: two
    with ``--parallel`` (the staged chain and the oracle), else one; none on
    the docker runner or with ``--skip-pipelines``. Pure."""
    if args.runner != "dataflow" or args.skip_pipelines:
        return 0
    return 2 if args.parallel else 1


def _base_cfg(
    args: argparse.Namespace, messages: str, segments: str, *, labels: Sequence[str],
) -> dict[str, Any]:
    """The ``raw_gaps.make_config`` arguments every job of the run shares;
    ``messages`` and ``segments`` are the tables the jobs read."""
    return dict(
        bq_in_messages=messages,
        bq_in_segments=segments,
        ssvids=tuple(s.strip() for s in args.ssvids.split(",") if s.strip()),
        min_gap_length=args.min_gap_length,
        n_hours_before=args.n_hours_before,
        window_period_d=args.window_period_d,
        filter_good_seg=(args.filter_good_seg == "True"),
        skip_open_gaps=args.skip_open_gaps,
        service_account=args.service_account,
        bq_temp_dataset=args.bq_temp_dataset or None,
        dataflow_region=args.dataflow_region or None,
        dataflow_temp_bucket=args.dataflow_temp_bucket or None,
        dataflow_subnetwork=args.dataflow_subnetwork or None,
        worker_image=args.worker_image or None,
        labels=list(labels),
        max_num_workers=args.max_num_workers,
        # Explicit flags only: each job resolves its default by its length.
        worker_sizing=args.cli_worker_sizing,
    )


#: The cleanup label of a dry run's job configs: nothing is submitted.
DRY_RUN_LABELS = ("dit_run_id=dry-run",)


def _check_jobs(
    args: argparse.Namespace, messages: str, segments: str, *,
    start: date, backfill_end: date, outage_start: date, outage_end: date, end: date,
) -> None:
    """``--dry-run``: build the config and DAG of the 3 + 1 jobs offline
    (``raw_gaps.CHECK_RUNNER``), where pipe-gaps v0.17.x is installed."""
    try:
        importlib.import_module("pipe_gaps.pipelines.raw_gaps.factory")
    except ImportError as exc:
        logger.warning("--dry-run: pipe-gaps %s not importable (%s); job configs "
                       "are not checked", raw_gaps.PIPELINE_VERSION, exc)
        return
    base_cfg = _base_cfg(args, messages, segments, labels=DRY_RUN_LABELS)
    common = dict(base_cfg=base_cfg, experiment_id=args.experiment_id,
                  image_tag=args.image_tag)
    execute_outage_recovery(
        raw_gaps.CHECK_RUNNER, start=start, backfill_end=backfill_end,
        outage_start=outage_start, outage_end=outage_end, end=end,
        recovery_buffer_days=args.recovery_buffer_days,
        output=f"{PROJECT}.{args.dest_dataset}.outage_dry_run_{MODE_OUTAGE_RECOVERY}",
        filtered_messages=f"{messages}_outage_filtered" if args.synthetic_outage else None,
        **common,
    )
    execute_outage_oracle(
        raw_gaps.CHECK_RUNNER, start=start, end=end,
        output=f"{PROJECT}.{args.dest_dataset}.outage_dry_run_{MODE_OUTAGE_ORACLE}",
        **common,
    )
    logger.info("--dry-run: the config and DAG of all 4 jobs were built offline")


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(list(argv) if argv is not None else None)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    start = date.fromisoformat(args.start)
    backfill_end = date.fromisoformat(args.backfill_end)
    outage_start = date.fromisoformat(args.outage_start)
    outage_end = date.fromisoformat(args.outage_end)
    end = date.fromisoformat(args.end)

    if args.dry_run:
        # Before resolve_run_context, which can push an auto-snapshot of a
        # dirty tree or build a worker image: a dry run changes nothing.
        logger.info("--dry-run: the copies are dry-run only; nothing is created")
        if args.skip_pipelines:
            logger.info("--dry-run with --skip-pipelines: such a run pins nothing")
        else:
            src_msgs, src_segs = _resolve_sources(args)
            if args.no_pin:
                logger.info("--dry-run with --no-pin: nothing is copied, so nothing to estimate")
            if args.synthetic_outage:
                logger.info("--dry-run: the --synthetic-outage view is not created")
            _check_jobs(args, src_msgs, src_segs, start=start, backfill_end=backfill_end,
                        outage_start=outage_start, outage_end=outage_end, end=end)
        logger.info("--dry-run: no pipeline and no comparison ran")
        return 0

    repo_dir = os.getcwd()

    # The docker runner always builds from the working tree (see
    # ``_run_pipeline``'s ``build_from_source=True`` arg to ``dit_docker.run``),
    # so it never pulls the registry worker image. Skip the kaniko auto-build
    # in that case -- it'd be wasted work, especially noticeable on unreviewed
    # (dirty-tree) docker runs. Beam/dataflow runs still need the image.
    ctx = resolve_run_context(
        repo_dir=repo_dir,
        pipeline_name=PIPELINE_NAME,
        runner=args.runner,
        require_clean=args.require_clean,
        suffix=args.suffix,
        worker_image=args.worker_image,
        default_worker_image=DEFAULT_WORKER_IMAGE,
        build_from_source=(args.runner == "docker"),
    )
    args.run_context = ctx
    args.pipeline_commit = ctx.pipeline_commit
    args.unreviewed = ctx.unreviewed
    args.pipeline_commit_parent = ctx.pipeline_commit_parent
    args.worker_image = ctx.worker_image
    args.worker_image_digest = ctx.worker_image_digest
    args.run_id = ctx.run_id
    args.dit_commit = ctx.dit_commit

    suffix = _resolve_suffix(args)
    logger.info("experiment_id: %s", args.experiment_id)
    logger.info("Run suffix: %s", suffix)
    log_worker_caps({"every job": args.worker_cap})
    log_vcpu_budget({"every job": args.vcpu_budget_plan})
    log_worker_sizings(raw_gaps.describe_default_sizings(args.cli_worker_sizing))
    if args.runner == "dataflow":
        log_production_sizing_hint(
            args.cli_worker_sizing, raw_gaps.describe_default_sizings(args.cli_worker_sizing),
            [args.source_messages, args.source_segments],
        )
    logger.info("Stage 1 (initial backfill):           [%s, %s]", start, backfill_end)
    logger.info("       outage (skipped):              [%s, %s]",
                outage_start, outage_end)
    logger.info("Stage 2 (post-outage continuation):   [%s, %s]",
                outage_end + timedelta(days=1), end)
    recovery_start_day = outage_start - timedelta(days=args.recovery_buffer_days)
    logger.info("Stage 3 (recovery backfill):          [%s, %s]",
                recovery_start_day, end)
    if recovery_start_day < backfill_end:
        logger.info(
            "recovery start day %s is inside the initial backfill range "
            "[%s, %s]; this is allowed and exercises within-backfill "
            "SCD-2 re-layering",
            recovery_start_day, start, backfill_end,
        )

    dit_labels = _dit_run_labels(args)
    logger.info("dit labels: %s", dit_labels)

    base = f"{PROJECT}.{args.dest_dataset}.outage_{suffix}"
    recovery_table = f"{base}_{MODE_OUTAGE_RECOVERY}"
    oracle_table = f"{base}_{MODE_OUTAGE_ORACLE}"
    logger.info("output views (each over <view>_%s):", raw_gaps.VERSIONED_SUFFIX)
    logger.info("  %s  (staged outage_recovery)", recovery_table)
    logger.info("  %s  (single-shot oracle)",       oracle_table)

    if not args.skip_pipelines:
        # What every job reads: copies made now, an earlier run's copies
        # (--reuse-pin), or the live sources (--no-pin). Only here, not with
        # --skip-pipelines: a compare-only run reads no source, and a copy
        # costs a query.
        src_msgs, src_segs = _resolve_sources(args)
        logger.info("source tables: %s, %s", src_msgs, src_segs)
        if not args.no_pin:
            # For the cache key (canonical_params_dict).
            args.pinned_messages, args.pinned_segments = src_msgs, src_segs

        # M6b (issue #59): derive the outage-filtered messages view on top of
        # whichever messages table resolved above -- the pin and the filter
        # compose. Stages 1+2 read the filtered view (threaded through
        # execute_outage_recovery's filtered_messages param); stage 3 + the
        # oracle keep reading src_msgs unfiltered.
        filtered_msgs: Optional[str] = None
        if args.synthetic_outage:
            filtered_msgs = _derive_synthetic_outage_view(
                args,
                source_messages_fqn=src_msgs,
                outage_start=outage_start,
                outage_end=outage_end,
            )

        base_cfg = _base_cfg(args, src_msgs, src_segs, labels=dit_labels)
        recovery_kwargs = dict(
            runner=args.runner,
            base_cfg=base_cfg,
            start=start,
            backfill_end=backfill_end,
            outage_start=outage_start,
            outage_end=outage_end,
            end=end,
            recovery_buffer_days=args.recovery_buffer_days,
            output=recovery_table,
            experiment_id=args.experiment_id,
            image_tag=args.image_tag,
            # M6b: None unless --synthetic-outage; stages 1+2 read this,
            # stage 3 reads base_cfg's unfiltered messages.
            filtered_messages=filtered_msgs,
        )
        oracle_kwargs = dict(
            runner=args.runner,
            base_cfg=base_cfg,
            start=start, end=end,
            output=oracle_table,
            experiment_id=args.experiment_id,
            image_tag=args.image_tag,
        )

        def _wrap_recovery() -> str:
            return _run_with_cache(
                execute_outage_recovery,
                args=args, mode=MODE_OUTAGE_RECOVERY,
                output_fqn=recovery_table, execute_kwargs=recovery_kwargs,
            )

        def _wrap_oracle() -> str:
            return _run_with_cache(
                execute_outage_oracle,
                args=args, mode=MODE_OUTAGE_ORACLE,
                output_fqn=oracle_table, execute_kwargs=oracle_kwargs,
            )

        if args.parallel:
            # The oracle has no dependency on the staged path (different
            # output table, reads the unfiltered source), so it can run
            # alongside the whole 3-stage chain. The 3 staged jobs stay
            # sequential among themselves inside execute_outage_recovery
            # (same WRITE_APPEND SCD-2 table; each stage's pre-write DELETE
            # depends on prior state). Mirrors mode_equivalence's --parallel;
            # dit.runners.dataflow serialises only Beam's submit step
            # (_DATAFLOW_SUBMIT_LOCK) and parallelises wait_until_finish.
            # Wall-clock: ~max(S1+S2+S3, oracle) instead of the sum -- the
            # oracle is a full-range job (~Stage 1's cost), so this saves
            # roughly a third of the run.
            with ThreadPoolExecutor(max_workers=2) as ex:
                f_recovery = ex.submit(_wrap_recovery)
                f_oracle = ex.submit(_wrap_oracle)
                recovery_table = f_recovery.result()
                oracle_table = f_oracle.result()
        else:
            recovery_table = _wrap_recovery()
            oracle_table = _wrap_oracle()

    if args.skip_comparisons:
        return 0

    logger.info("=" * 80)
    logger.info("comparison: %s vs %s", MODE_OUTAGE_RECOVERY, MODE_OUTAGE_ORACLE)
    logger.info("=" * 80)
    # Both are latest-state views (bq_out_gaps); see the module docstring for
    # what the view's min_gap_length filter hides.
    rc = dit_compare.compare_tables(recovery_table, oracle_table, keys=COMPARE_KEYS)
    if rc != 0:
        logger.error(
            "outage_recovery vs oracle reported differences. Two known "
            "classes (issue #59 forensics): (a) OUTAGE-CLASS LEFTOVERS -- "
            "sub-threshold closed gaps starting in the last hour before "
            "the outage boundary, surviving the recovery into the view (a "
            "pipe-gaps regression; RED on pre-MAP-1676 code; since v0.10.1 "
            "the view filters them, so here the filter regressed). "
            "Signature: asymmetric only-in-staged keys + "
            "staged row count exceeding the oracle's. (b) CLOSE-PATH "
            "NON-DETERMINISM -- symmetric only-in counts and "
            "msgid/coordinate value diffs; a separate known pipe-gaps "
            "issue, NOT outage-related. Inspect the table-check summary "
            "to attribute before treating this as an outage regression."
        )
        return 1
    logger.info("outage_recovery vs oracle matched -- no bug-shape divergence.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
