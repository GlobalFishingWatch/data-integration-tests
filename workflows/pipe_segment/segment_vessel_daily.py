"""Mode equivalence, base against head, of pipe-segment's ``segment-vessel-daily`` step.

Written for pipe-segment PR #257 ("compute all days of segment_vessel_daily
in a single query", head 9a1ca86) against production's release v6.1.1
(81780b9, pipe-segment ``origin/main`` on 2026-12-09). It works for any
pipe-segment version with the v6 command line.

The sequential modes ran in Cloud Build on 2026-12-09 and 2026-12-10, and
``6_parallel`` (added 2026-12-10) on the staging datalake's 15 months the same
day (Cloud Build 4aed1654; ``workflows/pipe_segment/README.md``, run
history). What the docstrings say about pipe-segment was
read from its code with ``git show`` / ``git diff`` (v6.1.1 and the PR head);
what they say about production was read from composer-dags-production's
rendered DAG snapshots (``dit composer-dag``). Inferences are labelled.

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
the other, except those of ``6_parallel``, which run at the same time.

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
* ``6_parallel``: the window cut into slices (``--slices``, default
  ``month``) whose calls run at the same time, all into the variant's one
  table. Opt-in. Same number and meaning as port visits' ``6_parallel``.
  Below.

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

Parallel slices: ``6_parallel``
-------------------------------
At v6.1.1 and at the PR head each day's output reads only the input over
``[D - 29, D]``, never the step's own output (``main.py``,
``segment_vessel_daily.sql.j2``): days are independent at the data level, so
slices could load at the same time. This mode tests it. The step's
declaration (``workflows/pipe_segment/orchestration.py``) is ``allowed``,
independent of the previous run, ``verified``: the owner recorded Cloud Build
4aed1654 on 2026-12-11 (15 month slices of the staging datalake, identical to
one call). Shown for month slices only; slices within one month are untested.

* One call per slice, every slice into the variant's one table; ``6_parallel@base``
  runs production's image. ``--max-concurrent-slices`` caps how many run at
  once; default: all, at most ``DEFAULT_MAX_CONCURRENT_SLICES`` (15: the
  most slices at once a run has shown without a BigQuery limit error, Cloud
  Build 4aed1654; a measured floor, not a safe edge).
* It is compared with the reference only (``--compare`` decides the pairs of
  the other variants), which must run its calls in order: a selection of
  ``6_parallel`` variants alone is refused. The outcome (identical, different,
  or a slice failed) is judged against the declaration
  (``dit.orchestration.judge``). With ``allowed``, identical passes and a
  difference or a failed slice fails (exit 1); with ``unknown`` the outcome is
  the same, and the log says how to record a passing run. Nothing changes the
  declaration automatically.
* A failed slice is an outcome, not a crash: every slice is awaited, the
  failures are listed, the variant is not compared, and its run-cache row is
  written with status ``failed``. The mode never reads the run cache.

Each call creates the table if needed, deletes its days (a DML ``DELETE``),
appends them with query jobs (WRITE_APPEND; one per day at v6.1.1, one per
call at the PR head), then patches the table's metadata. The table is
partitioned by MONTH on ``day`` (``table_config.py``). BigQuery's limits
(docs.cloud.google.com/bigquery/quotas and .../docs/data-manipulation-language,
read 2026-12-10):

* at most 2 mutating DML statements run at once per table, up to 20 more
  wait; more fail ("Too many DML statements outstanding"). So no more than
  22 slices may run at once per table (``MAX_SLICES_IN_FLIGHT``, refused at
  parse time); variants side by side write different tables, so they count
  per table;
* concurrent mutating DML on the same partition conflict, and BigQuery reruns
  a conflicting statement up to three times. Slices that share a calendar
  month delete from one monthly partition at once: the plan warns. Month
  slices share none. Whether a ``DELETE`` that matches no row counts as a
  mutation of its partition is not documented, and still open: the run of
  month slices could not show it;
* 50 table updates per 10 seconds per partitioned table (appends, DML,
  metadata): the plan warns when more than ``APPEND_RATE_MEASURED_SLICES``
  (15) slices run at once. 15 is the most a run has shown without a
  rate-limit error (Cloud Build 4aed1654: 15 month slices of v6.1.1, 457 day
  queries, roughly 25 table updates per 10 seconds on average), a measured
  floor, not a safe edge: a faster image or a denser window could exceed the
  limit at 15 or fewer slices, with no warning. A warning only;
* at 15 slices gfw-common's metadata update found the table changed 20 times
  and its 412 retry (about 120 seconds) recovered each time. Above 15, up to
  the 22 allowed, that margin is not measured: the metadata-update retry,
  not the DML queue, may be what limits more slices at once;
* 25 DML statements per 10 seconds per table, and 30,000 partition
  modifications per day per column-partitioned table, to which DML does not
  count (both on the quotas page): a run stays far below both.

A Ctrl-C or a cancelled build while slices wait for a free place requests
the run's stop (``dit.runstate``): the waiting slices are not started, the
running ones finish. ``main`` clears a stop request left in the process once,
before any variant runs.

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
``6_parallel`` never reads it either: a concurrency outcome need not repeat,
and a hit would report an older run's result as this run's. Its row is
written, also when a slice failed (status ``failed``), so ``make
dit-cancel`` finds the table.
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

Every line a call's container writes starts with its variant's label, and
for ``6_parallel`` its slice (``[6_parallel@base slice 3/15] ...``), so the
output of calls running at once stays readable.

Example (the default: the PR's code in five shapes against v6.1.1)::

    dit run workflows/pipe_segment/segment_vessel_daily.py --experiment-id pr257 --parallel

The staging datalake's 15 months, with month slices loaded at the same time
on both sides::

    dit run workflows/pipe_segment/segment_vessel_daily.py --experiment-id pr257 \\
        --start 2025-05-01 --end 2026-07-31 --parallel \\
        --modes 1_bf@base,1_bf,2_bfd,3_bftruncate,8_chunks,6_parallel@base,6_parallel
"""
from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import hashlib
import logging
import os
import re
import subprocess
import sys
import uuid
from collections.abc import Collection, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone

from google.cloud import bigquery

from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import git_info as dit_git_info
from dit import orchestration as dit_orchestration
from dit import runstate as dit_runstate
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
from workflows.pipe_segment import orchestration as ps_orchestration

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
#: Slices whose calls run at the same time, into one table. Same number and
#: meaning as port visits' 6_parallel. Opt-in.
MODE_PARALLEL = "6_parallel"

#: Modes selectable via --modes, in canonical order. 6_parallel comes last,
#: so the first selected variant, the reference, is a sequential one whenever
#: one is selected.
MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_DAILY, MODE_CHUNKS, MODE_PARALLEL)

#: The modes whose calls run one after the other.
SEQUENTIAL_MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE, MODE_DAILY, MODE_CHUNKS)

#: --slices of 6_parallel when not given: calendar months, which share no
#: monthly partition of the output table.
DEFAULT_SLICES = dit_slices.KIND_MONTH
DEFAULT_SLICES_SPEC = dit_slices.parse_spec(DEFAULT_SLICES)

#: BigQuery runs at most 2 mutating DML statements (UPDATE, DELETE, MERGE) at
#: once per table and queues up to 20 more; more fail with "Too many DML
#: statements outstanding against table ..., limit is 20"
#: (docs.cloud.google.com/bigquery/docs/data-manipulation-language, "UPDATE,
#: DELETE, MERGE DML concurrency", and .../bigquery/quotas, read 2026-12-10).
#: Every call starts with one DELETE on its variant's table.
DML_RUNNING_PER_TABLE = 2
DML_QUEUED_PER_TABLE = 20
#: The most slices of one variant that may run at once: their DELETEs, all
#: submitted together, must fit in the running and queued places of the table.
#: Variants side by side (--parallel) write different tables, so they do not
#: add up. Also under BigQuery's 25 DML statements per 10 seconds per table
#: (.../bigquery/quotas, "Maximum rate of DML statements for each table").
MAX_SLICES_IN_FLIGHT = DML_RUNNING_PER_TABLE + DML_QUEUED_PER_TABLE
#: The run that put 15 slices at once on one table: Cloud Build 4aed1654
#: (run 727a0df3fb4e, 2026-12-10), the staging datalake's 15 months in month
#: slices on both sides, 457 v6.1.1 day queries in the base's slices. No DML
#: conflict, no "Too many DML statements outstanding", no rate-limit error, at
#: roughly 25 table updates per 10 seconds on average (half the limit below);
#: gfw-common's metadata update retried a 412 20 times and recovered each time.
#: For the docs and tests; the --help and the warning point to the README's
#: run history instead.
MEASURED_RUN = "4aed1654"
#: The most slices at once a run has shown without a BigQuery limit error: a
#: measured floor, not a safe edge. A faster image or a denser window could
#: exceed a limit with fewer slices.
MEASURED_SLICES_IN_FLIGHT = 15
#: --max-concurrent-slices when not given: all slices, at most 15, the size
#: one run showed (owner may change it). Month slices over the 15-month
#: default window of the staging datalake are 15. 15 DELETEs fit in the DML
#: queue even before any has started running.
DEFAULT_MAX_CONCURRENT_SLICES = MEASURED_SLICES_IN_FLIGHT

#: BigQuery allows 50 table updates per 10 seconds per partitioned table:
#: query jobs that append, DML, and metadata updates together
#: (.../bigquery/quotas, "Maximum rate of table metadata update operations per
#: partitioned table", read 2026-12-10). The error is transient.
TABLE_UPDATES_PER_10_SECONDS = 50
#: The plan warns when more slices than this run at once: more than a run has
#: shown without a rate-limit error. Not a bound: at this many or fewer the
#: rate can still be exceeded (a faster image, a denser window), with no
#: warning. v6.1.1 appends one day per query, one query after the other; the
#: PR head one query per call.
APPEND_RATE_MEASURED_SLICES = MEASURED_SLICES_IN_FLIGHT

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
#: every sequential shape. 6_parallel is opt-in.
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

    @property
    def parallel(self) -> bool:
        """Whether its calls run at the same time (``6_parallel``)."""
        return self.mode == MODE_PARALLEL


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
    slices: dit_slices.SliceSpec = DEFAULT_SLICES_SPEC,
) -> tuple[Slice, ...]:
    """The days of each call of ``mode`` over ``[start, end]``, in run order. Pure.
    ``--tail-days 0`` gives no tail: ``2_bfd`` and ``3_bftruncate`` are then
    one call over the window, as ``1_bf``. ``6_parallel``'s calls (``slices``,
    from ``--slices``) have no order: they run at the same time."""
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
    if mode == MODE_PARALLEL:
        return dit_slices.plan(slices, start, end)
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
    slices: dit_slices.SliceSpec = DEFAULT_SLICES_SPEC,
) -> tuple[Job, ...]:
    """The calls of ``variant`` over ``[start, end]``, in run order. Pure.

    ``ValueError`` unless they cover the window with no gap and end on its
    last day (``dit.slices.check_chain``). The step carries no state from one
    call to the next (each reads only the input), so the order does not
    matter for its output; the check is what guarantees that every day of
    the window is written. ``6_parallel``'s slices run at the same time, so
    they must cover the window exactly once instead
    (``dit.slices.check_partition``)."""
    planned = plan_slices(
        variant.mode, start, end, tail_days=tail_days, chunks=chunks, slices=slices,
    )
    if variant.parallel:
        dit_slices.check_partition(planned, start=start, end=end)
    else:
        dit_slices.check_chain(planned, start=start, end=end)
    return tuple(
        Job(variant, iteration, len(planned), first, last)
        for iteration, (first, last) in enumerate(planned, start=1)
    )


def jobs_of(args: argparse.Namespace, variant: Variant) -> tuple[Job, ...]:
    """The calls of ``variant`` over the run's window, as ``args`` sets them."""
    start, end = args.date_range
    return plan_jobs(
        variant, start, end, tail_days=args.tail_days, chunks=args.chunks, slices=args.slices,
    )


def _plans(args: argparse.Namespace) -> dict[Variant, tuple[Job, ...]]:
    return {variant: jobs_of(args, variant) for variant in args.variants}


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
# 6_parallel: slices at once
# --------------------------------------------------------------------------

def slices_in_flight(total: int, max_concurrent: int | None) -> int:
    """How many of ``total`` slices run at once: ``--max-concurrent-slices``,
    else all, at most ``DEFAULT_MAX_CONCURRENT_SLICES``. Pure."""
    return min(total, max_concurrent or DEFAULT_MAX_CONCURRENT_SLICES)


def validate_parallel(
    variants: Sequence[Variant],
    *,
    slices: str | None,
    max_concurrent: int | None,
    window: tuple[date, date],
) -> tuple[Slice, ...]:
    """The slices of ``6_parallel`` over the inclusive ``window``, or ``()``
    when no ``6_parallel`` variant is selected. Pure.

    ``SystemExit`` when the selection cannot test anything or would break a
    BigQuery limit: ``--slices`` or ``--max-concurrent-slices`` without a
    ``6_parallel`` entry (the run would read as if slices had been tested);
    no reference that runs its calls in order (the first selected variant);
    a spec that does not cover the window exactly once; a single slice (the
    same call as ``1_bf``); more slices at once than a table's DML places
    (``MAX_SLICES_IN_FLIGHT``)."""
    parallel = [variant for variant in variants if variant.parallel]
    if not parallel:
        given = [flag for flag, value in (("--slices", slices),
                                          ("--max-concurrent-slices", max_concurrent))
                 if value is not None]
        if given:
            raise SystemExit(
                f"error: {' and '.join(given)} need a {MODE_PARALLEL} entry in --modes"
            )
        return ()
    if variants[0].parallel:
        raise SystemExit(
            f"error: {MODE_PARALLEL} is compared with the reference, the first selected "
            f"variant, which must run its calls in order: add one, e.g. "
            f"{MODE_BF}{SIDE_SEPARATOR}{SIDE_BASE} (production's code in one call)."
        )
    start, end = window
    try:
        planned = dit_slices.plan(dit_slices.parse_spec(slices or DEFAULT_SLICES), start, end)
        dit_slices.check_partition(planned, start=start, end=end)
    except ValueError as exc:
        raise SystemExit(f"--slices: {exc}") from None
    if len(planned) < 2:
        raise SystemExit(
            f"error: --slices gives one slice over [{start}, {end}]: that is the same call "
            f"as {MODE_BF}, so nothing would be tested. Choose a spec with at least two "
            f"slices."
        )
    in_flight = slices_in_flight(len(planned), max_concurrent)
    if in_flight > MAX_SLICES_IN_FLIGHT:
        raise SystemExit(
            f"error: {in_flight} slices of {MODE_PARALLEL} would run at once, each starting "
            f"with a DELETE on its variant's table. BigQuery runs at most "
            f"{DML_RUNNING_PER_TABLE} DML statements at once per table and queues "
            f"{DML_QUEUED_PER_TABLE} more; further ones fail (\"Too many DML statements "
            f"outstanding\"). Pass --max-concurrent-slices {MAX_SLICES_IN_FLIGHT} or less "
            f"(default: {DEFAULT_MAX_CONCURRENT_SLICES})."
        )
    return planned


def _months(first: date, last: date) -> tuple[tuple[int, int], ...]:
    """The calendar months ``(year, month)`` that ``[first, last]`` touches."""
    count = (last.year - first.year) * 12 + last.month - first.month + 1
    return tuple(
        divmod(first.year * 12 + first.month - 1 + offset, 12) for offset in range(count)
    )


def shared_months(slices: Sequence[Slice]) -> dict[str, tuple[Slice, ...]]:
    """The calendar months (``YYYY-MM``) that more than one slice touches,
    with those slices, in month order. Pure. The output table is partitioned
    by MONTH on ``day``, so these slices delete and append in one partition
    at the same time."""
    by_month: dict[str, tuple[Slice, ...]] = {}
    for piece in slices:
        for year, month0 in _months(*piece):
            key = f"{year:04d}-{month0 + 1:02d}"
            by_month[key] = (*by_month.get(key, ()), piece)
    return {month: pieces for month, pieces in sorted(by_month.items()) if len(pieces) > 1}


def parallel_warnings(slices: Sequence[Slice], max_concurrent: int | None) -> list[str]:
    """What the plan warns about ``6_parallel``'s slices. Pure. Empty when no
    slice is planned."""
    if not slices:
        return []
    warnings = []
    shared = shared_months(slices)
    if shared:
        months = ", ".join(f"{month} ({len(pieces)} slices)" for month, pieces in shared.items())
        warnings.append(
            f"{MODE_PARALLEL}: slices share monthly partitions of the output table: {months}. "
            f"Their DELETEs and appends run in one partition at the same time. BigQuery reruns "
            f"a DML statement that conflicts on a partition up to three times; after that the "
            f"slice fails (\"Could not serialize access to table ... due to concurrent "
            f"update\"). Slices of whole months (--slices {DEFAULT_SLICES}) share none."
        )
    in_flight = slices_in_flight(len(slices), max_concurrent)
    if in_flight > APPEND_RATE_MEASURED_SLICES:
        warnings.append(
            f"{MODE_PARALLEL}: {in_flight} slices at once on each {MODE_PARALLEL} table, more "
            f"than the {APPEND_RATE_MEASURED_SLICES} that one run has shown without a BigQuery "
            f"rate-limit error (workflows/pipe_segment/README.md, run history; pipe-segment "
            f"v6.1.1 appends one day per query). That is a measured floor, not a safe edge. "
            f"More slices may exceed BigQuery's {TABLE_UPDATES_PER_10_SECONDS} table updates "
            f"per 10 seconds per partitioned table (\"Exceeded rate limits: too many partitioned "
            f"table update operations\"), and the margin of the metadata update's retry when "
            f"the table changed is not measured above {APPEND_RATE_MEASURED_SLICES}. The "
            f"rate-limit error is transient, and the BigQuery client restarts a query job that "
            f"fails with it (read in google-cloud-bigquery 3.41.0, not run); a slice that "
            f"still fails is a failed outcome. --max-concurrent-slices "
            f"{APPEND_RATE_MEASURED_SLICES} stays at the size measured."
        )
    return warnings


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
        f"{job.variant.label} {_job_word(job)} {job.iteration}/{job.total}: {span}; reads the "
        f"copy over {lookback}..{job.end}; deletes and writes those days of "
        f"{output_table(args, suffix, job.variant)}"
    )


def _job_word(job: Job) -> str:
    """``slice`` for a call of ``6_parallel``, ``call`` otherwise."""
    return "slice" if job.variant.parallel else "call"


def output_prefix(job: Job) -> str:
    """What each line of ``job``'s container output starts with: its variant,
    and for ``6_parallel`` its slice (``[6_parallel@base slice 3/15] ``). Pure."""
    where = f" slice {job.iteration}/{job.total}" if job.variant.parallel else ""
    return f"[{job.variant.label}{where}] "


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


class ParallelSlicesFailed(Exception):
    """At least one slice of a ``6_parallel`` variant failed. Every slice was
    awaited; ``failures`` describes each failed one. An outcome judged against
    the step's declaration, not a crash: the run goes on with the other
    variants and compares nothing with this one."""

    def __init__(self, variant: Variant, failures: Sequence[str], total: int) -> None:
        self.variant = variant
        self.failures = tuple(failures)
        self.total = total
        super().__init__(
            f"{variant.label}: {len(self.failures)} of {total} slice(s) failed: "
            + "; ".join(self.failures)
        )


def _call(args: argparse.Namespace, job: Job, *, suffix: str, source: str) -> int:
    """Run one call in its container; return its exit code."""
    logger.info("%s", describe_job(args, job, suffix=suffix))
    return dit_docker.run(
        variant_image(args, job.variant), job_argv(args, job, suffix=suffix, source=source),
        **_docker_run_kwargs(args, job.variant), output_prefix=output_prefix(job),
    )


def run_variant(args: argparse.Namespace, variant: Variant, *, suffix: str, source: str) -> None:
    """Run ``variant``'s calls one after the other; the first failure ends it.
    ``6_parallel``'s calls run at the same time instead (:func:`run_parallel`)."""
    if variant.parallel:
        run_parallel(args, variant, suffix=suffix, source=source)
        return
    for job in jobs_of(args, variant):
        rc = _call(args, job, suffix=suffix, source=source)
        if rc != 0:
            raise JobFailed(
                f"segment-vessel-daily failed (rc={rc}): {variant.label} call "
                f"{job.iteration}/{job.total} [{job.start}, {job.end}]. Its later calls were "
                f"not run; its table holds what the calls before it wrote."
            )


def _wait_or_stop(futures: Collection[concurrent.futures.Future]) -> None:
    """Wait for every future. A ``BaseException`` raised in this thread while
    it waits (Ctrl-C's ``KeyboardInterrupt``, or the ``SystemExit`` of ``dit
    run``'s SIGTERM handler, which has requested the stop already; the first
    reason is kept) requests the run's stop ("interrupted") before it
    propagates. Leaving a thread pool waits for its work, so without it every
    queued slice would still start. As ``pipe_segment/ais.py``'s
    ``run_variants`` does."""
    try:
        concurrent.futures.wait(futures)
    except BaseException:
        dit_runstate.request_stop("interrupted")
        raise


def _slice_problem(future: concurrent.futures.Future) -> str | None:
    """Why a slice failed, or ``None``: its exception, or the text it returned."""
    error = future.exception()
    return f"{type(error).__name__}: {error}" if error is not None else future.result()


def run_parallel(args: argparse.Namespace, variant: Variant, *, suffix: str, source: str) -> None:
    """Submit ``variant``'s slices at once (at most ``--max-concurrent-slices``
    at a time), then await them all.

    Each slice is one call into the variant's one table. A failed slice does
    not stop the others; once all are done, :class:`ParallelSlicesFailed`
    lists the failures. A slice that has not started when the run is asked to
    stop (``dit.runstate``: set by ``dit run``'s SIGTERM handler, or by an
    interrupt of the wait, :func:`_wait_or_stop`) is not started, and counts
    as failed; a running call is not interrupted."""
    jobs = jobs_of(args, variant)
    at_once = slices_in_flight(len(jobs), args.max_concurrent_slices)
    logger.info("%s: %d slice(s), %d at a time%s", variant.label, len(jobs), at_once,
                "" if at_once == len(jobs) else " (the others wait for a free place)")

    def one(job: Job) -> str | None:
        reason = dit_runstate.stop_requested()
        if reason is not None:
            return f"not started: the run was asked to stop ({reason})"
        rc = _call(args, job, suffix=suffix, source=source)
        return None if rc == 0 else f"segment-vessel-daily failed (rc={rc})"

    with concurrent.futures.ThreadPoolExecutor(max_workers=at_once) as pool:
        futures = {job: pool.submit(one, job) for job in jobs}
        _wait_or_stop(futures.values())
    failures = [
        f"slice {job.iteration}/{job.total} [{job.start}, {job.end}]: {problem}"
        for job, problem in ((job, _slice_problem(future)) for job, future in futures.items())
        if problem is not None
    ]
    for failure in failures:
        logger.error("%s %s", variant.label, failure)
    if failures:
        raise ParallelSlicesFailed(variant, failures, len(jobs))


# --------------------------------------------------------------------------
# Run cache
# --------------------------------------------------------------------------

def canonical_params_dict(args: argparse.Namespace, variant: Variant, *, source: str) -> dict:
    """What decides a variant's output, besides its code: the side, the
    window, every call's days (which hold ``--tail-days``, ``--chunks`` and
    ``6_parallel``'s ``--slices``), the window length and the pinned copy's
    name (experiment id, source table, window and pin stamp). Runner-only
    settings are left out, ``--max-concurrent-slices`` included."""
    start, end = args.date_range
    jobs = jobs_of(args, variant)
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
    image's provenance (:func:`variant_context`). ``6_parallel`` never reads
    the cache: a concurrency outcome need not repeat, and a hit would report
    an older run's result as this run's. Its row is still written, also when
    a slice failed (``RECORDED_FAILURES`` holds ``ParallelSlicesFailed``)."""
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
        use_cache=not args.no_cache and not _from_source(args, variant) and not variant.parallel,
        record_failures=RECORDED_FAILURES,
        output_expiration_days=args.output_expiration_days,
    )


@dataclasses.dataclass(frozen=True)
class RunResults:
    """Each variant's table to compare, and the ``6_parallel`` variants whose
    slices failed (their tables hold part of the window)."""

    tables: Mapping[Variant, str]
    slice_failures: Mapping[Variant, ParallelSlicesFailed]


def run_all(args: argparse.Namespace, *, suffix: str, source: str) -> RunResults:
    """Every selected variant, in order or in parallel threads. In parallel,
    the others run to completion before a failure is raised, and an
    interrupt of the main thread's wait requests the run's stop
    (:func:`_wait_or_stop`), so a ``6_parallel`` variant starts no more of
    its slices. A failed slice of ``6_parallel`` is an outcome, not a
    failure: it is recorded in the result and the run goes on."""
    def run(variant: Variant) -> tuple[str, ParallelSlicesFailed | None]:
        try:
            return run_variant_cached(args, variant, suffix=suffix, source=source), None
        except ParallelSlicesFailed as exc:
            return output_table(args, suffix, variant), exc

    if not args.parallel:
        outcomes = {variant: run(variant) for variant in args.variants}
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(args.variants)) as pool:
            futures = {variant: pool.submit(run, variant) for variant in args.variants}
            _wait_or_stop(futures.values())
        outcomes = {variant: future.result() for variant, future in futures.items()}
    return RunResults(
        tables={variant: table for variant, (table, _) in outcomes.items()},
        slice_failures={variant: exc for variant, (_, exc) in outcomes.items() if exc is not None},
    )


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


def comparison_plan(
    variants: Sequence[Variant], compare: str, *, failed: Collection[Variant] = (),
) -> list[tuple[Variant, Variant]]:
    """The pairs compared. Pure. The variants that run their calls in order
    are paired as ``--compare`` says (``dit.workflow.comparison_pairs``);
    each ``6_parallel`` variant is compared with the reference only, the
    first selected, unless its slices failed (``failed``). Without a
    ``6_parallel`` variant: exactly ``comparison_pairs(variants, compare)``."""
    sequential = [variant for variant in variants if not variant.parallel]
    reference = variants[0] if variants else None
    return [
        *dit_workflow.comparison_pairs(sequential, compare),
        *((reference, variant) for variant in variants
          if variant.parallel and variant not in failed),
    ]


def compare_all(
    args: argparse.Namespace, tables: Mapping[Variant, str], *,
    failed: Collection[Variant] = (),
) -> Verdicts:
    """Compare the pairs of :func:`comparison_plan` on the keys, exactly."""
    verdicts: Verdicts = {}
    for a, b in comparison_plan(args.variants, args.compare, failed=failed):
        rc = dit_compare.compare_tables(tables[a], tables[b], keys=COMPARE_KEYS, exact=True)
        verdicts[(a, b)] = rc
        logger.info("compare %s vs %s -> rc=%s", a.label, b.label, rc)
    return verdicts


def declaration() -> dit_orchestration.StepOrchestration:
    """The step's orchestration declaration (``workflows/pipe_segment/orchestration.py``)."""
    return ps_orchestration.ORCHESTRATION.step(STEP)


#: What a run's log says when a parallel-slices test may be recorded.
RECORD_HINT = (
    f"To record it, edit workflows/pipe_segment/orchestration.py by hand: step {STEP}, "
    f"its parallel_slices and status, with this run's Cloud Build id as the source. "
    f"Nothing records it automatically."
)


def judge_parallel(
    variant: Variant, *, failure: ParallelSlicesFailed | None, compare_rc: int | None,
) -> dit_orchestration.Judgement:
    """Judge a ``6_parallel`` variant's outcome against the step's declaration,
    and log the verdict and what it means for Airflow. A failed slice is the
    outcome ``failed``, judged without a comparison; otherwise ``compare_rc``
    is the comparison with the reference."""
    step = declaration()
    outcome = dit_orchestration.outcome_of(
        slices_failed=failure is not None, compare_rc=compare_rc,
    )
    judgement = dit_orchestration.judge(step, outcome)
    log = logger.warning if judgement.warning or judgement.exit_code else logger.info
    log("%s: %s -- %s", variant.label, judgement.verdict, judgement.message)
    log("%s: Airflow, as declared: %s", variant.label, dit_orchestration.airflow_guidance(step))
    if (outcome == dit_orchestration.OUTCOME_IDENTICAL
            and step.status != dit_orchestration.STATUS_VERIFIED):
        log("%s: %s", variant.label, RECORD_HINT)
    return judgement


def summarize(
    verdicts: Verdicts,
    judgements: Mapping[Variant, dit_orchestration.Judgement] | None = None,
    failures: Mapping[Variant, ParallelSlicesFailed] | None = None,
) -> str:
    lines = ["", "pipe-segment segment-vessel-daily summary:"]
    lines += [
        f"  {a.label} vs {b.label}  -> {'IDENTICAL' if rc == 0 else 'DIFFERENT'}"
        for (a, b), rc in verdicts.items()
    ]
    lines += [
        f"  {variant.label}: {len(failure.failures)} of {failure.total} slice(s) failed; "
        f"not compared"
        for variant, failure in (failures or {}).items()
    ]
    lines += [
        f"  {variant.label}: judged against the declaration: {judgement.verdict}, exit "
        f"{judgement.exit_code}, {parallel_cause(variant, verdicts, failures or {})}"
        for variant, judgement in (judgements or {}).items()
    ]
    return "\n".join(lines)


def parallel_cause(
    variant: Variant, verdicts: Verdicts, failures: Mapping[Variant, ParallelSlicesFailed],
) -> str:
    """What a ``6_parallel`` variant's judgement rests on, for the summary:
    failed slices, or its comparison with the reference. Pure. A non-zero
    comparison code can also mean the comparison itself failed; the log says
    which."""
    if variant in failures:
        return "from failed slices"
    rc = next((rc for (_, b), rc in verdicts.items() if b == variant), None)
    if rc is None:
        return "not compared"
    if rc == 0:
        return "no difference from the reference"
    return "from a difference with the reference"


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


def _positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a whole number, got {value!r}") from None
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {number}")
    return number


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
            f"window as --chunks says. {MODE_PARALLEL} (opt-in) runs the slices of --slices "
            f"at the same time, into one table; it is compared with the first selected only "
            f"and judged against the step's orchestration declaration."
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
    p.add_argument("--slices", default=None,
                   help=f"With {MODE_PARALLEL} only: how the window is cut into slices that "
                        f"run at the same time. {dit_slices.SPEC_HELP} At least two, covering "
                        f"the window exactly once. Default {DEFAULT_SLICES}: the output table "
                        f"is partitioned by month, and slices that share a month delete and "
                        f"append in one partition at once (the plan warns).")
    p.add_argument("--max-concurrent-slices", type=_positive_int, default=None, metavar="N",
                   help=f"With {MODE_PARALLEL} only: how many slices of a variant run at once. "
                        f"Default: all, at most {DEFAULT_MAX_CONCURRENT_SLICES}: the most a run "
                        f"has shown without a BigQuery limit error (workflows/pipe_segment/"
                        f"README.md, run history), a measured floor, not a safe edge; more "
                        f"warns. At most {MAX_SLICES_IN_FLIGHT}: each slice starts "
                        f"with a DELETE, and BigQuery runs {DML_RUNNING_PER_TABLE} DML "
                        f"statements at once per table and queues {DML_QUEUED_PER_TABLE} more. "
                        f"A cap makes later slices wait, which weakens the test.")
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
                   help=f"Run the variants in parallel threads; the calls of one variant run "
                        f"in order (those of {MODE_PARALLEL} at the same time). When one fails, "
                        f"the others still finish before the error is raised, and nothing is "
                        f"compared. A failed slice of {MODE_PARALLEL} is not such a failure: "
                        f"the run goes on and judges it.")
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
    args.parallel_slices = validate_parallel(
        args.variants, slices=args.slices, max_concurrent=args.max_concurrent_slices,
        window=args.date_range,
    )
    # A SliceSpec from here on (the default when --slices is not given), so
    # that every plan reads it; validate_parallel refused it without 6_parallel.
    args.slices = dit_slices.parse_spec(args.slices) if args.slices else DEFAULT_SLICES_SPEC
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
    """Log every variant's table, image and calls, the comparisons, and the
    plan's warnings."""
    plans = _plans(args)
    pairs = comparison_plan(args.variants, args.compare)
    logger.info("plan: %d variant(s), %d call(s), %d comparison(s); every call reads %s",
                len(plans), sum(map(len, plans.values())), len(pairs), source)
    for variant, jobs in plans.items():
        image = args.base_image if variant.side == SIDE_BASE else head_image
        in_flight = slices_in_flight(len(jobs), args.max_concurrent_slices)
        how = (f"{len(jobs)} slice(s), {in_flight} at once" if variant.parallel
               else f"{len(jobs)} call(s)")
        logger.info("variant %s: %s; image %s; table %s",
                    variant.label, how, image, output_table(args, suffix, variant))
        for job in jobs:
            logger.info("  %s", describe_job(args, job, suffix=suffix))
            if show_argv:
                logger.info("    %s %s", CLI_ENTRYPOINT,
                            " ".join(job_argv(args, job, suffix=suffix, source=source)))
    for line in describe_parallel(args):
        logger.info("%s", line)
    for warning in parallel_warnings(args.parallel_slices, args.max_concurrent_slices):
        logger.warning("%s", warning)
    if not pairs:
        logger.info("only one variant selected (%s): no pair to compare.",
                    args.variants[0].label)
        return
    logger.info("reference: %s; %s pair(s) compared exactly on %s",
                args.variants[0].label, len(pairs), ", ".join(COMPARE_KEYS))


def describe_parallel(args: argparse.Namespace) -> list[str]:
    """``6_parallel``'s slices, how many run at once, and how it is judged,
    as plan lines. Pure. Empty without a ``6_parallel`` variant."""
    parallel = [variant for variant in args.variants if variant.parallel]
    if not parallel:
        return []
    step = declaration()
    in_flight = slices_in_flight(len(args.parallel_slices), args.max_concurrent_slices)
    return [
        f"{MODE_PARALLEL} slices ({args.slices.text}): "
        f"{dit_slices.describe(args.parallel_slices)}",
        f"{MODE_PARALLEL}: {in_flight} of {len(args.parallel_slices)} slice(s) at once per "
        f"variant ({'--max-concurrent-slices' if args.max_concurrent_slices else 'default'}; "
        f"at most {MAX_SLICES_IN_FLIGHT}, the DML statements BigQuery runs or queues per "
        f"table), so up to {in_flight} DELETEs outstanding on each {MODE_PARALLEL} table",
        *(
            f"compare {args.variants[0].label} vs {variant.label} exactly on "
            f"{', '.join(COMPARE_KEYS)}, judged against the declaration: {STEP} parallel "
            f"slices {step.parallel_slices} ({step.status}, {step.source or 'no source'})"
            for variant in parallel
        ),
    ]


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
    if args.parallel_slices:
        logger.info("%s: slices=%s (%d), max_concurrent_slices=%s", MODE_PARALLEL,
                    args.slices.text, len(args.parallel_slices),
                    args.max_concurrent_slices or f"default ({DEFAULT_MAX_CONCURRENT_SLICES})")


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
    # A stop request left in the process belongs to nothing this run does.
    # Cleared once here, before any variant runs; never per variant, which
    # could wipe a real stop.
    dit_runstate.clear_stop()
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
        failures: Mapping[Variant, ParallelSlicesFailed] = {}
    else:
        require_empty_outputs(args, suffix)
        args.base_image_digest = (
            _image_digest(args.base_image) if _has_side(args, SIDE_BASE) else args.base_image
        )
        source = _pin(args)
        log_plan(args, suffix, source=source, head_image=head_image)
        results = run_all(args, suffix=suffix, source=source)
        tables, failures = results.tables, results.slice_failures

    # A 6_parallel variant whose slices failed is judged now, without a
    # comparison: its table holds part of the window. Also with
    # --skip-comparisons.
    failed_judgements = {
        variant: judge_parallel(variant, failure=failure, compare_rc=None)
        for variant, failure in failures.items()
    }
    failed_rc = max((j.exit_code for j in failed_judgements.values()), default=0)
    if args.skip_comparisons:
        passed = [v.label for v in args.variants if v.parallel and v not in failures]
        if passed:
            logger.info("--skip-comparisons: no comparison and no judgement for %s (every "
                        "slice passed)", ", ".join(passed))
        return failed_rc
    compared = {variant: table for variant, table in tables.items() if variant not in failures}
    problems = output_problems(compared)
    if problems:
        logger.error("the tables cannot be compared:\n  %s", "\n  ".join(problems))
        return 1
    if len(args.variants) < 2:
        logger.info("only one variant (%s): its table %s holds rows and unique keys; no pair "
                    "to compare.", args.variants[0].label, tables[args.variants[0]])
        return 0
    verdicts = compare_all(args, tables, failed=failures)
    reference = args.variants[0]
    judgements = {
        **failed_judgements,
        **{variant: judge_parallel(variant, failure=None, compare_rc=verdicts[(reference, variant)])
           for variant in args.variants if variant.parallel and variant not in failures},
    }
    print(summarize(verdicts, judgements, failures), file=sys.stderr)
    # A 6_parallel variant's comparison counts through its judgement: with a
    # step declared forbidden, a difference is the declared behaviour.
    sequential_rc = int(any(rc != 0 for (_, b), rc in verdicts.items() if not b.parallel))
    parallel_rc = max((j.exit_code for j in judgements.values()), default=0)
    return sequential_rc or parallel_rc


if __name__ == "__main__":
    sys.exit(main())
