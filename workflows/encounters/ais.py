"""Mode equivalence integration test for encounters detection (AIS staging).

Drives the two-step encounters **generation** pipeline
(``create_raw_encounters`` -> ``merge_encounters``) three different ways
("modes") and asserts they produce identical output. Divergence between modes
signals non-determinism in the pipeline or a bug in the re-run logic.

**Scope: generation only.** Every GFW event type is produced in two halves --
a *generation* step in a pipeline-specific repo, then a *product* step
(``product_events_*``) in pipe-events. dit covers generation. Encounters
generates in ``encounters_pipeline``; the ``generate_encounter_events``
publication step is pipe-events' and out of scope here. (``pipe_events/
fishing.py`` spans both halves only because fishing generates in pipe-events
too.) The sibling template for this file is therefore
``workflows/port_visits/ais.py``, not ``fishing.py`` -- see
``docs/encounters-onboarding-2026-07.md``.

Modes (each gets its own suffixed output tables; compared pairwise at the end):

* ``_1_bf``: a single create+merge over ``[start, end]``. Range-mode oracle.
* ``_2_bfd``: create+merge ending ``tail_days`` short, then per-day create+merge
  for each tail day. Mirrors steady-state daily reprocessing.
* ``_3_bftruncate``: a full create+merge over the whole range, then the same
  per-day re-runs as ``_2_bfd``. Tests that re-running already-processed days
  is clean.

Structurally identical to port-visits: **step 1 is per-slice, step 2 is a full
recompute** from the pipeline's ``--start`` to the slice end, matching what the
composer DAG does (``merge_encounters --start_date=data_available_from_date``).

WHAT EACH COMPARISON DETECTS
---------------------------
Both output tables are compared, and they are sensitive to **different** bug
classes -- neither is redundant:

* **raw_encounters** -- built incrementally (bounded pre-write DELETE + append
  per slice), so it is the one that can catch *incrementality* bugs: a
  re-run-over-processed-days path that duplicates, drops, or fails to replace
  rows. The modes genuinely diverge here if that logic is wrong.
* **encounters (merged)** -- ``merge_encounters`` rebuilds its whole range and
  writes ``WRITE_TRUNCATE`` every call, so incrementality bugs are invisible
  here by construction. That makes it a *weak* detector of those -- but a
  **strong** detector of NON-DETERMINISM: if the same inputs recomputed from
  scratch produce different output across modes, the pipeline is
  non-deterministic. There is a live candidate for exactly that (see the
  ``vessel_N_seg_ids[0]`` hypothesis below), and non-determinism can also be
  introduced by a future change, so this comparison stays.

So: a diff in raw points at re-run logic; a diff in merged points at
non-determinism. Read a green *merged* result as "recompute is reproducible",
not as "the modes agree" -- the raw table is what proves the latter. (Contrast
pipe-gaps, where the SCD-2 tail is what diverges.)

INTERPRETING DIFFS -- ``encounter_id`` IS A CONTENT HASH
--------------------------------------------------------
``encounter_id`` is ``md5("encounter|<seg_1>|<seg_2>|<start_time>")``
(``pipeline/transforms/add_id.py``). Two consequences:

1. It is a legitimately unique key (verified, not assumed) -- good for TIC.
2. Because the id derives from content, a content difference yields a
   DIFFERENT id, so TIC reports "row only in A / only in B" rather than
   field-level diffs. Don't read only-in-X rows as missing data; they are
   usually the same encounter with a changed identity input.

**Pre-registered hypothesis if diffs appear**: the *merged* id keys on
``vessel_N_seg_ids[0]`` -- the FIRST element of a repeated field. If the merge
groups seg_ids in a non-deterministic order, semantically identical encounters
get different ids. That is the same bug class as pipe-gaps' message-sort
tie-break and pipe-events' ``ARRAY_AGG``-without-``ORDER BY``, both of which
dit caught. Check it first.

Date semantics: ``--start`` / ``--end`` are **inclusive on both ends**,
matching the v4.4.0 encounters CLI: ``--end_date`` help says "Last date
(inclusive)" on both steps, and both steps' queries filter with ``BETWEEN``
(read in the v4.4.0 source). pipe-encounters v5, which production runs, has
an exclusive ``--end-date`` and other command names; this workflow drives
v4.4.0 only (see ``workflows/encounters/README.md``).

Defaults
--------
Since 2026-12-10 a run without ``--cohort`` reads the AIS staging datalake
(``--cohort staging-datalake``) over its window, 2025-05-01 to 2026-07-31: its
``messages_positions``, ``segment_info`` and ``segs_activity``. The owner
decided the switch after the run on it passed (Cloud Build c6deaf47, run
dc9b83289af2: 18 Dataflow jobs, every comparison IDENTICAL). ``--cohort
staging-2020`` is the run a run without flags was before: the 2020 cohort's
three tables over 2020-01-01 to 2020-12-31, the same argv. Results from
before the switch are not comparable with the new default's: other vessels,
years and lineage. The spatial measures are in no cohort and keep their
default.

``--temp_dataset`` and the overlay image
----------------------------------------
Both steps read via ``ReadFromBigQuery``'s EXPORT method, which creates a
``beam_temp_dataset_*`` per read and so needs ``bigquery.datasets.create``.
``automated-testing@`` deliberately lacks that, so **any** run whose Dataflow
workers are that SA dies on a 403 ``POST /datasets`` raised from inside the
job -- this is not a Cloud-Build-only problem. (Laptop DirectRunner escapes it
because the dataset is then created under the user's own ADC.)

Published ``pipe-encounters`` does not expose ``--temp_dataset`` (neither
v4.4.0 nor v5.0.0). Since 2026-12-10 the default ``--image-tag`` and
``--worker-image`` are DIT's overlay image: the published v4.4.0 with five
patched files copied over its installed package
(``docker/overlays/encounters-temp-dataset/``). It must be both: the
submitter parses ``--temp_dataset`` too. Same Beam version, same entrypoint,
so one image serves as submitter and ``sdk_container_image``.

``--temp_dataset`` is emitted unconditionally (mirroring
``workflows/port_visits/ais.py``). The stock published image does NOT reject
it: v4.4.0 parses its options with ``parse_known_args`` and Beam drops an
unknown flag with a warning (checked offline in both images on 2026-12-10).
So on the stock image the flag is silently ignored and the Dataflow job fails
later, at its first read. That is why the stock image is no longer the
default.

Images and the guard
--------------------
The default image holds pipe-encounters v4.4.0 and nothing else. A run that
would execute it (the submitter unless ``--build-from-source``; the workers
on Dataflow) is refused before any cloud call (``check_images``) when the
pipeline checkout is unreviewed (dirty, a DIT snapshot, or not merged into
``origin/main``), or when it is reviewed code at another commit than
v4.4.0's (``origin/main`` holds pipe-encounters v5, a CLI this workflow does
not drive). The run would otherwise record a commit that is not the code
that ran. Nothing is auto-built: a plain build of the checkout has no
overlay. In Cloud Build, ``make dit-cloud ... REF=v4.4.0`` records v4.4.0's
commit. Explicit images (a value other than the default) are always
respected.

The default names the image by digest (``DEFAULT_OVERLAY_IMAGE``), so a run
gets exactly the recorded image even if the tag is moved; the tag itself,
given as a flag, is replaced by that reference (``pin_default_overlay``).
With ``--build-from-source`` on Dataflow the submitter is a plain build of
the working tree, without the overlay: the run warns that Beam will try to
create its own staging dataset (``build_from_source_warning``).

Dry run
-------
``--dry-run`` creates nothing and submits nothing. It reads the commit
without a snapshot, applies the image guard, logs the plan (every job of
every mode, with its window and Dataflow job name, and the comparisons),
and checks what the run will need, with the identity it runs as: the images
can be read (and the default still has its recorded digest), the output
schemas can be read out of the submitter image, the output and staging
datasets exist, and BigQuery dry runs of the reads the v4.4.0 queries make
succeed. Their bytes give an estimate per job and in total. It exits 1 when
a check fails. In Cloud Build it is the check of access before a paid run.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import functools
import itertools
import json
import logging
import os
import subprocess
import sys
import uuid
from datetime import date, datetime, timedelta
from typing import Optional, Sequence

from dit import bq as dit_bq
from dit import cohorts as dit_cohorts
from dit import compare as dit_compare
from dit import dates as dit_dates
from dit import workflow as dit_workflow
from dit.cache import resolve_worker_image_to_digest
from dit.dataflow_paths import dataflow_staging_location, dataflow_temp_location
from dit.job_names import make_job_name
from dit.runners import docker as dit_docker
from dit.snapshot import resolve_pipeline_commit
from dit.workflow import (
    NO_PUBLIC_IPS_OPTION,
    WorkerSizing,
    add_experiment_id_arg,
    add_infra_args,
    add_max_num_workers_arg,
    add_modes_arg,
    add_vcpu_budget_arg,
    add_worker_sizing_args,
    log_production_sizing_hint,
    log_vcpu_budget,
    log_worker_caps,
    log_worker_sizings,
    max_num_workers_options,
    outputs_expire,
    parse_modes,
    resolve_run_context,
    resolve_worker_sizing,
    worker_cap_within_budget,
    worker_sizing_from_args,
    worker_sizing_options,
)

logger = logging.getLogger(__name__)

# Pipeline repo name; namespaces auto-snapshot refs
# (refs/dit-snapshots/<PIPELINE_NAME>/<sha>) + the auto-built image path.
PIPELINE_NAME = "encounters_pipeline"

#: Short repo slug for Dataflow job names (63-char cap).
REPO_NAME = "encounters"

# Mode labels. Single source of truth shared by execute_* and compare_all.
MODE_BF = "1_bf"
MODE_BFD = "2_bfd"
MODE_BFTRUNCATE = "3_bftruncate"

#: Modes selectable via --modes, in canonical order.
SELECTABLE_MODES = (MODE_BF, MODE_BFD, MODE_BFTRUNCATE)

#: Value of the `workflow=` Dataflow/BQ label. Per-workflow, NOT per-pipeline:
#: vms.py shares this module's execution path via run(), so without an override
#: its jobs would be labelled `encounters_ais` and every label-driven filter
#: (Dataflow UI, cancel_run, cost attribution) would misattribute them.
WORKFLOW_LABEL = "encounters_ais"


# --------------------------------------------------------------------------
# Constants / defaults
# --------------------------------------------------------------------------

PROJECT = "world-fishing-827"

# Short step labels for Dataflow job names (63-char cap constrains composition).
_JOB_STEP_NAMES = {
    "create_raw_encounters": "createraw",
    "merge_encounters": "merge",
}

# The 2020 staging cohort's tables (`--cohort staging-2020`; the default until
# 2026-12-10). NOTE the cohort name carries the upstream SNAPSHOT date
# (2024-08-29), NOT the data date -- the messages inside are 2020 AIS. Its date
# defaults below therefore sit in 2020, mirroring workflows/port_visits/ais.py.
# See CLAUDE.md § Working agreements (source targets) and README § "Source
# data targets".
DEFAULT_SOURCE_DATASET_STEM = "pipe_ais_test_202408290000"

DEFAULT_SOURCE_MESSAGES_FQN = (
    f"{PROJECT}.{DEFAULT_SOURCE_DATASET_STEM}_internal.messages_positions"
)
DEFAULT_SOURCE_SEGMENT_INFO_FQN = (
    f"{PROJECT}.{DEFAULT_SOURCE_DATASET_STEM}_published.segment_info"
)
DEFAULT_SOURCE_SEGS_ACTIVITY_FQN = (
    f"{PROJECT}.{DEFAULT_SOURCE_DATASET_STEM}_published.segs_activity"
)

# spatial_measures is in no cohort -- it is a static prod reference table,
# read-only. Same precedent as pipe_events/fishing.py's --pipe-static flag.
DEFAULT_SPATIAL_MEASURES_FQN = f"{PROJECT}.pipe_static.spatial_measures_20201105"

# The dates on staging-2020, inclusive on both ends, matching the encounters
# CLI. On any other cohort the dates default to the cohort's window
# (dit.cohorts.fill_dates).
DEFAULT_START = "2020-01-01"
DEFAULT_END = "2020-12-31"
DEFAULT_TAIL_DAYS = 3

# --cohort (dit.cohorts): the three sources a flag left unset reads. The
# staging datalake holds the tables its DAG gives encounters v5.0.0; v4.4.0's
# queries read the same columns and dry-run on them (2026-12-09). The spatial
# measures stay a reference table outside any cohort. The datalake is the
# default since 2026-12-10, after a run on it passed (Cloud Build c6deaf47,
# run dc9b83289af2, 2025-05-01 to 2026-07-31: every comparison IDENTICAL).
DEFAULT_COHORT = dit_cohorts.STAGING_DATALAKE.name
COHORT_SOURCES: dict[str, dit_cohorts.RoleSpec] = {
    "source_messages_fqn": dit_cohorts.ROLE_MESSAGES_POSITIONS,
    "source_segment_info_fqn": dit_cohorts.ROLE_SEGMENT_INFO,
    "source_segs_activity_fqn": dit_cohorts.ROLE_SEGS_ACTIVITY,
}

# Dataflow autoscaling ceiling. Mirrors prod's
# detect_encounters_config.max_num_workers (composer-dags dags/core/vms/config.py),
# which is also what the AIS DAGs (core.ais.v3, core.ais.v5) run. core.vms.v5.daily
# runs encounters at 400 instead; PIPELINE-4706 tracks that. dit stays at 50.
# Without a cap, a wide run (all vessels over a year) scales unbounded.
DEFAULT_MAX_NUM_WORKERS = 50

# The vCPU budget is a ceiling only here (dit.workflow, section a3b): a job at
# the default cap on e2-highmem-4 uses up to 200 vCPU, so the default budget of
# 400 lowers the cap only with --parallel and all three modes (to 33 per job).
# Shared with vms.py.
VCPU_BUDGET_HELP_DETAIL = (
    "Here it only lowers the default cap when the run's jobs at once would exceed it: "
    "a job at the default cap uses up to 200 vCPU (50 workers of 4 vCPU), so --parallel "
    "with all three modes gets 33 workers per job."
)

# Worker sizing per step, mirroring production (owner rule 2026-10-23; the cap
# above does not follow it); shared with vms.py. composer-dags-production
# origin/main 0a644da, rendered snapshots: core_ais_v5.py tasks
# encounters.detect_daily_encounters (create_raw_encounters) and
# encounters.merge_encounters, both --worker_machine_type=e2-highmem-4
# --disk_size_gb=50; core_ais_v3.py (detect_encounters.*) and the VMS DAGs
# (core_vms_v5_daily.py, core_vms_v3_last_4days_daily.py) agree. From
# EncountersConfig.worker_machine_type (gfw/pipes/core/encounters/v4.py) and
# DataflowConfig.disk_size_gb (gfw/common/config/dataflow.py). Hand-written
# until PIPELINE-4700 reads them from composer.
STEP_WORKER_SIZING = {
    "create_raw_encounters": WorkerSizing(machine_type="e2-highmem-4", disk_size_gb=50),
    "merge_encounters": WorkerSizing(machine_type="e2-highmem-4", disk_size_gb=50),
}

# Detection tuning -- prod values from composer-dags-production
# gfw/pipes/v3/detect_encounters.py.
DEFAULT_MAX_ENCOUNTER_DIST_KM = 0.5
DEFAULT_MIN_ENCOUNTER_TIME_MINUTES = 120.0
DEFAULT_MIN_HOURS_BETWEEN_ENCOUNTERS = 4.0

#: Compose service + the local tag docker-compose.yaml builds
#: (`image: gfw/pipe-encounters`). Only used on the --build-from-source path.
#: v4.4.0's docker-compose.yaml has `dev` (target dev, editable install, the
#: working tree mounted); the `pipe_encounters` service DIT used before
#: exists only up to v4.3.2. The runner passes --entrypoint pipe-encounters.
#: Read in the v4.4.0 compose file, not run.
COMPOSE_SERVICE = "dev"
LOCAL_IMAGE_TAG = "gfw/pipe-encounters"

# The pipe-encounters release this workflow drives, and the commit its tag
# names (`git rev-parse v4.4.0` in encounters_pipeline, 2026-12-10). The AIS
# v3 DAG's `Versions.DETECT_ENCOUNTERS`; production's v5 DAGs run v5.
DEFAULT_PIPELINE_VERSION = "v4.4.0"
DEFAULT_PIPELINE_COMMIT = "df93ee4db5f1de1b1ba8b146baac9ae766dfe9c7"

# The published release image. Read-only to dit per the absolute prod-infra
# boundary. It has no --temp_dataset (see the module docstring), so it is the
# base of the default image, not the default.
PUBLISHED_IMAGE = (
    "us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-encounters:v4.4.0"
)

# DIT's overlay of PUBLISHED_IMAGE: five files of the installed package
# patched so both steps pass --temp_dataset to Beam. Built on 2026-07-30; its
# recipe is docker/overlays/encounters-temp-dataset/ since 2026-12-10, which
# rebuilds the same five files (checked byte for byte against this image).
# Submitter and worker: the submitter parses --temp_dataset too.
DEFAULT_OVERLAY_TAG = (
    "gcr.io/world-fishing-827/dit/encounters:v4.4.0-temp-dataset-d2536aaf"
)
# Its registry digest (gcloud container images list-tags, 2026-12-10).
DEFAULT_OVERLAY_DIGEST = (
    "sha256:5edc1f29b0197cacfd71eeb9ef87bf39a70d3b38b64f4ced4796be4c919ce964"
)
# The default names the image by digest, so every run, docker pull and
# Dataflow worker gets exactly this image, whatever later happens to the tag
# (Dataflow's custom-container guide: "Always use a versioned container SHA or
# tag"). Nothing in DIT parses this reference: the drift spec compares
# PUBLISHED_IMAGE, the guard compares whole strings. The dry run checks that
# the tag still names the digest, and warns if it moved.
DEFAULT_OVERLAY_IMAGE = (
    f"{DEFAULT_OVERLAY_TAG.rsplit(':', 1)[0]}@{DEFAULT_OVERLAY_DIGEST}"
)
DEFAULT_WORKER_IMAGE = DEFAULT_OVERLAY_IMAGE
DEFAULT_IMAGE_TAG = DEFAULT_OVERLAY_IMAGE

# The Beam inside the default image (`pip show apache-beam` in it, 2026-12-10;
# v4.4.0's requirements.txt pins the same). The Makefile's
# ENCOUNTERS_PIPELINE_BEAM_VERSION must equal it (tests check): Beam-pin
# symmetry, see CLAUDE.md.
DEFAULT_PIPELINE_BEAM_VERSION = "2.71.0"

#: Where the overlay is built; named in check_images' refusal.
OVERLAY_DIR = "docker/overlays/encounters-temp-dataset"

# Pre-existing BQ dataset Beam uses for ReadFromBigQuery EXPORT staging, so the
# SA never needs bigquery.datasets.create. Same shape as
# workflows/port_visits/ais.py. Requires an image exposing --temp_dataset; see
# the module docstring for the overlay tag until that lands upstream.
DEFAULT_BQ_TEMP_DATASET = os.environ.get(
    "DIT_BQ_TEMP_DATASET", f"{PROJECT}.{dit_workflow.DEFAULT_DEST_DATASET}"
)

# Entrypoint for the image, as the composer DAG passes it
# (cmds=["pipe-encounters"]). v4.4.0's pyproject.toml declares the console
# script (`pipe-encounters = "pipe_encounters.cli:main"`), and the overlay
# image ran with it on Dataflow on 2026-07-30. The image's own ENTRYPOINT is
# Beam's boot launcher, so the runner always overrides it.
CLI_ENTRYPOINT = "pipe-encounters"

# GCP auth: shared named volume mounted at /root/.config, exactly as
# docker-compose.yaml declares (and as pipe-events / pipe-segment use). In
# Cloud Build, DIT_CLOUD_MODE swaps this for --network=cloudbuild automatically
# (dit.runners.docker._apply_cloud_mode).
GCP_VOLUME = "gcp:/root/.config"

# Beam's WriteToBigQuery builds its OWN google-cloud-bigquery client inside the
# SDK worker, and that client resolves its project from the GOOGLE_CLOUD_PROJECT
# env var / ADC metadata -- NOT from the `--project` pipeline option, which Beam
# consumes earlier and does not forward. Without this the write fails with
# `OSError: Project was not passed and could not be determined from the
# environment` at BigQueryBatchFileLoads/TriggerLoadJobs.
#
# Exactly the failure pipe-segment hit on 2026-06-03, which is why
# dit.runners.docker.run has `container_env` at all (see CLAUDE.md Plan
# changelog). Second consumer of that parameter -- a third would justify making
# it a runner default rather than per-workflow opt-in.
#
# NOTE it only bites once the write path has ROWS to load: a run that produces
# zero encounters never triggers a load job and appears to pass.
CONTAINER_ENV = {"GOOGLE_CLOUD_PROJECT": PROJECT}

# Comparison contract: truncate shape, no SCD-2. encounter_id is a verified
# unique content hash on BOTH tables (see module docstring).
COMPARE_KEYS = ("encounter_id",)
COMPARE_VIEW_SUFFIX = ""


# --------------------------------------------------------------------------
# Dates
# --------------------------------------------------------------------------

def _parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def _resolve_suffix(args: argparse.Namespace) -> str:
    """Output-table suffix. ``--suffix`` bypasses the derived form entirely."""
    if args.suffix:
        return args.suffix
    return f"{args.experiment_id}_{args.commit_sha}_{uuid.uuid4().hex[:6]}"


# --------------------------------------------------------------------------
# Table names
# --------------------------------------------------------------------------

def _raw_table(args: argparse.Namespace, suffix: str, mode: str) -> str:
    return f"{PROJECT}.{args.dest_dataset}.raw_encounters_{suffix}_{mode}"


def _encounters_table(args: argparse.Namespace, suffix: str, mode: str) -> str:
    return f"{PROJECT}.{args.dest_dataset}.encounters_{suffix}_{mode}"


def _bad_segs_sql(args: argparse.Namespace) -> str:
    """Subquery of bad segment ids, mirroring the composer DAG's
    ``bad_segs_query``. Passed to ``merge_encounters --bad_segs_table``, which
    accepts a subquery in place of a table name."""
    return (
        f"(SELECT DISTINCT seg_id "
        f"FROM `{args.source_segs_activity_fqn}` "
        f"WHERE overlapping_and_short)"
    )


# --------------------------------------------------------------------------
# Destination-table bootstrap
# --------------------------------------------------------------------------
# BOTH steps call `writer.update_table_metadata()`, which does a
# `bqclient.get_table(...)` to stamp description + labels -- BEFORE Beam's
# CREATE_IF_NEEDED sink has made anything. On a table that does not exist yet
# that is a hard 404. Production never notices: its `raw_encounters` /
# `encounters` tables are long-lived, and the DAG additionally carries an
# explicit `ensure_daily_encounters_table_exists` task. dit mints a FRESH
# table per (suffix, mode) on every run, so without this bootstrap every run
# fails on the first step. Found by the third laptop smoke; the audit had
# wrongly assumed CREATE_IF_NEEDED was sufficient.
#
# The schemas are read OUT OF THE IMAGE rather than copied into dit, so they
# cannot drift from the pipeline that writes them. (A hardcoded copy would be
# a silent-divergence hazard exactly like the compare-key class of bug.)

_SCHEMA_SNIPPET = (
    "import json;"
    "from apache_beam.io.gcp.bigquery_tools import get_dict_table_schema as g;"
    # v4.4.0 renamed the package `pipeline` -> `pipe_encounters`; support both
    # so --build-from-source against an older checkout still works.
    "\ntry:\n    from pipe_encounters.schemas import output\n"
    "except ImportError:\n    from pipeline.schemas import output\n"
    "print('DIT_SCHEMAS=' + json.dumps({"
    "'raw': g(output.build_raw_encounter())['fields'],"
    "'merged': g(output.build())['fields']}))"
)


def _fetch_schemas(image_tag: str) -> dict[str, list[dict]]:
    """Read the raw + merged output schemas out of the pipeline image."""
    proc = subprocess.run(
        ["docker", "run", "--rm", "--entrypoint", "python", image_tag,
         "-c", _SCHEMA_SNIPPET],
        capture_output=True, text=True,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("DIT_SCHEMAS="):
            return json.loads(line[len("DIT_SCHEMAS="):])
    raise SystemExit(
        f"could not read output schemas from {image_tag} (rc={proc.returncode}).\n"
        f"stdout: {proc.stdout[-500:]}\nstderr: {proc.stderr[-500:]}"
    )


def _ensure_table(fqn: str, fields: list[dict]) -> None:
    """Create ``fqn`` with ``fields`` if absent. Idempotent (``exists_ok``).

    Partitioning MUST match what the pipeline's sink declares in
    ``additional_bq_parameters`` (transforms/writers.py): MONTH on
    ``start_time``, clustered on ``start_time``. BigQuery rejects a load whose
    partitioning spec differs from the destination's with
    "Incompatible table partitioning specification", so creating a plain
    unpartitioned table here fails every write.

    Note the DAG's own ``ensure_daily_encounters_table_exists`` task creates
    the table WITHOUT partitioning -- copying it is not sufficient. Prod does
    not notice because its tables were created partitioned long ago and that
    task is then a no-op. Found by the sixth laptop smoke.
    """
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT)
    schema = [
        bigquery.SchemaField(
            f["name"], f["type"], mode=f.get("mode", "NULLABLE"),
            description=f.get("description"),
        )
        for f in fields
    ]
    table = bigquery.Table(fqn, schema=schema)
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.MONTH,
        field="start_time",
        require_partition_filter=False,
    )
    table.clustering_fields = ["start_time"]
    client.create_table(table, exists_ok=True)
    logger.info(
        "ensured output table %s (%d fields, MONTH-partitioned on start_time)",
        fqn, len(schema),
    )


def _ensure_output_tables(args: argparse.Namespace, suffix: str) -> None:
    """Pre-create every selected mode's raw + merged table. See the comment
    block above for why this is required rather than merely tidy."""
    # --build-from-source means the compose image may not exist yet: the runner
    # builds it lazily on its first invocation, which happens AFTER this. Build
    # it here so schema bootstrap doesn't fail on a run that would otherwise
    # have succeeded. (Copilot review, PR #72.)
    image = args.image_tag
    if args.build_from_source:
        image = LOCAL_IMAGE_TAG
        logger.info("building compose service %s before schema fetch", COMPOSE_SERVICE)
        subprocess.run(
            ["docker", "compose", "build", COMPOSE_SERVICE],
            check=True,
        )
    schemas = _fetch_schemas(image)
    for mode in args.modes:
        _ensure_table(_raw_table(args, suffix, mode), schemas["raw"])
        _ensure_table(_encounters_table(args, suffix, mode), schemas["merged"])


# --------------------------------------------------------------------------
# Beam pipeline options
# --------------------------------------------------------------------------

def _make_job_name(
    args: argparse.Namespace, *, step: str, mode: str,
    iteration: int, total_iterations: int,
) -> str:
    return make_job_name(
        repo=REPO_NAME,
        step=_JOB_STEP_NAMES[step],
        experiment_id=args.experiment_id,
        mode=mode,
        binding=args.binding_name or None,
        iteration=iteration,
        total_iterations=total_iterations,
    )


def _pipeline_options(
    args: argparse.Namespace, *, step: str, mode: str,
    iteration: int, total_iterations: int,
) -> list[str]:
    # Labels are a PIPELINE requirement, not a Dataflow one: readers.py and
    # writers.py both do `list_to_dict(cloud_opts.labels)` -- a comprehension
    # over `labels` with no None guard -- and ReadSources is constructed on
    # EVERY runner. Omitting them raises
    # `TypeError: 'NoneType' object is not iterable` before the pipeline even
    # starts. Confirmed the hard way by the first laptop smoke, which failed
    # exactly here on DirectRunner. Contract item #6 (docs/pipeline-contract.md);
    # a 1-line upstream guard would remove the need.
    labels = [
        "--labels=environment=integration_test",
        "--labels=resource_creator=dit",
        "--labels=project=core_pipeline",
        f"--labels=workflow={getattr(args, 'workflow_label', WORKFLOW_LABEL)}",
        "--labels=stage=testing",
        f"--labels=dit_run_id={args.run_id}",
        f"--labels=dit_mode={mode}",
    ]
    if args.binding_name:
        labels.append(f"--labels=dit_binding={args.binding_name}")
    if args.runner != "dataflow":
        # Two options are required even on DirectRunner, because they are
        # demanded by the PIPELINE's BQ access rather than by Dataflow:
        #   --project      : the pipeline builds its own client as
        #                    `bigquery.Client(project=cloud_opts.project)`
        #                    (transforms/writers.py); omitting it yields
        #                    project=None and leaves the destination to ADC's
        #                    default -- which may not be ours.
        #   --temp_location: ReadFromBigQuery uses the EXPORT read method,
        #                    which stages the table to GCS first and raises
        #                    "requires a GCS location" without it on ANY runner.
        # Both were found by the first laptop smokes, in that order.
        # NOTE --temp_location (a GCS path) is NOT --temp_dataset (the BQ
        # dataset the EXPORT temp table lands in). Both are emitted; see the
        # module docstring for why the latter needs the overlay image.
        return [
            f"--project={PROJECT}",
            f"--temp_location={dataflow_temp_location(args.dataflow_temp_bucket)}",
            f"--temp_dataset={args.bq_temp_dataset}",
            "--runner=DirectRunner",
            "--wait_for_job",
            *labels,
        ]
    return [
        "--runner=DataflowRunner",
        f"--project={PROJECT}",
        f"--region={args.dataflow_region}",
        f"--service_account_email={args.service_account}",
        f"--temp_location={dataflow_temp_location(args.dataflow_temp_bucket)}",
        f"--temp_dataset={args.bq_temp_dataset}",
        f"--staging_location={dataflow_staging_location(args.dataflow_temp_bucket)}",
        f"--subnetwork={args.dataflow_subnetwork}",
        # Private worker IPs, as production; see dit.workflow (a3).
        NO_PUBLIC_IPS_OPTION,
        # Bound autoscaling. Without this a wide run (all vessels over a year)
        # scales freely; prod caps this same step at 50
        # (detect_encounters_config.max_num_workers in composer-dags).
        *max_num_workers_options(args.max_num_workers),
        # Machine type and disk: production's unless overridden; see STEP_WORKER_SIZING.
        *worker_sizing_options(getattr(args, "worker_sizings", STEP_WORKER_SIZING)[step]),
        f"--sdk_container_image={args.worker_image}",
        f"--job_name={_make_job_name(args, step=step, mode=mode, iteration=iteration, total_iterations=total_iterations)}",
        "--wait_for_job",
        *labels,
    ]


# --------------------------------------------------------------------------
# Slice runner: create_raw -> merge
# --------------------------------------------------------------------------

def _create_argv(
    args: argparse.Namespace, *, mode: str, slice_start: date, slice_end: date,
    suffix: str, iteration: int, total_iterations: int,
) -> list[str]:
    """argv for ``create_raw_encounters`` over the inclusive slice
    ``[slice_start, slice_end]``."""
    return [
        "create_raw_encounters",
        f"--source_table={args.source_messages_fqn}",
        f"--raw_table={_raw_table(args, suffix, mode)}",
        f"--start_date={slice_start.isoformat()}",
        f"--end_date={slice_end.isoformat()}",
        f"--max_encounter_dist_km={args.max_encounter_dist_km}",
        f"--min_encounter_time_minutes={args.min_encounter_time_minutes}",
        *( [f"--ssvid_filter={args.ssvid_filter}"] if args.ssvid_filter else [] ),
        *_pipeline_options(
            args, step="create_raw_encounters", mode=mode,
            iteration=iteration, total_iterations=total_iterations,
        ),
    ]


def _merge_argv(
    args: argparse.Namespace, *, mode: str, slice_end: date,
    suffix: str, iteration: int, total_iterations: int,
) -> list[str]:
    """argv for ``merge_encounters`` over ``[args.start, slice_end]`` inclusive."""
    return [
        "merge_encounters",
        # Full-history rebuild, as prod does -- NOT the slice start.
        f"--start_date={args.start}",
        f"--end_date={slice_end.isoformat()}",
        f"--raw_table={_raw_table(args, suffix, mode)}",
        f"--sink_table={_encounters_table(args, suffix, mode)}",
        f"--vessel_id_table={args.source_segment_info_fqn}",
        f"--spatial_measures_table={args.spatial_measures_fqn}",
        f"--bad_segs_table={_bad_segs_sql(args)}",
        f"--min_hours_between_encounters={args.min_hours_between_encounters}",
        *( [f"--ssvid_filter={args.ssvid_filter}"] if args.ssvid_filter else [] ),
        *_pipeline_options(
            args, step="merge_encounters", mode=mode,
            iteration=iteration, total_iterations=total_iterations,
        ),
    ]


def _run_slice(
    args: argparse.Namespace, *, mode: str, slice_start: date, slice_end: date,
    suffix: str, iteration: int, total_iterations: int,
) -> None:
    """One slice = one ``create_raw_encounters`` + one ``merge_encounters``.

    ``create_raw_encounters`` runs over ``[slice_start, slice_end]`` and is
    idempotent for that window: the pipeline issues a pre-write
    ``DELETE ... WHERE DATE(start_time) BETWEEN start AND end`` -- bounded on
    BOTH sides, so unlike pipe-gaps it does NOT take ownership of the tail.

    ``merge_encounters`` runs over ``[args.start, slice_end]`` -- the full
    history every call, matching the composer DAG
    (``--start_date=data_available_from_date``) -- and writes WRITE_TRUNCATE.
    """
    create_args = _create_argv(
        args, mode=mode, slice_start=slice_start, slice_end=slice_end, suffix=suffix,
        iteration=iteration, total_iterations=total_iterations,
    )
    logger.info("create_raw_encounters %s [%s, %s] iter=%d/%d",
                mode, slice_start, slice_end, iteration, total_iterations)
    rc = dit_docker.run(
        args.image_tag, create_args,
        entrypoint=CLI_ENTRYPOINT,
        volumes=[GCP_VOLUME],
        service=COMPOSE_SERVICE,
        container_env=CONTAINER_ENV,
        build_from_source=args.build_from_source,
    )
    if rc != 0:
        raise SystemExit(
            f"create_raw_encounters failed (rc={rc}, mode={mode}, "
            f"slice=[{slice_start}, {slice_end}])"
        )

    merge_args = _merge_argv(
        args, mode=mode, slice_end=slice_end, suffix=suffix,
        iteration=iteration, total_iterations=total_iterations,
    )
    logger.info("merge_encounters %s [%s, %s] iter=%d/%d",
                mode, args.start, slice_end, iteration, total_iterations)
    rc = dit_docker.run(
        args.image_tag, merge_args,
        entrypoint=CLI_ENTRYPOINT,
        volumes=[GCP_VOLUME],
        service=COMPOSE_SERVICE,
        container_env=CONTAINER_ENV,
        build_from_source=args.build_from_source,
    )
    if rc != 0:
        raise SystemExit(
            f"merge_encounters failed (rc={rc}, mode={mode}, "
            f"slice=[{args.start}, {slice_end}])"
        )


# --------------------------------------------------------------------------
# Modes
# --------------------------------------------------------------------------

def mode_slices(mode: str, start: date, end: date, tail_days: int) -> list[tuple[date, date]]:
    """The inclusive ``(first, last)`` slices a mode runs, in order. Pure.

    One job per step per slice. The run and the dry run's plan both read it.
    """
    if mode == MODE_BF:
        return [(start, end)]
    # dit.dates.daterange_inclusive is half-open despite the name (pinned by
    # tests/test_dates.py), so +1 day on the end to include `end` itself.
    tail = [
        (d, d)
        for d in dit_dates.daterange_inclusive(
            end - timedelta(days=tail_days - 1), end + timedelta(days=1))
    ]
    if mode == MODE_BFD:
        return [(start, end - timedelta(days=tail_days))] + tail
    if mode == MODE_BFTRUNCATE:
        return [(start, end)] + tail
    raise ValueError(f"unknown mode {mode!r}")


def _execute_mode(args: argparse.Namespace, suffix: str, mode: str) -> None:
    slices = mode_slices(mode, _parse_date(args.start), _parse_date(args.end), args.tail_days)
    for iteration, (first, last) in enumerate(slices, start=1):
        _run_slice(args, mode=mode, slice_start=first, slice_end=last,
                   suffix=suffix, iteration=iteration, total_iterations=len(slices))


def execute_bf(args: argparse.Namespace, suffix: str) -> None:
    _execute_mode(args, suffix, MODE_BF)


def execute_bfd(args: argparse.Namespace, suffix: str) -> None:
    _execute_mode(args, suffix, MODE_BFD)


def execute_bftruncate(args: argparse.Namespace, suffix: str) -> None:
    _execute_mode(args, suffix, MODE_BFTRUNCATE)


# --------------------------------------------------------------------------
# Comparison
# --------------------------------------------------------------------------

def compare_all(
    raw_fqns: dict[str, str], merged_fqns: dict[str, str], modes: Sequence[str],
) -> int:
    """Pairwise-compare the selected modes, on BOTH output tables.

    The two are sensitive to different bug classes and neither is redundant:
    **raw** catches incrementality bugs (it is built slice-by-slice), **merged**
    catches non-determinism (it is recomputed from scratch every call, so
    incrementality bugs cannot show there but irreproducible output can). See
    the module docstring.
    """
    pairs = list(itertools.combinations(modes, 2))
    if not pairs:
        only = modes[0]
        logger.info(
            "only one mode selected (%s) -- no pair to compare. Outputs: raw=%s "
            "merged=%s. Add a second mode to --modes to get a comparison.",
            only, raw_fqns[only], merged_fqns[only],
        )
        return 0

    overall = 0
    for label, fqns, note in (
        ("raw_encounters", raw_fqns, "detects incrementality bugs"),
        ("encounters (merged)", merged_fqns, "detects non-determinism"),
    ):
        for a, b in pairs:
            rc = dit_compare.compare_tables(
                fqns[a], fqns[b],
                keys=COMPARE_KEYS, view_suffix=COMPARE_VIEW_SUFFIX,
            )
            logger.info("compare [%s / %s] %s vs %s -> rc=%s", label, note, a, b, rc)
            overall = overall or rc
    return overall


# --------------------------------------------------------------------------
# Images: the guard
# --------------------------------------------------------------------------

def pin_default_overlay(image: str) -> str:
    """``image``, with the default overlay's tag replaced by its digest
    reference. Pure.

    So a run given the tag (as the commands before 2026-12-10 did) runs the
    recorded image and is guarded like the default, rather than counting as an
    explicit image pulled by a mutable tag.
    """
    return DEFAULT_OVERLAY_IMAGE if image == DEFAULT_OVERLAY_TAG else image


def build_from_source_warning(args: argparse.Namespace) -> Optional[str]:
    """The warning for a Dataflow run whose submitter is built from the
    working tree, or ``None``. Pure.

    The compose build has no overlay: Beam constructs the pipeline there,
    drops ``--temp_dataset`` and tries to create its own BigQuery staging
    dataset, which DIT's service account may not. A warning, not a refusal:
    an operator with a service account that may create datasets may want it.
    """
    if not (args.build_from_source and args.runner == "dataflow" and not args.skip_pipelines):
        return None
    return (
        f"--build-from-source on Dataflow submits from a plain build of the working tree "
        f"(compose service {COMPOSE_SERVICE}), without the temp-dataset overlay. Beam builds "
        f"the pipeline there, drops --temp_dataset and will try to create its own BigQuery "
        f"staging dataset as {args.service_account}; DIT's default service account may not. "
        f"Prefer an image of the commit with the overlay as --image-tag and --worker-image "
        f"({OVERLAY_DIR})."
    )


def _images_executed(args: argparse.Namespace) -> tuple[tuple[str, str], ...]:
    """The image flags this run executes, with their images. Pure.

    The submitter image runs unless ``--build-from-source`` replaces it; the
    worker image runs only on Dataflow. A compare-only run executes neither.
    """
    if args.skip_pipelines:
        return ()
    candidates = (
        ("--image-tag", args.image_tag, not args.build_from_source),
        ("--worker-image", args.worker_image, args.runner == "dataflow"),
    )
    return tuple((flag, image) for flag, image, executed in candidates if executed)


def _default_images_executed(args: argparse.Namespace) -> tuple[str, ...]:
    """The image flags still at the default whose image this run executes. Pure."""
    defaults = {"--image-tag": DEFAULT_IMAGE_TAG, "--worker-image": DEFAULT_WORKER_IMAGE}
    return tuple(flag for flag, image in _images_executed(args) if image == defaults[flag])


def is_default_release(commit: str) -> bool:
    """Whether ``commit`` (a full or short sha, at least 7 characters) is the
    commit of ``DEFAULT_PIPELINE_VERSION``. Pure."""
    commit = commit.strip().lower()
    return len(commit) >= 7 and DEFAULT_PIPELINE_COMMIT.startswith(commit)


def check_images(args: argparse.Namespace, pipeline_commit: str, unreviewed: bool) -> None:
    """Refuse a run that would execute the default image on code it does not hold.

    The default image is pipe-encounters ``DEFAULT_PIPELINE_VERSION`` with
    DIT's temp-dataset overlay. Two cases are refused, before any registry,
    BigQuery or Dataflow call:

    * unreviewed code (a dirty tree, a DIT snapshot, a commit not merged into
      ``origin/main``): the shared harness would replace a default worker
      image with a kaniko build of the commit, but that build is plain source,
      with no overlay, and the submitter would stay on the default image;
    * reviewed code at another commit than the release's: ``origin/main``
      holds pipe-encounters v5, whose command line this workflow does not
      drive, and the run would record that commit as the code that ran.

    So nothing is auto-built for this workflow (``resolve_run_context`` calls
    this in place of the auto-build). Explicit images are always respected.

    Only images the run executes are checked. With ``--build-from-source``
    the submitter is the working tree, built by docker compose, so on Dataflow
    only the worker image is checked here. That build has no overlay, and Beam
    will try to create its own staging dataset: ``run`` and the dry run warn
    (``build_from_source_warning``) rather than refuse, since an operator with
    a service account that may create datasets may want it.
    """
    flags = _default_images_executed(args)
    if not flags:
        return
    used = " and ".join(flags)
    image = f"{DEFAULT_OVERLAY_IMAGE}\n  (the tag {DEFAULT_OVERLAY_TAG})"
    choices = (
        f"Choose one:\n"
        f"  - run {DEFAULT_PIPELINE_VERSION} itself: in Cloud Build, make dit-cloud "
        f"PIPELINE={PIPELINE_NAME} REF={DEFAULT_PIPELINE_VERSION} ...; on a laptop, a "
        f"checkout of {DEFAULT_PIPELINE_VERSION} ({DEFAULT_PIPELINE_COMMIT[:7]})\n"
        f"  - pass an image of {pipeline_commit} as BOTH --image-tag and --worker-image. "
        f"It must accept the {DEFAULT_PIPELINE_VERSION} command line and --temp_dataset: "
        f"{OVERLAY_DIR}/temp_dataset.patch applies to {DEFAULT_PIPELINE_VERSION}'s "
        f"src/pipe_encounters (its build.sh rebuilds only the {DEFAULT_PIPELINE_VERSION} "
        f"overlay)\n"
        f"  - check the working tree locally, without Dataflow: --runner docker "
        f"--build-from-source (no overlay there: Beam creates its own staging dataset, "
        f"with your credentials)"
    )
    if unreviewed:
        raise SystemExit(
            f"error: this {PIPELINE_NAME} checkout is unreviewed (commit {pipeline_commit}: "
            f"a dirty tree, a DIT snapshot, or not merged into origin/main), and the run "
            f"would execute DIT's default image for {used}:\n  {image}\n"
            f"That image holds pipe-encounters {DEFAULT_PIPELINE_VERSION} with DIT's "
            f"temp-dataset overlay, not this code. DIT does not auto-build an image for "
            f"encounters: a plain build has no overlay, and its Dataflow job would fail "
            f"creating a BigQuery staging dataset. " + choices
        )
    if not is_default_release(pipeline_commit):
        raise SystemExit(
            f"error: the {PIPELINE_NAME} checkout is at commit {pipeline_commit}, not "
            f"{DEFAULT_PIPELINE_VERSION} ({DEFAULT_PIPELINE_COMMIT[:7]}), and the run would "
            f"execute DIT's default image for {used}:\n  {image}\n"
            f"That image holds pipe-encounters {DEFAULT_PIPELINE_VERSION}; the run would "
            f"record {pipeline_commit} as the code that ran. (origin/main holds "
            f"pipe-encounters v5, whose command line this workflow does not drive.) "
            + choices
        )


# --------------------------------------------------------------------------
# Dry run: the plan, and what the run needs, checked with the run's identity
# --------------------------------------------------------------------------

#: How the plan names a table whose suffix is not known yet.
_PLAN_SUFFIX = "<suffix>"

#: BigQuery on-demand list price per TiB, only to put the estimate in dollars.
#: GFW's actual billing (on demand or reserved slots) is not read here.
ON_DEMAND_USD_PER_TIB = 6.25


def describe_plan(args: argparse.Namespace) -> list[str]:
    """Every selected mode's jobs and the comparisons that follow, as lines. Pure."""
    start, end = _parse_date(args.start), _parse_date(args.end)
    lines = [f"{flag}: {image}" for flag, image in _images_executed(args)]
    jobs = 0
    for mode in args.modes:
        slices = mode_slices(mode, start, end, args.tail_days)
        jobs += 2 * len(slices)
        lines.append(
            f"mode {mode}: {len(slices)} slice(s), {2 * len(slices)} job(s) in order; "
            f"raw {_raw_table(args, _PLAN_SUFFIX, mode)}, "
            f"merged {_encounters_table(args, _PLAN_SUFFIX, mode)}"
        )
        for iteration, (first, last) in enumerate(slices, start=1):
            names = ""
            if args.runner == "dataflow":
                names = " ({}, {})".format(*(
                    _make_job_name(args, step=step, mode=mode, iteration=iteration,
                                   total_iterations=len(slices))
                    for step in ("create_raw_encounters", "merge_encounters")
                ))
            lines.append(
                f"  {iteration}/{len(slices)} create_raw_encounters [{first}, {last}], "
                f"merge_encounters [{start}, {last}]{names}"
            )
    pairs = list(itertools.combinations(args.modes, 2))
    lines += [
        f"compare {table} {a} vs {b} on {','.join(COMPARE_KEYS)}"
        for table in ("raw_encounters", "encounters") for a, b in pairs
    ] or ["one mode selected: no comparison"]
    lines.append(f"{jobs} pipeline job(s) on {args.runner}")
    return lines


def _ssvid_condition(args: argparse.Namespace) -> str:
    """The create query's ssvid condition, as v4.4.0 builds it. An ``@path``
    filter is read from here; when it cannot be, the estimate leaves it out."""
    if args.ssvid_filter is None:
        return ""
    core = args.ssvid_filter
    if core.startswith("@"):
        try:
            with open(core[1:]) as f:
                core = f.read()
        except OSError as exc:
            logger.warning("cannot read %s here (%s): the estimate ignores the ssvid "
                           "filter and is an upper bound", core, exc)
            return ""
    return f"AND ssvid in ({core})"


def create_estimate_sql(args: argparse.Namespace, first: date, last: date) -> str:
    """The query ``create_raw_encounters`` issues for ``[first, last]``. Pure.

    Copied from v4.4.0's ``create_raw_pipeline.create_queries`` (no seg_id
    prefix). The pipeline splits windows longer than 1000 days into several
    queries; partition pruning makes their bytes add up to this one's.
    """
    return f"""
    SELECT
      lat        AS lat,
      lon        AS lon,
      speed      AS speed,
      course     AS course,
      UNIX_MILLIS(timestamp) / 1000.0  AS timestamp,
      CONCAT("", seg_id) AS id
    FROM
        `{args.source_messages_fqn}`
    WHERE
        date(timestamp) BETWEEN '{first:%Y-%m-%d}' AND '{last:%Y-%m-%d}'
        {_ssvid_condition(args)}
    """


def merge_estimate_sql(args: argparse.Namespace) -> str:
    """The query ``merge_encounters`` issues, with a one-row stand-in for the
    run's raw table, which does not exist before the run. Pure.

    Copied from v4.4.0's ``merge_pipeline.create_queries``, with DIT's
    bad-segments subquery and the unquoted ``FROM`` of ``segment_info`` it
    builds. Its sources are read whole on every merge, whatever the window:
    ``segment_info``, the bad segments (``segs_activity``) and the spatial
    measures. The raw table's bytes (the run's own output) are not counted.
    """
    bad_segs = _bad_segs_sql(args)
    return f"""
    WITH

    raw_encounters as (
        SELECT *
        FROM (SELECT '' AS vessel_1_seg_id, '' AS vessel_2_seg_id,
                     'lon:+000.00_lat:+000.00' AS gridcode) events
        WHERE TRUE
          AND vessel_1_seg_id NOT IN (SELECT seg_id FROM {bad_segs})
          AND vessel_2_seg_id NOT IN (SELECT seg_id FROM {bad_segs})
    ),

    vessel_ids as (
        SELECT CONCAT("", seg_id) AS seg_id, vessel_id FROM {args.source_segment_info_fqn}
    )

    SELECT raw_encounters.* except(gridcode),
            vid1.vessel_id as vessel_1_id,
            vid2.vessel_id as vessel_2_id,
            distance_from_shore_m, distance_from_port_m
    FROM raw_encounters
    JOIN vessel_ids as vid1
    ON vessel_1_seg_id = vid1.seg_id
    JOIN vessel_ids as vid2
    ON vessel_2_seg_id = vid2.seg_id
    JOIN  `{args.spatial_measures_fqn}`
    USING (gridcode)
    """


@dataclasses.dataclass(frozen=True)
class ReadEstimate:
    """Bytes the pipeline's queries read: per create slice, and per merge."""

    create_bytes: dict[tuple[date, date], int]
    merge_bytes: int


def estimate_bytes(
    args: argparse.Namespace, *, dry_run=None,
) -> tuple[Optional[ReadEstimate], list[str]]:
    """BigQuery dry runs of every distinct create window and of one merge.
    Returns the estimate, or ``None`` and the problems when a dry run fails
    (an unreadable source shows here)."""
    dry_run = dry_run or dit_bq.dry_run_bytes
    start, end = _parse_date(args.start), _parse_date(args.end)
    windows = dict.fromkeys(
        window for mode in args.modes for window in mode_slices(mode, start, end, args.tail_days)
    )
    create: dict[tuple[date, date], int] = {}
    for first, last in windows:
        try:
            create[(first, last)] = dry_run(create_estimate_sql(args, first, last))
        except Exception as exc:  # noqa: BLE001 - reported, the run would fail here
            return None, [f"the create step's read of {args.source_messages_fqn} over "
                          f"[{first}, {last}] fails a BigQuery dry run: {exc}"]
    try:
        merge = dry_run(merge_estimate_sql(args))
    except Exception as exc:  # noqa: BLE001 - reported, the run would fail here
        return None, [f"the merge step's read of {args.source_segment_info_fqn}, "
                      f"{args.source_segs_activity_fqn} and {args.spatial_measures_fqn} "
                      f"fails a BigQuery dry run: {exc}"]
    return ReadEstimate(create_bytes=create, merge_bytes=merge), []


def describe_estimate(args: argparse.Namespace, estimate: ReadEstimate) -> list[str]:
    """Bytes per mode and in total, as lines. Pure."""
    start, end = _parse_date(args.start), _parse_date(args.end)
    lines, total = [], 0
    for mode in args.modes:
        slices = mode_slices(mode, start, end, args.tail_days)
        create = sum(estimate.create_bytes[window] for window in slices)
        merge = estimate.merge_bytes * len(slices)
        total += create + merge
        lines.append(
            f"mode {mode}: create {create / 1e9:.2f} GB over {len(slices)} job(s), merge "
            f"{estimate.merge_bytes / 1e9:.2f} GB (upper bound) x {len(slices)} = "
            f"{merge / 1e9:.2f} GB"
        )
    tib = total / 2**40
    lines.append(
        f"BigQuery reads, estimated from dry runs: {total / 1e9:.2f} GB ({tib:.3f} TiB; "
        f"${tib * ON_DEMAND_USD_PER_TIB:.2f} at the on-demand list price of "
        f"${ON_DEMAND_USD_PER_TIB} per TiB). The merge figure is an upper bound for its "
        f"sources: the dry run, with a one-row stand-in for the raw table, counts the "
        f"joined tables' columns whole, and pruning at run time can only lower that. Not "
        f"counted: the merges' reads of the run's own raw table, the create step's "
        f"pre-write deletes and the comparisons, all on the run's small outputs."
    )
    return lines


def check_images_readable(
    args: argparse.Namespace, *, resolve=None, pulled: Sequence[str] = (),
) -> list[str]:
    """Problems reading the executed images with this identity
    (``gcloud container images describe``).

    The default is named by digest, so gcloud is asked about its tag, which
    should still name the recorded digest. If the tag was moved, the run still
    gets the recorded image: a warning, not a problem. Another image named by
    digest is its own digest and is not resolved. An image in ``pulled`` was
    already pulled by docker with the same identity, so a failed describe of
    it is only logged: the image can be read."""
    resolve = resolve or resolve_worker_image_to_digest
    problems = []
    for image in dict.fromkeys(image for _, image in _images_executed(args)):
        default = image == DEFAULT_OVERLAY_IMAGE
        asked = DEFAULT_OVERLAY_TAG if default else image
        if "@sha256:" in asked:
            logger.info("image %s is named by digest; not resolved", image)
            continue
        try:
            ref = resolve(asked)
        except RuntimeError as exc:
            if image in pulled:
                logger.warning("cannot resolve %s to a digest with gcloud (%s); docker pulled "
                               "%s for the schemas, so it can be read", asked, exc, image)
            else:
                problems.append(f"image {asked} cannot be read: {exc}")
            continue
        logger.info("image %s is %s", asked, ref)
        if default and not ref.endswith(DEFAULT_OVERLAY_DIGEST):
            logger.warning(
                "the tag %s now names %s, not the recorded %s: it was moved. The run uses "
                "the recorded digest regardless.", DEFAULT_OVERLAY_TAG, ref,
                DEFAULT_OVERLAY_DIGEST)
    return problems


def check_schemas(args: argparse.Namespace, *, fetch=None) -> list[str]:
    """Problems reading the output schemas out of the submitter image: the
    first thing a run does (it pulls the image with docker)."""
    if args.build_from_source:
        logger.info("schemas: not read (--build-from-source builds the image at run time)")
        return []
    fetch = fetch or _fetch_schemas
    try:
        schemas = fetch(args.image_tag)
    except (SystemExit, OSError) as exc:
        return [f"the output schemas cannot be read from {args.image_tag}: {exc}"]
    logger.info("schemas read from %s: raw %d fields, merged %d fields",
                args.image_tag, len(schemas["raw"]), len(schemas["merged"]))
    return []


def _dataset_problem(fqn: str) -> Optional[str]:
    """Why dataset ``fqn`` cannot be read, or ``None``. A metadata read."""
    from google.cloud import bigquery

    try:
        bigquery.Client(project=PROJECT).get_dataset(fqn)
    except Exception as exc:  # noqa: BLE001 - reported
        return f"dataset {fqn} cannot be read: {exc}"
    return None


def check_datasets(args: argparse.Namespace, *, problem_of=None) -> list[str]:
    """Problems with the output dataset and the BigQuery staging dataset."""
    problem_of = problem_of or _dataset_problem
    staging = args.bq_temp_dataset if "." in args.bq_temp_dataset else (
        f"{PROJECT}.{args.bq_temp_dataset}")
    datasets = dict.fromkeys([f"{PROJECT}.{args.dest_dataset}", staging])
    return [p for p in (problem_of(fqn) for fqn in datasets) if p]


def _dry_run(args: argparse.Namespace) -> int:
    """Log the plan and check what the run needs; create and submit nothing.

    The commit is read without a snapshot (``DIT_PIPELINE_COMMIT`` in Cloud
    Build). The image guard raises as the run would. Exits 1 when a check
    fails."""
    commit, unreviewed = resolve_pipeline_commit(
        os.getcwd(), PIPELINE_NAME, runner="docker", require_clean=False,
    )
    logger.info("dry run: nothing is created or submitted. commit %s%s", commit,
                " (UNREVIEWED)" if unreviewed else "")
    check_images(args, commit, unreviewed)
    warning = build_from_source_warning(args)
    if warning:
        logger.warning("%s", warning)
    for line in describe_plan(args):
        logger.info("%s", line)
    schema_problems = check_schemas(args)
    pulled = () if schema_problems or args.build_from_source else (args.image_tag,)
    problems = [*schema_problems, *check_images_readable(args, pulled=pulled),
                *check_datasets(args)]
    estimate, read_problems = estimate_bytes(args)
    problems += read_problems
    if estimate is not None:
        for line in describe_estimate(args, estimate):
            logger.info("%s", line)
    logger.info("not checked by a dry run: Dataflow (quota, the workers' service account, "
                "the image pull by the workers) and writing to the output dataset")
    for problem in problems:
        logger.error("dry run check failed: %s", problem)
    if problems:
        return 1
    logger.info("dry run: every check passed")
    return 0


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def add_dry_run_arg(parser: argparse.ArgumentParser) -> None:
    """``--dry-run``; shared with vms.py."""
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Create and submit nothing. Apply the image guard, log the plan (every job, "
             "its window and Dataflow job name) and check what the run needs with this "
             "identity: the images can be read, the schemas come out of the submitter "
             "image, the datasets exist, and BigQuery dry runs of the pipeline's reads "
             "succeed (their bytes give a cost estimate). Exits 1 when a check fails.")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Mode-equivalence test for encounters detection (AIS staging).",
    )
    p.add_argument("--runner", default="dataflow", choices=["dataflow", "docker"],
                   help="dataflow: submit DataflowRunner from inside the container "
                        "(default). docker: DirectRunner inside the container.")
    dit_cohorts.add_cohort_arg(p, default=DEFAULT_COHORT)
    datalake, s2020 = dit_cohorts.STAGING_DATALAKE, dit_cohorts.STAGING_2020
    window_start, window_end = dit_cohorts.window_dates(datalake)
    p.add_argument("--source-messages-fqn", default=None,
                   help=f"Messages source (create_raw_encounters --source_table). "
                        f"Default: the cohort's ({datalake.name}: "
                        f"{datalake.table(dit_cohorts.ROLE_MESSAGES_POSITIONS)}; "
                        f"{s2020.name}: {DEFAULT_SOURCE_MESSAGES_FQN})")
    p.add_argument("--source-segment-info-fqn", default=None,
                   help=f"segment_info (merge_encounters --vessel_id_table). "
                        f"Default: the cohort's ({datalake.name}: "
                        f"{datalake.table(dit_cohorts.ROLE_SEGMENT_INFO)}; "
                        f"{s2020.name}: {DEFAULT_SOURCE_SEGMENT_INFO_FQN})")
    p.add_argument("--source-segs-activity-fqn", default=None,
                   help=f"segs_activity, source of the bad-segs subquery. "
                        f"Default: the cohort's ({datalake.name}: "
                        f"{datalake.table(dit_cohorts.ROLE_SEGS_ACTIVITY)}; "
                        f"{s2020.name}: {DEFAULT_SOURCE_SEGS_ACTIVITY_FQN})")
    p.add_argument("--spatial-measures-fqn", default=DEFAULT_SPATIAL_MEASURES_FQN,
                   help="spatial_measures table. In no cohort -- this default reads a "
                        "static PROD reference table (read-only), whatever --cohort. "
                        f"Default: {DEFAULT_SPATIAL_MEASURES_FQN}")
    p.add_argument("--start", default=None,
                   help=f"Inclusive start date (also the merge step's full-history start). "
                        f"Default: the cohort's window ({datalake.name}: {window_start}); "
                        f"{DEFAULT_START} on {s2020.name}.")
    p.add_argument("--end", default=None,
                   help=f"Inclusive end date. Default: the cohort's window "
                        f"({datalake.name}: {window_end}); {DEFAULT_END} on {s2020.name}.")
    p.add_argument("--tail-days", type=int, default=DEFAULT_TAIL_DAYS,
                   help="Number of trailing days re-run day-by-day in the "
                        "daily-slice modes.")
    p.add_argument("--max-encounter-dist-km", type=float,
                   default=DEFAULT_MAX_ENCOUNTER_DIST_KM)
    p.add_argument("--min-encounter-time-minutes", type=float,
                   default=DEFAULT_MIN_ENCOUNTER_TIME_MINUTES)
    p.add_argument("--min-hours-between-encounters", type=float,
                   default=DEFAULT_MIN_HOURS_BETWEEN_ENCOUNTERS)
    p.add_argument("--ssvid-filter", default=None,
                   help="Passed to BOTH steps as --ssvid_filter: a subquery, a "
                        "comma-separated ssvid list, or @path. The cheapest way to "
                        "shrink a run -- encounters supports this on both steps.")
    p.add_argument("--image-tag", default=DEFAULT_IMAGE_TAG,
                   help=f"Submitter image. Default: DIT's overlay of pipe-encounters "
                        f"{DEFAULT_PIPELINE_VERSION}, {DEFAULT_IMAGE_TAG}. Refused for "
                        f"unreviewed code or another commit than {DEFAULT_PIPELINE_VERSION}'s "
                        f"(see the module docstring); an explicit image is always used.")
    p.add_argument("--worker-image", default=DEFAULT_WORKER_IMAGE,
                   help=f"Dataflow worker image (sdk_container_image). Default: the same "
                        f"overlay, {DEFAULT_WORKER_IMAGE}")
    p.add_argument("--bq-temp-dataset", default=DEFAULT_BQ_TEMP_DATASET,
                   help="Pre-existing BQ dataset for Beam EXPORT staging; "
                        "env-var fallback DIT_BQ_TEMP_DATASET (defaults to "
                        "${PROJECT}.${DIT_DEST_DATASET}). Needs an image that "
                        "exposes --temp_dataset; see the module docstring.")
    add_max_num_workers_arg(
        p, default=DEFAULT_MAX_NUM_WORKERS,
        help_detail="The default mirrors production's cap for both encounters steps.",
    )
    add_vcpu_budget_arg(p, help_detail=VCPU_BUDGET_HELP_DETAIL)
    add_worker_sizing_args(p, defaults=STEP_WORKER_SIZING)
    p.add_argument("--build-from-source", action="store_true",
                   help="Build the image from the local checkout via docker compose "
                        "instead of pulling the published one. Recommended on laptop: "
                        "also sidesteps the unconfirmed published-image entrypoint.")
    p.add_argument("--binding-name", default="",
                   help="Optional binding label (e.g. 'before', 'after') for "
                        "cross-version runs. Surfaces in the Dataflow job name and "
                        "as the dit_binding=<name> BQ label. WITHOUT it, two "
                        "concurrent runs sharing an --experiment-id collide with "
                        "DataflowJobAlreadyExistsError. Empty when standalone.")
    p.add_argument("--suffix", default=None)
    add_experiment_id_arg(p)
    p.add_argument("--require-clean", action="store_true",
                   help="Error on a dirty tree instead of auto-snapshotting.")
    p.add_argument("--skip-pipelines", action="store_true")
    p.add_argument("--skip-comparisons", action="store_true")
    p.add_argument("--parallel", "--async", dest="parallel", action="store_true",
                   help="Run the selected modes in parallel threads.")
    add_dry_run_arg(p)
    add_infra_args(p)
    add_modes_arg(
        p, choices=SELECTABLE_MODES, cached=False,
        help_suffix="This workflow has no run-cache integration yet.",
    )
    args = p.parse_args(argv)
    cohort = dit_cohorts.get(args.cohort)
    dit_cohorts.fill_sources(args, cohort, COHORT_SOURCES)
    # The 2020 dates belong to staging-2020, whatever the default cohort, so
    # --cohort staging-2020 is the run a run without flags was before
    # 2026-12-10.
    dit_cohorts.fill_dates(
        args, cohort, defaults_cohort=dit_cohorts.STAGING_2020.name,
        defaults=(DEFAULT_START, DEFAULT_END),
    )
    # Validate before any cloud call: a typo'd mode that silently ran nothing
    # would look exactly like a passing run.
    args.modes = parse_modes(args.modes, choices=SELECTABLE_MODES)
    resolve_step_sizings(args)
    resolve_worker_cap(args)
    return args


def resolve_step_sizings(args: argparse.Namespace) -> None:
    """Stamp ``args.cli_worker_sizing`` and, per step and field, flag >
    production's sizing as ``args.worker_sizings``. Shared with vms.py."""
    args.cli_worker_sizing = worker_sizing_from_args(args)
    args.worker_sizings = {
        step: resolve_worker_sizing(args.cli_worker_sizing, default)
        for step, default in STEP_WORKER_SIZING.items()
    }


def dataflow_jobs_at_once(args: argparse.Namespace) -> int:
    """The most Dataflow jobs a run holds at once, for the vCPU budget: one per
    selected mode with ``--parallel`` (a mode's two steps run in turn), else
    one; none on the docker runner or with ``--skip-pipelines``. Pure."""
    if args.runner != "dataflow" or args.skip_pipelines:
        return 0
    return len(args.modes) if args.parallel else 1


def resolve_worker_cap(args: argparse.Namespace) -> None:
    """Stamp ``args.vcpu_budget_plan``, ``args.worker_cap`` and
    ``args.max_num_workers``: flag > min(default, ceiling env var, the vCPU
    budget's per-job cap) (``dit.workflow.worker_cap_within_budget``; the
    budget only lowers the cap). Call after :func:`resolve_step_sizings`.
    Shared with vms.py."""
    args.vcpu_budget_plan = worker_cap_within_budget(
        args.max_num_workers, default=DEFAULT_MAX_NUM_WORKERS,
        vcpu_budget=args.vcpu_budget, jobs_at_once=dataflow_jobs_at_once(args),
        machine_types=[s.machine_type for s in args.worker_sizings.values()],
    )
    args.vcpu_budget = args.vcpu_budget_plan.budget
    args.worker_cap = args.vcpu_budget_plan.cap
    args.max_num_workers = args.worker_cap.workers


def run(
    args: argparse.Namespace,
    *,
    default_worker_image: str = DEFAULT_WORKER_IMAGE,
    workflow_label: str = WORKFLOW_LABEL,
) -> int:
    """Execute a parsed encounters run: validate, resolve context, run the
    selected modes, compare.

    Everything here is source-agnostic -- it reads FQNs, dates and tuning off
    ``args`` and never looks at this module's defaults. That is what lets
    ``workflows/encounters/vms.py`` reuse it wholesale rather than fork 80
    lines: the two workflows differ ONLY in their defaults and help text, which
    is exactly the part each owns. Keep it that way -- anything genuinely
    source-specific belongs in the caller, not behind a flag here.
    """
    # Stamped here rather than passed down through execute_*/_run_slice: the
    # label is per-workflow, and run() is the one place both workflows meet.
    args.workflow_label = workflow_label
    # The default overlay's tag runs as its recorded digest (pin_default_overlay).
    args.image_tag = pin_default_overlay(args.image_tag)
    args.worker_image = pin_default_overlay(args.worker_image)

    if args.tail_days < 0:
        raise SystemExit(f"--tail-days must be >= 0; got {args.tail_days}.")
    if _parse_date(args.start) > _parse_date(args.end):
        raise SystemExit(
            f"--start ({args.start}) must be <= --end ({args.end}); both are inclusive."
        )
    if args.tail_days > (_parse_date(args.end) - _parse_date(args.start)).days:
        raise SystemExit(
            f"--tail-days ({args.tail_days}) exceeds the [{args.start}, {args.end}] "
            "window, so the daily-slice modes would start before --start."
        )
    dry_run = getattr(args, "dry_run", False)
    if dry_run and args.skip_pipelines:
        raise SystemExit("--dry-run plans the jobs; it has nothing to do with --skip-pipelines.")
    if dry_run:
        return _dry_run(args)

    ctx = resolve_run_context(
        repo_dir=os.getcwd(),
        pipeline_name=PIPELINE_NAME,
        runner=args.runner,
        require_clean=args.require_clean,
        suffix=args.suffix or None,
        worker_image=args.worker_image,
        default_worker_image=default_worker_image,
        build_from_source=args.build_from_source,
        # No run cache, and the default is already a digest reference, so no
        # gcloud describe: the context records the reference as given.
        resolve_digest=False,
        # No auto-build: a plain build cannot replace the overlay default.
        # Unreviewed code, or another commit than v4.4.0's, on a default
        # image is refused (check_images).
        check_images=functools.partial(check_images, args),
    )
    args.run_context = ctx
    args.commit_sha = ctx.pipeline_commit
    args.unreviewed = ctx.unreviewed
    args.worker_image = ctx.worker_image
    args.run_id = ctx.run_id
    warning = build_from_source_warning(args)
    if warning:
        logger.warning("%s", warning)
    # No dit_runs row records an encounters run (no run cache), so the images
    # that ran are logged here, next to the run id.
    logger.info("images: submitter %s, worker %s",
                "the working tree (--build-from-source)" if args.build_from_source
                else args.image_tag, args.worker_image)
    # Read live: record the sources' last-modified times (None on a frozen
    # cohort) and check them again before comparing.
    args.source_versions = dit_cohorts.source_versions([
        args.source_messages_fqn, args.source_segment_info_fqn, args.source_segs_activity_fqn,
    ])

    suffix = _resolve_suffix(args)

    logger.info("experiment_id: %s", args.experiment_id)
    logger.info("suffix: %s", suffix)
    logger.info("run_id: %s  commit: %s", args.run_id, args.commit_sha)
    logger.info("messages:        %s", args.source_messages_fqn)
    logger.info("segment_info:    %s", args.source_segment_info_fqn)
    logger.info("segs_activity:   %s", args.source_segs_activity_fqn)
    logger.info("spatial_measures: %s  (static PROD reference)", args.spatial_measures_fqn)
    logger.info("date range (inclusive): %s -> %s, tail_days=%d",
                args.start, args.end, args.tail_days)
    if args.ssvid_filter:
        logger.info("ssvid_filter: %s", args.ssvid_filter)
    log_worker_caps({"every job": args.worker_cap})
    if getattr(args, "vcpu_budget_plan", None) is not None:
        log_vcpu_budget({"every job": args.vcpu_budget_plan})
    log_worker_sizings(args.worker_sizings)
    if args.runner == "dataflow":
        log_production_sizing_hint(args.cli_worker_sizing, args.worker_sizings, [
            args.source_messages_fqn, args.source_segment_info_fqn,
            args.source_segs_activity_fqn, args.spatial_measures_fqn,
        ])

    raw_fqns = {m: _raw_table(args, suffix, m) for m in SELECTABLE_MODES}
    merged_fqns = {m: _encounters_table(args, suffix, m) for m in SELECTABLE_MODES}

    if not args.skip_pipelines:
        # Must happen BEFORE any step runs -- see the bootstrap comment block.
        _ensure_output_tables(args, suffix)
        _execs_by_mode = {
            MODE_BF: execute_bf,
            MODE_BFD: execute_bfd,
            MODE_BFTRUNCATE: execute_bftruncate,
        }
        skipped = [m for m in SELECTABLE_MODES if m not in args.modes]
        if skipped:
            logger.info("--modes: running %s; skipping %s",
                        ",".join(args.modes), ",".join(skipped))

        def run_mode(mode: str) -> None:
            # A mode's raw and merged tables are one record: they expire
            # together once the mode's last job is done, or failed.
            with outputs_expire([raw_fqns[mode], merged_fqns[mode]],
                                days=getattr(args, "output_expiration_days", None),
                                label=mode):
                _execs_by_mode[mode](args, suffix)

        if args.parallel:
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=len(args.modes)
            ) as pool:
                futures = {pool.submit(run_mode, m): m for m in args.modes}
                for fut in concurrent.futures.as_completed(futures):
                    fut.result()  # re-raise
        else:
            for m in args.modes:
                run_mode(m)

    if args.skip_comparisons:
        return 0
    dit_cohorts.warn_if_sources_changed(getattr(args, "source_versions", None))
    return compare_all(raw_fqns, merged_fqns, args.modes)


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return run(parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
