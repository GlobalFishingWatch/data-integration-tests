"""Tests for running ``workflows/encounters/ais.py`` (and ``vms.py``) in Cloud Build.

No BQ, no Dataflow, no docker, no registry: every cloud call is replaced. Covers:

* the default image is DIT's overlay of v4.4.0, as submitter and worker;
* the image guard (``check_images``): unreviewed code, or reviewed code at another
  commit than v4.4.0's, on a default image is refused; explicit images are used;
* ``run()`` hands the guard to ``resolve_run_context`` (so nothing is auto-built);
* ``mode_slices`` gives the slices the modes always ran;
* ``--dry-run``: plan, estimate SQL, the checks, and that it never reaches the run;
* the Makefile: the Beam pin equals the workflow's, and ``make dit-cloud`` and the
  install targets carry it (``make -n`` / ``make --eval`` only, nothing runs).
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
from datetime import date
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from workflows.encounters import ais as mod
from workflows.encounters import vms

from .test_encounters_ais import _args as _base_args

REPO = Path(__file__).resolve().parents[1]
OTHER_COMMIT = "1345cfa"
#: The tests written on 2020 dates name the 2020 cohort, the default until
#: 2026-12-10, so they keep reading the tables they were written for.
_COHORT_2020 = ["--cohort", "staging-2020"]


def _args(**overrides: Any) -> argparse.Namespace:
    base = dict(
        image_tag=mod.DEFAULT_IMAGE_TAG,
        worker_image=mod.DEFAULT_WORKER_IMAGE,
        skip_pipelines=False,
        skip_comparisons=False,
        dry_run=False,
    )
    base.update(overrides)
    return _base_args(**base)


# --------------------------------------------------------------------------
# Defaults
# --------------------------------------------------------------------------

def test_default_images_are_the_overlay_as_submitter_and_worker() -> None:
    assert mod.DEFAULT_IMAGE_TAG == mod.DEFAULT_WORKER_IMAGE == mod.DEFAULT_OVERLAY_IMAGE
    assert mod.DEFAULT_OVERLAY_TAG.startswith("gcr.io/world-fishing-827/dit/encounters:")
    tag = mod.DEFAULT_OVERLAY_TAG.rsplit(":", 1)[1]
    assert tag.startswith(f"{mod.DEFAULT_PIPELINE_VERSION}-temp-dataset-")


def test_the_default_is_named_by_its_recorded_digest() -> None:
    """A paid run pulls exactly the recorded image, whatever happens to the tag."""
    assert mod.DEFAULT_OVERLAY_IMAGE == (
        "gcr.io/world-fishing-827/dit/encounters@" + mod.DEFAULT_OVERLAY_DIGEST)
    assert len(mod.DEFAULT_OVERLAY_DIGEST) == len("sha256:") + 64


def test_the_default_digest_reaches_the_runner_and_the_workers() -> None:
    images: list[str] = []
    argvs: list[list[str]] = []

    def fake_run(image_tag, argv, **kwargs):
        images.append(image_tag)
        argvs.append(argv)
        return 0

    with patch.object(mod.dit_docker, "run", side_effect=fake_run):
        mod._run_slice(_args(), mode=mod.MODE_BF, slice_start=date(2020, 1, 1),
                       slice_end=date(2020, 1, 10), suffix="sfx", iteration=1,
                       total_iterations=1)
    assert images == [mod.DEFAULT_OVERLAY_IMAGE] * 2
    assert all(f"--sdk_container_image={mod.DEFAULT_OVERLAY_IMAGE}" in argv for argv in argvs)


def test_the_overlay_tag_given_as_a_flag_runs_as_the_digest() -> None:
    assert mod.pin_default_overlay(mod.DEFAULT_OVERLAY_TAG) == mod.DEFAULT_OVERLAY_IMAGE
    assert mod.pin_default_overlay("gcr.io/x/encounters:other") == "gcr.io/x/encounters:other"
    seen: dict[str, Any] = {}

    def fake_resolve(**kwargs):
        seen.update(kwargs)
        raise RuntimeError("stop")

    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--image-tag", mod.DEFAULT_OVERLAY_TAG,
                           "--worker-image", mod.DEFAULT_OVERLAY_TAG])
    with patch.object(mod, "resolve_run_context", side_effect=fake_resolve), \
            pytest.raises(RuntimeError, match="stop"):
        mod.run(args)
    assert args.image_tag == args.worker_image == mod.DEFAULT_OVERLAY_IMAGE
    assert seen["worker_image"] == mod.DEFAULT_OVERLAY_IMAGE
    # ... and so it is guarded like the default.
    with pytest.raises(SystemExit, match="unreviewed"):
        seen["check_images"]("abc1234", True)


def test_run_logs_the_images_that_ran(caplog) -> None:
    caplog.set_level("INFO")

    def fake_resolve(**kwargs):
        kwargs["check_images"](mod.DEFAULT_PIPELINE_COMMIT[:7], False)
        return argparse.Namespace(
            pipeline_commit=mod.DEFAULT_PIPELINE_COMMIT[:7], unreviewed=False,
            worker_image=kwargs["worker_image"], run_id="r" * 12)

    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--skip-pipelines", "--skip-comparisons"])
    with patch.object(mod, "resolve_run_context", side_effect=fake_resolve), \
            patch.object(mod.dit_cohorts, "source_versions", return_value=None):
        assert mod.run(args) == 0
    assert (f"images: submitter {mod.DEFAULT_OVERLAY_IMAGE}, worker "
            f"{mod.DEFAULT_OVERLAY_IMAGE}") in caplog.text


def test_published_image_is_the_release_the_workflow_drives() -> None:
    assert mod.PUBLISHED_IMAGE.endswith(f"/pipe-encounters:{mod.DEFAULT_PIPELINE_VERSION}")
    assert len(mod.DEFAULT_PIPELINE_COMMIT) == 40
    assert mod.DEFAULT_OVERLAY_DIGEST.startswith("sha256:")


def test_vms_shares_the_default_images_and_dry_run() -> None:
    parsed = vms.parse_args(["--dry-run"])
    assert parsed.image_tag == mod.DEFAULT_IMAGE_TAG
    assert parsed.worker_image == mod.DEFAULT_WORKER_IMAGE
    assert parsed.dry_run is True
    assert mod.parse_args(["--dry-run"]).dry_run is True


def test_build_from_source_uses_the_v4_4_0_compose_service() -> None:
    """v4.4.0's docker-compose.yaml has `dev`; `pipe_encounters` ended at v4.3.2."""
    assert mod.COMPOSE_SERVICE == "dev"


# --------------------------------------------------------------------------
# The image guard
# --------------------------------------------------------------------------

@pytest.mark.parametrize("commit", [mod.DEFAULT_PIPELINE_COMMIT, mod.DEFAULT_PIPELINE_COMMIT[:7],
                                    mod.DEFAULT_PIPELINE_COMMIT[:12].upper()])
def test_reviewed_release_on_the_default_image_runs(commit) -> None:
    mod.check_images(_args(), commit, unreviewed=False)


def test_unreviewed_code_on_the_default_image_is_refused() -> None:
    with pytest.raises(SystemExit) as exc:
        mod.check_images(_args(), "abc1234", unreviewed=True)
    message = str(exc.value)
    assert "unreviewed" in message
    assert "--image-tag and --worker-image" in message
    assert mod.DEFAULT_OVERLAY_IMAGE in message
    assert "REF=v4.4.0" in message
    assert mod.OVERLAY_DIR in message


def test_reviewed_code_at_another_commit_is_refused() -> None:
    with pytest.raises(SystemExit) as exc:
        mod.check_images(_args(), OTHER_COMMIT, unreviewed=False)
    message = str(exc.value)
    assert f"commit {OTHER_COMMIT}, not v4.4.0" in message
    assert "REF=v4.4.0" in message


def test_a_short_prefix_is_not_the_release() -> None:
    assert not mod.is_default_release(mod.DEFAULT_PIPELINE_COMMIT[:6])
    assert mod.is_default_release(mod.DEFAULT_PIPELINE_COMMIT[:7])


def test_explicit_images_are_always_used() -> None:
    args = _args(image_tag="gcr.io/world-fishing-827/dit/encounters:mine",
                 worker_image="gcr.io/world-fishing-827/dit/encounters:mine")
    mod.check_images(args, "abc1234", unreviewed=True)
    mod.check_images(args, OTHER_COMMIT, unreviewed=False)


def test_only_the_executed_default_image_counts() -> None:
    # Docker runner: no workers; the submitter runs unless built from source.
    assert mod._default_images_executed(_args(runner="docker")) == ("--image-tag",)
    assert mod._default_images_executed(
        _args(runner="docker", build_from_source=True)) == ()
    # Dataflow from source: the workers still run the default image.
    assert mod._default_images_executed(
        _args(runner="dataflow", build_from_source=True)) == ("--worker-image",)
    # A compare-only run executes nothing.
    assert mod._default_images_executed(_args(skip_pipelines=True)) == ()


def test_unreviewed_code_built_from_source_locally_runs() -> None:
    mod.check_images(_args(runner="docker", build_from_source=True), "abc1234",
                     unreviewed=True)


def test_build_from_source_on_dataflow_warns() -> None:
    """The guard checks only the worker image there; the compose submitter has
    no overlay, so Beam will try to create a staging dataset. A warning, not a
    refusal."""
    args = _args(runner="dataflow", build_from_source=True)
    mod.check_images(args, mod.DEFAULT_PIPELINE_COMMIT[:7], unreviewed=False)
    warning = mod.build_from_source_warning(args)
    assert "without the temp-dataset overlay" in warning
    assert args.service_account in warning
    assert mod.OVERLAY_DIR in warning
    assert mod.build_from_source_warning(_args(runner="docker", build_from_source=True)) is None
    assert mod.build_from_source_warning(_args(runner="dataflow")) is None
    assert mod.build_from_source_warning(
        _args(runner="dataflow", build_from_source=True, skip_pipelines=True)) is None


def test_run_logs_the_build_from_source_warning(caplog) -> None:
    caplog.set_level("INFO")

    def fake_resolve(**kwargs):
        kwargs["check_images"](mod.DEFAULT_PIPELINE_COMMIT[:7], False)
        return argparse.Namespace(
            pipeline_commit=mod.DEFAULT_PIPELINE_COMMIT[:7], unreviewed=False,
            worker_image=kwargs["worker_image"], run_id="r" * 12)

    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--build-from-source", "--skip-comparisons"])
    with patch.object(mod, "resolve_run_context", side_effect=fake_resolve), \
            patch.object(mod.dit_cohorts, "source_versions", return_value=None), \
            patch.object(mod, "_ensure_output_tables"), \
            patch.object(mod, "_run_slice"):
        assert mod.run(args) == 0
    assert "--build-from-source on Dataflow submits from a plain build" in caplog.text
    assert (f"images: submitter the working tree (--build-from-source), worker "
            f"{mod.DEFAULT_OVERLAY_IMAGE}") in caplog.text


def test_dry_run_logs_the_build_from_source_warning(caplog) -> None:
    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--build-from-source", "--dry-run"])
    assert _run_dry(args) == 0
    assert "--build-from-source on Dataflow submits from a plain build" in caplog.text


def test_run_hands_the_guard_to_the_harness_and_builds_nothing() -> None:
    """With check_images set, resolve_run_context never auto-builds; the guard
    gets the run's args."""
    seen: dict[str, Any] = {}

    def fake_resolve(**kwargs):
        seen.update(kwargs)
        kwargs["check_images"](mod.DEFAULT_PIPELINE_COMMIT[:7], False)
        raise RuntimeError("stop after the guard")

    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10"])
    with patch.object(mod, "resolve_run_context", side_effect=fake_resolve), \
            pytest.raises(RuntimeError, match="stop after the guard"):
        mod.run(args)
    assert seen["check_images"].func is mod.check_images
    assert seen["check_images"].args == (args,)

    def refusing_resolve(**kwargs):
        kwargs["check_images"](OTHER_COMMIT, False)

    with patch.object(mod, "resolve_run_context", side_effect=refusing_resolve), \
            pytest.raises(SystemExit, match="not v4.4.0"):
        mod.run(mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10"]))


# --------------------------------------------------------------------------
# Slices
# --------------------------------------------------------------------------

def test_mode_slices_are_the_slices_the_modes_always_ran() -> None:
    start, end = date(2020, 1, 1), date(2020, 1, 10)
    assert mod.mode_slices(mod.MODE_BF, start, end, 3) == [(start, end)]
    days = [(date(2020, 1, d), date(2020, 1, d)) for d in (8, 9, 10)]
    assert mod.mode_slices(mod.MODE_BFD, start, end, 3) == [(start, date(2020, 1, 7)), *days]
    assert mod.mode_slices(mod.MODE_BFTRUNCATE, start, end, 3) == [(start, end), *days]


def test_mode_slices_without_a_tail() -> None:
    start, end = date(2020, 1, 1), date(2020, 1, 10)
    assert mod.mode_slices(mod.MODE_BFD, start, end, 0) == [(start, end)]
    assert mod.mode_slices(mod.MODE_BFTRUNCATE, start, end, 0) == [(start, end)]


def test_execute_mode_numbers_its_jobs_from_the_slices() -> None:
    calls: list[tuple] = []
    with patch.object(mod, "_run_slice",
                      side_effect=lambda args, **kw: calls.append(
                          (kw["slice_start"], kw["slice_end"], kw["iteration"],
                           kw["total_iterations"]))):
        mod.execute_bfd(_args(), "sfx")
    assert calls[0] == (date(2020, 1, 1), date(2020, 1, 7), 1, 4)
    assert calls[-1] == (date(2020, 1, 10), date(2020, 1, 10), 4, 4)


# --------------------------------------------------------------------------
# Dry run: plan and estimate SQL
# --------------------------------------------------------------------------

def test_plan_lists_every_job_and_comparison() -> None:
    lines = mod.describe_plan(_args())
    text = "\n".join(lines)
    # 1 + 4 + 4 slices, two jobs each.
    assert lines[-1] == "18 pipeline job(s) on dataflow"
    assert "mode 2_bfd: 4 slice(s), 8 job(s) in order" in text
    assert "create_raw_encounters [2020-01-01, 2020-01-07], merge_encounters " \
           "[2020-01-01, 2020-01-07]" in text
    assert "dit-encounters-createraw-exp01" in text
    assert text.count("compare raw_encounters") == 3
    assert text.count("compare encounters") == 3
    assert f"--image-tag: {mod.DEFAULT_IMAGE_TAG}" in text


def test_plan_with_one_mode_says_there_is_no_comparison() -> None:
    lines = mod.describe_plan(_args(modes=[mod.MODE_BF], runner="docker"))
    assert "one mode selected: no comparison" in lines
    assert not any("dit-encounters-" in line for line in lines)


def test_create_estimate_sql_reads_what_v4_4_0_reads() -> None:
    sql = mod.create_estimate_sql(_args(), date(2020, 1, 1), date(2020, 1, 7))
    assert "`proj.ds_internal.messages_positions`" in sql
    assert "BETWEEN '2020-01-01' AND '2020-01-07'" in sql
    for column in ("lat", "lon", "speed", "course", "timestamp", "seg_id"):
        assert column in sql
    assert "ssvid" not in sql
    filtered = mod.create_estimate_sql(_args(ssvid_filter="'1','2'"), date(2020, 1, 1),
                                       date(2020, 1, 1))
    assert "AND ssvid in ('1','2')" in filtered


def test_create_estimate_sql_reads_an_ssvid_file(tmp_path) -> None:
    path = tmp_path / "ssvids.sql"
    path.write_text("SELECT '7'")
    sql = mod.create_estimate_sql(_args(ssvid_filter=f"@{path}"), date(2020, 1, 1),
                                  date(2020, 1, 1))
    assert "AND ssvid in (SELECT '7')" in sql
    missing = mod.create_estimate_sql(_args(ssvid_filter="@/no/such/file"),
                                      date(2020, 1, 1), date(2020, 1, 1))
    assert "ssvid" not in missing


def test_merge_estimate_sql_reads_the_three_whole_sources() -> None:
    sql = mod.merge_estimate_sql(_args())
    # segment_info unquoted, as v4.4.0 builds it.
    assert "vessel_id FROM proj.ds_published.segment_info" in sql
    assert "JOIN  `proj.pipe_static.spatial_measures_20201105`" in sql
    assert sql.count("`proj.ds_published.segs_activity`") == 2
    assert "distance_from_shore_m, distance_from_port_m" in sql
    # The run's raw table does not exist yet: a one-row stand-in.
    assert "raw_encounters_" not in sql


def test_estimate_dry_runs_each_distinct_window_once() -> None:
    sqls: list[str] = []

    def fake(sql: str) -> int:
        sqls.append(sql)
        return 10 * 10**9 if "spatial_measures" in sql else 10**9

    estimate, problems = mod.estimate_bytes(_args(), dry_run=fake)
    assert problems == []
    # [start,end], [start,end-3] and three tail days; plus one merge.
    assert len(estimate.create_bytes) == 5
    assert len(sqls) == 6
    assert estimate.merge_bytes == 10 * 10**9
    lines = mod.describe_estimate(_args(), estimate)
    # 9 create jobs at 1 GB, 9 merges at 10 GB.
    assert "99.00 GB" in lines[-1]
    assert ("mode 1_bf: create 1.00 GB over 1 job(s), merge 10.00 GB (upper bound) x 1 = "
            "10.00 GB") in lines
    assert "The merge figure is an upper bound for its sources" in lines[-1]


def test_estimate_reports_an_unreadable_source() -> None:
    def denied(sql: str) -> int:
        raise PermissionError("Access Denied: Table proj:ds.messages_positions")

    estimate, problems = mod.estimate_bytes(_args(), dry_run=denied)
    assert estimate is None
    assert len(problems) == 1
    assert "Access Denied" in problems[0]


def test_estimate_reports_a_failing_merge_read() -> None:
    def merge_denied(sql: str) -> int:
        if "spatial_measures" in sql:
            raise PermissionError("Access Denied: spatial")
        return 1

    estimate, problems = mod.estimate_bytes(_args(), dry_run=merge_denied)
    assert estimate is None
    assert "merge step" in problems[0]


# --------------------------------------------------------------------------
# Dry run: the checks
# --------------------------------------------------------------------------

def test_image_check_asks_about_the_default_tag_once() -> None:
    resolved: list[str] = []

    def resolve(image: str) -> str:
        resolved.append(image)
        return f"gcr.io/world-fishing-827/dit/encounters@{mod.DEFAULT_OVERLAY_DIGEST}"

    assert mod.check_images_readable(_args(), resolve=resolve) == []
    assert resolved == [mod.DEFAULT_OVERLAY_TAG]


def test_image_check_warns_on_a_moved_tag_and_reports_an_unreadable_image(caplog) -> None:
    moved = mod.check_images_readable(
        _args(), resolve=lambda image: "gcr.io/x/encounters@sha256:" + "0" * 64)
    # The run is pinned to the digest, so a moved tag is a warning only.
    assert moved == []
    assert "it was moved. The run uses the recorded digest regardless" in caplog.text

    def denied(image: str) -> str:
        raise RuntimeError("gcloud exited 1: denied")

    unreadable = mod.check_images_readable(_args(), resolve=denied)
    assert unreadable == [f"image {mod.DEFAULT_OVERLAY_TAG} cannot be read: "
                          f"gcloud exited 1: denied"]


def test_image_check_leaves_an_explicit_digest_reference_alone() -> None:
    image = "gcr.io/world-fishing-827/dit/encounters@sha256:" + "1" * 64
    called: list[str] = []
    assert mod.check_images_readable(_args(image_tag=image, worker_image=image),
                                     resolve=called.append) == []
    assert called == []


def test_image_check_only_warns_for_an_image_docker_already_pulled(caplog) -> None:
    def denied(image: str) -> str:
        raise RuntimeError("gcloud exited 1: denied")

    assert mod.check_images_readable(_args(), resolve=denied,
                                     pulled=(mod.DEFAULT_OVERLAY_IMAGE,)) == []
    assert f"docker pulled {mod.DEFAULT_OVERLAY_IMAGE} for the schemas" in caplog.text


def test_dry_run_treats_a_failed_describe_of_a_pulled_image_as_a_warning() -> None:
    def denied(image: str) -> str:
        raise RuntimeError("gcloud exited 1: denied")

    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--dry-run"])
    assert _run_dry(args, resolve_worker_image_to_digest=denied) == 0
    # Without the schemas (so without a pull), the same failure is a problem.
    assert _run_dry(args, resolve_worker_image_to_digest=denied,
                    _fetch_schemas=lambda image: (_ for _ in ()).throw(
                        SystemExit("no schemas"))) == 1


def test_schema_check() -> None:
    ok = mod.check_schemas(_args(), fetch=lambda image: {"raw": [{}], "merged": [{}, {}]})
    assert ok == []

    def broken(image: str):
        raise SystemExit("could not read output schemas")

    assert "cannot be read" in mod.check_schemas(_args(), fetch=broken)[0]
    assert mod.check_schemas(_args(build_from_source=True), fetch=broken) == []


def test_dataset_check_reads_the_output_and_staging_datasets() -> None:
    asked: list[str] = []
    problems = mod.check_datasets(
        _args(bq_temp_dataset="scratch"),
        problem_of=lambda fqn: asked.append(fqn) or (f"no {fqn}" if "scratch" in fqn else None),
    )
    assert asked == [f"{mod.PROJECT}.tech_great_expectations", f"{mod.PROJECT}.scratch"]
    assert problems == [f"no {mod.PROJECT}.scratch"]


def _dry_run_patches(**overrides: Any):
    stubs = dict(
        resolve_pipeline_commit=lambda *a, **k: (mod.DEFAULT_PIPELINE_COMMIT[:7], False),
        resolve_worker_image_to_digest=lambda image: f"x@{mod.DEFAULT_OVERLAY_DIGEST}",
        _fetch_schemas=lambda image: {"raw": [{}], "merged": [{}]},
        _dataset_problem=lambda fqn: None,
    )
    stubs.update(overrides)
    return [patch.object(mod, name, side_effect=value) for name, value in stubs.items()]


def _run_dry(args: argparse.Namespace, **overrides: Any) -> int:
    patches = _dry_run_patches(**overrides)
    with patch.object(mod.dit_bq, "dry_run_bytes", return_value=10**9), \
            patch.object(mod, "resolve_run_context",
                         side_effect=AssertionError("a dry run resolved the run context")), \
            patch.object(mod.dit_docker, "run",
                         side_effect=AssertionError("a dry run ran a pipeline step")), \
            patch.object(mod, "_ensure_table",
                         side_effect=AssertionError("a dry run created a table")):
        for p in patches:
            p.start()
        try:
            return mod.run(args)
        finally:
            for p in patches:
                p.stop()


def test_dry_run_checks_and_returns_without_running(caplog) -> None:
    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--dry-run"])
    caplog.set_level("INFO")
    assert _run_dry(args) == 0
    assert "dry run: every check passed" in caplog.text
    assert "18 pipeline job(s) on dataflow" in caplog.text
    assert "BigQuery reads, estimated from dry runs" in caplog.text


def test_dry_run_fails_on_a_failed_check(caplog) -> None:
    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--dry-run"])
    assert _run_dry(args, _dataset_problem=lambda fqn: f"dataset {fqn} cannot be read") == 1
    assert "dry run check failed: dataset" in caplog.text


def test_dry_run_applies_the_image_guard() -> None:
    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--dry-run"])
    with pytest.raises(SystemExit, match="not v4.4.0"):
        _run_dry(args, resolve_pipeline_commit=lambda *a, **k: (OTHER_COMMIT, False))


def test_dry_run_reads_the_commit_without_a_snapshot() -> None:
    seen: dict[str, Any] = {}

    def resolve(repo_dir, pipeline, **kwargs):
        seen.update(kwargs, pipeline=pipeline)
        return mod.DEFAULT_PIPELINE_COMMIT[:7], False

    args = mod.parse_args([*_COHORT_2020, "--start", "2020-01-01", "--end", "2020-01-10",
                           "--dry-run"])
    _run_dry(args, resolve_pipeline_commit=resolve)
    # The docker runner path never snapshots, whatever the run's runner.
    assert seen == {"runner": "docker", "require_clean": False,
                    "pipeline": mod.PIPELINE_NAME}


def test_dry_run_with_skip_pipelines_is_refused() -> None:
    args = mod.parse_args(["--dry-run", "--skip-pipelines"])
    with pytest.raises(SystemExit, match="nothing to do with --skip-pipelines"):
        mod.run(args)


def test_dry_run_on_the_datalake_window() -> None:
    """The owner's run (Cloud Build c6deaf47): the staging datalake over
    2025-05-01..2026-07-31. Since 2026-12-10 that is the default: the flags the
    run passed change nothing."""
    args = mod.parse_args(["--cohort", "staging-datalake", "--start", "2025-05-01",
                           "--end", "2026-07-31", "--dry-run"])
    assert args.source_messages_fqn == (
        "gfw-int-ais-staging-datalake.measures_v1.messages_positions")
    lines = mod.describe_plan(args)
    assert lines[-1] == "18 pipeline job(s) on dataflow"
    assert any("create_raw_encounters [2025-05-01, 2026-07-28]" in line for line in lines)

    default = mod.parse_args(["--dry-run"])
    default.experiment_id = args.experiment_id  # random per parse
    assert vars(default) == vars(args)
    assert mod.describe_plan(default) == lines


# --------------------------------------------------------------------------
# Makefile and Cloud Build wiring (make -n / --eval only)
# --------------------------------------------------------------------------

needs_make = pytest.mark.skipif(shutil.which("make") is None, reason="no make")


def _make(*args: str) -> str:
    return subprocess.run(
        ["make", "--no-print-directory", "-C", str(REPO), *args],
        check=True, capture_output=True, text=True,
    ).stdout


@needs_make
def test_makefile_beam_pin_equals_the_default_images_beam() -> None:
    out = _make("-s", "--eval=dit-print: ; @echo $(ENCOUNTERS_PIPELINE_BEAM_VERSION)",
                "dit-print")
    assert out.strip() == mod.DEFAULT_PIPELINE_BEAM_VERSION


@needs_make
def test_dit_cloud_pins_beam_for_encounters(tmp_path) -> None:
    out = _make("-n", "dit-cloud", f"PROJECTS={tmp_path}", f"PIPELINE={mod.PIPELINE_NAME}",
                f"REF={mod.DEFAULT_PIPELINE_VERSION}", "WORKFLOW=workflows/encounters/ais.py",
                "ARGS=--cohort staging-datalake --dry-run")
    assert f"_BEAM_VERSION={mod.DEFAULT_PIPELINE_BEAM_VERSION}@@" in out
    assert f"_REF={mod.DEFAULT_PIPELINE_VERSION}@@" in out
    assert "_DITBOX_IMAGE=gcr.io/world-fishing-827/dit/ditbox:latest" in out
    assert f"{tmp_path}/{mod.PIPELINE_NAME}" in out


@needs_make
@pytest.mark.parametrize("target, extra", [
    ("install-encounters", ()),
    ("install-encounters-ref", ("REF=v4.4.0",)),
    ("snapshot-encounters", ()),
])
def test_install_targets_pin_beam(target, extra) -> None:
    out = _make("-n", target, "PROJECTS=/projects", *extra)
    assert f'echo "apache-beam=={mod.DEFAULT_PIPELINE_BEAM_VERSION}"' in out
    assert "/projects/encounters_pipeline" in out


def test_cloudbuild_names_encounters_pipeline() -> None:
    text = (REPO / "cloudbuild-dit.yaml").read_text()
    assert "encounters_pipeline" in text
    assert "pipe-encounters:v4.4.0 -> 2.71.0" in text
