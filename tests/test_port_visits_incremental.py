"""Tests for the visits axis and the base side of ``workflows/port_visits/ais.py``
(pipe-anchorages PR #184, incremental port visits).

No cloud call: docker, BigQuery, the run cache and the comparison are patched.
Covers: the default job's argv is unchanged (pinned literally); parsing of
``mode:visits@side`` entries and the refusals; the plan checks (chain, state
chain); the argv of each visits value and side; the image check for
``--incremental``; ``--thin-once`` and the pin of ``--thinned-message-table``;
the empty-output check; the cache rows; the state comparison; the dry run and
the run of the planned PR #184 test.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from dit import slices as dit_slices
from dit import workflow as dit_workflow
from dit.workflow import RunContext
from workflows.port_visits import ais as mod

HEAD = "gcr.io/world-fishing-827/dit/pipe-anchorages:pr184-cd3f9b0-temp-dataset-0ba56e19"
BASE = "gcr.io/world-fishing-827/dit/pipe-anchorages:v5.1.1-a9a9d4c-temp-dataset-905dc761"
IMAGES = ["--image-tag", HEAD, "--worker-image", HEAD, "--base-image", BASE]
PR184_MODES = (
    "1_bf:full@base,1_bf,1_bf:full-state,1_bf:incremental,2_bfd:incremental,"
    "7_bfdrerun:incremental"
)
#: These tests are written on the 2020 cohort's tables and dates, the default
#: until 2026-12-10, so every parse and main call names it. The default cohort
#: (the staging datalake) is covered in tests/test_cohorts.py.
_COHORT_2020 = ["--cohort", "staging-2020"]
PR184 = [*_COHORT_2020, "--steps", "port_visits", "--thin-once", "--modes", PR184_MODES,
         *IMAGES]
D = date.fromisoformat


def _args(*cli: str):
    args = mod.parse_args([*_COHORT_2020, "--experiment-id", "pin01", *cli])
    args.run_id = "rid01"
    args.commit_sha = "abc1234"
    args.worker_image_tag = mod._worker_image_tag(args.worker_image)
    args.launched_by = "tester"
    args.worker_image_digest = "gcr.io/foo/pipe-anchorages@sha256:0011"
    args.run_context = RunContext(
        pipeline_commit=args.commit_sha, unreviewed=False, pipeline_commit_parent=None,
        worker_image=args.worker_image, worker_image_digest=args.worker_image_digest,
        run_id=args.run_id, dit_commit="ditsha0",
    )
    return args


def _variant(label: str) -> mod.Variant:
    (variant,) = mod.parse_variants(label, mod.DEFAULT_VISITS)
    return variant


# --------------------------------------------------------------------------
# the default job's argv is unchanged
# --------------------------------------------------------------------------

#: The default machine type per step: production's daily AIS run (MEDIUM), as
#: main da49794 (#108) sets it.
_MACHINE_TYPE = {"thin_port_messages": "e2-custom-4-10496", "port_visits": "e2-custom-4-10752"}


def _dataflow_options(job: str, step: str, mode: str, start: str, end: str) -> list[str]:
    infra = dit_workflow
    image = mod.DEFAULT_OVERLAY_IMAGE
    return [
        "--runner=DataflowRunner",
        "--project=world-fishing-827",
        f"--region={infra.DEFAULT_DATAFLOW_REGION}",
        f"--service_account_email={infra.DEFAULT_DATAFLOW_SA}",
        f"--temp_location=gs://{infra.DEFAULT_DATAFLOW_TEMP_BUCKET}/dit/dataflow_temp",
        f"--staging_location=gs://{infra.DEFAULT_DATAFLOW_TEMP_BUCKET}/dit/dataflow_staging",
        f"--subnetwork={infra.DEFAULT_DATAFLOW_SUBNETWORK}",
        "--no_use_public_ips",
        "--max_num_workers=4",
        f"--worker_machine_type={_MACHINE_TYPE[step]}",
        "--disk_size_gb=50",
        f"--sdk_container_image={image}",
        f"--job_name={job}",
        "--labels=environment=integration_test",
        "--labels=resource_creator=dit",
        "--labels=project=core_pipeline",
        "--labels=workflow=port_visits_ais",
        "--labels=stage=testing",
        "--labels=dit_repo=anchorages-pipeline",
        f"--labels=dit_step={step}",
        "--labels=dit_experiment_id=pin01",
        f"--labels=dit_mode={mode}",
        "--labels=dit_iteration=1",
        "--labels=dit_total_iterations=1",
        f"--labels=dit_slice_start={start}",
        f"--labels=dit_slice_end={end}",
        "--labels=dit_run_id=rid01",
        "--labels=dit_commit_sha=abc1234",
        "--labels=dit_worker_image_tag=v5-0-1-767770f-temp-dataset-905dc761",
        "--labels=dit_launched_by=tester",
    ]


def test_the_default_full_jobs_argv_is_unchanged() -> None:
    """The argv of a default 1_bf job, captured from main d9f7bd1 before the visits
    axis existed, with the per-step sizing of main da49794 (#108): the drift spec
    compares exactly this with production."""
    args = _args()
    dataset = f"world-fishing-827.{dit_workflow.DEFAULT_DEST_DATASET}"
    stem = "world-fishing-827.pipe_ais_test_202408290000"

    thin = mod._thin_argv(args, suffix="sfx", mode=mod.MODE_BF, slice_start=D("2020-01-01"),
                          slice_end=D("2020-12-31"), iteration=1, total_iterations=1)
    visits = mod._visits_argv(args, suffix="sfx", mode=mod.MODE_BF,
                              thinned_input=f"{dataset}.port_events_sfx_1_bf",
                              slice_end=D("2020-12-31"), iteration=1, total_iterations=1)

    assert thin == [
        "port-state-transitions",
        "--start-date=2020-01-01",
        "--end-date=2021-01-01",
        "--bq-in-named-anchorages=global-fishing-watch.anchorages.named_anchorages_v20260302",
        f"--bq-in-messages={stem}_internal.messages_positions",
        f"--bq-out-port-state-transitions={dataset}.port_events_sfx_1_bf",
        *_dataflow_options("dit-anchorages-pipeline-thin-pin01-1-bf-1-1",
                           "thin_port_messages", "1_bf", "2020-01-01", "2020-12-31"),
    ]
    assert visits == [
        "port-visits",
        "--start-date=2020-01-01",
        "--end-date=2021-01-01",
        f"--bq-in-port-state-transitions={dataset}.port_events_sfx_1_bf",
        f"--bq-in-segment-info={stem}_published.segment_info",
        f"--bq-out-port-visits={dataset}.port_visits_sfx_1_bf",
        f"--bad-segs=(SELECT DISTINCT seg_id FROM `{stem}_published.segs_activity` "
        f"WHERE overlapping_and_short)",
        *_dataflow_options("dit-anchorages-pipeline-visits-pin01-1-bf-1-1",
                           "port_visits", "1_bf", "2020-01-01", "2020-12-31"),
    ]
    # The explicit plain variant gives the same argv.
    assert mod._visits_argv(args, suffix="sfx", mode=mod.MODE_BF,
                            thinned_input=f"{dataset}.port_events_sfx_1_bf",
                            slice_end=D("2020-12-31"), iteration=1, total_iterations=1,
                            variant=mod.Variant(mod.MODE_BF)) == visits


def test_a_default_run_is_three_plain_variants_with_the_old_tables() -> None:
    args = _args()
    assert [v.label for v in args.variants] == ["1_bf", "2_bfd", "3_bftruncate"]
    assert all(v.plain and v.tag == v.mode for v in args.variants)
    assert args.modes == ["1_bf", "2_bfd", "3_bftruncate"]
    assert args.compare == mod.COMPARE_REFERENCE == mod.DEFAULT_COMPARE
    assert not mod.pins_thinned_input(args)
    assert mod.state_variants(args.variants) == []


# --------------------------------------------------------------------------
# parsing
# --------------------------------------------------------------------------

@pytest.mark.parametrize(("modes", "visits", "expected"), [
    ("1_bf", "full", ["1_bf"]),
    ("1_bf", "incremental", ["1_bf:incremental"]),
    ("2_bfd", "full,incremental", ["2_bfd", "2_bfd:incremental"]),
    ("1_bf:full-state,1_bf", "incremental", ["1_bf:full-state", "1_bf:incremental"]),
    # Canonical order: mode, then base before head, then full before the others.
    (PR184_MODES, "full",
     ["1_bf:full@base", "1_bf", "1_bf:full-state", "1_bf:incremental",
      "2_bfd:incremental", "7_bfdrerun:incremental"]),
    ("1_bf@base,1_bf:full@base", "full", ["1_bf:full@base"]),
])
def test_parse_variants(modes, visits, expected) -> None:
    assert [v.label for v in mod.parse_variants(modes, visits)] == expected


@pytest.mark.parametrize(("modes", "visits", "message"), [
    ("1_bf:incremetal", "full", r"unknown mode\(s\) 1_bf:incremetal"),
    ("1_bf@head2", "full", r"unknown mode\(s\) 1_bf@head2"),
    ("4_daily", "full", r"unknown mode\(s\) 4_daily"),
    ("1_bf", "partial", r"unknown visits value\(s\) partial"),
    (",", "full", "must name at least one mode"),
])
def test_parse_variants_refuses(modes, visits, message) -> None:
    with pytest.raises(SystemExit, match=message):
        mod.parse_variants(modes, visits)


def test_tags_and_labels() -> None:
    assert [(v.tag, v.label) for v in mod.parse_variants(PR184_MODES, "full")] == [
        ("1_bf_base", "1_bf:full@base"), ("1_bf", "1_bf"), ("1_bf_fs", "1_bf:full-state"),
        ("1_bf_inc", "1_bf:incremental"), ("2_bfd_inc", "2_bfd:incremental"),
        ("7_bfdrerun_inc", "7_bfdrerun:incremental"),
    ]


@pytest.mark.parametrize(("cli", "message"), [
    (["--steps", "thin_port_messages", "--modes", "1_bf,6_parallel:incremental"],
     "takes no visits value"),
    (["--steps", "thin_port_messages", "--modes", "1_bf,6_parallel@base"], "takes no visits"),
    (["--steps", "thin_port_messages", "--modes", "1_bf:incremental"],
     "does not run it"),
    (["--modes", "1_bf@base"], "none is given"),
    (["--base-image", BASE], "nothing would run on it"),
    (["--modes", "1_bf@base", "--base-image", BASE, "--build-from-source"],
     "runs the working tree"),
    (["--thin-once"], "it needs --steps port_visits"),
    (["--steps", "port_visits", "--thin-once", "--thinned-message-table", "p.d.t"],
     "pass one of them"),
    (["--steps", "port_visits"], "or --thin-once"),
    (["--reuse-pin", "20261202t101500z"], "this run pins nothing"),
])
def test_parse_args_refuses_before_any_cloud_call(cli, message) -> None:
    with pytest.raises(SystemExit, match=message):
        mod.parse_args([*_COHORT_2020, *cli])


# --------------------------------------------------------------------------
# plan checks
# --------------------------------------------------------------------------

def test_7_bfdrerun_is_2_bfd_then_the_tail_rerun_in_order() -> None:
    start, end = D("2020-01-01"), D("2020-12-31")
    assert mod.mode_slices(mod.MODE_BFDRERUN, start, end, 2) == (
        (start, D("2020-12-29")), (D("2020-12-30"),) * 2, (end, end),
        (D("2020-12-30"),) * 2, (end, end),
    )
    dit_slices.check_chain(mod.mode_slices(mod.MODE_BFDRERUN, start, end, 3), start=start, end=end)


@pytest.mark.parametrize("mode", [mod.MODE_BF, mod.MODE_BFD, mod.MODE_BFDRERUN])
def test_incremental_plans_find_the_state_of_the_day_before(mode) -> None:
    start, end = D("2020-01-01"), D("2020-12-31")
    mod.check_plan(mod.Variant(mode, mod.VISITS_INCREMENTAL),
                   mod.mode_slices(mode, start, end, 3), start=start, end=end)


def test_3_bftruncate_incremental_is_refused_with_the_reason() -> None:
    """After one job over the window the state exists for the last day only, so
    rerunning a tail day finds no state of the day before (PR #184 writes a job's
    last day only) and verify_prior_state_hook would refuse the job."""
    with pytest.raises(SystemExit) as exc:
        mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                        "--modes", "3_bftruncate:incremental", *IMAGES[:4]])
    message = str(exc.value)
    assert "3_bftruncate:incremental: job 2 [2020-12-29, 2020-12-29] needs the state of " \
           "2020-12-28" in message
    assert "writes the state of its last day only" in message
    assert message.endswith("pass --modes 1_bf,2_bfd,7_bfdrerun for the incremental rerun test")
    # The hint also comes when --visits incremental meets the default --modes.
    with pytest.raises(SystemExit, match="hint: 3_bftruncate cannot run incrementally"):
        mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                        "--visits", "incremental", *IMAGES[:4]])
    # 3_bftruncate:full-state recomputes from --start in every job: allowed.
    mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                    "--modes", "3_bftruncate:full-state", *IMAGES[:4]])


def test_check_state_chain_and_check_chain() -> None:
    start = D("2020-01-01")
    with pytest.raises(ValueError, match="first job starts"):
        mod.check_state_chain([(D("2020-01-02"), D("2020-01-03"))], start=start)
    with pytest.raises(ValueError, match="are a gap"):
        mod.check_plan(mod.Variant(mod.MODE_BF, mod.VISITS_INCREMENTAL),
                       [(start, D("2020-01-02")), (D("2020-01-05"), D("2020-01-10"))],
                       start=start, end=D("2020-01-10"))


def test_plain_variants_keep_their_old_parse_time_checks() -> None:
    """The drift spec parses a one-day window with the default modes; 2_bfd's
    backfill is empty there, which plain variants never checked."""
    args = mod.parse_args([*_COHORT_2020, "--start", "2026-03-05", "--end", "2026-03-05"])
    assert [v.label for v in args.variants] == ["1_bf", "2_bfd", "3_bftruncate"]


# --------------------------------------------------------------------------
# argv of each visits value and side
# --------------------------------------------------------------------------

def _visits_argv(args, label: str, *, start: str, end: str) -> list[str]:
    variant = _variant(label)
    return mod._visits_argv(args, suffix="sfx", mode=variant.mode, thinned_input="p.d.in",
                            slice_end=D(end), iteration=2, total_iterations=4,
                            variant=variant, slice_start=D(start))


def _flag(argv: list[str], name: str) -> str | None:
    values = [a.split("=", 1)[1] for a in argv if a.startswith(f"{name}=")]
    return values[0] if values else None


def test_full_state_writes_the_state_and_rebuilds_from_start() -> None:
    args = _args(*PR184)
    argv = _visits_argv(args, "2_bfd:full-state", start="2020-12-29", end="2020-12-29")
    dataset = f"world-fishing-827.{args.dest_dataset}"

    assert _flag(argv, "--start-date") == "2020-01-01"
    assert _flag(argv, "--bq-out-port-visits") == f"{dataset}.port_visits_sfx_2_bfd_fs"
    assert _flag(argv, "--bq-out-port-visits-state") == f"{dataset}.port_visits_state_sfx_2_bfd_fs"
    assert "--incremental" not in argv and _flag(argv, "--bq-in-port-visits-state") is None
    assert "--labels=dit_visits=full-state" in argv and "--labels=dit_side=head" in argv
    assert _flag(argv, "--sdk_container_image") == HEAD
    assert _flag(argv, "--job_name") == "dit-anchorages-pipeline-visits-pin01-2-bfd-fs-2-4"


def test_incremental_runs_its_slice_from_the_state() -> None:
    args = _args(*PR184)
    argv = _visits_argv(args, "2_bfd:incremental", start="2020-12-29", end="2020-12-29")
    state = f"world-fishing-827.{args.dest_dataset}.port_visits_state_sfx_2_bfd_inc"

    assert _flag(argv, "--start-date") == "2020-12-29"
    assert _flag(argv, "--end-date") == "2020-12-30"
    assert _flag(argv, "--bq-out-port-visits-state") == state
    assert _flag(argv, "--bq-in-port-visits-state") == state
    assert "--incremental" in argv
    # Flags of the PR sit after the output table, before --bad-segs.
    assert argv.index("--incremental") < next(
        i for i, a in enumerate(argv) if a.startswith("--bad-segs="))
    assert "--labels=dit_slice_start=2020-12-29" in argv


def test_the_base_side_runs_the_base_image_with_the_same_flags() -> None:
    args = _args(*PR184)
    base = _visits_argv(args, "1_bf:full@base", start="2020-01-01", end="2020-12-31")
    head = _visits_argv(args, "1_bf", start="2020-01-01", end="2020-12-31")

    assert _flag(base, "--sdk_container_image") == BASE
    assert _flag(base, "--bq-out-port-visits").endswith("port_visits_sfx_1_bf_base")
    assert "--labels=dit_side=base" in base and "--labels=dit_visits=full" in base

    def own(argv: list[str]) -> list[str]:
        """What DIT names per variant: tables, image, job name, labels."""
        return [a for a in argv if not a.startswith((
            "--bq-out-port-visits=", "--sdk_container_image=", "--job_name=", "--labels=dit_"))]

    assert own(base) == own(head)


def test_run_slice_uses_the_variants_image_and_input() -> None:
    args = _args(*PR184)
    args.thinned_input = "p.d.thin_once"
    calls = []
    with patch.object(mod.dit_docker, "run", side_effect=lambda image, argv, **k: calls.append(
            (image, argv)) or 0):
        mod._run_slice(args, mode=mod.MODE_BF, slice_start=D("2020-01-01"),
                       slice_end=D("2020-12-31"), suffix="sfx", iteration=1, total_iterations=1,
                       variant=_variant("1_bf:full@base"))
    ((image, argv),) = calls
    assert image == BASE
    assert _flag(argv, "--bq-in-port-state-transitions") == "p.d.thin_once"


# --------------------------------------------------------------------------
# --incremental needs an image that knows it
# --------------------------------------------------------------------------

@pytest.mark.parametrize(("image", "knows"), [
    (HEAD, True),
    (BASE, False),
    (mod.DEFAULT_OVERLAY_IMAGE, False),
    ("gcr.io/world-fishing-827/dit/pipe-anchorages:pr184-2bc6bde-temp-dataset-0ba56e19"
     "@sha256:abcd", True),
    ("gcr.io/world-fishing-827/dit/pipe-anchorages:pr184-1234567-temp-dataset-0ba56e19", False),
    ("us-central1-docker.pkg.dev/x/pipe-anchorages:v5.1.1", False),
])
def test_image_knows_incremental(image, knows) -> None:
    assert mod.image_knows_incremental(image) is knows


def test_the_version_rule_waits_for_a_release() -> None:
    assert mod.INCREMENTAL_SINCE is None
    assert mod.image_version(BASE) == (5, 1, 1) and mod.image_commit(BASE) == "a9a9d4c"
    with patch.object(mod, "INCREMENTAL_SINCE", (5, 2, 0)):
        assert mod.image_knows_incremental("x/pipe-anchorages:v5.2.0-1111111-temp-dataset-aa")
        assert not mod.image_knows_incremental("x/pipe-anchorages:v5.1.9")


def test_incremental_on_the_default_image_is_refused(tmp_path) -> None:
    args = mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                           "--modes", "1_bf:incremental"])
    with pytest.raises(SystemExit) as exc:
        mod.check_incremental_support(args, str(tmp_path))
    message = str(exc.value)
    assert "--image-tag" in message and "commit 767770f" in message and "version v5.0.1" in message
    assert "allow_unknown=True" in message and "cd3f9b0, 2bc6bde" in message


def test_incremental_on_the_base_side_is_refused_and_full_is_fine(tmp_path) -> None:
    ok = mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                         "--modes", PR184_MODES, *IMAGES])
    mod.check_incremental_support(ok, str(tmp_path))
    bad = mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                          "--modes", "1_bf:incremental@base,1_bf", *IMAGES])
    with pytest.raises(SystemExit, match="--base-image"):
        mod.check_incremental_support(bad, str(tmp_path))


def test_assume_incremental_support_accepts_an_unknown_image(tmp_path, caplog) -> None:
    later = "gcr.io/world-fishing-827/dit/pipe-anchorages:pr184-7654321-temp-dataset-0ba56e19"
    args = mod.parse_args([*_COHORT_2020, "--steps", "port_visits", "--thin-once",
                           "--modes", "1_bf:incremental",
                           "--image-tag", later, "--worker-image", later,
                           "--assume-incremental-support"])
    with caplog.at_level("WARNING", logger=mod.logger.name):
        mod.check_incremental_support(args, str(tmp_path))
    assert "on your word" in caplog.text


def _working_tree(tmp_path: Path, *flags: str) -> Path:
    command = tmp_path / mod._PORT_VISITS_COMMAND_FILE
    command.parent.mkdir(parents=True)
    command.write_text("\n".join(f'Option("{flag}", type=str)' for flag in flags))
    return tmp_path


def test_build_from_source_reads_the_working_trees_command(tmp_path) -> None:
    cli = ["--steps", "port_visits", "--thin-once", "--modes", "1_bf:incremental",
           "--build-from-source", "--runner", "docker"]
    old = _working_tree(tmp_path / "old", "--bq-out-port-visits")
    with pytest.raises(SystemExit, match="declares no --incremental"):
        mod.check_incremental_support(mod.parse_args([*_COHORT_2020, *cli]), str(old))
    new = _working_tree(tmp_path / "new", *mod.INCREMENTAL_FLAGS)
    mod.check_incremental_support(mod.parse_args([*_COHORT_2020, *cli]), str(new))


# --------------------------------------------------------------------------
# step 2's input: --thin-once, or a pinned copy
# --------------------------------------------------------------------------

def test_thin_once_runs_step_1_once_and_shares_the_step_1_runs_cache_key() -> None:
    args = _args(*PR184)
    plain_step1 = _args("--steps", "thin_port_messages", "--modes", "1_bf", *IMAGES[:4])
    calls = []
    with (
        patch.object(mod.dit_workflow, "run_with_cache",
                     side_effect=lambda fn, **k: calls.append(k) or fn(**k["execute_kwargs"])
                     or k["output_fqn"]),
        patch.object(mod.dit_docker, "run", side_effect=lambda image, argv, **k: calls.append(
            (image, argv)) or 0),
    ):
        table = mod.resolve_thinned_input(args, "sfx")

    key, (image, argv) = calls
    expected = f"world-fishing-827.{args.dest_dataset}.port_events_sfx_input"
    assert table == args.thinned_input == expected
    assert key["cache_key"].params == mod.canonical_params_dict(plain_step1, mod.MODE_BF)
    assert key["use_cache"] is True
    assert image == HEAD and argv[0] == "port-state-transitions"
    assert _flag(argv, "--start-date") == "2020-01-01" and _flag(argv, "--end-date") == "2021-01-01"
    assert _flag(argv, "--job_name") == "dit-anchorages-pipeline-thin-pin01-input-1-1"


@pytest.mark.parametrize("version, use_cache", [
    ("2026-12-06T07:00:00+00:00", True),
    ("unreadable:3f2a", False),
])
def test_thin_once_reads_no_cache_row_when_a_source_version_is_unreadable(
    version, use_cache,
) -> None:
    """The --thin-once job's cache read goes through dit.cohorts.use_run_cache
    too: a source whose last-modified time could not be read turns it off."""
    args = _args(*PR184)
    args.source_versions = {"p.d.messages": version}
    calls = []
    with (
        patch.object(mod.dit_workflow, "run_with_cache",
                     side_effect=lambda fn, **k: calls.append(k) or k["output_fqn"]),
    ):
        mod.resolve_thinned_input(args, "sfx")
    (key,) = calls
    assert key["use_cache"] is use_cache


def test_a_failed_thin_once_job_stops_the_run() -> None:
    args = _args(*PR184)
    with patch.object(mod.dit_docker, "run", return_value=3), pytest.raises(
            SystemExit, match="no variant was run"):
        mod.execute_thin_once(args, "sfx")


def test_a_variant_test_pins_the_thinned_table_and_a_plain_run_does_not() -> None:
    cli = ["--steps", "port_visits", "--thinned-message-table", "p.d.raw_port_events"]
    plain = _args(*cli, "--modes", "1_bf,2_bfd")
    assert not mod.pins_thinned_input(plain)
    assert mod.resolve_thinned_input(plain, "sfx") == "p.d.raw_port_events"

    variants = _args(*cli, "--modes", "1_bf,1_bf:incremental", *IMAGES[:4])
    assert mod.pins_thinned_input(variants)
    fixed = datetime(2026, 12, 2, 10, 15, tzinfo=timezone.utc)
    with (
        patch.object(mod.dit_bq, "pin_source_into_experiment", return_value="p.c.copy") as pin,
        patch.object(mod, "datetime", wraps=datetime) as clock,
    ):
        clock.now.return_value = fixed
        assert mod.resolve_thinned_input(variants, "sfx") == "p.c.copy"
    kwargs = pin.call_args.kwargs
    assert pin.call_args.args == ("p.d.raw_port_events",)
    assert kwargs["role"] == mod.THINNED_PIN_ROLE and kwargs["pinned_at"] == fixed
    assert (kwargs["window"].column, kwargs["window"].start, kwargs["window"].end) == (
        "timestamp", D("2020-01-01"), D("2021-01-01"))
    assert kwargs["max_bytes"] == int(mod.DEFAULT_PIN_MAX_GB * 1e9)
    assert mod.canonical_params_dict(variants, mod.MODE_BF)["thinned_message_table"] == "p.c.copy"


def test_reuse_pin_checks_the_earlier_copy() -> None:
    args = _args("--steps", "port_visits", "--thinned-message-table", "p.d.raw_port_events",
                 "--modes", "1_bf:incremental", *IMAGES[:4], "--reuse-pin", "20261202t101500z")
    with (
        patch.object(mod.dit_bq, "require_pinned_source", side_effect=lambda fqn, **_: fqn) as req,
        patch.object(mod.dit_bq, "pin_source_into_experiment") as pin,
    ):
        copy = mod.resolve_thinned_input(args, "sfx")
    pin.assert_not_called()
    assert copy == req.call_args.args[0]
    assert copy.endswith("_port_visits_thinned_raw_port_events_20200101_20210101_20261202t101500z")


# --------------------------------------------------------------------------
# empty outputs, cache rows
# --------------------------------------------------------------------------

def test_only_variants_that_write_state_must_start_empty() -> None:
    args = _args(*PR184)
    with patch.object(mod.dit_bq, "require_empty_tables") as require:
        mod.require_empty_outputs(args, "sfx")
    fqns = require.call_args.args[0]
    assert [f.rsplit(".", 1)[1] for f in fqns] == [
        "port_visits_sfx_1_bf_fs", "port_visits_state_sfx_1_bf_fs",
        "port_visits_sfx_1_bf_inc", "port_visits_state_sfx_1_bf_inc",
        "port_visits_sfx_2_bfd_inc", "port_visits_state_sfx_2_bfd_inc",
        "port_visits_sfx_7_bfdrerun_inc", "port_visits_state_sfx_7_bfdrerun_inc",
    ]
    with patch.object(mod.dit_bq, "require_empty_tables") as require:
        mod.require_empty_outputs(_args(), "sfx")
    require.assert_not_called()


def test_rows_held_refuse_the_run() -> None:
    args = _args(*PR184)
    with (
        patch.object(mod.dit_bq, "nonempty_tables", side_effect=lambda fqns, **_: fqns[1:2]),
        pytest.raises(SystemExit, match="port_visits_state_sfx_1_bf_fs"),
    ):
        mod.require_empty_outputs(args, "sfx")


def _cache_kwargs(args, label: str) -> dict:
    variant = _variant(label)
    with patch.object(mod.dit_workflow, "run_with_cache", side_effect=lambda fn, **k: k) as run:
        mod._run_with_cache(args, variant.mode, "sfx", lambda **_: None, variant=variant)
    return run.call_args.kwargs


def test_only_plain_variants_read_the_cache_and_state_tables_are_recorded() -> None:
    args = _args(*PR184)
    plain = _cache_kwargs(args, "1_bf")
    inc = _cache_kwargs(args, "2_bfd:incremental")
    base = _cache_kwargs(args, "1_bf:full@base")

    assert plain["use_cache"] is True and inc["use_cache"] is False and base["use_cache"] is False
    assert inc["output_fqn"].endswith("port_visits_sfx_2_bfd_inc")
    # The state table, then the view of the last day the state comparison reads.
    assert [t.rsplit(".", 1)[1] for t in inc["extra_output_tables"]] == [
        "port_visits_state_sfx_2_bfd_inc",
        "dit_exp_pin01_state_20201231_port_visits_state_sfx_2_bfd_inc"]
    assert inc["extra_output_tables"][1].startswith("world-fishing-827.tech_great_expectations.")
    assert plain["extra_output_tables"] == () and base["extra_output_tables"] == ()
    assert inc["cache_key"].params["visits"] == "incremental"
    assert base["cache_key"].params["base_image"] == BASE
    assert "visits" not in plain["cache_key"].params
    assert {"visits", "side", "base_image"}.isdisjoint(
        mod.canonical_params_dict(_args(), mod.MODE_BF))


def test_a_lone_state_writer_records_no_view_and_creates_none() -> None:
    """With one variant writing state there is no state comparison, so no view."""
    args = _args("--steps", "port_visits", "--thin-once", "--modes", "1_bf,1_bf:full-state",
                 *IMAGES[:4])
    assert [t.rsplit(".", 1)[1] for t in _cache_kwargs(args, "1_bf:full-state")[
        "extra_output_tables"]] == ["port_visits_state_sfx_1_bf_fs"]
    with (
        patch.object(mod.dit_docker, "run", return_value=0),
        patch.object(mod.dit_bq, "derived_source_into_experiment") as derive,
    ):
        mod.execute_variant(args, "sfx", variant=_variant("1_bf:full-state"))
    derive.assert_not_called()


def test_a_compared_variant_creates_its_view_after_its_jobs() -> None:
    args = _args(*PR184)
    order = []
    with (
        patch.object(mod.dit_docker, "run",
                     side_effect=lambda image, argv, **k: order.append("job") or 0),
        patch.object(mod.dit_bq, "derived_source_into_experiment",
                     side_effect=lambda source, **k: order.append(("view", source, k))
                     or "v"),
    ):
        mod.execute_variant(args, "sfx", variant=_variant("2_bfd:incremental"))
    *jobs, (_, source, kwargs) = order
    assert jobs == ["job"] * 4
    assert source.endswith("port_visits_state_sfx_2_bfd_inc")
    assert (kwargs["role"], kwargs["where_clause"]) == (
        "state_20201231", "as_of_date = '2020-12-31'")
    # The view it creates is the one its record lists.
    assert mod.dit_bq.derived_source_fqn(
        source, experiment_id=kwargs["experiment_id"], role=kwargs["role"],
        project=kwargs["project"],
    ) == mod._state_view(args, "sfx", _variant("2_bfd:incremental"))


def test_a_failed_job_creates_no_view() -> None:
    args = _args(*PR184)
    with (
        patch.object(mod.dit_docker, "run", return_value=1),
        patch.object(mod.dit_bq, "derived_source_into_experiment") as derive,
        pytest.raises(SystemExit),
    ):
        mod.execute_variant(args, "sfx", variant=_variant("1_bf:incremental"))
    derive.assert_not_called()


# --------------------------------------------------------------------------
# the state comparison
# --------------------------------------------------------------------------

def test_state_is_compared_among_head_variants_through_views_of_the_last_day() -> None:
    """In a run the variants created their views (``execute_variant``), so the
    comparison names them and creates nothing."""
    args = _args(*PR184, "--compare", "reference")
    compared = []
    with (
        patch.object(mod.dit_bq, "derived_source_into_experiment") as derive,
        patch.object(mod.dit_compare, "compare_tables",
                     side_effect=lambda a, b, **k: compared.append((a, b, k["keys"])) or 0),
    ):
        verdicts = mod.compare_state(args, "sfx")

    derive.assert_not_called()
    assert verdicts == {
        ("1_bf:full-state", "1_bf:incremental"): "IDENTICAL",
        ("1_bf:full-state", "2_bfd:incremental"): "IDENTICAL",
        ("1_bf:full-state", "7_bfdrerun:incremental"): "IDENTICAL",
    }
    view = "world-fishing-827.tech_great_expectations.dit_exp_pin01_state_20201231_" \
           "port_visits_state_sfx_"
    assert [(a.removeprefix(view), b.removeprefix(view)) for a, b, _ in compared] == [
        ("1_bf_fs", "1_bf_inc"), ("1_bf_fs", "2_bfd_inc"), ("1_bf_fs", "7_bfdrerun_inc")]
    assert {keys for *_, keys in compared} == {mod.STATE_COMPARE_KEYS}


def test_a_compare_only_run_creates_the_missing_views_outside_any_record(output_expiry) -> None:
    """``--skip-pipelines`` compares an earlier run's tables: the views are
    created if missing, with the derived-view helper's own expiry, and no
    output expiry is set."""
    args = _args(*PR184, "--skip-pipelines", "--suffix", "sfx")
    views = []
    with (
        patch.object(mod.dit_bq, "derived_source_into_experiment",
                     side_effect=lambda source, **k: views.append((source, k)) or f"v.{source}"),
        patch.object(mod.dit_compare, "compare_tables", return_value=0) as compare,
    ):
        mod.compare_state(args, "sfx")

    assert [s.rsplit(".", 1)[1] for s, _ in views] == [
        "port_visits_state_sfx_1_bf_fs", "port_visits_state_sfx_1_bf_inc",
        "port_visits_state_sfx_2_bfd_inc", "port_visits_state_sfx_7_bfdrerun_inc"]
    assert {(k["role"], k["where_clause"]) for _, k in views} == {
        ("state_20201231", "as_of_date = '2020-12-31'")}
    assert all("expiration_days" not in k for _, k in views)
    assert all(call.args[0].startswith("v.") for call in compare.call_args_list)
    assert output_expiry == []


def test_no_state_comparison_without_two_writers() -> None:
    with patch.object(mod.dit_bq, "derived_source_into_experiment") as derive:
        assert mod.compare_state(_args(), "sfx") == {}
    derive.assert_not_called()


@pytest.mark.parametrize(("rc", "verdict"), [(0, "IDENTICAL"), (1, "DIFFERENT"), (2, "ERROR"),
                                             (127, "ERROR")])
def test_verdict_of_a_comparison(rc, verdict) -> None:
    assert mod.verdict_of(rc) == verdict


def test_a_state_error_after_identical_visits_is_not_a_pipeline_finding() -> None:
    lines = mod.summarize_comparisons(
        visits_pairs=5, visits_rc=0, end="2020-12-31",
        state={("1_bf:full-state", "1_bf:incremental"): "IDENTICAL",
               ("1_bf:full-state", "2_bfd:incremental"): "ERROR"},
    )
    text = "\n".join(lines)
    assert "visits (5 pair(s)): IDENTICAL" in text
    assert "state of 2020-12-31 (2 pair(s)): 1 IDENTICAL, 1 ERROR" in text
    assert "1_bf:full-state vs 2_bfd:incremental: ERROR" in text
    assert "a DIT/table-check matter, not a pipeline finding" in text
    assert "open_visits" in text and "float" in text


def test_the_summary_keeps_visits_and_state_apart() -> None:
    clean = mod.summarize_comparisons(
        visits_pairs=5, visits_rc=0, end="2020-12-31",
        state={("a", "b"): "IDENTICAL"},
    )
    assert not any("caveat" in line for line in clean)
    differing = "\n".join(mod.summarize_comparisons(
        visits_pairs=5, visits_rc=1, end="2020-12-31", state={("a", "b"): "DIFFERENT"},
    ))
    assert "visits (5 pair(s)): NOT IDENTICAL" in differing
    assert "1 DIFFERENT" in differing and "state caveat" in differing
    assert "FAILED TO RUN" not in differing


def test_a_state_difference_fails_the_run_and_is_named_as_state(caplog) -> None:
    """main() with every boundary patched; visits identical, one state pair errors."""
    def compare(a, b, **kwargs):
        return 2 if "port_visits_state_" in a and "2_bfd_inc" in b else 0

    with (
        patch.object(dit_workflow, "resolve_pipeline_commit", return_value=("cd3f9b0", True)),
        patch.object(dit_workflow, "snapshot_parent", return_value=None),
        patch.object(dit_workflow, "dit_commit", return_value="ditsha0"),
        patch.object(dit_workflow, "resolve_worker_image_to_digest", side_effect=lambda i: i),
        patch.object(mod, "resolve_worker_image_to_digest", side_effect=lambda i: i),
        patch.object(mod.dit_workflow, "run_with_cache",
                     side_effect=lambda f, **k: k["output_fqn"]),
        patch.object(mod.dit_bq, "nonempty_tables", return_value=[]),
        patch.object(mod.dit_bq, "derived_source_into_experiment",
                     side_effect=lambda source, **k: f"v.{source}"),
        patch.object(mod.dit_compare, "compare_tables", side_effect=compare),
        caplog.at_level("INFO"),
    ):
        rc = mod.main([*PR184, "--compare", "reference", "--experiment-id", "pr184"])

    assert rc == 1
    assert "compare state 1_bf:full-state vs 2_bfd:incremental -> ERROR (rc=2)" in caplog.text
    assert "visits (5 pair(s)): IDENTICAL" in caplog.text
    assert "a DIT/table-check matter, not a pipeline finding" in caplog.text


# --------------------------------------------------------------------------
# the planned PR #184 test, end to end without a cloud call
# --------------------------------------------------------------------------

def test_the_dry_run_lists_every_job_and_creates_nothing(caplog) -> None:
    caplog.set_level("INFO")
    with (
        patch.object(mod, "resolve_run_context") as ctx,
        patch.object(mod.dit_docker, "run") as docker,
        patch.object(mod.dit_bq, "require_empty_tables") as empty,
        patch.object(mod.dit_bq, "pin_source_into_experiment") as pin,
        patch.object(mod.dit_compare, "compare_tables") as compare,
    ):
        assert mod.main([*PR184, "--compare", "reference", "--dry-run",
                         "--experiment-id", "pr184"]) == 0
    for mock in (ctx, docker, empty, pin, compare):
        mock.assert_not_called()
    text = caplog.text
    assert "6 variant(s), 16 pipeline job(s) (one of them --thin-once)" in text
    assert "dit-anchorages-pipeline-thin-pr184-input-1-1" in text
    assert "7/7 [2020-12-31, 2020-12-31] dit-anchorages-pipeline-visits-pr184-7-bfdrerun-inc-7-7"\
           "; reads the state of 2020-12-30" in text
    assert "compare 1_bf:full@base vs 7_bfdrerun:incremental on visit_id" in text
    assert "compare state 1_bf:full-state vs 2_bfd:incremental" in text


def test_the_pr_184_run_in_order(caplog) -> None:
    """main() with every boundary patched: what runs, on which image, in which order."""
    docker, order = [], []

    def run_with_cache(fn, **kwargs):
        order.append(kwargs["log_label"])
        fn(**kwargs["execute_kwargs"])
        return kwargs["output_fqn"]

    with (
        patch.object(dit_workflow, "resolve_pipeline_commit", return_value=("cd3f9b0", True)),
        patch.object(dit_workflow, "snapshot_parent", return_value=None),
        patch.object(dit_workflow, "dit_commit", return_value="ditsha0"),
        patch.object(dit_workflow, "resolve_worker_image_to_digest", side_effect=lambda i: i),
        patch.object(mod, "resolve_worker_image_to_digest", side_effect=lambda i: i),
        patch.object(mod.dit_workflow, "run_with_cache", side_effect=run_with_cache),
        patch.object(mod.dit_docker, "run",
                     side_effect=lambda image, argv, **k: docker.append((image, argv)) or 0),
        patch.object(mod.dit_bq, "nonempty_tables", return_value=[]),
        patch.object(mod.dit_bq, "derived_source_into_experiment",
                     side_effect=lambda source, **k: f"v.{source}"),
        patch.object(mod.dit_compare, "compare_tables", return_value=0) as compare,
    ):
        rc = mod.main([*PR184, "--compare", "reference", "--experiment-id", "pr184"])

    assert rc == 0
    assert order == [
        "thin_port_messages (--thin-once)", "1_bf:full@base", "1_bf", "1_bf:full-state",
        "1_bf:incremental", "2_bfd:incremental", "7_bfdrerun:incremental"]
    assert len(docker) == 16
    images = [image for image, _ in docker]
    assert images[1] == BASE and set(images[:1] + images[2:]) == {HEAD}
    starts = [_flag(argv, "--start-date") for _, argv in docker if argv[0] == "port-visits"
              and _flag(argv, "--job_name").startswith("dit-anchorages-pipeline-visits-pr184-7")]
    assert starts == ["2020-01-01", "2020-12-29", "2020-12-30", "2020-12-31",
                      "2020-12-29", "2020-12-30", "2020-12-31"]
    inputs = {_flag(argv, "--bq-in-port-state-transitions") for _, argv in docker[1:]}
    assert len(inputs) == 1 and inputs.pop().endswith("_input")
    # 5 visits comparisons with the reference, 3 state comparisons.
    assert compare.call_count == 8


# --------------------------------------------------------------------------
# output expiry: one per run record, never on a pinned copy
# --------------------------------------------------------------------------

def _run_main_with_the_real_cache_wrapper(cli: list[str], views: list[str]) -> int:
    """main() with the real ``run_with_cache``; the cache table, docker,
    BigQuery and the comparison are patched. ``views`` collects the views
    created."""
    def derive(source, **kwargs):
        name = mod.dit_bq.derived_source_fqn(
            source, experiment_id=kwargs["experiment_id"], role=kwargs["role"],
            project=kwargs["project"])
        views.append(name)
        return name

    with (
        patch.object(dit_workflow, "resolve_pipeline_commit", return_value=("cd3f9b0", True)),
        patch.object(dit_workflow, "snapshot_parent", return_value=None),
        patch.object(dit_workflow, "dit_commit", return_value="ditsha0"),
        patch.object(dit_workflow, "resolve_worker_image_to_digest", side_effect=lambda i: i),
        patch.object(mod, "resolve_worker_image_to_digest", side_effect=lambda i: i),
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2027, 1, 1, tzinfo=timezone.utc)),
        patch.object(dit_workflow, "write_cache"),
        patch.object(mod.dit_docker, "run", return_value=0),
        patch.object(mod.dit_bq, "nonempty_tables", return_value=[]),
        patch.object(mod.dit_bq, "pin_source_into_experiment",
                     return_value="world-fishing-827.tech_great_expectations.pinned_copy"),
        patch.object(mod.dit_bq, "derived_source_into_experiment", side_effect=derive),
        patch.object(mod.dit_compare, "compare_tables", return_value=0),
    ):
        return mod.main([*_COHORT_2020, *cli])


def test_every_output_of_the_pr_184_run_expires_with_its_record(output_expiry) -> None:
    """One expiry per run record, over all its outputs: the ``--thin-once`` table
    alone; each variant's visits table, plus, where the state is compared, its
    state table and its view of the last day. ``--output-expiration-days``
    reaches every record, the ``--thin-once`` job's included."""
    views: list[str] = []
    assert _run_main_with_the_real_cache_wrapper(
        [*PR184, "--experiment-id", "pr184", "--output-expiration-days", "4"], views) == 0

    assert {days for _, days in output_expiry} == {4}
    names = [tuple(fqn.rsplit(".", 1)[1] for fqn in fqns) for fqns, _ in output_expiry]
    (thin_once,), *records = names
    suffix = thin_once.removeprefix("port_events_").removesuffix("_input")
    state = f"dit_exp_pr184_state_20201231_port_visits_state_{suffix}_"
    assert records == [
        (f"port_visits_{suffix}_1_bf_base",),
        (f"port_visits_{suffix}_1_bf",),
        *[(f"port_visits_{suffix}_{tag}", f"port_visits_state_{suffix}_{tag}", f"{state}{tag}")
          for tag in ("1_bf_fs", "1_bf_inc", "2_bfd_inc", "7_bfdrerun_inc")],
    ]
    # The views the variants created are the ones their records expire.
    assert sorted(views) == sorted(fqns[2] for fqns, _ in output_expiry[3:])
    assert all(fqn.startswith("world-fishing-827.tech_great_expectations.")
               for fqns, _ in output_expiry for fqn in fqns)


def test_a_pinned_copy_never_gets_the_output_expiry(output_expiry) -> None:
    """A variant run pins ``--thinned-message-table`` by copy; the copy keeps its
    own ``--pin-expiration-days`` and is in no record."""
    views: list[str] = []
    cli = ["--steps", "port_visits", "--thinned-message-table", "p.d.raw_port_events",
           "--modes", "1_bf,1_bf:full-state,1_bf:incremental", *IMAGES[:4],
           "--experiment-id", "pr184"]
    assert _run_main_with_the_real_cache_wrapper(cli, views) == 0

    expired = [fqn for fqns, _ in output_expiry for fqn in fqns]
    assert len(output_expiry) == 3 and len(views) == 2
    assert "world-fishing-827.tech_great_expectations.pinned_copy" not in expired
    assert all(days is None for _, days in output_expiry)
