"""The vCPU budget of a run (owner decision, 2026-12-10).

A worker cap bounds one Dataflow job; the budget bounds the vCPUs all of a
run's Dataflow jobs may use at once (``--vcpu-budget``, else
``DIT_VCPU_BUDGET``, else 400). These tests pin:

* the pure helpers in ``dit.workflow``: the machine-type parser, the per-job
  cap a budget allows, the budget's resolution, the cap's precedence with the
  budget, the plans and their log lines and warnings;
* pipe-segment's mode equivalence, whose cap is derived from the budget: 25
  workers per job for the default run, 100 with ``--no-parallel``; an
  explicit ``--max-num-workers`` and the ceiling env var keep their place;
* every other Dataflow workflow, where the budget is a ceiling only: their
  default runs keep their caps (the emitted options are pinned in
  ``tests/test_max_num_workers.py`` and ``tests/test_worker_ips_and_sizing.py``,
  which pass unchanged), and only a run whose jobs at once would exceed the
  budget gets a lower cap;
* ``cross_version_ais.py``, which shares the budget among the bindings that
  run at once;
* that the budget never enters a cache key.

``tests/conftest.py`` clears ``DIT_VCPU_BUDGET`` and the ceiling for every
test. No docker, BigQuery or Dataflow calls.
"""

from __future__ import annotations

import argparse
import io
import logging
from datetime import date
from unittest.mock import MagicMock, patch

import pytest

from dit import workflow as dit_workflow
from dit.workflow import (
    BUDGET_FROM_CLI,
    BUDGET_FROM_DEFAULT,
    BUDGET_FROM_ENV,
    CAP_FROM_BUDGET,
    CAP_FROM_CEILING,
    CAP_FROM_CLI,
    CAP_FROM_DEFAULT,
    DEFAULT_VCPU_BUDGET,
    MAX_NUM_WORKERS_CEILING_ENV,
    VCPU_BUDGET_ENV,
    VcpuBudget,
    WorkerCap,
    budget_worker_cap,
    describe_vcpu_budget,
    machine_vcpus,
    resolve_max_num_workers,
    resolve_vcpu_budget,
    vcpu_budget_warning,
    worker_cap_from_budget,
    worker_cap_within_budget,
)
from workflows.encounters import ais as encounters_ais
from workflows.encounters import vms as encounters_vms
from workflows.pipe_gaps import mode_equivalence as gaps_modes
from workflows.pipe_gaps import outage_recovery as gaps_outage
from workflows.pipe_segment import ais as segment_modes
from workflows.pipe_segment import identity_match_key as imk
from workflows.port_visits import ais as port_visits
from workflows.port_visits import cross_version_ais as cross_version

SEGMENT_ARGV = ["--experiment-id", "exp", "--binding", "before=v5.0.3",
                "--date-range", "2020-01-01,2020-01-01"]
V503 = "gcr.io/world-fishing-827/dit/pipe-segment:v5.0.3-f4d39fe-temp-dataset-82b7f0a8"
NEWER = "gcr.io/world-fishing-827/dit/pipe-segment:v5.1.0-4ddde03-temp-dataset-1d2c3b4a"


# --------------------------------------------------------------------------
# the machine-type parser
# --------------------------------------------------------------------------

@pytest.mark.parametrize("machine, vcpus", [
    ("e2-standard-4", 4),        # pipe-segment's (production's segment task)
    ("e2-highmem-2", 2),         # pipe-gaps' backfill sizing
    ("e2-highmem-4", 4),         # encounters'
    ("e2-custom-4-10752", 4),    # port visits' step 2
    ("e2-custom-4-10496", 4),    # port visits' step 1
    ("e2-custom-2-3072", 2),     # pipe-gaps' daily sizing
    ("n2-standard-8", 8),
    ("n2-highcpu-16", 16),
    ("n1-standard-1", 1),
    ("e2-standard-16", 16),
    ("c3-standard-4-lssd", 4),   # a suffix after the count
    ("custom-2-12288", 2),       # an N1 custom type, no series
    ("n2-custom-8-65536-ext", 8),
    (" e2-standard-4 ", 4),
])
def test_machine_vcpus_reads_the_count_from_the_name(machine, vcpus):
    assert machine_vcpus(machine) == vcpus


@pytest.mark.parametrize("machine", [
    "e2-medium", "e2-micro", "e2-small",   # shared core: no count in the name
    "e2-custom-medium-4096",               # a custom shared-core type
    "a2-highgpu-1g",                       # the number is the GPUs
    "e2-standard-0", "standard-4", "e2-standard", "", None,
])
def test_machine_vcpus_refuses_a_name_without_a_count(machine):
    with pytest.raises(ValueError, match="cannot be read from its name"):
        machine_vcpus(machine)


def test_machine_vcpus_names_the_type_in_its_error():
    with pytest.raises(ValueError, match="machine type 'e2-medium'"):
        machine_vcpus("e2-medium")
    with pytest.raises(ValueError, match="no machine type"):
        machine_vcpus(None)


# --------------------------------------------------------------------------
# the per-job cap a budget allows, and the budget itself
# --------------------------------------------------------------------------

@pytest.mark.parametrize("budget, jobs, vcpus, cap", [
    (400, 4, 4, 25),    # pipe-segment's default run
    (400, 1, 4, 100),   # pipe-segment with --no-parallel
    (400, 6, 4, 16),    # the PR #227 test with the base
    (400, 3, 4, 33),    # encounters --parallel, three modes
    (400, 4, 2, 50),    # pipe-gaps --parallel with mutate_recover
    (400, 30, 4, 3),    # port visits, 30 day slices in flight
    (10, 4, 4, 1),      # too small for one worker per job: still one
])
def test_budget_worker_cap(budget, jobs, vcpus, cap):
    assert budget_worker_cap(budget, jobs_at_once=jobs, vcpus_per_worker=vcpus) == cap


def test_budget_worker_cap_needs_a_job_and_a_vcpu():
    with pytest.raises(ValueError):
        budget_worker_cap(400, jobs_at_once=0, vcpus_per_worker=4)
    with pytest.raises(ValueError):
        budget_worker_cap(400, jobs_at_once=1, vcpus_per_worker=0)


@pytest.mark.parametrize("cli, env, expected", [
    (None, None, (DEFAULT_VCPU_BUDGET, BUDGET_FROM_DEFAULT)),
    (None, "", (DEFAULT_VCPU_BUDGET, BUDGET_FROM_DEFAULT)),
    (None, "800", (800, BUDGET_FROM_ENV)),
    (200, "800", (200, BUDGET_FROM_CLI)),   # the flag wins over the env var
    (200, None, (200, BUDGET_FROM_CLI)),
])
def test_resolve_vcpu_budget(cli, env, expected):
    environ = {} if env is None else {VCPU_BUDGET_ENV: env}
    assert resolve_vcpu_budget(cli, environ) == expected
    assert DEFAULT_VCPU_BUDGET == 400


@pytest.mark.parametrize("env", ["0", "-4", "many", "1.5"])
def test_the_env_var_is_validated_like_the_flag(env):
    with pytest.raises(SystemExit, match=VCPU_BUDGET_ENV):
        resolve_vcpu_budget(None, {VCPU_BUDGET_ENV: env})


def test_the_flag_parses_to_none_when_absent_and_is_validated():
    parser = argparse.ArgumentParser()
    dit_workflow.add_vcpu_budget_arg(parser, help_detail="Here X.")
    assert parser.parse_args([]).vcpu_budget is None
    assert parser.parse_args(["--vcpu-budget", "300"]).vcpu_budget == 300
    with pytest.raises(SystemExit, match="--vcpu-budget must be >= 1"):
        parser.parse_args(["--vcpu-budget", "0"])
    text = parser.format_help()
    for needle in (VCPU_BUDGET_ENV, "400", "03:00", "--max-num-workers", "cache key",
                   "Here X."):
        assert needle in " ".join(text.split()), needle


def test_the_cap_flag_can_state_a_derived_default():
    parser = argparse.ArgumentParser()
    dit_workflow.add_max_num_workers_arg(parser, default=None, default_text="Default: derived.")
    text = " ".join(parser.format_help().split())
    assert "Default: derived." in text and "Default: unset" not in text
    plain = argparse.ArgumentParser()
    dit_workflow.add_max_num_workers_arg(plain, default=4)
    assert "what the run's --vcpu-budget allows per job" in " ".join(plain.format_help().split())


# --------------------------------------------------------------------------
# precedence: the budget is a second ceiling; the flag wins
# --------------------------------------------------------------------------

@pytest.mark.parametrize("cli, ceiling, default, budget, workers, source", [
    (None, None, 50, 33, 33, CAP_FROM_BUDGET),     # lowers a default
    (None, None, 50, 100, 50, CAP_FROM_DEFAULT),   # never raises one
    (None, None, 50, 50, 50, CAP_FROM_DEFAULT),    # a tie keeps the default
    (None, 20, 50, 33, 20, CAP_FROM_CEILING),      # the lower limit wins
    (None, 33, 50, 33, 33, CAP_FROM_CEILING),      # a tie: the ceiling first
    (None, None, None, 25, 25, CAP_FROM_BUDGET),   # no default: the budget is the cap
    (None, 30, None, 25, 25, CAP_FROM_BUDGET),
    (None, 10, None, 25, 10, CAP_FROM_CEILING),
    (7, 2, 50, 1, 7, CAP_FROM_CLI),                # the flag wins over both
    (70, None, None, 25, 70, CAP_FROM_CLI),        # even above the budget
    (None, None, 4, None, 4, CAP_FROM_DEFAULT),    # no budget: as before
])
def test_resolver_precedence_with_the_budget(cli, ceiling, default, budget, workers, source):
    assert resolve_max_num_workers(cli, ceiling, default, budget) == WorkerCap(workers, source)


# --------------------------------------------------------------------------
# the plans
# --------------------------------------------------------------------------

def test_a_cap_from_the_budget():
    plan = worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=4,
                                  machine_type="e2-standard-4", environ={})
    assert plan == VcpuBudget(400, BUDGET_FROM_DEFAULT, 4, 4, 25, WorkerCap(25, CAP_FROM_BUDGET))
    assert plan.peak_vcpus == 400
    assert vcpu_budget_warning(plan) is None


def test_a_cap_from_the_budget_with_no_dataflow_job_counts_one():
    plan = worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=0,
                                  machine_type="e2-standard-4", environ={})
    assert plan.cap == WorkerCap(100, CAP_FROM_BUDGET)
    assert plan.jobs_at_once == 0 and plan.peak_vcpus is None
    assert describe_vcpu_budget(plan).endswith("no Dataflow job, so it does not apply")
    assert vcpu_budget_warning(plan) is None


def test_a_cap_from_the_budget_keeps_the_flag_and_the_ceiling():
    cli = worker_cap_from_budget(70, vcpu_budget=None, jobs_at_once=4,
                                 machine_type="e2-standard-4", environ={})
    assert cli.cap == WorkerCap(70, CAP_FROM_CLI)
    ceiling = worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=4,
                                     machine_type="e2-standard-4",
                                     environ={MAX_NUM_WORKERS_CEILING_ENV: "10"})
    assert ceiling.cap == WorkerCap(10, CAP_FROM_CEILING)


def test_a_cap_from_the_budget_refuses_an_unreadable_machine_type_without_the_flag():
    with pytest.raises(SystemExit) as exc:
        worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=4,
                               machine_type="e2-medium", environ={})
    assert "e2-medium" in str(exc.value) and "--max-num-workers" in str(exc.value)
    plan = worker_cap_from_budget(6, vcpu_budget=None, jobs_at_once=4,
                                  machine_type="e2-medium", environ={})
    assert plan.cap == WorkerCap(6, CAP_FROM_CLI)
    assert plan.vcpus_per_worker is None and plan.budget_cap is None
    assert "not checked" in vcpu_budget_warning(plan)


def test_a_cap_within_the_budget_only_lowers():
    lowered = worker_cap_within_budget(None, default=50, vcpu_budget=None, jobs_at_once=3,
                                       machine_types=["e2-highmem-4"] * 2, environ={})
    assert lowered.cap == WorkerCap(33, CAP_FROM_BUDGET) and lowered.peak_vcpus == 396
    kept = worker_cap_within_budget(None, default=4, vcpu_budget=None, jobs_at_once=1,
                                    machine_types=["e2-custom-4-10752"], environ={})
    assert kept.cap == WorkerCap(4, CAP_FROM_DEFAULT) and kept.budget_cap == 100


def test_a_cap_within_the_budget_takes_the_largest_machine_type():
    plan = worker_cap_within_budget(None, default=50, vcpu_budget=None, jobs_at_once=1,
                                    machine_types=["e2-highmem-2", "e2-standard-16"],
                                    environ={})
    assert plan.vcpus_per_worker == 16 and plan.cap == WorkerCap(25, CAP_FROM_BUDGET)


def test_a_cap_within_the_budget_without_a_dataflow_job_is_unchanged():
    plan = worker_cap_within_budget(None, default=50, vcpu_budget=1, jobs_at_once=0,
                                    machine_types=["e2-highmem-4"], environ={})
    assert plan.cap == WorkerCap(50, CAP_FROM_DEFAULT)
    assert plan.budget_cap is None and vcpu_budget_warning(plan) is None


def test_a_cap_within_the_budget_with_an_unreadable_machine_type_is_unchanged_and_warns():
    plan = worker_cap_within_budget(None, default=50, vcpu_budget=None, jobs_at_once=3,
                                    machine_types=["e2-highmem-4", "e2-medium"], environ={})
    assert plan.cap == WorkerCap(50, CAP_FROM_DEFAULT)
    warning = vcpu_budget_warning(plan)
    assert warning.startswith("vCPU budget: not checked") and "e2-medium" in warning


def test_a_lifted_budget_is_worked_out_but_not_applied():
    """``lifted_by`` (port visits' --allow-many-workers): the budget's per-job
    cap is recorded, the cap is the default lowered by the ceiling only, and
    the warning names the workers and vCPUs in flight."""
    plan = worker_cap_within_budget(None, default=50, vcpu_budget=200, jobs_at_once=3,
                                    machine_types=["e2-standard-4"], environ={},
                                    lifted_by="--lift")
    assert plan.budget_cap == 16 and plan.lifted_by == "--lift"
    assert plan.cap == WorkerCap(50, CAP_FROM_DEFAULT) and plan.peak_vcpus == 600
    assert vcpu_budget_warning(plan) == (
        "vCPU budget lifted by --lift: 3 Dataflow job(s) at once x 50 worker(s) = up to 150 "
        "workers, x 4 vCPU = up to 600 vCPU at once, above the budget of 200, which would "
        "allow 16 worker(s) per job. world-fishing-827 shares its regional CPU quota with "
        "production."
    )
    assert "allow 16 worker(s) per job, not applied (--lift lifts the budget)" in (
        describe_vcpu_budget(plan))
    ceiling = worker_cap_within_budget(None, default=50, vcpu_budget=200, jobs_at_once=3,
                                       machine_types=["e2-standard-4"],
                                       environ={"DIT_MAX_NUM_WORKERS_CEILING": "10"},
                                       lifted_by="--lift")
    assert ceiling.cap == WorkerCap(10, CAP_FROM_CEILING)
    assert vcpu_budget_warning(ceiling) is None  # 3 x 10 x 4 = 120
    # Without lifted_by the same call is lowered, as before.
    lowered = worker_cap_within_budget(None, default=50, vcpu_budget=200, jobs_at_once=3,
                                       machine_types=["e2-standard-4"], environ={})
    assert lowered.cap == WorkerCap(16, CAP_FROM_BUDGET) and lowered.lifted_by is None
    assert "not applied" not in describe_vcpu_budget(lowered)


def test_an_explicit_cap_above_the_budget_warns_and_is_kept():
    plan = worker_cap_within_budget(100, default=50, vcpu_budget=None, jobs_at_once=3,
                                    machine_types=["e2-highmem-4"], environ={})
    assert plan.cap == WorkerCap(100, CAP_FROM_CLI)
    warning = vcpu_budget_warning(plan)
    assert ("3 Dataflow job(s) at once x 100 worker(s) x 4 vCPU = up to 1200 vCPU, above "
            "the budget of 400 (an explicit --max-num-workers 100 wins over the budget)"
            in warning)
    assert "--vcpu-budget" in warning


def test_a_budget_too_small_for_one_worker_per_job_warns():
    plan = worker_cap_within_budget(None, default=50, vcpu_budget=10, jobs_at_once=4,
                                    machine_types=["e2-highmem-4"], environ={})
    assert plan.cap == WorkerCap(1, CAP_FROM_BUDGET)
    assert "even one worker per job exceeds it" in vcpu_budget_warning(plan)


def test_the_budget_line_and_its_log(caplog):
    plan = worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=4,
                                  machine_type="e2-standard-4", environ={})
    assert describe_vcpu_budget(plan) == (
        "vCPU budget: 400 (default); 4 Dataflow job(s) at once x 4 vCPU per worker allow "
        "25 worker(s) per job; worker cap 25 (budget): up to 400 vCPU at once")
    over = worker_cap_within_budget(30, default=50, vcpu_budget=None, jobs_at_once=4,
                                    machine_types=["e2-highmem-4"], environ={})
    caplog.set_level(logging.INFO, logger="dit.workflow")
    dit_workflow.log_vcpu_budget({"segment": plan, "segment_identity": over})
    assert caplog.messages[0].startswith("segment: vCPU budget: 400 (default)")
    assert caplog.messages[1].startswith("segment_identity: vCPU budget: 400")
    assert caplog.messages[2].startswith("segment_identity: vCPU budget exceeded")
    assert [r.levelname for r in caplog.records] == ["INFO", "INFO", "WARNING"]


# --------------------------------------------------------------------------
# pipe-segment's mode equivalence: the cap comes from the budget
# --------------------------------------------------------------------------

@pytest.mark.parametrize("cli, env, workers, source", [
    ([], {}, 25, CAP_FROM_BUDGET),                                   # the default run
    (["--no-parallel"], {}, 100, CAP_FROM_BUDGET),
    (["--vcpu-budget", "200"], {}, 12, CAP_FROM_BUDGET),
    ([], {VCPU_BUDGET_ENV: "800"}, 50, CAP_FROM_BUDGET),
    (["--vcpu-budget", "200"], {VCPU_BUDGET_ENV: "800"}, 12, CAP_FROM_BUDGET),
    ([], {MAX_NUM_WORKERS_CEILING_ENV: "10"}, 10, CAP_FROM_CEILING),
    ([], {MAX_NUM_WORKERS_CEILING_ENV: "1000"}, 25, CAP_FROM_BUDGET),
    (["--max-num-workers", "6"], {}, 6, CAP_FROM_CLI),
    (["--max-num-workers", "60"], {MAX_NUM_WORKERS_CEILING_ENV: "10"}, 60, CAP_FROM_CLI),
    (["--modes", "1_bf"], {}, 100, CAP_FROM_BUDGET),                 # one variant
    (["--worker-machine-type", "e2-standard-8"], {}, 12, CAP_FROM_BUDGET),
])
def test_pipe_segment_derives_its_cap_from_the_budget(cli, env, workers, source, monkeypatch):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    args = segment_modes.parse_args(cli)
    assert args.worker_cap == WorkerCap(workers, source)
    assert args.max_num_workers == workers
    assert args.vcpu_budget == args.vcpu_budget_plan.budget


def test_pipe_segment_shares_the_budget_among_the_variants_with_a_dataflow_job():
    """The PR #227 test with the base: six variants side by side, 16 workers
    each, 384 vCPU. With --direct-runner-max-days covering 4_daily's one-day
    jobs, that variant holds no Dataflow job: five share the budget."""
    modes = ("1_bf:full-history@base,1_bf:full-history,2_bfd:full-history,"
             "2_bfd:incremental,3_bftruncate:incremental,4_daily:incremental")
    args = segment_modes.parse_args(["--modes", modes, "--base-image", V503,
                                     "--image-tag", NEWER, "--worker-image", NEWER])
    assert args.vcpu_budget_plan.jobs_at_once == 6
    assert args.worker_cap == WorkerCap(16, CAP_FROM_BUDGET)
    assert args.vcpu_budget_plan.peak_vcpus == 384
    local = segment_modes.parse_args([
        "--modes", "1_bf:full-history,1_bf,4_daily", "--start", "2026-06-01",
        "--end", "2026-06-03", "--tail-days", "1", "--direct-runner-max-days", "1",
    ])
    assert local.vcpu_budget_plan.jobs_at_once == 2
    assert local.worker_cap == WorkerCap(50, CAP_FROM_BUDGET)


def test_pipe_segment_refuses_a_machine_type_without_a_count_unless_the_cap_is_given():
    with pytest.raises(SystemExit, match="--max-num-workers N"):
        segment_modes.parse_args(["--worker-machine-type", "e2-medium"])
    args = segment_modes.parse_args(["--worker-machine-type", "e2-medium",
                                     "--max-num-workers", "4"])
    assert args.worker_cap == WorkerCap(4, CAP_FROM_CLI)
    warnings = segment_modes.plan_warnings(args, segment_modes._plans(args))
    assert any(w.startswith("vCPU budget: not checked") for w in warnings)


def test_a_cap_from_the_budget_does_not_refuse_an_unreadable_type_without_a_dataflow_job():
    """No job runs on Dataflow: no budget cap is derived (the cap is the
    ceiling, else unset), and a warning says why."""
    plan = worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=0,
                                  machine_type="e2-medium", environ={})
    assert plan.cap == WorkerCap(None, CAP_FROM_DEFAULT)
    assert plan.budget_cap is None and plan.vcpus_per_worker is None
    warning = vcpu_budget_warning(plan)
    assert warning.startswith("vCPU budget: not applied: ")
    assert "e2-medium" in warning and "No job runs on Dataflow" in warning
    ceiling = worker_cap_from_budget(None, vcpu_budget=None, jobs_at_once=0,
                                     machine_type="e2-medium",
                                     environ={MAX_NUM_WORKERS_CEILING_ENV: "8"})
    assert ceiling.cap == WorkerCap(8, CAP_FROM_CEILING)


_LOCAL_ONLY = ["--modes", "4_daily", "--start", "2026-06-01", "--end", "2026-06-03",
               "--tail-days", "1", "--direct-runner-max-days", "1"]


@pytest.mark.parametrize("cli", [["--runner", "docker"], _LOCAL_ONLY])
def test_pipe_segment_takes_an_unreadable_type_when_no_job_runs_on_dataflow(cli):
    """--runner docker, or every job on DirectRunner: nothing to refuse; the
    plan warns that the budget was not applied and the cap stays unset."""
    args = segment_modes.parse_args(["--worker-machine-type", "e2-medium", *cli])
    plans = segment_modes._plans(args)
    assert segment_modes.dataflow_jobs_at_once(args, plans) == 0
    assert args.max_num_workers is None
    assert any(w.startswith("vCPU budget: not applied")
               for w in segment_modes.plan_warnings(args, plans))
    assert "each job capped at unset" in segment_modes.describe_peak_workers(args, plans)
    # One job left on Dataflow is refused again.
    with pytest.raises(SystemExit, match="--max-num-workers N"):
        segment_modes.parse_args(["--worker-machine-type", "e2-medium",
                                  "--modes", "1_bf,4_daily", *_LOCAL_ONLY[2:]])


def test_pipe_segment_dry_run_follows_the_same_rule(monkeypatch):
    """--dry-run parses as the real run does: refused with a Dataflow job,
    planned without one."""
    seen = []
    monkeypatch.setattr(segment_modes, "_dry_run",
                        lambda args, repo_dir: seen.append(args) or 0)
    assert segment_modes.main(["--dry-run", "--runner", "docker",
                               "--worker-machine-type", "e2-medium"]) == 0
    assert seen and seen[0].max_num_workers is None
    with pytest.raises(SystemExit, match="--max-num-workers N"):
        segment_modes.main(["--dry-run", "--worker-machine-type", "e2-medium"])


def test_pipe_segment_estimate_counts_at_most_100_vcpu_per_job():
    """A job above 100 vCPU is estimated as if at 100 (ESTIMATE_MAX_VCPUS, the
    largest size measured), so a large cap cannot drive the estimate to the
    fixed 8 minutes and silence the timeout warning."""
    assert segment_modes.ESTIMATE_MAX_VCPUS == 100
    at_100 = segment_modes.estimate_job_minutes("dataflow", 457, 100)
    assert segment_modes.estimate_job_minutes("dataflow", 457, 400) == pytest.approx(at_100)
    assert segment_modes.estimate_job_minutes("dataflow", 457, 4000) == pytest.approx(at_100)
    assert at_100 == pytest.approx(8.0 + 457 * (0.034 + 0.355 * 0.16))
    assert segment_modes.estimate_job_minutes("dataflow", 457, 50) > at_100
    default = segment_modes.parse_args([])
    huge = segment_modes.parse_args(["--max-num-workers", "1000"])
    assert segment_modes.estimate_plan_hours(huge, segment_modes._plans(huge)) == pytest.approx(
        segment_modes.estimate_plan_hours(default, segment_modes._plans(default)))
    # 4_daily alone still warns about the timeout with a huge cap.
    daily = segment_modes.parse_args(["--modes", "4_daily", "--max-num-workers", "1000"])
    assert any("timeout" in w for w in segment_modes.plan_warnings(
        daily, segment_modes._plans(daily)))


def test_pipe_segment_warns_when_an_explicit_cap_exceeds_the_budget():
    args = segment_modes.parse_args(["--max-num-workers", "50"])
    (warning,) = segment_modes.plan_warnings(args, segment_modes._plans(args))
    assert warning.startswith("vCPU budget exceeded: 4 Dataflow job(s) at once x 50 worker(s)")
    assert "up to 800 vCPU, above the budget of 400" in warning


def test_pipe_segment_jobs_get_the_derived_cap():
    args = segment_modes.parse_args(["--experiment-id", "exp"])
    args.run_id, args.commit_sha = "r", "c"
    pinned = imk._PinnedSources(normalized_messages="p.d.n")
    for variant, jobs in segment_modes._plans(args).items():
        argv = segment_modes.segment_argv(args, jobs[0], suffix="s", pinned=pinned)
        assert [t for t in argv if t.startswith("--max_num_workers")] == [
            "--max_num_workers=25"], variant.label


def test_pipe_segment_logs_the_budget_and_the_derived_cap_once(caplog):
    args = segment_modes.parse_args(["--experiment-id", "exp"])
    caplog.set_level(logging.INFO)
    segment_modes._log_configuration(args)
    assert [m for m in caplog.messages if m.startswith("Dataflow worker cap")] == [
        "Dataflow worker cap: every job 25 (budget)"]
    assert [m for m in caplog.messages if m.startswith("vCPU budget")] == [
        "vCPU budget: 400 (default); 4 Dataflow job(s) at once x 4 vCPU per worker allow "
        "25 worker(s) per job; worker cap 25 (budget): up to 400 vCPU at once"]


def test_pipe_segment_estimate_scales_part_of_the_per_day_cost_with_the_jobs_vcpus():
    """8 minutes per job, 0.034 minutes per day that do not scale, and 0.355
    minutes per day at 16 vCPU that scale with 16 / job vCPUs; DirectRunner
    takes both per-day parts at the reference."""
    assert segment_modes.ESTIMATE_REFERENCE_VCPUS == 16
    assert (segment_modes.ESTIMATE_DATAFLOW_JOB_MINUTES,
            segment_modes.ESTIMATE_UNSCALED_MINUTES_PER_DAY,
            segment_modes.ESTIMATE_SCALED_MINUTES_PER_DAY) == (8.0, 0.034, 0.355)
    at_16 = segment_modes.estimate_job_minutes("dataflow", 30)
    assert at_16 == pytest.approx(8.0 + 30 * (0.034 + 0.355))
    assert segment_modes.estimate_job_minutes("dataflow", 30, 16) == pytest.approx(at_16)
    assert segment_modes.estimate_job_minutes("dataflow", 30, 100) == pytest.approx(
        8.0 + 30 * (0.034 + 0.355 * 0.16))
    assert segment_modes.estimate_job_minutes("docker", 1, 100) == pytest.approx(
        1.5 + 0.034 + 0.355)


#: The Dataflow jobs of the two runs the estimate is fitted to (Cloud Build,
#: 2026-12-10, default modes on the staging datalake's 457-day default window,
#: e2-standard-4): (days, vCPU per job, measured minutes). 71f1a1fb with 6
#: workers per job, e0f88d27 with 25. The 454-day job is 2_bfd's backfill.
MEASURED_JOBS = [
    (457, 24, 129.2), (457, 24, 134.3), (454, 24, 131.6), (457, 24, 131.0),
    (457, 100, 44.9), (457, 100, 50.9), (454, 100, 51.7), (457, 100, 50.4),
    *[(1, 24, m) for m in (7.8, 8.1, 7.7, 7.9, 7.8, 8.7)],
    *[(1, 100, m) for m in (8.2, 8.1, 7.9, 10.5, 8.3, 7.7)],
]


@pytest.mark.parametrize("days, vcpus, measured", MEASURED_JOBS)
def test_pipe_segment_estimate_reproduces_the_measured_jobs(days, vcpus, measured):
    """Every measured job within 5 minutes (backfills) or 2.5 (one-day jobs)."""
    estimate = segment_modes.estimate_job_minutes("dataflow", days, vcpus)
    assert abs(estimate - measured) <= (5.0 if days > 1 else 2.5), (estimate, measured)


@pytest.mark.parametrize("workers, build_minutes", [(6, 163), (25, 85)])
def test_pipe_segment_estimate_reproduces_the_measured_builds(workers, build_minutes):
    """71f1a1fb (6 workers per job, 2 h 43 min) and e0f88d27 (25, the derived
    default, 1 h 25 min): the plan's estimate plus about 10 minutes of set-up,
    pin and comparisons within 10 minutes of each build."""
    def plan_minutes(*cli):
        args = segment_modes.parse_args(list(cli))
        return segment_modes.estimate_plan_hours(args, segment_modes._plans(args)) * 60

    minutes = plan_minutes("--max-num-workers", str(workers))
    assert abs(minutes + 10 - build_minutes) <= 10, minutes
    # e0f88d27 passed the derived default explicitly: the same estimate.
    assert plan_minutes() == pytest.approx(plan_minutes("--max-num-workers", "25"))


# --------------------------------------------------------------------------
# every other workflow: a ceiling only
# --------------------------------------------------------------------------

#: (parse_args, argv, default cap): the default run of every other workflow
#: that takes one cap per run.
SINGLE_CAP = {
    "port_visits": (port_visits.parse_args, [], 4),
    "encounters_ais": (encounters_ais.parse_args, [], 50),
    "encounters_vms": (encounters_vms.parse_args, [], 50),
    "pipe_gaps_modes": (gaps_modes.parse_args, [], 50),
    "pipe_gaps_outage": (gaps_outage.parse_args, ["--experiment-id", "exp"], 50),
}


@pytest.mark.parametrize("env", [{}, {VCPU_BUDGET_ENV: "100000"}, {VCPU_BUDGET_ENV: "200"}])
@pytest.mark.parametrize("name", sorted(SINGLE_CAP))
def test_default_runs_keep_their_caps(name, env, monkeypatch):
    """Under the default budget, a far larger one (the budget never raises a
    cap) and a smaller one that their default runs still fit in."""
    for var, value in env.items():
        monkeypatch.setenv(var, value)
    parse, argv, default = SINGLE_CAP[name]
    args = parse(argv)
    assert args.worker_cap == WorkerCap(default, CAP_FROM_DEFAULT)
    assert args.max_num_workers == default
    assert vcpu_budget_warning(args.vcpu_budget_plan) is None


@pytest.mark.parametrize("name", sorted(SINGLE_CAP))
def test_every_parser_takes_and_validates_the_budget(name):
    parse, argv, _ = SINGLE_CAP[name]
    assert parse([*argv, "--vcpu-budget", "300"]).vcpu_budget == 300
    with pytest.raises(SystemExit, match="--vcpu-budget must be >= 1"):
        parse([*argv, "--vcpu-budget", "0"])


@pytest.mark.parametrize("name", sorted(SINGLE_CAP))
def test_every_parser_fails_fast_on_a_bad_budget_env_var(name, monkeypatch):
    monkeypatch.setenv(VCPU_BUDGET_ENV, "lots")
    parse, argv, _ = SINGLE_CAP[name]
    with pytest.raises(SystemExit, match=VCPU_BUDGET_ENV):
        parse(argv)


@pytest.mark.parametrize("module", [encounters_ais, encounters_vms])
@pytest.mark.parametrize("cli, workers, source", [
    (["--parallel"], 33, CAP_FROM_BUDGET),                   # 3 x 50 x 4 = 600 > 400
    (["--parallel", "--modes", "1_bf,2_bfd"], 50, CAP_FROM_DEFAULT),   # 400, fits
    (["--parallel", "--max-num-workers", "10"], 10, CAP_FROM_CLI),
    (["--parallel", "--runner", "docker"], 50, CAP_FROM_DEFAULT),      # no Dataflow job
    (["--parallel", "--vcpu-budget", "1200"], 50, CAP_FROM_DEFAULT),
    (["--vcpu-budget", "100"], 25, CAP_FROM_BUDGET),
])
def test_encounters_caps_within_the_budget(module, cli, workers, source):
    assert module.parse_args(cli).worker_cap == WorkerCap(workers, source)


def test_encounters_lowered_cap_reaches_the_options():
    args = encounters_ais.parse_args(["--parallel", "--experiment-id", "exp"])
    args.run_id, args.commit_sha = "r", "c"
    options = encounters_ais._pipeline_options(
        args, step="create_raw_encounters", mode=encounters_ais.MODE_BF,
        iteration=1, total_iterations=1)
    assert [t for t in options if t.startswith("--max_num_workers")] == ["--max_num_workers=33"]


@pytest.mark.parametrize("module, cli, workers, source", [
    (gaps_modes, ["--parallel"], 50, CAP_FROM_DEFAULT),                      # 3 x 50 x 2
    (gaps_modes, ["--parallel", "--enable-pipeline-4", "--restricted-ssvids", "1,2"],
     50, CAP_FROM_DEFAULT),                                                  # 4 x 50 x 2
    (gaps_modes, ["--parallel", "--vcpu-budget", "200"], 33, CAP_FROM_BUDGET),
    (gaps_modes, ["--runner", "docker", "--vcpu-budget", "10"], 50, CAP_FROM_DEFAULT),
    (gaps_modes, ["--worker-machine-type", "e2-standard-16"], 25, CAP_FROM_BUDGET),
    (gaps_outage, ["--experiment-id", "exp", "--parallel"], 50, CAP_FROM_DEFAULT),
    (gaps_outage, ["--experiment-id", "exp", "--parallel", "--vcpu-budget", "100"],
     25, CAP_FROM_BUDGET),
])
def test_pipe_gaps_caps_within_the_budget(module, cli, workers, source):
    assert module.parse_args(cli).worker_cap == WorkerCap(workers, source)


def test_pipe_gaps_jobs_at_once():
    def jobs(*cli):
        return gaps_modes.dataflow_jobs_at_once(gaps_modes.parse_args(list(cli)))

    assert jobs() == 1
    assert jobs("--parallel") == 3
    assert jobs("--parallel", "--modes", "1_bf") == 1
    # mutate_recover runs alongside only when its ssvids are named; with
    # --auto-restrict it waits for 1_bf.
    assert jobs("--parallel", "--enable-pipeline-4", "--restricted-ssvids", "1,2") == 4
    assert jobs("--parallel", "--enable-pipeline-4", "--auto-restrict") == 3
    assert jobs("--runner", "docker", "--parallel") == 0
    assert jobs("--skip-pipelines", "--suffix", "s") == 0


_PARALLEL_JANUARY = ["--cohort", "staging-2020", "--steps", port_visits.STEP_THIN,
                     "--modes", f"{port_visits.MODE_BF},{port_visits.MODE_PARALLEL}",
                     "--slices", "day", "--start", "2020-01-01", "--end", "2020-01-31"]


_LIFTED_31_WARNING = (
    "vCPU budget lifted by --allow-many-workers: 31 Dataflow job(s) at once x 4 worker(s) = "
    "up to 124 workers, x 4 vCPU = up to 496 vCPU at once, above the budget of 400, which "
    "would allow 3 worker(s) per job. world-fishing-827 shares its regional CPU quota with "
    "production."
)


def test_port_visits_budget_is_the_one_bound_and_allow_many_workers_lifts_it():
    """Owner decisions (2026-12-10). 31 day slices of 4 workers (124 workers)
    were refused before. Without --allow-many-workers the budget lowers each
    slice to 3 (93 workers, 372 vCPU), no warning. With it each slice keeps
    4, and the run warns: 496 vCPU above 400."""
    args = port_visits.parse_args(_PARALLEL_JANUARY)
    assert args.vcpu_budget_plan.jobs_at_once == 31
    assert args.vcpu_budget_plan.lifted_by is None
    assert args.worker_cap == WorkerCap(3, CAP_FROM_BUDGET)
    assert vcpu_budget_warning(args.vcpu_budget_plan) is None

    lifted = port_visits.parse_args([*_PARALLEL_JANUARY, "--allow-many-workers"])
    plan = lifted.vcpu_budget_plan
    assert plan.lifted_by == "--allow-many-workers"
    assert plan.budget_cap == 3
    assert lifted.worker_cap == WorkerCap(4, CAP_FROM_DEFAULT)
    assert lifted.max_num_workers == 4
    assert plan.peak_vcpus == 496
    assert vcpu_budget_warning(plan) == _LIFTED_31_WARNING
    assert describe_vcpu_budget(plan) == (
        "vCPU budget: 400 (default); 31 Dataflow job(s) at once x 4 vCPU per worker allow 3 "
        "worker(s) per job, not applied (--allow-many-workers lifts the budget); worker cap "
        "4 (default): up to 496 vCPU at once"
    )


def test_port_visits_allow_many_workers_within_the_budget_does_not_warn():
    """Lifted, but the slices fit anyway (25 of 4 workers of 4 vCPU = 400)."""
    args = port_visits.parse_args([*_PARALLEL_JANUARY, "--allow-many-workers",
                                   "--max-concurrent-slices", "25"])
    assert args.worker_cap == WorkerCap(4, CAP_FROM_DEFAULT)
    assert vcpu_budget_warning(args.vcpu_budget_plan) is None


def test_port_visits_allow_many_workers_keeps_the_ceiling(monkeypatch):
    """Lifting the budget does not lift DIT_MAX_NUM_WORKERS_CEILING."""
    monkeypatch.setenv("DIT_MAX_NUM_WORKERS_CEILING", "2")
    args = port_visits.parse_args([*_PARALLEL_JANUARY, "--allow-many-workers"])
    assert args.worker_cap == WorkerCap(2, CAP_FROM_CEILING)
    assert vcpu_budget_warning(args.vcpu_budget_plan) is None  # 31 x 2 x 4 = 248


def test_port_visits_explicit_cap_wins_with_or_without_the_flag():
    """An explicit --max-num-workers wins over the budget either way; the
    warning names it, not the flag."""
    for extra in ([], ["--allow-many-workers"]):
        args = port_visits.parse_args([*_PARALLEL_JANUARY, *extra, "--max-num-workers", "4"])
        assert args.worker_cap == WorkerCap(4, CAP_FROM_CLI)
        warning = vcpu_budget_warning(args.vcpu_budget_plan)
        assert "up to 496 vCPU" in warning
        assert "an explicit --max-num-workers 4 wins over the budget" in warning
        assert port_visits.budget_keywords(args) == {}


def test_port_visits_dry_run_logs_the_lifted_budgets_warning(caplog):
    caplog.set_level("INFO")
    with (
        patch.object(port_visits, "resolve_run_context") as ctx,
        patch.object(port_visits.dit_docker, "run") as docker,
    ):
        assert port_visits.main([*_PARALLEL_JANUARY, "--allow-many-workers", "--dry-run",
                                 "--experiment-id", "exp01"]) == 0
    ctx.assert_not_called()
    docker.assert_not_called()
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert _LIFTED_31_WARNING in warnings
    assert (
        "workers: 31 slice(s) in flight x --max-num-workers 4 = up to 124 at once "
        "(--allow-many-workers lifts the vCPU budget of 400, which would allow 3 per slice)"
    ) in caplog.text


def test_port_visits_dry_run_without_the_flag_does_not_warn(caplog):
    caplog.set_level("INFO")
    with patch.object(port_visits, "resolve_run_context"), \
            patch.object(port_visits.dit_docker, "run"):
        assert port_visits.main([*_PARALLEL_JANUARY, "--dry-run",
                                 "--experiment-id", "exp01"]) == 0
    assert not [r for r in caplog.records if r.levelname == "WARNING"
                and "vCPU budget" in r.getMessage()]
    assert ("vCPU budget: 400 (default); 31 Dataflow job(s) at once x 4 vCPU per worker "
            "allow 3 worker(s) per job; worker cap 3 (budget): up to 372 vCPU at once"
            ) in caplog.text


_PARALLEL_40_DAYS = [*_PARALLEL_JANUARY[:-4], "--start", "2020-01-01", "--end", "2020-02-09"]


def test_port_visits_says_when_the_budget_lowers_a_slices_cap():
    """40 day slices, no explicit cap and no --allow-many-workers: the budget
    lowers each slice from 4 to 2 workers (400 // (40 x 4)), and the plan
    line says so and that --allow-many-workers lifts the budget."""
    args = port_visits.parse_args(_PARALLEL_40_DAYS)
    assert args.worker_cap == WorkerCap(2, CAP_FROM_BUDGET)
    assert args.pre_budget_max_num_workers == 4
    line = port_visits.describe_parallel_workers(
        40, args.max_num_workers, **port_visits.budget_keywords(args))
    assert line == (
        "workers: 40 slice(s) in flight x 2 worker(s) per slice (the vCPU budget of 400 "
        "lowered the cap from 4; --allow-many-workers lifts the budget) = up to 80 at once"
    )
    args.run_id, args.commit_sha, args.worker_image_tag, args.launched_by = "r", "c", "t", "u"
    assert line in port_visits.describe_plan(args)
    # With --allow-many-workers each slice keeps 4, and the line names what
    # the budget would allow.
    lifted = port_visits.parse_args([*_PARALLEL_40_DAYS, "--allow-many-workers"])
    assert port_visits.budget_keywords(lifted) == {"vcpu_budget": 400, "budget_allows": 2}
    assert port_visits.describe_parallel_workers(
        40, lifted.max_num_workers, **port_visits.budget_keywords(lifted),
    ) == (
        "workers: 40 slice(s) in flight x --max-num-workers 4 = up to 160 at once "
        "(--allow-many-workers lifts the vCPU budget of 400, which would allow 2 per slice)"
    )
    # An explicit cap is not lowered, and the line names only the cap.
    explicit = port_visits.parse_args([*_PARALLEL_40_DAYS, "--max-num-workers", "4"])
    assert port_visits.budget_keywords(explicit) == {}
    assert port_visits.describe_parallel_workers(
        40, explicit.max_num_workers, **port_visits.budget_keywords(explicit),
    ) == "workers: 40 slice(s) in flight x --max-num-workers 4 = up to 160 at once"


def test_port_visits_allow_many_workers_help_names_the_budget():
    parser_help = " ".join(_help_text(port_visits.parse_args).split())
    assert "lift the run's vCPU budget (--vcpu-budget, default 400)" in parser_help
    assert "a warning naming the workers and vCPUs in flight" in parser_help
    # No refusal above 100 workers is left to lift.
    assert "Refused without it" not in parser_help
    assert "100 Dataflow workers" not in parser_help


def _help_text(parse) -> str:
    out = io.StringIO()
    with patch("sys.stdout", out), pytest.raises(SystemExit):
        parse(["--help"])
    return out.getvalue()


@pytest.mark.parametrize("cli, jobs", [
    ([], 1),
    (["--parallel"], 3),                                           # the default modes
    (["--steps", port_visits.STEP_THIN, "--modes", "1_bf,6_parallel"], 15),   # months
    (["--steps", port_visits.STEP_THIN, "--modes", "1_bf,6_parallel", "--parallel"], 16),
    (["--steps", port_visits.STEP_THIN, "--modes", "1_bf,6_parallel",
      "--max-concurrent-slices", "5"], 5),
    (["--runner", "docker", "--parallel"], 0),
])
def test_port_visits_jobs_at_once(cli, jobs):
    args = port_visits.parse_args(cli)
    assert port_visits.dataflow_jobs_at_once(args) == jobs
    assert args.worker_cap == WorkerCap(4, CAP_FROM_DEFAULT)


@pytest.mark.parametrize("cli, workers, source", [
    ([], 50, CAP_FROM_DEFAULT),
    (["--runner", "DirectRunner"], 50, CAP_FROM_DEFAULT),
    (["--worker-machine-type", "e2-standard-16"], 25, CAP_FROM_BUDGET),
    (["--vcpu-budget", "100"], 25, CAP_FROM_BUDGET),
    (["--vcpu-budget", "100", "--max-num-workers", "40"], 40, CAP_FROM_CLI),
])
def test_identity_match_key_caps_within_the_budget(cli, workers, source):
    """The bindings and their steps run one at a time: one job at once, 50
    workers of 4 vCPU (200) under the default budget."""
    caps = imk.parse_args([*SEGMENT_ARGV, *cli]).worker_caps
    assert caps == {step: WorkerCap(workers, source) for step in imk.STEP_MAX_NUM_WORKERS}


# --------------------------------------------------------------------------
# cross_version_ais.py: the bindings share the budget
# --------------------------------------------------------------------------

@pytest.mark.parametrize("budget, bindings, sequential, share", [
    (400, 2, False, 200),
    (400, 3, False, 133),
    (400, 2, True, 400),
    (400, 1, False, 400),
    (2, 3, False, 1),
])
def test_bindings_vcpu_budget(budget, bindings, sequential, share):
    assert cross_version.bindings_vcpu_budget(
        budget, bindings=bindings, sequential=sequential) == share


@pytest.mark.parametrize("cli, env, share", [
    (["--binding", "before=main", "--binding", "after=dev"], {}, 200),
    (["--binding", "before=main", "--binding", "after=dev", "--sequential-bindings"], {}, 400),
    (["--binding", "pr=main"], {}, 400),
    (["--binding", "a=x", "--binding", "b=y", "--binding", "c=z", "--vcpu-budget", "300"],
     {}, 100),
    (["--binding", "before=main", "--binding", "after=dev"], {VCPU_BUDGET_ENV: "800"}, 400),
])
def test_cross_version_resolves_each_bindings_share(cli, env, share, monkeypatch):
    for var, value in env.items():
        monkeypatch.setenv(var, value)
    args, extras = cross_version.parse_args(["--experiment-id", "exp", *cli])
    assert args.vcpu_budget_share == share
    assert "--vcpu-budget" not in extras


_TWO_BINDINGS = ["--binding", "before=main", "--binding", "after=dev"]


@pytest.mark.parametrize("cli, extras, total", [
    # Two bindings side by side at an explicit 100 workers of 4 vCPU: 800.
    (_TWO_BINDINGS, ["--max-num-workers", "100"], 800),
    (_TWO_BINDINGS, ["--max-num-workers=100"], 800),
    # Three modes each with --parallel, 30 workers: 2 x 3 x 30 x 4 = 720.
    (_TWO_BINDINGS, ["--max-num-workers", "30", "--parallel"], 720),
    # A production baseline's one binding at 100 workers: 400, the budget.
    (["--binding", "pr=main"], ["--max-num-workers", "100"], None),
    # One binding at a time.
    ([*_TWO_BINDINGS, "--sequential-bindings"], ["--max-num-workers", "100"], None),
    # No explicit cap: each binding's share bounds it.
    (_TWO_BINDINGS, [], None),
    # DirectRunner: no Dataflow job.
    (_TWO_BINDINGS, ["--max-num-workers", "100", "--runner", "docker"], None),
    # 2 x 50 x 4 = 400: not above the budget.
    (_TWO_BINDINGS, ["--max-num-workers", "50"], None),
])
def test_cross_version_warns_when_the_bindings_exceed_the_whole_budget(cli, extras, total):
    args, parsed_extras = cross_version.parse_args(["--experiment-id", "exp", *cli, *extras])
    assert parsed_extras == extras
    warning = cross_version.bindings_budget_warning(args, parsed_extras)
    if total is None:
        assert warning is None
    else:
        assert warning.startswith("vCPU budget exceeded across bindings: ")
        assert f"up to {total} vCPU, above the budget of 400" in warning
        assert "--sequential-bindings" in warning


def test_cross_version_logs_the_whole_budget_warning_once(monkeypatch, caplog):
    """The warning comes from the wrapper's run log; nothing is refused."""
    monkeypatch.setattr(cross_version, "_verify_refs", lambda *a: (_ for _ in ()).throw(
        SystemExit("stop after the configuration log")))
    caplog.set_level(logging.WARNING)
    with pytest.raises(SystemExit, match="stop after the configuration log"):
        cross_version.main(["--experiment-id", "exp", *_TWO_BINDINGS,
                            "--max-num-workers", "100"])
    assert len([m for m in caplog.messages
                if m.startswith("vCPU budget exceeded across bindings")]) == 1


def test_cross_version_fails_fast_on_a_bad_budget_env_var(monkeypatch):
    monkeypatch.setenv(VCPU_BUDGET_ENV, "0")
    with pytest.raises(SystemExit, match=VCPU_BUDGET_ENV):
        cross_version.parse_args(["--experiment-id", "exp", "--binding", "a=main"])


def _pinned():
    return cross_version._PinnedSources(
        start=date(2020, 1, 1), end=date(2020, 12, 31),
        messages_positions="p.d.m", segment_info="p.d.si", segs_activity="p.d.sa",
    )


def test_cross_version_forwards_the_share_and_the_binding_keeps_its_cap():
    proc = MagicMock(stdout=io.StringIO(""), **{"wait.return_value": 0})
    with (
        patch.object(cross_version.subprocess, "run"),
        patch.object(cross_version.subprocess, "Popen", return_value=proc) as popen,
    ):
        rc = cross_version._run_binding(
            name="after", ref="main", experiment_id="exp", pinned=_pinned(),
            suffix="s", modes=[port_visits.MODE_BF],
            steps=list(port_visits.SELECTABLE_STEPS), pipeline_dir="/nowhere",
            ais_extra_args=[], dry_run=False, vcpu_budget=200,
        )
    assert rc == 0
    argv = popen.call_args.args[0][2:]
    assert argv[argv.index("--vcpu-budget") + 1] == "200"
    binding = port_visits.parse_args(argv)
    assert binding.vcpu_budget_plan.budget == 200
    assert binding.vcpu_budget_plan.budget_source == BUDGET_FROM_CLI
    assert binding.worker_cap == WorkerCap(4, CAP_FROM_DEFAULT)


def test_cross_version_drops_a_direct_callers_budget_extra():
    argv = cross_version._ais_args_for_binding(
        ["--vcpu-budget", "9999", "--vcpu-budget=8888", "--parallel"],
        pinned=_pinned(), suffix="s", experiment_id="exp", binding_name="b",
        modes=[port_visits.MODE_BF], vcpu_budget=200,
    )
    assert "9999" not in argv and "--vcpu-budget=8888" not in argv
    assert argv.count("--vcpu-budget") == 1 and "--parallel" in argv
    # Without a share nothing is emitted, as before the budget existed.
    plain = cross_version._ais_args_for_binding(
        [], pinned=_pinned(), suffix="s", experiment_id="exp", binding_name="b",
        modes=[port_visits.MODE_BF],
    )
    assert "--vcpu-budget" not in plain


# --------------------------------------------------------------------------
# runner-only: never part of a cache key
# --------------------------------------------------------------------------

CACHED = [
    (port_visits, [], port_visits.SELECTABLE_MODES),
    (gaps_modes, [], (*gaps_modes.SELECTABLE_MODES, gaps_modes.MODE_MUTATE_RECOVER)),
    (gaps_outage, ["--experiment-id", "exp"],
     (gaps_outage.MODE_OUTAGE_RECOVERY, gaps_outage.MODE_OUTAGE_ORACLE)),
]


@pytest.mark.parametrize("module, argv, modes", CACHED)
def test_cache_keys_ignore_the_budget(module, argv, modes, monkeypatch):
    unset = module.parse_args(argv)
    small = module.parse_args([*argv, "--vcpu-budget", "8"])
    monkeypatch.setenv(VCPU_BUDGET_ENV, "100000")
    large = module.parse_args(argv)
    assert small.worker_cap != unset.worker_cap   # the budget did lower the cap

    for mode in modes:
        params = module.canonical_params_dict(unset, mode)
        assert module.canonical_params_dict(small, mode) == params, mode
        assert module.canonical_params_dict(large, mode) == params, mode
        assert not any("vcpu" in key for key in params), mode
