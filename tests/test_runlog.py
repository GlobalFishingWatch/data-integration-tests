"""Tests for ``dit.runlog``: what each row holds, where rows are written from,
and that the log never changes a run (exit code, error, cache rows).

BigQuery is never called: ``tests/conftest.py`` replaces ``runlog._insert_rows``
with a recorder (fixture ``run_log``, a list of ``(table, row)``) and makes the
Dataflow API session refuse to be built.
"""

from __future__ import annotations

import argparse
import dataclasses
import enum
import json
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from dit import cli, compare, dataflow_jobs, runlog, runstate
from dit import workflow as dit_workflow
from dit.cache import CacheKey
from dit.workflow import RunContext

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATION = REPO_ROOT / "migrations" / "003_run_log.sql"
T0 = datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)


def _rows(run_log, table=None, event=None, kind=None):
    return [
        row for t, row in run_log
        if (table is None or t == table)
        and (event is None or row.get("event") == event)
        and (kind is None or row.get("kind") == kind)
    ]


def _json(row, column):
    return json.loads(row[column]) if row.get(column) else None


def _ctx(run_id="rid01") -> RunContext:
    return RunContext(
        pipeline_commit="abc1234", unreviewed=False, pipeline_commit_parent=None,
        worker_image="img:tag", worker_image_digest="img@sha256:00", run_id=run_id,
        dit_commit="ditsha0",
    )


@pytest.fixture()
def session(tmp_path, monkeypatch):
    """An invocation started as `dit run` starts it."""
    path = tmp_path / "workflows" / "demo" / "wf.py"
    path.parent.mkdir(parents=True)
    path.write_text("def main(argv):\n    return 0\n")
    invocation = runlog.start(path, ["--mode", "1_bf"])
    assert invocation is not None
    return invocation


# --------------------------------------------------------------------------
# Pure helpers
# --------------------------------------------------------------------------

def test_ts_is_utc_rfc3339_with_microseconds():
    plus_one = timezone(timedelta(hours=1))
    assert runlog.ts(datetime(2026, 12, 11, 10, 0, 1, 5, tzinfo=plus_one)) == \
        "2026-12-11T09:00:01.000005Z"
    assert runlog.ts(None) is None


def test_scrub_writes_the_home_directory_as_a_tilde():
    assert runlog.scrub("/home/someone/git/x", home="/home/someone") == "~/git/x"
    assert runlog.scrub("/workspace/x", home="/") == "/workspace/x"
    long = "a" * (runlog.MAX_STRING_CHARS + 10)
    assert runlog.scrub(long, home="").endswith("[10 chars cut]")


class Color(enum.Enum):
    RED = "red"


@dataclasses.dataclass
class Plan:
    mode: str
    days: tuple


def test_to_jsonable_converts_what_workflows_keep_on_their_namespace():
    ns = argparse.Namespace(
        plan=Plan("1_bf", (1, 2)), color=Color.RED, day=date(2026, 1, 2),
        path=Path("/home/someone/x"), ids={"b", "a"}, fn=len, api_token="s3cret",
        nested={"service_account_key": "k", "ok": 1.5, "nan": float("nan")},
    )
    out = runlog.to_jsonable(ns, home="/home/someone")
    assert out["plan"] == {"mode": "1_bf", "days": [1, 2]}
    assert out["color"] == "red"
    assert out["day"] == "2026-01-02"
    assert out["path"] == "~/x"
    assert out["ids"] == ["a", "b"]
    assert out["fn"] == "<len>"
    assert out["api_token"] == runlog.REDACTED
    assert out["nested"]["service_account_key"] == runlog.REDACTED
    assert out["nested"]["ok"] == 1.5
    assert out["nested"]["nan"] == "nan"
    json.dumps(out)  # plain JSON


def test_to_jsonable_never_raises():
    class Hostile:
        def __repr__(self):
            raise RuntimeError("no")

    assert runlog.to_jsonable(Hostile()).startswith("<unrecordable")
    deep: list = []
    cursor = deep
    for _ in range(20):
        cursor.append([])
        cursor = cursor[0]
    assert "<too deep>" in json.dumps(runlog.to_jsonable(deep))


def test_dump_json_cuts_the_largest_values_to_fit():
    value = {"small": 1, "big": "x" * 500, "medium": "y" * 50}
    text = runlog.dump_json(value, limit=200)
    assert len(text) <= 200
    assert json.loads(text)["small"] == 1
    assert json.loads(text)["big"] == "<502 chars cut>"
    assert runlog.dump_json(None) is None
    assert json.loads(runlog.dump_json(["x" * 500], limit=50)) == {"_cut": 504}


def test_redact_argv_hides_secret_flag_values_in_both_forms():
    argv = ["--mode", "1_bf", "--api-token=abc", "--client-secret", "xyz",
            "--source", "/home/someone/t"]
    assert runlog.redact_argv(argv, home="/home/someone") == [
        "--mode", "1_bf", f"--api-token={runlog.REDACTED}", "--client-secret",
        runlog.REDACTED, "--source", "~/t",
    ]


def test_redact_env_keeps_an_allowlist_and_redacts_secrets():
    env = {"DIT_PIPELINE_COMMIT": "abc", "BUILD_ID": "b1", "HOME": "/home/x",
           "GOOGLE_APPLICATION_CREDENTIALS": "/k.json", "DIT_SOME_TOKEN": "t", "PATH": "/bin"}
    assert runlog.redact_env(env) == {
        "BUILD_ID": "b1", "DIT_PIPELINE_COMMIT": "abc", "DIT_SOME_TOKEN": runlog.REDACTED,
    }


def test_scrub_replaces_personal_email_addresses():
    text = ("User someone.else@example.org does not have bigquery.jobs.create; "
            "as automated-testing@world-fishing-827.iam.gserviceaccount.com; "
            "remote git@github.com:o/r.git")
    assert runlog.scrub(text, home="") == (
        "User <email> does not have bigquery.jobs.create; "
        "as automated-testing@world-fishing-827.iam.gserviceaccount.com; "
        "remote git@github.com:o/r.git"
    )


def test_an_error_message_is_scrubbed_in_the_finished_row(session, run_log):
    runlog.finish(error=RuntimeError("403: someone@example.org lacks access"))
    (row,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert "someone@example.org" not in json.dumps(row)
    assert "<email>" in row["error_message"]


def test_the_builds_args_are_redacted_as_argv():
    env = {"DIT_BUILD_ARGS": "--modes 1_bf --api-token s3cret --source 'a b'"}
    assert runlog.redact_env(env) == {
        "DIT_BUILD_ARGS": f"--modes 1_bf --api-token '{runlog.REDACTED}' --source 'a b'",
    }
    assert runlog.redact_env({"DIT_BUILD_ARGS": "--x 'unbalanced"}) == {
        "DIT_BUILD_ARGS": runlog.REDACTED,
    }


@pytest.mark.parametrize(("key", "secret"), [
    ("auth", True), ("--auth-header", True), ("x_auth", True), ("authorization", True),
    ("oauth_client", True), ("key", True), ("--key", True), ("ssh_key", True),
    ("private_key", True), ("credentials", True), ("GOOGLE_APPLICATION_CREDENTIALS", True),
    ("--api-key", True), ("api_key", True), ("access-key", True), ("key_file", True),
    ("public_authorizations", False), ("author", False), ("compare_keys", False),
    ("cache_key", False), ("keys", False), ("service_account", False),
    ("skip_snapshots", False), ("source_dataset_stem", False),
])
def test_secret_keys(key, secret):
    assert runlog.is_secret_key(key) is secret


def test_url_user_information_is_dropped_everywhere():
    url = "https://someone:ghp_abc123@github.com/o/r.git"
    assert runlog.scrub(url, home="") == "https://github.com/o/r.git"
    assert runlog.scrub("gs://bucket/dit/x", home="") == "gs://bucket/dit/x"
    assert runlog.redact_argv(["--repo", url], home="") == ["--repo", "https://github.com/o/r.git"]
    assert runlog.to_jsonable(argparse.Namespace(repo=url), home="") == {
        "repo": "https://github.com/o/r.git"}
    assert runlog.redact_env({"DIT_X": url, "DIT_BUILD_ARGS": f"--repo {url}"}, home="") == {
        "DIT_BUILD_ARGS": "--repo https://github.com/o/r.git",
        "DIT_X": "https://github.com/o/r.git",
    }


def test_sanitize_remote_drops_credentials():
    assert runlog.sanitize_remote("https://user:pw@github.com/o/r.git") == \
        "https://github.com/o/r.git"
    assert runlog.sanitize_remote("git@github.com:o/r.git") == "git@github.com:o/r.git"
    assert runlog.sanitize_remote(None) is None


def test_workflow_name_is_the_path_from_workflows():
    assert runlog.workflow_name("/workspace/.dit/workflows/pipe_gaps/mode_equivalence.py") == \
        "workflows/pipe_gaps/mode_equivalence.py"
    assert runlog.workflow_name("/tmp/other.py") == "other.py"


@pytest.mark.parametrize(("error", "result", "code"), [
    (None, None, 0), (None, 0, 0), (None, 3, 3), (None, True, 1), (None, False, 0),
    (None, "text", 1), (SystemExit(None), None, 0), (SystemExit(2), None, 2),
    (SystemExit("message"), None, 1), (KeyboardInterrupt(), None, 130),
    (RuntimeError("x"), None, 1),
])
def test_exit_code_of_follows_sys_exit(error, result, code):
    assert runlog.exit_code_of(error, result) == code


@pytest.mark.parametrize(("code", "error", "stop", "status"), [
    (0, None, None, runlog.STATUS_SUCCEEDED),
    (1, None, None, runlog.STATUS_FAILED),
    (2, SystemExit(2), None, runlog.STATUS_FAILED),
    (1, RuntimeError("x"), None, runlog.STATUS_ERROR),
    (130, KeyboardInterrupt(), None, runlog.STATUS_INTERRUPTED),
    (143, SystemExit(143), "SIGTERM: the run is being cancelled", runlog.STATUS_CANCELLED),
    (1, None, "variant 1_bf failed", runlog.STATUS_FAILED),
])
def test_run_status(code, error, stop, status):
    assert runlog.run_status(code, error, stop) == status


# --------------------------------------------------------------------------
# The DDL and the rows agree
# --------------------------------------------------------------------------

def _ddl_columns(table: str) -> set[str]:
    sql = MIGRATION.read_text()
    body = sql.split(f"`world-fishing-827.tech_great_expectations.{table}` (", 1)[1]
    body = body.split("\n)\nPARTITION BY", 1)[0]
    return {m.group(1) for m in re.finditer(r"^\s+([a-z_0-9]+)\s+[A-Z]", body, re.M)}


def test_every_field_a_row_builder_writes_has_a_column(session, run_log):
    runlog.note_run_context(_ctx())
    runlog.record_execution("1_bf", run_id="rid01", status=runlog.UNIT_SUCCEEDED,
                            started_at=T0, output_tables=["p.d.t"])
    runlog.record_comparison("p.d.a", "p.d.b", rc=0, started_at=T0,
                             summary={"total_rows_a": 1, "verdict": "PASS"})
    job = dataflow_jobs.JobRecord(job_id="j1", labels={"dit_run_id": "rid01"})
    session_obj = runlog._session
    run_log.append((runlog.RUN_UNITS_TABLE,
                    runlog.dataflow_job_row(session_obj, job, collected_by="test")))
    runlog.finish(result=0)

    for table, name in ((runlog.RUN_LOG_TABLE, "dit_run_log"),
                        (runlog.RUN_UNITS_TABLE, "dit_run_units")):
        columns = _ddl_columns(name)
        written = {key for row in _rows(run_log, table) for key in row}
        assert written, table
        assert written <= columns, written - columns


def test_the_migration_names_the_two_tables_the_code_writes():
    sql = MIGRATION.read_text()
    assert f"`{runlog.RUN_LOG_TABLE}`" in sql
    assert f"`{runlog.RUN_UNITS_TABLE}`" in sql
    assert "PARTITION BY DATE(event_time)" in sql


# --------------------------------------------------------------------------
# Off unless `dit run` started it
# --------------------------------------------------------------------------

def test_without_dit_run_nothing_is_written(run_log):
    assert not runlog.active()
    runlog.note_run_context(_ctx())
    runlog.record_execution("1_bf", run_id="r", status="succeeded", started_at=T0)
    runlog.record_comparison("p.d.a", "p.d.b", rc=0, summary=None, started_at=T0)
    runlog.note("k", "v")
    runlog.finish(result=0)
    assert run_log == []


def test_the_disable_variable_switches_it_off(tmp_path, monkeypatch, run_log):
    monkeypatch.setenv(runlog.DISABLE_ENV, "1")
    assert runlog.start(tmp_path / "wf.py", []) is None
    assert run_log == []


def test_help_is_not_logged(tmp_path, run_log):
    assert runlog.start(tmp_path / "wf.py", ["--help"]) is None
    assert run_log == []


# --------------------------------------------------------------------------
# start, run context, finish
# --------------------------------------------------------------------------

def test_start_writes_the_started_row_and_exports_the_invocation(session, run_log, monkeypatch):
    (row,) = _rows(run_log, runlog.RUN_LOG_TABLE, event=runlog.EVENT_STARTED)
    assert row["invocation_id"] == session
    assert row["workflow"] == "workflows/demo/wf.py"
    assert row["argv"] == ["--mode", "1_bf"]
    assert row["runtime"] == "local"
    details = _json(row, "details")
    assert details["python"] == sys.version.split()[0]
    assert details["git"]["dit"]["commit"]
    assert os.environ[runlog.INVOCATION_ENV] == session
    assert Path(os.environ[runlog.RUN_IDS_FILE_ENV]).exists()


def test_started_row_records_the_build(monkeypatch):
    session = runlog._Session(invocation_id="inv", workflow="w", started_at=T0)
    env = {"BUILD_ID": "b-123", "DIT_BUILD_DIT_REF": "feat/run-log",
           "DIT_BUILD_REF": "v1.2.3", "DIT_BUILD_PIPELINE": "pipe-gaps",
           "DIT_PIPELINE_COMMIT": "abc1234"}
    row = runlog.started_row(session, ["--dry-run"], env, {"git": {"dit": {"commit": "f"}}})
    assert row["runtime"] == "cloud_build"
    assert row["cloud_build_id"] == "b-123"
    assert row["dit_ref"] == "feat/run-log"
    assert row["pipeline_ref"] == "v1.2.3"
    assert row["pipeline"] == "pipe-gaps"
    assert row["pipeline_commit"] == "abc1234"
    assert row["event_time"] == "2026-12-11T09:00:00.000000Z"


def test_a_child_process_names_its_parent(session, tmp_path, run_log):
    runlog._reset()  # a new process, with the parent's environment
    child = runlog.start(tmp_path / "child.py", [])
    started = _rows(run_log, event=runlog.EVENT_STARTED)
    assert started[-1]["parent_invocation_id"] == session
    assert child != session


def test_run_context_rows_and_the_run_ids_file(session, run_log):
    runlog.note_run_context(_ctx("rid01"), pipeline="pipe-gaps", runner="dataflow")
    runlog.note_run_context(_ctx("rid02"), pipeline="pipe-gaps", runner="dataflow")

    rows = _rows(run_log, event=runlog.EVENT_RUN_CONTEXT)
    assert [r["run_ids"] for r in rows] == [["rid01"], ["rid02"]]
    assert rows[0]["pipeline"] == "pipe-gaps"
    assert rows[0]["pipeline_commit"] == "abc1234"
    details = _json(rows[0], "details")
    assert details["run_context"]["worker_image_digest"] == "img@sha256:00"
    assert details["runner"] == "dataflow"
    assert Path(os.environ[runlog.RUN_IDS_FILE_ENV]).read_text().split() == ["rid01", "rid02"]


def test_resolve_run_context_writes_its_run_context_row(session, run_log):
    with (
        patch.object(dit_workflow, "git_info", return_value=("abc1234", False)),
        patch.object(dit_workflow, "is_unreviewed", return_value=False),
        patch.object(dit_workflow, "snapshot_parent", return_value=None),
        patch.object(dit_workflow, "dit_commit", return_value="ditsha0"),
    ):
        ctx = dit_workflow.resolve_run_context(
            repo_dir=".", pipeline_name="pipe-gaps", runner="dataflow", require_clean=False,
            suffix="manual", worker_image="img:tag", default_worker_image="img:tag",
            resolve_digest=False, check_images=lambda commit, unreviewed: None,
        )
    (row,) = _rows(run_log, event=runlog.EVENT_RUN_CONTEXT)
    assert row["run_ids"] == [ctx.run_id]
    assert row["pipeline"] == "pipe-gaps"
    runstate.clear_active_run_id()


def test_finish_writes_the_finished_row(session, run_log):
    ns = argparse.Namespace(experiment_id="exp1", modes=["1_bf", "2_bfd"], runner="docker")
    runlog._remember_parsed(ns)
    ns.run_id = "filled-after-parsing"
    runlog.note_run_context(_ctx("rid01"), pipeline="pipe-gaps")
    runlog.record_comparison("p.d.a", "p.d.b", rc=1, started_at=T0,
                             summary={"rows_in_both_with_differences": 2})
    runlog.note("plan", {"variants": 3})
    runlog.finish(result=1)

    (row,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert row["status"] == runlog.STATUS_FAILED
    assert row["exit_code"] == 1
    assert row["experiment_id"] == "exp1"
    assert row["run_ids"] == ["rid01"]
    assert row["pipeline"] == "pipe-gaps"
    assert row["pipeline_commit"] == "abc1234"
    assert row["comparisons_different"] == 1
    assert row["comparisons_identical"] == 0
    assert row["duration_s"] >= 0
    config = _json(row, "config")
    assert config["modes"] == ["1_bf", "2_bfd"]
    assert config["run_id"] == "filled-after-parsing"  # as the workflow left it
    details = _json(row, "details")
    assert details["notes"] == {"plan": {"variants": 3}}
    assert details["units"] == {"comparison:different": 1}
    # runner docker: no Dataflow job to look for
    assert not _rows(run_log, event=runlog.EVENT_DATAFLOW)
    assert not Path(os.environ[runlog.RUN_IDS_FILE_ENV]).exists()


def test_finish_records_an_uncaught_exception(session, run_log):
    try:
        raise RuntimeError("boom at /home/someone")
    except RuntimeError as exc:
        error = exc
    runlog.finish(error=error)
    (row,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert row["status"] == runlog.STATUS_ERROR
    assert row["error_class"] == "RuntimeError"
    assert "boom" in row["error_message"]
    assert "RuntimeError: boom" in _json(row, "details")["traceback"]


def test_finish_records_a_cancelled_run_and_skips_the_dataflow_collection(session, run_log):
    runlog.note_run_context(_ctx("rid01"))
    runstate.request_stop("SIGTERM: the run is being cancelled")
    with patch.object(dataflow_jobs, "collect") as collect:
        runlog.finish(error=SystemExit(143))
    collect.assert_not_called()
    (row,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert row["status"] == runlog.STATUS_CANCELLED
    assert row["exit_code"] == 143
    (dataflow,) = _rows(run_log, event=runlog.EVENT_DATAFLOW)
    assert "cancelled" in _json(dataflow, "details")["note"]


def _job(run_id="rid01") -> dataflow_jobs.JobRecord:
    return dataflow_jobs.JobRecord(
        job_id="2026-12-11_01_00_00-1", name="dit-pipe-gaps-detect-exp-1-bf", region="us-central1",
        state="JOB_STATE_DONE", create_time=T0, start_time=T0,
        end_time=T0 + timedelta(minutes=5), labels={"dit_run_id": run_id, "dit_mode": "1_bf"},
        machine_type="e2-standard-4", disk_size_gb=50, num_workers=1, max_workers=4,
        metrics={"TotalVcpuTime": 1165.0, "TotalMemoryUsage": 4773305.0, "TotalPdUsage": 14566.0,
                 "TotalShuffleDataProcessed": 1.286},
        peak_workers=2, pool_started=T0 + timedelta(seconds=33),
        pool_stopped=T0 + timedelta(minutes=4),
        stages=[{"stage": "F1", "steps": ["ReadMessages"], "state": "succeeded",
                 "start": (T0 + timedelta(seconds=40)).isoformat(),
                 "end": (T0 + timedelta(seconds=70)).isoformat(), "seconds": 30.0}],
    )


def test_during_a_stop_unit_rows_wait_until_the_finished_row_is_written(session, run_log):
    runstate.set_active_run_id("rid01")
    runstate.request_stop("SIGTERM: the run is being cancelled")
    with pytest.raises(SystemExit):
        with dit_workflow.outputs_expire(["p.d.a"], label="1_bf"):
            raise SystemExit(143)
    runlog.record_comparison("p.d.a", "p.d.b", rc=0, started_at=T0, summary={})
    assert not _rows(run_log, table=runlog.RUN_UNITS_TABLE)  # deferred, not written

    runlog.finish(error=SystemExit(143))
    after_start = [table for table, row in run_log if row.get("event") != runlog.EVENT_STARTED]
    # The finished row first, then the two deferred unit rows.
    assert after_start == [runlog.RUN_LOG_TABLE, runlog.RUN_UNITS_TABLE,
                           runlog.RUN_UNITS_TABLE]
    (finished,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert finished["status"] == runlog.STATUS_CANCELLED
    units = _rows(run_log, table=runlog.RUN_UNITS_TABLE)
    assert [u["kind"] for u in units] == [runlog.KIND_EXECUTION, runlog.KIND_COMPARISON]
    runstate.clear_active_run_id()


def test_a_child_writes_its_units_at_once_even_during_a_stop(monkeypatch, run_log):
    monkeypatch.setenv(runlog.INVOCATION_ENV, "parent123456")
    runstate.request_stop("SIGTERM: x")
    runlog.record_execution("binding", run_id="r", status=runlog.UNIT_FAILED, started_at=T0)
    assert len(_rows(run_log, kind=runlog.KIND_EXECUTION)) == 1


@pytest.mark.parametrize(("env", "budget"), [
    ({}, runlog.LOCAL_DATAFLOW_BUDGET_S),
    ({"BUILD_ID": "b1"}, runlog.DEFAULT_DATAFLOW_BUDGET_S),
    ({"BUILD_ID": "b1", runlog.DATAFLOW_BUDGET_ENV: "7"}, 7.0),
    ({runlog.DATAFLOW_BUDGET_ENV: "0"}, 0.0),
    ({runlog.DATAFLOW_BUDGET_ENV: "x"}, runlog.LOCAL_DATAFLOW_BUDGET_S),
])
def test_the_dataflow_budget_is_shorter_off_cloud_build(env, budget):
    assert runlog.dataflow_budget(env) == budget


def test_slow_environment_facts_do_not_hold_the_start(tmp_path, run_log, monkeypatch):
    import threading

    gate = threading.Event()
    monkeypatch.setattr(runlog, "STARTED_DEADLINE_S", 0.2)
    monkeypatch.setattr(runlog, "environment_details", lambda environ: gate.wait(10) or {})
    assert runlog.start(tmp_path / "wf.py", []) is not None
    (row,) = _rows(run_log, event=runlog.EVENT_STARTED)
    assert "environment details" in _json(row, "details")["problem"]
    gate.set()


def test_the_started_row_has_the_tighter_deadline(tmp_path, monkeypatch):
    deadlines = []
    monkeypatch.setattr(runlog, "_insert_rows",
                        lambda t, r, i, deadline=None: deadlines.append(deadline) or True)
    runlog.start(tmp_path / "wf.py", [])
    assert deadlines == [runlog.STARTED_DEADLINE_S]


def test_finish_collects_the_runs_dataflow_jobs(session, run_log, monkeypatch):
    monkeypatch.setenv(runlog.DATAFLOW_BUDGET_ENV, "45")
    runlog._remember_parsed(argparse.Namespace(dataflow_region="europe-west1",
                                               runner="dataflow"))
    runlog.note_run_context(_ctx("rid01"))
    calls = []

    def fake_collect(run_ids, **kwargs):
        calls.append((list(run_ids), kwargs))
        return dataflow_jobs.Collection(jobs=[_job()], listed=40, candidates=3)

    monkeypatch.setattr(dataflow_jobs, "collect", fake_collect)
    runlog.finish(result=0)

    ((ids, kwargs),) = calls
    assert ids == ["rid01"]
    assert kwargs["region"] == "europe-west1"
    assert kwargs["budget_s"] == 45.0
    (row,) = _rows(run_log, runlog.RUN_UNITS_TABLE, kind=runlog.KIND_DATAFLOW_JOB)
    assert row["run_id"] == "rid01"
    assert row["status"] == "done"
    assert row["duration_s"] == 300.0
    assert row["machine_type"] == "e2-standard-4"
    assert row["max_workers"] == 4
    assert row["peak_workers"] == 2
    assert row["vcpu_seconds"] == 1165.0
    assert row["memory_gb_seconds"] == round(4773305.0 / 1024, 3)
    details = _json(row, "details")
    assert details["labels"]["dit_mode"] == "1_bf"
    assert details["worker_pool"]["startup_s"] == 33.0
    assert details["steps"]["ReadMessages"]["seconds"] == 30.0
    assert details["collected_by"] == "dit run"
    (event,) = _rows(run_log, event=runlog.EVENT_DATAFLOW)
    assert event["dataflow_jobs"] == 1
    assert _json(event, "details")["complete"] is True


def test_finish_reads_the_run_ids_of_child_processes(session, run_log, monkeypatch):
    with open(os.environ[runlog.RUN_IDS_FILE_ENV], "a") as f:
        f.write("childrid\n")
    seen = []
    monkeypatch.setattr(dataflow_jobs, "collect",
                        lambda run_ids, **kw: seen.append(list(run_ids))
                        or dataflow_jobs.Collection())
    runlog.finish(result=0)
    assert seen == [["childrid"]]
    (row,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert row["run_ids"] == ["childrid"]


@pytest.mark.parametrize("runner", ["docker", "DirectRunner"])
def test_a_local_runner_submits_no_job_so_none_is_looked_for(session, run_log, runner):
    runlog._remember_parsed(argparse.Namespace(runner=runner))
    runlog.note_run_context(_ctx())
    with patch.object(dataflow_jobs, "collect") as collect:
        runlog.finish(result=0)
    collect.assert_not_called()


def test_a_zero_budget_skips_the_collection(session, run_log, monkeypatch):
    monkeypatch.setenv(runlog.DATAFLOW_BUDGET_ENV, "0")
    runlog.note_run_context(_ctx())
    with patch.object(dataflow_jobs, "collect") as collect:
        runlog.finish(result=0)
    collect.assert_not_called()
    (event,) = _rows(run_log, event=runlog.EVENT_DATAFLOW)
    assert "skipped" in _json(event, "details")["note"]


def test_no_collection_once_a_table_cannot_be_written(session, run_log, monkeypatch):
    # E.g. before the migration is applied: rows would go nowhere, so Dataflow
    # is not read for up to the budget.
    runlog.note_run_context(_ctx())
    monkeypatch.setitem(runlog._writer.broken, runlog.RUN_UNITS_TABLE, "NotFound")
    with patch.object(dataflow_jobs, "collect") as collect:
        runlog.finish(result=0)
    collect.assert_not_called()


def test_the_real_collection_failing_is_only_a_row(session, run_log):
    # conftest makes the Dataflow session refuse to be built: a run on a
    # machine without credentials.
    runlog.note_run_context(_ctx())
    runlog.finish(result=0)
    (event,) = _rows(run_log, event=runlog.EVENT_DATAFLOW)
    details = _json(event, "details")
    assert details["complete"] is False
    assert "tests never call the Dataflow API" in details["problems"][0]


def test_finish_never_raises(session, monkeypatch):
    monkeypatch.setattr(runlog, "finished_row", lambda *a, **k: 1 / 0)
    runlog.finish(result=0)  # logged as a warning, nothing raised


# --------------------------------------------------------------------------
# Attached child processes
# --------------------------------------------------------------------------

def test_a_child_started_by_python_logs_under_the_parents_invocation(monkeypatch, run_log):
    monkeypatch.setenv(runlog.INVOCATION_ENV, "parent123456")
    runlog.record_execution("binding-a", run_id="r", status=runlog.UNIT_SUCCEEDED,
                            started_at=T0)
    (row,) = _rows(run_log, kind=runlog.KIND_EXECUTION)
    assert row["invocation_id"] == "parent123456"
    runlog.finish(result=0)  # a child never writes the parent's finished row
    assert not _rows(run_log, event=runlog.EVENT_FINISHED)


# --------------------------------------------------------------------------
# The writer
# --------------------------------------------------------------------------

class FakeClient:
    """``insert_rows_json`` that raises or rejects as told, call by call."""

    def __init__(self, outcomes=()):
        self.outcomes, self.calls = list(outcomes), []

    def insert_rows_json(self, table, rows, **kwargs):
        self.calls.append((table, list(rows), kwargs))
        outcome = self.outcomes.pop(0) if self.outcomes else []
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class HttpError(Exception):
    """Stands in for a ``google.api_core`` exception: the status is ``code``."""

    def __init__(self, code, message="x"):
        super().__init__(message)
        self.code = code


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _writer(outcomes=()):
    clock = Clock()
    writer = runlog._Writer(clock=clock)
    writer._client = FakeClient(outcomes)
    return writer, clock


def test_the_writer_streams_with_a_deadline_and_unknown_values_ignored():
    writer, _ = _writer()
    assert writer.insert("p.d.t", [{"a": 1}], ["id1"])
    ((table, rows, kwargs),) = writer._client.calls
    assert kwargs["ignore_unknown_values"] is True
    assert kwargs["timeout"] == runlog.WRITE_TIMEOUT_S
    assert kwargs["row_ids"] == ["id1"]
    assert kwargs["retry"] is not None


@pytest.mark.parametrize("error", [HttpError(404, "Not found: Table"), HttpError(403),
                                   HttpError(400), type("DefaultCredentialsError",
                                                        (Exception,), {})("no ADC")])
def test_a_permanent_error_switches_the_table_off_for_the_process(error, caplog):
    writer, clock = _writer([error])
    assert not writer.insert("p.d.t", [{"a": 1}], ["1"])
    clock.now += 10_000
    assert not writer.insert("p.d.t", [{"a": 2}], ["2"])
    assert len(writer._client.calls) == 1  # never tried again
    assert "p.d.t" in writer.broken
    assert sum("RUN LOG: cannot write" in r.message for r in caplog.records) == 1
    assert writer.insert("p.d.other", [{"a": 3}], ["3"])  # other tables go on


def test_a_transient_error_keeps_the_rows_and_retries_after_the_cool_off():
    writer, clock = _writer([HttpError(503, "backend"), []])
    assert not writer.insert("p.d.t", [{"a": 1}], ["1"])   # fails, kept
    assert not writer.insert("p.d.t", [{"a": 2}], ["2"])   # cooling off: kept, not sent
    assert len(writer._client.calls) == 1
    clock.now += runlog.COOL_OFF_S + 1
    assert writer.insert("p.d.t", [{"a": 3}], ["3"])       # all three in one write
    rows, ids = writer._client.calls[-1][1], writer._client.calls[-1][2]["row_ids"]
    assert rows == [{"a": 1}, {"a": 2}, {"a": 3}]
    assert ids == ["1", "2", "3"]  # insert ids kept: a landed retry is deduplicated
    assert "p.d.t" not in writer.broken
    assert writer.pending.get("p.d.t") in (None, [])


def test_a_timeout_is_transient():
    writer, _ = _writer([TimeoutError("no answer")])
    assert not writer.insert("p.d.t", [{"a": 1}], ["1"])
    assert "p.d.t" not in writer.broken
    assert writer.pending["p.d.t"] == [({"a": 1}, "1")]


def test_too_much_time_in_failed_writes_switches_the_table_off(monkeypatch):
    writer, clock = _writer([HttpError(503)] * 10)

    def slow_failure(*a, **k):
        clock.now += 25
        raise HttpError(503)

    monkeypatch.setattr(writer._client, "insert_rows_json", slow_failure)
    for _ in range(3):
        writer.insert("p.d.t", [{"a": 1}], ["1"])
        clock.now += runlog.COOL_OFF_S + 1
    assert "p.d.t" in writer.broken  # 75 s spent > MAX_FAILED_WRITE_S
    assert "p.d.t" not in writer.pending


def test_pending_rows_are_capped():
    writer, clock = _writer([HttpError(503)])
    writer.insert("p.d.t", [{"a": 0}], ["0"])
    for i in range(runlog.MAX_PENDING_ROWS + 10):
        writer.insert("p.d.t", [{"a": i}], [str(i)])
    assert len(writer.pending["p.d.t"]) == runlog.MAX_PENDING_ROWS


def _invalid(index, message="bad value"):
    return {"index": index, "errors": [{"reason": "invalid", "location": "details",
                                        "message": message}]}


def test_a_row_rejected_as_invalid_is_dropped_loudly_and_the_table_stays_on(caplog):
    writer, _ = _writer([[_invalid(0)]])
    assert not writer.insert("p.d.t", [{"event": "finished"}], ["1"])
    assert "p.d.t" not in writer.broken
    assert writer.pending.get("p.d.t") in (None, [])  # dropped, not retried
    (record,) = [r for r in caplog.records if "RUN LOG ROW REJECTED" in r.message]
    assert record.levelname == "ERROR"
    assert "details: bad value" in record.message and "finished" in record.message
    kwargs = writer._client.calls[0][2]
    assert kwargs["skip_invalid_rows"] is True  # the request's valid rows land


def test_a_mixed_batch_lands_its_good_rows():
    writer, _ = _writer([[_invalid(1)]])
    assert not writer.insert("p.d.t", [{"a": 0}, {"a": 1}, {"a": 2}], ["0", "1", "2"])
    assert len(writer._client.calls) == 1  # one request; rows 0 and 2 landed in it
    assert writer.pending.get("p.d.t") in (None, [])
    assert "p.d.t" not in writer.broken


def test_pending_rows_are_not_poisoned_by_one_bad_row():
    writer, clock = _writer([HttpError(503), [_invalid(2)]])
    writer.insert("p.d.t", [{"a": 0}, {"a": 1}], ["0", "1"])  # transient: kept
    clock.now += runlog.COOL_OFF_S + 1
    writer.insert("p.d.t", [{"a": "bad"}], ["2"])              # kept rows + one bad row
    rows = writer._client.calls[-1][1]
    assert rows == [{"a": 0}, {"a": 1}, {"a": "bad"}]          # sent together
    assert writer.pending.get("p.d.t") in (None, [])           # 0 and 1 landed
    assert "p.d.t" not in writer.broken
    assert writer.insert("p.d.t", [{"a": 3}], ["3"])           # the table goes on


def test_invalid_rows_in_two_requests_in_a_row_switch_the_table_off():
    writer, _ = _writer([[_invalid(0)], [], [_invalid(0)], [_invalid(0)]])
    writer.insert("p.d.t", [{"a": 0}], ["0"])
    writer.insert("p.d.t", [{"a": 1}], ["1"])   # a clean request resets the count
    writer.insert("p.d.t", [{"a": 2}], ["2"])
    assert "p.d.t" not in writer.broken
    writer.insert("p.d.t", [{"a": 3}], ["3"])
    assert "p.d.t" in writer.broken


def test_rows_failing_for_a_backend_error_are_kept_and_retried(caplog):
    writer, clock = _writer([[{"index": 1, "errors": [{"reason": "backendError"}]}], []])
    writer.insert("p.d.t", [{"a": 0}, {"a": 1}], ["0", "1"])
    assert "p.d.t" not in writer.broken
    assert writer.pending["p.d.t"] == [({"a": 1}, "1")]  # only the row that failed
    assert any("did not take" in r.message for r in caplog.records)
    clock.now += runlog.COOL_OFF_S + 1
    assert writer.insert("p.d.t", [], [])
    assert writer._client.calls[-1][1] == [{"a": 1}]


def test_the_failed_write_budget_bounds_consecutive_trouble_only(monkeypatch):
    writer, clock = _writer()
    outcomes = iter([25, None, 25, None, 25, None, 25])  # failing 25 s, then a success

    def insert(*a, **k):
        seconds = next(outcomes)
        if seconds is None:
            return []
        clock.now += seconds
        raise HttpError(503)

    monkeypatch.setattr(writer._client, "insert_rows_json", insert)
    for _ in range(7):
        writer.insert("p.d.t", [{"a": 1}], ["1"])
        clock.now += runlog.COOL_OFF_S + 1
    # 100 s of failures in all, but never more than 25 s in a row.
    assert "p.d.t" not in writer.broken


def test_inserts_are_chunked_by_rows_and_bytes():
    writer, _ = _writer()
    rows = [{"a": i} for i in range(runlog.WRITE_BATCH_ROWS * 2 + 5)]
    assert writer.insert("p.d.t", rows, [str(i) for i in range(len(rows))])
    assert [len(c[1]) for c in writer._client.calls] == [
        runlog.WRITE_BATCH_ROWS, runlog.WRITE_BATCH_ROWS, 5]


def test_chunk_rows_respects_the_byte_limit():
    big = {"x": "y" * 1000}
    chunks = runlog.chunk_rows([(big, str(i)) for i in range(10)], max_rows=100,
                               max_bytes=3500)
    assert [len(c) for c in chunks] == [3, 3, 3, 1]
    alone = runlog.chunk_rows([({"x": "y" * 9000}, "1"), (big, "2")], max_rows=100,
                              max_bytes=3500)
    assert [len(c) for c in alone] == [1, 1]  # a larger row goes alone


def test_a_transient_failure_mid_way_keeps_the_unsent_chunks():
    writer, _ = _writer([[], HttpError(503)])
    rows = [{"a": i} for i in range(runlog.WRITE_BATCH_ROWS * 3)]
    writer.insert("p.d.t", rows, [str(i) for i in range(len(rows))])
    assert len(writer._client.calls) == 2
    assert len(writer.pending["p.d.t"]) == runlog.WRITE_BATCH_ROWS * 2  # chunks 2 and 3


def test_classify_row_errors():
    errors = [_invalid(0, "too big"), {"index": 2, "errors": [{"reason": "backendError"}]},
              {"index": 1, "errors": []}]
    invalid, transient, problems = runlog.classify_row_errors(errors, 3)
    assert invalid == {0: "details: too big"}
    assert transient == {1, 2}  # 1: no usable reason, kept rather than dropped
    assert problems == []


@pytest.mark.parametrize("unreadable", [
    {"errors": [{"reason": "invalid"}]},                 # invalid, but no index
    {"index": 9, "errors": [{"reason": "invalid"}]},     # index out of range
    {"index": True, "errors": [{"reason": "invalid"}]},  # not an index
    "junk",                                              # not a mapping
])
def test_an_error_naming_no_row_keeps_the_whole_request(unreadable):
    invalid, transient, problems = runlog.classify_row_errors([unreadable], 3)
    assert invalid == {}               # nothing dropped
    assert transient == {0, 1, 2}      # nothing counted as landed
    assert len(problems) == 1


def test_a_readable_invalid_row_is_still_dropped_next_to_an_unreadable_error():
    invalid, transient, _ = runlog.classify_row_errors([_invalid(1), "junk"], 3)
    assert invalid == {1: "details: bad value"}
    assert transient == {0, 2}


def test_the_writer_keeps_the_rows_of_an_error_it_cannot_read(caplog):
    writer, _ = _writer([[{"errors": [{"reason": "invalid", "message": "?"}]}]])
    assert not writer.insert("p.d.t", [{"a": 0}, {"a": 1}], ["0", "1"])
    assert writer.pending["p.d.t"] == [({"a": 0}, "0"), ({"a": 1}, "1")]
    assert "p.d.t" not in writer.broken
    assert writer.schema_rejections.get("p.d.t") is None  # not a rejection
    assert any("naming no row" in r.message and r.levelname == "WARNING"
               for r in caplog.records)
    assert not any("RUN LOG ROW REJECTED" in r.message for r in caplog.records)


def test_a_backlog_split_into_chunks_counts_as_one_rejection():
    # Three chunks, each with an invalid row: one logical write, one rejection.
    n = runlog.WRITE_BATCH_ROWS
    writer, _ = _writer([[_invalid(0)], [_invalid(0)], [_invalid(0)], [_invalid(0)]])
    rows = [{"a": i} for i in range(n * 3)]
    writer.insert("p.d.t", rows, [str(i) for i in range(len(rows))])
    assert len(writer._client.calls) == 3
    assert "p.d.t" not in writer.broken
    assert writer.schema_rejections["p.d.t"] == 1
    writer.insert("p.d.t", [{"a": "x"}], ["x"])  # a second write in a row
    assert "p.d.t" in writer.broken


def test_dropping_held_rows_beyond_the_cap_warns_with_the_count(caplog):
    writer, _ = _writer()
    writer._keep("p.d.t", [({"a": i}, str(i)) for i in range(runlog.MAX_PENDING_ROWS)])
    assert not any("dropped" in r.message for r in caplog.records)
    writer._keep("p.d.t", [({"a": "x"}, "x"), ({"a": "y"}, "y"), ({"a": "z"}, "z")])
    (record,) = [r for r in caplog.records if "held row(s)" in r.message]
    assert record.levelname == "WARNING"
    assert "3 held row(s)" in record.message
    assert len(writer.pending["p.d.t"]) == runlog.MAX_PENDING_ROWS
    assert writer.pending["p.d.t"][-1] == ({"a": "z"}, "z")  # the newest kept


def test_a_later_chunk_does_not_clear_a_cool_off_set_by_an_earlier_one():
    n = runlog.WRITE_BATCH_ROWS
    # Chunk 1: one row fails for a backend error (kept, cool-off); chunk 2 lands.
    writer, clock = _writer([[{"index": 0, "errors": [{"reason": "backendError"}]}], []])
    rows = [{"a": i} for i in range(n + 5)]
    writer.insert("p.d.t", rows, [str(i) for i in range(len(rows))])
    assert len(writer._client.calls) == 2
    assert writer.cooling("p.d.t")
    assert writer.cooling_until["p.d.t"] == clock.now + runlog.COOL_OFF_S
    assert writer.pending["p.d.t"] == [({"a": 0}, "0")]


def test_flush_sends_pending_rows_despite_the_cool_off():
    writer, _ = _writer([HttpError(503), []])
    writer.insert("p.d.t", [{"a": 1}], ["1"])
    assert writer.flush("p.d.t")
    assert writer._client.calls[-1][1] == [{"a": 1}]
    assert not writer.flush("p.d.t")  # nothing left


def test_a_hung_insert_ends_at_the_deadline(monkeypatch):
    import threading

    release = threading.Event()
    writer, _ = _writer()
    monkeypatch.setattr(writer._client, "insert_rows_json",
                        lambda *a, **k: release.wait(10) and [])
    assert not writer.insert("p.d.t", [{"a": 1}], ["1"], deadline=0.2)
    assert "p.d.t" not in writer.broken  # transient
    release.set()


def test_is_permanent():
    assert runlog.is_permanent(HttpError(404))
    assert runlog.is_permanent(HttpError(401))
    assert not runlog.is_permanent(HttpError(500))
    assert not runlog.is_permanent(HttpError(429))
    assert not runlog.is_permanent(ConnectionError("reset"))
    assert not runlog.is_permanent(TimeoutError())


def test_write_batches_rows(monkeypatch):
    batches = []
    monkeypatch.setattr(runlog, "_insert_rows",
                        lambda table, rows, ids, **kw: batches.append((len(rows), len(ids)))
                        or True)
    rows = [{"invocation_id": "i"} for _ in range(runlog.WRITE_BATCH_ROWS + 5)]
    assert runlog._write("p.d.t", rows) == len(rows)
    assert batches == [(runlog.WRITE_BATCH_ROWS,) * 2, (5, 5)]


def test_write_never_raises(monkeypatch):
    monkeypatch.setattr(runlog, "_insert_rows", lambda *a, **k: 1 / 0)
    assert runlog._write("p.d.t", [{"invocation_id": "i"}]) == 0


def _real_writer(monkeypatch, outcomes):
    writer, clock = _writer(outcomes)
    monkeypatch.setattr(runlog, "_writer", writer)
    monkeypatch.setattr(runlog, "_insert_rows", lambda t, r, i, **k: writer.insert(t, r, i, **k))
    return writer, clock


def test_finish_sends_unit_rows_held_after_a_transient_failure(tmp_path, run_log, monkeypatch):
    # started lands; the execution row fails (held); finish lands finished, then
    # must send the held execution row itself.
    writer, _ = _real_writer(monkeypatch, [[], HttpError(503), [], []])
    runlog.start(tmp_path / "workflows" / "x" / "wf.py", [])
    runlog.record_execution("1_bf", run_id="r", status=runlog.UNIT_SUCCEEDED, started_at=T0)
    assert writer.pending[runlog.RUN_UNITS_TABLE]
    runlog.finish(result=0)
    sent_units = [row for table, rows, _ in writer._client.calls[2:]
                  if table == runlog.RUN_UNITS_TABLE for row in rows]
    assert [r["kind"] for r in sent_units] == [runlog.KIND_EXECUTION]
    assert writer.pending.get(runlog.RUN_UNITS_TABLE) in (None, [])


def test_no_collection_while_the_unit_table_cools_off(tmp_path, run_log, monkeypatch):
    # The execution row fails, and so does finish's retry of it: the unit table
    # cools off, so Dataflow is not read for rows that would only pile up.
    writer, _ = _real_writer(monkeypatch, [[], [], HttpError(503), [], HttpError(503), []])
    runlog.start(tmp_path / "workflows" / "x" / "wf.py", [])
    runlog.note_run_context(_ctx())
    runlog.record_execution("1_bf", run_id="rid01", status=runlog.UNIT_SUCCEEDED,
                            started_at=T0)
    with patch.object(dataflow_jobs, "collect") as collect:
        runlog.finish(result=0)
    collect.assert_not_called()
    events = [row.get("event") for table, rows, _ in writer._client.calls
              if table == runlog.RUN_LOG_TABLE for row in rows]
    assert runlog.EVENT_DATAFLOW in events


def test_finish_sends_a_held_run_log_row_once_its_cool_off_is_over(
        tmp_path, run_log, monkeypatch):
    # The dataflow event row fails; writing the job rows takes past the
    # cool-off; finish's last flush then lands the held event row.
    writer, clock = _real_writer(monkeypatch, [])
    calls = []

    def insert(table, rows, **kwargs):
        calls.append((table, [r.get("event") or r.get("kind") for r in rows]))
        if table == runlog.RUN_LOG_TABLE and rows[0].get("event") == runlog.EVENT_DATAFLOW \
                and not any(c == (table, [runlog.EVENT_DATAFLOW]) for c in calls[:-1]):
            raise HttpError(503)
        if table == runlog.RUN_UNITS_TABLE:
            clock.now += runlog.COOL_OFF_S + 1
        return []

    monkeypatch.setattr(writer._client, "insert_rows_json", insert)
    monkeypatch.setattr(dataflow_jobs, "collect",
                        lambda run_ids, **kw: dataflow_jobs.Collection(jobs=[_job()]))
    runlog.start(tmp_path / "workflows" / "x" / "wf.py", [])
    runlog.note_run_context(_ctx())
    runlog.finish(result=0)
    dataflow_writes = [c for c in calls if c == (runlog.RUN_LOG_TABLE, [runlog.EVENT_DATAFLOW])]
    assert len(dataflow_writes) == 2  # failed once, then sent by the last flush
    assert writer.pending.get(runlog.RUN_LOG_TABLE) in (None, [])


def test_every_row_carries_its_insert_id_as_row_id(monkeypatch):
    seen = []
    monkeypatch.setattr(runlog, "_insert_rows",
                        lambda t, rows, ids, **k: seen.append((rows, ids)) or True)
    runlog._write("p.d.t", [{"invocation_id": "i"}, {"invocation_id": "i"}])
    ((rows, ids),) = seen
    assert [r["row_id"] for r in rows] == ids
    assert len(set(ids)) == 2


def test_a_transient_failure_of_the_started_row_does_not_skip_the_collection(
        tmp_path, run_log, monkeypatch):
    # The real writer, with a client that fails once (transiently), then works.
    writer, _ = _writer([HttpError(503), [], [], [], []])
    monkeypatch.setattr(runlog, "_writer", writer)
    monkeypatch.setattr(runlog, "_insert_rows", lambda t, r, i, **k: writer.insert(t, r, i, **k))
    runlog.start(tmp_path / "workflows" / "x" / "wf.py", [])
    runlog.note_run_context(_ctx())  # cooling off: kept with the started row
    seen = []
    monkeypatch.setattr(dataflow_jobs, "collect",
                        lambda run_ids, **kw: seen.append(list(run_ids))
                        or dataflow_jobs.Collection())
    runlog.finish(result=0)
    assert seen == [["rid01"]]
    first, second = writer._client.calls[0][1], writer._client.calls[1][1]
    assert [r["event"] for r in first] == [runlog.EVENT_STARTED]  # failed: kept
    # The finished write carries the started and run_context rows kept since.
    assert [r["event"] for r in second] == [
        runlog.EVENT_STARTED, runlog.EVENT_RUN_CONTEXT, runlog.EVENT_FINISHED,
    ]


# --------------------------------------------------------------------------
# Units from the shared library code
# --------------------------------------------------------------------------

def test_outputs_expire_writes_an_execution_row(session, run_log):
    runstate.set_active_run_id("rid01")
    with dit_workflow.outputs_expire(["p.d.a", "p.d.b"], label="1_bf"):
        pass
    with pytest.raises(ValueError):
        with dit_workflow.outputs_expire(["p.d.c"], label="2_bfd"):
            raise ValueError("variant failed")
    with dit_workflow.outputs_expire(["p.d.d"], label="quiet", log_unit=False):
        pass

    rows = _rows(run_log, kind=runlog.KIND_EXECUTION)
    assert [(r["unit"], r["status"]) for r in rows] == [
        ("1_bf", runlog.UNIT_SUCCEEDED), ("2_bfd", runlog.UNIT_FAILED),
    ]
    assert rows[0]["output_tables"] == ["p.d.a", "p.d.b"]
    assert rows[0]["run_id"] == "rid01"
    assert _json(rows[1], "details")["error_class"] == "ValueError"
    runstate.clear_active_run_id()


def _key() -> CacheKey:
    return CacheKey(pipeline_commit="abc1234", worker_image_digest="img@sha256:00",
                    workflow_file_sha1="wfsha1", params={"mode": "1_bf"})


def _run_with_cache(*, execute_fn, cached=None, written=None, **kwargs):
    written = [] if written is None else written
    with (
        patch.object(dit_workflow, "read_cache", return_value=cached),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True, True]),
        patch.object(dit_workflow, "expires_at_for", return_value=T0 + timedelta(days=30)),
        patch.object(dit_workflow, "write_cache", side_effect=written.append),
    ):
        return dit_workflow.run_with_cache(
            execute_fn, ctx=_ctx(), workflow="w.py", pipeline="p", experiment_id="exp",
            cache_key=_key(), output_fqn="p.d.view", extra_output_tables=["p.d.table"],
            execute_kwargs={}, log_label="1_bf", **kwargs,
        )


def test_run_with_cache_writes_one_execution_row_per_outcome(session, run_log):
    _run_with_cache(execute_fn=lambda: None)
    cached = SimpleNamespace(output_tables=["p.d.old_view", "p.d.old_table"], run_id="old")
    _run_with_cache(execute_fn=lambda: None, cached=cached)
    _run_with_cache(execute_fn=lambda: None, use_cache=False)

    rows = _rows(run_log, kind=runlog.KIND_EXECUTION)
    assert [(r["status"], _json(r, "details")["cache"]) for r in rows] == [
        (runlog.UNIT_SUCCEEDED, "miss"), (runlog.UNIT_CACHED, "hit"),
        (runlog.UNIT_SUCCEEDED, "bypass"),
    ]
    assert rows[0]["output_tables"] == ["p.d.view", "p.d.table"]
    assert rows[1]["output_tables"] == ["p.d.old_view", "p.d.old_table"]
    assert _json(rows[1], "details")["cached_run_id"] == "old"
    assert all(r["run_id"] == "rid01" for r in rows)


class Failed(Exception):
    pass


def test_run_with_cache_logs_a_failure_and_still_raises_it(session, run_log):
    written = []

    def fail():
        raise Failed("slice failed")

    with pytest.raises(Failed, match="slice failed"):
        _run_with_cache(execute_fn=fail, written=written, record_failures=(Failed,))
    with pytest.raises(RuntimeError, match="other"):
        _run_with_cache(execute_fn=lambda: (_ for _ in ()).throw(RuntimeError("other")),
                        written=written)

    rows = _rows(run_log, kind=runlog.KIND_EXECUTION)
    assert [r["status"] for r in rows] == [runlog.UNIT_FAILED, runlog.UNIT_FAILED]
    # The cache rows are as before: a failed row for a recorded failure only.
    assert [w.status for w in written] == [dit_workflow.STATUS_FAILED]


def test_the_failed_cache_row_is_written_before_the_log_row(session, run_log):
    def fail():
        raise Failed("slice failed")

    with pytest.raises(Failed):
        _run_with_cache(execute_fn=fail, record_failures=(Failed,),
                        written=_Recorder(run_log))
    order = [table for table, _ in run_log if table in ("dit_runs", runlog.RUN_UNITS_TABLE)]
    assert order == ["dit_runs", runlog.RUN_UNITS_TABLE]


class _Recorder(list):
    """Appends cache rows to the run-log list, to see the order of writes."""

    def __init__(self, run_log):
        super().__init__()
        self._run_log = run_log

    def append(self, row):
        self._run_log.append(("dit_runs", {"status": row.status}))
        super().append(row)


def test_the_log_does_not_change_the_cache_row(session, run_log):
    on: list = []
    _run_with_cache(execute_fn=lambda: None, written=on)
    runlog._reset()
    off: list = []
    _run_with_cache(execute_fn=lambda: None, written=off)

    def comparable(row):
        return {k: v for k, v in dataclasses.asdict(row).items()
                if k not in ("started_at", "finished_at")}

    assert [comparable(r) for r in on] == [comparable(r) for r in off]
    assert on[0].params == {"mode": "1_bf"}


def _fake_table_check(summary, returncode=0):
    def fake(cmd, check=False):
        (path,) = [a.split("=", 1)[1] for a in cmd if a.startswith("--output-json=")]
        if summary is not None:
            Path(path).write_text(json.dumps(summary))
        return SimpleNamespace(returncode=returncode)
    return fake


def test_compare_tables_writes_a_comparison_row_with_table_checks_counts(session, run_log):
    summary = {"total_rows_a": 10, "total_rows_b": 11, "rows_identical": 8,
               "rows_only_in_a": 0, "rows_only_in_b": 1, "rows_in_both_with_differences": 2,
               "verdict": "FAIL", "sample_rows": [{"row": "data"}]}
    with patch.object(compare.subprocess, "run", side_effect=_fake_table_check(summary, 1)):
        assert compare.compare_tables("p.d.a", "p.d.b", keys=["k"], exact=True) == 1

    (row,) = _rows(run_log, kind=runlog.KIND_COMPARISON)
    assert row["unit"] == "a vs b"
    assert row["status"] == runlog.COMPARISON_DIFFERENT
    assert (row["rows_a"], row["rows_b"], row["rows_identical"], row["rows_only_in_a"],
            row["rows_only_in_b"], row["rows_differing"]) == (10, 11, 8, 0, 1, 2)
    assert row["verdict"] == "FAIL"
    details = _json(row, "details")
    assert details["keys"] == ["k"]
    assert details["exact"] is True
    assert details["table_check_exit_code"] == 1
    assert "sample_rows" not in details["summary"]


def test_compare_tables_without_a_summary_is_an_error_row(session, run_log):
    with patch.object(compare.subprocess, "run", side_effect=_fake_table_check(None, 2)):
        assert compare.compare_tables("p.d.a", "p.d.b", keys=["k"]) == 2
    (row,) = _rows(run_log, kind=runlog.KIND_COMPARISON)
    assert row["status"] == runlog.COMPARISON_ERROR
    assert row["rows_a"] is None


def test_compare_tables_that_cannot_start_table_check_logs_an_error_row(session, run_log):
    with patch.object(compare.subprocess, "run",
                      side_effect=FileNotFoundError("table-check: not found")):
        with pytest.raises(FileNotFoundError):
            compare.compare_tables("p.d.a", "p.d.b", keys=["k"])
    (row,) = _rows(run_log, kind=runlog.KIND_COMPARISON)
    assert row["status"] == runlog.COMPARISON_ERROR
    assert _json(row, "details")["error_class"] == "FileNotFoundError"
    runlog.finish(result=1)
    (finished,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert finished["comparisons_error"] == 1


def test_compare_tables_returns_the_same_with_and_without_the_log(session, run_log):
    summary = {"rows_only_in_a": 0, "rows_only_in_b": 0, "rows_in_both_with_differences": 0}
    with patch.object(compare.subprocess, "run", side_effect=_fake_table_check(summary)):
        on = compare.compare_tables("p.d.a", "p.d.b", keys=["k"])
    runlog._reset()
    with patch.object(compare.subprocess, "run", side_effect=_fake_table_check(summary)):
        off = compare.compare_tables("p.d.a", "p.d.b", keys=["k"])
    assert on == off == 0


# --------------------------------------------------------------------------
# dit run
# --------------------------------------------------------------------------

WORKFLOW = """\
import argparse

PIPELINE_NAME = "demo-pipe"


def parse_args(argv):
    p = argparse.ArgumentParser()
    p.add_argument("--mode", default="1_bf")
    p.add_argument("--api-token", default="none")
    p.add_argument("--rc", type=int, default=0)
    p.add_argument("--boom", action="store_true")
    p.add_argument("--exit-message")
    return p.parse_args(argv)


def main(argv):
    args = parse_args(argv)
    args.resolved_later = "yes"
    if args.boom:
        raise RuntimeError("boom")
    if args.exit_message:
        raise SystemExit(args.exit_message)
    return args.rc
"""


@pytest.fixture()
def workflow_file(tmp_path, monkeypatch):
    monkeypatch.setenv("DIT_NO_CANCEL_ON_SIGTERM", "1")  # leave pytest's SIGTERM alone
    monkeypatch.setattr(sys, "path", list(sys.path))
    path = tmp_path / "workflows" / "demo" / "wf_runlog.py"
    path.parent.mkdir(parents=True)
    path.write_text(WORKFLOW)
    return path


@pytest.mark.parametrize(("args", "exit_code", "status"), [
    ([], 0, runlog.STATUS_SUCCEEDED),
    (["--rc", "1"], 1, runlog.STATUS_FAILED),
    (["--exit-message", "refused: no image"], 1, runlog.STATUS_FAILED),
])
def test_dit_run_logs_every_run_and_keeps_its_exit_code(workflow_file, run_log, args,
                                                        exit_code, status):
    result = CliRunner().invoke(cli.main, ["run", str(workflow_file), "--mode", "2_bfd",
                                           "--api-token", "s3cret", *args])
    assert result.exit_code == exit_code

    (started,) = _rows(run_log, event=runlog.EVENT_STARTED)
    (finished,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert started["invocation_id"] == finished["invocation_id"]
    assert started["workflow"] == "workflows/demo/wf_runlog.py"
    assert "s3cret" not in json.dumps(started)
    assert started["argv"][:4] == ["--mode", "2_bfd", "--api-token", runlog.REDACTED]
    assert finished["status"] == status
    assert finished["exit_code"] == exit_code
    assert finished["pipeline"] == "demo-pipe"  # the module's PIPELINE_NAME
    config = _json(finished, "config")
    assert config["mode"] == "2_bfd"
    assert config["api_token"] == runlog.REDACTED
    assert config["resolved_later"] == "yes"
    if args and args[0] == "--exit-message":
        assert finished["error_message"] == "refused: no image"


def test_dit_run_re_raises_the_workflows_exception_unchanged(workflow_file, run_log):
    result = CliRunner().invoke(cli.main, ["run", str(workflow_file), "--boom"])
    assert isinstance(result.exception, RuntimeError)
    assert str(result.exception) == "boom"
    (finished,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert finished["status"] == runlog.STATUS_ERROR
    assert finished["error_class"] == "RuntimeError"


def test_dit_run_works_when_every_write_fails(workflow_file, monkeypatch):
    monkeypatch.setattr(runlog, "_insert_rows", lambda *a: 1 / 0)
    result = CliRunner().invoke(cli.main, ["run", str(workflow_file), "--rc", "3"])
    assert result.exit_code == 3


def test_dit_run_without_a_main_still_exits_2(tmp_path, monkeypatch, run_log):
    monkeypatch.setenv("DIT_NO_CANCEL_ON_SIGTERM", "1")
    path = tmp_path / "no_main.py"
    path.write_text("X = 1\n")
    result = CliRunner().invoke(cli.main, ["run", str(path)])
    assert result.exit_code == 2
    (finished,) = _rows(run_log, event=runlog.EVENT_FINISHED)
    assert finished["exit_code"] == 2


# --------------------------------------------------------------------------
# dit runlog enrich
# --------------------------------------------------------------------------

def test_enrich_reads_the_invocation_and_appends_rows(run_log, monkeypatch):
    seen = []

    def fake_collect(run_ids, **kwargs):
        seen.append((list(run_ids), kwargs))
        return dataflow_jobs.Collection(jobs=[_job("rid09")])

    monkeypatch.setattr(dataflow_jobs, "collect", fake_collect)
    found = {"run_ids": ["rid09"], "since": T0, "until": None, "workflow": "workflows/w.py",
             "region": "us-east1"}
    assert runlog.enrich("inv1", lookup=lambda i: found) == 1

    ((ids, kwargs),) = seen
    assert ids == ["rid09"]
    assert kwargs["region"] == "us-east1"
    assert kwargs["since"] == T0
    assert kwargs["until"] > T0  # no finished row: until now
    (row,) = _rows(run_log, kind=runlog.KIND_DATAFLOW_JOB)
    assert row["invocation_id"] == "inv1"
    assert _json(row, "details")["collected_by"] == "enrich"


def test_enrich_needs_run_ids(run_log):
    with pytest.raises(ValueError, match="no rows"):
        runlog.enrich("unknown", lookup=lambda i: None)
    with pytest.raises(ValueError, match="no run id"):
        runlog.enrich("inv", lookup=lambda i: {"run_ids": [], "since": T0})


def test_enrich_with_run_ids_and_since_skips_the_lookup(run_log, monkeypatch):
    monkeypatch.setattr(dataflow_jobs, "collect", lambda run_ids, **kw: dataflow_jobs.Collection())

    def no_lookup(invocation):
        raise AssertionError("not called")

    assert runlog.enrich("inv", run_ids=["r1"], since=T0, lookup=no_lookup) == 0


def test_the_lookup_query_is_parameterised_and_capped():
    sql = runlog.lookup_query()
    assert "@invocation_id" in sql
    assert runlog.RUN_LOG_TABLE in sql
    assert runlog.LOOKUP_MAX_BYTES <= 1_000_000_000


def test_cli_enrich_passes_its_options(monkeypatch):
    calls = []
    monkeypatch.setattr(runlog, "enrich", lambda inv, **kw: calls.append((inv, kw)) or 2)
    result = CliRunner().invoke(cli.main, ["runlog", "enrich", "inv1", "--run-id", "r1",
                                           "--since", "2026-12-11T09:00:00",
                                           "--region", "us-east1"])
    assert result.exit_code == 0, result.output
    ((inv, kw),) = calls
    assert inv == "inv1"
    assert kw["run_ids"] == ("r1",)
    assert kw["since"] == T0
    assert kw["region"] == "us-east1"
    assert "2 Dataflow job row(s)" in result.output


def test_cli_enrich_reports_a_missing_invocation(monkeypatch):
    def missing(inv, **kw):
        raise ValueError("invocation x has no rows")

    monkeypatch.setattr(runlog, "enrich", missing)
    result = CliRunner().invoke(cli.main, ["runlog", "enrich", "x"])
    assert result.exit_code == 1
    assert "no rows" in result.output
