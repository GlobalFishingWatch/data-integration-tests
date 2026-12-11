"""Tests for ``dit.dataflow_jobs``: the parsers on synthetic Dataflow API
payloads (shaped as the API returned them on 2026-12-11, values made up), and
``collect`` against a fake session. The network is never used."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dit import dataflow_jobs as dj

T0 = datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)


def iso(dt: datetime, digits: int = 6) -> str:
    text = dt.strftime("%Y-%m-%dT%H:%M:%S.%f")
    return (text[:-6] + f"{dt.microsecond:06d}".ljust(digits, "0")[:digits]) + "Z"


def description(job_id="j1", name="dit-pipe-gaps-detect-exp-1-bf", run_id="rid01",
                created=T0, state="JOB_STATE_DONE", minutes=5):
    return {
        "id": job_id, "name": name, "location": "us-central1", "currentState": state,
        "createTime": iso(created), "startTime": iso(created),
        "currentStateTime": iso(created + timedelta(minutes=minutes)),
        "labels": {"dit_run_id": run_id, "dit_mode": "1_bf", "step": "detect"},
        "jobMetadata": {"sdkVersion": {"version": "2.71.0"}},
        "environment": {"workerPools": [{
            "kind": "harness", "machineType": "e2-standard-4", "diskSizeGb": 50,
            "numWorkers": 1, "autoscalingSettings": {"maxNumWorkers": 25},
            "workerHarnessContainerImage": "registry.example.invalid/img:tag",
        }]},
        "pipelineDescription": {"executionPipelineStage": [
            {"name": "F1", "componentTransform": [
                {"userName": "ReadMessages/Read"}, {"userName": "ReadMessages/Parse"}]},
            {"name": "F2", "componentTransform": [
                {"userName": "WriteGaps/Load"}, {"userName": "Detect/Group"}]},
        ]},
    }


METRICS = {"metrics": [
    {"name": {"origin": "dataflow/v1b3", "name": "TotalVcpuTime",
              "context": {"original_name": "Service-cpu_num_seconds"}}, "scalar": 1165},
    {"name": {"origin": "dataflow/v1b3", "name": "TotalVcpuTime",
              "context": {"original_name": "Service-cpu_num_seconds", "tentative": "true"}},
     "scalar": 999},
    {"name": {"origin": "dataflow/v1b3", "name": "TotalMemoryUsage",
              "context": {"original_name": "Service-mem_mb_seconds"}}, "scalar": 4773305},
    {"name": {"origin": "dataflow/v1b3", "name": "ElementCount",
              "context": {"original_name": "x", "output_user_name": "Read-out0"}}, "scalar": 7},
    {"name": {"origin": "dataflow/v1b3", "name": "TotalPdUsage",
              "context": {"original_name": "Service-pd_gb_seconds", "step": "s1"}},
     "scalar": 3},
    {"name": {"origin": "user", "name": "TotalPdUsage", "context": {}}, "scalar": 5},
]}

EXECUTION_DETAILS = {"stages": [
    {"stageId": "F2", "state": "EXECUTION_STATE_SUCCEEDED",
     "startTime": iso(T0 + timedelta(seconds=100)), "endTime": iso(T0 + timedelta(seconds=160))},
    {"stageId": "F1", "state": "EXECUTION_STATE_SUCCEEDED",
     "startTime": iso(T0 + timedelta(seconds=40)), "endTime": iso(T0 + timedelta(seconds=110))},
]}

MESSAGES = {
    "autoscalingEvents": [
        {"targetNumWorkers": "1", "eventType": "TARGET_NUM_WORKERS_CHANGED",
         "description": {"messageKey": "POOL_STARTUP_INITIATED"},
         "time": iso(T0 + timedelta(seconds=11), 9)},
        {"currentNumWorkers": "1", "eventType": "CURRENT_NUM_WORKERS_CHANGED",
         "description": {"messageKey": "POOL_STARTUP_COMPLETED"},
         "time": iso(T0 + timedelta(seconds=33), 9)},
        {"currentNumWorkers": "4", "eventType": "CURRENT_NUM_WORKERS_CHANGED",
         "description": {"messageKey": "AUTOSCALING"}, "time": iso(T0 + timedelta(seconds=90))},
        {"currentNumWorkers": "1", "eventType": "CURRENT_NUM_WORKERS_CHANGED",
         "description": {"messageKey": "POOL_SHUTDOWN_INITIATED"},
         "time": iso(T0 + timedelta(minutes=4))},
    ],
    "jobMessages": [
        {"messageImportance": "JOB_MESSAGE_ERROR", "messageText": "Workflow failed: x"},
        {"messageImportance": "JOB_MESSAGE_WARNING", "messageText": "ignored"},
    ],
}


# --------------------------------------------------------------------------
# Parsers
# --------------------------------------------------------------------------

@pytest.mark.parametrize(("text", "expected"), [
    ("2026-12-11T09:00:00Z", T0),
    ("2026-12-11T09:00:00.123456789Z", T0 + timedelta(microseconds=123456)),
    ("2026-12-11 10:00:00+01:00", T0),
    ("2026-12-11T10:00:00.5+0100", T0 + timedelta(microseconds=500000)),
    ("", None), (None, None), ("not a time", None),
])
def test_parse_time(text, expected):
    assert dj.parse_time(text) == expected


def test_parse_job_reads_state_times_labels_and_the_worker_pool():
    record = dj.parse_job(description())
    assert record.job_id == "j1"
    assert record.run_id == "rid01"
    assert record.short_state == "done"
    assert record.create_time == T0
    assert record.end_time == T0 + timedelta(minutes=5)
    assert record.duration_s == 300.0
    assert (record.machine_type, record.disk_size_gb, record.num_workers, record.max_workers) == \
        ("e2-standard-4", 50, 1, 25)
    assert record.worker_image == "registry.example.invalid/img:tag"
    assert record.sdk_version == "2.71.0"


def test_a_running_job_has_no_end_time():
    record = dj.parse_job(description(state="JOB_STATE_RUNNING"))
    assert record.end_time is None
    assert record.duration_s is None


def test_parse_job_tolerates_a_bare_summary():
    record = dj.parse_job({"id": "j9"}, region="us-east1")
    assert (record.job_id, record.region, record.machine_type, record.labels) == \
        ("j9", "us-east1", None, {})


def test_parse_metrics_keeps_final_job_level_totals_only():
    assert dj.parse_metrics(METRICS) == {"TotalVcpuTime": 1165.0, "TotalMemoryUsage": 4773305.0}
    assert dj.parse_metrics({}) == {}


def test_stage_steps_and_execution_details():
    steps = dj._stage_steps(description())
    assert steps == {"F1": ["ReadMessages"], "F2": ["Detect", "WriteGaps"]}
    stages = dj.parse_execution_details(EXECUTION_DETAILS, steps)
    assert [s["stage"] for s in stages] == ["F1", "F2"]  # by start time
    assert stages[0] == {"stage": "F1", "steps": ["ReadMessages"], "state": "succeeded",
                         "start": (T0 + timedelta(seconds=40)).isoformat(),
                         "end": (T0 + timedelta(seconds=110)).isoformat(), "seconds": 70.0}
    spans = dj.step_spans(stages)
    assert spans["ReadMessages"]["seconds"] == 70.0
    assert spans["WriteGaps"]["seconds"] == 60.0


def test_parse_messages_reads_peak_workers_pool_times_and_errors():
    out = dj.parse_messages([MESSAGES])
    assert out["peak_workers"] == 4
    assert out["pool_started"] == T0 + timedelta(seconds=33)
    assert out["pool_stopped"] == T0 + timedelta(minutes=4)
    assert out["errors"] == ["Workflow failed: x"]
    assert dj.parse_messages([{}]) == {"peak_workers": None, "pool_started": None,
                                       "pool_stopped": None, "errors": []}


def test_in_window_needs_a_dit_name_and_a_creation_time_in_the_window():
    since, until = T0, T0 + timedelta(hours=1)
    assert dj.in_window({"name": "dit-x", "createTime": iso(T0)}, since, until)
    assert dj.in_window({"name": "dit-x", "createTime": iso(T0 - timedelta(minutes=4))},
                        since, until)  # slack
    assert not dj.in_window({"name": "prod-x", "createTime": iso(T0)}, since, until)
    assert not dj.in_window({"name": "dit-x", "createTime": iso(T0 - timedelta(hours=1))},
                            since, until)
    assert not dj.in_window({"name": "dit-x"}, since, until)


# --------------------------------------------------------------------------
# collect
# --------------------------------------------------------------------------

class Response:
    def __init__(self, status, payload):
        self.status_code, self._payload = status, payload

    def json(self):
        return self._payload


class FakeSession:
    """Serves paths from a dict; records every GET."""

    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def get(self, url, params=None, timeout=None):
        path = url.removeprefix(dj.API)
        self.calls.append((path, dict(params or {}), timeout))
        handler = self.routes.get(path)
        if handler is None:
            return Response(404, {})
        payload = handler(params or {}) if callable(handler) else handler
        if isinstance(payload, Exception):
            raise payload
        return Response(200, payload)


BASE = "/projects/world-fishing-827/locations/us-central1/jobs"


def _routes(**overrides):
    old = T0 - timedelta(days=2)

    def listing(params):
        token = params.get("pageToken")
        if token == "p2":
            return {"jobs": [{"id": "old", "name": "dit-old", "createTime": iso(old)}],
                    "nextPageToken": "p3"}
        if token == "p3":
            return {"jobs": [{"id": "older", "name": "dit-older",
                              "createTime": iso(old - timedelta(days=1))}],
                    "nextPageToken": "p4"}
        if token == "p4":
            raise AssertionError("read past two old pages")
        return {"jobs": [
            {"id": "j1", "name": "dit-a", "createTime": iso(T0 + timedelta(minutes=1))},
            {"id": "j2", "name": "dit-b", "createTime": iso(T0 + timedelta(minutes=2))},
            {"id": "prod", "name": "core-ais-v5", "createTime": iso(T0)},
        ], "nextPageToken": "p2"}

    routes = {
        BASE: listing,
        f"{BASE}/j1": description("j1", run_id="rid01"),
        f"{BASE}/j2": description("j2", run_id="another-run"),
        f"{BASE}/j1/metrics": METRICS,
        f"{BASE}/j1/executionDetails": EXECUTION_DETAILS,
        f"{BASE}/j1/messages": MESSAGES,
    }
    routes.update(overrides)
    return routes


def test_collect_finds_the_runs_jobs_by_label(monkeypatch):
    session = FakeSession(_routes())
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), session_factory=lambda: session)

    assert result.complete
    assert result.listed == 5
    assert result.candidates == 2  # j1, j2; prod has no dit- name; old ones too old
    (job,) = result.jobs
    assert job.job_id == "j1"
    assert job.metrics["TotalVcpuTime"] == 1165.0
    assert job.peak_workers == 4
    assert [s["stage"] for s in job.stages] == ["F1", "F2"]
    assert job.problems == []
    paths = [p for p, _, _ in session.calls]
    assert f"{BASE}/j2/metrics" not in paths  # another run's job: read once, then dropped
    assert paths.count(BASE) == 3  # stopped after two pages older than the window
    (describe,) = [c for c in session.calls if c[0] == f"{BASE}/j1"]
    assert describe[1] == {"view": "JOB_VIEW_DESCRIPTION"}
    assert all(timeout <= dj.REQUEST_TIMEOUT_S for _, _, timeout in session.calls)


def test_a_failed_details_call_leaves_a_problem_not_an_error():
    session = FakeSession(_routes(**{f"{BASE}/j1/metrics": RuntimeError("403 Forbidden")}))
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), session_factory=lambda: session)
    (job,) = result.jobs
    assert job.metrics == {}
    assert job.problems and job.problems[0].startswith("metrics: RuntimeError")
    assert job.peak_workers == 4  # the other calls still ran


def test_an_http_error_is_a_problem():
    session = FakeSession(_routes(**{f"{BASE}/j1/executionDetails": None}))
    del session.routes[f"{BASE}/j1/executionDetails"]  # 404
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), session_factory=lambda: session)
    (job,) = result.jobs
    assert job.stages == []
    assert "HTTP 404" in job.problems[0]


def test_collect_never_raises_when_listing_fails():
    def broken():
        raise RuntimeError("no credentials")

    result = dj.collect(["rid01"], region="us-central1", since=T0, session_factory=broken)
    assert not result.complete
    assert result.jobs == []
    assert "no credentials" in result.problems[0]


def test_collect_without_run_ids_reads_nothing():
    def never():
        raise AssertionError("no session needed")

    result = dj.collect([], region="us-central1", since=T0, session_factory=never)
    assert result.complete and result.jobs == [] and result.listed == 0


def test_the_deadline_ends_the_collection_as_incomplete():
    now = [0.0]

    def clock():
        return now[0]

    def slow_list(params):
        now[0] += 100.0  # the list call uses up the budget
        return _routes()[BASE](params)

    session = FakeSession(_routes(**{BASE: slow_list}))
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), budget_s=50,
                        session_factory=lambda: session, clock=clock)
    assert not result.complete
    assert result.jobs == []
    assert any("out of time" in p for p in result.problems)


def test_running_out_of_time_mid_job_keeps_what_was_read():
    now = [0.0]

    def describe(params):
        return description("j1", run_id="rid01")

    def metrics(params):
        now[0] += 100.0
        return METRICS

    session = FakeSession(_routes(**{f"{BASE}/j1": describe, f"{BASE}/j1/metrics": metrics,
                                     f"{BASE}/j2": description("j2", run_id="x")}))
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), budget_s=50,
                        session_factory=lambda: session, clock=lambda: now[0])
    (job,) = result.jobs
    assert job.metrics["TotalVcpuTime"] == 1165.0
    assert "executionDetails: out of time" in job.problems
    assert not result.complete


def test_one_old_page_between_newer_ones_does_not_stop_the_listing():
    # The list order is not documented: a page entirely older than the window
    # followed by one with a job inside it must not end the search.
    old = T0 - timedelta(days=2)
    pages = {
        None: ({"id": "a", "name": "dit-a", "createTime": iso(T0)}, "p2"),
        "p2": ({"id": "o", "name": "dit-o", "createTime": iso(old)}, "p3"),
        "p3": ({"id": "late", "name": "dit-late", "createTime": iso(T0 + timedelta(minutes=9))},
               None),
    }
    session = FakeSession({BASE: lambda p: {"jobs": [pages[p.get("pageToken")][0]],
                                            **({"nextPageToken": pages[p.get("pageToken")][1]}
                                               if pages[p.get("pageToken")][1] else {})}})
    api = dj._Api(1e9, lambda: session, lambda: 0.0)
    ids, listed = dj._list_candidates(api, "world-fishing-827", "us-central1", T0,
                                      T0 + timedelta(hours=1))
    assert ids == ["a", "late"]
    assert listed == 3


def test_a_hung_http_call_ends_at_its_deadline(monkeypatch):
    import threading

    release = threading.Event()

    class Hung:
        def get(self, url, params=None, timeout=None):
            release.wait(10)
            return Response(200, {})

    monkeypatch.setattr(dj, "REQUEST_TIMEOUT_S", 0.2)
    api = dj._Api(1e9, Hung, lambda: 0.0)
    with pytest.raises(dj._RequestTimeout):
        api.get(BASE)
    release.set()


def test_a_page_that_times_out_twice_is_reported_apart_from_the_deadline(monkeypatch):
    def timing_out(params):
        raise dj._RequestTimeout("no answer within 20 s")

    session = FakeSession(_routes(**{BASE: timing_out}))
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), session_factory=lambda: session)
    assert not result.complete
    assert "a page request failed twice" in result.problems[0]
    assert [p for p, _, _ in session.calls].count(BASE) == 2  # retried once


def test_a_page_that_times_out_once_is_retried(monkeypatch):
    first = {"done": False}

    def flaky(params):
        if not first["done"]:
            first["done"] = True
            raise dj._RequestTimeout("no answer within 20 s")
        return _routes()[BASE](params)

    session = FakeSession(_routes(**{BASE: flaky}))
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), session_factory=lambda: session)
    assert result.complete and [j.job_id for j in result.jobs] == ["j1"]


def test_the_deadline_is_reported_as_out_of_time():
    now = [0.0]

    def slow(params):
        now[0] += 100.0
        return _routes()[BASE](params)

    session = FakeSession(_routes(**{BASE: slow}))
    result = dj.collect(["rid01"], region="us-central1", since=T0,
                        until=T0 + timedelta(hours=1), budget_s=50,
                        session_factory=lambda: session, clock=lambda: now[0])
    assert result.problems == ["list: out of time (budget 50 s)"]


def test_call_with_deadline():
    assert dj.call_with_deadline(lambda: 7, 1.0) == 7
    with pytest.raises(ValueError, match="x"):
        dj.call_with_deadline(lambda: (_ for _ in ()).throw(ValueError("x")), 1.0)
    import threading

    gate = threading.Event()
    with pytest.raises(TimeoutError):
        dj.call_with_deadline(lambda: gate.wait(10), 0.1)
    gate.set()


def test_collection_summary_is_json_friendly():
    collection = dj.Collection(listed=3, candidates=1, complete=False, problems=["x"],
                               seconds=1.234)
    assert collection.summary() == {"listed": 3, "candidates": 1, "jobs": 0,
                                    "complete": False, "problems": ["x"], "seconds": 1.2}
