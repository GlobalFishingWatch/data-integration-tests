"""The Dataflow jobs of a DIT run, read from the Dataflow API (read only).

Used by the run log (:mod:`dit.runlog`) to record, per job, its state and
times, worker sizing, resource totals, stage timings, worker counts and error
messages. Every call is a read; nothing here changes a job.

**How a run's jobs are found.** Every DIT job carries the label
``dit_run_id=<run id>``. Dataflow's list call does not return labels (checked
2026-12-11 against ``projects.locations.jobs.list`` with every ``view``: no
``labels`` key), so a filter on a label in ``gcloud dataflow jobs list`` matches
nothing. So the jobs are found in two steps: list the region's jobs created in
the run's time window whose name starts with ``dit-`` (every DIT job name,
``dit.job_names.make_job_name``), then read each one (``jobs.get``, which does
return labels) and keep those whose ``dit_run_id`` is one of the run's ids.

**What is read per job** (four GETs, each optional; a failed one leaves its
fields empty and is named in ``problems``):

* ``jobs.get?view=JOB_VIEW_DESCRIPTION``: name, state, create, start and
  state-change times, labels, the worker pool (machine type, disk, initial and
  maximum workers, image), the SDK version, and the fused stages' step names;
* ``jobs/<id>/metrics``: the job's resource totals (vCPU seconds, memory
  MB-seconds, persistent disk GB-seconds, shuffle GB). Final once the job is
  done; values marked ``tentative`` are skipped;
* ``jobs/<id>/executionDetails``: each fused stage's start and end time;
* ``jobs/<id>/messages?minimumImportance=JOB_MESSAGE_ERROR``: the autoscaling
  events (worker pool start and stop, the number of workers over time, so the
  peak) and the job's error messages.

Sizes, gzip-compressed, of a 4-minute pipe-segment job of 2026-12-10: 35 KB,
16 KB, 2.4 KB and 0.5 KB; about 0.75 s per call from a laptop.

**Bounded.** :func:`collect` stops at a deadline (``budget_s``); what it did
not reach is reported as incomplete, never waited for, and ``dit runlog
enrich`` can collect it later. Every HTTP call runs in a daemon thread with a
total deadline (``requests``' own timeout bounds each read, not the call), and
the workers are daemon threads, so a hung call never holds the run or the
interpreter's exit. Cloud Monitoring (CPU and memory over time) is not read:
see ``docs/run-log.md`` § "Not collected".

**List order.** The REST reference of ``projects.locations.jobs.list`` says
nothing about the order of the jobs it returns (read 2026-12-11). Observed the
same day, 10 pages of 100 jobs in ``world-fishing-827``/``us-central1``
(2026-11-23 to 2026-12-11): newest first by ``createTime``, with 28 small
inversions of at most 0.8 s, one of them across a page boundary. Every job in
that sample had terminated, so the evidence covers terminated jobs only: where
running jobs fall in the order is unverified (it matters for ``dit runlog
enrich`` on a live run, and for a run's own jobs still being torn down at its
end). So the listing stops only after :data:`OLD_PAGES_TO_STOP` consecutive
pages whose newest job is older than the window by more than
:data:`STOP_MARGIN`, or at :data:`MAX_LIST_PAGES`, or at the deadline.

The pure parsers (``parse_*``) take the API's JSON and are tested with
synthetic payloads; only :func:`_default_session` touches the network.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

logger = logging.getLogger(__name__)

API = "https://dataflow.googleapis.com/v1b3"
PROJECT = "world-fishing-827"
#: Every DIT job name starts with this (``dit.job_names.make_job_name``).
NAME_PREFIX = "dit-"
#: The label that ties a job to its run (``dit.cache.cancel_run`` uses it too).
RUN_ID_LABEL = "dit_run_id"
#: Jobs created this long before the run started or after it ended still count
#: (clock skew between the submitter and Dataflow).
WINDOW_SLACK = timedelta(minutes=5)
#: Pages of the region's job list read at most (100 jobs a page; the project
#: had about 100 jobs a day in 2026-11 and 2026-12).
MAX_LIST_PAGES = 50
LIST_PAGE_SIZE = 100
#: The listing stops after this many pages in a row whose newest job was
#: created more than STOP_MARGIN before the window. The order is not
#: documented; see the module docstring for what was observed.
OLD_PAGES_TO_STOP = 2
STOP_MARGIN = timedelta(hours=1)
#: Jobs read at the same time.
MAX_THREADS = 8
#: Seconds one HTTP call may take, at most (a total deadline).
REQUEST_TIMEOUT_S = 20.0
#: Seconds the collection waits past its deadline for jobs that are handing
#: back what they read.
JOIN_GRACE_S = 0.5
#: At most this many stages and error messages are kept per job.
MAX_STAGES = 200
MAX_ERRORS = 20
MAX_ERROR_CHARS = 2000

#: Dataflow states after which a job does not change.
TERMINAL_STATES = frozenset({
    "JOB_STATE_DONE", "JOB_STATE_FAILED", "JOB_STATE_CANCELLED",
    "JOB_STATE_DRAINED", "JOB_STATE_UPDATED",
})

#: The job-level resource totals kept from ``jobs/<id>/metrics``.
JOB_METRICS = (
    "TotalVcpuTime", "TotalMemoryUsage", "TotalPdUsage", "TotalSsdUsage",
    "TotalShuffleDataProcessed", "BillableShuffleDataProcessed",
    "TotalStreamingDataProcessed", "TotalGpuTime",
)


# --------------------------------------------------------------------------
# Records
# --------------------------------------------------------------------------

@dataclass
class JobRecord:
    """What was read of one Dataflow job. Every field may be empty."""

    job_id: str
    name: str = ""
    region: str = ""
    state: str = ""
    create_time: datetime | None = None
    start_time: datetime | None = None
    #: The state's change time once the job is in a terminal state, else None.
    end_time: datetime | None = None
    labels: dict[str, str] = field(default_factory=dict)
    machine_type: str | None = None
    disk_size_gb: int | None = None
    num_workers: int | None = None
    max_workers: int | None = None
    worker_image: str | None = None
    sdk_version: str | None = None
    metrics: dict[str, float] = field(default_factory=dict)
    peak_workers: int | None = None
    pool_started: datetime | None = None
    pool_stopped: datetime | None = None
    stages: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)

    @property
    def run_id(self) -> str | None:
        return self.labels.get(RUN_ID_LABEL)

    @property
    def duration_s(self) -> float | None:
        """From creation to the terminal state; None while the job runs."""
        if self.create_time is None or self.end_time is None:
            return None
        return (self.end_time - self.create_time).total_seconds()

    @property
    def short_state(self) -> str:
        """``done``, ``failed``, ``running``, ... (``JOB_STATE_`` dropped)."""
        return self.state.removeprefix("JOB_STATE_").lower()


@dataclass
class Collection:
    """The jobs of a run and how the search went."""

    jobs: list[JobRecord] = field(default_factory=list)
    listed: int = 0
    candidates: int = 0
    #: False when the deadline came before every candidate was read.
    complete: bool = True
    problems: list[str] = field(default_factory=list)
    seconds: float = 0.0

    def summary(self) -> dict[str, Any]:
        """A JSON-friendly summary for the run log."""
        return {
            "listed": self.listed, "candidates": self.candidates, "jobs": len(self.jobs),
            "complete": self.complete, "problems": self.problems[:20],
            "seconds": round(self.seconds, 1),
        }


# --------------------------------------------------------------------------
# Pure parsers
# --------------------------------------------------------------------------

_TIME_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:?\d{2})?$"
)


def parse_time(value: Any) -> datetime | None:
    """An RFC 3339 time as Dataflow writes it (``Z``, up to 9 fractional
    digits) as an aware UTC datetime; None when empty or not a time."""
    if not isinstance(value, str) or not value:
        return None
    match = _TIME_RE.match(value.strip())
    if not match:
        return None
    day, clock, fraction, zone = match.groups()
    micros = (fraction or "0")[:6].ljust(6, "0")
    offset = "+00:00" if zone in (None, "Z") else zone
    if len(offset) == 5:  # +0000
        offset = f"{offset[:3]}:{offset[3:]}"
    try:
        return datetime.fromisoformat(f"{day}T{clock}.{micros}{offset}").astimezone(timezone.utc)
    except ValueError:
        return None


def _int_or_none(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _stage_steps(job: Mapping[str, Any]) -> dict[str, list[str]]:
    """Fused stage name (``F168``) -> the top-level steps it runs
    (``WriteSegments``), from ``pipelineDescription``. Pure."""
    stages = (job.get("pipelineDescription") or {}).get("executionPipelineStage") or []
    steps: dict[str, list[str]] = {}
    for stage in stages:
        name = stage.get("name")
        if not name:
            continue
        users = [
            str(t.get("userName") or "").split("/")[0]
            for t in stage.get("componentTransform") or []
        ]
        steps[name] = sorted({u for u in users if u})[:5]
    return steps


def parse_job(job: Mapping[str, Any], *, region: str = "") -> JobRecord:
    """A ``jobs.get`` response (any view) as a :class:`JobRecord`. Pure."""
    state = str(job.get("currentState") or "")
    state_time = parse_time(job.get("currentStateTime"))
    pools = (job.get("environment") or {}).get("workerPools") or []
    pool = next((p for p in pools if p.get("kind") == "harness"), pools[0] if pools else {})
    sdk = ((job.get("jobMetadata") or {}).get("sdkVersion") or {}).get("version")
    return JobRecord(
        job_id=str(job.get("id") or ""),
        name=str(job.get("name") or ""),
        region=str(job.get("location") or region),
        state=state,
        create_time=parse_time(job.get("createTime")),
        start_time=parse_time(job.get("startTime")),
        end_time=state_time if state in TERMINAL_STATES else None,
        labels={str(k): str(v) for k, v in (job.get("labels") or {}).items()},
        machine_type=pool.get("machineType"),
        disk_size_gb=_int_or_none(pool.get("diskSizeGb")),
        num_workers=_int_or_none(pool.get("numWorkers")),
        max_workers=_int_or_none((pool.get("autoscalingSettings") or {}).get("maxNumWorkers")),
        worker_image=pool.get("workerHarnessContainerImage"),
        sdk_version=sdk,
    )


def parse_metrics(response: Mapping[str, Any]) -> dict[str, float]:
    """The job-level totals (:data:`JOB_METRICS`) of a ``jobs/<id>/metrics``
    response. Per-step counters and tentative values are skipped. Pure."""
    totals: dict[str, float] = {}
    for metric in response.get("metrics") or []:
        name = metric.get("name") or {}
        context = name.get("context") or {}
        if name.get("origin") != "dataflow/v1b3" or name.get("name") not in JOB_METRICS:
            continue
        if context.get("tentative") == "true" or set(context) - {"original_name", "tentative"}:
            continue
        try:
            totals[name["name"]] = float(metric.get("scalar"))
        except (TypeError, ValueError):
            continue
    return totals


def parse_execution_details(
    response: Mapping[str, Any], stage_steps: Mapping[str, Sequence[str]],
) -> list[dict[str, Any]]:
    """Each fused stage's steps, state, start, end and seconds, by start time,
    from a ``jobs/<id>/executionDetails`` response. Pure."""
    rows = []
    for stage in response.get("stages") or []:
        start, end = parse_time(stage.get("startTime")), parse_time(stage.get("endTime"))
        stage_id = str(stage.get("stageId") or "")
        rows.append({
            "stage": stage_id,
            "steps": list(stage_steps.get(stage_id, [])),
            "state": str(stage.get("state") or "").removeprefix("EXECUTION_STATE_").lower(),
            "start": start.isoformat() if start else None,
            "end": end.isoformat() if end else None,
            "seconds": round((end - start).total_seconds(), 3) if start and end else None,
        })
    rows.sort(key=lambda r: (r["start"] or "", r["stage"]))
    return rows[:MAX_STAGES]


def step_spans(stages: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Per top-level step, the first start and last end of its stages and the
    seconds between them. A stage that runs several steps counts for each. Pure."""
    spans: dict[str, dict[str, Any]] = {}
    for stage in stages:
        if not stage.get("start") or not stage.get("end"):
            continue
        for step in stage.get("steps") or ():
            span = spans.setdefault(step, {"start": stage["start"], "end": stage["end"]})
            span["start"] = min(span["start"], stage["start"])
            span["end"] = max(span["end"], stage["end"])
    for span in spans.values():
        start, end = parse_time(span["start"]), parse_time(span["end"])
        span["seconds"] = round((end - start).total_seconds(), 3) if start and end else None
    return spans


def parse_messages(pages: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """The peak number of workers, the worker pool's start and stop, and the
    error messages, from ``jobs/<id>/messages`` pages. Pure."""
    peak: int | None = None
    started: datetime | None = None
    stopped: datetime | None = None
    errors: list[str] = []
    for page in pages:
        for event in page.get("autoscalingEvents") or []:
            workers = _int_or_none(event.get("currentNumWorkers"))
            if workers is not None:
                peak = workers if peak is None else max(peak, workers)
            key = ((event.get("description") or {}).get("messageKey") or "")
            when = parse_time(event.get("time"))
            if key == "POOL_STARTUP_COMPLETED" and when and (started is None or when < started):
                started = when
            if key == "POOL_SHUTDOWN_INITIATED" and when and (stopped is None or when > stopped):
                stopped = when
        for message in page.get("jobMessages") or []:
            if message.get("messageImportance") == "JOB_MESSAGE_ERROR" and len(errors) < MAX_ERRORS:
                errors.append(str(message.get("messageText") or "")[:MAX_ERROR_CHARS])
    return {"peak_workers": peak, "pool_started": started, "pool_stopped": stopped,
            "errors": errors}


def in_window(job: Mapping[str, Any], since: datetime, until: datetime) -> bool:
    """A listed job is a candidate: a DIT name, created in the window. Pure."""
    created = parse_time(job.get("createTime"))
    return (
        str(job.get("name") or "").startswith(NAME_PREFIX)
        and created is not None
        and since - WINDOW_SLACK <= created <= until + WINDOW_SLACK
    )


# --------------------------------------------------------------------------
# HTTP (the only part that touches the network)
# --------------------------------------------------------------------------

class _OutOfTime(Exception):
    """The deadline passed."""


class _RequestTimeout(Exception):
    """One HTTP call got no answer within its own deadline, with budget left."""


def call_with_deadline(fn: Callable[[], Any], seconds: float, *, name: str = "dit-call") -> Any:
    """``fn()``, or :class:`TimeoutError` when it has not returned within
    ``seconds``. It runs in a daemon thread, which is abandoned at the
    deadline: neither the caller nor the interpreter's exit ever waits for it.
    ``fn``'s own exception is re-raised. Used for network calls whose library
    timeout bounds each read but not the whole call."""
    result: dict[str, Any] = {}

    def target() -> None:
        try:
            result["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 -- handed to the caller
            result["error"] = exc

    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    thread.join(max(0.0, seconds))
    if thread.is_alive():
        raise TimeoutError(f"no answer within {seconds:.1f} s")
    if "error" in result:
        raise result["error"]
    return result.get("value")


def _default_session() -> Any:
    """An authorised ``requests`` session on Application Default Credentials:
    the build's service account in Cloud Build, the operator's ADC on a laptop."""
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    credentials, _ = google.auth.default(
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    return AuthorizedSession(credentials)


class _Api:
    """GETs against the Dataflow API before a deadline, one session per thread."""

    def __init__(self, deadline: float, session_factory: Callable[[], Any],
                 clock: Callable[[], float]):
        self._deadline = deadline
        self._factory = session_factory
        self._clock = clock
        self._local = threading.local()

    def remaining(self) -> float:
        return self._deadline - self._clock()

    def get(self, path: str, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        remaining = self.remaining()
        if remaining <= 0:
            raise _OutOfTime()
        session = getattr(self._local, "session", None)
        if session is None:
            session = self._local.session = self._factory()
        limit = min(REQUEST_TIMEOUT_S, max(1.0, remaining))
        try:
            response = call_with_deadline(
                lambda: session.get(f"{API}{path}", params=dict(params or {}), timeout=limit),
                limit, name="dit-dataflow-get",
            )
        except TimeoutError:
            # The abandoned call may still use the session: start a new one.
            self._local.session = None
            if self.remaining() <= 0:
                raise _OutOfTime() from None
            raise _RequestTimeout(f"no answer within {limit:.0f} s") from None
        if response.status_code != 200:
            raise RuntimeError(f"HTTP {response.status_code} on {path.rsplit('/', 1)[-1]}")
        return response.json()


def _list_candidates(
    api: _Api, project: str, region: str, since: datetime, until: datetime,
) -> tuple[list[str], int]:
    """The ids of the region's jobs that :func:`in_window` keeps, and how many
    jobs were listed. Stops after :data:`OLD_PAGES_TO_STOP` pages in a row whose
    newest job is older than the window by more than :data:`STOP_MARGIN` (the
    order is not documented), at the last page or at :data:`MAX_LIST_PAGES`."""
    ids: list[str] = []
    listed = 0
    old_pages = 0
    params: dict[str, Any] = {"pageSize": LIST_PAGE_SIZE}
    for _ in range(MAX_LIST_PAGES):
        try:
            page = api.get(f"/projects/{project}/locations/{region}/jobs", params)
        except _RequestTimeout:
            # One retry of a page that got no answer; a second raises.
            page = api.get(f"/projects/{project}/locations/{region}/jobs", params)
        jobs = page.get("jobs") or []
        listed += len(jobs)
        ids.extend(str(j.get("id")) for j in jobs if in_window(j, since, until))
        created = [t for t in (parse_time(j.get("createTime")) for j in jobs) if t]
        old = bool(created) and max(created) < since - WINDOW_SLACK - STOP_MARGIN
        old_pages = old_pages + 1 if old else 0
        token = page.get("nextPageToken")
        if not token or old_pages >= OLD_PAGES_TO_STOP:
            break
        params["pageToken"] = token
    return list(dict.fromkeys(ids)), listed


def _read_job(
    api: _Api, project: str, region: str, job_id: str, run_ids: frozenset[str],
) -> JobRecord | None:
    """One candidate: None if it is another run's; else its record, with
    whatever the details calls returned before the deadline."""
    base = f"/projects/{project}/locations/{region}/jobs/{job_id}"
    description = api.get(base, {"view": "JOB_VIEW_DESCRIPTION"})
    record = parse_job(description, region=region)
    if record.run_id not in run_ids:
        return None
    steps = _stage_steps(description)
    try:
        record.metrics = parse_metrics(api.get(f"{base}/metrics"))
    except _OutOfTime:
        record.problems.append("metrics: out of time")
        return record
    except Exception as exc:  # best effort, per call
        record.problems.append(f"metrics: {type(exc).__name__}: {exc}"[:300])
    try:
        record.stages = parse_execution_details(api.get(f"{base}/executionDetails"), steps)
    except _OutOfTime:
        record.problems.append("executionDetails: out of time")
        return record
    except Exception as exc:
        record.problems.append(f"executionDetails: {type(exc).__name__}: {exc}"[:300])
    try:
        pages = []
        params: dict[str, Any] = {"minimumImportance": "JOB_MESSAGE_ERROR", "pageSize": 100}
        for _ in range(3):
            page = api.get(f"{base}/messages", params)
            pages.append(page)
            if not page.get("nextPageToken"):
                break
            params["pageToken"] = page["nextPageToken"]
        messages = parse_messages(pages)
        record.peak_workers = messages["peak_workers"]
        record.pool_started = messages["pool_started"]
        record.pool_stopped = messages["pool_stopped"]
        record.errors = messages["errors"]
    except _OutOfTime:
        record.problems.append("messages: out of time")
    except Exception as exc:
        record.problems.append(f"messages: {type(exc).__name__}: {exc}"[:300])
    return record


def collect(
    run_ids: Iterable[str],
    *,
    region: str,
    since: datetime,
    until: datetime | None = None,
    project: str = PROJECT,
    budget_s: float = 120.0,
    session_factory: Callable[[], Any] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> Collection:
    """The Dataflow jobs labelled with one of ``run_ids``, created between
    ``since`` and ``until`` (default now) in ``region``. Never raises: a
    failure is reported in the collection's ``problems``, and the deadline
    (``budget_s`` from now) ends the search with ``complete=False``."""
    started = clock()
    result = Collection()
    wanted = frozenset(r for r in run_ids if r)
    if not wanted:
        return result
    until = until or datetime.now(timezone.utc)
    api = _Api(started + budget_s, session_factory or _default_session, clock)
    try:
        # In a daemon thread too: a hung list call ends at the deadline.
        ids, result.listed = call_with_deadline(
            lambda: _list_candidates(api, project, region, since, until),
            api.remaining(), name="dit-dataflow-list",
        )
    except _RequestTimeout as exc:
        result.complete = False
        result.problems.append(f"list: a page request failed twice ({exc}), with "
                               f"{max(0.0, api.remaining()):.0f} s of the budget left")
        result.seconds = clock() - started
        return result
    except (_OutOfTime, TimeoutError):
        result.complete = False
        result.problems.append(f"list: out of time (budget {budget_s:.0f} s)")
        result.seconds = clock() - started
        return result
    except Exception as exc:  # best effort, by contract
        result.complete = False
        result.problems.append(f"list: {type(exc).__name__}: {exc}"[:300])
        result.seconds = clock() - started
        return result
    result.candidates = len(ids)
    outcomes = _read_all(api, project, region, ids, wanted)
    for job_id in ids:
        if job_id not in outcomes:
            continue
        outcome = outcomes[job_id]
        if isinstance(outcome, (_OutOfTime, TimeoutError)):
            result.complete = False
        elif isinstance(outcome, BaseException):
            result.problems.append(f"{job_id}: {type(outcome).__name__}: {outcome}"[:300])
        elif outcome is not None:
            result.jobs.append(outcome)
            if any("out of time" in p for p in outcome.problems):
                result.complete = False
    unread = len(ids) - len(outcomes)
    if unread:
        result.complete = False
        result.problems.append(f"{unread} candidate(s) not read: out of time")
    result.jobs.sort(key=lambda j: (j.create_time or datetime.min.replace(tzinfo=timezone.utc),
                                    j.job_id))
    result.seconds = clock() - started
    return result


def _read_all(
    api: _Api, project: str, region: str, ids: Sequence[str], wanted: frozenset[str],
) -> dict[str, Any]:
    """:func:`_read_job` for every id, :data:`MAX_THREADS` at a time, in daemon
    threads, until the deadline. Returns id -> record, None (another run's job)
    or the exception; ids not reached are missing."""
    queue = list(reversed(ids))
    outcomes: dict[str, Any] = {}
    lock = threading.Lock()

    def worker() -> None:
        while api.remaining() > 0:
            with lock:
                if not queue:
                    return
                job_id = queue.pop()
            try:
                outcome: Any = _read_job(api, project, region, job_id, wanted)
            except BaseException as exc:  # noqa: BLE001 -- reported by collect
                outcome = exc
            with lock:
                outcomes[job_id] = outcome

    threads = [threading.Thread(target=worker, name=f"dit-dataflow-read-{n}", daemon=True)
               for n in range(min(MAX_THREADS, len(ids)))]
    for thread in threads:
        thread.start()
    # One end for all threads, in wall-clock time: the budget left plus a
    # short grace for a job whose calls just ran out of time to hand back
    # what it read.
    end = time.monotonic() + max(0.0, api.remaining()) + JOIN_GRACE_S
    for thread in threads:
        thread.join(max(0.0, end - time.monotonic()))
    with lock:
        return dict(outcomes)
