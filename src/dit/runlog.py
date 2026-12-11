"""The run log: every ``dit run`` and its units, in BigQuery (owner request 2026-12-11).

Two append-only tables in ``world-fishing-827.tech_great_expectations``
(``migrations/003_run_log.sql``; queries in ``docs/run-log.md``):

* ``dit_run_log``, one row per event of an invocation (one ``dit run``):
  ``started`` (argv, build and environment, git and package versions),
  ``run_context`` (each run id a workflow resolves, with its commit and images),
  ``finished`` (exit code, status, duration, error, the parsed arguments as the
  workflow left them, comparison counts) and ``dataflow`` (how the collection
  of the run's Dataflow jobs went).
* ``dit_run_units``, one row per unit: ``execution`` (a mode, variant or
  binding: ``dit.workflow.run_with_cache`` and ``outputs_expire``),
  ``comparison`` (``dit.compare.compare_tables``, with table-check's counts)
  and ``dataflow_job`` (one Dataflow job: times, sizing, resource totals,
  stage timings, peak workers, errors; :mod:`dit.dataflow_jobs`).

Rows are joined by ``invocation_id``. Nothing is ever updated: a run killed
before its end still leaves its ``started`` row, and a later ``dit runlog
enrich`` appends rows instead of changing any.

**Where it is captured.** ``dit run`` calls :func:`start` and :func:`finish`
around the workflow, and wraps the workflow module's ``parse_args`` to keep
the namespace it returns (:func:`capture_parse_args`), so every workflow is
logged without edits. Units come from shared library code the workflows
already call. :func:`note` is the small explicit API for anything else a
workflow wants on its ``finished`` row. A workflow started by another DIT
process (the cross-version wrappers run their bindings as ``python
<workflow>.py``) inherits ``DIT_INVOCATION_ID`` and logs its units and run ids
under the parent's invocation ("attached").

**Robust by construction.**

* Every function here is best effort: it never raises (``BaseException``
  other than ``Exception``, e.g. ``SystemExit`` from the SIGTERM handler, is
  left alone), so the log can neither fail a run nor replace its error.
* Writes are streaming inserts (``insertAll``), not DML: a row needs no query
  job, lands in about a second, and the 90-minute streaming buffer does not
  matter for rows that are never updated. ``ignore_unknown_values`` lets code
  write a field before the migration adds its column.
* Each write has a total deadline (:data:`WRITE_DEADLINE_S`; the call runs in
  a daemon thread), in requests within BigQuery's streaming limits. A row
  rejected as invalid is dropped and logged loudly; the others land. A
  permanent failure (no table, no permission, a bad request, or rows rejected
  in :data:`MAX_SCHEMA_REJECTIONS` writes in a row) switches that table off
  for the rest of the process, with one loud message. A transient one
  (timeout, 5xx, network) keeps the rows and retries after a cool-off
  (:data:`COOL_OFF_S`), until :data:`MAX_FAILED_WRITE_S` have been spent in
  failed writes since the last one that landed. So a broken log costs a run
  at most about a minute per table in a row, and a blip loses nothing.
* The Dataflow collection at the end has a deadline
  (:data:`DATAFLOW_BUDGET_ENV`; 120 s in Cloud Build, 30 s elsewhere); it is
  skipped on SIGTERM, as cancelling the jobs comes first.
* While a stop is requested (SIGTERM, a failed variant), unit rows are kept
  and written by :func:`finish` after the ``finished`` row.
* It is off when no ``dit run`` started it (tests, a workflow called
  directly), and with ``DIT_NO_RUN_LOG`` set.

**Never recorded**: credentials. The environment is an allowlist (``DIT_*``,
``BUILD_ID``), any key that looks like a secret is redacted,
in the environment, argv (also the build's ``DIT_BUILD_ARGS``) and the parsed
arguments, URLs lose their user information, the home directory is written as
``~``, and email addresses other than service accounts' as ``<email>`` (Google
API errors name the caller). No host name or account. Values that are work
artifacts (dataset names, branch names, experiment ids) are recorded as given,
even when they hold a person's name.
"""

from __future__ import annotations

import dataclasses
import enum
import functools
import json
import logging
import os
import re
import subprocess
import sys
import threading
import traceback
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, timezone
from pathlib import Path, PurePath
from typing import Any

from dit import runstate
from dit.dataflow_jobs import call_with_deadline

logger = logging.getLogger(__name__)

PROJECT = "world-fishing-827"
DATASET = "tech_great_expectations"
RUN_LOG_TABLE = f"{PROJECT}.{DATASET}.dit_run_log"
RUN_UNITS_TABLE = f"{PROJECT}.{DATASET}.dit_run_units"

#: Set to any non-empty value to switch the run log off.
DISABLE_ENV = "DIT_NO_RUN_LOG"
#: The invocation id, exported by ``dit run`` so child processes attach to it.
INVOCATION_ENV = "DIT_INVOCATION_ID"
#: A file every process of an invocation appends its run ids to, so the
#: parent's Dataflow collection finds its children's jobs too.
RUN_IDS_FILE_ENV = "DIT_RUN_LOG_RUN_IDS_FILE"
#: Seconds the Dataflow collection at the end of a run may take (0: skip it).
#: Default: DEFAULT_DATAFLOW_BUDGET_S in Cloud Build, LOCAL_DATAFLOW_BUDGET_S on
#: a laptop (BUILD_ID unset), where waiting at the end of a run is felt more.
DATAFLOW_BUDGET_ENV = "DIT_RUN_LOG_DATAFLOW_SECONDS"
DEFAULT_DATAFLOW_BUDGET_S = 120.0
LOCAL_DATAFLOW_BUDGET_S = 30.0
DEFAULT_DATAFLOW_REGION = "us-central1"
#: ``--runner`` values with which a run submits no Dataflow job (DirectRunner
#: in a container or in-process), so no job is looked for.
LOCAL_RUNNERS = ("docker", "DirectRunner")

#: Seconds one insert may take in all: a total deadline (the call runs in a
#: daemon thread, abandoned at the deadline), and the read timeout and retry
#: deadline handed to the client.
WRITE_DEADLINE_S = 15.0
WRITE_TIMEOUT_S = 10.0
#: The ``started`` row is written before the workflow loads: a tighter deadline.
STARTED_DEADLINE_S = 5.0
#: After a transient failure, writes to that table wait this long; the rows of
#: the failed write and of the writes in between are kept and sent with the
#: next write (at most MAX_PENDING_ROWS per table).
COOL_OFF_S = 60.0
MAX_PENDING_ROWS = 500
#: Seconds a table may spend in failed writes in all before it is switched off
#: for the rest of the process.
MAX_FAILED_WRITE_S = 60.0
#: HTTP codes after which a table is switched off at once: the request itself
#: is wrong (bad request, no credentials, no permission, no table).
PERMANENT_CODES = frozenset({400, 401, 403, 404})
#: Seconds each git call at the start may take.
GIT_TIMEOUT_S = 2.0
#: Rows and bytes of JSON per insert request. BigQuery's streaming limits
#: (quotas page, "Streaming inserts > System limits", read 2026-12-11): 10 MB
#: per HTTP request and per row, at most 50,000 rows a request with 500
#: recommended, and the request is translated into an internal structure with
#: its own, larger, limit, unlikely to be hit at 10 MB or less. Half the request
#: limit leaves room for that and for the HTTP envelope.
WRITE_BATCH_ROWS = 100
MAX_REQUEST_BYTES = 5_000_000
#: Writes (``insert`` calls, however many requests each) in a row with rows
#: rejected as invalid before a table is switched off: one bad value costs its
#: row, a schema mismatch every row.
MAX_SCHEMA_REJECTIONS = 2
#: Largest JSON value written, in characters; larger values are cut down.
MAX_JSON_CHARS = 256_000
#: Largest single string kept inside a JSON value.
MAX_STRING_CHARS = 4_000
MAX_LIST_ITEMS = 500
MAX_ERROR_CHARS = 2_000

#: ``dit_run_log.event``.
EVENT_STARTED = "started"
EVENT_RUN_CONTEXT = "run_context"
EVENT_FINISHED = "finished"
EVENT_DATAFLOW = "dataflow"

#: ``dit_run_units.kind``.
KIND_EXECUTION = "execution"
KIND_COMPARISON = "comparison"
KIND_DATAFLOW_JOB = "dataflow_job"

#: ``dit_run_log.status`` of a ``finished`` row.
STATUS_SUCCEEDED = "succeeded"   # exit code 0
STATUS_FAILED = "failed"         # non-zero exit code (e.g. a comparison differed)
STATUS_ERROR = "error"           # an uncaught exception
STATUS_CANCELLED = "cancelled"   # SIGTERM
STATUS_INTERRUPTED = "interrupted"  # Ctrl-C

#: ``dit_run_units.status`` of an execution and of a comparison.
UNIT_SUCCEEDED = "succeeded"
UNIT_FAILED = "failed"
UNIT_CACHED = "cached"
COMPARISON_IDENTICAL = "identical"
COMPARISON_DIFFERENT = "different"
COMPARISON_ERROR = "error"

_SIGTERM_EXIT_CODE = 143
_INTERRUPT_EXIT_CODE = 130

#: Environment keys kept besides ``DIT_*``.
ENV_KEYS = ("BUILD_ID",)
#: A key (env var, flag, attribute) whose value is never recorded. ``auth``,
#: ``authorization`` and ``key`` only as words of their own (``auth``,
#: ``--auth-header``, ``key``, ``ssh_key``, ``private_key``), so names such as
#: ``public_authorizations``, ``cache_key`` and ``compare_keys`` are kept.
SECRET_RE = re.compile(
    r"token|secret|passw|credential|private|ssh|oauth"
    r"|api[_-]?key|access[_-]?key|account[_-]?key|key[_-]?file"
    r"|(?:^|[_-])auth(?:orization)?(?:[_-]|$)|^-*key$",
    re.IGNORECASE,
)
#: A URL's user information (``https://user:token@host``), dropped from every
#: recorded value.
_URL_USERINFO_RE = re.compile(r"\b([a-z][a-z0-9+.-]*://)[^/@\s]+@", re.IGNORECASE)
REDACTED = "<redacted>"
#: The environment variable holding the build's ``_ARGS``: its value is argv,
#: so it is redacted as argv is.
ARGS_ENV = "DIT_BUILD_ARGS"
#: An email address. Kept: service accounts (not personal, and useful when a
#: permission fails) and ``git@`` (remote URLs). Anything else becomes
#: ``<email>``: Google API errors name the caller's account.
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")


def _email(match: re.Match[str]) -> str:
    text = match.group(0)
    if text.lower().endswith(".gserviceaccount.com") or text.startswith("git@"):
        return text
    return "<email>"

#: Distributions whose versions are recorded when installed.
PACKAGES = (
    "data-integration-tests", "apache-beam", "table-identical-checks",
    "google-cloud-bigquery", "gfw-common", "pipe-gaps", "pipe-anchorages",
    "pipe-segment", "pipe-events", "pipe-encounters", "encounters-pipeline",
)


# --------------------------------------------------------------------------
# Pure helpers: time, JSON, redaction
# --------------------------------------------------------------------------

def _now() -> datetime:
    return datetime.now(timezone.utc)


def ts(value: datetime | None) -> str | None:
    """A datetime as BigQuery's streaming API takes a TIMESTAMP (UTC)."""
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc)
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _home() -> str:
    try:
        return os.path.expanduser("~")
    except Exception:  # noqa: BLE001
        return ""


def scrub(text: str, home: str | None = None) -> str:
    """``text`` with the home directory written as ``~``, any URL's user
    information dropped (``https://user:token@host`` -> ``https://host``),
    personal email addresses as ``<email>`` (:data:`_EMAIL_RE`), and cut to
    :data:`MAX_STRING_CHARS`. Every recorded string goes through it: argv,
    the parsed arguments, the environment, errors."""
    home = _home() if home is None else home
    if home and home != "/" and home in text:
        text = text.replace(home, "~")
    if "@" in text:
        text = _URL_USERINFO_RE.sub(r"\1", text)
        text = _EMAIL_RE.sub(_email, text)
    if len(text) > MAX_STRING_CHARS:
        text = text[:MAX_STRING_CHARS] + f"...[{len(text) - MAX_STRING_CHARS} chars cut]"
    return text


def is_secret_key(key: Any) -> bool:
    return bool(SECRET_RE.search(str(key)))


def to_jsonable(value: Any, *, depth: int = 0, home: str | None = None) -> Any:
    """``value`` as plain JSON types, for any object a workflow may keep on its
    namespace: dataclasses, enums, dates, paths, sets, namespaces and mappings
    are converted, secrets redacted, anything else written as its ``repr``.
    Pure, never raises."""
    home = _home() if home is None else home
    if depth > 8:
        return "<too deep>"
    try:
        if value is None or isinstance(value, bool | int):
            return value
        if isinstance(value, float):
            return value if value == value and abs(value) != float("inf") else repr(value)
        if isinstance(value, str):
            return scrub(value, home)
        if isinstance(value, enum.Enum):
            return to_jsonable(value.value, depth=depth + 1, home=home)
        if isinstance(value, datetime | date):
            return value.isoformat()
        if isinstance(value, PurePath):
            return scrub(str(value), home)
        if dataclasses.is_dataclass(value) and not isinstance(value, type):
            value = {f.name: getattr(value, f.name, None) for f in dataclasses.fields(value)}
        elif hasattr(value, "__dict__") and type(value).__name__ == "Namespace":
            value = vars(value)
        if isinstance(value, Mapping):
            return {
                str(k): (REDACTED if is_secret_key(k)
                         else to_jsonable(v, depth=depth + 1, home=home))
                for k, v in list(value.items())[:MAX_LIST_ITEMS]
            }
        if isinstance(value, list | tuple | set | frozenset):
            items = sorted(value, key=repr) if isinstance(value, set | frozenset) else list(value)
            out = [to_jsonable(v, depth=depth + 1, home=home) for v in items[:MAX_LIST_ITEMS]]
            if len(items) > MAX_LIST_ITEMS:
                out.append(f"...[{len(items) - MAX_LIST_ITEMS} more]")
            return out
        if callable(value):
            return f"<{getattr(value, '__qualname__', type(value).__name__)}>"
        return scrub(repr(value), home)
    except Exception as exc:  # noqa: BLE001 -- best effort, by contract
        return f"<unrecordable {type(value).__name__}: {type(exc).__name__}>"


def dump_json(value: Any, *, limit: int = MAX_JSON_CHARS) -> str | None:
    """``value`` (already JSON-friendly) as a JSON string for a JSON column, at
    most ``limit`` characters: over it, the largest top-level values are
    replaced by a note until it fits. None for None. Pure, never raises."""
    if value is None:
        return None
    try:
        text = json.dumps(value, sort_keys=True, default=str)
        if len(text) <= limit or not isinstance(value, dict):
            return text if len(text) <= limit else json.dumps({"_cut": len(text)})
        trimmed = dict(value)
        sizes = sorted(((len(json.dumps(v, default=str)), k) for k, v in trimmed.items()),
                       reverse=True)
        for size, key in sizes:
            trimmed[key] = f"<{size} chars cut>"
            text = json.dumps(trimmed, sort_keys=True, default=str)
            if len(text) <= limit:
                return text
        return json.dumps({"_cut": len(text)})
    except Exception as exc:  # noqa: BLE001
        return json.dumps({"_unrecordable": type(exc).__name__})


def redact_argv(argv: Sequence[str], home: str | None = None) -> list[str]:
    """``argv`` with the value of any flag that looks like a secret replaced,
    in both ``--flag=value`` and ``--flag value`` forms. Pure."""
    out: list[str] = []
    hide_next = False
    for token in argv:
        token = str(token)
        if hide_next:
            out.append(REDACTED)
            hide_next = False
            continue
        if token.startswith("-"):
            name, eq, _ = token.partition("=")
            if is_secret_key(name):
                if eq:
                    out.append(f"{name}={REDACTED}")
                else:
                    out.append(token)
                    hide_next = True
                continue
        out.append(scrub(token, home))
    return out


def _redact_args_value(value: str, home: str | None) -> str:
    """A command line held in one string, redacted as argv is. Pure."""
    import shlex

    try:
        return shlex.join(redact_argv(shlex.split(value), home))
    except ValueError:  # unbalanced quotes: keep nothing rather than guess
        return REDACTED


def redact_env(environ: Mapping[str, str], home: str | None = None) -> dict[str, str]:
    """The ``DIT_*`` and :data:`ENV_KEYS` variables of ``environ``, secrets
    redacted; :data:`ARGS_ENV` redacted as argv. Pure."""
    def value(key: str, raw: str) -> str:
        if is_secret_key(key):
            return REDACTED
        if key == ARGS_ENV:
            return _redact_args_value(raw, home)
        return scrub(raw, home)

    return {
        k: value(k, str(v))
        for k, v in sorted(environ.items())
        if k.startswith("DIT_") or k in ENV_KEYS
    }


def sanitize_remote(url: str | None) -> str | None:
    """A git remote URL without any ``user:password@``. Pure."""
    if not url:
        return url
    return re.sub(r"^([a-z+]+://)[^/@]*@", r"\1", url.strip())


def workflow_name(path: str | os.PathLike[str]) -> str:
    """The workflow's path from its ``workflows/`` directory on
    (``workflows/pipe_gaps/mode_equivalence.py``), else its file name. Pure."""
    parts = PurePath(path).parts
    if "workflows" in parts:
        index = len(parts) - 1 - parts[::-1].index("workflows")
        return "/".join(parts[index:])
    return PurePath(path).name


def exit_code_of(error: BaseException | None, result: Any = None) -> int:
    """The process exit code ``sys.exit`` gives for ``result`` (a ``main()``
    return value), or for ``error``. Pure."""
    if error is None:
        if result is None:
            return 0
        return int(result) if isinstance(result, int) else 1
    if isinstance(error, SystemExit):
        code = error.code
        if code is None:
            return 0
        return code if isinstance(code, int) else 1
    if isinstance(error, KeyboardInterrupt):
        return _INTERRUPT_EXIT_CODE
    return 1


def run_status(exit_code: int, error: BaseException | None, stop_reason: str | None) -> str:
    """The ``finished`` row's status. Pure."""
    if (stop_reason or "").startswith("SIGTERM") or exit_code == _SIGTERM_EXIT_CODE:
        return STATUS_CANCELLED
    if isinstance(error, KeyboardInterrupt):
        return STATUS_INTERRUPTED
    if error is not None and not isinstance(error, SystemExit):
        return STATUS_ERROR
    return STATUS_SUCCEEDED if exit_code == 0 else STATUS_FAILED


# --------------------------------------------------------------------------
# Environment facts (subprocess and importlib; bounded, best effort)
# --------------------------------------------------------------------------

def _git(repo: str | os.PathLike[str], *args: str) -> str | None:
    try:
        out = subprocess.run(["git", "-C", str(repo), *args], capture_output=True,
                             text=True, timeout=GIT_TIMEOUT_S, check=False)
    except Exception:  # noqa: BLE001
        return None
    return out.stdout.strip() or None if out.returncode == 0 else None


def git_details(repo: str | os.PathLike[str]) -> dict[str, Any] | None:
    """Commit, branch, ``git describe``, dirty flag and remote of the checkout
    at ``repo``; None outside a git checkout."""
    commit = _git(repo, "rev-parse", "HEAD")
    if commit is None:
        return None
    status = _git(repo, "status", "--porcelain", "--untracked-files=no")
    return {
        "commit": commit,
        "branch": _git(repo, "rev-parse", "--abbrev-ref", "HEAD"),
        "describe": _git(repo, "describe", "--tags", "--always", "--dirty"),
        "dirty": bool(status),
        "remote": sanitize_remote(_git(repo, "config", "--get", "remote.origin.url")),
    }


def _dit_root() -> Path:
    # dit/runlog.py -> dit/ -> src/ -> repo root
    return Path(__file__).resolve().parents[2]


def package_versions(names: Iterable[str] = PACKAGES) -> dict[str, str]:
    """Installed versions of ``names`` (missing ones left out)."""
    from importlib import metadata

    versions = {}
    for name in names:
        try:
            versions[name] = metadata.version(name)
        except Exception:  # noqa: BLE001 -- not installed
            continue
    return versions


def environment_details(environ: Mapping[str, str] | None = None) -> dict[str, Any]:
    """What a ``started`` row records about where and with what it runs."""
    environ = os.environ if environ is None else environ
    cwd = Path.cwd()
    dit_root = _dit_root()
    details: dict[str, Any] = {
        "env": redact_env(environ),
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "packages": package_versions(),
        "cwd": cwd.name,
        "pid": os.getpid(),
        "git": {"dit": git_details(dit_root)},
    }
    if cwd.resolve() != dit_root:
        details["git"]["cwd"] = git_details(cwd)
    return details


# --------------------------------------------------------------------------
# The writer: the only part that touches BigQuery
# --------------------------------------------------------------------------

def is_permanent(exc: BaseException) -> bool:
    """True for an error that will not go away by waiting: HTTP 400, 401, 403
    or 404 (``google.api_core`` exceptions carry the status as ``code``), or no
    credentials at all. Anything else (timeouts, 5xx, 429, connection errors)
    is transient. Pure."""
    code = getattr(exc, "code", None)
    if isinstance(code, int) and code in PERMANENT_CODES:
        return True
    return type(exc).__name__ == "DefaultCredentialsError"


def classify_row_errors(
    errors: Sequence[Any], count: int,
) -> tuple[dict[int, str], set[int], list[str]]:
    """``insertAll``'s per-row errors (``index`` into the request's rows) as
    ``(invalid, transient, problems)``:

    * ``invalid``: rows rejected as ``invalid`` (a type, a missing required
      field, a malformed JSON value, a row too large), each with its message:
      dropped by the caller;
    * ``transient``: rows that failed for another reason (``backendError``,
      ``timeout``, ``stopped``), or whose error names no usable reason: kept
      for the retry;
    * ``problems``: errors that could not be read (no usable index, not a
      mapping). They name no row, so every row of the request is treated as
      transient: kept, neither dropped nor counted as landed. The caller warns.

    With ``skip_invalid_rows`` every row not named landed. Pure."""
    invalid: dict[int, str] = {}
    transient: set[int] = set()
    problems: list[str] = []
    for entry in errors:
        index = entry.get("index") if isinstance(entry, Mapping) else None
        if not (isinstance(index, int) and not isinstance(index, bool) and 0 <= index < count):
            problems.append(f"an error naming no row of the request: {str(entry)[:200]}")
            transient.update(range(count))
            continue
        reasons = [e for e in (entry.get("errors") or []) if isinstance(e, Mapping)]
        bad = [e for e in reasons if str(e.get("reason", "")).lower() == "invalid"]
        if bad:
            invalid[index] = "; ".join(
                f"{e.get('location') or '-'}: {e.get('message') or 'invalid'}" for e in bad
            )[:500]
        else:
            transient.add(index)
    if problems:
        # A row named invalid by an error that can be read is still dropped;
        # everything else of the request is kept.
        transient -= set(invalid)
    return invalid, transient - set(invalid), problems


def chunk_rows(
    batch: Sequence[tuple[Mapping[str, Any], str]], *, max_rows: int, max_bytes: int,
) -> list[list[tuple[Mapping[str, Any], str]]]:
    """``batch`` split into requests of at most ``max_rows`` rows and about
    ``max_bytes`` of JSON each (a single larger row goes alone). Pure."""
    chunks: list[list[tuple[Mapping[str, Any], str]]] = []
    current: list[tuple[Mapping[str, Any], str]] = []
    size = 0
    for item in batch:
        row_size = len(json.dumps(item[0], default=str)) + len(item[1]) + 32
        if current and (len(current) >= max_rows or size + row_size > max_bytes):
            chunks.append(current)
            current, size = [], 0
        current.append(item)
        size += row_size
    if current:
        chunks.append(current)
    return chunks


class _Writer:
    """Streaming inserts with a total deadline per call, in requests of at most
    :data:`WRITE_BATCH_ROWS` rows and :data:`MAX_REQUEST_BYTES` of JSON
    (``chunk_rows``), with ``skip_invalid_rows`` so the valid rows of a request
    land, and, per table:

    * a row rejected as **invalid** is dropped and logged at error level with
      its reason; the request's other rows land. Only
      :data:`MAX_SCHEMA_REJECTIONS` writes (``insert`` calls, however many
      requests each) in a row with invalid rows switch the table off (every
      row of that shape is then rejected). An error the writer cannot read
      (no usable index) keeps the request's rows, with a warning;
    * a **permanent** HTTP failure (:func:`is_permanent`) switches the table
      off for the rest of the process, with one loud message;
    * a **transient** failure (of a request, or of single rows) keeps the rows
      (at most :data:`MAX_PENDING_ROWS`) and lets the table cool off for
      :data:`COOL_OFF_S`; writes in between only add their rows to the pending
      ones, and the next write after the cool-off sends them all. After
      :data:`MAX_FAILED_WRITE_S` spent in failed writes since the last write
      that landed, the table is switched off too.

    A resent row keeps its insert id, but BigQuery deduplicates on it for up
    to a minute only, best effort; so every row also carries it as ``row_id``,
    and queries take one row per ``row_id``.
    """

    def __init__(self, clock: Callable[[], float] | None = None) -> None:
        import time

        self._client: Any = None
        self._lock = threading.Lock()
        self._clock = clock or time.monotonic
        self.broken: dict[str, str] = {}
        self.cooling_until: dict[str, float] = {}
        self.failed_seconds: dict[str, float] = {}
        self.schema_rejections: dict[str, int] = {}
        self.pending: dict[str, list[tuple[Mapping[str, Any], str]]] = {}

    def cooling(self, table: str) -> bool:
        """True while ``table`` cools off after a transient failure."""
        return self.cooling_until.get(table, 0.0) > self._clock()

    def _get_client(self) -> Any:
        with self._lock:
            if self._client is None:
                from google.cloud import bigquery

                self._client = bigquery.Client(project=PROJECT)
            return self._client

    @staticmethod
    def _retry(seconds: float) -> Any:
        from google.cloud.bigquery.retry import DEFAULT_RETRY

        if hasattr(DEFAULT_RETRY, "with_timeout"):
            return DEFAULT_RETRY.with_timeout(seconds)
        return DEFAULT_RETRY.with_deadline(seconds)

    def _keep(self, table: str, batch: list[tuple[Mapping[str, Any], str]]) -> None:
        """Hold ``batch`` for the next write; beyond :data:`MAX_PENDING_ROWS`
        the oldest rows are dropped, with a warning naming how many."""
        with self._lock:
            kept = self.pending.setdefault(table, [])
            kept.extend(batch)
            dropped = max(0, len(kept) - MAX_PENDING_ROWS)
            del kept[:dropped]
        if dropped:
            logger.warning("run log: %d held row(s) for %s dropped: more than %d rows are "
                           "waiting for a retry", dropped, table, MAX_PENDING_ROWS)

    def _switch_off(self, table: str, reason: str) -> None:
        with self._lock:
            first = table not in self.broken
            self.broken[table] = reason[:500]
            self.pending.pop(table, None)
        if first:
            logger.error(
                "RUN LOG: cannot write to %s (%s); the run goes on, and nothing more is "
                "written to that table in this process", table, reason[:500],
            )

    def insert(self, table: str, rows: Sequence[Mapping[str, Any]],
               row_ids: Sequence[str], *, deadline: float = WRITE_DEADLINE_S) -> bool:
        """Send ``rows`` (and the table's pending rows), request by request.
        True when every row landed now."""
        if table in self.broken:
            return False
        with self._lock:
            batch = self.pending.pop(table, []) + list(zip(rows, row_ids, strict=True))
        if not batch:
            return False
        if self.cooling(table):
            self._keep(table, batch)
            return False
        chunks = chunk_rows(batch, max_rows=WRITE_BATCH_ROWS, max_bytes=MAX_REQUEST_BYTES)
        all_landed = True
        invalid_seen = False
        went_through = False
        for n, chunk in enumerate(chunks):
            outcome, had_invalid = self._send(table, chunk, deadline)
            invalid_seen = invalid_seen or had_invalid
            if outcome in ("failed", "off"):
                if outcome == "failed":  # keep what was not sent yet
                    self._keep(table, [item for rest in chunks[n + 1:] for item in rest])
                all_landed = False
                break
            went_through = True
            all_landed = all_landed and outcome == "ok"
        self._count_rejections(table, invalid_seen=invalid_seen, went_through=went_through)
        return all_landed and table not in self.broken

    def _count_rejections(self, table: str, *, invalid_seen: bool, went_through: bool) -> None:
        """At most one schema rejection per :meth:`insert` call, however many
        chunks a backlog was split into; a call whose requests went through
        without an invalid row resets the count."""
        if table in self.broken:
            return
        if invalid_seen:
            with self._lock:
                rejections = self.schema_rejections.get(table, 0) + 1
                self.schema_rejections[table] = rejections
            if rejections >= MAX_SCHEMA_REJECTIONS:
                self._switch_off(table, f"rows rejected as invalid in {rejections} writes "
                                        "in a row")
        elif went_through:
            with self._lock:
                self.schema_rejections.pop(table, None)

    def _send(self, table: str, chunk: list[tuple[Mapping[str, Any], str]],
              deadline: float) -> tuple[str, bool]:
        """One request: ``(outcome, had_invalid_rows)``. The outcome is ``ok``
        (every row landed), ``partial`` (some rows were dropped as invalid or
        kept as transient), ``failed`` (transient: the chunk is kept) or
        ``off`` (the table is switched off). Never clears a cool-off: a table
        is not cooling off when :meth:`insert` starts sending, so any cool-off
        was set by an earlier chunk of this call and must stand."""
        started = self._clock()
        try:
            errors = call_with_deadline(
                lambda: self._get_client().insert_rows_json(
                    table, [row for row, _ in chunk], row_ids=[i for _, i in chunk],
                    ignore_unknown_values=True, skip_invalid_rows=True,
                    timeout=min(WRITE_TIMEOUT_S, deadline), retry=self._retry(deadline),
                ),
                deadline, name="dit-runlog-write",
            )
        except Exception as exc:  # noqa: BLE001 -- best effort, by contract
            self._failed(table, chunk, f"{type(exc).__name__}: {exc}", started,
                         permanent=is_permanent(exc))
            return ("off" if table in self.broken else "failed"), False
        # The request went through: the trouble budget starts again.
        with self._lock:
            self.failed_seconds.pop(table, None)
        if not errors:
            return "ok", False
        invalid, transient, problems = classify_row_errors(errors, len(chunk))
        for problem in problems:
            logger.warning("run log: %s answered with %s; the request's rows are kept for a "
                           "retry", table, problem)
        for index, reason in sorted(invalid.items()):
            row = chunk[index][0]
            logger.error(
                "RUN LOG ROW REJECTED by %s, dropped: %s (row %s: %s %s)", table, reason,
                chunk[index][1], row.get("event") or row.get("kind"), row.get("unit") or "",
            )
        if transient:
            kept = [chunk[i] for i in sorted(transient)]
            self._keep(table, kept)
            with self._lock:
                self.cooling_until[table] = self._clock() + COOL_OFF_S
            logger.warning("run log: %s did not take %d row(s) (%s); kept, retried in %.0f s",
                           table, len(kept), str(errors)[:300], COOL_OFF_S)
        return "partial", bool(invalid)

    def _failed(self, table: str, batch: list[tuple[Mapping[str, Any], str]], reason: str,
                started: float, *, permanent: bool) -> bool:
        now = self._clock()
        with self._lock:
            spent = self.failed_seconds.get(table, 0.0) + max(0.0, now - started)
            self.failed_seconds[table] = spent
        if permanent:
            self._switch_off(table, reason)
        elif spent > MAX_FAILED_WRITE_S:
            self._switch_off(table, f"{reason}; {spent:.0f} s spent in failed writes "
                                    "since the last write that landed")
        else:
            self._keep(table, batch)
            with self._lock:
                self.cooling_until[table] = now + COOL_OFF_S
            logger.warning(
                "run log: write to %s failed (%s); %d row(s) kept, retried in %.0f s",
                table, reason[:300], len(batch), COOL_OFF_S,
            )
        return False

    def flush(self, table: str, *, deadline: float = WRITE_DEADLINE_S,
              force: bool = True) -> bool:
        """Send a table's pending rows now. ``force``: whatever the cool-off
        says (the end of a run); else only when the table is not cooling off."""
        with self._lock:
            if not self.pending.get(table) or table in self.broken:
                return False
        if not force and self.cooling(table):
            return False
        with self._lock:
            self.cooling_until.pop(table, None)
        return self.insert(table, [], [], deadline=deadline)


_writer = _Writer()


def _insert_rows(table: str, rows: Sequence[Mapping[str, Any]], row_ids: Sequence[str], *,
                 deadline: float = WRITE_DEADLINE_S) -> bool:
    """Write ``rows`` to ``table``. The single entry point to BigQuery; the
    tests replace it (``tests/conftest.py``)."""
    return _writer.insert(table, rows, row_ids, deadline=deadline)


def _write(table: str, rows: Sequence[Mapping[str, Any]], *,
           deadline: float = WRITE_DEADLINE_S) -> int:
    """Write ``rows`` in batches; returns how many landed now. Never raises."""
    written = 0
    try:
        for start in range(0, len(rows), WRITE_BATCH_ROWS):
            ids = [f"{r.get('invocation_id')}-{uuid.uuid4().hex[:12]}"
                   for r in rows[start:start + WRITE_BATCH_ROWS]]
            # The insert id is also a column: BigQuery's deduplication on it is
            # best effort and lasts about a minute, so queries dedupe on it.
            batch = [{**r, "row_id": i}
                     for r, i in zip(rows[start:start + WRITE_BATCH_ROWS], ids, strict=True)]
            if _insert_rows(table, batch, ids, deadline=deadline):
                written += len(batch)
    except Exception as exc:  # noqa: BLE001
        logger.warning("run log: write to %s failed (%s: %s)", table, type(exc).__name__, exc)
    return written


# --------------------------------------------------------------------------
# The invocation (process-global, like dit.runstate)
# --------------------------------------------------------------------------

@dataclasses.dataclass
class _Session:
    invocation_id: str
    workflow: str
    started_at: datetime
    parent_invocation_id: str | None = None
    #: True in a child process that logs under its parent's invocation.
    attached: bool = False
    run_ids: list[str] = dataclasses.field(default_factory=list)
    pipeline: str | None = None
    pipeline_commit: str | None = None
    parsed: Any = None
    extras: Any = None
    notes: dict[str, Any] = dataclasses.field(default_factory=dict)
    counts: dict[str, int] = dataclasses.field(default_factory=dict)
    run_ids_file: str | None = None
    owns_run_ids_file: bool = False
    #: Unit rows recorded while a stop is requested (SIGTERM, a failed
    #: variant): written by finish after the finished row.
    deferred: list[dict[str, Any]] = dataclasses.field(default_factory=list)


_session: _Session | None = None
_lock = threading.Lock()


def disabled() -> bool:
    return bool(os.environ.get(DISABLE_ENV))


def _current() -> _Session | None:
    """The invocation, starting an attached one in a child of a ``dit run``."""
    global _session
    if _session is not None or disabled():
        return _session
    parent = os.environ.get(INVOCATION_ENV)
    if not parent:
        return None
    with _lock:
        if _session is None:
            _session = _Session(
                invocation_id=parent, workflow=workflow_name(sys.argv[0] if sys.argv else ""),
                started_at=_now(), attached=True,
                run_ids_file=os.environ.get(RUN_IDS_FILE_ENV),
            )
    return _session


def active() -> bool:
    """True when this process logs."""
    return _current() is not None


def invocation_id() -> str | None:
    session = _current()
    return session.invocation_id if session else None


def _reset() -> None:
    """Forget the invocation (test isolation)."""
    global _session
    _session = None
    for state in (_writer.broken, _writer.cooling_until, _writer.failed_seconds,
                  _writer.schema_rejections, _writer.pending):
        state.clear()


def _count(key: str) -> None:
    session = _session
    if session is None:
        return
    with _lock:
        session.counts[key] = session.counts.get(key, 0) + 1


def _base_row(session: _Session) -> dict[str, Any]:
    return {"invocation_id": session.invocation_id, "event_time": ts(_now()),
            "workflow": session.workflow}


# --------------------------------------------------------------------------
# Run level: start, run context, finish
# --------------------------------------------------------------------------

def started_row(session: _Session, argv: Sequence[str],
                environ: Mapping[str, str], details: Mapping[str, Any]) -> dict[str, Any]:
    """The ``started`` row. Pure."""
    git = details.get("git") or {}
    return {
        **_base_row(session),
        "event": EVENT_STARTED,
        "event_time": ts(session.started_at),
        "parent_invocation_id": session.parent_invocation_id,
        "pipeline": environ.get("DIT_BUILD_PIPELINE") or None,
        "runtime": "cloud_build" if environ.get("BUILD_ID") else "local",
        "cloud_build_id": environ.get("BUILD_ID") or None,
        "dit_commit": (git.get("dit") or {}).get("commit"),
        "dit_ref": environ.get("DIT_BUILD_DIT_REF") or (git.get("dit") or {}).get("branch"),
        "pipeline_commit": environ.get("DIT_PIPELINE_COMMIT") or None,
        "pipeline_ref": environ.get("DIT_BUILD_REF") or None,
        "argv": redact_argv(argv),
        "details": dump_json(to_jsonable(dict(details))),
    }


def start(workflow_path: str | os.PathLike[str], argv: Sequence[str]) -> str | None:
    """Begin logging this ``dit run``: mint the invocation id, export it for
    child processes, write the ``started`` row. Returns the id, or None when
    the log is off (``DIT_NO_RUN_LOG``, or ``-h``/``--help`` in argv).

    Bounded before the workflow starts: the environment facts (git, package
    versions) get :data:`STARTED_DEADLINE_S` in all, and so does the insert;
    a row that does not land is kept and sent with the next write."""
    global _session
    try:
        if disabled() or any(a in ("-h", "--help") for a in argv):
            return None
        parent = os.environ.get(INVOCATION_ENV) or None
        session = _Session(
            invocation_id=uuid.uuid4().hex[:12], workflow=workflow_name(workflow_path),
            started_at=_now(), parent_invocation_id=parent,
        )
        try:
            import tempfile

            path = Path(tempfile.gettempdir()) / f"dit-run-ids-{session.invocation_id}"
            path.touch()
            session.run_ids_file, session.owns_run_ids_file = str(path), True
            os.environ[RUN_IDS_FILE_ENV] = str(path)
        except Exception:  # noqa: BLE001 -- children's run ids then stay unknown
            pass
        os.environ[INVOCATION_ENV] = session.invocation_id
        with _lock:
            _session = session
        logger.info("run log: invocation %s", session.invocation_id)
        environ = dict(os.environ)
        try:
            details = call_with_deadline(lambda: environment_details(environ),
                                         STARTED_DEADLINE_S, name="dit-runlog-env")
        except Exception as exc:  # noqa: BLE001 -- the row goes out without them
            details = {"env": redact_env(environ),
                       "problem": f"environment details: {type(exc).__name__}: {exc}"[:300]}
        _write(RUN_LOG_TABLE, [started_row(session, argv, environ, details)],
               deadline=STARTED_DEADLINE_S)
        return session.invocation_id
    except Exception as exc:  # noqa: BLE001 -- best effort, by contract
        logger.warning("run log: could not start (%s: %s)", type(exc).__name__, exc)
        return None


def capture_parse_args(module: Any) -> None:
    """Keep what the workflow module's ``parse_args`` returns (the namespace,
    or the namespace and extra argv of the cross-version wrappers), for the
    ``finished`` row. The namespace object is kept, not copied, so the row
    shows it as the workflow left it: sources and dates filled from the
    cohort, worker caps, the run context. Also takes the module's
    ``PIPELINE_NAME`` as the run's pipeline until a run context names one.
    No-op when the log is off."""
    try:
        session = _session
        if session is None:
            return
        # The pipeline, for runs that resolve no run context (dry runs).
        name = getattr(module, "PIPELINE_NAME", None)
        if isinstance(name, str) and not session.pipeline:
            session.pipeline = name
        original = getattr(module, "parse_args", None)
        if not callable(original):
            return

        @functools.wraps(original)
        def recording(*args: Any, **kwargs: Any) -> Any:
            result = original(*args, **kwargs)
            _remember_parsed(result)
            return result

        module.parse_args = recording
    except Exception as exc:  # noqa: BLE001
        logger.warning("run log: could not watch parse_args (%s)", exc)


def _remember_parsed(result: Any) -> None:
    session = _session
    if session is None:
        return
    if isinstance(result, tuple) and result and hasattr(result[0], "__dict__"):
        session.parsed, session.extras = result[0], list(result[1:])
    elif hasattr(result, "__dict__"):
        session.parsed = result


def note(key: str, value: Any) -> None:
    """Add ``key`` to the ``finished`` row's ``details.notes``: for what only
    a workflow knows and its namespace does not hold. Best effort."""
    session = _current()
    if session is None:
        return
    try:
        with _lock:
            session.notes[str(key)] = to_jsonable(value)
    except Exception:  # noqa: BLE001
        pass


def run_context_row(session: _Session, ctx: Any, *, pipeline: str | None,
                    runner: str | None) -> dict[str, Any]:
    """The ``run_context`` row of one resolved run context. Pure."""
    return {
        **_base_row(session),
        "event": EVENT_RUN_CONTEXT,
        "pipeline": pipeline,
        "run_ids": [ctx.run_id],
        "pipeline_commit": getattr(ctx, "pipeline_commit", None),
        "dit_commit": getattr(ctx, "dit_commit", None),
        "details": dump_json(to_jsonable({
            "run_context": ctx, "runner": runner, "attached": session.attached,
            "pid": os.getpid(),
        })),
    }


def note_run_context(ctx: Any, *, pipeline: str | None = None, runner: str | None = None) -> None:
    """Record a run context (``dit.workflow.resolve_run_context``): its run id
    joins the invocation's, for the Dataflow collection, and a ``run_context``
    row is written at once, so a run killed later still names its run ids."""
    session = _current()
    if session is None:
        return
    try:
        with _lock:
            if ctx.run_id not in session.run_ids:
                session.run_ids.append(ctx.run_id)
            session.pipeline = pipeline or session.pipeline
            session.pipeline_commit = getattr(ctx, "pipeline_commit", None)
        if session.run_ids_file:
            try:
                with open(session.run_ids_file, "a", encoding="utf-8") as f:
                    f.write(f"{ctx.run_id}\n")
            except Exception:  # noqa: BLE001
                pass
        _write(RUN_LOG_TABLE, [run_context_row(session, ctx, pipeline=pipeline, runner=runner)])
    except Exception as exc:  # noqa: BLE001
        logger.warning("run log: could not record run context (%s)", exc)


def _all_run_ids(session: _Session) -> list[str]:
    ids = list(session.run_ids)
    if session.run_ids_file:
        try:
            ids += Path(session.run_ids_file).read_text(encoding="utf-8").split()
        except Exception:  # noqa: BLE001
            pass
    return list(dict.fromkeys(i for i in ids if i))


def finished_row(
    session: _Session, *, exit_code: int, status: str, error: BaseException | None,
    stop_reason: str | None, run_ids: Sequence[str], finished_at: datetime,
) -> dict[str, Any]:
    """The ``finished`` row. Pure, apart from formatting ``error``'s traceback."""
    parsed = session.parsed
    counts = dict(session.counts)
    message = None
    tail = None
    # A SystemExit with a number says nothing; one with a text is the message.
    plain_exit = isinstance(error, SystemExit) and not isinstance(error.code, str)
    if error is not None and not plain_exit:
        message = scrub(str(error))[:MAX_ERROR_CHARS] or None
        if not isinstance(error, SystemExit):
            tail = scrub("".join(traceback.format_exception(error))[-8000:])
    config = to_jsonable(parsed) if parsed is not None else None
    return {
        **_base_row(session),
        "event": EVENT_FINISHED,
        "event_time": ts(finished_at),
        "parent_invocation_id": session.parent_invocation_id,
        "pipeline": session.pipeline,
        "experiment_id": getattr(parsed, "experiment_id", None) if parsed is not None else None,
        "status": status,
        "exit_code": exit_code,
        "duration_s": round((finished_at - session.started_at).total_seconds(), 3),
        "error_class": type(error).__name__ if error is not None else None,
        "error_message": message,
        "run_ids": list(run_ids),
        "pipeline_commit": session.pipeline_commit,
        "comparisons_identical": counts.get(f"{KIND_COMPARISON}:{COMPARISON_IDENTICAL}", 0),
        "comparisons_different": counts.get(f"{KIND_COMPARISON}:{COMPARISON_DIFFERENT}", 0),
        "comparisons_error": counts.get(f"{KIND_COMPARISON}:{COMPARISON_ERROR}", 0),
        "config": dump_json(config),
        "details": dump_json(to_jsonable({
            "units": counts, "notes": session.notes, "stop_reason": stop_reason,
            "traceback": tail, "extra_argv": session.extras,
        })),
    }


def dataflow_budget(environ: Mapping[str, str] | None = None) -> float:
    """Seconds for the Dataflow collection: :data:`DATAFLOW_BUDGET_ENV` when
    set, else :data:`DEFAULT_DATAFLOW_BUDGET_S` in Cloud Build (``BUILD_ID``
    set) and :data:`LOCAL_DATAFLOW_BUDGET_S` elsewhere. Pure."""
    environ = os.environ if environ is None else environ
    default = DEFAULT_DATAFLOW_BUDGET_S if environ.get("BUILD_ID") else LOCAL_DATAFLOW_BUDGET_S
    try:
        return max(0.0, float(environ.get(DATAFLOW_BUDGET_ENV, default)))
    except ValueError:
        return default


def dataflow_region(parsed: Any, environ: Mapping[str, str] | None = None) -> str:
    """The run's Dataflow region: its ``--dataflow-region``, else the
    ``DIT_DATAFLOW_REGION`` default."""
    environ = os.environ if environ is None else environ
    region = getattr(parsed, "dataflow_region", None) if parsed is not None else None
    return region or environ.get("DIT_DATAFLOW_REGION") or DEFAULT_DATAFLOW_REGION


def finish(*, result: Any = None, error: BaseException | None = None) -> None:
    """End the invocation: write the ``finished`` row first, then the unit rows
    deferred during a stop, then collect the run's Dataflow jobs (bounded;
    skipped on SIGTERM) and write their rows, then send any rows still pending
    after a transient failure. Never raises an ``Exception``; leaves
    ``SystemExit`` and ``KeyboardInterrupt`` from a second signal alone."""
    session = _session
    if session is None or session.attached:
        return
    try:
        stop_reason = runstate.stop_requested()
        exit_code = exit_code_of(error, result)
        status = run_status(exit_code, error, stop_reason)
        run_ids = _all_run_ids(session)
        finished_at = _now()
        rows = [finished_row(
            session, exit_code=exit_code, status=status, error=error,
            stop_reason=stop_reason, run_ids=run_ids, finished_at=finished_at,
        )]
        with _lock:
            deferred, session.deferred = list(session.deferred), []
        if status == STATUS_CANCELLED:
            # The grace period after SIGTERM is short, and cancelling the jobs
            # (the handler, already done) comes first: the finished row goes in
            # the first write, the deferred unit rows in the second, nothing else.
            if run_ids:
                reason = "skipped: cancelled (run `dit runlog enrich` later)"
                rows.append(_dataflow_event_row(session, run_ids, None, reason))
            _writer.cooling_until.pop(RUN_LOG_TABLE, None)
            _write(RUN_LOG_TABLE, rows)
            if deferred:
                _writer.cooling_until.pop(RUN_UNITS_TABLE, None)
                _write(RUN_UNITS_TABLE, deferred)
            return
        # The end of the run: try now, whatever a cool-off says; the unit rows
        # held after a transient failure go with the deferred ones, or alone.
        _writer.cooling_until.pop(RUN_LOG_TABLE, None)
        _write(RUN_LOG_TABLE, rows)
        if deferred:
            _writer.cooling_until.pop(RUN_UNITS_TABLE, None)
            _write(RUN_UNITS_TABLE, deferred)
        else:
            _writer.flush(RUN_UNITS_TABLE)
        if session.parsed is None:
            logger.info("run log: the workflow's parsed arguments were not captured (its "
                        "main does not call a module-level parse_args); config is empty")
        if run_ids and getattr(session.parsed, "runner", None) not in LOCAL_RUNNERS:
            collect_and_record(session, run_ids, since=session.started_at, until=finished_at,
                               region=dataflow_region(session.parsed),
                               budget_s=dataflow_budget(), collected_by="dit run")
        # Rows the collection could not land: one last try, unless the table
        # has just failed again (cooling off), which another try now would repeat.
        for table in (RUN_LOG_TABLE, RUN_UNITS_TABLE):
            _writer.flush(table, force=False)
        for table, kept in _writer.pending.items():
            if kept:
                logger.warning("run log: %d row(s) for %s could not be written before the "
                               "run ended", len(kept), table)
    except Exception as exc:  # noqa: BLE001 -- best effort, by contract
        logger.warning("run log: could not finish (%s: %s)", type(exc).__name__, exc)
    finally:
        if session.owns_run_ids_file and session.run_ids_file:
            try:
                Path(session.run_ids_file).unlink(missing_ok=True)
            except Exception:  # noqa: BLE001
                pass


# --------------------------------------------------------------------------
# Dataflow jobs
# --------------------------------------------------------------------------

def _dataflow_event_row(session: _Session, run_ids: Sequence[str], collection: Any,
                        note_text: str | None, *, region: str | None = None,
                        collected_by: str | None = None) -> dict[str, Any]:
    """The ``dataflow`` row: how the collection went. Pure."""
    summary = collection.summary() if collection is not None else {}
    return {
        **_base_row(session),
        "event": EVENT_DATAFLOW,
        "run_ids": list(run_ids),
        "dataflow_jobs": summary.get("jobs"),
        "details": dump_json(to_jsonable({**summary, "region": region, "note": note_text,
                                          "collected_by": collected_by})),
    }


def dataflow_job_row(session: _Session, job: Any, *, collected_by: str) -> dict[str, Any]:
    """The ``dataflow_job`` unit row of one :class:`dit.dataflow_jobs.JobRecord`. Pure."""
    from dit import dataflow_jobs

    metrics = job.metrics

    def total(name: str, scale: float = 1.0) -> float | None:
        value = metrics.get(name)
        return round(value * scale, 3) if value is not None else None

    startup = (
        (job.pool_started - job.create_time).total_seconds()
        if job.pool_started and job.create_time else None
    )
    return {
        **_base_row(session),
        "run_id": job.run_id,
        "kind": KIND_DATAFLOW_JOB,
        "unit": job.name,
        "status": job.short_state or None,
        "started_at": ts(job.create_time),
        "finished_at": ts(job.end_time),
        "duration_s": round(job.duration_s, 3) if job.duration_s is not None else None,
        "job_id": job.job_id,
        "region": job.region,
        "machine_type": job.machine_type,
        "max_workers": job.max_workers,
        "peak_workers": job.peak_workers,
        "vcpu_seconds": total("TotalVcpuTime"),
        "memory_gb_seconds": total("TotalMemoryUsage", 1 / 1024),
        "pd_gb_seconds": total("TotalPdUsage"),
        "shuffle_gb": total("TotalShuffleDataProcessed"),
        "details": dump_json(to_jsonable({
            "labels": job.labels, "start_time": job.start_time, "disk_size_gb": job.disk_size_gb,
            "num_workers": job.num_workers, "worker_image": job.worker_image,
            "sdk_version": job.sdk_version, "metrics": metrics,
            "worker_pool": {"started": job.pool_started, "stopped": job.pool_stopped,
                            "startup_s": startup},
            "steps": dataflow_jobs.step_spans(job.stages), "stages": job.stages,
            "errors": job.errors, "problems": job.problems, "collected_by": collected_by,
        })),
    }


def collect_and_record(session: _Session, run_ids: Sequence[str], *, since: datetime,
                       until: datetime | None, region: str, budget_s: float,
                       collected_by: str) -> int:
    """Collect the Dataflow jobs of ``run_ids`` and write a ``dataflow_job``
    row each and one ``dataflow`` event row. Returns the jobs written.
    Skipped when either table is switched off in this process, or the unit
    table is cooling off after a write that just failed: the rows would go
    nowhere (or only into the pending ones), so reading Dataflow for up to
    ``budget_s`` would only lengthen the run. ``dit runlog enrich`` collects
    them later."""
    broken = [t for t in (RUN_LOG_TABLE, RUN_UNITS_TABLE) if t in _writer.broken]
    if broken:
        logger.info("run log: Dataflow jobs not collected: %s cannot be written",
                    ", ".join(broken))
        return 0
    if _writer.cooling(RUN_UNITS_TABLE):
        note_text = (f"skipped: {RUN_UNITS_TABLE} is cooling off after a failed write; "
                     f"run `dit runlog enrich {session.invocation_id}` later")
        logger.warning("run log: %s", note_text)
        _write(RUN_LOG_TABLE, [_dataflow_event_row(session, run_ids, None, note_text,
                                                   region=region, collected_by=collected_by)])
        return 0
    if budget_s <= 0:
        _write(RUN_LOG_TABLE, [_dataflow_event_row(
            session, run_ids, None, f"skipped: {DATAFLOW_BUDGET_ENV}=0",
            region=region, collected_by=collected_by)])
        return 0
    from dit import dataflow_jobs

    collection = dataflow_jobs.collect(run_ids, region=region, since=since, until=until,
                                       budget_s=budget_s)
    rows = [dataflow_job_row(session, job, collected_by=collected_by) for job in collection.jobs]
    _write(RUN_LOG_TABLE, [_dataflow_event_row(session, run_ids, collection, None,
                                               region=region, collected_by=collected_by)])
    written = _write(RUN_UNITS_TABLE, rows)
    if not collection.complete:
        logger.warning("run log: Dataflow jobs of run(s) %s collected only in part (%s); "
                       "`dit runlog enrich %s` collects them later",
                       ", ".join(run_ids), "; ".join(collection.problems[:3]),
                       session.invocation_id)
    else:
        logger.info("run log: %d Dataflow job(s) recorded in %.1f s", written,
                    collection.seconds)
    return written


# --------------------------------------------------------------------------
# Unit level: executions and comparisons
# --------------------------------------------------------------------------

def execution_row(session: _Session, unit: str, *, run_id: str | None, status: str,
                  started_at: datetime | None, finished_at: datetime | None,
                  output_tables: Sequence[str], error: BaseException | None,
                  details: Mapping[str, Any] | None) -> dict[str, Any]:
    """An ``execution`` unit row. Pure."""
    duration = (finished_at - started_at).total_seconds() if started_at and finished_at else None
    extra = dict(details or {})
    if error is not None:
        extra["error_class"] = type(error).__name__
        extra["error_message"] = scrub(str(error))[:MAX_ERROR_CHARS]
    return {
        **_base_row(session),
        "run_id": run_id,
        "kind": KIND_EXECUTION,
        "unit": unit,
        "status": status,
        "started_at": ts(started_at),
        "finished_at": ts(finished_at),
        "duration_s": round(duration, 3) if duration is not None else None,
        "output_tables": [str(t) for t in dict.fromkeys(output_tables) if t],
        "details": dump_json(to_jsonable(extra)),
    }


def record_execution(
    unit: str, *, run_id: str | None, status: str, started_at: datetime | None,
    finished_at: datetime | None = None, output_tables: Sequence[str] = (),
    error: BaseException | None = None, details: Mapping[str, Any] | None = None,
) -> None:
    """Write an ``execution`` row: one mode, variant or binding. Best effort."""
    session = _current()
    if session is None:
        return
    try:
        _count(f"{KIND_EXECUTION}:{status}")
        _write_unit(session, execution_row(
            session, unit, run_id=run_id, status=status, started_at=started_at,
            finished_at=finished_at or _now(), output_tables=output_tables, error=error,
            details=details,
        ))
    except Exception as exc:  # noqa: BLE001
        logger.warning("run log: could not record execution %s (%s)", unit, exc)


def _write_unit(session: _Session, row: dict[str, Any]) -> None:
    """Write one unit row, or, while a stop is requested (SIGTERM, a failed
    variant), keep it for :func:`finish`, which writes the ``finished`` row
    first: after SIGTERM the grace period is short, and the blocks unwinding
    through ``outputs_expire`` would otherwise spend it on unit rows. A child
    process (attached) has no finish of its own, so it writes at once."""
    if runstate.stop_requested() and not session.attached:
        with _lock:
            session.deferred.append(row)
        return
    _write(RUN_UNITS_TABLE, [row])


#: table-check summary fields kept in a comparison row's details (v0.3.1);
#: ``sample_rows`` (data values, keyless mode only) is left out.
_SUMMARY_DROP = ("sample_rows",)


def _short(fqn: str) -> str:
    return fqn.rsplit(".", 1)[-1]


def comparison_row(
    session: _Session, table_a: str, table_b: str, *, rc: int,
    summary: Mapping[str, Any] | None, started_at: datetime | None,
    finished_at: datetime | None, run_id: str | None, details: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """A ``comparison`` unit row from table-check's JSON summary. Pure."""
    def count(key: str) -> int | None:
        try:
            return int(summary[key]) if summary and summary.get(key) is not None else None
        except (TypeError, ValueError):
            return None

    if summary is None:
        status = COMPARISON_ERROR
    else:
        status = COMPARISON_IDENTICAL if rc == 0 else COMPARISON_DIFFERENT
    duration = (finished_at - started_at).total_seconds() if started_at and finished_at else None
    kept = {k: v for k, v in (summary or {}).items() if k not in _SUMMARY_DROP}
    return {
        **_base_row(session),
        "run_id": run_id,
        "kind": KIND_COMPARISON,
        "unit": f"{_short(table_a)} vs {_short(table_b)}",
        "status": status,
        "started_at": ts(started_at),
        "finished_at": ts(finished_at),
        "duration_s": round(duration, 3) if duration is not None else None,
        "table_a": table_a,
        "table_b": table_b,
        "verdict": (summary or {}).get("verdict"),
        "rows_a": count("total_rows_a"),
        "rows_b": count("total_rows_b"),
        "rows_identical": count("rows_identical"),
        "rows_only_in_a": count("rows_only_in_a"),
        "rows_only_in_b": count("rows_only_in_b"),
        "rows_differing": count("rows_in_both_with_differences"),
        "details": dump_json(to_jsonable({**dict(details or {}), "summary": kept or None})),
    }


def record_comparison(
    table_a: str, table_b: str, *, rc: int, summary: Mapping[str, Any] | None,
    started_at: datetime | None, finished_at: datetime | None = None,
    details: Mapping[str, Any] | None = None,
) -> None:
    """Write a ``comparison`` row (``dit.compare.compare_tables``). Best effort."""
    session = _current()
    if session is None:
        return
    try:
        row = comparison_row(session, table_a, table_b, rc=rc, summary=summary,
                             started_at=started_at, finished_at=finished_at or _now(),
                             run_id=runstate.get_active_run_id(), details=details)
        _count(f"{KIND_COMPARISON}:{row['status']}")
        _write_unit(session, row)
    except Exception as exc:  # noqa: BLE001
        logger.warning("run log: could not record comparison (%s)", exc)


# --------------------------------------------------------------------------
# dit runlog enrich
# --------------------------------------------------------------------------

#: Bytes a lookup of one invocation may read (the log is small).
LOOKUP_MAX_BYTES = 1_000_000_000


def lookup_query() -> str:
    """An invocation's run ids, time window and region, from its run-log rows.
    ``until`` is NULL for a run that wrote no ``finished`` row (killed): its
    window then ends now. Parameter ``@invocation_id``. Pure."""
    return (
        "SELECT ARRAY_CONCAT_AGG(IFNULL(run_ids, [])) AS run_ids, "
        "MIN(event_time) AS since, "
        f"MAX(IF(event = '{EVENT_FINISHED}', event_time, NULL)) AS until, "
        "MAX(workflow) AS workflow, "
        "COALESCE(MAX(JSON_VALUE(config, '$.dataflow_region')), "
        "MAX(JSON_VALUE(details, '$.region'))) AS region "
        f"FROM `{RUN_LOG_TABLE}` WHERE invocation_id = @invocation_id"
    )


def lookup_invocation(invocation: str, *, client: Any = None) -> dict[str, Any] | None:
    """The ``lookup_query`` row of ``invocation``; None when it has no rows."""
    from google.cloud import bigquery

    client = client or bigquery.Client(project=PROJECT)
    rows = list(client.query(
        lookup_query(),
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=LOOKUP_MAX_BYTES,
            query_parameters=[bigquery.ScalarQueryParameter("invocation_id", "STRING",
                                                            invocation)],
        ),
    ).result())
    if not rows or rows[0]["since"] is None:
        return None
    row = rows[0]
    return {"run_ids": list(dict.fromkeys(row["run_ids"] or [])), "since": row["since"],
            "until": row["until"], "workflow": row["workflow"], "region": row["region"]}


def enrich(
    invocation: str, *, run_ids: Sequence[str] = (), region: str | None = None,
    since: datetime | None = None, until: datetime | None = None,
    budget_s: float = 600.0, lookup: Callable[[str], dict[str, Any] | None] = lookup_invocation,
) -> int:
    """Collect an invocation's Dataflow jobs again and append their rows
    (``collected_by='enrich'``). Run ids, window and region come from the run
    log unless all of ``run_ids`` and ``since`` are given. Idempotent in effect:
    queries take each job's latest row. Returns the jobs written."""
    found: dict[str, Any] = {}
    if not (run_ids and since):
        found = lookup(invocation) or {}
        if not found and not run_ids:
            raise ValueError(f"invocation {invocation} has no rows in {RUN_LOG_TABLE}; "
                             "pass --run-id and --since")
    ids = list(run_ids) or found.get("run_ids") or []
    if not ids:
        raise ValueError(f"invocation {invocation} recorded no run id; pass --run-id")
    window_start = since or found.get("since")
    if window_start is None:
        raise ValueError("no start time known; pass --since")
    session = _Session(invocation_id=invocation, workflow=found.get("workflow") or "",
                       started_at=window_start)
    return collect_and_record(
        session, ids, since=window_start, until=until or found.get("until") or _now(),
        region=region or found.get("region") or DEFAULT_DATAFLOW_REGION,
        budget_s=budget_s, collected_by="enrich",
    )
