"""Shared pytest fixtures."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dit import bq as dit_bq
from dit.workflow import MAX_NUM_WORKERS_CEILING_ENV, VCPU_BUDGET_ENV

#: The fixed "now" of the fake output expiry.
FAKE_EXPIRY_NOW = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _no_worker_cap_ceiling(monkeypatch):
    """Workflows read DIT_MAX_NUM_WORKERS_CEILING and DIT_VCPU_BUDGET when
    they parse their arguments; clear both so a developer's environment cannot
    change what the tests see. Tests that need them set them themselves."""
    monkeypatch.delenv(MAX_NUM_WORKERS_CEILING_ENV, raising=False)
    monkeypatch.delenv(VCPU_BUDGET_ENV, raising=False)


@pytest.fixture(autouse=True)
def _no_stop_request():
    """A run's stop request (``dit.runstate.request_stop``) is process-global:
    a test whose variant fails, or that simulates SIGTERM, would leave it set
    for every later test. Clear it around each test."""
    from dit import runstate

    runstate.clear_stop()
    yield
    runstate.clear_stop()


#: The last-modified time every source has in the tests (``dit.cohorts``).
FAKE_SOURCE_VERSION = "2026-12-06T07:00:00+00:00"


@pytest.fixture(autouse=True)
def source_modified(monkeypatch) -> dict[str, str]:
    """Every test runs with a fake ``dit.cohorts._table_modified``: a run on a
    source outside a frozen cohort reads its last-modified time, which would
    otherwise build a BigQuery client. The fake returns the value in the
    returned dict for a table, else ``FAKE_SOURCE_VERSION``; a test changes
    the dict to simulate a source that changed. Calls are counted under the
    key ``"_calls"``."""
    from dit import cohorts as dit_cohorts

    versions: dict[str, str] = {"_calls": "0"}

    def fake(fqn: str) -> str:
        versions["_calls"] = str(int(versions["_calls"]) + 1)
        return versions.get(fqn, FAKE_SOURCE_VERSION)

    monkeypatch.setattr(dit_cohorts, "_table_modified", fake)
    return versions


@pytest.fixture(autouse=True)
def run_log(monkeypatch) -> list[tuple[str, dict]]:
    """Every test runs with a fake run-log writer (``dit.runlog._insert_rows``,
    its only entry point to BigQuery) and a Dataflow API session that refuses
    to be built (``dit.dataflow_jobs._default_session``). The fake records each
    row as ``(table, row)``; a test that asks for this fixture reads the list.
    The run log is only on inside ``dit run`` (or a child of one, through
    ``DIT_INVOCATION_ID``): the variables are cleared before each test, and the
    invocation is forgotten after it."""
    import os

    from dit import dataflow_jobs, runlog

    rows: list[tuple[str, dict]] = []

    def fake_insert(table, batch, row_ids, **_):
        rows.extend((table, dict(row)) for row in batch)
        return True

    def no_session():
        raise RuntimeError("tests never call the Dataflow API")

    for name in (runlog.INVOCATION_ENV, runlog.RUN_IDS_FILE_ENV, runlog.DISABLE_ENV,
                 runlog.DATAFLOW_BUDGET_ENV):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(runlog, "_insert_rows", fake_insert)
    monkeypatch.setattr(dataflow_jobs, "_default_session", no_session)
    runlog._reset()
    yield rows
    runlog._reset()
    # `dit run` exports these with os.environ, not through monkeypatch.
    for name in (runlog.INVOCATION_ENV, runlog.RUN_IDS_FILE_ENV):
        os.environ.pop(name, None)


@pytest.fixture(autouse=True)
def output_expiry(monkeypatch) -> list[tuple[tuple[str, ...], int | None]]:
    """Every test runs with a fake ``dit.bq.set_output_expiration``: setting an
    output's expiry would otherwise build a BigQuery client and patch real
    tables. The fake records each call as ``(fqns, days)``; a test that asks
    for this fixture reads the list. Tests of the real function capture it at
    import (``tests/test_bq.py``) and pass a fake client."""
    calls: list[tuple[tuple[str, ...], int | None]] = []

    def fake(fqns, *, days=None, now=None, client=None, project=None):
        calls.append((tuple(fqns), days))
        chosen = days if days is not None else dit_bq.DEFAULT_OUTPUT_EXPIRATION_DAYS
        return dit_bq.OutputExpiration(
            expires=FAKE_EXPIRY_NOW + timedelta(days=chosen), days=chosen,
            overridden=days is not None, largest_bytes=0,
            tables=tuple(dict.fromkeys(fqns)), missing=(),
        )

    monkeypatch.setattr(dit_bq, "set_output_expiration", fake)
    return calls
