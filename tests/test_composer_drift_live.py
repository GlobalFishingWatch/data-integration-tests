"""Opt-in: the drift specs against a real composer-dags-production checkout.

Skipped unless a checkout with ``origin/main`` is found, as in
``tests/test_composer.py``: ``$DIT_COMPOSER_DAGS_DIR``, else
``$PROJECTS/composer-dags-production``, else a sibling of this repo. The
checkout is read with ``git show`` only and never fetched, so these tests see
whatever ``origin/main`` it last fetched.

They assert structure and verdicts, never production's values:

* every spec's snapshot and task ids exist, so every spec can be read;
* port visits has no drift;
* every spec declared ``in_sync=True`` has no drift. The ones known to drift
  are ``xfail(strict=True)``, each with its reason (``KNOWN_DRIFT``): the test
  fails once such a spec is back in sync, until its entry is removed;
* every frozen spec (a workflow's layer for an older pipeline version) is in
  sync at its own composer commit. It skips when the checkout lacks that
  commit. A failure there is a change in DIT, since production cannot move a
  fixed commit.

A drift failure is the signal this check exists for, not a broken test: read
``dit run workflows/composer_drift.py --workflow <name> --detail``.
"""

from __future__ import annotations

import pytest

from dit import composer, drift
from workflows import composer_drift as runner


def _live_commit() -> str | None:
    repo = composer.default_composer_dir()
    if not (repo / ".git").exists():
        return None
    try:
        return composer.resolve_ref(repo, composer.DEFAULT_REF)
    except RuntimeError:
        return None


pytestmark = pytest.mark.skipif(
    _live_commit() is None, reason="no composer-dags-production checkout with origin/main",
)


@pytest.fixture(scope="module")
def live() -> tuple[tuple[drift.WorkflowReport, ...], tuple[drift.WorkflowError, ...]]:
    return drift.run_specs(runner.SPECS, composer.default_composer_dir(), _live_commit())


def test_every_specs_snapshot_and_tasks_exist(live) -> None:
    reports, errors = live

    assert [(e.spec.name, e.message) for e in errors] == []
    assert [r.spec.name for r in reports] == [spec.name for spec in runner.SPECS]
    for report in reports:
        assert [s.task.task_id for s in report.steps] == [
            step.task_id for step in report.spec.steps
        ]
        # Every mirrored task is a container task with an image and a command.
        assert all(s.task.image and s.argv.production.positionals for s in report.steps)


def test_port_visits_is_in_sync_with_production(live) -> None:
    reports, _ = live
    (report,) = [r for r in reports if r.spec.name == "port_visits/ais"]

    assert report.spec.in_sync
    assert [f.field for f in report.fields if not f.matches] == []
    assert [s.spec.step for s in report.steps if s.drift] == []
    # Port visits' verdict only. When this test was written (2026-11-19) port
    # visits was the one spec expected in sync, so the exit code over every
    # report was its verdict; since then pipe-segment and pipe-gaps are expected
    # in sync too, and test_every_in_sync_spec_has_no_drift covers them.
    assert drift.exit_code([report], ()) == 0


#: Specs declared ``in_sync=True`` that drift at composer ``origin/main`` today,
#: with why. Read with the drift runner at composer 38c57d3cc (2026-12-03); the
#: pipe-segment entries again at 728f967eb (2026-12-10). Remove an entry when the
#: workflow is ported: the strict xfail then fails until it is.
KNOWN_DRIFT = {
    "pipe_gaps/mode_equivalence": (
        "the AIS v5 DAG runs pipe-gaps v0.18.0 since composer PR #3182 (2026-12-02), "
        "which removes --eval-last, and sizes the daily job e2-custom-2-2560 since "
        "composer PR #3172 (2026-12-02); DIT drives v0.17.1 on e2-custom-2-3072"
    ),
    "pipe_segment/identity_match_key": (
        "the AIS v3 DAG runs pipe-segment v6.1.1, with renamed commands (v6.1.0 since "
        "composer PR #3167, 2026-11-30; v6.1.1 since PR #3195, 2026-12-05); DIT "
        "drives v5.1.0"
    ),
    "pipe_segment/ais": (
        "the AIS v3 DAG runs pipe-segment v6.1.1, with renamed commands (v6.1.0 since "
        "composer PR #3167, 2026-11-30; v6.1.1 since PR #3195, 2026-12-05); DIT "
        "drives v5.1.0"
    ),
}


def _in_sync_params() -> list:
    """Every spec declared in sync, the known-drifting ones as strict xfails."""
    return [
        pytest.param(
            spec.name,
            id=spec.name,
            marks=(pytest.mark.xfail(strict=True, reason=KNOWN_DRIFT[spec.name])
                   if spec.name in KNOWN_DRIFT else ()),
        )
        for spec in runner.SPECS
        if spec.in_sync
    ]


def test_known_drift_names_only_specs_declared_in_sync() -> None:
    """A stale or misspelt entry would mark nothing and hide nothing."""
    in_sync = {spec.name for spec in runner.SPECS if spec.in_sync}
    assert set(KNOWN_DRIFT) <= in_sync


@pytest.mark.parametrize("name", _in_sync_params())
def test_every_in_sync_spec_has_no_drift(live, name: str) -> None:
    reports, _ = live
    (report,) = [r for r in reports if r.spec.name == name]

    assert [f.field for f in report.fields if not f.matches] == []
    assert [s.spec.step for s in report.steps if s.drift] == []
    assert drift.exit_code([report], ()) == 0


def _has_commit(commit: str) -> bool:
    try:
        composer.resolve_ref(composer.default_composer_dir(), commit)
    except RuntimeError:
        return False
    return True


@pytest.mark.parametrize("spec", runner.FROZEN_SPECS, ids=lambda spec: spec.name)
def test_every_frozen_spec_is_in_sync_at_its_own_commit(spec: drift.WorkflowSpec) -> None:
    """A workflow's older layer (base plus that version's adjustments) against
    production at the composer commit where production last ran the version.

    Production cannot move these: the commit is fixed. So a failure is a
    change in DIT (the base, or an adjustment), not in production. The ref
    passed to ``run_specs`` is deliberately ``origin/main``: a frozen spec
    must be read at its own commit whatever ref the run asks for.
    """
    if not _has_commit(spec.composer_ref):
        pytest.skip(f"composer checkout lacks {spec.composer_ref[:12]}")
    reports, errors = drift.run_specs((spec,), composer.default_composer_dir(), _live_commit())

    assert [(e.spec.name, e.message) for e in errors] == []
    (report,) = reports
    assert report.spec.frozen and report.spec.in_sync
    assert (report.dag.commit or "").startswith(spec.composer_ref[:12])
    assert [f.field for f in report.fields if not f.matches] == []
    assert [s.spec.step for s in report.steps if s.drift] == []
    assert drift.exit_code(reports, ()) == 0
