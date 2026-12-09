"""Tests for the cache-integration layer in `workflows/pipe_gaps/mode_equivalence.py`.

These tests don't need real pipe_gaps installed — the workflow's pipe_gaps
imports are function-local (inside `_build_pipeline_for`), so importing the
module at the top of this test file works as long as dit itself is installed.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from dit import workflow as dit_workflow
from dit.workflow import RunContext

# This import works even without pipe_gaps; the workflow's pipe_gaps imports
# are inside function bodies, not at module level.
from workflows.pipe_gaps import mode_equivalence as mod


def _args(**overrides: Any) -> argparse.Namespace:
    """Build an argparse-like namespace with the fields the cache wrapper reads.

    The cache wrapper (``mod._run_with_cache`` -> ``dit.workflow.run_with_cache``)
    reads the per-run lineage off ``args.run_context`` (a :class:`RunContext`),
    while ``mod._build_cache_key`` reads ``args.pipeline_commit`` /
    ``args.worker_image_digest`` directly. We populate both from the same flat
    overrides so a single ``_args(...)`` call configures everything.
    """
    base = dict(
        start="2020-01-01",
        end="2020-12-31",
        tail_days=4,
        backfill_days=4,
        min_gap_length=1.0,
        n_hours_before=12,
        window_period_d=2,
        filter_good_seg="True",
        skip_open_gaps=False,
        ssvids="",
        source_messages="proj.ds.messages",
        source_segments="proj.ds.segments",
        # Per-`main()` context normally set inside main():
        run_id="rid01",
        experiment_id="exp01",
        no_cache=False,
        pipeline_commit="abc1234",
        unreviewed=False,
        pipeline_commit_parent=None,
        dit_commit="def5678",
        worker_image="gcr.io/foo/pipe-gaps:v0.9.6",
        worker_image_digest="gcr.io/foo/pipe-gaps@sha256:0011",
    )
    base.update(overrides)
    ns = argparse.Namespace(**base)
    # Stamp the RunContext the same way main() does (resolve_run_context()).
    ns.run_context = RunContext(
        pipeline_commit=ns.pipeline_commit,
        unreviewed=ns.unreviewed,
        pipeline_commit_parent=ns.pipeline_commit_parent,
        worker_image=ns.worker_image,
        worker_image_digest=ns.worker_image_digest,
        run_id=ns.run_id,
        dit_commit=ns.dit_commit,
    )
    return ns


# --------------------------------------------------------------------------
# canonical_params_dict
# --------------------------------------------------------------------------

def test_canonical_params_dict_includes_mode():
    p = mod.canonical_params_dict(_args(), mod.MODE_BF)
    assert p["mode"] == mod.MODE_BF


def test_canonical_params_dict_changes_with_mode():
    a = mod.canonical_params_dict(_args(), mod.MODE_BF)
    b = mod.canonical_params_dict(_args(), mod.MODE_BFD)
    assert a != b


def test_canonical_params_dict_bf_excludes_tail_and_backfill():
    # MODE_BF runs a single big-range slice; tail_days / backfill_days
    # are wired through execute_* for symmetry but BF doesn't read
    # them. They must not contribute to BF's cache key or changing
    # --tail-days would invalidate BF for no behavioural reason.
    p = mod.canonical_params_dict(_args(), mod.MODE_BF)
    assert "tail_days" not in p
    assert "backfill_days" not in p


def test_canonical_params_dict_bfd_includes_tail_and_backfill():
    # MODE_BFD does multiple daily slices controlled by tail_days +
    # backfill_days, so these DO affect its output.
    p = mod.canonical_params_dict(_args(), mod.MODE_BFD)
    assert p["tail_days"] == 4
    assert p["backfill_days"] == 4


def test_canonical_params_dict_bf_invariant_to_tail_change():
    # Concrete consequence: changing --tail-days alone should produce
    # the same BF cache key.
    a = mod.canonical_params_dict(_args(tail_days=4), mod.MODE_BF)
    b = mod.canonical_params_dict(_args(tail_days=10), mod.MODE_BF)
    assert a == b


def test_canonical_params_dict_excludes_plumbing():
    # Set various plumbing-only fields; they must not appear in the result.
    args = _args(
        experiment_id="ignored",
        run_id="ignored",
    )
    args.service_account = "ignored"  # set extra fields via attribute
    args.dataflow_region = "ignored"
    p = mod.canonical_params_dict(args, mod.MODE_BF)
    for plumbing_key in (
        "service_account", "dataflow_region", "bq_temp_dataset",
        "experiment_id", "run_id", "suffix", "image_tag", "worker_image",
        "dest_dataset",
    ):
        assert plumbing_key not in p, f"plumbing key {plumbing_key!r} leaked into params"


def test_canonical_params_dict_ssvids_sorted():
    # ssvids order doesn't affect output -> always sort.
    p = mod.canonical_params_dict(_args(ssvids="999,111,222"), mod.MODE_BF)
    assert p["ssvids"] == ["111", "222", "999"]


def test_canonical_params_dict_filter_good_seg_coerced_to_bool():
    p = mod.canonical_params_dict(_args(filter_good_seg="False"), mod.MODE_BF)
    assert p["filter_good_seg"] is False


# --------------------------------------------------------------------------
# _build_cache_key
# --------------------------------------------------------------------------

def test_build_cache_key_uses_args_context():
    key = mod._build_cache_key(_args(), mod.MODE_BF)
    assert key.pipeline_commit == "abc1234"
    assert key.worker_image_digest == "gcr.io/foo/pipe-gaps@sha256:0011"
    assert key.workflow_file_sha1 == mod.WORKFLOW_FILE_SHA1
    assert key.params["mode"] == mod.MODE_BF


def test_build_cache_key_extras_merge_into_params():
    key = mod._build_cache_key(
        _args(), mod.MODE_MUTATE_RECOVER,
        restricted_ssvids=sorted(["111", "999"]),
    )
    assert key.params["restricted_ssvids"] == ["111", "999"]
    assert key.params["mode"] == mod.MODE_MUTATE_RECOVER


# --------------------------------------------------------------------------
# _run_with_cache
# --------------------------------------------------------------------------

def _cached_row(**overrides: Any) -> dit_workflow.CachedRun:
    base = dict(
        run_id="prev-run",
        cache_key="prev-key",
        workflow=mod.WORKFLOW_NAME,
        pipeline="pipe-gaps",
        experiment_id="prev-exp",
        pipeline_commit="abc1234",
        unreviewed_code=False,
        dit_commit="def5678",
        workflow_file_sha1=mod.WORKFLOW_FILE_SHA1,
        worker_image="gcr.io/foo/pipe-gaps:v0.9.6",
        params={"mode": mod.MODE_BF},
        output_tables=["proj.ds.cached_bf_table"],
        dataflow_job_ids=[],
        cloud_build_id=None,
        started_at=datetime(2026, 5, 1, tzinfo=timezone.utc),
        finished_at=datetime(2026, 5, 1, 0, 30, tzinfo=timezone.utc),
        status=dit_workflow.STATUS_SUCCEEDED,
        expires_at=datetime(2026, 9, 1, tzinfo=timezone.utc),
    )
    base.update(overrides)
    return dit_workflow.CachedRun(**base)


def test_run_with_cache_hit_skips_execute_fn():
    execute_fn = MagicMock()
    with (
        patch.object(dit_workflow, "read_cache", return_value=_cached_row()),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
        patch.object(dit_workflow, "write_cache") as mock_write,
    ):
        result = mod._run_with_cache(
            execute_fn,
            args=_args(),
            mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table",
            execute_kwargs={},
        )
    execute_fn.assert_not_called()
    mock_write.assert_not_called()
    # Returns the CACHED FQN, not the fresh local one.
    assert result == "proj.ds.cached_bf_table"


@pytest.mark.parametrize("version, hit", [
    ("2026-12-06T07:00:00+00:00", True),
    ("unreadable:3f2a", False),
])
def test_run_with_cache_reads_no_row_when_a_source_version_is_unreadable(version, hit):
    """dit.cohorts.use_run_cache reaches the shared wrapper: with a source whose
    last-modified time could not be read, a cached row exists yet the mode runs
    and returns its own table, and the cache is not even consulted."""
    execute_fn = MagicMock()
    args = _args(source_versions={"proj.ds.messages": version})
    with (
        patch.object(dit_workflow, "read_cache", return_value=_cached_row()) as read,
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
        patch.object(dit_workflow, "write_cache") as write,
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
    ):
        result = mod._run_with_cache(
            execute_fn, args=args, mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table", execute_kwargs={},
        )
    if hit:
        execute_fn.assert_not_called()
        assert result == "proj.ds.cached_bf_table"
    else:
        read.assert_not_called()
        execute_fn.assert_called_once()
        write.assert_called_once()  # recorded, for cleanup
        assert result == "proj.ds.fresh_bf_table"


def test_run_with_cache_miss_runs_and_writes():
    execute_fn = MagicMock()
    with (
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
        patch.object(dit_workflow, "write_cache") as mock_write,
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
    ):
        result = mod._run_with_cache(
            execute_fn,
            args=_args(),
            mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table",
            execute_kwargs={"foo": "bar"},
        )
    execute_fn.assert_called_once_with(foo="bar")
    mock_write.assert_called_once()
    written_row = mock_write.call_args.args[0]
    # The view first (the comparison target a hit returns), then its
    # versioned table, so cancel_run drops both.
    assert written_row.output_tables == [
        "proj.ds.fresh_bf_table", "proj.ds.fresh_bf_table_versioned",
    ]
    assert written_row.status == dit_workflow.STATUS_SUCCEEDED
    assert written_row.pipeline == "pipe-gaps"
    # Returns the FRESH FQN (we just computed it).
    assert result == "proj.ds.fresh_bf_table"


def test_run_with_cache_records_a_failed_mode_so_cleanup_finds_its_tables():
    """A job that fails part-way leaves its view and versioned table behind.
    The row is written with status 'failed' before the error is re-raised, so
    `make dit-cancel` can drop both (2026-12-02: two such tables were orphaned)."""
    execute_fn = MagicMock(side_effect=RuntimeError("Dataflow pipeline failed"))
    with (
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "write_cache") as mock_write,
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
        pytest.raises(RuntimeError, match="Dataflow pipeline failed"),
    ):
        mod._run_with_cache(
            execute_fn,
            args=_args(),
            mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table",
            execute_kwargs={},
        )
    mock_write.assert_called_once()
    written_row = mock_write.call_args.args[0]
    assert written_row.status == dit_workflow.STATUS_FAILED
    assert written_row.output_tables == [
        "proj.ds.fresh_bf_table", "proj.ds.fresh_bf_table_versioned",
    ]


def test_a_failing_failed_row_write_keeps_the_runs_own_error():
    """If writing the failed row fails too, the run's own error propagates."""
    execute_fn = MagicMock(side_effect=RuntimeError("Dataflow pipeline failed"))
    with (
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "write_cache", side_effect=OSError("bq down")),
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
        pytest.raises(RuntimeError, match="Dataflow pipeline failed"),
    ):
        mod._run_with_cache(
            execute_fn, args=_args(), mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table", execute_kwargs={},
        )


def test_both_pipe_gaps_workflows_record_failures():
    """Both adapters pass the shared exception tuple to the generic wrapper."""
    from workflows.pipe_gaps import outage_recovery, raw_gaps

    for workflow in (mod, outage_recovery):
        with (
            patch.object(workflow, "_build_cache_key", return_value=MagicMock()),
            patch.object(dit_workflow, "run_with_cache",
                         return_value="proj.ds.v") as mock_rwc,
        ):
            workflow._run_with_cache(
                MagicMock(), args=_args(), mode=mod.MODE_BF,
                output_fqn="proj.ds.v", execute_kwargs={},
            )
        assert mock_rwc.call_args.kwargs["record_failures"] == raw_gaps.RECORDED_FAILURES
    assert raw_gaps.RECORDED_FAILURES == (Exception,)


def test_run_with_cache_empty_output_tables_treats_as_miss():
    # Degenerate state: a "succeeded" row with no output_tables. Without
    # the guard, all([]) -> True and indexing [0] would IndexError.
    execute_fn = MagicMock()
    with (
        patch.object(dit_workflow, "read_cache", return_value=_cached_row(output_tables=[])),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[]),
        patch.object(dit_workflow, "write_cache") as mock_write,
        patch.object(
            dit_workflow, "expires_at_for",
            return_value=datetime(2026, 9, 1, tzinfo=timezone.utc),
        ),
    ):
        result = mod._run_with_cache(
            execute_fn,
            args=_args(),
            mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table",
            execute_kwargs={},
        )
    execute_fn.assert_called_once()
    mock_write.assert_called_once()
    assert result == "proj.ds.fresh_bf_table"


def test_run_with_cache_stale_row_treats_as_miss():
    # Row exists but the referenced tables don't (TTL'd out).
    execute_fn = MagicMock()
    with (
        patch.object(dit_workflow, "read_cache", return_value=_cached_row()),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[False]),
        patch.object(dit_workflow, "write_cache") as mock_write,
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
    ):
        result = mod._run_with_cache(
            execute_fn,
            args=_args(),
            mode=mod.MODE_BF,
            output_fqn="proj.ds.fresh_bf_table",
            execute_kwargs={},
        )
    execute_fn.assert_called_once()
    mock_write.assert_called_once()
    assert result == "proj.ds.fresh_bf_table"


def test_run_with_cache_writes_unreviewed_rows():
    # Design invariant: unreviewed (snapshot / unmerged) runs ARE recorded.
    # args.unreviewed holds the resolved flag; it maps to the row's unreviewed_code.
    execute_fn = MagicMock()
    args = _args(unreviewed=True)
    with (
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
        patch.object(dit_workflow, "write_cache") as mock_write,
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
    ):
        mod._run_with_cache(
            execute_fn, args=args, mode=mod.MODE_BF,
            output_fqn="x", execute_kwargs={},
        )
    written_row = mock_write.call_args.args[0]
    assert written_row.unreviewed_code is True


def test_run_with_cache_includes_extras_in_key():
    # When extras change, the cache key changes (different lookup).
    args = _args()
    calls = []
    def fake_read(key):
        calls.append(key)
        return None
    with (
        patch.object(dit_workflow, "read_cache", side_effect=fake_read),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
        patch.object(dit_workflow, "write_cache"),
        patch.object(dit_workflow, "expires_at_for",
                     return_value=datetime(2026, 9, 1, tzinfo=timezone.utc)),
    ):
        mod._run_with_cache(
            MagicMock(), args=args, mode=mod.MODE_MUTATE_RECOVER,
            output_fqn="x", execute_kwargs={},
            cache_key_extras={"restricted_ssvids": ["a"]},
        )
        mod._run_with_cache(
            MagicMock(), args=args, mode=mod.MODE_MUTATE_RECOVER,
            output_fqn="x", execute_kwargs={},
            cache_key_extras={"restricted_ssvids": ["b"]},
        )
    assert calls[0] != calls[1], "different extras -> different cache keys"


# --------------------------------------------------------------------------
# Dataflow labels (M5a): pipe-gaps stamps dit_run_id so cancel_run can find
# this run's jobs by label.
# --------------------------------------------------------------------------

def test_dit_run_labels_includes_run_id():
    labels = mod._dit_run_labels(_args(run_id="abc123def456"))
    assert "dit_run_id=abc123def456" in labels


def test_dit_run_labels_full_set():
    args = _args(
        run_id="abc123def456",
        pipeline_commit="deadbeef",
        worker_image="us-central1-docker.pkg.dev/foo/core/pipe-gaps:v0.9.6",
    )
    labels = mod._dit_run_labels(args)
    keys = {label.split("=", 1)[0] for label in labels}
    assert keys == {
        "dit_run_id", "dit_commit_sha", "dit_worker_image_tag", "dit_launched_by",
    }
    # The image-tag label is sanitised to BQ-label-safe form (dots -> dashes).
    assert "dit_worker_image_tag=v0-9-6" in labels


# make_config, the argv and the real pipe-gaps config: tests/test_pipe_gaps_raw_gaps.py.
