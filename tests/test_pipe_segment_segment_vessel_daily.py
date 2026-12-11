"""Tests for ``workflows/pipe_segment/segment_vessel_daily.py``.

What they pin:

* the unit, a (mode, side) variant: ``--modes`` entries, canonical order, the
  default selection and its reference;
* the plan: the days of every call of every mode, chunks, the chain check,
  and the number of calls of a default run;
* the pin window: the lookback of ``window_days - 1`` days is in the copy;
* the argv of a call: production's flags in production's order, the
  exclusive ``--end-date``, the labels, ``--window-days`` only when given;
  and, read from the pipelines' sources where a checkout is at hand, that
  pipe-segment (v6.1.1 and the PR head) and gfw-common v0.28.0 declare every
  flag the argv passes;
* the output guard (only ``tech_great_expectations``), the refusal of tables
  that hold rows, and the checks after the run (rows, unique keys);
* the image policy: auto-build for unreviewed code, the refusal of reviewed
  code that is not v6.1.1 on the default image, the base on its own image;
* the run cache: what is in the key, and that a base key does not depend on
  the head's commit;
* ``main``'s order of steps, the exact comparison and the exit code;
  ``--dry-run`` creates nothing; ``--job-costs``;
* ``6_parallel``: opt-in, and a run without it plans exactly what it planned
  before the mode existed (a fingerprint computed at origin/main 1614279);
  the slices, the refusals (flags without the mode, no sequential reference,
  bad or single slices, more slices at once than a table's DML places), the
  warnings (shared monthly partitions, the append rate), every slice in
  flight at once (a barrier), the cap, a failed slice, the stop request, the
  run cache, and the judgement against the declaration through ``main``.

No docker, BigQuery, registry or git call reaches the outside: every boundary
is patched. The static source reads use ``git show`` on local checkouts and
skip when there are none.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import hashlib
import importlib.util
import json
import logging
import os
import re
import threading
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from dit import adjust, cli, composer, git_info, runstate
from dit import bq as dit_bq
from dit import orchestration as dit_orchestration
from dit import workflow as dit_workflow
from dit.cache import compute_cache_key
from dit.workflow import RunContext
from workflows.pipe_segment import identity_match_key as imk
from workflows.pipe_segment import segment_vessel_daily as mod

REPO_ROOT = Path(__file__).resolve().parents[1]
GE = "world-fishing-827.tech_great_expectations"
PIN = (
    f"{GE}.dit_exp_exp_segment_vessel_daily_segment_identity_daily_20241126_20250115"
    f"_20261209t101500z"
)
SUFFIX = "exp_abc1234_f00d00"
D = date.fromisoformat
BASE = mod.Variant(mod.MODE_BF, mod.SIDE_BASE)
HEAD_BF = mod.Variant(mod.MODE_BF)
BUILT = "gcr.io/world-fishing-827/dit/pipe-segment:dit-abc1234"
#: What the patched ``expires_at_for`` returns (it would read BigQuery).
EXPIRES = datetime(2027, 1, 8, tzinfo=timezone.utc)


def _args(*cli_args: str, window: tuple[str, str] = ("2024-12-25", "2025-01-14")):
    """A parsed namespace over the default window, stamped as ``main`` stamps it."""
    args = mod.parse_args([
        "--experiment-id", "exp", "--dest-dataset", "tech_great_expectations",
        "--start", window[0], "--end", window[1], *cli_args,
    ])
    args.run_id, args.commit_sha = "0123456789ab", "abc1234"
    return args


def _flags(argv: list[str]) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for token in argv[1:]:
        name, _, value = token.partition("=")
        found.setdefault(name, []).append(value)
    return found


def _labels(argv: list[str]) -> dict[str, str]:
    return dict(pair.split("=", 1) for pair in _flags(argv)["--labels"])


def _jobs(args, variant) -> tuple[mod.Job, ...]:
    return mod.jobs_of(args, variant)


def _spans(args, variant) -> list[tuple[str, str]]:
    return [(job.start.isoformat(), job.end.isoformat()) for job in _jobs(args, variant)]


# --------------------------------------------------------------------------
# variants
# --------------------------------------------------------------------------

def test_default_is_the_base_twice_and_the_head_in_every_shape() -> None:
    args = _args()

    assert [v.label for v in args.variants] == [
        "1_bf@base", "1_bf", "2_bfd", "3_bftruncate", "4_daily@base", "4_daily", "8_chunks",
    ]
    # The reference is production's code over the whole window.
    assert args.variants[0] == BASE
    assert args.compare == mod.COMPARE_REFERENCE
    assert args.source_table == mod.DEFAULT_SOURCE_TABLE
    # The default comes from dit.cohorts; a change there must be deliberate.
    assert mod.DEFAULT_SOURCE_TABLE == "gfw-int-ais-staging-datalake.segments_v1.segment_identity_daily"
    assert args.base_image == mod.PRODUCTION_IMAGE == mod.DEFAULT_IMAGE_TAG
    # A base row records the full commit id, as other run rows do.
    assert len(mod.PRODUCTION_COMMIT) == 40


def test_entries_are_canonical_order_whatever_was_typed_and_collapse() -> None:
    args = _args("--modes", "4_daily, 1_bf@base,4_daily,8_chunks@base")

    assert [v.label for v in args.variants] == ["1_bf@base", "4_daily", "8_chunks@base"]
    assert [v.tag for v in args.variants] == ["1_bf_base", "4_daily", "8_chunks_base"]


@pytest.mark.parametrize("modes", ["", "5_bf", "1_bf@head2", "1_bf:full-history", "4_daily@"])
def test_an_unknown_or_empty_entry_is_refused(modes: str) -> None:
    with pytest.raises(SystemExit, match="mode"):
        _args("--modes", modes)


def test_base_image_without_a_base_entry_is_refused() -> None:
    with pytest.raises(SystemExit, match="nothing would run on it"):
        _args("--modes", "1_bf,4_daily", "--base-image", "example.invalid/pipe-segment:v6.1.0")

    args = _args("--modes", "1_bf@base,1_bf", "--base-image", "example.invalid/x:v6.1.0")
    assert args.base_image == "example.invalid/x:v6.1.0"


# --------------------------------------------------------------------------
# the plan
# --------------------------------------------------------------------------

def test_every_mode_cuts_the_default_window_as_documented() -> None:
    args = _args("--modes", ",".join(mod.MODES))

    assert _spans(args, mod.Variant(mod.MODE_BF)) == [("2024-12-25", "2025-01-14")]
    assert _spans(args, mod.Variant(mod.MODE_BFD)) == [
        ("2024-12-25", "2025-01-11"),
        ("2025-01-12", "2025-01-12"), ("2025-01-13", "2025-01-13"), ("2025-01-14", "2025-01-14"),
    ]
    assert _spans(args, mod.Variant(mod.MODE_BFTRUNCATE)) == [
        ("2024-12-25", "2025-01-14"),
        ("2025-01-12", "2025-01-12"), ("2025-01-13", "2025-01-13"), ("2025-01-14", "2025-01-14"),
    ]
    daily = _spans(args, mod.Variant(mod.MODE_DAILY))
    assert len(daily) == 21 and daily[0] == ("2024-12-25",) * 2 and daily[-1] == ("2025-01-14",) * 2
    # 15-day chunks put an edge inside a 30-day window: the second chunk reads
    # its own lookback into the first chunk's days.
    assert _spans(args, mod.Variant(mod.MODE_CHUNKS)) == [
        ("2024-12-25", "2025-01-08"), ("2025-01-09", "2025-01-14"),
    ]


def test_month_chunks_cut_at_the_month_boundary() -> None:
    args = _args("--modes", "8_chunks", "--chunks", "month")

    assert _spans(args, mod.Variant(mod.MODE_CHUNKS)) == [
        ("2024-12-25", "2024-12-31"), ("2025-01-01", "2025-01-14"),
    ]


def test_a_default_run_makes_54_calls() -> None:
    plans = mod._plans(_args())

    # Base: 1 + 21; head: 1 + 4 + 4 + 21 + 2.
    assert {v.label: len(jobs) for v, jobs in plans.items()} == {
        "1_bf@base": 1, "1_bf": 1, "2_bfd": 4, "3_bftruncate": 4, "4_daily@base": 21,
        "4_daily": 21, "8_chunks": 2,
    }
    assert sum(map(len, plans.values())) == 54


def test_jobs_are_numbered_and_know_their_exclusive_end() -> None:
    (first, *_, last) = _jobs(_args(), mod.Variant(mod.MODE_BFD))

    assert (first.iteration, first.total, first.days) == (1, 4, 18)
    assert (last.start, last.end_exclusive) == (D("2025-01-14"), D("2025-01-15"))


def test_a_chunk_list_that_leaves_a_gap_is_refused_at_parse_time() -> None:
    gap = '[["2024-12-25", "2024-12-31"], ["2025-01-02", "2025-01-14"]]'
    with pytest.raises(SystemExit, match="gap"):
        _args("--modes", "8_chunks", "--chunks", gap)

    with pytest.raises(SystemExit, match="--chunks"):
        _args("--chunks", "fortnight")


def test_tail_days_is_checked_only_when_a_mode_reads_it() -> None:
    one_day = ("2024-12-25", "2024-12-25")
    assert _args("--modes", "1_bf@base,4_daily", window=one_day).tail_days == 3

    with pytest.raises(SystemExit, match="--tail-days"):
        _args("--modes", "2_bfd", window=one_day)
    with pytest.raises(SystemExit, match="must be <="):
        _args(window=("2025-01-02", "2025-01-01"))


def test_no_tail_makes_the_tail_modes_one_call_over_the_window() -> None:
    args = _args("--modes", "2_bfd,3_bftruncate", "--tail-days", "0")

    for mode in (mod.MODE_BFD, mod.MODE_BFTRUNCATE):
        assert _spans(args, mod.Variant(mode)) == [("2024-12-25", "2025-01-14")]


# --------------------------------------------------------------------------
# the pin window
# --------------------------------------------------------------------------

def test_the_copy_holds_the_lookback_of_every_call() -> None:
    window = mod.pin_window(D("2024-12-25"), D("2025-01-14"), mod.PIPELINE_WINDOW_DAYS)

    # 29 days before the first day, through the last day: [2024-11-26, 2025-01-15).
    assert window == dit_bq.SourceWindow(
        column="summary_timestamp", start=D("2024-11-26"), end=D("2025-01-15"),
    )
    assert window.predicate() == (
        "DATE(summary_timestamp) >= '2024-11-26' AND DATE(summary_timestamp) < '2025-01-15'"
    )


def test_window_days_changes_the_lookback_and_reaches_every_call() -> None:
    args = _args("--window-days", "3", "--modes", "1_bf@base,4_daily")

    assert mod.window_days(args) == 3
    assert mod.pin_window(*args.date_range, mod.window_days(args)).start == D("2024-12-23")
    for variant in args.variants:
        for job in _jobs(args, variant):
            argv = mod.job_argv(args, job, suffix=SUFFIX, source=PIN)
            assert _flags(argv)["--window-days"] == ["3"]

    with pytest.raises(SystemExit, match="--window-days"):
        _args("--window-days", "0")


# --------------------------------------------------------------------------
# the argv
# --------------------------------------------------------------------------

def test_a_call_passes_productions_flags_in_productions_order() -> None:
    args = _args("--modes", "4_daily")
    job = _jobs(args, mod.Variant(mod.MODE_DAILY))[0]

    argv = mod.job_argv(args, job, suffix=SUFFIX, source=PIN)

    labels = [token for token in argv if token.startswith("--labels=")]
    assert argv[0] == "segment-vessel-daily"
    assert argv[1:1 + len(labels)] == labels
    assert argv[1 + len(labels):] == [
        "--no-rich-logging",
        "--project=world-fishing-827",
        "--start-date=2024-12-25",
        # pipe-segment's end is exclusive.
        "--end-date=2024-12-26",
        f"--bq-in-segment-identity-daily={PIN}",
        f"--bq-out-segment-vessel-daily={GE}.segment_vessel_daily_{SUFFIX}_4_daily",
    ]


def test_labels_name_the_call_and_are_valid_bigquery_labels() -> None:
    args = _args("--experiment-id", "pr-257_x", "--modes", "2_bfd@base")
    job = _jobs(args, mod.Variant(mod.MODE_BFD, mod.SIDE_BASE))[1]

    labels = _labels(mod.job_argv(args, job, suffix=SUFFIX, source=PIN))

    assert labels == {
        "environment": "develop", "resource_creator": "dit", "step": "segment_vessel_daily",
        "experiment_id": "pr-257_x", "dit_workflow": "pipe_segment_segment_vessel_daily",
        "dit_mode": "2_bfd", "dit_side": "base", "dit_iteration": "2",
        "dit_total_iterations": "4", "dit_slice_start": "2025-01-12",
        "dit_slice_end": "2025-01-12", "dit_run_id": "0123456789ab", "dit_commit_sha": "abc1234",
    }
    assert all(re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", key) for key in labels)
    assert all(re.fullmatch(r"[a-z0-9_-]{0,63}", value) for value in labels.values())


def test_repeated_labels_parse_into_one_dict_with_gfw_commons_action() -> None:
    """pipe-segment's ``--labels`` is gfw-common's ``labels_option``: ``nargs='*'``
    with ``NestedKeyValueAction``. The action is the same in the installed
    gfw-common and at v0.28.0, which pipe-segment v6.1.1 pins
    (``git diff v0.10.0 v0.28.0 -- src/gfw/common/cli/actions.py`` is empty)."""
    from gfw.common.cli.actions import NestedKeyValueAction

    parser = argparse.ArgumentParser()
    parser.add_argument("--labels", nargs="*", action=NestedKeyValueAction, required=True)
    args = _args("--modes", "1_bf")
    argv = mod.job_argv(args, _jobs(args, HEAD_BF)[0], suffix=SUFFIX, source=PIN)

    parsed, _ = parser.parse_known_args(argv[1:])

    assert parsed.labels == _labels(argv)
    assert len(parsed.labels) == 13


def test_output_tables_are_per_variant_and_sanitised() -> None:
    args = _args()

    assert mod.output_table(args, "my-exp_abc_1", BASE) == (
        f"{GE}.segment_vessel_daily_my_exp_abc_1_1_bf_base"
    )
    assert len({mod.output_table(args, SUFFIX, v) for v in args.variants}) == 7
    with pytest.raises(ValueError, match="unsafe"):
        mod.output_table(args, "x.y", BASE)


# Static reads of the sources, where checkouts are at hand.

def _checkout(name: str) -> str | None:
    path = os.path.join(imk.DEFAULT_PROJECTS_DIR, name)
    return path if (Path(path) / ".git").exists() else None


PIPE_SEGMENT = _checkout("pipe-segment")
GFW_COMMON = _checkout("gfw-common")
COMMAND_FILE = "src/pipe_segment/cli/commands/segment_vessel_daily.py"
OPTIONS_FILE = "src/pipe_segment/cli/options.py"


def _pipe_segment_refs() -> list[str]:
    refs = ("v6.1.1", "origin/pr-257")
    if PIPE_SEGMENT is None:
        return []
    return [ref for ref in refs if git_info.show_file(PIPE_SEGMENT, ref, COMMAND_FILE)]


def _gfw_common_flags() -> frozenset[str] | None:
    """--labels, --start-date, --end-date, and the global bool options with
    their --no- forms, from gfw-common v0.28.0 (pipe-segment v6.1.1's pin)."""
    if GFW_COMMON is None:
        return None
    shared = git_info.show_file(GFW_COMMON, "v0.28.0", "src/gfw/common/cli/shared_options.py")
    cli_source = git_info.show_file(GFW_COMMON, "v0.28.0", "src/gfw/common/cli/cli.py")
    if shared is None or cli_source is None:
        return None
    builtins = adjust.declared_flags(cli_source)
    return (adjust.declared_flags(shared) | builtins
            | {f"--no-{flag[2:]}" for flag in builtins if flag.startswith("--")})


@pytest.mark.skipif(not _pipe_segment_refs() or _gfw_common_flags() is None,
                    reason="no pipe-segment checkout with v6.1.1 / origin/pr-257, or no "
                           "gfw-common checkout with v0.28.0")
@pytest.mark.parametrize("ref", _pipe_segment_refs() or ["skipped"])
def test_every_flag_of_a_call_is_declared_by_the_cli_at_the_ref(ref: str) -> None:
    """The command rejects unknown flags (``allow_unknown=False``), so an
    undeclared flag would fail every call. A static read of source, not a run
    of the CLI."""
    command = git_info.show_file(PIPE_SEGMENT, ref, COMMAND_FILE)
    options = git_info.show_file(PIPE_SEGMENT, ref, OPTIONS_FILE)
    declared = adjust.declared_flags(command) | adjust.declared_flags(options) | _gfw_common_flags()
    assert "allow_unknown" in command and "return False" in command
    assert '"segment-vessel-daily"' in command

    args = _args("--window-days", "30", "--modes", ",".join(mod.MODES))
    for variant in args.variants:
        for job in _jobs(args, variant):
            argv = mod.job_argv(args, job, suffix=SUFFIX, source=PIN)
            assert adjust.undeclared_flags(argv, declared) == ()


# --------------------------------------------------------------------------
# guards
# --------------------------------------------------------------------------

def test_an_output_outside_the_dit_dataset_is_refused_at_parse_time() -> None:
    with pytest.raises(SystemExit, match=f"writes only to {GE}"):
        _args("--dest-dataset", "scratch_someone")


@pytest.mark.parametrize("suffix", ["a.b", "a b", "a`b", ""])
def test_an_unsafe_suffix_is_refused(suffix: str) -> None:
    with pytest.raises(SystemExit):
        _args("--suffix", suffix, "--skip-pipelines")


def test_skip_pipelines_needs_a_suffix_and_excludes_dry_run() -> None:
    with pytest.raises(SystemExit, match="pass its --suffix"):
        _args("--skip-pipelines")
    with pytest.raises(SystemExit, match="nothing to do"):
        _args("--skip-pipelines", "--suffix", "x", "--dry-run")


def test_production_input_and_source_table_are_exclusive() -> None:
    assert _args("--production-input").source_table == mod.PRODUCTION_SOURCE_TABLE
    assert _args("--source-table", "p.d.t").source_table == "p.d.t"
    with pytest.raises(SystemExit):
        _args("--production-input", "--source-table", "p.d.t")


def test_tables_that_hold_rows_are_refused() -> None:
    args = _args("--modes", "1_bf@base,1_bf")
    held = mod.output_table(args, SUFFIX, HEAD_BF)

    with (patch.object(mod, "nonempty_tables", side_effect=lambda fqns, **_: [held]),
          pytest.raises(SystemExit, match="already hold rows") as raised):
        mod.require_empty_outputs(args, SUFFIX)
    assert held in str(raised.value)


def test_output_problems_names_empty_tables_and_duplicated_keys() -> None:
    tables = {BASE: f"{GE}.a", HEAD_BF: f"{GE}.b", mod.Variant(mod.MODE_DAILY): f"{GE}.c"}

    def with_rows(fqns, **_):
        return [f"{GE}.a", f"{GE}.c"]

    def duplicates(fqn):
        return 2 if fqn.endswith("c") else 0

    with (patch.object(mod, "nonempty_tables", side_effect=with_rows),
          patch.object(mod, "count_duplicate_keys", side_effect=duplicates) as dupes):
        problems = mod.output_problems(tables)

    assert problems == [
        f"1_bf: {GE}.b holds no rows; a run on zero rows proves nothing",
        f"4_daily: {GE}.c has 2 key(s) (seg_id, ssvid, day) that occur more than once; "
        f"table-check cannot pair its rows",
    ]
    # The key check reads only tables that hold rows.
    assert [call.args[0] for call in dupes.call_args_list] == [f"{GE}.a", f"{GE}.c"]


def test_the_duplicate_key_query_groups_by_name() -> None:
    sql = mod.duplicate_keys_query(f"{GE}.t")

    assert "GROUP BY seg_id, ssvid, day HAVING COUNT(*) > 1" in sql
    assert f"`{GE}.t`" in sql


# --------------------------------------------------------------------------
# images
# --------------------------------------------------------------------------

def test_the_planned_head_image() -> None:
    args = _args()

    assert mod.planned_head_image(args, "abc1234", unreviewed=False) == mod.DEFAULT_IMAGE_TAG
    assert mod.planned_head_image(args, "abc1234", unreviewed=True).startswith(BUILT)
    assert mod.planned_head_image(_args("--image-tag", "x/y:z"), "abc1234", True) == "x/y:z"
    assert "working tree" in mod.planned_head_image(_args("--build-from-source"), "abc1234", True)


#: The full commit the tag v6.1.1 names, in these tests.
TAG = "81780b9" + "0" * 33


def _release_check(args, *, commit, unreviewed=False, head_image=mod.DEFAULT_IMAGE_TAG,
                   tag_commit=TAG):
    """``check_reviewed_head`` with these arguments, as a callable."""
    return lambda: mod.check_reviewed_head(
        args, commit=commit, unreviewed=unreviewed, head_image=head_image, tag_commit=tag_commit,
    )


@pytest.mark.parametrize("commit, refused", [("81780b9", False), ("4f00baa", True)])
def test_reviewed_code_other_than_the_release_is_refused_on_the_default_image(commit, refused):
    check = _release_check(_args(), commit=commit)
    if refused:
        with pytest.raises(SystemExit, match="the comparison would test nothing"):
            check()
    else:
        check()


@pytest.mark.parametrize("cli_args, kwargs", [
    ((), {"unreviewed": True}),                       # its image is built from its commit
    ((), {"head_image": "x/y:z"}),                    # an explicit image
    (("--build-from-source",), {}),                   # the working tree
    (("--modes", "1_bf@base,4_daily@base"), {}),      # no head variant
    (("--skip-pipelines", "--suffix", "s"), {}),      # nothing runs
])
def test_the_release_check_does_not_apply(cli_args, kwargs) -> None:
    _release_check(_args(*cli_args), commit="4f00baa", **kwargs)()


@pytest.mark.parametrize("commit", ["", "8178"])
def test_a_commit_shorter_than_a_short_sha_never_matches_the_tag(commit: str) -> None:
    with pytest.raises(SystemExit, match="would test nothing"):
        _release_check(_args(), commit=commit)()


def test_the_pin_role_names_the_source_by_a_hash() -> None:
    staging = mod.pin_role(mod.DEFAULT_SOURCE_TABLE)

    assert staging == mod.pin_role(mod.DEFAULT_SOURCE_TABLE)
    assert staging != mod.pin_role(mod.PRODUCTION_SOURCE_TABLE)
    assert re.fullmatch(r"segment_vessel_daily_[0-9a-f]{8}", staging)


def test_an_unreadable_tag_only_warns(caplog) -> None:
    _release_check(_args(), commit="4f00baa", tag_commit=None)()

    assert "cannot read tag v6.1.1" in caplog.text


def test_the_base_runs_its_own_image_even_with_build_from_source() -> None:
    args = _args("--build-from-source", "--modes", "1_bf@base,1_bf")
    args.image_tag = "head-image"

    assert mod.variant_image(args, BASE) == mod.PRODUCTION_IMAGE
    assert mod._docker_run_kwargs(args, BASE)["build_from_source"] is False
    assert mod._docker_run_kwargs(args, HEAD_BF)["build_from_source"] is True
    assert mod._docker_run_kwargs(args, HEAD_BF) | {"build_from_source": None} == {
        "entrypoint": "pipe-segment", "volumes": ["gcp:/root/.config"], "service": "dev",
        "build_from_source": None, "project_name": "dit-pipe-segment-svd-exp-1_bf",
    }


# --------------------------------------------------------------------------
# run cache
# --------------------------------------------------------------------------

def _stamped(args):
    args.base_image_digest = "prod@sha256:base"
    args.head_image_digest = "head@sha256:head"
    return args


def test_the_cache_params_hold_side_window_calls_and_the_pinned_copy() -> None:
    args = _stamped(_args())

    params = mod.canonical_params_dict(args, mod.Variant(mod.MODE_CHUNKS), source=PIN)

    assert params == {
        "mode": "8_chunks", "side": "head", "start": "2024-12-25", "end": "2025-01-14",
        "slices": (["2024-12-25", "2025-01-08"], ["2025-01-09", "2025-01-14"]),
        "window_days": None, "source": PIN,
    }


def test_a_base_key_does_not_depend_on_the_heads_commit_and_a_head_key_does() -> None:
    one, other = _stamped(_args()), _stamped(_args())
    other.commit_sha = "def5678"

    def key(args, variant, source=PIN) -> str:
        return compute_cache_key(mod.cache_key(args, variant, source=source))

    assert key(one, BASE) == key(other, BASE)
    assert key(one, HEAD_BF) != key(other, HEAD_BF)
    base_key = mod.cache_key(one, BASE, source=PIN)
    assert base_key.worker_image_digest == "prod@sha256:base"
    assert base_key.pipeline_commit == mod.BASE_SIDE_COMMIT
    # A new pin is a new copy, so a new key.
    assert key(one, BASE) != key(one, BASE, source=PIN + "x")


_CTX = RunContext(
    pipeline_commit="abc1234", unreviewed=True, pipeline_commit_parent=None,
    worker_image=BUILT, worker_image_digest="head@sha256:head", run_id="0123456789ab",
    dit_commit="ditsha0",
)


def test_run_with_cache_gets_the_variants_table_ctx_and_failure_policy() -> None:
    args = _stamped(_args("--modes", "1_bf@base,1_bf", "--build-from-source"))
    args.run_context, args.image_tag = _CTX, BUILT
    seen = []
    with patch.object(mod.dit_workflow, "run_with_cache",
                      side_effect=lambda fn, **kw: seen.append(kw) or kw["output_fqn"]):
        results = mod.run_all(args, suffix=SUFFIX, source=PIN)

    base, head = seen
    assert results.tables == {BASE: base["output_fqn"], HEAD_BF: head["output_fqn"]}
    assert results.slice_failures == {}
    # The base's row records the base image; the head's, the run's.
    assert base["ctx"].worker_image == mod.PRODUCTION_IMAGE
    assert head["ctx"] is _CTX
    # A head from the working tree never reads the cache: an uncommitted change
    # is not in the key.
    assert (base["use_cache"], head["use_cache"]) == (True, False)
    assert base["record_failures"] == mod.RECORDED_FAILURES
    assert issubclass(mod.JobFailed, SystemExit)
    assert base["execute_kwargs"]["variant"] == BASE


def test_a_cache_hit_returns_the_earlier_table_and_runs_nothing() -> None:
    args = _stamped(_args("--modes", "1_bf@base"))
    args.run_context = _CTX
    earlier = f"{GE}.segment_vessel_daily_earlier_1_bf_base"
    row = type("Row", (), {"output_tables": [earlier]})()
    with (patch.object(dit_workflow, "read_cache", return_value=row),
          patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
          patch.object(dit_workflow, "write_cache") as write,
          patch.object(mod.dit_docker, "run") as docker):
        assert mod.run_variant_cached(args, BASE, suffix=SUFFIX, source=PIN) == earlier

    docker.assert_not_called()
    write.assert_not_called()


def test_a_failed_call_ends_the_variant_and_writes_a_failed_row() -> None:
    args = _stamped(_args("--modes", "2_bfd"))
    args.run_context, args.image_tag = _CTX, BUILT
    rcs = iter([0, 0, 1, 0])
    with (patch.object(dit_workflow, "read_cache", return_value=None),
          patch.object(dit_workflow, "expires_at_for", return_value=EXPIRES),
          patch.object(dit_workflow, "write_cache") as write,
          patch.object(mod.dit_docker, "run", side_effect=lambda *a, **k: next(rcs)) as docker,
          pytest.raises(mod.JobFailed, match=r"2_bfd call 3/4 \[2025-01-13, 2025-01-13\]")):
        mod.run_variant_cached(args, mod.Variant(mod.MODE_BFD), suffix=SUFFIX, source=PIN)

    assert docker.call_count == 3
    (row,), _ = write.call_args
    assert row.status == "failed"
    assert row.output_tables == [f"{GE}.segment_vessel_daily_{SUFFIX}_2_bfd"]


def _written_rows(args, variants) -> dict:
    """The ``dit_runs`` row each of ``variants`` writes on a cache miss."""
    rows = {}
    for variant in variants:
        with (patch.object(dit_workflow, "read_cache", return_value=None),
              patch.object(dit_workflow, "expires_at_for", return_value=EXPIRES),
              patch.object(dit_workflow, "write_cache") as write,
              patch.object(mod.dit_docker, "run", return_value=0)):
            mod.run_variant_cached(args, variant, suffix=SUFFIX, source=PIN)
        (rows[variant],), _ = write.call_args
    return rows


def test_a_base_row_records_the_base_images_provenance_and_a_head_row_the_runs() -> None:
    args = _stamped(_args("--modes", "1_bf@base,1_bf"))
    # The run's own context: an unreviewed snapshot of the checkout.
    args.run_context = RunContext(
        pipeline_commit="5a95b0f", unreviewed=True, pipeline_commit_parent="abc1234",
        worker_image=BUILT, worker_image_digest="head@sha256:head", run_id="0123456789ab",
        dit_commit="ditsha0",
    )
    args.image_tag = BUILT

    rows = _written_rows(args, [BASE, HEAD_BF])

    base, head = rows[BASE], rows[HEAD_BF]
    # The base's table was written by production's v6.1.1, not by the checkout.
    assert (base.pipeline_commit, base.unreviewed_code, base.pipeline_commit_parent) == (
        mod.PRODUCTION_COMMIT, False, None)
    assert (base.worker_image, base.run_id) == (mod.PRODUCTION_IMAGE, "0123456789ab")
    assert (head.pipeline_commit, head.unreviewed_code, head.pipeline_commit_parent) == (
        "5a95b0f", True, "abc1234")
    assert head.worker_image == BUILT


def test_a_base_row_of_another_image_says_what_dit_cannot_know() -> None:
    assert mod.base_provenance(mod.PRODUCTION_IMAGE) == (mod.PRODUCTION_COMMIT, False)
    # Neither commit nor review state of an arbitrary image is known: the
    # marker, and unreviewed, as dit.snapshot.is_unreviewed answers when unsure.
    assert mod.base_provenance("example.invalid/pipe-segment:pr-1") == (
        mod.BASE_SIDE_COMMIT, True)


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------

class _Boundaries:
    """Every boundary of ``main()``, patched; ``calls`` records their order."""

    def __init__(self, *, docker_rc=0, compare_rc=0, nonempty_before=(), with_rows=None,
                 duplicates=0, unreviewed=True, tag_commit=TAG):
        self.calls: list[str] = []
        self.docker_rc, self.compare_rc = docker_rc, compare_rc
        self.nonempty_before, self.with_rows = list(nonempty_before), with_rows
        self.duplicates, self.unreviewed, self.tag_commit = duplicates, unreviewed, tag_commit
        self.docker: list[tuple[str, list[str], dict]] = []
        self.compared: list[tuple[str, str, dict]] = []
        self.pins: list[dict] = []
        self.context: dict = {}
        self.dirty_checks: list[dict] = []
        self.ran = False

    def _resolve(self, **kwargs):
        self.calls.append("resolve_run_context")
        self.context = kwargs
        image = kwargs["worker_image"]
        if kwargs["check_images"] is None and self.unreviewed and image == mod.DEFAULT_IMAGE_TAG:
            image = BUILT
        return RunContext(
            pipeline_commit="abc1234", unreviewed=self.unreviewed, pipeline_commit_parent=None,
            worker_image=image, worker_image_digest=f"{image}@sha256:x", run_id="0123456789ab",
            dit_commit="ditsha0",
        )

    def _nonempty(self, fqns, **_):
        """Before any call ran: ``nonempty_before``; after: ``with_rows``
        (``None`` = every table holds rows)."""
        self.calls.append("nonempty_tables")
        if not self.ran:
            return [fqn for fqn in fqns if fqn in self.nonempty_before]
        return [fqn for fqn in fqns if self.with_rows is None or fqn in self.with_rows]

    def _pin(self, source, **kwargs):
        self.calls.append("pin")
        self.pins.append({"source": source, **kwargs})
        return PIN

    def _docker(self, image, argv, **kwargs):
        self.calls.append("docker")
        self.ran = True
        self.docker.append((image, argv, kwargs))
        return self.docker_rc

    def _compare(self, a, b, **kwargs):
        self.calls.append("compare")
        self.compared.append((a, b, kwargs))
        rc = self.compare_rc
        return rc(a, b) if callable(rc) else rc

    def _dirty_warning(self, repo_dir, **kwargs):
        self.dirty_checks.append(kwargs)
        return False

    @contextlib.contextmanager
    def patched(self):
        with (
            patch.object(mod, "resolve_run_context", side_effect=self._resolve),
            patch.object(mod, "resolve_pipeline_commit",
                         side_effect=lambda *a, **k: (self.calls.append("resolve_pipeline_commit"),
                                                      ("abc1234", self.unreviewed))[1]),
            patch.object(mod, "_tag_commit", side_effect=lambda *a: self.tag_commit),
            patch.object(mod.dit_git_info, "warn_if_image_misses_dirty_tree",
                         side_effect=self._dirty_warning),
            patch.object(mod, "_image_digest", side_effect=lambda image: (
                self.calls.append("digest"), f"{image}@sha256:b")[1]),
            patch.object(mod, "nonempty_tables", side_effect=self._nonempty),
            patch.object(mod, "count_duplicate_keys", side_effect=lambda fqn: (
                self.calls.append("keys"), self.duplicates)[1]),
            patch.object(mod.dit_bq, "pin_source_into_experiment", side_effect=self._pin),
            patch.object(mod.dit_bq, "require_pinned_source", side_effect=lambda fqn, **_: fqn),
            patch.object(dit_workflow, "read_cache", return_value=None),
            patch.object(dit_workflow, "expires_at_for", return_value=EXPIRES),
            patch.object(dit_workflow, "write_cache",
                         side_effect=lambda row: self.calls.append("write_cache")),
            patch.object(mod.dit_docker, "run", side_effect=self._docker),
            patch.object(mod.dit_compare, "compare_tables", side_effect=self._compare),
            patch.object(mod.uuid, "uuid4", return_value=type("U", (), {"hex": "f00d00ffff"})()),
            patch.object(mod, "datetime", wraps=datetime) as clock,
        ):
            clock.now.return_value = datetime(2026, 12, 9, 10, 15, tzinfo=timezone.utc)
            yield self


def _main(*cli_args: str, **boundaries):
    b = _Boundaries(**boundaries)
    # A compare-only run reads tables an earlier run wrote.
    b.ran = "--skip-pipelines" in cli_args
    with b.patched():
        try:
            rc = mod.main(["--experiment-id", "exp", "--dest-dataset", "tech_great_expectations",
                           *cli_args])
        except SystemExit as exc:
            rc = exc
    return rc, b


def test_main_checks_pins_runs_checks_then_compares() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf,8_chunks")

    assert rc == 0
    assert b.calls == [
        "resolve_run_context", "nonempty_tables", "digest", "pin",
        "docker", "write_cache", "docker", "write_cache", "docker", "docker", "write_cache",
        "nonempty_tables", "keys", "keys", "keys", "compare", "compare",
    ]


def test_main_pins_the_window_with_its_lookback_once() -> None:
    rc, b = _main("--modes", "1_bf@base,4_daily")

    assert rc == 0
    (pin,) = b.pins
    assert pin["source"] == mod.DEFAULT_SOURCE_TABLE
    assert pin["role"] == mod.pin_role(mod.DEFAULT_SOURCE_TABLE)
    assert pin["experiment_id"] == "exp"
    assert pin["window"] == dit_bq.SourceWindow(
        column="summary_timestamp", start=D("2024-11-26"), end=D("2025-01-15"))
    # 50 GB by default here, not DIT's 1 TB.
    assert pin["dry_run"] is False and pin["max_bytes"] == 50 * 10**9
    assert {_flags(argv)["--bq-in-segment-identity-daily"][0] for _, argv, _ in b.docker} == {PIN}


def test_main_runs_the_base_on_productions_image_and_the_head_on_the_built_one() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf")

    assert rc == 0
    assert [image for image, _, _ in b.docker] == [mod.PRODUCTION_IMAGE, BUILT]
    # Unreviewed code on the default image: the harness builds its image.
    assert b.context["check_images"] is None
    assert b.context["default_worker_image"] == mod.DEFAULT_IMAGE_TAG
    assert b.context["runner"] == "docker"
    assert all(kw["entrypoint"] == "pipe-segment" for _, _, kw in b.docker)


def test_main_builds_nothing_when_no_head_variant_runs() -> None:
    rc, b = _main("--modes", "1_bf@base,4_daily@base")

    assert rc == 0
    assert b.context["check_images"] is mod._no_images
    assert {image for image, _, _ in b.docker} == {mod.PRODUCTION_IMAGE}
    # No head image runs, so a dirty checkout does not matter.
    assert b.dirty_checks == []


@pytest.mark.parametrize("cli_args", [(), ("--dry-run",), ("--build-from-source",)])
def test_main_checks_for_a_dirty_tree_the_head_image_would_miss(cli_args) -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", *cli_args)

    assert rc == 0
    assert b.dirty_checks == [{"commit": "abc1234",
                               "build_from_source": "--build-from-source" in cli_args}]


def test_main_compares_exactly_with_the_reference_and_fails_on_a_difference() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf,4_daily",
                  compare_rc=lambda a, b_: int(b_.endswith("_4_daily")))

    assert rc == 1
    assert [(a.rsplit("_", 2)[-2:], b_.rsplit("_", 1)[-1], kw) for a, b_, kw in b.compared] == [
        (["bf", "base"], "bf", {"keys": mod.COMPARE_KEYS, "exact": True}),
        (["bf", "base"], "daily", {"keys": mod.COMPARE_KEYS, "exact": True}),
    ]


def test_main_does_not_compare_an_empty_table_or_duplicated_keys() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", with_rows=())

    assert rc == 1 and "compare" not in b.calls and "keys" not in b.calls

    rc, b = _main("--modes", "1_bf@base,1_bf", duplicates=3)
    assert rc == 1 and "compare" not in b.calls


def test_main_refuses_tables_that_hold_rows_before_pinning() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", "--suffix", "old",
                  nonempty_before=[f"{GE}.segment_vessel_daily_old_1_bf"])

    assert isinstance(rc, SystemExit) and "already hold rows" in str(rc)
    assert "pin" not in b.calls and "docker" not in b.calls


def test_main_refuses_reviewed_code_that_is_not_the_release_before_pinning() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", unreviewed=False, tag_commit="4f00baa" + "0" * 33)

    assert isinstance(rc, SystemExit) and "would test nothing" in str(rc)
    assert b.calls == ["resolve_run_context"]


def test_main_on_the_release_itself_runs_and_warns_that_both_sides_match(caplog) -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", unreviewed=False, tag_commit="abc1234" + "0" * 33)

    assert rc == 0
    assert "the head and the base run the same image" in caplog.text


def test_main_skip_pipelines_checks_and_compares_the_tables_of_the_suffix() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", "--skip-pipelines", "--suffix", "old")

    assert rc == 0
    assert b.calls == ["resolve_run_context", "nonempty_tables", "keys", "keys", "compare"]
    assert b.context["check_images"] is mod._no_images
    assert b.compared[0][:2] == (f"{GE}.segment_vessel_daily_old_1_bf_base",
                                 f"{GE}.segment_vessel_daily_old_1_bf")


def test_main_skip_comparisons_only_runs() -> None:
    rc, b = _main("--modes", "1_bf@base", "--skip-comparisons")

    assert rc == 0 and b.calls[-1] == "write_cache"


def test_main_skip_pipelines_and_skip_comparisons_does_nothing_after_resolving() -> None:
    rc, b = _main("--modes", "1_bf@base,1_bf", "--skip-pipelines", "--suffix", "old",
                  "--skip-comparisons")

    assert rc == 0 and b.calls == ["resolve_run_context"]


def test_main_reuses_only_the_copy_of_the_same_source() -> None:
    """The staging and production inputs share their table name; the copy's
    name tells them apart by a hash of the full name."""
    checked: list[str] = []

    def require(fqn, **_):
        checked.append(fqn)
        return fqn

    for source in ([], ["--production-input"]):
        b = _Boundaries()
        with b.patched(), patch.object(mod.dit_bq, "require_pinned_source", side_effect=require):
            assert mod.main(["--experiment-id", "exp", "--dest-dataset", "tech_great_expectations",
                             "--modes", "1_bf@base", "--reuse-pin", "20261209t101500z",
                             *source]) == 0
        assert not b.pins
    staging, production = checked
    assert staging != production
    assert mod.pin_role(mod.DEFAULT_SOURCE_TABLE) in staging
    assert mod.pin_role(mod.PRODUCTION_SOURCE_TABLE) in production


def test_main_in_parallel_lets_the_others_finish_and_compares_nothing_on_a_failure() -> None:
    def failing_head_bf(image, argv, **kwargs):
        b.calls.append("docker")
        b.docker.append((image, argv, kwargs))
        return 1 if argv[-1].endswith("_1_bf") else 0

    b = _Boundaries()
    with b.patched(), patch.object(mod.dit_docker, "run", side_effect=failing_head_bf):
        with pytest.raises(mod.JobFailed, match="1_bf call 1/1"):
            mod.main(["--experiment-id", "exp", "--dest-dataset", "tech_great_expectations",
                      "--modes", "1_bf@base,1_bf,4_daily", "--parallel"])

    # The base's one call and the head's 21 daily calls still ran.
    assert len(b.docker) == 1 + 1 + 21
    assert "compare" not in b.calls and "keys" not in b.calls


def test_dry_run_reports_the_plan_and_creates_nothing(caplog) -> None:
    caplog.set_level(logging.INFO)
    rc, b = _main("--dry-run")

    assert rc == 0
    assert "resolve_run_context" not in b.calls and "docker" not in b.calls
    assert "write_cache" not in b.calls and "compare" not in b.calls
    (pin,) = b.pins
    assert pin["dry_run"] is True
    assert "plan: 7 variant(s), 54 call(s), 6 comparison(s)" in caplog.text
    assert f"{BUILT} (built from commit abc1234 unless it exists)" in caplog.text
    assert "pipe-segment segment-vessel-daily --labels=environment=develop" in caplog.text


def test_dry_run_still_refuses_reviewed_code_that_is_not_the_release() -> None:
    rc, b = _main("--dry-run", unreviewed=False, tag_commit="4f00baa" + "0" * 33)

    assert isinstance(rc, SystemExit) and not b.pins


def test_the_workflow_loads_the_way_dit_run_loads_it() -> None:
    path = REPO_ROOT / mod.WORKFLOW_NAME
    cli._ensure_workflows_root_on_path(path)

    module = cli._exec_workflow_module(importlib.util.spec_from_file_location(path.stem, path))

    assert callable(module.main)


# --------------------------------------------------------------------------
# --job-costs
# --------------------------------------------------------------------------

def test_job_costs_parses_alone_and_validates_the_run_id() -> None:
    args = mod.parse_args(["--job-costs", "0123456789ab", "--dest-dataset", "anything"])

    assert args.job_costs == "0123456789ab" and args.job_costs_days == 3
    with pytest.raises(SystemExit, match="not a run id"):
        mod.parse_args(["--job-costs", "x'; DROP"])
    with pytest.raises(SystemExit, match="--job-costs-days"):
        mod.parse_args(["--job-costs", "0123456789ab", "--job-costs-days", "0"])


def test_the_job_costs_query_is_parameterised_and_groups_by_name() -> None:
    sql = mod.job_costs_query()

    assert f"FROM `{mod.QUERY_LOG}`" in sql
    assert "@run_id" in sql and "@first_day" in sql and "@last_day" in sql
    assert "GROUP BY side, mode, statement_type" in sql
    assert "l.key = 'dit_run_id'" in sql
    assert mod.job_costs_window(D("2026-12-09"), 3) == (D("2026-12-06"), D("2026-12-09"))


def test_job_costs_are_printed_with_totals() -> None:
    rows = [
        {"side": "base", "mode": "1_bf", "statement_type": "SELECT", "jobs": 21,
         "bytes_billed": 2_100_000_000, "slot_ms": 42_000, "elapsed_ms": 63_000},
        {"side": "head", "mode": "1_bf", "statement_type": "SELECT", "jobs": 1,
         "bytes_billed": 74_000_000, "slot_ms": 9_000, "elapsed_ms": 4_000},
    ]

    text = mod.format_job_costs("0123456789ab", rows, D("2026-12-06"), D("2026-12-09"))

    assert "BigQuery jobs of run 0123456789ab, created 2026-12-06..2026-12-09" in text
    assert text.splitlines()[-1].split() == ["total", "22", "2.174", "51.0", "67.0"]
    assert "none found" in mod.format_job_costs("0123456789ab", [], D("2026-12-06"),
                                                D("2026-12-09"))


def test_main_with_job_costs_reads_the_log_and_runs_nothing(capsys) -> None:
    class _Client:
        def __init__(self, project):
            self.project = project

        def query(self, sql, job_config):
            self.sql, self.config = sql, job_config
            _Client.last = self
            return type("Job", (), {"result": lambda _self: []})()

    with patch.object(mod.bigquery, "Client", _Client), \
            patch.object(mod, "resolve_run_context") as resolve:
        assert mod.main(["--job-costs", "0123456789ab"]) == 0

    resolve.assert_not_called()
    config = _Client.last.config
    assert config.maximum_bytes_billed == mod.JOB_COSTS_MAX_BYTES
    assert {p.name: p.value for p in config.query_parameters}["run_id"] == "0123456789ab"
    assert "none found" in capsys.readouterr().out


# --------------------------------------------------------------------------
# the drift spec's tokens are what a call runs
# --------------------------------------------------------------------------

def test_the_drift_tokens_are_one_reference_call_over_the_run() -> None:
    from workflows.pipe_segment import composer_drift

    tokens = composer_drift.segment_vessel_daily_tokens({
        "start_date": D("2026-08-15"), "end_date": D("2026-08-15"),
        "end_date_exclusive": D("2026-08-16"),
    })
    parsed = composer.parse_argv(tokens, multi=composer_drift.drift.LABELS_MULTI_VALUE)

    assert parsed.positionals == ("pipe-segment", "segment-vessel-daily")
    assert (parsed.value("--start-date"), parsed.value("--end-date")) == (
        "2026-08-15", "2026-08-16")
    assert parsed.value("--bq-in-segment-identity-daily") == mod.DEFAULT_SOURCE_TABLE
    assert parsed.value("--project") == "world-fishing-827"
    assert "--window-days" not in parsed.names()


# --------------------------------------------------------------------------
# 6_parallel: slices at the same time
# --------------------------------------------------------------------------

PAR = mod.Variant(mod.MODE_PARALLEL)
PAR_BASE = mod.Variant(mod.MODE_PARALLEL, mod.SIDE_BASE)
#: The staging datalake's 15 months, the owner's planned run.
FIFTEEN_MONTHS = ("2025-05-01", "2026-07-31")
WITH_PAR = ("--modes", "1_bf@base,6_parallel")


def test_the_mode_is_opt_in() -> None:
    args = _args()

    assert mod.MODES[-1] == mod.MODE_PARALLEL
    assert mod.MODE_PARALLEL not in mod.SEQUENTIAL_MODES
    assert not any(variant.parallel for variant in args.variants)
    assert args.parallel_slices == ()
    assert args.slices == mod.DEFAULT_SLICES_SPEC and args.max_concurrent_slices is None


#: The pin and suffix the fingerprints were computed with.
_GOLDEN_PIN = f"{GE}.pin"

#: sha256 of what a run plans, for three runs without 6_parallel: every
#: variant's docker settings, cache parameters, calls (their plan line and
#: argv) and the pairs compared. Computed at origin/main 1614279, before
#: 6_parallel existed, with these arguments (a script in the session's scratch
#: directory loaded that commit's file and this one, and found them equal).
PLAN_GOLDEN = {
    "default": (
        (), ("2024-12-25", "2025-01-14"),
        "27de3a66f6c17c90bb38dd6bc27222d60c0c7797ceba1ecc614e3c4939203115"),
    "sequential-all": (
        ("--modes", "1_bf@base,2_bfd@base,3_bftruncate@base,4_daily@base,8_chunks@base,"
                    "1_bf,2_bfd,3_bftruncate,4_daily,8_chunks",
         "--compare", "all-pairs", "--chunks", "month", "--window-days", "7",
         "--tail-days", "2"),
        ("2024-12-25", "2025-01-14"),
        "90a85cbfa084fbd850d2ded86cc2851d1a797f598148464887f9eed534202bc1"),
    "fifteen-months": (
        (), FIFTEEN_MONTHS,
        "d3ddd8cdaad3b917fdf850ef6a3f0451213f77128806ebab58e689836ef310fb"),
}


def _plan_fingerprint(cli_args, window) -> str:
    args = _args(*cli_args, window=window)
    lines = []
    for variant, jobs in mod._plans(args).items():
        lines.append(variant.label)
        lines.append(json.dumps(mod._docker_run_kwargs(args, variant), sort_keys=True))
        lines.append(json.dumps(mod.canonical_params_dict(args, variant, source=_GOLDEN_PIN),
                                sort_keys=True))
        for job in jobs:
            lines.append(mod.describe_job(args, job, suffix=SUFFIX))
            lines.append(" ".join(mod.job_argv(args, job, suffix=SUFFIX, source=_GOLDEN_PIN)))
    lines += [f"compare {a.label} {b.label}"
              for a, b in mod.comparison_plan(args.variants, args.compare)]
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


@pytest.mark.parametrize("name", sorted(PLAN_GOLDEN))
def test_a_run_without_6_parallel_plans_what_it_planned_before(name: str) -> None:
    cli_args, window, expected = PLAN_GOLDEN[name]

    assert _plan_fingerprint(cli_args, window) == expected


def test_default_slices_are_the_calendar_months_of_the_window() -> None:
    args = _args(*WITH_PAR)

    assert args.parallel_slices == (
        (D("2024-12-25"), D("2024-12-31")), (D("2025-01-01"), D("2025-01-14")))
    assert _spans(args, PAR) == [("2024-12-25", "2024-12-31"), ("2025-01-01", "2025-01-14")]
    assert [v.label for v in args.variants] == ["1_bf@base", "6_parallel"]


def test_the_datalake_window_gives_15_month_slices_on_both_sides() -> None:
    args = _args("--modes", "1_bf@base,6_parallel@base,6_parallel", window=FIFTEEN_MONTHS)

    assert len(args.parallel_slices) == 15
    assert args.parallel_slices[0] == (D("2025-05-01"), D("2025-05-31"))
    assert args.parallel_slices[-1] == (D("2026-07-01"), D("2026-07-31"))
    jobs = _jobs(args, PAR_BASE)
    assert [(j.iteration, j.total) for j in jobs[:2]] == [(1, 15), (2, 15)]
    assert _spans(args, PAR_BASE) == _spans(args, PAR)
    # Every slice at once by default: 15, the size Cloud Build 4aed1654 measured.
    assert mod.slices_in_flight(15, None) == 15
    assert (mod.MAX_SLICES_IN_FLIGHT, mod.DEFAULT_MAX_CONCURRENT_SLICES) == (22, 15)
    assert mod.parallel_warnings(args.parallel_slices, None) == []


def test_the_owners_15_month_command_plans_71_calls_and_6_comparisons() -> None:
    args = _args("--parallel", "--modes",
                 "1_bf@base,1_bf,2_bfd,3_bftruncate,8_chunks,6_parallel@base,6_parallel",
                 window=FIFTEEN_MONTHS)

    plans = mod._plans(args)
    assert {v.label: len(jobs) for v, jobs in plans.items()} == {
        "1_bf@base": 1, "1_bf": 1, "2_bfd": 4, "3_bftruncate": 4, "8_chunks": 31,
        "6_parallel@base": 15, "6_parallel": 15,
    }
    assert [(a.label, b.label) for a, b in mod.comparison_plan(args.variants, args.compare)] == [
        ("1_bf@base", "1_bf"), ("1_bf@base", "2_bfd"), ("1_bf@base", "3_bftruncate"),
        ("1_bf@base", "8_chunks"), ("1_bf@base", "6_parallel@base"), ("1_bf@base", "6_parallel"),
    ]


@pytest.mark.parametrize("cli_args, match", [
    (("--slices", "month"), "need a 6_parallel entry"),
    (("--max-concurrent-slices", "2"), "need a 6_parallel entry"),
    (("--modes", "6_parallel"), "must run its calls in order"),
    (("--modes", "6_parallel@base,6_parallel"), "must run its calls in order"),
    ((*WITH_PAR, "--slices", "fortnight"), "unknown slice spec"),
    ((*WITH_PAR, "--slices", '[["2024-12-25", "2024-12-31"], ["2025-01-02", "2025-01-14"]]'),
     "in no slice"),
    ((*WITH_PAR, "--slices", '[["2024-12-25", "2025-01-14"]]'), "same call as 1_bf"),
    ((*WITH_PAR, "--slices", "30d"), "same call as 1_bf"),
])
def test_a_selection_that_cannot_test_anything_is_refused(cli_args, match: str) -> None:
    with pytest.raises(SystemExit, match=match):
        _args(*cli_args)


def test_more_slices_at_once_than_a_tables_dml_places_are_refused() -> None:
    by_day = (*WITH_PAR, "--slices", "day")

    # 457 day slices: 15 at once by default, 22 at most.
    assert mod.slices_in_flight(len(_args(*by_day, window=FIFTEEN_MONTHS).parallel_slices),
                                None) == 15
    _args(*by_day, "--max-concurrent-slices", "22", window=FIFTEEN_MONTHS)
    with pytest.raises(SystemExit, match="--max-concurrent-slices 22 or less"):
        _args(*by_day, "--max-concurrent-slices", "23", window=FIFTEEN_MONTHS)
    # What counts is the slices at once, not the flag: 21 day slices under a cap of 50.
    assert len(_args(*by_day, "--max-concurrent-slices", "50").parallel_slices) == 21
    with pytest.raises(SystemExit):
        _args(*WITH_PAR, "--max-concurrent-slices", "0")


def test_month_slices_share_no_partition_and_weeks_do() -> None:
    months = _args(*WITH_PAR)
    weeks = _args(*WITH_PAR, "--slices", "week")

    assert mod.shared_months(months.parallel_slices) == {}
    assert mod.parallel_warnings(months.parallel_slices, None) == []
    shared = mod.shared_months(weeks.parallel_slices)
    assert {month: len(pieces) for month, pieces in shared.items()} == {
        "2024-12": 2, "2025-01": 3}
    (warning,) = mod.parallel_warnings(weeks.parallel_slices, None)
    assert "2024-12 (2 slices), 2025-01 (3 slices)" in warning
    assert "Could not serialize access" in warning and "--slices month" in warning


def test_a_slice_over_several_months_touches_each() -> None:
    assert mod._months(D("2024-12-25"), D("2025-02-03")) == ((2024, 11), (2025, 0), (2025, 1))
    first, second = (D("2025-01-20"), D("2025-02-10")), (D("2025-02-11"), D("2025-03-01"))
    assert mod.shared_months([first, second]) == {"2025-02": (first, second)}


def test_more_slices_at_once_than_the_measured_15_warn_about_the_append_rate() -> None:
    args = _args(*WITH_PAR, "--slices", "day", window=FIFTEEN_MONTHS)

    def rate_warnings(max_concurrent):
        return [w for w in mod.parallel_warnings(args.parallel_slices, max_concurrent)
                if "table updates per 10 seconds" in w]

    # 15 at once (the default, and the size Cloud Build 4aed1654 ran): no warning.
    assert rate_warnings(None) == [] and rate_warnings(15) == []
    (warning,) = rate_warnings(16)
    assert "16 slices at once" in warning
    assert "more than the 15 that one run has shown without a BigQuery rate-limit error" in (
        warning)
    assert "a measured floor, not a safe edge" in warning
    assert "50 table updates per 10 seconds per partitioned table" in warning
    assert "--max-concurrent-slices 15" in warning
    assert (mod.APPEND_RATE_MEASURED_SLICES, mod.MEASURED_RUN) == (15, "4aed1654")


def test_user_facing_text_points_to_the_run_history_not_a_build_id(capsys) -> None:
    args = _args(*WITH_PAR, "--slices", "day", window=FIFTEEN_MONTHS)
    warnings = " ".join(mod.parallel_warnings(args.parallel_slices, 16))
    with pytest.raises(SystemExit):
        mod.parse_args(["--help"])
    help_text = capsys.readouterr().out

    for text in (warnings, help_text):
        assert mod.MEASURED_RUN not in text
        assert "workflows/pipe_segment/README.md, run history" in " ".join(text.split())
        assert "safe edge" in text


def test_a_slice_is_named_in_the_plan_and_in_its_output() -> None:
    args = _args("--modes", "1_bf@base,6_parallel@base", window=FIFTEEN_MONTHS)
    job = _jobs(args, PAR_BASE)[2]

    assert mod.describe_job(args, job, suffix=SUFFIX).startswith(
        "6_parallel@base slice 3/15: 2025-07-01..2025-07-31 (31d); reads the copy over "
        "2025-06-02..2025-07-31")
    assert mod.output_prefix(job) == "[6_parallel@base slice 3/15] "
    assert mod.output_prefix(_jobs(args, BASE)[0]) == "[1_bf@base] "


def test_6_parallel_is_compared_with_the_reference_only() -> None:
    args = _args("--modes", "1_bf@base,1_bf,4_daily,6_parallel@base,6_parallel",
                 "--compare", "all-pairs")

    def labels(pairs):
        return [(a.label, b.label) for a, b in pairs]

    assert labels(mod.comparison_plan(args.variants, args.compare)) == [
        ("1_bf@base", "1_bf"), ("1_bf@base", "4_daily"), ("1_bf", "4_daily"),
        ("1_bf@base", "6_parallel@base"), ("1_bf@base", "6_parallel"),
    ]
    # A variant whose slices failed is not compared.
    assert labels(mod.comparison_plan(args.variants, args.compare, failed={PAR}))[-1] == (
        "1_bf@base", "6_parallel@base")
    sequential = _args()
    assert mod.comparison_plan(sequential.variants, "all-pairs") == (
        dit_workflow.comparison_pairs(sequential.variants, "all-pairs"))


def test_the_cache_key_holds_the_slices_and_6_parallel_never_reads_the_cache() -> None:
    args = _stamped(_args(*WITH_PAR))
    args.run_context, args.image_tag = _CTX, BUILT

    params = mod.canonical_params_dict(args, PAR, source=PIN)
    assert params["mode"] == "6_parallel"
    assert params["slices"] == (["2024-12-25", "2024-12-31"], ["2025-01-01", "2025-01-14"])
    seen = []
    with patch.object(mod.dit_workflow, "run_with_cache",
                      side_effect=lambda fn, **kw: seen.append(kw) or kw["output_fqn"]):
        mod.run_all(args, suffix=SUFFIX, source=PIN)
    assert {kw["log_label"]: kw["use_cache"] for kw in seen} == {
        "1_bf@base": True, "6_parallel": False}
    assert all(kw["record_failures"] == mod.RECORDED_FAILURES for kw in seen)
    assert issubclass(mod.ParallelSlicesFailed, mod.RECORDED_FAILURES)


def _slices_run(args, variant, docker_run):
    with patch.object(mod.dit_docker, "run", side_effect=docker_run):
        mod.run_variant(args, variant, suffix=SUFFIX, source=PIN)


def test_every_slice_is_in_flight_at_once() -> None:
    """Every call waits on a barrier for all 15: if the slices ran one after
    the other, the barrier would time out and the variant would fail."""
    args = _args(*WITH_PAR, window=FIFTEEN_MONTHS)
    args.image_tag = BUILT
    barrier = threading.Barrier(15, timeout=30)
    calls = []

    def docker_run(image, argv, **kwargs):
        calls.append((image, argv, kwargs))
        barrier.wait()
        return 0

    _slices_run(args, PAR, docker_run)

    assert len(calls) == 15
    assert {image for image, _, _ in calls} == {BUILT}
    # One table for every slice of the variant.
    assert {_flags(argv)["--bq-out-segment-vessel-daily"][0] for _, argv, _ in calls} == {
        mod.output_table(args, SUFFIX, PAR)}
    assert sorted(kwargs["output_prefix"] for _, _, kwargs in calls) == sorted(
        f"[6_parallel slice {i}/15] " for i in range(1, 16))
    feb = next(argv for _, argv, _ in calls if "--start-date=2026-02-01" in argv)
    assert "--end-date=2026-03-01" in feb
    assert {key: _labels(feb)[key] for key in ("dit_mode", "dit_iteration",
                                               "dit_total_iterations")} == {
        "dit_mode": "6_parallel", "dit_iteration": "10", "dit_total_iterations": "15"}


def test_the_base_slices_run_productions_image() -> None:
    args = _args("--modes", "1_bf@base,6_parallel@base")
    images = []
    _slices_run(args, PAR_BASE, lambda image, argv, **kw: images.append(image) or 0)

    assert images == [mod.PRODUCTION_IMAGE] * 2


def test_max_concurrent_slices_caps_the_overlap() -> None:
    args = _args(*WITH_PAR, "--max-concurrent-slices", "3", window=FIFTEEN_MONTHS)
    args.image_tag = BUILT
    lock, running, peak, calls = threading.Lock(), [0], [0], []

    def docker_run(image, argv, **kwargs):
        with lock:
            running[0] += 1
            peak[0] = max(peak[0], running[0])
            calls.append(argv)
        threading.Event().wait(0.01)
        with lock:
            running[0] -= 1
        return 0

    _slices_run(args, PAR, docker_run)

    assert len(calls) == 15 and peak[0] <= 3


def test_a_failed_slice_fails_the_variant_after_every_slice_ran() -> None:
    args = _args(*WITH_PAR, window=FIFTEEN_MONTHS)
    args.image_tag = BUILT
    calls = []

    def docker_run(image, argv, **kwargs):
        calls.append(argv)
        if "--start-date=2025-09-01" in argv:
            raise RuntimeError("docker is gone")
        return 1 if "--start-date=2025-08-01" in argv else 0

    with pytest.raises(mod.ParallelSlicesFailed) as raised:
        _slices_run(args, PAR, docker_run)

    assert len(calls) == 15
    assert raised.value.variant == PAR and raised.value.total == 15
    assert raised.value.failures == (
        "slice 4/15 [2025-08-01, 2025-08-31]: segment-vessel-daily failed (rc=1)",
        "slice 5/15 [2025-09-01, 2025-09-30]: RuntimeError: docker is gone",
    )
    assert "6_parallel: 2 of 15 slice(s) failed" in str(raised.value)


def test_a_slice_not_started_when_the_run_is_asked_to_stop_counts_as_failed() -> None:
    """One at a time: the first call asks the run to stop (as ``dit run``'s
    SIGTERM handler does); the 14 slices after it are not started."""
    args = _args(*WITH_PAR, "--max-concurrent-slices", "1", window=FIFTEEN_MONTHS)
    args.image_tag = BUILT
    calls = []

    def docker_run(image, argv, **kwargs):
        calls.append(argv)
        runstate.request_stop("SIGTERM in a test")
        return 0

    with pytest.raises(mod.ParallelSlicesFailed) as raised:
        _slices_run(args, PAR, docker_run)

    assert len(calls) == 1
    assert len(raised.value.failures) == 14
    assert all(failure.endswith("not started: the run was asked to stop (SIGTERM in a test)")
               for failure in raised.value.failures)


def test_a_stop_while_slices_are_queued_starts_none_of_them() -> None:
    """Three at once: the three first slices are in flight together (a
    barrier), one of them asks the run to stop, and the 12 queued slices are
    not started."""
    args = _args(*WITH_PAR, "--max-concurrent-slices", "3", window=FIFTEEN_MONTHS)
    args.image_tag = BUILT
    barrier = threading.Barrier(3, timeout=30)
    calls = []

    def docker_run(image, argv, **kwargs):
        calls.append(argv)
        if barrier.wait() == 0:
            runstate.request_stop("SIGTERM in a test")
        barrier.wait()
        return 0

    with pytest.raises(mod.ParallelSlicesFailed) as raised:
        _slices_run(args, PAR, docker_run)

    assert len(calls) == 3
    assert len(raised.value.failures) == 12
    assert all("not started" in failure for failure in raised.value.failures)


class _InterruptMainWait:
    """``concurrent.futures.wait`` that raises ``KeyboardInterrupt`` in the
    main thread once the first call has started (Ctrl-C), then lets that call
    finish; in any other thread it waits as usual."""

    def __init__(self):
        self.started, self.release = threading.Event(), threading.Event()
        self._wait = mod.concurrent.futures.wait

    def wait(self, futures, *args, **kwargs):
        if threading.current_thread() is not threading.main_thread():
            return self._wait(futures, *args, **kwargs)
        assert self.started.wait(30)
        self.release.set()
        raise KeyboardInterrupt

    def docker_run(self, calls):
        def run(image, argv, **kwargs):
            calls.append(argv)
            self.started.set()
            assert self.release.wait(30)
            return 0
        return run


def test_ctrl_c_in_the_wait_starts_no_queued_slice() -> None:
    args = _args(*WITH_PAR, "--max-concurrent-slices", "1", window=FIFTEEN_MONTHS)
    args.image_tag = BUILT
    interrupt, calls = _InterruptMainWait(), []

    with (patch.object(mod.concurrent.futures, "wait", side_effect=interrupt.wait),
          pytest.raises(KeyboardInterrupt)):
        _slices_run(args, PAR, interrupt.docker_run(calls))

    # The running slice finished; the 14 queued ones were not started.
    assert len(calls) == 1
    assert runstate.stop_requested() == "interrupted"


def test_ctrl_c_in_the_wait_of_side_by_side_variants_stops_the_queued_slices() -> None:
    """With --parallel the variants run in worker threads and the main thread
    waits in run_all: an interrupt there stops the 6_parallel variant's queued
    slices too."""
    args = _stamped(_args(*WITH_PAR, "--parallel", "--max-concurrent-slices", "1",
                          window=FIFTEEN_MONTHS))
    args.run_context, args.image_tag = _CTX, BUILT
    interrupt, calls = _InterruptMainWait(), []

    def docker_run(image, argv, **kwargs):
        if argv[-1].endswith("_6_parallel"):
            return interrupt.docker_run(calls)(image, argv, **kwargs)
        return 0

    with (patch.object(dit_workflow, "read_cache", return_value=None),
          patch.object(dit_workflow, "expires_at_for", return_value=EXPIRES),
          patch.object(dit_workflow, "write_cache"),
          patch.object(mod.dit_docker, "run", side_effect=docker_run),
          patch.object(mod.concurrent.futures, "wait", side_effect=interrupt.wait),
          pytest.raises(KeyboardInterrupt)):
        mod.run_all(args, suffix=SUFFIX, source=PIN)

    assert len(calls) == 1
    assert runstate.stop_requested() == "interrupted"


def test_a_failed_parallel_variant_writes_a_failed_row() -> None:
    args = _stamped(_args(*WITH_PAR))
    args.run_context, args.image_tag = _CTX, BUILT

    def january_fails(image, argv, **kwargs):
        return int("--start-date=2025-01-01" in argv)

    with (patch.object(dit_workflow, "read_cache") as read,
          patch.object(dit_workflow, "expires_at_for", return_value=EXPIRES),
          patch.object(dit_workflow, "write_cache") as write,
          patch.object(mod.dit_docker, "run", side_effect=january_fails),
          pytest.raises(mod.ParallelSlicesFailed)):
        mod.run_variant_cached(args, PAR, suffix=SUFFIX, source=PIN)

    read.assert_not_called()
    (row,), _ = write.call_args
    assert row.status == "failed"
    assert row.output_tables == [mod.output_table(args, SUFFIX, PAR)]


def test_the_declaration_is_verified_for_month_slices_by_the_15_month_run() -> None:
    """Owner decision, 2026-12-11: recorded by hand from Cloud Build 4aed1654."""
    step = mod.declaration()

    assert step.step == mod.STEP
    assert (step.parallel_slices, step.depends_on_previous_run, step.status) == (
        dit_orchestration.PARALLEL_ALLOWED, False, dit_orchestration.STATUS_VERIFIED)
    assert step.source == f"Cloud Build {mod.MEASURED_RUN}"
    assert "month slices only" in step.reason


def _with_declaration(**changes) -> object:
    """pipe-segment's declarations with the step's entry changed."""
    orchestration = mod.ps_orchestration.ORCHESTRATION
    return dataclasses.replace(orchestration, steps=tuple(
        dataclasses.replace(step, **changes) if step.step == mod.STEP else step
        for step in orchestration.steps
    ))


#: The step's entry as it was before the owner's decision of 2026-12-11.
UNKNOWN = {"parallel_slices": dit_orchestration.PARALLEL_UNKNOWN,
           "depends_on_previous_run": None,
           "status": dit_orchestration.STATUS_UNTESTED, "source": ""}


def _tag(fqn: str) -> str:
    """The variant tag at the end of an output table of ``_main``'s run."""
    return fqn.rsplit("exp_abc1234_f00d00_", 1)[1]


def test_main_passes_identical_parallel_slices_as_declared(caplog) -> None:
    caplog.set_level(logging.INFO)
    rc, b = _main("--modes", "1_bf@base,1_bf,6_parallel@base,6_parallel")

    assert rc == 0
    assert [(_tag(a), _tag(b_)) for a, b_, _ in b.compared] == [
        ("1_bf_base", "1_bf"), ("1_bf_base", "6_parallel_base"), ("1_bf_base", "6_parallel")]
    assert all(kw == {"keys": mod.COMPARE_KEYS, "exact": True} for _, _, kw in b.compared)
    assert "6_parallel: pass -- the parallel slices gave the same output" in caplog.text
    assert "As declared." in caplog.text
    # Verified already: no hint how to record it.
    assert mod.RECORD_HINT not in caplog.text and "records it" not in caplog.text
    # 1 + 1 calls and 2 + 2 slices (the default window's months).
    assert b.calls.count("docker") == 6


def test_main_fails_on_a_difference_in_the_parallel_slices(caplog, capsys) -> None:
    rc, b = _main(*WITH_PAR, compare_rc=lambda a, b_: int(b_.endswith("_6_parallel")))

    assert rc == 1
    assert "6_parallel: fail -- the parallel slices gave a different output" in caplog.text
    assert "either the step has a defect under concurrent loads" in caplog.text
    assert ("6_parallel: judged against the declaration: fail, exit 1, from a difference with "
            "the reference") in capsys.readouterr().err


def test_main_says_when_the_parallel_slices_did_not_differ(capsys) -> None:
    rc, _ = _main(*WITH_PAR)

    assert rc == 0
    assert ("6_parallel: judged against the declaration: pass, exit 0, no difference from the "
            "reference") in capsys.readouterr().err


def test_main_with_an_unknown_declaration_uses_the_normal_rule_and_says_how_to_record(
        caplog, capsys) -> None:
    """The entry before 2026-12-11: identical exits 0 with the hint how to
    record it; a difference exits 1."""
    caplog.set_level(logging.INFO)
    with patch.object(mod.ps_orchestration, "ORCHESTRATION", _with_declaration(**UNKNOWN)):
        rc, _ = _main(*WITH_PAR)
        assert rc == 0
        assert "6_parallel: declaration unknown -- the parallel slices gave the same output" in (
            caplog.text)
        assert mod.RECORD_HINT in caplog.text
        assert ("6_parallel: judged against the declaration: declaration unknown, exit 0, no "
                "difference from the reference") in capsys.readouterr().err

        rc, _ = _main(*WITH_PAR, compare_rc=lambda a, b_: int(b_.endswith("_6_parallel")))
        assert rc == 1
        assert ("6_parallel: judged against the declaration: declaration unknown, exit 1, "
                "from a difference with the reference") in capsys.readouterr().err


def test_main_with_skip_comparisons_says_no_judgement_ran_for_passed_slices(caplog) -> None:
    caplog.set_level(logging.INFO)
    rc, b = _main("--modes", "1_bf@base,6_parallel@base,6_parallel", "--skip-comparisons")

    assert rc == 0 and "compare" not in b.calls
    assert ("--skip-comparisons: no comparison and no judgement for 6_parallel@base, "
            "6_parallel (every slice passed)") in caplog.text


def test_main_clears_a_stop_request_left_in_the_process() -> None:
    runstate.request_stop("left over from before this run")

    rc, b = _main(*WITH_PAR)

    assert rc == 0
    # The reference's call and both slices ran.
    assert b.calls.count("docker") == 3
    assert runstate.stop_requested() is None


def _main_failing_slice(*cli_args: str):
    """``main`` with the January slice of every 6_parallel variant failing."""
    def docker_run(image, argv, **kwargs):
        b.calls.append("docker")
        b.docker.append((image, argv, kwargs))
        b.ran = True
        return int("_6_parallel" in argv[-1] and "--start-date=2025-01-01" in argv)

    b = _Boundaries()
    with b.patched(), patch.object(mod.dit_docker, "run", side_effect=docker_run):
        rc = mod.main(["--experiment-id", "exp", "--dest-dataset", "tech_great_expectations",
                       *cli_args])
    return rc, b


@pytest.mark.parametrize("parallel", [(), ("--parallel",)])
def test_main_judges_a_failed_slice_and_still_compares_the_others(parallel, caplog,
                                                                  capsys) -> None:
    rc, b = _main_failing_slice("--modes", "1_bf@base,1_bf,6_parallel", *parallel)

    assert rc == 1
    # Both slices ran; the other pair is compared; the failed variant is
    # neither checked nor compared.
    assert b.calls.count("docker") == 4
    assert [(_tag(a), _tag(b_)) for a, b_, _ in b.compared] == [("1_bf_base", "1_bf")]
    assert b.calls.count("keys") == 2
    assert "6_parallel: fail -- at least one parallel slice failed" in caplog.text
    summary = capsys.readouterr().err
    assert "6_parallel: 1 of 2 slice(s) failed; not compared" in summary
    assert ("6_parallel: judged against the declaration: fail, exit 1, from failed slices") in (
        summary)


def test_main_with_an_unknown_declaration_fails_on_a_failed_slice(capsys) -> None:
    with patch.object(mod.ps_orchestration, "ORCHESTRATION", _with_declaration(**UNKNOWN)):
        rc, _ = _main_failing_slice("--modes", "1_bf@base,6_parallel")

    assert rc == 1
    assert ("6_parallel: judged against the declaration: declaration unknown, exit 1, from "
            "failed slices") in capsys.readouterr().err


def test_main_judges_a_failed_slice_also_with_skip_comparisons() -> None:
    rc, b = _main_failing_slice("--modes", "1_bf@base,6_parallel", "--skip-comparisons")

    assert rc == 1 and "compare" not in b.calls and "keys" not in b.calls


def test_main_with_a_forbidden_declaration_reads_a_difference_as_declared(caplog) -> None:
    caplog.set_level(logging.INFO)
    forbidden = _with_declaration(parallel_slices=dit_orchestration.PARALLEL_FORBIDDEN)
    with patch.object(mod.ps_orchestration, "ORCHESTRATION", forbidden):
        rc, _ = _main(*WITH_PAR, compare_rc=lambda a, b_: int(b_.endswith("_6_parallel")))
        assert rc == 0
        assert "as declared" in caplog.text
        # A difference of a sequential variant still fails next to it.
        rc, _ = _main("--modes", "1_bf@base,1_bf,6_parallel",
                      compare_rc=lambda a, b_: int(b_.endswith("_1_bf")))
        assert rc == 1


def test_dry_run_states_the_slices_the_judgement_and_the_warnings(caplog) -> None:
    caplog.set_level(logging.INFO)
    rc, b = _main("--dry-run", *WITH_PAR, "--slices", "week")

    assert rc == 0 and "docker" not in b.calls
    assert "6_parallel slices (week): 2024-12-25..2024-12-29, 2024-12-30..2025-01-05" in (
        caplog.text)
    assert "variant 6_parallel: 4 slice(s), 4 at once" in caplog.text
    assert ("compare 1_bf@base vs 6_parallel exactly on seg_id, ssvid, day, judged against "
            "the declaration: segment_vessel_daily parallel slices allowed (verified, Cloud "
            "Build 4aed1654)") in caplog.text
    assert "6_parallel slice 4/4: 2025-01-13..2025-01-14" in caplog.text
    (warning,) = [r for r in caplog.records if "share monthly partitions" in r.getMessage()]
    assert warning.levelname == "WARNING"
