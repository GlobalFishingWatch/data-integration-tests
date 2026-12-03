"""Tests for the expiry of DIT's output tables (owner decision 2026-12-03).

No cloud call. ``tests/conftest.py`` replaces ``dit.bq.set_output_expiration``
with a recorder for every test (fixture ``output_expiry``); the real function
is captured below, at import, and run against a fake client.

Covers: the rule (sizes to days); ``set_output_expiration`` (tables, views,
missing names, the override, UTC, errors); ``expire_outputs`` and
``outputs_expire`` (best effort, never masking the run's error);
``run_with_cache`` on success, failure and hit; the flag, in every workflow
that writes outputs and in no cache key; each workflow's call.
"""

from __future__ import annotations

import argparse
import importlib
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from google.cloud.exceptions import Forbidden, NotFound, PreconditionFailed

from dit import bq as dit_bq
from dit import workflow as dit_workflow
from dit.cache import CacheKey
from dit.workflow import RunContext

#: The real setter: conftest's fake replaces the module attribute only while a
#: test runs, and this module is imported before any test does.
REAL_SET_OUTPUT_EXPIRATION = dit_bq.set_output_expiration

NOW = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
TIB = 2**40


# --------------------------------------------------------------------------
# the rule
# --------------------------------------------------------------------------

def test_the_rule_is_one_small_table():
    assert dit_bq.OUTPUT_EXPIRATION_BY_SIZE == ((2**40, 7),)
    assert dit_bq.DEFAULT_OUTPUT_EXPIRATION_DAYS == 30


@pytest.mark.parametrize("sizes, days", [
    ([], 30),                       # nothing to measure
    ([None], 30),                   # unknown size counts as 0
    ([0, 10**9], 30),
    ([TIB], 30),                    # exactly 1 TiB is not larger than 1 TiB
    ([TIB + 1], 7),
    ([10**6, None, 5 * TIB], 7),    # the largest decides
])
def test_output_expiration_days_by_the_largest_size(sizes, days):
    assert dit_bq.output_expiration_days(sizes) == days


def test_the_largest_threshold_exceeded_chooses():
    by_size = ((TIB, 7), (10 * TIB, 3))  # any order
    assert dit_bq.output_expiration_days([20 * TIB], by_size=by_size) == 3
    assert dit_bq.output_expiration_days([2 * TIB], by_size=by_size) == 7
    assert dit_bq.output_expiration_days([TIB], by_size=by_size, default=14) == 14


# --------------------------------------------------------------------------
# set_output_expiration against a fake client
# --------------------------------------------------------------------------

#: The DIT dataset, the only one whose tables get an expiry.
DS = dit_bq.EXPIRY_DATASET


def T(name: str) -> str:
    """A table name in the DIT dataset."""
    return f"{DS}.{name}"


class FakeTable:
    def __init__(self, fqn: str, num_bytes: int | None = None, table_type: str = "TABLE"):
        self.fqn, self.num_bytes, self.table_type = fqn, num_bytes, table_type
        self.expires = None


class FakeClient:
    """``fail_update`` maps a name to the errors its updates raise, one per
    call, in order; ``fail_get`` a name to the error its reads raise."""

    def __init__(self, *tables: FakeTable, fail_update=None, fail_get=None):
        self.tables = {table.fqn: table for table in tables}
        self.fail_update = {fqn: list(errors) for fqn, errors in (fail_update or {}).items()}
        self.fail_get = fail_get or {}
        self.reads: list[str] = []
        self.updates: list[tuple[str, tuple[str, ...], datetime]] = []

    def get_table(self, fqn):
        self.reads.append(fqn)
        if fqn in self.fail_get:
            raise self.fail_get[fqn]
        if fqn not in self.tables:
            raise NotFound(fqn)
        return self.tables[fqn]

    def update_table(self, table, fields):
        errors = self.fail_update.get(table.fqn)
        if errors:
            raise errors.pop(0)
        self.updates.append((table.fqn, tuple(fields), table.expires))
        return table


def _set(client, fqns, **kwargs):
    return REAL_SET_OUTPUT_EXPIRATION(fqns, now=NOW, client=client, **kwargs)


def test_a_record_of_small_tables_and_a_view_keeps_30_days_one_expiry_for_all():
    client = FakeClient(FakeTable(T("view"), table_type="VIEW"),
                        FakeTable(T("table"), num_bytes=5 * 2**30))

    result = _set(client, [T("view"), T("table")])

    expires = NOW + timedelta(days=30)
    assert client.updates == [(T("view"), ("expires",), expires),
                              (T("table"), ("expires",), expires)]
    assert result == dit_bq.OutputExpiration(
        expires=expires, days=30, overridden=False, largest_bytes=5 * 2**30,
        tables=(T("view"), T("table")), missing=(), outside=(), failed=(),
    )


def test_one_table_above_1_tib_gives_every_output_of_the_record_7_days():
    client = FakeClient(FakeTable(T("small"), num_bytes=10),
                        FakeTable(T("big"), num_bytes=TIB + 1),
                        FakeTable(T("view"), table_type="VIEW"))

    result = _set(client, [T("small"), T("big"), T("view")])

    assert result.days == 7
    assert {expires for _, _, expires in client.updates} == {NOW + timedelta(days=7)}
    assert len(client.updates) == 3


def test_a_view_has_no_size_of_its_own():
    client = FakeClient(FakeTable(T("view"), num_bytes=5 * TIB, table_type="VIEW"),
                        FakeTable(T("table"), num_bytes=None))

    result = _set(client, [T("view"), T("table")])

    assert result.days == 30 and result.largest_bytes == 0


def test_a_missing_table_is_skipped_and_listed():
    client = FakeClient(FakeTable(T("there"), num_bytes=1))

    result = _set(client, [T("gone"), T("there")])

    assert [fqn for fqn, _, _ in client.updates] == [T("there")]
    assert result.tables == (T("there"),) and result.missing == (T("gone"),)


def test_the_override_replaces_the_rule():
    client = FakeClient(FakeTable(T("big"), num_bytes=5 * TIB))

    result = _set(client, [T("big")], days=3)

    assert result.days == 3 and result.overridden
    assert client.updates == [(T("big"), ("expires",), NOW + timedelta(days=3))]


def test_an_override_below_one_day_is_refused_before_any_call():
    client = MagicMock()
    with pytest.raises(ValueError, match="days must be >= 1"):
        REAL_SET_OUTPUT_EXPIRATION([T("t")], days=0, client=client)
    client.get_table.assert_not_called()


def test_a_name_given_twice_is_set_once():
    client = FakeClient(FakeTable(T("t"), num_bytes=1))
    _set(client, [T("t"), T("t")])
    assert len(client.updates) == 1


def test_the_expiry_is_in_utc():
    client = FakeClient(FakeTable(T("t"), num_bytes=1))
    local = NOW.astimezone(timezone(timedelta(hours=1)))

    result = REAL_SET_OUTPUT_EXPIRATION([T("t")], now=local, client=client)

    assert result.expires.tzinfo == timezone.utc
    assert result.expires == NOW + timedelta(days=30)


def test_now_defaults_to_the_module_clock():
    client = FakeClient(FakeTable(T("t"), num_bytes=1))
    with patch.object(dit_bq, "_utc_now", return_value=NOW):
        result = REAL_SET_OUTPUT_EXPIRATION([T("t")], client=client)
    assert result.expires == NOW + timedelta(days=30)


# -- one table at a time ------------------------------------------------------

def test_a_failing_table_does_not_stop_the_others():
    tables = [FakeTable(T(f"t{i}"), num_bytes=1) for i in range(5)]
    client = FakeClient(*tables, fail_update={T("t2"): [Forbidden("denied")]})

    result = _set(client, [table.fqn for table in tables])

    assert result.tables == (T("t0"), T("t1"), T("t3"), T("t4"))
    ((fqn, error),) = result.failed
    assert fqn == T("t2") and error.startswith("Forbidden") and "denied" in error


def test_a_precondition_failure_is_retried_once_after_a_fresh_read():
    client = FakeClient(FakeTable(T("t"), num_bytes=1),
                        fail_update={T("t"): [PreconditionFailed("etag")]})

    result = _set(client, [T("t")])

    assert result.tables == (T("t"),) and result.failed == ()
    assert client.reads == [T("t"), T("t")]


def test_a_second_precondition_failure_is_a_failure():
    client = FakeClient(FakeTable(T("t"), num_bytes=1),
                        fail_update={T("t"): [PreconditionFailed("etag"),
                                              PreconditionFailed("etag again")]})

    result = _set(client, [T("t")])

    assert result.tables == ()
    assert [fqn for fqn, _ in result.failed] == [T("t")]
    assert "etag again" in result.failed[0][1]


def test_a_table_dropped_before_its_update_is_missing():
    client = FakeClient(FakeTable(T("t"), num_bytes=1), fail_update={T("t"): [NotFound("t")]})

    result = _set(client, [T("t")])

    assert result.missing == (T("t"),) and result.failed == ()


def test_a_table_dropped_before_the_retry_read_is_missing():
    class DroppedOnRetry(FakeClient):
        def get_table(self, fqn):
            if self.reads:
                self.reads.append(fqn)
                raise NotFound(fqn)
            return super().get_table(fqn)

    client = DroppedOnRetry(FakeTable(T("t"), num_bytes=1),
                            fail_update={T("t"): [PreconditionFailed("etag")]})

    assert _set(client, [T("t")]).missing == (T("t"),)


def test_a_failed_read_is_a_failure_of_that_table_only():
    client = FakeClient(FakeTable(T("a"), num_bytes=1), FakeTable(T("b"), num_bytes=1),
                        fail_get={T("a"): Forbidden("no read")})

    result = _set(client, [T("a"), T("b")])

    assert result.tables == (T("b"),)
    assert [fqn for fqn, _ in result.failed] == [T("a")]


# -- only the DIT dataset -----------------------------------------------------

def test_the_dit_dataset_is_the_canonical_one():
    assert DS == f"{dit_bq.DEFAULT_PROJECT}.{dit_bq.CANONICAL_DATASET}"
    assert DS == "world-fishing-827.tech_great_expectations"


@pytest.mark.parametrize("name", [
    "world-fishing-827.scratch_someone_ttl120d.port_visits_sfx_1_bf",  # another dataset
    "other-project.tech_great_expectations.t",                         # another project
    "tech_great_expectations.t",                                       # not project.dataset.table
    f"{DS}.port_visits_sfx_1_bf$20201231",                            # a partition decorator
])
def test_a_table_outside_the_dit_dataset_is_never_touched(name):
    client = FakeClient(FakeTable(name, num_bytes=1), FakeTable(T("t"), num_bytes=1))

    result = _set(client, [name, T("t")])

    assert result.outside == (name,)
    assert result.tables == (T("t"),)
    assert name not in client.reads
    assert [fqn for fqn, _, _ in client.updates] == [T("t")]


def test_another_dataset_can_be_named_explicitly():
    client = FakeClient(FakeTable("p.d.t", num_bytes=1))
    assert _set(client, ["p.d.t"], dataset="p.d").tables == ("p.d.t",)


# --------------------------------------------------------------------------
# expire_outputs and outputs_expire: best effort
# --------------------------------------------------------------------------

def test_expire_outputs_returns_the_expiry_and_passes_the_override(output_expiry):
    expires = dit_workflow.expire_outputs(["p.d.a", "p.d.b", "p.d.a", ""], days=4)

    assert output_expiry == [(("p.d.a", "p.d.b"), 4)]
    assert expires is not None and expires.tzinfo == timezone.utc


def test_expire_outputs_with_no_names_calls_nothing(output_expiry):
    assert dit_workflow.expire_outputs([]) is None
    assert output_expiry == []


def test_a_failing_expiry_is_a_warning(monkeypatch, caplog):
    def refuse(fqns, **kwargs):
        raise Forbidden("bigquery.tables.update denied")

    monkeypatch.setattr(dit_bq, "set_output_expiration", refuse)
    with caplog.at_level(logging.WARNING, logger="dit.workflow"):
        assert dit_workflow.expire_outputs(["p.d.a"], label="1_bf") is None
    assert "1_bf: expiry step failed as a whole" in caplog.text and "p.d.a" in caplog.text
    assert "tables.update denied" in caplog.text


def test_the_log_names_what_got_the_expiry_and_what_did_not(monkeypatch, caplog):
    outside = "world-fishing-827.scratch_someone.t"
    client = FakeClient(FakeTable(T("ok"), num_bytes=1), FakeTable(T("denied"), num_bytes=1),
                        fail_update={T("denied"): [Forbidden("no update")]})
    monkeypatch.setattr(
        dit_bq, "set_output_expiration",
        lambda fqns, *, days=None: REAL_SET_OUTPUT_EXPIRATION(fqns, days=days, now=NOW,
                                                              client=client),
    )
    with caplog.at_level(logging.INFO, logger="dit.workflow"):
        expires = dit_workflow.expire_outputs(
            [T("ok"), T("denied"), T("gone"), outside], label="2_bfd")

    assert expires == NOW + timedelta(days=30)
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(outside in m and f"not in {DS}" in m for m in warnings)
    assert any(T("denied") in m and "no update" in m and "other tables are unaffected" in m
               for m in warnings)
    assert not any("failed as a whole" in m for m in warnings)
    infos = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert any(m.startswith("2_bfd: outputs expire") and T("ok") in m
               and T("denied") not in m for m in infos)
    assert any(T("gone") in m and "does not exist" in m for m in infos)


def test_a_record_outside_the_dit_dataset_gets_no_expiry_and_the_run_goes_on(monkeypatch):
    client = FakeClient(FakeTable("world-fishing-827.scratch_someone.t", num_bytes=1))
    monkeypatch.setattr(
        dit_bq, "set_output_expiration",
        lambda fqns, *, days=None: REAL_SET_OUTPUT_EXPIRATION(fqns, days=days, client=client),
    )
    assert dit_workflow.expire_outputs(["world-fishing-827.scratch_someone.t"]) is None
    assert client.reads == [] and client.updates == []


def test_outputs_expire_after_the_block(output_expiry):
    seen = []
    with dit_workflow.outputs_expire(["p.d.a"]):
        seen.append(list(output_expiry))
    assert seen == [[]]
    assert output_expiry == [(("p.d.a",), None)]


def test_outputs_expire_when_the_block_fails_and_its_error_propagates(output_expiry):
    with pytest.raises(SystemExit, match="job failed"):
        with dit_workflow.outputs_expire(["p.d.a"], days=2):
            raise SystemExit("job failed")
    assert output_expiry == [(("p.d.a",), 2)]


def test_a_failing_expiry_never_masks_the_blocks_error(monkeypatch):
    def refuse(fqns, **kwargs):
        raise Forbidden("denied")

    monkeypatch.setattr(dit_bq, "set_output_expiration", refuse)
    with pytest.raises(RuntimeError, match="the run's own error"):
        with dit_workflow.outputs_expire(["p.d.a"]):
            raise RuntimeError("the run's own error")


# --------------------------------------------------------------------------
# run_with_cache
# --------------------------------------------------------------------------

def _ctx() -> RunContext:
    return RunContext(
        pipeline_commit="abc1234", unreviewed=False, pipeline_commit_parent=None,
        worker_image="img:tag", worker_image_digest="img@sha256:00", run_id="rid01",
        dit_commit="ditsha0",
    )


def _key() -> CacheKey:
    return CacheKey(pipeline_commit="abc1234", worker_image_digest="img@sha256:00",
                    workflow_file_sha1="wfsha1", params={"mode": "1_bf"})


class Failed(Exception):
    pass


def _run_with_cache(events, *, execute_fn, cached=None, **kwargs):
    """``run_with_cache`` with the cache patched; ``events`` records the order
    of execution, expiry, the TTL read and the row write."""
    def fake_set(fqns, *, days=None, **_):
        events.append(("expire", tuple(fqns), days))
        return dit_bq.OutputExpiration(
            expires=NOW + timedelta(days=days or 30), days=days or 30,
            overridden=days is not None, largest_bytes=0, tables=tuple(fqns), missing=(),
        )

    def fake_expires_at_for(fqns):
        events.append(("expires_at_for",))
        return NOW + timedelta(days=30)

    with (
        patch.object(dit_bq, "set_output_expiration", side_effect=fake_set),
        patch.object(dit_workflow, "read_cache", return_value=cached),
        patch.object(dit_workflow, "verify_tables_exist", return_value=[True]),
        patch.object(dit_workflow, "expires_at_for", side_effect=fake_expires_at_for),
        patch.object(dit_workflow, "write_cache",
                     side_effect=lambda row: events.append(("write", row.status,
                                                            row.expires_at))),
    ):
        return dit_workflow.run_with_cache(
            execute_fn, ctx=_ctx(), workflow="w.py", pipeline="p", experiment_id="exp",
            cache_key=_key(), output_fqn="p.d.view", extra_output_tables=["p.d.table"],
            execute_kwargs={}, log_label="1_bf", **kwargs,
        )


def test_a_miss_sets_the_expiry_before_the_row_reads_it():
    events = []
    result = _run_with_cache(events, execute_fn=lambda: events.append(("execute",)),
                             output_expiration_days=9)

    assert result == "p.d.view"
    assert events == [
        ("execute",),
        ("expire", ("p.d.view", "p.d.table"), 9),
        ("expires_at_for",),
        ("write", dit_workflow.STATUS_SUCCEEDED, NOW + timedelta(days=30)),
    ]


def test_without_the_override_the_rule_applies():
    events = []
    _run_with_cache(events, execute_fn=lambda: None)
    assert ("expire", ("p.d.view", "p.d.table"), None) in events


def test_a_recorded_failure_expires_its_tables_before_the_failed_row():
    events = []

    def fail():
        events.append(("execute",))
        raise Failed("slice failed")

    with pytest.raises(Failed, match="slice failed"):
        _run_with_cache(events, execute_fn=fail, record_failures=(Failed,))

    assert [event[0] for event in events] == ["execute", "expire", "expires_at_for", "write"]
    assert events[-1][1] == dit_workflow.STATUS_FAILED


def test_any_other_failure_still_expires_the_tables_and_writes_no_row():
    events = []

    def fail():
        raise SystemExit("docker step failed")

    with pytest.raises(SystemExit, match="docker step failed"):
        _run_with_cache(events, execute_fn=fail)

    assert [event[0] for event in events] == ["expire"]


def test_a_hit_leaves_the_existing_expiry_alone():
    events = []
    cached = SimpleNamespace(output_tables=["p.d.cached_view", "p.d.cached_table"])

    result = _run_with_cache(events, execute_fn=MagicMock(), cached=cached)

    assert result == "p.d.cached_view"
    assert events == []


def test_a_failing_expiry_does_not_fail_a_successful_run():
    written = []
    with (
        patch.object(dit_bq, "set_output_expiration", side_effect=Forbidden("denied")),
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "expires_at_for", return_value=NOW + timedelta(days=1)),
        patch.object(dit_workflow, "write_cache", side_effect=written.append),
    ):
        result = dit_workflow.run_with_cache(
            lambda: None, ctx=_ctx(), workflow="w.py", pipeline="p", experiment_id="exp",
            cache_key=_key(), output_fqn="p.d.view", execute_kwargs={},
        )
    assert result == "p.d.view"
    assert [row.status for row in written] == [dit_workflow.STATUS_SUCCEEDED]


def test_a_failing_expiry_never_replaces_the_runs_error_and_the_failed_row_is_written():
    written = []

    def fail():
        raise Failed("the run's own error")

    with (
        patch.object(dit_bq, "set_output_expiration", side_effect=Forbidden("denied")),
        patch.object(dit_workflow, "read_cache", return_value=None),
        patch.object(dit_workflow, "expires_at_for", return_value=NOW + timedelta(days=1)),
        patch.object(dit_workflow, "write_cache", side_effect=written.append),
        pytest.raises(Failed, match="the run's own error"),
    ):
        dit_workflow.run_with_cache(
            fail, ctx=_ctx(), workflow="w.py", pipeline="p", experiment_id="exp",
            cache_key=_key(), output_fqn="p.d.view", execute_kwargs={},
            record_failures=(Failed,),
        )
    assert [row.status for row in written] == [dit_workflow.STATUS_FAILED]


# --------------------------------------------------------------------------
# the flag
# --------------------------------------------------------------------------

def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    dit_workflow.add_output_expiration_arg(parser)
    return parser


def test_the_flag_defaults_to_the_rule():
    assert _parser().parse_args([]).output_expiration_days is None
    assert _parser().parse_args(["--output-expiration-days", "3"]).output_expiration_days == 3


@pytest.mark.parametrize("value", ["0", "-1", "x"])
def test_the_flag_takes_at_least_one_day(value):
    with pytest.raises(SystemExit, match="--output-expiration-days must be"):
        _parser().parse_args(["--output-expiration-days", value])


#: Every workflow that writes output tables, with the least argv it parses.
WRITERS = [
    ("workflows.pipe_gaps.mode_equivalence", []),
    ("workflows.pipe_gaps.outage_recovery", ["--experiment-id", "exp"]),
    ("workflows.port_visits.ais", []),
    ("workflows.encounters.ais", []),
    ("workflows.encounters.vms", []),
    ("workflows.pipe_events.fishing", []),
    ("workflows.pipe_segment.ais", ["--experiment-id", "exp"]),
    ("workflows.pipe_segment.identity_match_key",
     ["--experiment-id", "exp", "--binding", "before=v5.0.3",
      "--date-range", "2020-01-01,2020-01-01"]),
]


@pytest.mark.parametrize("module, argv", WRITERS)
def test_every_writing_workflow_takes_the_flag(module, argv):
    mod = importlib.import_module(module)
    assert mod.parse_args(argv).output_expiration_days is None
    assert mod.parse_args([*argv, "--output-expiration-days", "5"]).output_expiration_days == 5


CACHED = [
    ("workflows.port_visits.ais", []),
    ("workflows.pipe_gaps.mode_equivalence", []),
    ("workflows.pipe_gaps.outage_recovery", ["--experiment-id", "exp"]),
]


@pytest.mark.parametrize("module, argv", CACHED)
def test_the_flag_is_in_no_cache_key(module, argv):
    mod = importlib.import_module(module)
    modes = {
        "workflows.port_visits.ais": lambda: mod.SELECTABLE_MODES,
        "workflows.pipe_gaps.mode_equivalence":
            lambda: (*mod.SELECTABLE_MODES, mod.MODE_MUTATE_RECOVER),
        "workflows.pipe_gaps.outage_recovery":
            lambda: (mod.MODE_OUTAGE_RECOVERY, mod.MODE_OUTAGE_ORACLE),
    }[module]()
    plain = mod.parse_args(argv)
    overridden = mod.parse_args([*argv, "--output-expiration-days", "2"])
    for mode in modes:
        params = mod.canonical_params_dict(plain, mode)
        assert mod.canonical_params_dict(overridden, mode) == params, mode
        assert "output_expiration_days" not in params, mode


# --------------------------------------------------------------------------
# the run-cache workflows pass the override to run_with_cache
# --------------------------------------------------------------------------

def _captured_run_with_cache():
    seen = {}

    def capture(execute_fn, **kwargs):
        seen.update(kwargs)
        return kwargs["output_fqn"]

    return seen, patch.object(dit_workflow, "run_with_cache", side_effect=capture)


def _stamped(args):
    args.run_context = _ctx()
    args.commit_sha, args.worker_image_digest, args.no_cache = "abc1234", "img@sha256:00", False
    return args


def test_port_visits_passes_the_override():
    mod = importlib.import_module("workflows.port_visits.ais")
    seen, patched = _captured_run_with_cache()
    args = _stamped(mod.parse_args(["--output-expiration-days", "6"]))
    with patched, patch.object(mod, "_build_cache_key", return_value=_key()):
        mod._run_with_cache(args, mod.MODE_BF, "sfx", MagicMock())
    assert seen["output_expiration_days"] == 6


@pytest.mark.parametrize("module, argv, mode_attr", [
    ("workflows.pipe_gaps.mode_equivalence", [], "MODE_BF"),
    ("workflows.pipe_gaps.outage_recovery", ["--experiment-id", "exp"],
     "MODE_OUTAGE_ORACLE"),
])
def test_pipe_gaps_passes_the_override(module, argv, mode_attr):
    mod = importlib.import_module(module)
    seen, patched = _captured_run_with_cache()
    args = _stamped(mod.parse_args([*argv, "--output-expiration-days", "6"]))
    with patched, patch.object(mod, "_build_cache_key", return_value=_key()):
        mod._run_with_cache(MagicMock(), args=args, mode=getattr(mod, mode_attr),
                            output_fqn="p.d.view", execute_kwargs={})
    assert seen["output_expiration_days"] == 6


# --------------------------------------------------------------------------
# encounters (AIS; VMS runs the same code)
# --------------------------------------------------------------------------

def test_encounters_expires_each_modes_raw_and_merged_tables(output_expiry):
    mod = importlib.import_module("workflows.encounters.ais")
    args = mod.parse_args(["--suffix", "sfx", "--modes", "1_bf,2_bfd",
                           "--output-expiration-days", "8"])
    with (
        patch.object(mod, "resolve_run_context", return_value=_ctx()),
        patch.object(mod, "_ensure_output_tables"),
        patch.object(mod, "execute_bf"),
        patch.object(mod, "execute_bfd"),
        patch.object(mod, "compare_all", return_value=0),
    ):
        assert mod.run(args) == 0

    assert output_expiry == [
        ((mod._raw_table(args, "sfx", mode), mod._encounters_table(args, "sfx", mode)), 8)
        for mode in ("1_bf", "2_bfd")
    ]


def test_encounters_expires_a_failed_modes_tables(output_expiry):
    mod = importlib.import_module("workflows.encounters.ais")
    args = mod.parse_args(["--suffix", "sfx", "--modes", "1_bf"])
    with (
        patch.object(mod, "resolve_run_context", return_value=_ctx()),
        patch.object(mod, "_ensure_output_tables"),
        patch.object(mod, "execute_bf", side_effect=SystemExit("step failed")),
        pytest.raises(SystemExit, match="step failed"),
    ):
        mod.run(args)
    assert [fqns for fqns, _ in output_expiry] == [
        (mod._raw_table(args, "sfx", "1_bf"), mod._encounters_table(args, "sfx", "1_bf")),
    ]


# --------------------------------------------------------------------------
# pipe-events fishing
# --------------------------------------------------------------------------

def _fishing(*cli):
    mod = importlib.import_module("workflows.pipe_events.fishing")
    return mod, mod.parse_args(["--start", "2020-01-01", "--end", "2021-01-01",
                                "--tail-days", "3", *cli])


def test_fishing_slice_ends_are_the_ones_the_modes_run():
    mod, args = _fishing()
    for mode, execute in ((mod.MODE_BF, mod.execute_bf), (mod.MODE_BFD, mod.execute_bfd),
                          (mod.MODE_BFTRUNCATE, mod.execute_bftruncate)):
        with patch.object(mod, "_run_slice") as run_slice:
            execute(args, "sfx")
        ran = [call.kwargs["slice_end"] for call in run_slice.call_args_list]
        assert mod.mode_slice_ends(args, mode) == ran, mode


def test_fishing_outputs_of_the_daily_mode():
    mod, args = _fishing()
    ds = f"{mod.PROJECT}.{args.dest_dataset}"
    prefix = f"{ds}.sfx_2_bfd"

    assert mod.mode_outputs(args, "sfx", mod.MODE_BFD) == (
        f"{prefix}_nnet_score_merged", f"{prefix}_night_loitering_merged",
        f"{prefix}_nnet_score_filtered", f"{prefix}_night_loitering_filtered",
        *(f"{prefix}_fishing_events_v{d}" for d in ("20201229", "20201230", "20201231",
                                                    "20210101")),
        *(f"{prefix}_product_events_fishing_v{d}" for d in ("20201229", "20201230",
                                                            "20201231", "20210101")),
        f"{prefix}_fishing_events", f"{prefix}_product_events_fishing",
    )


def test_fishing_outputs_name_a_slice_end_once():
    mod, args = _fishing()
    outputs = mod.mode_outputs(args, "sfx", mod.MODE_BFTRUNCATE)
    assert len(outputs) == len(set(outputs))
    # 2021-01-01 ends both the backfill and the last daily slice.
    assert sum(name.endswith("_fishing_events_v20210101") for name in outputs) == 1


def test_fishing_expires_each_modes_outputs(output_expiry):
    mod, _ = _fishing()
    argv = ["--start", "2020-01-01", "--end", "2021-01-01", "--suffix", "sfx",
            "--modes", "1_bf", "--output-expiration-days", "12", "--skip-comparisons"]
    args = mod.parse_args(argv)
    with (
        patch.object(mod, "resolve_run_context", return_value=_ctx()),
        patch.object(mod, "execute_bf"),
    ):
        assert mod.main(argv) == 0
    assert output_expiry == [(mod.mode_outputs(args, "sfx", mod.MODE_BF), 12)]


# --------------------------------------------------------------------------
# pipe-segment
# --------------------------------------------------------------------------

def test_segmenter_variant_expires_its_three_tables_also_after_a_failure(output_expiry):
    mod = importlib.import_module("workflows.pipe_segment.ais")
    imk = importlib.import_module("workflows.pipe_segment.identity_match_key")
    args = mod.parse_args(["--experiment-id", "exp", "--start", "2020-01-01",
                           "--end", "2020-01-10", "--modes", "1_bf",
                           "--output-expiration-days", "5"])
    args.run_id, args.commit_sha = "run123", "abc1234"  # as main stamps them
    variant = args.variants[0]
    pinned = imk._PinnedSources(normalized_messages="p.d.normalized")
    expected = (tuple(mod._tables(args, "sfx", variant).values()), 5)

    with patch.object(mod.dit_docker, "run", return_value=0):
        mod.run_variant(args, variant, suffix="sfx", pinned=pinned)
    with (
        patch.object(mod.dit_docker, "run", return_value=1),
        pytest.raises(SystemExit, match="segment failed"),
    ):
        mod.run_variant(args, variant, suffix="sfx", pinned=pinned)

    assert output_expiry == [expected, expected]
    assert len(expected[0]) == 3


def _imk_binding(args, *, rc: int = 0):
    imk = importlib.import_module("workflows.pipe_segment.identity_match_key")
    ctx = SimpleNamespace(worker_image="registry.example.invalid/pipe-segment:v0",
                          pipeline_commit="c", unreviewed=False)
    with (
        patch.object(imk.subprocess, "run"),
        patch.object(imk, "_verify_gpsdio_segment", return_value="pin"),
        patch.object(imk, "resolve_run_context", return_value=ctx),
        patch.object(imk.dit_docker, "run", return_value=rc),
    ):
        return imk._run_binding(
            name="before", ref="v5.0.3", args=args, suffix="sfx",
            pinned=imk._PinnedSources(normalized_messages="p.d.normalized"),
        )


def _imk_args(*extra):
    imk = importlib.import_module("workflows.pipe_segment.identity_match_key")
    return imk, imk.parse_args([
        "--experiment-id", "exp", "--binding", "before=v5.0.3",
        "--date-range", "2020-01-01,2020-01-02", "--dest-dataset", "ds",
        "--runner", "DirectRunner", *extra,
    ])


@pytest.mark.parametrize("rc", [0, 1])
def test_identity_match_key_expires_the_bindings_tables(output_expiry, rc):
    imk, args = _imk_args("--output-expiration-days", "4")

    assert _imk_binding(args, rc=rc) == rc

    (fqns, days), = output_expiry
    assert days == 4
    assert fqns == tuple(
        imk._output_prefix(table, dest_dataset="ds", suffix="sfx")
        for table in (*imk.SEGMENT_OUTPUT_TABLES, *imk.DOWNSTREAM_OUTPUT_TABLES)
    )


def test_identity_match_key_uses_the_outputs_main_passes(output_expiry):
    """``main`` hands over the outputs of the interface it built (``_sides``);
    the binding builds its interface once more only for the argv."""
    imk, args = _imk_args()
    ctx = SimpleNamespace(worker_image="registry.example.invalid/pipe-segment:v0",
                          pipeline_commit="c", unreviewed=False)
    real_adjusted = imk._adjusted
    with (
        patch.object(imk.subprocess, "run"),
        patch.object(imk, "_verify_gpsdio_segment", return_value="pin"),
        patch.object(imk, "resolve_run_context", return_value=ctx),
        patch.object(imk.dit_docker, "run", return_value=0),
        patch.object(imk, "_adjusted", side_effect=real_adjusted) as adjusted,
    ):
        imk._run_binding(
            name="before", ref="v5.0.3", args=args, suffix="sfx",
            pinned=imk._PinnedSources(normalized_messages="p.d.normalized"),
            outputs=["world-fishing-827.ds.from_sides"],
        )
    assert adjusted.call_count == 1  # _step_argvs only
    assert output_expiry == [(("world-fishing-827.ds.from_sides",), None)]


def test_identity_match_key_dry_run_sets_no_expiry(output_expiry):
    _, args = _imk_args("--dry-run")
    assert _imk_binding(args) == 0
    assert output_expiry == []
