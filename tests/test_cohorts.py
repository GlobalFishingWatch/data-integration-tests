"""Tests for ``dit.cohorts`` and the ``--cohort`` flag of the workflows that take it.

The cohort records are data read on 2026-12-09; these tests pin their shape and
the rules the workflows rely on: a run without ``--cohort`` resolves exactly the
sources, dates and cache keys it did before, and a run with ``--cohort
staging-datalake`` reads the datalake over its narrow window.
"""
from __future__ import annotations

import argparse
import logging
from datetime import date

import pytest

from dit import cohorts as c
from workflows.encounters import ais as encounters_ais
from workflows.encounters import vms as encounters_vms
from workflows.pipe_gaps import mode_equivalence as gaps_modes
from workflows.pipe_gaps import outage_recovery as gaps_outage
from workflows.pipe_segment import ais as segment_ais
from workflows.pipe_segment import identity_match_key as imk
from workflows.port_visits import ais as visits_ais
from workflows.port_visits import cross_version_ais as visits_xv

DATALAKE = "gfw-int-ais-staging-datalake"
JUNE = ("2026-06-01", "2026-06-30")


# --------------------------------------------------------------------------
# The records
# --------------------------------------------------------------------------

def test_two_cohorts_staging_2020_first():
    assert list(c.COHORTS) == ["staging-2020", "staging-datalake"]
    assert c.get("staging-2020") is c.STAGING_2020


def test_unknown_cohort_names_the_known_ones():
    with pytest.raises(SystemExit, match="known: staging-2020, staging-datalake"):
        c.get("staging-2021")


def test_staging_2020_is_the_frozen_2020_cohort():
    cohort = c.STAGING_2020
    assert cohort.frozen and cohort.vessels == 142
    assert (cohort.first_day, cohort.last_day) == (date(2020, 1, 1), date(2020, 12, 31))
    assert cohort.datasets == {
        "world-fishing-827.pipe_ais_test_202408290000_internal",
        "world-fishing-827.pipe_ais_test_202408290000_published",
    }


def test_staging_datalake_is_not_frozen_and_its_window_is_june_2026():
    cohort = c.STAGING_DATALAKE
    assert not cohort.frozen and cohort.vessels == 500
    assert (cohort.first_day, cohort.last_day) == (date(2012, 1, 1), date(2026, 11, 19))
    assert cohort.window == (date(2026, 6, 1), date(2026, 6, 30))
    assert all(fqn.startswith(DATALAKE + ".") for fqn in cohort.tables.values())
    # No vessel-info or identity tables: pipe-events v4.2.17 cannot use it yet.
    assert not cohort.has(c.ROLE_PRODUCT_VESSEL_INFO_SUMMARY)


def test_a_cohort_without_a_role_names_the_ones_it_has():
    with pytest.raises(KeyError, match="staging-datalake has no identity_core table; it has: "):
        c.STAGING_DATALAKE.table(c.ROLE_IDENTITY_CORE)


@pytest.mark.parametrize("window, message", [
    ((date(2020, 2, 1), date(2020, 1, 1)), "reversed"),
    ((date(2019, 12, 31), date(2020, 1, 31)), "outside its data"),
    ((date(2020, 12, 1), date(2021, 1, 1)), "outside its data"),
])
def test_a_window_outside_the_data_is_refused(window, message):
    with pytest.raises(ValueError, match=message):
        c.Cohort(
            name="x", description="x", tables={"a": "p.d.t"},
            first_day=date(2020, 1, 1), last_day=date(2020, 12, 31),
            window=window, frozen=True, vessels=1,
        )


def test_a_table_must_be_fully_qualified():
    with pytest.raises(ValueError, match="not project.dataset.table"):
        c.Cohort(
            name="x", description="x", tables={"a": "d.t"},
            first_day=date(2020, 1, 1), last_day=date(2020, 12, 31),
            window=(date(2020, 1, 1), date(2020, 1, 2)), frozen=True, vessels=1,
        )


def test_tables_cannot_be_changed_after_construction():
    with pytest.raises(TypeError):
        c.STAGING_2020.tables["x"] = "p.d.t"  # type: ignore[index]


# --------------------------------------------------------------------------
# fill_sources / fill_dates
# --------------------------------------------------------------------------

def _ns(**kw) -> argparse.Namespace:
    return argparse.Namespace(**kw)


def test_fill_sources_fills_only_what_is_unset():
    args = _ns(a=None, b="mine.ds.t")
    c.fill_sources(args, c.STAGING_DATALAKE, {"a": c.ROLE_SEGMENT_INFO, "b": c.ROLE_SEGS_ACTIVITY})
    assert args.a == f"{DATALAKE}.segments_v1.segment_info"
    assert args.b == "mine.ds.t"


def test_fill_sources_per_cohort_role():
    spec = {"m": {"staging-2020": c.ROLE_MESSAGES_POSITIONS,
                  "staging-datalake": c.ROLE_RESEARCH_MESSAGES}}
    a, b = _ns(m=None), _ns(m=None)
    c.fill_sources(a, c.STAGING_2020, spec)
    c.fill_sources(b, c.STAGING_DATALAKE, spec)
    assert a.m.endswith("_internal.messages_positions")
    assert b.m == f"{DATALAKE}.summarized_positions_v1.research_messages"


def test_fill_sources_refuses_a_missing_role_and_names_the_flag():
    with pytest.raises(SystemExit, match="has no product_vessel_info_summary table for "
                                         "--source-pvis; pass --source-pvis explicitly"):
        c.fill_sources(_ns(source_pvis=None), c.STAGING_DATALAKE,
                       {"source_pvis": c.ROLE_PRODUCT_VESSEL_INFO_SUMMARY})


def test_fill_sources_refuses_a_cohort_the_spec_does_not_name():
    with pytest.raises(SystemExit, match="has no matching table for --m"):
        c.fill_sources(_ns(m=None), c.STAGING_DATALAKE, {"m": {"staging-2020": "x"}})


def test_fill_dates_default_cohort_keeps_the_workflow_defaults():
    args = _ns(start=None, end=None)
    c.fill_dates(args, c.STAGING_2020, default_cohort="staging-2020",
                 defaults=("2020-01-01", "2020-01-31"))
    assert (args.start, args.end) == ("2020-01-01", "2020-01-31")


def test_fill_dates_other_cohort_takes_its_window_and_explicit_wins():
    args = _ns(start=None, end=None)
    c.fill_dates(args, c.STAGING_DATALAKE, default_cohort="staging-2020",
                 defaults=("2020-01-01", "2021-01-01"), end_exclusive=True)
    assert (args.start, args.end) == ("2026-06-01", "2026-07-01")
    args = _ns(start="2026-03-01", end=None)
    c.fill_dates(args, c.STAGING_DATALAKE, default_cohort="staging-2020",
                 defaults=("x", "y"))
    assert (args.start, args.end) == ("2026-03-01", "2026-06-30")


# --------------------------------------------------------------------------
# Source versions
# --------------------------------------------------------------------------

def test_dit_pins_count_as_frozen(source_modified):
    """Cross-version bindings read DIT's own pinned copies: they do not change,
    so their keys stay unchanged and no metadata is read."""
    from dit import bq as dit_bq

    pin = dit_bq.pinned_source_fqn(
        c.STAGING_DATALAKE.table(c.ROLE_MESSAGES_POSITIONS),
        experiment_id="e-1", role="cross_version",
        window=dit_bq.SourceWindow("timestamp", date(2026, 6, 1), date(2026, 7, 1)),
        pinned_at=dit_bq.parse_pin_stamp("20261209t120000z"),
    )
    assert pin.split(".")[1] == dit_bq.CANONICAL_DATASET == c.PINNED_DATASET
    assert c.is_pinned_input(pin) and c.is_frozen_source(pin)
    assert c.source_versions([pin]) is None
    assert source_modified["_calls"] == "0"
    # Other tables of DIT's dataset (outputs) are not pins.
    assert not c.is_pinned_input("world-fishing-827.tech_great_expectations.three_way_x_1_bf")


def test_frozen_cohort_sources_read_no_metadata(source_modified):
    tables = [c.STAGING_2020.table(c.ROLE_MESSAGES_POSITIONS),
              c.STAGING_2020.table(c.ROLE_SEGS_ACTIVITY)]
    assert c.source_versions(tables) is None
    assert source_modified["_calls"] == "0"


def test_any_other_source_records_its_last_modified_time(source_modified):
    tables = [c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES),
              c.STAGING_2020.table(c.ROLE_SEGS_ACTIVITY), None]
    versions = c.source_versions(tables)
    assert versions == {t: "2026-12-06T07:00:00+00:00" for t in tables if t}
    assert c.changed_sources(versions) == []


def test_a_changed_source_is_warned_about(source_modified, caplog):
    table = c.STAGING_DATALAKE.table(c.ROLE_SEGMENT_INFO)
    versions = c.source_versions([table])
    source_modified[table] = "2026-12-10T05:00:00+00:00"
    with caplog.at_level(logging.WARNING, logger="dit.cohorts"):
        assert c.warn_if_sources_changed(versions) == [table]
    assert "sources changed while this run read them live" in caplog.text
    assert table in caplog.text


def test_a_failed_re_read_never_fails_the_run(monkeypatch, caplog):
    def boom(fqn):
        raise RuntimeError("403")

    monkeypatch.setattr(c, "_table_modified", boom)
    with caplog.at_level(logging.WARNING, logger="dit.cohorts"):
        assert c.warn_if_sources_changed({"p.d.t": "then"}) == []
    assert "could not re-read" in caplog.text
    assert c.warn_if_sources_changed(None) == []


# --------------------------------------------------------------------------
# The workflows: no --cohort is the run it was; --cohort staging-datalake
# --------------------------------------------------------------------------

def _visits_xv(argv):
    args, _extras = visits_xv.parse_args(["--experiment-id", "e", "--binding", "a=main", *argv])
    return args


#: (parser, the attribute names of its sources, its date attributes)
WORKFLOWS = {
    "pipe_gaps/mode_equivalence": (gaps_modes.parse_args,
                                   ("source_messages", "source_segments"), ("start", "end")),
    "pipe_gaps/outage_recovery": (gaps_outage.parse_args,
                                  ("source_messages", "source_segments"), ("start", "end")),
    "port_visits/ais": (visits_ais.parse_args,
                        ("source_messages_fqn", "source_segment_info_fqn",
                         "source_segs_activity_fqn"), ("start", "end")),
    "port_visits/cross_version_ais": (_visits_xv,
                                      ("source_messages_fqn", "source_segment_info_fqn",
                                       "source_segs_activity_fqn"), ("start", "end")),
    "encounters/ais": (encounters_ais.parse_args,
                       ("source_messages_fqn", "source_segment_info_fqn",
                        "source_segs_activity_fqn"), ("start", "end")),
    "pipe_segment/ais": (segment_ais.parse_args, ("source_normalized_table",), ("start", "end")),
}

#: What a run without flags resolved before --cohort existed.
BEFORE = {
    "pipe_gaps/mode_equivalence": (
        (gaps_modes.DEFAULT_SOURCE_MESSAGES, gaps_modes.DEFAULT_SOURCE_SEGMENTS),
        ("2020-01-01", "2021-01-01")),
    "pipe_gaps/outage_recovery": (
        (gaps_outage.DEFAULT_SOURCE_MESSAGES, gaps_outage.DEFAULT_SOURCE_SEGMENTS),
        ("2020-01-01", "2020-12-31")),
    "port_visits/ais": ((None, None, None), ("2020-01-01", "2020-12-31")),
    "port_visits/cross_version_ais": ((None, None, None), ("2020-01-01", "2020-12-31")),
    "encounters/ais": (
        (encounters_ais.DEFAULT_SOURCE_MESSAGES_FQN, encounters_ais.DEFAULT_SOURCE_SEGMENT_INFO_FQN,
         encounters_ais.DEFAULT_SOURCE_SEGS_ACTIVITY_FQN),
        ("2020-01-01", "2020-12-31")),
    "pipe_segment/ais": ((imk.DEFAULT_SRC_NORMALIZED_TABLE,), ("2020-01-01", "2020-01-31")),
}


@pytest.mark.parametrize("name", WORKFLOWS)
def test_no_cohort_flag_resolves_what_it_did_before(name):
    parse, sources, dates = WORKFLOWS[name]
    args = parse([])
    assert args.cohort == "staging-2020"
    assert tuple(getattr(args, s) for s in sources) == BEFORE[name][0]
    assert tuple(str(getattr(args, d)) for d in dates) == BEFORE[name][1]


@pytest.mark.parametrize("name", WORKFLOWS)
def test_staging_datalake_reads_the_datalake_over_its_window(name):
    parse, sources, dates = WORKFLOWS[name]
    args = parse(["--cohort", "staging-datalake"])
    assert all(getattr(args, s).startswith(DATALAKE + ".") for s in sources)
    start, end = (str(getattr(args, d)) for d in dates)
    assert start == JUNE[0]
    # mode_equivalence's --end is exclusive; outage_recovery's stages end on
    # the window's last day like the others.
    assert end == ("2026-07-01" if name == "pipe_gaps/mode_equivalence" else JUNE[1])


@pytest.mark.parametrize("name", WORKFLOWS)
def test_an_explicit_source_wins_over_the_cohort(name):
    parse, sources, _ = WORKFLOWS[name]
    flag = "--" + sources[0].replace("_", "-")
    args = parse(["--cohort", "staging-datalake", flag, "mine.ds.table"])
    assert getattr(args, sources[0]) == "mine.ds.table"
    assert all(getattr(args, s).startswith(DATALAKE + ".") for s in sources[1:])


def test_pipe_gaps_reads_research_messages_on_the_datalake():
    args = gaps_modes.parse_args(["--cohort", "staging-datalake"])
    assert args.source_messages == f"{DATALAKE}.summarized_positions_v1.research_messages"
    assert args.source_segments == f"{DATALAKE}.summarized_positions_v1.segs_activity"


def test_the_port_visits_stem_is_refused_with_another_cohort():
    with pytest.raises(SystemExit, match="--source-dataset-stem names staging-2020-shaped"):
        visits_ais.parse_args(["--cohort", "staging-datalake",
                               "--source-dataset-stem", "pipe_ais_test_202408290000"])
    with pytest.raises(SystemExit, match="--source-dataset-stem"):
        _visits_xv(["--cohort", "staging-datalake",
                    "--source-dataset-stem", "pipe_ais_test_202408290000"])


def test_port_visits_without_cohort_keeps_the_stem():
    args = visits_ais.parse_args([])
    assert args.source_dataset_stem == visits_ais.DEFAULT_SOURCE_DATASET_STEM
    assert visits_ais._messages_table(args) == visits_ais.DEFAULT_SOURCE_MESSAGES_FQN


def test_cross_version_pins_the_datalake_tables():
    args = _visits_xv(["--cohort", "staging-datalake"])
    assert visits_xv._source_tables(args) == (
        f"{DATALAKE}.measures_v1.messages_positions",
        f"{DATALAKE}.segments_v1.segment_info",
        f"{DATALAKE}.summarized_positions_v1.segs_activity",
    )


def test_the_production_baseline_refuses_another_cohort():
    with pytest.raises(SystemExit, match="drop --cohort"):
        _visits_xv(["--cohort", "staging-datalake", "--baseline-production",
                    "ais-v5-datalake", "--production-date", "2026-12-05"])


def test_outage_recovery_stage_dates_follow_the_window():
    assert gaps_outage.cohort_stage_dates(c.STAGING_2020) == (
        gaps_outage.DEFAULT_START, gaps_outage.DEFAULT_BACKFILL_END,
        gaps_outage.DEFAULT_OUTAGE_START, gaps_outage.DEFAULT_OUTAGE_END,
        gaps_outage.DEFAULT_END,
    )
    args = gaps_outage.parse_args(["--cohort", "staging-datalake"])
    assert (args.start, args.backfill_end, args.outage_start, args.outage_end, args.end) == (
        "2026-06-01", "2026-06-27", "2026-06-28", "2026-06-28", "2026-06-30")


def test_outage_recovery_refuses_no_pin_on_a_cohort_that_changes():
    with pytest.raises(SystemExit):
        gaps_outage.parse_args(["--cohort", "staging-datalake", "--no-pin"])
    assert gaps_outage.parse_args(["--no-pin"]).no_pin


def test_outage_recovery_refuses_no_pin_on_datalake_sources_under_the_default_cohort(capsys):
    """The check is on the sources, not on --cohort: datalake tables passed by
    flag under staging-2020 must not be read live without a version either."""
    with pytest.raises(SystemExit):
        gaps_outage.parse_args([
            "--no-pin",
            "--source-messages", c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES),
            "--source-segments", c.STAGING_DATALAKE.table(c.ROLE_SEGS_ACTIVITY),
        ])
    err = capsys.readouterr().err
    assert "may change during the run" in err
    assert c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES) in err
    # One changing source is enough.
    with pytest.raises(SystemExit):
        gaps_outage.parse_args(["--no-pin", "--source-messages", "prod.ds.messages"])
    # A frozen cohort's tables may go unpinned, whatever --cohort says.
    args = gaps_outage.parse_args([
        "--cohort", "staging-datalake", "--no-pin",
        "--source-messages", c.STAGING_2020.table(c.ROLE_MESSAGES_POSITIONS),
        "--source-segments", c.STAGING_2020.table(c.ROLE_SEGS_ACTIVITY),
    ])
    assert args.no_pin


def test_source_versions_survive_a_failed_metadata_read(monkeypatch, caplog):
    """A failed read warns and goes on; the run's key matches no other row, and
    the run reads no cache row (no constant placeholder, no stale result)."""
    good = c.STAGING_DATALAKE.table(c.ROLE_SEGMENT_INFO)
    bad = c.STAGING_DATALAKE.table(c.ROLE_SEGS_ACTIVITY)

    def flaky(fqn):
        if fqn == bad:
            raise PermissionError("403 bigquery.tables.get denied")
        return "2026-12-06T07:00:00+00:00"

    monkeypatch.setattr(c, "_table_modified", flaky)
    with caplog.at_level(logging.WARNING, logger="dit.cohorts"):
        first = c.source_versions([good, bad])
    assert first[good] == "2026-12-06T07:00:00+00:00"
    assert first[bad].startswith(c.UNREADABLE_VERSION_PREFIX)
    assert "could not read the last-modified time of " + bad in caplog.text
    assert "will not reuse the run cache" in caplog.text
    second = c.source_versions([good, bad])
    assert second[bad] != first[bad]  # unique per run: never a shared key
    assert not c.versions_readable(first)
    assert not c.use_run_cache(False, first)
    assert c.use_run_cache(False, {good: "x"}) and c.use_run_cache(False, None)
    assert not c.use_run_cache(True, None)
    # The source that could not be read is not compared at the end.
    assert c.changed_sources(first) == []


def test_a_failed_metadata_read_turns_the_cache_off_in_mode_equivalence():
    args = gaps_modes.parse_args(["--cohort", "staging-datalake"])
    args.source_versions = {args.source_messages: c.UNREADABLE_VERSION_PREFIX + "abc"}
    assert not c.use_run_cache(args.no_cache, args.source_versions)
    params = gaps_modes.canonical_params_dict(args, gaps_modes.MODE_BF)
    assert params["source_versions"] == args.source_versions


def test_mode_equivalence_warns_when_a_source_changes_during_the_run(
    monkeypatch, source_modified, caplog,
):
    """main() reads the versions after the run context, the modes run, a source
    changes in between, and the warning comes before the comparison."""
    from unittest.mock import patch

    from dit.workflow import RunContext

    ctx = RunContext(
        pipeline_commit="abc1234", unreviewed=False, pipeline_commit_parent=None,
        worker_image="img", worker_image_digest="img@sha256:00", run_id="rid01",
        dit_commit="def5678",
    )
    changed = c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES)
    events: list[str] = []

    def fake_run_with_cache(fn, *, args, mode, output_fqn, execute_kwargs, **_):
        events.append(f"run {mode}")
        # The staging DAG rewrites the messages while the modes run.
        source_modified[changed] = "2026-12-10T05:00:00+00:00"
        return output_fqn

    def fake_compare(a, b, keys):
        events.append("compare")
        return 0

    with (
        patch.object(gaps_modes, "resolve_run_context", return_value=ctx),
        patch.object(gaps_modes, "_run_with_cache", side_effect=fake_run_with_cache),
        patch.object(gaps_modes.dit_compare, "compare_tables", side_effect=fake_compare),
        caplog.at_level(logging.WARNING, logger="dit.cohorts"),
    ):
        rc = gaps_modes.main([
            "--cohort", "staging-datalake", "--runner", "docker",
            "--modes", "1_bf,2_bfd", "--experiment-id", "e1",
        ])
    assert rc == 0
    assert events == ["run 1_bf", "run 2_bfd", "compare"]
    assert "sources changed while this run read them live" in caplog.text
    assert changed in caplog.text


def test_identity_match_key_takes_the_cohort_source_only():
    base = ["--binding", "a=main", "--binding", "b=v5.1.0", "--date-range",
            "2026-06-01,2026-06-02"]
    assert imk.parse_args(base).source_normalized_table == imk.DEFAULT_SRC_NORMALIZED_TABLE
    args = imk.parse_args([*base, "--cohort", "staging-datalake"])
    assert args.source_normalized_table == (
        f"{DATALAKE}.vessel_transmissions_normalized_v1.messages")


def test_encounters_vms_has_no_cohort():
    assert encounters_vms.parse_args([]).cohort is None


# --------------------------------------------------------------------------
# Cache keys
# --------------------------------------------------------------------------

def test_gaps_cache_key_is_unchanged_without_source_versions():
    args = gaps_modes.parse_args([])
    assert "source_versions" not in gaps_modes.canonical_params_dict(args, gaps_modes.MODE_BF)
    args.source_versions = None
    assert "source_versions" not in gaps_modes.canonical_params_dict(args, gaps_modes.MODE_BF)


def test_gaps_cache_key_holds_the_source_versions_of_a_live_cohort():
    args = gaps_modes.parse_args(["--cohort", "staging-datalake"])
    args.source_versions = c.source_versions([args.source_messages, args.source_segments])
    params = gaps_modes.canonical_params_dict(args, gaps_modes.MODE_BF)
    assert params["source_versions"] == {
        args.source_messages: "2026-12-06T07:00:00+00:00",
        args.source_segments: "2026-12-06T07:00:00+00:00",
    }


def test_port_visits_live_sources_follow_the_steps():
    args = visits_ais.parse_args(["--cohort", "staging-datalake"])
    assert visits_ais._live_sources(args) == [
        f"{DATALAKE}.measures_v1.messages_positions",
        f"{DATALAKE}.segments_v1.segment_info",
        f"{DATALAKE}.summarized_positions_v1.segs_activity",
    ]
    thin_only = visits_ais.parse_args(["--cohort", "staging-datalake",
                                       "--steps", "thin_port_messages"])
    assert visits_ais._live_sources(thin_only) == [f"{DATALAKE}.measures_v1.messages_positions"]
    # The 2020 cohort is frozen: nothing to record, keys unchanged.
    assert c.source_versions(visits_ais._live_sources(visits_ais.parse_args([]))) is None


@pytest.mark.parametrize("parse", [
    gaps_modes.parse_args, gaps_outage.parse_args, visits_ais.parse_args,
    visits_xv.parse_args, encounters_ais.parse_args, segment_ais.parse_args, imk.parse_args,
], ids=lambda f: f.__module__)
def test_help_renders_and_names_both_cohorts(parse, capsys):
    """argparse formats help lazily: a stray % in a help string only fails here."""
    with pytest.raises(SystemExit) as done:
        parse(["--help"])
    assert done.value.code == 0
    out = capsys.readouterr().out
    assert "--cohort" in out and "staging-datalake" in out and "staging-2020" in out
