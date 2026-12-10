"""Tests for ``dit.cohorts`` and the ``--cohort`` flag of the workflows that take it.

The cohort records are data read on 2026-12-09; these tests pin their shape and
the rules the workflows rely on. Since 2026-12-10 the staging datalake is the
default of the pipe-gaps workflows, the port-visits workflows,
``pipe_segment/ais.py`` and ``encounters/ais.py``: a run without ``--cohort``
reads the datalake over its window (2025-05-01 to 2026-07-31), and ``--cohort
staging-2020`` resolves exactly the sources, dates and cache-key params a run
without flags did before the switch (checked byte for byte against values
computed at origin/main 7618c66; for encounters, which has no run cache, the
argv of every job, against origin/main 37a3e33). ``identity_match_key.py``
keeps staging-2020.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
from datetime import date, timedelta
from pathlib import Path

import pytest

from dit import bq as dit_bq
from dit import cohorts as c
from dit.cache import CacheKey, compute_cache_key
from workflows.encounters import ais as encounters_ais
from workflows.encounters import vms as encounters_vms
from workflows.pipe_gaps import mode_equivalence as gaps_modes
from workflows.pipe_gaps import outage_recovery as gaps_outage
from workflows.pipe_segment import ais as segment_ais
from workflows.pipe_segment import identity_match_key as imk
from workflows.port_visits import ais as visits_ais
from workflows.port_visits import cross_version_ais as visits_xv

DATALAKE = "gfw-int-ais-staging-datalake"
#: The staging datalake's default window, both days included (owner, 2026-12-10).
WINDOW = ("2025-05-01", "2026-07-31")
STAGING_2020 = ["--cohort", "staging-2020"]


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


def test_staging_datalake_is_not_frozen_and_its_window_is_15_months():
    cohort = c.STAGING_DATALAKE
    assert not cohort.frozen and cohort.vessels == 500
    assert (cohort.first_day, cohort.last_day) == (date(2012, 1, 1), date(2026, 11, 19))
    assert cohort.window == (date(2025, 5, 1), date(2026, 7, 31))
    assert (cohort.window[1] - cohort.window[0]).days + 1 == 457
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


def test_fill_dates_on_the_defaults_cohort_keeps_the_workflow_defaults():
    args = _ns(start=None, end=None)
    c.fill_dates(args, c.STAGING_2020, defaults_cohort="staging-2020",
                 defaults=("2020-01-01", "2020-01-31"))
    assert (args.start, args.end) == ("2020-01-01", "2020-01-31")


def test_fill_dates_other_cohort_takes_its_window_and_explicit_wins():
    args = _ns(start=None, end=None)
    c.fill_dates(args, c.STAGING_DATALAKE, defaults_cohort="staging-2020",
                 defaults=("2020-01-01", "2021-01-01"), end_exclusive=True)
    assert (args.start, args.end) == ("2025-05-01", "2026-08-01")
    args = _ns(start="2026-03-01", end=None)
    c.fill_dates(args, c.STAGING_DATALAKE, defaults_cohort="staging-2020",
                 defaults=("x", "y"))
    assert (args.start, args.end) == ("2026-03-01", "2026-07-31")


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
# The workflows: the default cohort; --cohort staging-2020 is the run a run
# without flags was before 2026-12-10; --cohort staging-datalake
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

#: The default cohort of each workflow: the staging datalake since 2026-12-10,
#: after a passing run of each on it (encounters/ais.py's: Cloud Build
#: c6deaf47, the same day).
DEFAULT_COHORTS = {
    "pipe_gaps/mode_equivalence": "staging-datalake",
    "pipe_gaps/outage_recovery": "staging-datalake",
    "port_visits/ais": "staging-datalake",
    "port_visits/cross_version_ais": "staging-datalake",
    "encounters/ais": "staging-datalake",
    "pipe_segment/ais": "staging-datalake",
}

#: What a run without flags resolved before the switch of 2026-12-10 (and
#: before --cohort existed): what --cohort staging-2020 resolves now.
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
def test_staging_2020_resolves_what_a_run_without_flags_did_before(name):
    parse, sources, dates = WORKFLOWS[name]
    args = parse(STAGING_2020)
    assert args.cohort == "staging-2020"
    assert tuple(getattr(args, s) for s in sources) == BEFORE[name][0]
    assert tuple(str(getattr(args, d)) for d in dates) == BEFORE[name][1]


@pytest.mark.parametrize("name", WORKFLOWS)
def test_no_cohort_flag_reads_the_default_cohort(name):
    """Switched workflows read the datalake over its window; the others resolve
    what they did before."""
    parse, sources, dates = WORKFLOWS[name]
    args = parse([])
    assert args.cohort == DEFAULT_COHORTS[name]
    if args.cohort == "staging-2020":
        assert tuple(getattr(args, s) for s in sources) == BEFORE[name][0]
        assert tuple(str(getattr(args, d)) for d in dates) == BEFORE[name][1]
    else:
        # The same run as --cohort staging-datalake (the experiment id is random).
        named = parse(["--cohort", "staging-datalake"])
        assert {k: v for k, v in vars(args).items() if k != "experiment_id"} == {
            k: v for k, v in vars(named).items() if k != "experiment_id"}


@pytest.mark.parametrize("name", WORKFLOWS)
def test_staging_datalake_reads_the_datalake_over_its_window(name):
    parse, sources, dates = WORKFLOWS[name]
    args = parse(["--cohort", "staging-datalake"])
    assert all(getattr(args, s).startswith(DATALAKE + ".") for s in sources)
    start, end = (str(getattr(args, d)) for d in dates)
    assert start == WINDOW[0]
    # mode_equivalence's --end is exclusive; outage_recovery's stages end on
    # the window's last day like the others.
    assert end == ("2026-08-01" if name == "pipe_gaps/mode_equivalence" else WINDOW[1])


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


def test_the_port_visits_stem_needs_staging_2020_now_that_the_datalake_is_the_default():
    with pytest.raises(SystemExit, match="Pass --cohort staging-2020 with it"):
        visits_ais.parse_args(["--source-dataset-stem", "pipe_ais_test_202408290000"])
    with pytest.raises(SystemExit, match="Pass --cohort staging-2020 with it"):
        _visits_xv(["--source-dataset-stem", "pipe_ais_test_202408290000"])
    args = visits_ais.parse_args([*STAGING_2020,
                                  "--source-dataset-stem", "pipe_ais_test_202408290000"])
    assert visits_ais._messages_table(args) == visits_ais.DEFAULT_SOURCE_MESSAGES_FQN


def test_port_visits_on_staging_2020_keeps_the_stem():
    args = visits_ais.parse_args(STAGING_2020)
    assert args.source_dataset_stem == visits_ais.DEFAULT_SOURCE_DATASET_STEM
    assert visits_ais._messages_table(args) == visits_ais.DEFAULT_SOURCE_MESSAGES_FQN
    assert visits_ais.parse_args([]).source_dataset_stem is None


def test_cross_version_pins_the_datalake_tables():
    args = _visits_xv(["--cohort", "staging-datalake"])
    assert visits_xv._source_tables(args) == (
        f"{DATALAKE}.measures_v1.messages_positions",
        f"{DATALAKE}.segments_v1.segment_info",
        f"{DATALAKE}.summarized_positions_v1.segs_activity",
    )


_BASELINE = ["--baseline-production", "ais-v5-datalake", "--production-date", "2026-12-05"]


@pytest.mark.parametrize("cohort", ["staging-2020", "staging-datalake"])
def test_the_production_baseline_refuses_any_typed_cohort(cohort):
    """It pins production's own inputs: a typed cohort is refused, the default
    cohort's name included."""
    with pytest.raises(SystemExit, match="drop --cohort .it pins production's own inputs"):
        _visits_xv(["--cohort", cohort, *_BASELINE])


def test_the_production_baseline_resolves_no_cohort_and_pins_production_only():
    """The target defines every input it reads: no cohort is resolved, no
    staging table is pinned, and the run is production's shape."""
    args = _visits_xv(_BASELINE)
    target = visits_xv.PRODUCTION_TARGETS["ais-v5-datalake"]
    assert args.cohort is None and args.source_messages_fqn is None
    assert [s.source_table for s in visits_xv._pin_specs(args)] == [
        target.thinned_table, target.segment_info_table, target.segs_activity_table,
    ]
    assert args.steps == ["port_visits"] and args.modes == ["1_bf"]
    assert (str(args.start), str(args.end)) == (target.history_start.isoformat(), "2026-12-05")


def test_outage_recovery_stage_dates_follow_the_window():
    assert gaps_outage.cohort_stage_dates(c.STAGING_2020) == (
        gaps_outage.DEFAULT_START, gaps_outage.DEFAULT_BACKFILL_END,
        gaps_outage.DEFAULT_OUTAGE_START, gaps_outage.DEFAULT_OUTAGE_END,
        gaps_outage.DEFAULT_END,
    )
    for argv in ([], ["--cohort", "staging-datalake"]):
        args = gaps_outage.parse_args(argv)
        assert (args.start, args.backfill_end, args.outage_start, args.outage_end,
                args.end) == (
            "2025-05-01", "2026-07-28", "2026-07-29", "2026-07-29", "2026-07-31")


def test_the_outage_dates_quoted_in_the_docs_are_derived_from_the_datalake_window():
    """The docs quote the default stage dates (Stage 1 to 2026-07-28, the outage
    on 2026-07-29). They follow from the cohort's window: the backfill ends
    three days before its last day, the outage is two days before it. If the
    window moves, this test names the docs to update."""
    first, last = c.STAGING_DATALAKE.window
    expected = tuple(d.isoformat() for d in (
        first, last - timedelta(days=3), last - timedelta(days=2),
        last - timedelta(days=2), last,
    ))
    assert gaps_outage.cohort_stage_dates(c.STAGING_DATALAKE) == expected
    root = Path(__file__).resolve().parents[1]
    start, backfill_end, outage, _, end = expected
    for doc, quoted in (
        ("workflows/pipe_gaps/README.md", (f"{start} to {backfill_end}", outage, end)),
        ("workflows/pipe_gaps/CLAUDE.md", (outage,)),
        ("CHANGELOG.md", (f"Stage 1 {start} to {backfill_end}", outage)),
    ):
        text = (root / doc).read_text()
        missing = [q for q in quoted if q not in text]
        assert not missing, f"{doc} does not quote {missing}; update it to the window"


def test_outage_recovery_messages_copy_covers_the_window_and_the_lookback():
    """The copy of the default run: research_messages from the day before the
    window (pipe-gaps' one-day lookback) to its last day."""
    args = gaps_outage.parse_args([])
    messages, segments = gaps_outage._pin_specs(args)
    assert messages.source_table == c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES)
    assert (messages.window.start, messages.window.end) == (date(2025, 4, 30), date(2026, 8, 1))
    assert segments.source_table == c.STAGING_DATALAKE.table(c.ROLE_SEGS_ACTIVITY)
    assert segments.window is None


def test_outage_recovery_refuses_no_pin_on_a_cohort_that_changes():
    with pytest.raises(SystemExit):
        gaps_outage.parse_args(["--cohort", "staging-datalake", "--no-pin"])
    # The default cohort changes too, since 2026-12-10.
    with pytest.raises(SystemExit):
        gaps_outage.parse_args(["--no-pin"])
    assert gaps_outage.parse_args([*STAGING_2020, "--no-pin"]).no_pin


def test_outage_recovery_refuses_no_pin_on_datalake_sources_under_staging_2020(capsys):
    """The check is on the sources, not on --cohort: datalake tables passed by
    flag under staging-2020 must not be read live without a version either."""
    with pytest.raises(SystemExit):
        gaps_outage.parse_args([
            *STAGING_2020, "--no-pin",
            "--source-messages", c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES),
            "--source-segments", c.STAGING_DATALAKE.table(c.ROLE_SEGS_ACTIVITY),
        ])
    err = capsys.readouterr().err
    assert "may change during the run" in err
    assert c.STAGING_DATALAKE.table(c.ROLE_RESEARCH_MESSAGES) in err
    # One changing source is enough.
    with pytest.raises(SystemExit):
        gaps_outage.parse_args([*STAGING_2020, "--no-pin", "--source-messages",
                                "prod.ds.messages"])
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
    args = gaps_modes.parse_args(STAGING_2020)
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
    assert c.source_versions(
        visits_ais._live_sources(visits_ais.parse_args(STAGING_2020))) is None
    # The default cohort is the datalake since 2026-12-10: its versions are read.
    assert c.source_versions(visits_ais._live_sources(visits_ais.parse_args([])))


# --------------------------------------------------------------------------
# --cohort staging-2020 gives the cache keys a run without flags had before
# the switch of 2026-12-10, byte for byte
# --------------------------------------------------------------------------

_S2020 = "world-fishing-827.pipe_ais_test_202408290000"
_GE = "world-fishing-827.tech_great_expectations"

#: ``compute_cache_key`` of each mode's params for a run without flags at
#: origin/main 7618c66, before the switch, with pipeline_commit ``abc1234``,
#: worker_image_digest ``img@sha256:00`` and workflow_file_sha1 ``fixed``.
#: The workflow file's sha1 is held fixed here: any edit of a workflow file
#: changes it (by design, ``dit.cache``), so a 2020 run's full key misses its
#: old rows once. Its params, and so its key under the same sha1, are unchanged.
GOLDEN_KEYS = {
    "pipe_gaps/mode_equivalence": {
        "1_bf": "aca65b1bbc95cfad4ad6c177addc42e3c0671f43c5d9f0dba9465d9dabd44c1b",
        "2_bfd": "75ed652c518130c3b5c020aa89f592e9b6526cd414def8f6c6faad84a3c270d1",
        "3_bftruncate": "5ad5caf0a742fd291f81147c5d191e97467f5c47df4d8b460cb352e8f60d6557",
    },
    "pipe_gaps/outage_recovery": {
        "5_outage_recovery": "2da7ba77bcdc946364faaa7f80d313d64b85a9bc793db371dac686c7547433e8",
        "5_outage_oracle": "4b1270a2a84cf0d9b1590bcff0d573b3a8d69a78ea2c93b4af2fc4298f1c8be7",
    },
    "port_visits/ais": {
        "1_bf": "fc68e7b1339a7a8e154b82c3ed5c9d04c4d04e6d67bd2fa456e08aa6f30a419f",
        "2_bfd": "0667b4995419fd62bff2f9025e46d5e87378d6d0c21b2c0b1228cd1e5ae92b42",
        "3_bftruncate": "c9afbe1ad1c0d970fa9083cc31dbead30648bf22fe531ea68be184886c39438b",
    },
}


def _golden_key(params) -> str:
    return compute_cache_key(CacheKey(
        pipeline_commit="abc1234", worker_image_digest="img@sha256:00",
        workflow_file_sha1="fixed", params=params,
    ))


def test_staging_2020_gives_mode_equivalence_its_old_keys():
    args = gaps_modes.parse_args([*STAGING_2020, "--experiment-id", "golden"])
    # main() reads the versions; on a frozen cohort there are none.
    args.source_versions = c.source_versions([args.source_messages, args.source_segments])
    assert args.source_versions is None
    assert gaps_modes.canonical_params_dict(args, gaps_modes.MODE_BF) == {
        "end": "2021-01-01", "filter_good_seg": True, "min_gap_length": 1.0,
        "mode": "1_bf", "n_hours_before": 12, "skip_open_gaps": False,
        "source_messages": f"{_S2020}_internal.messages_positions",
        "source_segments": f"{_S2020}_published.segs_activity",
        "ssvids": [], "start": "2020-01-01", "window_period_d": 2,
    }
    assert {
        m: _golden_key(gaps_modes.canonical_params_dict(args, m))
        for m in gaps_modes.SELECTABLE_MODES
    } == GOLDEN_KEYS["pipe_gaps/mode_equivalence"]


def test_staging_2020_gives_outage_recovery_its_old_keys():
    args = gaps_outage.parse_args([*STAGING_2020, "--experiment-id", "golden"])
    stamp = dit_bq.parse_pin_stamp("20261210t000000z")
    args.pinned_messages, args.pinned_segments = (
        dit_bq.pinned_source_fqn(s.source_table, experiment_id="golden",
                                 role=gaps_outage.PIN_ROLE, pinned_at=stamp,
                                 window=s.window, project=gaps_outage.PROJECT)
        for s in gaps_outage._pin_specs(args)
    )
    assert args.pinned_messages == (
        f"{_GE}.dit_exp_golden_outage_messages_positions_20191231_20210101_20261210t000000z")
    assert {
        m: _golden_key(gaps_outage.canonical_params_dict(args, m))
        for m in (gaps_outage.MODE_OUTAGE_RECOVERY, gaps_outage.MODE_OUTAGE_ORACLE)
    } == GOLDEN_KEYS["pipe_gaps/outage_recovery"]


def test_staging_2020_gives_port_visits_its_old_keys():
    args = visits_ais.parse_args([*STAGING_2020, "--experiment-id", "golden"])
    args.submitter_image_digest = "sub@sha256:00"
    args.source_versions = c.source_versions(visits_ais._live_sources(args))
    assert args.source_versions is None
    assert visits_ais.canonical_params_dict(args, "1_bf") == {
        "end": "2020-12-31", "mode": "1_bf",
        "named_anchorages": "global-fishing-watch.anchorages.named_anchorages_v20260302",
        "source_messages_fqn": f"{_S2020}_internal.messages_positions",
        "source_segment_info_fqn": f"{_S2020}_published.segment_info",
        "source_segs_activity_fqn": f"{_S2020}_published.segs_activity",
        "start": "2020-01-01", "submitter_image_digest": "sub@sha256:00",
        "thinned_message_table": None,
    }
    assert {
        m: _golden_key(visits_ais.canonical_params_dict(args, m))
        for m in ("1_bf", "2_bfd", "3_bftruncate")
    } == GOLDEN_KEYS["port_visits/ais"]


#: encounters/ais.py has no run cache, so its golden values are the argv of
#: every job: what a run without flags at origin/main 37a3e33 (staging-2020
#: then the default) hands the docker runner for both steps of every slice of
#: every mode, and the dry run's plan, as sha256 of their JSON. The infra flags
#: are fixed here so that the developer's DIT_* environment cannot change them.
ENCOUNTERS_INFRA = [
    "--dest-dataset", "golden_ds",
    "--service-account", "golden@example.iam.gserviceaccount.com",
    "--dataflow-region", "golden-region1",
    "--dataflow-temp-bucket", "golden-bucket",
    "--dataflow-subnetwork", "regions/golden/subnetworks/golden",
    "--bq-temp-dataset", "golden-project.golden_tmp",
    "--experiment-id", "golden",
]
ENCOUNTERS_GOLDEN = {  # runner: (every job's argv, the plan)
    "dataflow": ("edd1aa6324a904a9d71abac30659f818082fd64cdbd772d122fb9c51bf05883a",
                 "0e97123e240c3d0b1237129baf131b8d66be86fa610f01fc649a27476b1aa1cb"),
    "docker": ("fbc6c1418abc810a270607c00228548e8e77ad717ebf9d2d7fbf93119b2cad13",
               "dce28386c5c709f6ea2e22f3aec3d2ef5e6f1fa137e06671ffa6d959689419d5"),
}


def _encounters_emitted(argv):
    """(every job's argv by mode, the plan) of encounters/ais.py for ``argv``,
    with the run context ``run()`` stamps fixed."""
    args = encounters_ais.parse_args([*ENCOUNTERS_INFRA, *argv])
    args.run_id, args.workflow_label = "golden", encounters_ais.WORKFLOW_LABEL
    args.image_tag = encounters_ais.pin_default_overlay(args.image_tag)
    args.worker_image = encounters_ais.pin_default_overlay(args.worker_image)
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    jobs = {}
    for mode in encounters_ais.SELECTABLE_MODES:
        slices = encounters_ais.mode_slices(mode, start, end, args.tail_days)
        jobs[mode] = [
            job
            for i, (first, last) in enumerate(slices, start=1)
            for job in (
                encounters_ais._create_argv(
                    args, mode=mode, slice_start=first, slice_end=last, suffix="golden",
                    iteration=i, total_iterations=len(slices)),
                encounters_ais._merge_argv(
                    args, mode=mode, slice_end=last, suffix="golden",
                    iteration=i, total_iterations=len(slices)),
            )
        ]
    return args, jobs, encounters_ais.describe_plan(args)


def _sha(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


@pytest.mark.parametrize("runner", ["dataflow", "docker"])
def test_staging_2020_gives_encounters_its_old_argv(runner):
    args, jobs, plan = _encounters_emitted([*STAGING_2020, "--runner", runner])
    assert (args.source_messages_fqn, args.source_segment_info_fqn,
            args.source_segs_activity_fqn, args.spatial_measures_fqn) == (
        f"{_S2020}_internal.messages_positions", f"{_S2020}_published.segment_info",
        f"{_S2020}_published.segs_activity",
        "world-fishing-827.pipe_static.spatial_measures_20201105",
    )
    assert (args.start, args.end, args.tail_days) == ("2020-01-01", "2020-12-31", 3)
    assert jobs["1_bf"][0][:5] == [
        "create_raw_encounters", f"--source_table={_S2020}_internal.messages_positions",
        "--raw_table=world-fishing-827.golden_ds.raw_encounters_golden_1_bf",
        "--start_date=2020-01-01", "--end_date=2020-12-31",
    ]
    assert sum(map(len, jobs.values())) == 18
    assert (_sha(jobs), hashlib.sha256(json.dumps(plan).encode()).hexdigest()) == (
        ENCOUNTERS_GOLDEN[runner])


def test_the_default_encounters_run_reads_the_datalake_over_its_window():
    """A run without flags: the datalake's three tables over 2025-05-01 to
    2026-07-31, the same 18 jobs, and none of the 2020 run's argv."""
    args, jobs, _ = _encounters_emitted([])
    assert args.cohort == "staging-datalake"
    assert (args.source_messages_fqn, args.source_segment_info_fqn,
            args.source_segs_activity_fqn) == (
        f"{DATALAKE}.measures_v1.messages_positions", f"{DATALAKE}.segments_v1.segment_info",
        f"{DATALAKE}.summarized_positions_v1.segs_activity",
    )
    assert (args.start, args.end) == WINDOW
    assert sum(map(len, jobs.values())) == 18
    assert jobs["1_bf"][1][1:3] == ["--start_date=2025-05-01", "--end_date=2026-07-31"]
    assert _sha(jobs) != ENCOUNTERS_GOLDEN["dataflow"][0]
    # The spatial measures are in no cohort: unchanged.
    assert args.spatial_measures_fqn == "world-fishing-827.pipe_static.spatial_measures_20201105"


def test_the_default_run_has_new_keys():
    """A run without flags reads other sources over other dates now, and the
    datalake's versions are in its key: no row of a 2020 run can be its hit."""
    args = gaps_modes.parse_args(["--experiment-id", "golden"])
    args.source_versions = c.source_versions([args.source_messages, args.source_segments])
    params = gaps_modes.canonical_params_dict(args, gaps_modes.MODE_BF)
    assert (params["start"], params["end"]) == ("2025-05-01", "2026-08-01")
    assert set(params["source_versions"]) == {args.source_messages, args.source_segments}
    assert _golden_key(params) != GOLDEN_KEYS["pipe_gaps/mode_equivalence"]["1_bf"]


def test_staging_2020_gives_cross_version_and_pipe_segment_their_old_inputs():
    xv = _visits_xv(STAGING_2020)
    assert [s.source_table for s in visits_xv._pin_specs(xv)] == [
        f"{_S2020}_internal.messages_positions", f"{_S2020}_published.segment_info",
        f"{_S2020}_published.segs_activity",
    ]
    assert (xv.start, xv.end) == (date(2020, 1, 1), date(2020, 12, 31))
    seg = segment_ais.parse_args(STAGING_2020)
    assert seg.source_normalized_table == imk.DEFAULT_SRC_NORMALIZED_TABLE
    assert sum(map(len, segment_ais._plans(seg).values())) == 10
    assert (seg.start, seg.end) == ("2020-01-01", "2020-01-31")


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
