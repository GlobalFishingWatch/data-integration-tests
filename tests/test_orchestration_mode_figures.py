"""The figures of ``docs/orchestration-modes.md`` cannot drift from the code.

Three checks:

* the committed SVG files equal what ``docs/img/orchestration-modes/generate.py``
  writes (regenerate with ``python docs/img/orchestration-modes/generate.py``);
* every plan the generator draws equals the plan the workflow computes
  itself, over the same ten days;
* every worked-example table on the page lists the days of that plan.
"""
from __future__ import annotations

import importlib.util
import re
import sys
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from dit import slices as dit_slices

REPO = Path(__file__).resolve().parents[1]
FIGURES = REPO / "docs" / "img" / "orchestration-modes"
PAGE = REPO / "docs" / "orchestration-modes.md"


def _load_generator():
    """Load the generator from its file. It is registered in ``sys.modules``
    first: dataclasses with string annotations look their module up there."""
    name = "orchestration_mode_figures"
    spec = importlib.util.spec_from_file_location(name, FIGURES / "generate.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


gen = _load_generator()

D1 = gen.day(1)
D10 = gen.day(gen.WINDOW_DAYS)
ONE_DAY = timedelta(days=1)


def _inclusive(slices) -> tuple[tuple[int, int], ...]:
    return tuple((gen.day_number(first), gen.day_number(last)) for first, last in slices)


def _half_open(windows) -> tuple[tuple[int, int], ...]:
    """Half-open ``[start, end)`` windows as inclusive day numbers."""
    return tuple((gen.day_number(start), gen.day_number(end - ONE_DAY)) for start, end in windows)


# --------------------------------------------------------------------------
# The committed files
# --------------------------------------------------------------------------

def test_committed_figures_equal_the_generators_output():
    files = gen.render_all()
    stale = [name for name, content in files.items()
             if not (FIGURES / name).exists() or (FIGURES / name).read_text() != content]
    assert not stale, (
        f"out of date: {stale}; run python docs/img/orchestration-modes/generate.py"
    )


def test_no_svg_in_the_directory_is_left_over():
    assert {p.name for p in FIGURES.glob("*.svg")} == set(gen.render_all())


def test_the_generator_is_deterministic():
    assert gen.render_all() == gen.render_all()


@pytest.mark.parametrize("name", sorted(gen.render_all()))
def test_every_figure_has_a_title_and_a_description(name):
    root = ET.fromstring(gen.render_all()[name])
    ns = "{http://www.w3.org/2000/svg}"
    assert root.get("role") == "img"
    assert root.get("aria-labelledby") == "title desc"
    title, desc = root.find(f"{ns}title"), root.find(f"{ns}desc")
    assert title is not None and title.text and title.get("id") == "title"
    assert desc is not None and len(desc.text) > 100 and desc.get("id") == "desc"


@pytest.mark.parametrize("figure", ["overview", "backfill-and-daily", "cuts", "pipe-gaps",
                                    "outage", "reads-and-writes"])
def test_the_page_shows_every_figure_in_both_themes(figure):
    page = PAGE.read_text()
    for theme in ("light", "dark"):
        assert f"img/orchestration-modes/{figure}-{theme}.svg" in page


def test_the_readme_shows_the_overview_and_links_the_page():
    readme = (REPO / "README.md").read_text()
    assert "docs/img/orchestration-modes/overview-dark.svg" in readme
    assert "docs/img/orchestration-modes/overview-light.svg" in readme
    assert "(docs/orchestration-modes.md)" in readme


# --------------------------------------------------------------------------
# The plans drawn equal the workflows' own
# --------------------------------------------------------------------------

def test_port_visits_modes():
    from workflows.port_visits import ais

    parallel = ais.validate_parallel(
        modes=[ais.MODE_BF, ais.MODE_PARALLEL], steps=[ais.STEP_THIN], slices=gen.CHUNK_SPEC,
        max_concurrent_slices=None, window=(D1, D10),
    )
    for mode in (ais.MODE_BF, ais.MODE_BFD, ais.MODE_BFTRUNCATE, ais.MODE_BFDRERUN,
                 ais.MODE_PARALLEL):
        planned = ais.mode_slices(mode, D1, D10, gen.TAIL_DAYS, parallel)
        assert _inclusive(planned) == gen.generic_plan(mode), mode


def test_pipe_segment_modes():
    from workflows.pipe_segment import ais

    for mode in ais.SELECTABLE_MODES:
        assert _inclusive(ais.plan_slices(mode, D1, D10, gen.TAIL_DAYS)) == gen.generic_plan(mode)


def test_segment_vessel_daily_modes():
    from workflows.pipe_segment import segment_vessel_daily as svd

    chunks = dit_slices.parse_spec(gen.CHUNK_SPEC)
    for mode in svd.MODES:
        planned = svd.plan_slices(mode, D1, D10, tail_days=gen.TAIL_DAYS, chunks=chunks)
        assert _inclusive(planned) == gen.generic_plan(mode), mode


def test_encounters_modes():
    from workflows.encounters import ais

    for mode in ais.SELECTABLE_MODES:
        assert _inclusive(ais.mode_slices(mode, D1, D10, gen.TAIL_DAYS)) == gen.generic_plan(mode)


def test_pipe_events_modes():
    """pipe-events passes half-open slices; the ten days are [D1, D11)."""
    from workflows.pipe_events import fishing

    args = SimpleNamespace(start=D1.isoformat(), end=(D10 + ONE_DAY).isoformat(),
                           tail_days=gen.TAIL_DAYS)
    executors = {fishing.MODE_BF: fishing.execute_bf, fishing.MODE_BFD: fishing.execute_bfd,
                 fishing.MODE_BFTRUNCATE: fishing.execute_bftruncate}
    def windows_of(execute) -> list[tuple[date, date]]:
        calls: list[tuple[date, date]] = []

        def record(_args, **kw):
            calls.append((kw["slice_start"], kw["slice_end"]))

        with patch.object(fishing, "_run_slice", side_effect=record):
            execute(args, "suffix")
        return calls

    for mode, execute in executors.items():
        assert _half_open(windows_of(execute)) == gen.generic_plan(mode), mode


def test_pipe_gaps_modes():
    """Half-open windows; the daily jobs reach back --backfill-days."""
    from workflows.pipe_gaps import mode_equivalence as me

    for mode in (me.MODE_BF, me.MODE_BFD, me.MODE_BFTRUNCATE, me.MODE_MUTATE_RECOVER):
        windows = me.mode_windows(mode, start=D1, end=D10 + ONE_DAY, tail_days=gen.TAIL_DAYS,
                                  backfill_days_w=gen.PIPE_GAPS_BACKFILL_DAYS)
        assert _half_open((s, e) for s, e, _ in windows) == gen.pipe_gaps_plan(mode), mode
        restricted = [r for _, _, r in windows]
        if mode == me.MODE_MUTATE_RECOVER:
            k = gen.TAIL_DAYS
            assert restricted == [False] + [True] * k + [False] * k
        else:
            assert not any(restricted)


@pytest.mark.parametrize("mode", ["2_bfd", "3_bftruncate"])
def test_pipe_gaps_with_one_backfill_day_is_the_generic_shape(mode):
    from workflows.pipe_gaps import mode_equivalence as me

    windows = me.mode_windows(mode, start=D1, end=D10 + ONE_DAY, tail_days=gen.TAIL_DAYS,
                              backfill_days_w=1)
    assert _half_open((s, e) for s, e, _ in windows) == gen.generic_plan(mode)
    assert gen.pipe_gaps_plan(mode, backfill_days=1) == gen.generic_plan(mode)


def test_outage_stage_dates_have_the_workflows_shape():
    from workflows.pipe_gaps import outage_recovery as orc

    dates = orc.cohort_stage_dates(SimpleNamespace(window=(D1, D10)))
    assert tuple(gen.day_number(date.fromisoformat(d)) for d in dates) == gen.OUTAGE_DATES


@pytest.mark.parametrize("synthetic", [False, True])
def test_outage_stages(synthetic):
    """Inclusive at the workflow level; every pipe-gaps call passes end + 1."""
    from workflows.pipe_gaps import outage_recovery as orc

    start, backfill_end, outage_start, outage_end, end = map(gen.day, gen.OUTAGE_DATES)
    calls = []
    with patch.object(orc, "_make_config", side_effect=lambda **kw: calls.append(kw)), \
            patch.object(orc, "_run_pipeline"):
        orc.execute_outage_recovery(
            "dataflow", base_cfg={"bq_in_messages": "m", "bq_in_segments": "s"},
            start=start, backfill_end=backfill_end, outage_start=outage_start,
            outage_end=outage_end, end=end, recovery_buffer_days=0, output="out",
            experiment_id="exp", image_tag="img",
            filtered_messages="filtered" if synthetic else None,
        )
        orc.execute_outage_oracle("dataflow", base_cfg={}, start=start, end=end, output="o",
                                  experiment_id="exp", image_tag="img")
    windows = _half_open((c["start"], c["end"]) for c in calls)
    assert windows[:3] == gen.outage_plan(synthetic=synthetic)
    assert windows[3:] == gen.oracle_plan()
    # Stages 1 and 2 read the filtered source, stage 3 the full one.
    readers = [c.get("bq_in_messages") for c in calls[:3]]
    assert readers == (["filtered", "filtered", "m"] if synthetic else ["m", "m", "m"])


# --------------------------------------------------------------------------
# The worked-example tables list the days of the plans
# --------------------------------------------------------------------------

def _plan_named(name: str) -> tuple[tuple[int, int], ...]:
    kind, _, mode = name.partition(" ")
    if kind == "generic":
        return gen.generic_plan(mode)
    if kind == "pipe-gaps":
        return gen.pipe_gaps_plan(mode)
    if kind == "outage-default":
        return gen.outage_plan(synthetic=False) + gen.oracle_plan()
    if kind == "outage-synthetic":
        return gen.outage_plan(synthetic=True) + gen.oracle_plan()
    raise AssertionError(f"unknown plan {name!r} on the page")


def _tables(page: str) -> dict[str, list[list[str]]]:
    """Every table preceded by ``<!-- plan: NAME -->``: its body rows, as cells."""
    tables: dict[str, list[list[str]]] = {}
    lines = page.splitlines()
    for index, text in enumerate(lines):
        marker = re.fullmatch(r"<!-- plan: (.+) -->", text.strip())
        if not marker:
            continue
        rows = []
        for row in lines[index + 1:]:
            if not row.startswith("|"):
                break
            rows.append([cell.strip() for cell in row.strip().strip("|").split("|")])
        tables[marker.group(1)] = rows[2:]  # skip the header and the separator
    return tables


EXPECTED_TABLES = {
    *(f"generic {mode}" for mode in gen.GENERIC_MODES),
    *(f"pipe-gaps {mode}" for mode in ("2_bfd", "3_bftruncate", "4_mutate_recover")),
    "outage-default", "outage-synthetic",
}


def test_the_page_has_a_worked_example_for_every_plan():
    assert set(_tables(PAGE.read_text())) == EXPECTED_TABLES


@pytest.mark.parametrize("name", sorted(EXPECTED_TABLES))
def test_worked_example_days_match_the_plan(name):
    plan = _plan_named(name)
    rows = _tables(PAGE.read_text())[name]
    numbered = {}
    elided = False
    for job_cell, days_cell, *_ in rows:
        if job_cell == "…":
            elided = True
            continue
        digits = re.search(r"\d+", job_cell)
        index = int(digits.group()) if digits else len(plan)  # "oracle" is the last
        numbered[index] = days_cell
    expected = {i: gen.span(*plan[i - 1]) for i in numbered}
    assert numbered == expected
    if not elided:
        assert sorted(numbered) == list(range(1, len(plan) + 1))
