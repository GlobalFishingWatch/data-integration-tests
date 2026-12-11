"""``docs/orchestration-modes.md`` and its figures cannot drift from the code.

* The committed SVG files equal what ``docs/img/orchestration-modes/generate.py``
  writes (regenerate with ``python docs/img/orchestration-modes/generate.py``),
  and no text in them is too small for the README column.
* Every plan the generator draws equals the plan the workflow computes
  itself, over the same ten days.
* The page agrees with the code (:func:`verify_page`). Every table on the
  page carries a hidden marker that names it (``<!-- plan: ... -->`` for a
  worked example, ``<!-- table: ... -->`` for the others), and every other
  quoted default carries a hidden fact marker,
  ``<!-- fact: <workflow> <setting> = <value> | <words on the page> -->``.
  The parser is strict: a table without a marker, a marker it cannot parse,
  a marker without its table, or a malformed table is an error, never a
  skip. The tests at the end feed it mangled copies of the page to show it.
"""
from __future__ import annotations

import ast
import dataclasses
import functools
import importlib
import importlib.util
import inspect
import re
import sys
import xml.etree.ElementTree as ET
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from dit import orchestration as dit_orchestration
from dit import slices as dit_slices
from dit import workflow as dit_workflow

REPO = Path(__file__).resolve().parents[1]
FIGURES = REPO / "docs" / "img" / "orchestration-modes"
PAGE = REPO / "docs" / "orchestration-modes.md"

#: The README column on a laptop screen, in px; GitHub scales a figure to it.
README_COLUMN = 776
#: The smallest text size, in px, a label may show at in that column.
MIN_SHOWN_TEXT = 12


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
    assert root.get("viewBox") == f"0 0 {root.get('width')} {root.get('height')}"
    title, desc = root.find(f"{ns}title"), root.find(f"{ns}desc")
    assert title is not None and title.text and title.get("id") == "title"
    assert desc is not None and len(desc.text) > 100 and desc.get("id") == "desc"


@pytest.mark.parametrize("name", sorted(gen.render_all()))
def test_no_text_is_smaller_than_12px_in_the_readme_column(name):
    root = ET.fromstring(gen.render_all()[name])
    scale = README_COLUMN / int(root.get("width"))
    sizes = {int(el.get("font-size")) for el in root.iter() if el.get("font-size")}
    assert sizes and min(sizes) == gen.LABEL
    assert min(sizes) * scale >= MIN_SHOWN_TEXT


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
    """The figures draw ``--chunks 4d`` and ``--slices 4d`` (``gen.CHUNK_SPEC``)."""
    from workflows.pipe_segment import segment_vessel_daily as svd

    spec = dit_slices.parse_spec(gen.CHUNK_SPEC)
    for mode in svd.MODES:
        planned = svd.plan_slices(mode, D1, D10, tail_days=gen.TAIL_DAYS, chunks=spec,
                                  slices=spec)
        assert _inclusive(planned) == gen.generic_plan(mode), mode
    # The workflow's own check of 6_parallel's slices accepts the drawn ones.
    assert _inclusive(svd.validate_parallel(
        [svd.Variant(svd.MODE_BF, svd.SIDE_BASE), svd.Variant(svd.MODE_PARALLEL)],
        slices=gen.CHUNK_SPEC, max_concurrent=None, window=(D1, D10),
    )) == gen.generic_plan(svd.MODE_PARALLEL)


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


def test_pipe_gaps_figure_uses_the_default_backfill_days():
    assert gen.PIPE_GAPS_BACKFILL_DAYS == _defaults("pipe_gaps.mode_equivalence").backfill_days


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
# The page: a strict parser of its hidden markers
# --------------------------------------------------------------------------

class PageError(Exception):
    """The page does not parse, or disagrees with the code."""


MARKER_RE = re.compile(r"^<!-- (plan|table): ([a-z0-9_]+(?:[ -][a-z0-9_]+)*) -->$")
FACT_RE = re.compile(r"^<!-- fact: ([a-z_]+\.[a-z_]+) ([A-Za-z_][\w.]*) = (.+?) \| (.+) -->$")
SEPARATOR_RE = re.compile(r"^\|(?:\s*:?-{3,}:?\s*\|)+$")


@dataclasses.dataclass(frozen=True)
class Table:
    header: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]


@dataclasses.dataclass(frozen=True)
class Fact:
    workflow: str      # module under workflows/, e.g. "pipe_gaps.mode_equivalence"
    setting: str       # an attribute of its parsed defaults, or an UPPER_CASE constant
    value: object
    quote: str         # words the page must hold, outside the markers
    line: int


@dataclasses.dataclass(frozen=True)
class Page:
    tables: dict[str, Table]   # "plan: generic 2_bfd", "table: steps", ...
    facts: tuple[Fact, ...]
    prose: str                 # the page without its comment lines


def _cells(line: str) -> tuple[str, ...]:
    return tuple(cell.strip() for cell in re.split(r"(?<!\\)\|", line.strip().strip("|")))


def _table_at(lines: list[str], start: int, where: str) -> Table:
    """The table that must begin on ``lines[start]``."""
    if start >= len(lines) or not lines[start].startswith("|"):
        raise PageError(f"{where}: the marker is not directly followed by a table")
    header = _cells(lines[start])
    if start + 1 >= len(lines) or not SEPARATOR_RE.match(lines[start + 1].strip()) \
            or len(_cells(lines[start + 1])) != len(header):
        raise PageError(f"{where}: the table has no separator line matching its header")
    body = []
    for offset, row in enumerate(lines[start + 2:], start=start + 3):
        if not row.startswith("|"):
            break
        cells = _cells(row)
        if len(cells) != len(header):
            raise PageError(f"line {offset}: {len(cells)} cells where the header has "
                            f"{len(header)}")
        body.append(cells)
    if not body:
        raise PageError(f"{where}: the table has no rows")
    return Table(header, tuple(body))


def parse_page(text: str) -> Page:
    """Every marked table and every fact. ``PageError`` on anything else that
    looks like a marker, on a marker without its table, on a table without a
    marker, on a duplicated marker, and on a malformed table."""
    lines = text.splitlines()
    tables: dict[str, Table] = {}
    facts: list[Fact] = []
    marked_starts: set[int] = set()
    in_code = False
    for index, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("```"):
            in_code = not in_code
            continue
        if in_code or ("<!--" not in stripped and "-->" not in stripped):
            continue
        where = f"line {index + 1}"
        fact = FACT_RE.match(stripped)
        if fact:
            try:
                value = ast.literal_eval(fact.group(3))
            except (ValueError, SyntaxError):
                raise PageError(f"{where}: fact value {fact.group(3)!r} is not a literal") \
                    from None
            facts.append(Fact(fact.group(1), fact.group(2), value, fact.group(4), index + 1))
            continue
        marker = MARKER_RE.match(stripped)
        if not marker:
            raise PageError(f"{where}: cannot parse the marker {stripped!r}")
        key = f"{marker.group(1)}: {marker.group(2)}"
        if key in tables:
            raise PageError(f"{where}: the marker {key!r} appears twice")
        tables[key] = _table_at(lines, index + 1, where)
        marked_starts.add(index + 1)
    in_code = False
    for index, line in enumerate(lines):
        if line.strip().startswith("```"):
            in_code = not in_code
        starts_table = line.startswith("|") and (index == 0 or not lines[index - 1].startswith("|"))
        if starts_table and not in_code and index not in marked_starts:
            raise PageError(f"line {index + 1}: a table without a marker")
    prose = "\n".join(line for line in lines if not line.strip().startswith("<!--"))
    return Page(tables, tuple(facts), prose)


# --------------------------------------------------------------------------
# The page: what the tables and facts must say
# --------------------------------------------------------------------------

PLAN_MARKERS = {
    *(f"plan: generic {mode}" for mode in gen.GENERIC_MODES),
    *(f"plan: pipe-gaps {mode}" for mode in ("2_bfd", "3_bftruncate", "4_mutate_recover")),
    "plan: outage-default", "plan: outage-synthetic",
}
TABLE_MARKERS = {"table: glance", "table: steps", "table: workflows",
                 "table: reads-and-writes", "table: glossary"}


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
    raise PageError(f"no plan is named {name!r}")


@functools.cache
def _module(workflow: str):
    return importlib.import_module(f"workflows.{workflow}")


@functools.cache
def _defaults(workflow: str):
    """What a run without flags gets: the workflow's own ``parse_args([])``,
    which makes no cloud call."""
    return _module(workflow).parse_args([])


def _setting(workflow: str, setting: str):
    if setting.isupper():
        return getattr(_module(workflow), setting)
    return functools.reduce(getattr, setting.split("."), _defaults(workflow))


#: The facts the page must state, as (workflow, setting). Each fact marker
#: also carries the value and the words quoted; both are checked.
REQUIRED_FACTS = {
    ("pipe_gaps.mode_equivalence", "backfill_days"),
    ("pipe_gaps.mode_equivalence", "n_hours_before"),
    ("pipe_gaps.mode_equivalence", "tail_days"),
    ("pipe_gaps.outage_recovery", "recovery_buffer_days"),
    ("pipe_segment.segment_vessel_daily", "chunks.text"),
    ("pipe_segment.segment_vessel_daily", "PIPELINE_WINDOW_DAYS"),
    ("pipe_segment.segment_vessel_daily", "compare"),
    ("pipe_segment.ais", "compare"),
    ("port_visits.ais", "compare"),
    ("port_visits.ais", "DEFAULT_SLICES"),
}


@dataclasses.dataclass(frozen=True)
class WorkflowRow:
    """A row of the "How the workflows differ" table."""
    workflows: tuple[str, ...]
    modes_attr: str | None = None              # the constant listing its selectable modes
    gated: tuple[tuple[str, str], ...] = ()     # (mode, the flag that turns it on)
    names_reference: bool = False               # the row names the reference variant


WORKFLOW_ROWS = {
    "`pipe_gaps/mode_equivalence.py`": WorkflowRow(
        ("pipe_gaps.mode_equivalence",), "SELECTABLE_MODES",
        gated=(("4_mutate_recover", "--enable-pipeline-4"),)),
    "`pipe_gaps/outage_recovery.py`": WorkflowRow(("pipe_gaps.outage_recovery",)),
    "`port_visits/ais.py`": WorkflowRow(("port_visits.ais",), "SELECTABLE_MODES"),
    "`pipe_segment/ais.py`": WorkflowRow(("pipe_segment.ais",), "SELECTABLE_MODES",
                                         names_reference=True),
    "`pipe_segment/segment_vessel_daily.py`": WorkflowRow(
        ("pipe_segment.segment_vessel_daily",), "MODES", names_reference=True),
    "`pipe_events/fishing.py`": WorkflowRow(("pipe_events.fishing",), "MODES"),
    "`encounters/ais.py`, `encounters/vms.py`": WorkflowRow(
        ("encounters.ais", "encounters.vms"), "SELECTABLE_MODES"),  # vms.py runs ais.run
}

#: A row of the "Which modes matter" table -> (pipeline package, declared step).
STEP_ROWS = {
    "pipe-segment `segment`, incremental": ("pipe_segment", "segment"),
    "pipe-segment `segment`, full history": ("pipe_segment", "segment"),
    "pipe-gaps `raw-gaps`": ("pipe_gaps", "detect"),
    "port visits step 1, `port-state-transitions`": ("port_visits", "thin_port_messages"),
    "port visits step 2, `port-visits`, full": ("port_visits", "port_visits"),
    "port visits step 2, incremental (PR #184)": ("port_visits", "port_visits[incremental]"),
    "encounters `create_raw_encounters`": ("encounters", "create_raw_encounters"),
    "encounters `merge_encounters`": ("encounters", "merge_encounters"),
    "pipe-events `incremental_events`": ("pipe_events", "incremental_events"),
    "pipe-segment `segment-vessel-daily` (v6)": ("pipe_segment", "segment_vessel_daily"),
}


def declared(step: dit_orchestration.StepOrchestration) -> str:
    """How the page writes a declaration: parallel slices; dependency on the
    previous run, when known; status."""
    dependency = {True: ["depends on the previous run"],
                  False: ["independent of the previous run"], None: []}
    return "; ".join([step.parallel_slices, *dependency[step.depends_on_previous_run],
                      step.status])


def _default_base_modes(args) -> set[str]:
    variants = getattr(args, "variants", None)
    if variants:
        return {variant.mode for variant in variants}
    entries = args.modes.split(",") if isinstance(args.modes, str) else args.modes
    return {re.split(r"[:@]", entry)[0] for entry in entries}


def _check_plans(page: Page) -> list[str]:
    problems = []
    for key in sorted(PLAN_MARKERS & set(page.tables)):
        plan = _plan_named(key.removeprefix("plan: "))
        numbered: dict[int, str] = {}
        elided = False
        for job_cell, days_cell, *_ in page.tables[key].rows:
            if job_cell == "…":
                elided = True
                continue
            digits = re.search(r"\d+", job_cell)
            number = int(digits.group()) if digits else len(plan)  # "oracle" is the last
            if not 1 <= number <= len(plan):
                problems.append(f"{key}: job {job_cell!r} is not in the plan")
                continue
            numbered[number] = days_cell
        expected = {i: gen.span(*plan[i - 1]) for i in numbered}
        if numbered != expected:
            problems.append(f"{key}: days {numbered} where the plan has {expected}")
        if not elided and sorted(numbered) != list(range(1, len(plan) + 1)):
            problems.append(f"{key}: jobs {sorted(numbered)} where the plan has {len(plan)}")
    return problems


def _check_glance(table: Table) -> list[str]:
    plans = {**{f"`{mode}`": gen.generic_plan(mode) for mode in gen.GENERIC_MODES},
             "`4_mutate_recover`": gen.pipe_gaps_plan("4_mutate_recover"),
             "outage recovery": gen.outage_plan(synthetic=False)}
    rows = {row[0]: row for row in table.rows}
    problems = []
    if set(rows) != set(plans):
        problems.append(f"glance: rows {sorted(rows)} where expected {sorted(plans)}")
    for mode, plan in plans.items():
        jobs = re.match(r"\d+", rows.get(mode, ("", ""))[1])
        if not jobs or int(jobs.group()) != len(plan):
            problems.append(f"glance: {mode} should say {len(plan)} jobs")
    return problems


def _check_reads_and_writes(table: Table) -> list[str]:
    titles = [row.title for row in gen.STEP_ROWS]
    firsts = [row[0].replace("`", "") for row in table.rows]
    if len(firsts) != len(titles) or not all(
            first.startswith(title) for first, title in zip(firsts, titles, strict=False)):
        return [f"reads-and-writes: rows {firsts} where the figure has {titles}"]
    return []


def _check_steps(table: Table) -> list[str]:
    problems = []
    rows = {row[0]: row for row in table.rows}
    if set(rows) != set(STEP_ROWS):
        problems.append(f"steps: rows {sorted(rows)} where the test knows {sorted(STEP_ROWS)}")
    for name, (package, step_name) in STEP_ROWS.items():
        if name not in rows:
            continue
        steps = importlib.import_module(f"workflows.{package}.orchestration").ORCHESTRATION.steps
        step = next(s for s in steps if s.step == step_name)
        if rows[name][-1] != declared(step):
            problems.append(f"steps: {name} says {rows[name][-1]!r}; "
                            f"orchestration.py declares {declared(step)!r}")
    return problems


def _check_workflows(table: Table) -> list[str]:
    problems = []
    rows = {row[0]: row for row in table.rows}
    if set(rows) != set(WORKFLOW_ROWS):
        problems.append(f"workflows: rows {sorted(rows)} where the test knows "
                        f"{sorted(WORKFLOW_ROWS)}")
    for name, spec in WORKFLOW_ROWS.items():
        if name not in rows:
            continue
        _, _, modes_cell, tail_cell, _, compared = rows[name]
        for workflow in spec.workflows:
            args = _defaults(workflow)
            tail = getattr(args, "tail_days", None)
            expected_tail = f"{tail} days" if tail is not None else "none"
            if tail_cell != expected_tail:
                problems.append(f"workflows: {name} default tail {tail_cell!r}; "
                                f"{workflow} gives {expected_tail!r}")
            compare = getattr(args, "compare", None)
            if compare is not None:
                if compare != dit_workflow.COMPARE_REFERENCE or "reference" not in compared \
                        or "every pair" not in compared:
                    problems.append(f"workflows: {name} compares {compare!r} by default")
            elif spec.modes_attr:
                # The first workflow of a row runs the comparison
                # (encounters/vms.py runs encounters/ais.py's).
                runner = _module(spec.workflows[0])
                pairs = "itertools.combinations(" in inspect.getsource(runner)
                if not pairs or "every pair" not in compared or "reference" in compared:
                    problems.append(f"workflows: {name} should compare every pair")
            elif "oracle" not in compared:
                problems.append(f"workflows: {name} should compare with the oracle")
            if spec.modes_attr:
                selectable = getattr(_module(spec.workflows[0]), spec.modes_attr)
                opt_in = [m for m in selectable if m not in _default_base_modes(args)]
                missing = [m for m in selectable if f"`{m}`" not in modes_cell]
                if missing or bool(opt_in) != ("opt-in" in modes_cell):
                    problems.append(f"workflows: {name} modes {modes_cell!r}; selectable "
                                    f"{list(selectable)}, opt-in {opt_in}")
            for mode, flag in spec.gated:
                if f"`{mode}`" not in modes_cell or flag not in modes_cell:
                    problems.append(f"workflows: {name} should name {mode} with {flag}")
            if spec.names_reference and f"`{args.variants[0].label}`" not in compared:
                problems.append(f"workflows: {name} should name the reference "
                                f"{args.variants[0].label}")
    return problems


def _check_facts(page: Page) -> list[str]:
    problems = []
    for fact in page.facts:
        try:
            actual = _setting(fact.workflow, fact.setting)
        except (ImportError, AttributeError) as exc:
            problems.append(f"line {fact.line}: {fact.workflow} {fact.setting}: {exc}")
            continue
        if actual != fact.value:
            problems.append(f"line {fact.line}: {fact.workflow} {fact.setting} is {actual!r}, "
                            f"the page says {fact.value!r}")
        if fact.quote not in page.prose:
            problems.append(f"line {fact.line}: the page does not say {fact.quote!r}")
    present = {(fact.workflow, fact.setting) for fact in page.facts}
    problems += [f"no fact marker for {workflow} {setting}"
                 for workflow, setting in sorted(REQUIRED_FACTS - present)]
    return problems


def verify_page(text: str) -> None:
    """``PageError`` listing every disagreement between the page and the code."""
    page = parse_page(text)
    if set(page.tables) != PLAN_MARKERS | TABLE_MARKERS:
        raise PageError(f"markers {sorted(page.tables)} where the test expects "
                        f"{sorted(PLAN_MARKERS | TABLE_MARKERS)}")
    problems = [
        *_check_plans(page),
        *_check_glance(page.tables["table: glance"]),
        *_check_reads_and_writes(page.tables["table: reads-and-writes"]),
        *_check_steps(page.tables["table: steps"]),
        *_check_workflows(page.tables["table: workflows"]),
        *_check_facts(page),
    ]
    if problems:
        raise PageError("\n".join(problems))


def test_the_page_agrees_with_the_code():
    verify_page(PAGE.read_text())


def test_the_page_has_every_marker_and_fact():
    page = parse_page(PAGE.read_text())
    assert set(page.tables) == PLAN_MARKERS | TABLE_MARKERS
    assert REQUIRED_FACTS <= {(fact.workflow, fact.setting) for fact in page.facts}


# --------------------------------------------------------------------------
# The checks fail loudly: mangled copies of the page
# --------------------------------------------------------------------------

def _replace(old: str, new: str) -> Callable[[str], str]:
    def mangle(text: str) -> str:
        assert old in text, f"the page no longer holds {old!r}; update this test"
        return text.replace(old, new, 1)
    return mangle


MANGLED = {
    "a plan marker removed": _replace("<!-- plan: generic 2_bfd -->\n", ""),
    "a table marker removed": _replace("<!-- table: glossary -->\n", ""),
    "a plan marker renamed": _replace("<!-- plan: generic 2_bfd -->",
                                      "<!-- plan: generic 2_bfdx -->"),
    "a table marker renamed": _replace("<!-- table: steps -->", "<!-- table: step -->"),
    "an unparsable marker": _replace("<!-- plan: generic 2_bfd -->",
                                     "<!-- plan generic 2_bfd -->"),
    "an unparsable fact": _replace("<!-- fact: pipe_gaps.mode_equivalence tail_days = 4 |",
                                   "<!-- fact: pipe_gaps.mode_equivalence tail_days 4 |"),
    "a marker not directly followed by its table": _replace(
        "<!-- plan: generic 2_bfd -->\n", "<!-- plan: generic 2_bfd -->\n\n"),
    "a marker twice": _replace("<!-- plan: generic 1_bf -->\n",
                               "<!-- plan: generic 1_bf -->\n| a |\n|---|\n| b |\n\n"
                               "<!-- plan: generic 1_bf -->\n"),
    "a row with a cell missing": _replace(
        "| 2 | D8 | the input of D8; the state of D7, from job 1 |",
        "| 2 | D8 the input of D8; the state of D7, from job 1 |"),
    "a broken separator": _replace("<!-- table: glossary -->\n| Term | Meaning |\n|---|---|",
                                   "<!-- table: glossary -->\n| Term | Meaning |\n| - | - |"),
    "a wrong day in a worked example": _replace(
        "| 3 | D9 | the input of D9; the state of D8, from job 2 | deletes D9 (still empty)",
        "| 3 | D8 | the input of D9; the state of D8, from job 2 | deletes D9 (still empty)"),
    "a wrong job count at a glance": _replace("| `2_bfd` | 4: ", "| `2_bfd` | 5: "),
    "a fact value that differs from the code": _replace(
        "pipe_gaps.mode_equivalence backfill_days = 4 |",
        "pipe_gaps.mode_equivalence backfill_days = 5 |"),
    "a quoted default changed in the prose": _replace(
        "It covers `--backfill-days` days (default 4) that end",
        "It covers `--backfill-days` days (default 5) that end"),
    "a required fact removed": _replace(
        "<!-- fact: pipe_gaps.outage_recovery recovery_buffer_days = 0 | With "
        "`--recovery-buffer-days 0`, the default -->\n", ""),
    "a declaration that differs from orchestration.py": _replace(
        "| allowed; independent of the previous run; claimed |\n| port visits step 2",
        "| forbidden; depends on the previous run; claimed |\n| port visits step 2"),
    "a steps row the test does not know": _replace("| pipe-gaps `raw-gaps` | open gaps, read",
                                                   "| pipe-gaps `gaps` | open gaps, read"),
    "a default tail that differs from the code": _replace(
        "`4_mutate_recover` with `--enable-pipeline-4` | 4 days |",
        "`4_mutate_recover` with `--enable-pipeline-4` | 3 days |"),
    "an opt-in mode not called opt-in": _replace("`6_parallel` and `7_bfdrerun` opt-in;",
                                                 "`6_parallel` and `7_bfdrerun`;"),
    "a reference workflow said to compare every pair only": _replace(
        "reference (`1_bf@base`) or every pair", "every pair"),
    "a wrong reference": _replace("reference (`1_bf:full-history` by default)",
                                  "reference (`1_bf` by default)"),
    "a reads-and-writes row out of order": _replace("| Full rebuild |", "| Rebuild |"),
}


@pytest.mark.parametrize("name", sorted(MANGLED))
def test_a_mangled_page_fails(name):
    with pytest.raises(PageError):
        verify_page(MANGLED[name](PAGE.read_text()))
