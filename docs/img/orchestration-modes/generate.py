"""Generate the figures of ``docs/orchestration-modes.md``.

Run from anywhere; it writes the SVG files next to itself::

    python docs/img/orchestration-modes/generate.py          # write the files
    python docs/img/orchestration-modes/generate.py --check  # exit 1 if a file differs

Standard library only, plus ``dit.slices`` (pure date arithmetic, also
standard library only). The output is deterministic: the same code writes the
same bytes. ``tests/test_orchestration_mode_figures.py`` checks two things:
that the committed SVG files equal what this module writes, and that every
plan drawn here equals the plan the workflows compute themselves
(``mode_slices``, ``plan_slices``, ``mode_windows``, the ``execute_*``
functions). So a change to a workflow's modes fails the tests until the
figures are regenerated and the page is checked.

Every figure uses one window of ten days, D1 to D10, and a tail of three
days. Each figure is written twice, for GitHub's light and dark themes; the
page shows the right one with ``<picture>`` and ``prefers-color-scheme``.
"""
from __future__ import annotations

import argparse
import dataclasses
import functools
import sys
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from xml.sax.saxutils import escape

HERE = Path(__file__).resolve().parent
_SRC = str(HERE.parents[2] / "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

from dit import slices as dit_slices  # noqa: E402  (after the path is set)

# --------------------------------------------------------------------------
# The example window
# --------------------------------------------------------------------------

#: The calendar day called D1. Only the day count matters: no figure cuts by
#: calendar week or month.
ANCHOR = date(2026, 1, 1)
WINDOW_DAYS = 10
TAIL_DAYS = 3
#: ``--slices`` of 6_parallel and ``--chunks`` of 8_chunks in the figures.
CHUNK_SPEC = "4d"
#: pipe-gaps' ``--backfill-days`` in the figures (its default).
PIPE_GAPS_BACKFILL_DAYS = 4


def day(n: int) -> date:
    """The calendar date of day ``n`` (D1 is ``ANCHOR``)."""
    return ANCHOR + timedelta(days=n - 1)


def day_number(d: date) -> int:
    """The inverse of :func:`day`."""
    return (d - ANCHOR).days + 1


def span(first: int, last: int) -> str:
    """``D8`` or ``D1–D7``."""
    return f"D{first}" if first == last else f"D{first}–D{last}"


Plan = tuple[tuple[int, int], ...]  # (first, last) day numbers per job, both included


def _numbers(slices: Sequence[tuple[date, date]]) -> Plan:
    return tuple((day_number(first), day_number(last)) for first, last in slices)


# --------------------------------------------------------------------------
# Plans: the jobs of each mode over D1..D10
# --------------------------------------------------------------------------
# These mirror the workflows' own planners. The tests compare them with
# port_visits/ais.py (mode_slices), pipe_segment/ais.py and
# segment_vessel_daily.py (plan_slices), encounters/ais.py (mode_slices),
# pipe_events/fishing.py (execute_*), pipe_gaps/mode_equivalence.py
# (mode_windows) and pipe_gaps/outage_recovery.py (execute_outage_*).

GENERIC_MODES = ("1_bf", "2_bfd", "3_bftruncate", "7_bfdrerun", "4_daily", "8_chunks", "6_parallel")


def generic_plan(mode: str) -> Plan:
    """The jobs of ``mode`` as port visits, pipe-segment, encounters,
    pipe-events and segment-vessel-daily cut them: inclusive days, one day
    per daily job."""
    start, end = day(1), day(WINDOW_DAYS)
    tail = dit_slices.by_day(end - timedelta(days=TAIL_DAYS - 1), end)
    backfill_to_tail = (start, end - timedelta(days=TAIL_DAYS))
    chunks = dit_slices.plan(dit_slices.parse_spec(CHUNK_SPEC), start, end)
    plans = {
        "1_bf": ((start, end),),
        "2_bfd": (backfill_to_tail, *tail),
        "3_bftruncate": ((start, end), *tail),
        "7_bfdrerun": (backfill_to_tail, *tail, *tail),
        "4_daily": dit_slices.by_day(start, end),
        "8_chunks": chunks,
        "6_parallel": chunks,
    }
    return _numbers(plans[mode])


def pipe_gaps_plan(mode: str, *, backfill_days: int = PIPE_GAPS_BACKFILL_DAYS) -> Plan:
    """The jobs of ``mode`` in ``pipe_gaps/mode_equivalence.py``, as days.

    The workflow passes half-open windows ``[start, end)``; the days a job
    covers are ``start`` to ``end - 1``. A daily job ends on its new day and
    reaches back ``backfill_days`` days."""
    end_excl = WINDOW_DAYS + 1
    mid = end_excl - TAIL_DAYS
    daily = tuple(
        (day_end - backfill_days, day_end - 1) for day_end in range(mid + 1, end_excl + 1)
    )
    plans = {
        "1_bf": ((1, WINDOW_DAYS),),
        "2_bfd": ((1, mid - 1), *daily),
        "3_bftruncate": ((1, WINDOW_DAYS), *daily),
        "4_mutate_recover": ((1, mid - 1), *daily, *daily),
    }
    return plans[mode]


#: ``outage_recovery.cohort_stage_dates`` over D1..D10: start, end of stage 1,
#: first and last outage day, end.
OUTAGE_DATES = (1, WINDOW_DAYS - 3, WINDOW_DAYS - 2, WINDOW_DAYS - 2, WINDOW_DAYS)


def outage_plan(*, synthetic: bool, recovery_buffer_days: int = 0) -> Plan:
    """Stages 1 to 3 of ``pipe_gaps/outage_recovery.py`` (inclusive days)."""
    start, backfill_end, outage_start, outage_end, end = OUTAGE_DATES
    stage2_start = outage_start - 1 if synthetic else outage_end + 1
    return ((start, backfill_end), (stage2_start, end), (outage_start - recovery_buffer_days, end))


def oracle_plan() -> Plan:
    start, *_, end = OUTAGE_DATES
    return ((start, end),)


# --------------------------------------------------------------------------
# Themes
# --------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Theme:
    name: str
    bg: str
    border: str
    ink: str
    ink2: str
    grid: str
    band: str
    first: str
    again: str
    again_ink: str
    partial: str
    partial_ink: str


#: Categorical slots 1 to 3 of the dataviz reference palette (blue, orange,
#: aqua), validated for both surfaces with its validator (all pairs: CVD
#: Delta E >= 12.6, normal vision >= 19.4). Orange and aqua are below 3:1 on
#: white, so every mark also has a pattern and a text label, and the page
#: has the same information in tables.
THEMES = (
    Theme(
        name="light", bg="#ffffff", border="#d0d7de", ink="#191919", ink2="#666666",
        grid="#e7e7e7", band="#efefef", first="#257de0", again="#f47230",
        again_ink="#a8460f", partial="#00b894", partial_ink="#006b55",
    ),
    Theme(
        name="dark", bg="#0d1117", border="#3d444d", ink="#efefef", ink2="#9c9c9c",
        grid="#262c36", band="#1d2430", first="#338ced", again="#e76624",
        again_ink="#8a3608", partial="#00a888", partial_ink="#00574a",
    ),
)

FONT = "system-ui, -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif"

# --------------------------------------------------------------------------
# Small SVG helpers
# --------------------------------------------------------------------------


def n(value: float) -> str:
    """A coordinate: an integer, or one decimal."""
    text = f"{value:.1f}"
    return text[:-2] if text.endswith(".0") else text


#: Text sizes. Every figure is WIDTH (880) px wide; GitHub scales it to the
#: README column, about 776 px on a laptop, so 14 px text shows at about
#: 12.3 px there. No text is smaller than LABEL.
LABEL = 14
HEADING = 15
TITLE = 16


def text(x: float, y: float, content: str, *, fill: str, size: int = LABEL, weight: str = "normal",
         anchor: str = "start") -> str:
    attrs = f'x="{n(x)}" y="{n(y)}" fill="{fill}" font-size="{size}"'
    if weight != "normal":
        attrs += f' font-weight="{weight}"'
    if anchor != "start":
        attrs += f' text-anchor="{anchor}"'
    return f"<text {attrs}>{escape(content)}</text>"


def rect(x: float, y: float, w: float, h: float, *, fill: str, rx: float = 0,
         extra: str = "") -> str:
    radius = f' rx="{n(rx)}"' if rx else ""
    tail = f" {extra}" if extra else ""
    return (f'<rect x="{n(x)}" y="{n(y)}" width="{n(w)}" height="{n(h)}"{radius} '
            f'fill="{fill}"{tail}/>')


def line(x1: float, y1: float, x2: float, y2: float, *, stroke: str, width: float = 1,
         extra: str = "") -> str:
    tail = f" {extra}" if extra else ""
    return (f'<line x1="{n(x1)}" y1="{n(y1)}" x2="{n(x2)}" y2="{n(y2)}" stroke="{stroke}" '
            f'stroke-width="{n(width)}"{tail}/>')


def defs(theme: Theme) -> str:
    """Patterns and arrowheads every figure may use."""
    return "".join((
        "<defs>",
        '<pattern id="again" patternUnits="userSpaceOnUse" width="6" height="6" '
        'patternTransform="rotate(45)">',
        rect(0, 0, 6, 6, fill=theme.again),
        line(1.5, 0, 1.5, 6, stroke=theme.again_ink, width=2.5),
        "</pattern>",
        '<pattern id="partial" patternUnits="userSpaceOnUse" width="6" height="6" '
        'patternTransform="rotate(-45)">',
        rect(0, 0, 6, 6, fill=theme.partial),
        line(1.5, 0, 1.5, 6, stroke=theme.partial_ink, width=2.5),
        "</pattern>",
        '<marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" '
        'orient="auto-start-reverse">',
        f'<path d="M0,0 L8,4 L0,8 z" fill="{theme.ink2}"/>',
        "</marker>",
        "</defs>",
    ))


FILLS = {"first": "{first}", "again": "url(#again)", "partial": "url(#partial)"}


def fill_of(style: str, theme: Theme) -> str:
    return FILLS[style].format(first=theme.first)


def svg_document(width: int, height: int, title: str, desc: str, body: Sequence[str],
                 theme: Theme) -> str:
    """A complete SVG: own background, title and description for screen readers."""
    head = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img" aria-labelledby="title desc" '
        f'font-family="{FONT}">'
    )
    return "\n".join((
        head,
        f'<title id="title">{escape(title)}</title>',
        f'<desc id="desc">{escape(desc)}</desc>',
        defs(theme),
        rect(0.5, 0.5, width - 1, height - 1, fill=theme.bg, rx=6,
             extra=f'stroke="{theme.border}"'),
        *body,
        "</svg>",
        "",
    ))


# --------------------------------------------------------------------------
# Timeline figures: a grid of days, one row per job
# --------------------------------------------------------------------------

WIDTH = 880
PAD = 16
LEFT = 216          # the column of panel titles and job labels
DAY_W = 42
GRID_X = PAD + LEFT
GRID_RIGHT = GRID_X + DAY_W * WINDOW_DAYS
NOTE_X = GRID_RIGHT + 12


def day_left(d: int) -> float:
    return GRID_X + (d - 1) * DAY_W


def day_center(d: int) -> float:
    return day_left(d) + DAY_W / 2


@dataclasses.dataclass(frozen=True)
class Job:
    first: int
    last: int
    kind: str                 # "backfill", "daily", "rerun", "chunk", "slice", "stage", ...
    label: str = ""           # left of the bar; default "job <n>"
    note: str = ""            # right of the bar; default "<days> · <kind>"
    style: str = ""           # force a fill ("partial"); default: computed


@dataclasses.dataclass(frozen=True)
class Panel:
    title: str
    subtitle: tuple[str, ...]
    jobs: tuple[Job, ...]
    at_once: bool = False      # every job of the panel is submitted at once, in one row
    handover: bool = False     # draw what a job reads from the day before
    after_rerun: str = ""      # "" | "stale" | "deleted": what a job leaves after its days
    band: tuple[int, ...] = ()  # days shaded across the panel (an outage)
    band_label: str = ""
    group_notes: bool = False  # one note per run of jobs of the same kind


@dataclasses.dataclass(frozen=True)
class Cells:
    """What one job does to each day, computed from the jobs before it."""
    styles: tuple[tuple[int, str], ...]   # (day, "first" | "again" | "partial")
    after: tuple[int, ...]                # days marked stale or deleted
    source: int | None                    # index of the job it hands over from


def _job_cells(jobs: Sequence[Job], after_rerun: str) -> tuple[Cells, ...]:
    """Fold over the jobs in run order: a day an earlier job processed is
    written *again*; after a job, the days it leaves stale (a step that
    carries state) or the days missing from the table (pipe-gaps' delete has
    no upper bound, so a job deletes the days after its own until a later
    job writes them again)."""

    def step(acc, indexed_job):
        processed, present, out = acc
        index, job = indexed_job
        days = frozenset(range(job.first, job.last + 1))
        styles = tuple(
            (d, job.style or ("again" if d in processed else "first")) for d in sorted(days)
        )
        if after_rerun == "deleted":
            removed = frozenset(d for d in present if d >= job.first)
            present_next = (present - removed) | days
            after = tuple(sorted((processed | days) - present_next))
        elif after_rerun == "stale":
            after = tuple(sorted(d for d in present if d > job.last))
            present_next = present | days
        else:
            after = ()
            present_next = present | days
        before = job.first - 1
        writers = [j for j, earlier in enumerate(jobs[:index])
                   if earlier.first <= before <= earlier.last]
        source = writers[-1] if writers else None
        return processed | days, present_next, out + (Cells(styles, after, source),)

    return functools.reduce(step, enumerate(jobs), (frozenset(), frozenset(), ()))[2]


def _runs(styles: Sequence[tuple[int, str]]) -> list[tuple[int, int, str]]:
    """Consecutive days of one style as (first, last, style)."""
    def merge(acc, item):
        d, style = item
        if acc and acc[-1][2] == style and acc[-1][1] == d - 1:
            return acc[:-1] + [(acc[-1][0], d, style)]
        return acc + [(d, d, style)]
    return functools.reduce(merge, styles, [])


def bar(first: int, last: int, style: str, *, y: float, h: float, theme: Theme) -> str:
    """One run of days, inset by 1px on each side: a 2px surface gap between
    touching marks."""
    x = day_left(first) + 1
    w = (last - first + 1) * DAY_W - 2
    return rect(x, y, w, h, fill=fill_of(style, theme), rx=3)


def stale_cell(d: int, *, y: float, h: float, theme: Theme) -> str:
    return rect(day_left(d) + 1.5, y + 0.5, DAY_W - 3, h - 1, fill="none", rx=3,
                extra=f'stroke="{theme.ink2}" stroke-width="1.25" stroke-dasharray="3 2"')


def deleted_cell(d: int, *, y: float, h: float, theme: Theme) -> str:
    x1, x2 = day_left(d) + 1.5, day_left(d) + DAY_W - 1.5
    y1, y2 = y + 0.5, y + h - 0.5
    cx, cy, r = (x1 + x2) / 2, (y1 + y2) / 2, min(h / 2 - 2, 5)
    return "".join((
        rect(x1, y1, x2 - x1, y2 - y1, fill="none", rx=3,
             extra=f'stroke="{theme.ink2}" stroke-width="1.25"'),
        line(cx - r, cy - r, cx + r, cy + r, stroke=theme.ink2, width=1.25),
        line(cx - r, cy + r, cx + r, cy - r, stroke=theme.ink2, width=1.25),
    ))


def no_handover_mark(x: float, cy: float, theme: Theme) -> str:
    r = 6
    return "".join((
        f'<circle cx="{n(x)}" cy="{n(cy)}" r="{r}" fill="{theme.bg}" stroke="{theme.ink2}" '
        f'stroke-width="1.25"/>',
        line(x - 2.5, cy - 2.5, x + 2.5, cy + 2.5, stroke=theme.ink2, width=1.25),
        line(x - 2.5, cy + 2.5, x + 2.5, cy - 2.5, stroke=theme.ink2, width=1.25),
    ))


def handover_path(src_day: int, src_bottom: float, dst_first: int, dst_cy: float,
                  theme: Theme) -> str:
    """An elbow from the day before (in the row of the job that wrote it)
    into the left end of the job that reads it."""
    x = day_center(src_day)
    end = day_left(dst_first) - 1
    return (f'<path d="M{n(x)},{n(src_bottom + 1)} V{n(dst_cy)} H{n(end)}" fill="none" '
            f'stroke="{theme.ink2}" stroke-width="1.25" marker-end="url(#arrow)"/>')


@dataclasses.dataclass(frozen=True)
class Layout:
    pitch: int
    bar_h: int
    pad: int          # space above the first row and below the last row of a panel
    job_labels: bool  # "job 1" left of each row


COMPACT = Layout(pitch=18, bar_h=12, pad=6, job_labels=False)
DETAILED = Layout(pitch=26, bar_h=14, pad=8, job_labels=True)

TEXT_LINE = 17      # line height of panel titles and subtitles


def _default_note(job: Job) -> str:
    return job.note or f"{span(job.first, job.last)} · {job.kind}"


def _group_notes(jobs: Sequence[Job]) -> list[str]:
    """One note per run of jobs of the same kind, on its first row."""
    def count(kind: str, k: int) -> str:
        plural = {"daily": "daily jobs", "rerun": "reruns", "chunk": "chunks", "slice": "slices",
                  "backfill": "backfills"}
        return f"{k} {plural.get(kind, kind)}" if k > 1 else f"1 {kind}"

    def runs(acc, job):
        if acc and acc[-1][0] == job.kind:
            return acc[:-1] + [(job.kind, acc[-1][1] + 1)]
        return acc + [(job.kind, 1)]

    notes: list[str] = []
    for kind, k in functools.reduce(runs, jobs, []):
        explicit = next((j.note for j in jobs if j.kind == kind and j.note), "")
        notes += [explicit or count(kind, k)] + [""] * (k - 1)
    return notes


def panel_height(panel: Panel, layout: Layout) -> int:
    rows = 1 if panel.at_once else len(panel.jobs)
    text_h = TEXT_LINE * (1 + len(panel.subtitle))
    extra = (8 if panel.at_once else 0) + (12 if panel.band_label else 0)
    return max(rows * layout.pitch, text_h) + 2 * layout.pad + extra


def render_panel(panel: Panel, top: float, layout: Layout, theme: Theme) -> list[str]:
    """The marks of one panel, whose top edge is at ``top``."""
    out: list[str] = []
    height = panel_height(panel, layout)
    if panel.band:
        x = day_left(min(panel.band))
        w = DAY_W * (max(panel.band) - min(panel.band) + 1)
        out.append(rect(x, top + 1, w, height - 2, fill=theme.band))
    # Titles.
    out.append(text(PAD, top + layout.pad + 12, panel.title, fill=theme.ink, size=HEADING,
                    weight="bold"))
    out += [text(PAD, top + layout.pad + 12 + TEXT_LINE * (i + 1), sub, fill=theme.ink2)
            for i, sub in enumerate(panel.subtitle)]
    first_row = top + layout.pad + (8 if panel.at_once else 0)
    cells = _job_cells(panel.jobs, panel.after_rerun)
    notes = (_group_notes(panel.jobs) if panel.group_notes
             else [_default_note(j) for j in panel.jobs])
    inset = (layout.pitch - layout.bar_h) / 2

    def row_top(i: int) -> float:
        return first_row + (0 if panel.at_once else i * layout.pitch) + inset

    for i, (job, cell) in enumerate(zip(panel.jobs, cells, strict=True)):
        y = row_top(i)
        out += [bar(a, b, style, y=y, h=layout.bar_h, theme=theme)
                for a, b, style in _runs(cell.styles)]
        mark = stale_cell if panel.after_rerun == "stale" else deleted_cell
        out += [mark(d, y=y, h=layout.bar_h, theme=theme) for d in cell.after]
        if not panel.at_once:
            if layout.job_labels:
                out.append(text(GRID_X - 8, y + layout.bar_h - 2, job.label or f"job {i + 1}",
                                fill=theme.ink2, anchor="end"))
            if notes[i]:
                out.append(text(NOTE_X, y + layout.bar_h - 2, notes[i], fill=theme.ink2))
        if panel.handover and cell.source is not None and not panel.at_once:
            src_bottom = row_top(cell.source) + layout.bar_h
            out.append(handover_path(job.first - 1, src_bottom, job.first,
                                     y + layout.bar_h / 2, theme))
    if panel.at_once:
        y = row_top(0)
        x1, x2 = day_left(panel.jobs[0].first) + 1, day_left(panel.jobs[-1].last + 1) - 1
        out.append(f'<path d="M{n(x1)},{n(y - 1)} V{n(y - 6)} H{n(x2)} V{n(y - 1)}" fill="none" '
                   f'stroke="{theme.ink2}" stroke-width="1.25"/>')
        if layout.job_labels:
            out.append(text(GRID_X - 8, y + layout.bar_h - 2,
                            f"jobs 1–{len(panel.jobs)}", fill=theme.ink2, anchor="end"))
        out.append(text(NOTE_X, y + layout.bar_h - 2, f"{len(panel.jobs)} slices at once",
                        fill=theme.ink2))
        if panel.handover:
            out += [no_handover_mark(day_left(job.first), y + layout.bar_h / 2, theme)
                    for job in panel.jobs[1:]]
    if panel.band_label:
        out.append(text(day_center(min(panel.band)) if len(panel.band) == 1 else
                        (day_left(min(panel.band)) + day_left(max(panel.band) + 1)) / 2,
                        top + height - 5, panel.band_label, fill=theme.ink2,
                        anchor="middle"))
    return out


@dataclasses.dataclass(frozen=True)
class LegendItem:
    key: str      # "first", "again", "partial", "stale", "deleted", "handover", "no-handover",
                  # "at-once", "band", "read-input", "read-own", "state", "delete-on"
    label: str


def legend_swatch(key: str, x: float, y: float, theme: Theme) -> str:
    """An 18 x 12 swatch whose top-left corner is (x, y)."""
    if key in ("first", "again", "partial"):
        return rect(x, y, 18, 12, fill=fill_of(key, theme), rx=3)
    if key == "stale":
        return rect(x + 0.5, y + 0.5, 17, 11, fill="none", rx=3,
                    extra=f'stroke="{theme.ink2}" stroke-width="1.25" stroke-dasharray="3 2"')
    if key == "deleted":
        return "".join((
            rect(x + 0.5, y + 0.5, 17, 11, fill="none", rx=3,
                 extra=f'stroke="{theme.ink2}" stroke-width="1.25"'),
            line(x + 5, y + 2.5, x + 13, y + 9.5, stroke=theme.ink2, width=1.25),
            line(x + 5, y + 9.5, x + 13, y + 2.5, stroke=theme.ink2, width=1.25),
        ))
    if key == "handover":
        return (f'<path d="M{n(x + 3)},{n(y)} V{n(y + 8)} H{n(x + 17)}" fill="none" '
                f'stroke="{theme.ink2}" stroke-width="1.25" marker-end="url(#arrow)"/>')
    if key == "no-handover":
        return no_handover_mark(x + 9, y + 6, theme)
    if key == "at-once":
        return (f'<path d="M{n(x + 1)},{n(y + 9)} V{n(y + 3)} H{n(x + 17)} V{n(y + 9)}" '
                f'fill="none" stroke="{theme.ink2}" stroke-width="1.25"/>')
    if key == "band":
        return rect(x, y - 2, 18, 16, fill=theme.band, extra=f'stroke="{theme.grid}"')
    if key == "read-input":
        return line(x + 1, y + 6, x + 17, y + 6, stroke=theme.ink2, width=2.5,
                    extra='stroke-linecap="round"')
    if key == "read-own":
        return line(x + 1, y + 6, x + 17, y + 6, stroke=theme.ink2, width=2.5,
                    extra='stroke-linecap="round" stroke-dasharray="0.1 4.5"')
    if key == "state":
        return diamond(x + 9, y + 6, theme)
    if key == "delete-on":
        return line(x, y + 6, x + 16, y + 6, stroke=theme.ink2, width=1.5,
                    extra='stroke-dasharray="4 3" marker-end="url(#arrow)"')
    raise ValueError(f"unknown legend key {key!r}")


def diamond(cx: float, cy: float, theme: Theme) -> str:
    r = 6
    return (f'<path d="M{n(cx)},{n(cy - r)} L{n(cx + r)},{n(cy)} L{n(cx)},{n(cy + r)} '
            f'L{n(cx - r)},{n(cy)} z" fill="{theme.ink2}" stroke="{theme.bg}" stroke-width="1.5"/>')


#: Rough width of one character of LABEL-sized system-ui text, for laying out
#: the legend. Checked by rendering the figures and looking at them.
CHAR_W = 7.6


def render_legend(items: Sequence[LegendItem], top: float, theme: Theme) -> tuple[list[str], float]:
    """Legend items laid out left to right, wrapping at the figure's width.
    Returns the marks and the height used."""
    def place(acc, item):
        marks, x, y = acc
        width = 18 + 6 + len(item.label) * CHAR_W + 20
        if x + width > WIDTH - PAD and x > PAD:
            x, y = PAD, y + 24
        marks = marks + [legend_swatch(item.key, x, y, theme),
                         text(x + 24, y + 11, item.label, fill=theme.ink2)]
        return marks, x + width, y

    marks, _, last_y = functools.reduce(place, items, ([], PAD, top))
    return marks, last_y - top + 24


#: The line under every timeline figure's title.
TIMELINE_SUBTITLE = (
    "Each row is one job, in run order from top to bottom; a bar spans the days it processes."
)


@dataclasses.dataclass(frozen=True)
class TimelineFigure:
    name: str
    title: str
    panels: tuple[Panel, ...]
    legend: tuple[LegendItem, ...]
    layout: Layout
    axis_at_bottom: bool = False
    subtitle: str = TIMELINE_SUBTITLE


def describe_panel(panel: Panel) -> str:
    """The panel in words, for the SVG description."""
    cells = _job_cells(panel.jobs, panel.after_rerun)

    def job_words(i: int, job: Job, cell: Cells) -> str:
        again = [d for d, style in cell.styles if style == "again"]
        words = f"job {i + 1} {span(job.first, job.last)} ({job.kind}"
        if again:
            words += f", {span(min(again), max(again))} written again"
        if cell.after and panel.after_rerun:
            word = ("built on the old version of a day this job rewrote"
                    if panel.after_rerun == "stale" else "missing from the table after this job")
            words += f"; {span(min(cell.after), max(cell.after))} {word}"
        return words + ")"

    jobs = "; ".join(job_words(i, j, c)
                     for i, (j, c) in enumerate(zip(panel.jobs, cells, strict=True)))
    when = " All jobs are submitted at once." if panel.at_once else ""
    return f"{panel.title}: {jobs}.{when}"


def render_timeline(figure: TimelineFigure, theme: Theme) -> str:
    layout = figure.layout
    title_y = PAD + 15
    axis_y = title_y + 47
    grid_top = axis_y + 8
    tops = list(functools.reduce(
        lambda acc, p: acc + [acc[-1] + panel_height(p, layout)], figure.panels, [grid_top]))
    grid_bottom = tops[-1]
    bottom_axis = 18 if figure.axis_at_bottom else 0
    legend_top = grid_bottom + bottom_axis + 16
    legend_marks, legend_h = render_legend(figure.legend, legend_top, theme)
    height = int(legend_top + legend_h + PAD - 6)

    def axis(y: float) -> list[str]:
        return [text(day_center(d), y, f"D{d}", fill=theme.ink2, anchor="middle")
                for d in range(1, WINDOW_DAYS + 1)]

    body: list[str] = [text(PAD, title_y, figure.title, fill=theme.ink, size=TITLE, weight="bold"),
                       text(PAD, title_y + 19, figure.subtitle, fill=theme.ink2)]
    body += axis(axis_y)
    body += [line(day_left(d), grid_top, day_left(d), grid_bottom, stroke=theme.grid)
             for d in range(1, WINDOW_DAYS + 2)]
    body += [line(PAD, top, WIDTH - PAD, top, stroke=theme.grid) for top in tops]
    for panel, top in zip(figure.panels, tops[:-1], strict=True):
        body += render_panel(panel, top, layout, theme)
    if figure.axis_at_bottom:
        body += axis(grid_bottom + 15)
    body += legend_marks
    desc = (f"{figure.title}. Days D1 to D10 run left to right. {figure.subtitle} "
            + " ".join(describe_panel(p) for p in figure.panels))
    return svg_document(WIDTH, height, figure.title, desc, body, theme)


# --------------------------------------------------------------------------
# The figures
# --------------------------------------------------------------------------

def _jobs(plan: Plan, kinds: Sequence[str], **fields) -> tuple[Job, ...]:
    return tuple(Job(first, last, kind, **fields)
                 for (first, last), kind in zip(plan, kinds, strict=True))


def _generic_jobs(mode: str) -> tuple[Job, ...]:
    plan = generic_plan(mode)
    kinds = {
        "1_bf": ("backfill",),
        "2_bfd": ("backfill", "daily", "daily", "daily"),
        "3_bftruncate": ("backfill", "rerun", "rerun", "rerun"),
        "7_bfdrerun": ("backfill", "daily", "daily", "daily", "rerun", "rerun", "rerun"),
        "4_daily": ("daily",) * WINDOW_DAYS,
        "8_chunks": ("chunk",) * len(plan),
        "6_parallel": ("slice",) * len(plan),
    }[mode]
    return _jobs(plan, kinds)


SUBTITLES = {
    "1_bf": ("one backfill:", "the reference"),
    "2_bfd": ("backfill, then", "daily jobs"),
    "3_bftruncate": ("full backfill, then", "the tail again"),
    "7_bfdrerun": ("2_bfd, then", "the tail again"),
    "4_daily": ("every day", "its own job"),
    "8_chunks": ("chunks of 4 days,", "in order"),
    "6_parallel": ("slices of 4 days,", "all at once"),
}

OVERVIEW = TimelineFigure(
    name="overview",
    title="Orchestration modes over ten days (D1 to D10), tail of 3 days",
    panels=tuple(
        Panel(mode, SUBTITLES[mode], _generic_jobs(mode), at_once=mode == "6_parallel",
              group_notes=True)
        for mode in GENERIC_MODES
    ),
    legend=(
        LegendItem("first", "days written for the first time"),
        LegendItem("again", "days written again (an earlier job wrote them)"),
        LegendItem("at-once", "submitted at once"),
    ),
    layout=COMPACT,
    axis_at_bottom=True,
)

BACKFILL_AND_DAILY = TimelineFigure(
    name="backfill-and-daily",
    title="Backfill and daily runs, for a step that carries state",
    panels=tuple(
        Panel(mode, SUBTITLES[mode], _generic_jobs(mode), handover=True, after_rerun="stale")
        for mode in ("1_bf", "2_bfd", "3_bftruncate", "7_bfdrerun")
    ),
    legend=(
        LegendItem("first", "days written for the first time"),
        LegendItem("again", "days written again"),
        LegendItem("handover", "reads the state the earlier job left for the day before"),
        LegendItem("stale", "built on the old version of a day this job rewrote"),
    ),
    layout=DETAILED,
)

CUTS = TimelineFigure(
    name="cuts",
    title="The window cut into days, chunks or parallel slices",
    panels=(
        Panel("4_daily", SUBTITLES["4_daily"], _generic_jobs("4_daily"), handover=True),
        Panel("8_chunks", SUBTITLES["8_chunks"], _generic_jobs("8_chunks"), handover=True),
        Panel("6_parallel", SUBTITLES["6_parallel"], _generic_jobs("6_parallel"), at_once=True,
              handover=True),
    ),
    legend=(
        LegendItem("first", "days written for the first time"),
        LegendItem("handover", "reads the state the earlier job left for the day before"),
        LegendItem("at-once", "submitted at once"),
        LegendItem("no-handover", "no handover: the slice before runs at the same time"),
    ),
    layout=DETAILED,
)


def _half_open(first: int, last: int) -> str:
    return f"[D{first}, D{last + 1})"


def _pipe_gaps_jobs(mode: str) -> tuple[Job, ...]:
    plan = pipe_gaps_plan(mode)
    if mode == "4_mutate_recover":
        k = TAIL_DAYS
        kinds = ("backfill",) + ("some vessels",) * k + ("all vessels",) * k
        styles = ("",) + ("partial",) * k + ("",) * k
    else:
        kinds = ("backfill",) + ("daily",) * TAIL_DAYS
        styles = ("",) * len(plan)
    return tuple(
        Job(first, last, kind, note=f"{_half_open(first, last)} {kind}", style=style)
        for (first, last), kind, style in zip(plan, kinds, styles, strict=True)
    )


PIPE_GAPS = TimelineFigure(
    name="pipe-gaps",
    title="How pipe-gaps runs the daily modes (--backfill-days 4, half-open dates)",
    panels=(
        Panel("2_bfd", ("daily jobs reach", "back 4 days"), _pipe_gaps_jobs("2_bfd"),
              after_rerun="deleted"),
        Panel("3_bftruncate", ("each job deletes", "to the end"), _pipe_gaps_jobs("3_bftruncate"),
              after_rerun="deleted"),
        Panel("4_mutate_recover", ("some vessels first,", "then all again"),
              _pipe_gaps_jobs("4_mutate_recover"), after_rerun="deleted"),
    ),
    legend=(
        LegendItem("first", "days written for the first time"),
        LegendItem("again", "days written again"),
        LegendItem("partial", "reads the messages of some vessels only"),
        LegendItem("deleted", "missing after this job: deleted, not yet written again"),
    ),
    layout=DETAILED,
)


def _outage_jobs(synthetic: bool) -> tuple[Job, ...]:
    plan = outage_plan(synthetic=synthetic)
    filtered = ", D8 removed" if synthetic else ""
    notes = (f"backfill{filtered}", f"runs resume{filtered}",
             "recovery, full source" if synthetic else "recovery, to the end")
    return tuple(
        Job(first, last, "stage", label=f"stage {i}", note=note)
        for i, ((first, last), note) in enumerate(zip(plan, notes, strict=True), start=1)
    )


OUTAGE = TimelineFigure(
    name="outage",
    title="pipe-gaps outage recovery: a one-day outage on D8, inclusive dates",
    panels=(
        Panel("default", ("no job runs D8", "before stage 3"), _outage_jobs(synthetic=False),
              after_rerun="deleted", band=(OUTAGE_DATES[2],), band_label="outage"),
        Panel("--synthetic-outage", ("stage 2 spans D8;", "D8 has no messages"),
              _outage_jobs(synthetic=True), after_rerun="deleted", band=(OUTAGE_DATES[2],),
              band_label="outage"),
        Panel("oracle", ("one job,", "its own table"),
              tuple(Job(first, last, "oracle", label="oracle", note="clean backfill")
                    for first, last in oracle_plan())),
    ),
    legend=(
        LegendItem("first", "days written for the first time"),
        LegendItem("again", "days written again"),
        LegendItem("band", "the outage day"),
    ),
    layout=DETAILED,
)

TIMELINES = (OVERVIEW, BACKFILL_AND_DAILY, CUTS, PIPE_GAPS, OUTAGE)

# --------------------------------------------------------------------------
# What one job reads and writes, by kind of step
# --------------------------------------------------------------------------
# The job is job 3 of 2_bfd: the daily job whose new day is D9 (jobs 1 and 2
# wrote D1-D7 and D8). For pipe-gaps it is job 3 of its 2_bfd, [D6, D10).

RW_LEFT = 248
RW_DAY_W = 36
RW_GRID_X = PAD + RW_LEFT
RW_GRID_RIGHT = RW_GRID_X + RW_DAY_W * WINDOW_DAYS
RW_NOTE_X = RW_GRID_RIGHT + 12
RW_PITCH = 62
NEW_DAY = 9


def rw_left(d: int) -> float:
    return RW_GRID_X + (d - 1) * RW_DAY_W


def rw_center(d: int) -> float:
    return rw_left(d) + RW_DAY_W / 2


@dataclasses.dataclass(frozen=True)
class Read:
    first: int
    last: int
    own: bool = False          # reads this step's own earlier output
    open_left: bool = False    # continues before D1 (a look-back window)


@dataclasses.dataclass(frozen=True)
class StepRow:
    title: str
    examples: tuple[str, ...]
    reads: tuple[Read, ...]
    state_day: int | None      # reads the state left at the end of this day
    writes: tuple[int, int]
    deletes_from: int | None   # deletes from this day on, with no upper bound
    note: tuple[str, ...]


STEP_ROWS = (
    StepRow("Per-day step", ("port visits step 1,", "create_raw_encounters"),
            (Read(9, 9),), None, (9, 9), None,
            ("reads the input of D9,", "deletes and writes D9")),
    StepRow("Look-back step", ("segment-vessel-daily", "(a window of 30 days)"),
            (Read(1, 9, open_left=True),), None, (9, 9), None,
            ("reads D9 and the 29 days", "before; writes D9")),
    StepRow("Incremental step", ("segment --incremental,", "port-visits --incremental"),
            (Read(9, 9),), 8, (9, 9), None,
            ("reads D9 and the state", "of D8; writes D9 and", "its state")),
    StepRow("Full-history step", ("segment without", "--incremental"),
            (Read(1, 8, own=True), Read(9, 9)), None, (9, 9), None,
            ("reads D9 and every", "fragment written so far;", "writes D9")),
    StepRow("Full rebuild", ("port visits step 2,", "merge_encounters"),
            (Read(1, 9),), None, (1, 9), None,
            ("reads from --start;", "replaces the whole table")),
    StepRow("pipe-gaps raw-gaps", ("its daily job [D6, D10),", "--backfill-days 4"),
            (Read(1, 5, own=True), Read(5, 9)), None, (6, 9), 6,
            ("reads D5–D9 and open gaps;", "deletes from D6 on;", "writes D6–D9")),
)

RW_LEGEND = (
    LegendItem("read-input", "reads input"),
    LegendItem("read-own", "reads its own earlier output"),
    LegendItem("state", "the state left at the end of a day"),
    LegendItem("first", "writes for the first time"),
    LegendItem("again", "writes again"),
    LegendItem("delete-on", "deletes from here on, no upper bound"),
)

RW_TITLE = "What one daily job reads and writes, by kind of step (2_bfd, the job for D9)"
RW_SUBTITLE = ("Jobs 1 and 2 wrote D1–D8. Lines: what the job reads. Bars: what it writes. "
               "Dashed: what it deletes.")


def _render_step_row(row: StepRow, top: float, theme: Theme) -> list[str]:
    out = [text(PAD, top + 18, row.title, fill=theme.ink, size=HEADING, weight="bold")]
    out += [text(PAD, top + 18 + TEXT_LINE * (i + 1), ex, fill=theme.ink2)
            for i, ex in enumerate(row.examples)]
    # Two read lanes (its own earlier output above, input below), the bar,
    # and the delete lane under the bar.
    own_y, input_y, bar_y, del_y = top + 8, top + 16, top + 23, top + 46
    for read in row.reads:
        y = own_y if read.own else input_y
        x1 = (RW_GRID_X - 6) if read.open_left else rw_left(read.first) + 5
        x2 = rw_left(read.last + 1) - 5
        dash = ' stroke-dasharray="0.1 4.5"' if read.own else ""
        start = ' marker-start="url(#arrow)"' if read.open_left else ""
        out.append(line(x1, y, x2, y, stroke=theme.ink2, width=2.5,
                        extra=f'stroke-linecap="round"{dash}{start}'))
    if row.state_day is not None:
        out.append(diamond(rw_center(row.state_day), own_y + 2, theme))
    first, last = row.writes
    # Jobs 1 and 2 of 2_bfd wrote D1-D8, so every day before the new day is
    # written again.
    styles = tuple((d, "first" if d == NEW_DAY else "again") for d in range(first, last + 1))
    for a, b, style in _runs(styles):
        x, w = rw_left(a) + 1, (b - a + 1) * RW_DAY_W - 2
        out.append(rect(x, bar_y, w, 14, fill=fill_of(style, theme), rx=3))
    if row.deletes_from is not None:
        out.append(line(rw_left(row.deletes_from) + 1, del_y, RW_GRID_RIGHT - 2, del_y,
                        stroke=theme.ink2, width=1.5,
                        extra='stroke-dasharray="4 3" marker-end="url(#arrow)"'))
    out += [text(RW_NOTE_X, top + 18 + TEXT_LINE * i, note, fill=theme.ink2)
            for i, note in enumerate(row.note)]
    return out


def describe_step_row(row: StepRow) -> str:
    return f"{row.title} ({' '.join(row.examples)}): {' '.join(row.note)}."


def render_reads_and_writes(theme: Theme) -> str:
    title_y = PAD + 15
    axis_y = title_y + 47
    grid_top = axis_y + 8
    tops = [grid_top + RW_PITCH * i for i in range(len(STEP_ROWS) + 1)]
    grid_bottom = tops[-1]
    legend_top = grid_bottom + 16
    legend_marks, legend_h = render_legend(RW_LEGEND, legend_top, theme)
    height = int(legend_top + legend_h + PAD - 6)
    body = [text(PAD, title_y, RW_TITLE, fill=theme.ink, size=TITLE, weight="bold"),
            text(PAD, title_y + 19, RW_SUBTITLE, fill=theme.ink2)]
    body.append(rect(rw_left(NEW_DAY), grid_top, RW_DAY_W, grid_bottom - grid_top, fill=theme.band))
    body += [text(rw_center(d), axis_y, f"D{d}", fill=theme.ink if d == NEW_DAY else theme.ink2,
                  anchor="middle", weight="bold" if d == NEW_DAY else "normal")
             for d in range(1, WINDOW_DAYS + 1)]
    body += [line(rw_left(d), grid_top, rw_left(d), grid_bottom, stroke=theme.grid)
             for d in range(1, WINDOW_DAYS + 2)]
    body += [line(PAD, top, WIDTH - PAD, top, stroke=theme.grid) for top in tops]
    for row, top in zip(STEP_ROWS, tops[:-1], strict=True):
        body += _render_step_row(row, top, theme)
    body += legend_marks
    desc = (f"{RW_TITLE}. {RW_SUBTITLE} D9 is shaded. "
            + " ".join(describe_step_row(row) for row in STEP_ROWS))
    return svg_document(WIDTH, height, RW_TITLE, desc, body, theme)


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def render_all() -> dict[str, str]:
    """Every file this module writes: name -> content."""
    timelines = {
        f"{figure.name}-{theme.name}.svg": render_timeline(figure, theme)
        for figure in TIMELINES for theme in THEMES
    }
    reads = {f"reads-and-writes-{theme.name}.svg": render_reads_and_writes(theme)
             for theme in THEMES}
    return {**timelines, **reads}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true",
                        help="Write nothing; exit 1 if a committed file differs.")
    args = parser.parse_args(argv)
    files = render_all()
    differ = [name for name, content in files.items()
              if not (HERE / name).exists() or (HERE / name).read_text() != content]
    if args.check:
        for name in differ:
            print(f"differs: {name}")
        return 1 if differ else 0
    for name in differ:
        (HERE / name).write_text(content := files[name])
        print(f"wrote {name} ({len(content)} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
