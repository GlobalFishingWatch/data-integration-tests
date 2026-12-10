"""Named source sets: which tables a run reads, and over which days.

A cohort is a set of input tables that belong together: one pipeline lineage,
one set of vessels, one data window. DIT has two AIS staging cohorts:

* ``staging-2020``: ``world-fishing-827.pipe_ais_test_202408290000_{internal,
  published}``. 142 vessels, 2020 only, v3 lineage. Treated as frozen: no
  running pipeline rewrites it. Its tables were last modified on 2024-08-30
  (table metadata, read 2026-12-09), except ``normalized_messages``, last
  modified on 2026-06-03 (cause not checked). Only the pipe-segment workflows
  read that table, and they pin it by copy. So a run may read the cohort's
  tables live. The default of ``pipe_segment/identity_match_key.py``; the
  pipe-events workflows read its tables without ``--cohort``.
* ``staging-datalake``: ``gfw-int-ais-staging-datalake``, the staging copy of
  production's pipe5 datalake (``gfw-int-ais-datalake``), one dataset per
  stage. 500 vessels (a superset of the 142), 2012-01-01 to 2026-11-19, about
  50 to 65 times the bytes of the 2020 cohort (5 to 6 times in 2020 alone).
  Not frozen: the staging DAG rebuilt
  every partition on 2026-12-03 to 12-06, and appends a day of normalized
  messages daily. The default for new workflows, and since 2026-12-10 for
  the pipe-gaps workflows, the port-visits workflows, ``pipe_segment/ais.py``
  and ``encounters/ais.py``, after a passing run of each on it (2026-12-09;
  encounters' on 2026-12-10).

What a cohort records (:class:`Cohort`):

* ``tables``: one fully qualified table per role (``messages_positions``,
  ``segment_info``, ...). A workflow maps its source flags to roles; a cohort
  that lacks a role cannot serve that workflow, and the workflow says so at
  argument parsing.
* ``first_day`` / ``last_day``: the days every table of the cohort has data,
  read from partition metadata and the tables' first and last timestamps,
  never from the cohort's name (the 2020 cohort's name holds its snapshot
  date, 2024-08-29, not its data's year).
* ``window``: the default window of a run on the cohort, both days included.
  A run without date flags stays within it, and so within a known cost.
* ``frozen``: whether a run may read the tables live. A run on a cohort that is
  not frozen either pins its sources by copy (the cross-version wrappers,
  ``outage_recovery.py``, the pipe-segment workflows) or records the sources'
  last-modified times (:func:`source_versions`), which go into its run-cache
  key and are checked again before the comparison
  (:func:`warn_if_sources_changed`).

How a workflow uses it:

1. ``add_cohort_arg(parser, default=...)`` adds ``--cohort``.
2. The workflow's source flags and date flags default to ``None``, so that a
   value typed on the command line can be told from a default.
3. After parsing, :func:`fill_sources` gives every source flag left at
   ``None`` the cohort's table for its role, and :func:`fill_dates` gives the
   date flags the cohort's window. A workflow older than cohorts keeps its own
   2020 date defaults for ``staging-2020`` (they differ: a year, a month), so
   ``--cohort staging-2020`` is the run it was before cohorts existed, whatever
   the workflow's default cohort is now.

Explicit flags always win, so ``--cohort staging-datalake
--source-messages <table>`` reads that table and the cohort's others.

The figures in the cohorts below were read on 2026-12-09 from table metadata
(``INFORMATION_SCHEMA.PARTITIONS``, ``TABLE_STORAGE``, table descriptions) and
small queries; README § "Source data targets" has the inventory.
"""
from __future__ import annotations

import argparse
import dataclasses
import logging
import uuid
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from types import MappingProxyType
from typing import Optional, Union

logger = logging.getLogger(__name__)

ROLE_NORMALIZED_MESSAGES = "normalized_messages"
ROLE_MESSAGES_POSITIONS = "messages_positions"
ROLE_RESEARCH_MESSAGES = "research_messages"
ROLE_SEGS_ACTIVITY = "segs_activity"
ROLE_SEGMENT_INFO = "segment_info"
ROLE_SEGMENT_VESSEL = "segment_vessel"
ROLE_SEGMENT_IDENTITY_DAILY = "segment_identity_daily"
ROLE_PRODUCT_VESSEL_INFO_SUMMARY = "product_vessel_info_summary"
ROLE_IDENTITY_CORE = "identity_core"
ROLE_IDENTITY_AUTHORIZATION = "identity_authorization"

#: A source flag's role: one role for every cohort, or one per cohort name.
RoleSpec = Union[str, Mapping[str, str]]


@dataclasses.dataclass(frozen=True)
class Cohort:
    """One named source set. See the module docstring."""

    name: str
    description: str
    tables: Mapping[str, str]
    first_day: date
    last_day: date
    window: tuple[date, date]
    frozen: bool
    vessels: int

    def __post_init__(self) -> None:
        first, last = self.window
        if first > last:
            raise ValueError(f"cohort {self.name}: window {first}..{last} is reversed")
        if first < self.first_day or last > self.last_day:
            raise ValueError(
                f"cohort {self.name}: window {first}..{last} is outside its data "
                f"{self.first_day}..{self.last_day}"
            )
        for role, fqn in self.tables.items():
            if len(fqn.split(".")) != 3:
                raise ValueError(f"cohort {self.name}: {role} is not project.dataset.table: {fqn}")
        object.__setattr__(self, "tables", MappingProxyType(dict(self.tables)))

    def has(self, role: str) -> bool:
        return role in self.tables

    def table(self, role: str) -> str:
        """The cohort's table for ``role``; ``KeyError`` naming the roles it has."""
        try:
            return self.tables[role]
        except KeyError:
            raise KeyError(
                f"cohort {self.name} has no {role} table; it has: {', '.join(sorted(self.tables))}"
            ) from None

    @property
    def datasets(self) -> frozenset[str]:
        """``project.dataset`` of every table of the cohort."""
        return frozenset(fqn.rsplit(".", 1)[0] for fqn in self.tables.values())


_STAGING_2020_INTERNAL = "world-fishing-827.pipe_ais_test_202408290000_internal"
_STAGING_2020_PUBLISHED = "world-fishing-827.pipe_ais_test_202408290000_published"

#: The 2020 AIS staging cohort. Data: 2020 only (the "202408290000" in its name
#: is the date it was snapshotted). 142 distinct ssvid in messages_positions.
STAGING_2020 = Cohort(
    name="staging-2020",
    description=(
        "AIS staging cohort pipe_ais_test_202408290000: 142 vessels, 2020 only, "
        "v3 lineage, frozen"
    ),
    tables={
        ROLE_NORMALIZED_MESSAGES: f"{_STAGING_2020_INTERNAL}.normalized_messages",
        ROLE_MESSAGES_POSITIONS: f"{_STAGING_2020_INTERNAL}.messages_positions",
        ROLE_RESEARCH_MESSAGES: f"{_STAGING_2020_INTERNAL}.research_messages",
        ROLE_SEGMENT_VESSEL: f"{_STAGING_2020_INTERNAL}.segment_vessel",
        ROLE_SEGS_ACTIVITY: f"{_STAGING_2020_PUBLISHED}.segs_activity",
        ROLE_SEGMENT_INFO: f"{_STAGING_2020_PUBLISHED}.segment_info",
        ROLE_PRODUCT_VESSEL_INFO_SUMMARY: f"{_STAGING_2020_PUBLISHED}.product_vessel_info_summary",
        ROLE_IDENTITY_CORE: f"{_STAGING_2020_PUBLISHED}.identity_core",
        ROLE_IDENTITY_AUTHORIZATION: f"{_STAGING_2020_PUBLISHED}.identity_authorization",
    },
    first_day=date(2020, 1, 1),
    last_day=date(2020, 12, 31),
    window=(date(2020, 1, 1), date(2020, 12, 31)),
    frozen=True,
    vessels=142,
)

_DATALAKE = "gfw-int-ais-staging-datalake"

#: The staging datalake: production's pipe5 structure, 500 vessels, all time.
#: Written by the staging DAG (pipe-segment v6.1.1, pipe-measures 6.0.3,
#: pipe-research 6.1.0, per the table descriptions). Every table has data from
#: 2012-01-01 to 2026-11-19; normalized messages go on to the day before
#: yesterday (2026-12-07 when read). Providers in the normalized messages:
#: orbcomm until 2019, orbcomm and spire in 2020, spire, exactearth,
#: marinetraffic and ais-listener from 2024 to 2026-03, kpler (no receiver)
#: from about 2026-04-22. The default window, 2025-05-01 to 2026-07-31 (owner
#: decision, 2026-12-10; June 2026 before), holds much more data than the 2020
#: cohort and is still small enough that processing time is not the main cost
#: of a run. It spans the provider switch and stays off the live edge. Every
#: table the workflows read has data over it and over pipe-gaps' one-day
#: lookback (partition metadata, read 2026-12-10); a default run reads 30 to
#: 135 GB, depending on the workflow, and encounters' at most 274 GB, mostly
#: its merges' reads of the spatial measures (dry runs, README § "Source data
#: targets").
STAGING_DATALAKE = Cohort(
    name="staging-datalake",
    description=(
        "AIS staging datalake gfw-int-ais-staging-datalake: 500 vessels, "
        "2012-01-01 to 2026-11-19, pipe5 lineage, rebuilt by the staging DAG"
    ),
    tables={
        ROLE_NORMALIZED_MESSAGES: f"{_DATALAKE}.vessel_transmissions_normalized_v1.messages",
        ROLE_MESSAGES_POSITIONS: f"{_DATALAKE}.measures_v1.messages_positions",
        ROLE_RESEARCH_MESSAGES: f"{_DATALAKE}.summarized_positions_v1.research_messages",
        ROLE_SEGS_ACTIVITY: f"{_DATALAKE}.summarized_positions_v1.segs_activity",
        ROLE_SEGMENT_INFO: f"{_DATALAKE}.segments_v1.segment_info",
        ROLE_SEGMENT_VESSEL: f"{_DATALAKE}.segments_v1.segment_vessel",
        ROLE_SEGMENT_IDENTITY_DAILY: f"{_DATALAKE}.segments_v1.segment_identity_daily",
    },
    first_day=date(2012, 1, 1),
    last_day=date(2026, 11, 19),
    window=(date(2025, 5, 1), date(2026, 7, 31)),
    frozen=False,
    vessels=500,
)

#: Every cohort, by name, in the order help texts list them.
COHORTS: Mapping[str, Cohort] = MappingProxyType(
    {c.name: c for c in (STAGING_2020, STAGING_DATALAKE)}
)

COHORT_FLAG = "--cohort"


def get(name: str) -> Cohort:
    """The cohort called ``name``; ``SystemExit`` naming the known ones."""
    try:
        return COHORTS[name]
    except KeyError:
        raise SystemExit(
            f"{COHORT_FLAG}: unknown cohort {name!r}; known: {', '.join(COHORTS)}"
        ) from None


def add_cohort_arg(parser: argparse.ArgumentParser, *, default: str) -> None:
    """Add ``--cohort`` with the workflow's default cohort."""
    get(default)
    lines = "; ".join(f"{c.name}: {c.description}" for c in COHORTS.values())
    parser.add_argument(
        COHORT_FLAG,
        choices=list(COHORTS),
        default=default,
        help=(
            "Named source set: gives every source flag left unset the cohort's table, "
            "and the date flags left unset the cohort's default window (on staging-2020, "
            "the 2020 dates the workflow had before cohorts existed). "
            f"Explicit source and date flags win. Default: {default}. {lines}. "
            "See README.md, Source data targets."
        ),
    )


def role_for(spec: RoleSpec, cohort: Cohort) -> Optional[str]:
    """The role ``spec`` names for ``cohort``: the string itself, or the entry
    for the cohort's name (``None`` when the mapping has none)."""
    if isinstance(spec, str):
        return spec
    return spec.get(cohort.name)


def fill_sources(
    args: argparse.Namespace,
    cohort: Cohort,
    sources: Mapping[str, RoleSpec],
    *,
    flags: Optional[Mapping[str, str]] = None,
) -> None:
    """Set every source attribute of ``args`` that is ``None`` to the cohort's
    table for its role.

    ``sources`` maps an attribute (``source_messages``) to a role or to one
    role per cohort name. ``flags`` maps an attribute to its flag, for the
    message when the cohort has no table for the role (default: the attribute
    with dashes). A value already set is left alone.
    """
    for dest, spec in sources.items():
        if getattr(args, dest, None) is not None:
            continue
        flag = (flags or {}).get(dest, "--" + dest.replace("_", "-"))
        role = role_for(spec, cohort)
        if role is None or not cohort.has(role):
            what = role or "matching"
            raise SystemExit(
                f"{COHORT_FLAG} {cohort.name} has no {what} table for {flag}; "
                f"pass {flag} explicitly"
            )
        setattr(args, dest, cohort.table(role))


def window_dates(cohort: Cohort, *, end_exclusive: bool = False) -> tuple[str, str]:
    """The cohort's default window as ISO strings; the end is the day after
    the last day when the workflow's end is exclusive."""
    first, last = cohort.window
    end = last + timedelta(days=1) if end_exclusive else last
    return first.isoformat(), end.isoformat()


def fill_dates(
    args: argparse.Namespace,
    cohort: Cohort,
    *,
    defaults_cohort: str,
    defaults: tuple[str, str],
    start: str = "start",
    end: str = "end",
    end_exclusive: bool = False,
) -> None:
    """Set the date attributes left at ``None``.

    On ``defaults_cohort``, the cohort the workflow's own ``defaults`` were
    chosen for, they get those ``defaults``; on any other cohort they get the
    cohort's window. A workflow older than cohorts passes ``staging-2020`` and
    its 2020 dates, so ``--cohort staging-2020`` is the run it was before
    cohorts existed, whichever cohort is its default.
    """
    if cohort.name == defaults_cohort:
        values = defaults
    else:
        values = window_dates(cohort, end_exclusive=end_exclusive)
    for dest, value in zip((start, end), values):
        if getattr(args, dest, None) is None:
            setattr(args, dest, value)


def frozen_cohort_of(fqn: str) -> Optional[Cohort]:
    """The frozen cohort whose datasets hold ``fqn``, or ``None``."""
    dataset = fqn.rsplit(".", 1)[0]
    for cohort in COHORTS.values():
        if cohort.frozen and dataset in cohort.datasets:
            return cohort
    return None


#: DIT's own pinned inputs: copies and views in its canonical dataset, all
#: named ``dit_exp_...`` (``dit.bq._experiment_table_fqn``). A copy does not
#: change after the run that made it, and a pinned view's name fixes its
#: definition. A cross-version binding reads only these.
PINNED_DATASET = "tech_great_expectations"
PINNED_TABLE_PREFIX = "dit_exp_"


def is_pinned_input(fqn: str) -> bool:
    """Whether ``fqn`` is one of DIT's pinned copies or views."""
    parts = fqn.split(".")
    return len(parts) == 3 and parts[1] == PINNED_DATASET and parts[2].startswith(
        PINNED_TABLE_PREFIX
    )


def is_frozen_source(fqn: str) -> bool:
    """Whether a run may read ``fqn`` live without recording its version: a
    table of a frozen cohort, or one of DIT's pinned inputs."""
    return is_pinned_input(fqn) or frozen_cohort_of(fqn) is not None


def _table_modified(fqn: str) -> str:
    """``lastModifiedTime`` of ``fqn`` as an ISO string. Replaced in the tests."""
    from dit import bq as dit_bq

    return dit_bq.table_last_modified(fqn).isoformat()


#: What a source's version is when its metadata could not be read: this prefix
#: and a value unique to the run, so the run's cache key matches no other row.
UNREADABLE_VERSION_PREFIX = "unreadable:"


def source_versions(fqns: Sequence[str]) -> Optional[dict[str, str]]:
    """Last-modified time per source, or ``None`` when every source is frozen
    (:func:`is_frozen_source`: a frozen cohort's table, or a DIT pin).

    A run that reads a source live (without a pinned copy) puts these into its
    run-cache key, so an earlier row computed on other data is never a hit,
    and checks them again before comparing (:func:`warn_if_sources_changed`).
    Runs on frozen cohorts, and cross-version bindings on pinned copies, read
    no metadata and keep their keys unchanged.

    Best effort. A source whose metadata cannot be read (no permission, a
    transient error) is logged and gets ``unreadable:<unique value>``: the run
    goes on, but its cache key matches no other row, and :func:`use_run_cache`
    tells the workflow not to read the cache at all. Its row is still written,
    for cleanup; it is never returned to a later run. Never a constant
    placeholder: that could match a row computed on older data.

    The time is a table's ``lastModifiedTime``. For a view that is the time
    its definition last changed, not its data's: a change in a table beneath a
    view does not show. No workflow passes a view through this path today.
    """
    unique = list(dict.fromkeys(f for f in fqns if f))
    if all(is_frozen_source(f) for f in unique):
        return None
    versions: dict[str, str] = {}
    for fqn in unique:
        try:
            versions[fqn] = _table_modified(fqn)
        except Exception as exc:  # noqa: BLE001 - metadata must never stop a run
            logger.warning(
                "could not read the last-modified time of %s (%s): this run will not "
                "reuse the run cache, and a change of this source during the run will "
                "not be detected.", fqn, exc,
            )
            versions[fqn] = f"{UNREADABLE_VERSION_PREFIX}{uuid.uuid4().hex}"
    return versions


def versions_readable(versions: Optional[Mapping[str, str]]) -> bool:
    """Whether every source's version in ``versions`` was read (``None``, a run
    on frozen sources only, counts as read)."""
    return not versions or not any(
        v.startswith(UNREADABLE_VERSION_PREFIX) for v in versions.values()
    )


def use_run_cache(no_cache: bool, versions: Optional[Mapping[str, str]]) -> bool:
    """Whether a run may reuse run-cache rows: not with ``--no-cache``, and not
    when a source's version could not be read (the run then cannot know that a
    row was computed on the data it reads now)."""
    return not no_cache and versions_readable(versions)


def changed_sources(versions: Optional[Mapping[str, str]]) -> list[str]:
    """The sources whose last-modified time differs from ``versions`` now.
    Sources whose version could not be read at the start are skipped."""
    if not versions:
        return []
    return [
        f for f, then in versions.items()
        if not then.startswith(UNREADABLE_VERSION_PREFIX) and _table_modified(f) != then
    ]


def warn_if_sources_changed(versions: Optional[Mapping[str, str]]) -> list[str]:
    """Log one warning when a source changed since ``versions`` were read.

    Best effort: a failed metadata read is logged and treated as no change,
    so it never fails a run. Returns the changed sources.
    """
    try:
        changed = changed_sources(versions)
    except Exception as exc:  # noqa: BLE001 - a warning must never fail a run
        logger.warning("could not re-read the sources' last-modified times: %s", exc)
        return []
    if changed:
        logger.warning(
            "sources changed while this run read them live: %s. A difference "
            "between modes may come from the data, not from the pipeline; rerun, "
            "or pin the sources.",
            ", ".join(changed),
        )
    return changed
