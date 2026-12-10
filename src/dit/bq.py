"""BigQuery helpers for integration-test orchestration."""

from __future__ import annotations

import dataclasses
import logging
import random
import re
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Literal, Sequence

from google.cloud import bigquery

logger = logging.getLogger(__name__)

DEFAULT_PROJECT = "world-fishing-827"
CANONICAL_DATASET = "tech_great_expectations"

#: Default ceiling on the bytes one pinned copy may process: 1 TB (10**12
#: bytes). ``pin_source_into_experiment`` dry-runs the copy and refuses
#: above it, and gives the job the same value as ``maximum_bytes_billed``.
DEFAULT_PIN_MAX_BYTES = 10**12

#: ``strftime`` format of a pin stamp, as it appears in pinned table names
#: and in the ``dit_pin`` label (labels must be lowercase).
PIN_STAMP_FORMAT = "%Y%m%dt%H%M%Sz"

#: Value of the ``dit_artifact`` label on every pinned copy.
PIN_ARTIFACT_LABEL = "source_pin"

#: Value of the ``dit_artifact`` label on every pinned time-travel view.
PIN_VIEW_ARTIFACT_LABEL = "source_pin_view"

#: BigQuery's time-travel window when a dataset does not set its own.
DEFAULT_TIME_TRAVEL_HOURS = 168


def _utc_now() -> datetime:
    """Indirection over ``datetime.now(timezone.utc)`` for testability.

    ``snapshot_into_experiment`` reads this to compute the snapshot's
    ``expiration_timestamp``; tests patch ``dit.bq._utc_now`` to make the
    emitted DDL deterministic.
    """
    return datetime.now(timezone.utc)


def _experiment_table_fqn(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    project: str,
    name_suffix: Sequence[str] = (),
) -> str:
    """Canonical dest FQN shared by the ``*_into_experiment`` helpers::

        <project>.tech_great_expectations.dit_exp_<sanitised(experiment_id)>_<sanitised(role)>_<source_table_name>[_<suffix>...]

    Sanitisation replaces ``-`` with ``_`` in ``experiment_id`` and ``role``;
    ``source_table_name`` is the last ``.``-separated part of ``source_table``.
    """
    sanitised_experiment_id = experiment_id.replace("-", "_")
    sanitised_role = role.replace("-", "_")
    source_table_name = source_table.rsplit(".", 1)[-1]
    name = "_".join([
        "dit_exp", sanitised_experiment_id, sanitised_role, source_table_name,
        *name_suffix,
    ])
    return f"{project}.{CANONICAL_DATASET}.{name}"


def drop_tables(prefix: str, *, project: str = DEFAULT_PROJECT) -> None:
    """Drop every table whose fully-qualified id starts with ``prefix``.

    ``prefix`` is matched against ``<project>.<dataset>.<table>`` after the
    dataset has been resolved -- callers must pass at least
    ``<project>.<dataset>.<stem>`` so the dataset can be inferred. Views
    whose names start with the prefix are dropped too (e.g. a pipe-gaps
    latest-state view and its ``<view>_versioned`` table).
    """
    if prefix.count(".") < 2:
        raise ValueError(
            f"prefix must include project and dataset: '<proj>.<dataset>.<stem>', got {prefix!r}"
        )

    proj, dataset_id, stem = prefix.split(".", 2)
    client = bigquery.Client(project=project)
    dataset_ref = bigquery.DatasetReference(proj, dataset_id)

    # client.list_tables yields refs for both tables and views; one pass covers both.
    for ref in client.list_tables(dataset_ref):
        if ref.table_id.startswith(stem):
            fq = f"{proj}.{dataset_id}.{ref.table_id}"
            logger.info("dropping %s", fq)
            client.delete_table(fq, not_found_ok=True)


def query_for_restricted_ssvids(
    reference_table: str,
    *,
    mid: date,
    backfill_days_w: int,
    seed: int = 42,
    project: str = DEFAULT_PROJECT,
) -> list[str]:
    """Pick a ~half-size sample of ssvids whose data was 'visible' during step 2.

    Reads ``reference_table`` exactly as given, with no suffix appended.
    Callers pass the reference run's latest-state view (pipe-gaps v0.17.1's
    ``bq_out_gaps``: each gap's last version, closed gaps above
    ``min_gap_length``). Before 2026-11-27 this function appended
    ``_last_versions`` and read pipe-gaps v0.10.0's view of that name; a
    caller that passes a versioned table now reads every version of each gap.
    Partitions the ssvids it reads into

    * **triggering** -- have a closed gap that meets all three conditions:
      ``DATE(start_timestamp) < mid - W - 1d`` (OFF predates step 3's
      messages window so the rewrite path can't reconstruct from raw),
      ``mid - W <= DATE(end_timestamp) < mid`` (ON falls in step 2's daily
      DELETE scope under the bugged predicate, so closed v2 gets wiped),
      and ``duration_h > 24`` (so the new fix's open v1 seed actually gets
      emitted -- the seed condition requires at least one full day between
      OFF and ON);
    * **non-triggering** -- everything else.

    Returns ``|G| / 2`` ssvids drawn at random from non-triggering, with the
    complement guaranteed to contain *every* triggering ssvid -- that
    complement is the test signal. If more than half the ssvids are
    triggering, returns the entire non-triggering set (smaller than half)
    rather than diluting the signal. Reproducible via ``seed``.

    Pre-condition: ``reference_table`` already exists.
    """
    client = bigquery.Client(project=project)

    off_cutoff = mid - timedelta(days=backfill_days_w + 1)
    end_lower = mid - timedelta(days=backfill_days_w)

    sql = f"""
        WITH all_ssvids AS (
            SELECT DISTINCT ssvid FROM `{reference_table}`
        ),
        triggering AS (
            SELECT DISTINCT ssvid
            FROM `{reference_table}`
            WHERE is_closed = TRUE
              AND DATE(start_timestamp) < DATE('{off_cutoff.isoformat()}')
              AND DATE(end_timestamp) >= DATE('{end_lower.isoformat()}')
              AND DATE(end_timestamp) < DATE('{mid.isoformat()}')
              AND duration_h > 24
        )
        SELECT
          a.ssvid,
          t.ssvid IS NOT NULL AS is_triggering
        FROM all_ssvids a
        LEFT JOIN triggering t USING (ssvid)
    """

    logger.info("Querying %s for triggering ssvids", reference_table)
    rows = list(client.query(sql).result())
    triggering = [r["ssvid"] for r in rows if r["is_triggering"]]
    non_triggering = [r["ssvid"] for r in rows if not r["is_triggering"]]
    target_size = len(rows) // 2

    rng = random.Random(seed)
    rng.shuffle(non_triggering)

    if len(non_triggering) >= target_size:
        restricted = non_triggering[:target_size]
    else:
        restricted = non_triggering

    logger.info(
        "Restricted ssvids: %d / %d total (%d triggering); "
        "complement size %d, contains %d triggering ssvids",
        len(restricted),
        len(rows),
        len(triggering),
        len(rows) - len(restricted),
        len(triggering),
    )

    return list(restricted)


def snapshot_table(
    source_table: str,
    dest_table: str,
    *,
    as_of: datetime | None = None,
    expiration: datetime | None = None,
    project: str = DEFAULT_PROJECT,
    if_not_exists: bool = False,
) -> None:
    """Snapshot ``source_table`` to ``dest_table`` via ``CREATE SNAPSHOT TABLE``.

    BQ snapshots are preferred over time-travel-in-queries for source-data
    pinning: they're pipeline-agnostic (no changes to pipe-gaps /
    pipe-anchorages / pipe-events queries), they persist beyond the source's
    time-travel window (default 7 days), and they're cheap storage-wise --
    only the delta from the source is billed.

    Both table ids are fully-qualified ``project.dataset.table`` strings.
    ``as_of`` pins the snapshot to a past timestamp (must be inside BQ's
    time-travel window). ``expiration`` auto-deletes the snapshot at that
    timestamp; ``None`` persists indefinitely. ``if_not_exists`` emits
    ``CREATE SNAPSHOT TABLE IF NOT EXISTS`` for idempotent re-runs.

    KNOWN FOOTGUN -- ``if_not_exists=True`` ignores ``as_of`` mismatches.
        If ``dest_table`` already exists from a prior call that pinned at a
        DIFFERENT ``as_of``, ``IF NOT EXISTS`` makes the second call a silent
        no-op rather than raising a conflict. Callers re-running with the
        same destination name but a different pin time (e.g. a workflow with
        a re-used ``--experiment-id`` but a fresh ``--pin-source-at``) get
        an A/B run reading from the WRONG baseline with no warning.
        Mitigated in practice by callers using one-shot identifiers in the
        destination name (e.g. ``solo_<6-hex>`` auto-generated
        ``--experiment-id`` defaults + 7-day TTL on snapshot datasets), but
        the trap is real for any caller that reuses an explicit name.

        Affected callers: ``workflows/pipe_segment/identity_match_key.py``
        ``_snapshot_source`` (passes ``if_not_exists=True`` per the matching
        block-comment there). ``workflows/port_visits/cross_version_ais.py``
        ``_snapshot_source`` goes through ``snapshot_dataset`` below which
        applies the same skip-existing rule at the table level. The explicit
        fail-fast path is ``snapshot_table(..., if_not_exists=False)`` (the
        function default), used by ``port_visits/cross_version_ais.py``
        ``_snapshot_thinned_table`` for user-supplied tables.

        RECOMMENDED RESOLUTION (deferred): replace ``if_not_exists: bool``
        with ``if_existing: Literal["skip", "fail", "verify_as_of"]`` (or
        the equivalent overload). ``"skip"`` keeps current
        ``if_not_exists=True`` behaviour for back-compat; ``"fail"`` is the
        current default; ``"verify_as_of"`` reads the existing snapshot's
        ``snapshot_definition.snapshot_time`` and (a) skips when it matches
        ``as_of`` (true idempotence on legitimate retry); (b) raises naming
        both timestamps when it differs (closes the silent-reuse bug).
        ``snapshot_dataset`` would thread the same parameter and apply per
        table. Then cross-version workflows flip to ``"verify_as_of"`` for
        safety while retaining clean retries.
    """
    from google.cloud import bigquery

    parts = ["CREATE SNAPSHOT TABLE"]
    if if_not_exists:
        parts.append("IF NOT EXISTS")
    parts.append(f"`{dest_table}` CLONE `{source_table}`")
    if as_of is not None:
        parts.append(f'FOR SYSTEM_TIME AS OF TIMESTAMP("{as_of.isoformat()}")')
    if expiration is not None:
        parts.append(
            f'OPTIONS(expiration_timestamp=TIMESTAMP("{expiration.isoformat()}"))'
        )
    sql = " ".join(parts)

    logger.info("snapshotting %s -> %s", source_table, dest_table)
    client = bigquery.Client(project=project)
    client.query(sql).result()


def snapshot_dataset(
    source_dataset: str,
    dest_dataset: str,
    *,
    tables: Sequence[str] | None = None,
    as_of: datetime | None = None,
    expiration: datetime | None = None,
    project: str = DEFAULT_PROJECT,
) -> list[str]:
    """Snapshot every table in ``source_dataset`` into ``dest_dataset``.

    Both dataset ids are ``project.dataset`` strings. If ``tables`` is given,
    only those table names (bare, not fully-qualified) are snapshotted.
    Tables already present in ``dest_dataset`` are skipped, so re-runs are
    idempotent. Raises if ``dest_dataset`` does not exist. Returns the list
    of created snapshot table-ids (fully-qualified).

    KNOWN FOOTGUN -- the table-level skip-existing rule (``if table_id in
    existing: continue``) is the same shape as ``snapshot_table``'s
    ``if_not_exists=True`` and shares its trap: a re-run with the same
    ``dest_dataset`` but a different ``as_of`` silently keeps the prior
    snapshots, so the caller's "pinned at the new timestamp" claim is wrong
    with no error surfaced. See ``snapshot_table.__doc__`` for the full
    write-up and the recommended ``if_existing="verify_as_of"`` resolution.
    """
    from google.cloud import bigquery
    from google.cloud.exceptions import NotFound

    client = bigquery.Client(project=project)

    try:
        client.get_dataset(dest_dataset)
    except NotFound as exc:
        raise ValueError(f"destination dataset does not exist: {dest_dataset}") from exc

    existing = {ref.table_id for ref in client.list_tables(dest_dataset)}
    source_tables = [ref.table_id for ref in client.list_tables(source_dataset)]
    if tables is not None:
        wanted = set(tables)
        source_tables = [t for t in source_tables if t in wanted]

    created: list[str] = []
    for table_id in source_tables:
        if table_id in existing:
            logger.info("skipping %s.%s (already exists)", dest_dataset, table_id)
            continue
        src = f"{source_dataset}.{table_id}"
        dst = f"{dest_dataset}.{table_id}"
        snapshot_table(
            src,
            dst,
            as_of=as_of,
            expiration=expiration,
            project=project,
        )
        created.append(dst)

    return created


def snapshot_into_experiment(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    expiration_days: int = 7,
    as_of: datetime | None = None,
    if_existing: Literal["fail", "skip"] = "skip",
    project: str = DEFAULT_PROJECT,
) -> str:
    """Snapshot ``source_table`` into ``<project>.tech_great_expectations``
    (the canonical dit BQ artifact dataset, defaulting to
    ``world-fishing-827.tech_great_expectations``) with a per-table TTL.
    Returns the destination FQN.

    Dest FQN shape::

        <project>.tech_great_expectations.dit_exp_<sanitised(experiment_id)>_<sanitised(role)>_<source_table_name>

    where:

    * ``sanitised(experiment_id)`` and ``sanitised(role)`` both replace
      ``-`` with ``_`` (matches the legacy ``_sanitize_for_dataset`` shape
      that the per-workflow helpers used; lets old and new artifact names
      share a prefix during migration, and prevents a freeform ``role``
      from producing a BQ table id that needs special quoting).
    * ``source_table_name`` is the last ``.``-separated component of
      ``source_table`` (so ``proj.ds.tbl`` → ``tbl``).
    * ``role`` is a caller-supplied label (e.g. ``cross_version``,
      ``outage_pre``, ``outage_post``, ``pipe_segment``). Caller is
      responsible for keeping roles disjoint per workflow so concurrent
      experiments don't collide on a table name.

    Implements the canonical-dataset policy from ``CLAUDE.md`` § Working
    agreements: dit BQ artifacts belong in ``tech_great_expectations``, no
    per-experiment dataset creation. ``project`` defaults to
    ``world-fishing-827`` but is overridable for the cross-org dodge path
    (e.g. when both source and dest must live in ``gfw-int-vms-v3`` to
    satisfy BQ's same-org snapshot constraint). The expiration is set
    per-table via ``OPTIONS(expiration_timestamp=...)``, computed as
    ``_utc_now() + timedelta(days=expiration_days)``; BQ deletes the
    snapshot at that timestamp automatically.

    ``if_existing="skip"`` (the default) translates to ``CREATE SNAPSHOT
    TABLE IF NOT EXISTS`` for idempotent re-runs. ``if_existing="fail"``
    drops the ``IF NOT EXISTS`` and lets a name collision raise. The
    ``"verify_as_of"`` mode documented in ``snapshot_table.__doc__`` is
    deferred — see ``docs/snapshot-dataset-migration-2026-06.md`` (it's
    a follow-up PR after the migration completes).
    """
    dest_table = _experiment_table_fqn(
        source_table, experiment_id=experiment_id, role=role, project=project,
    )
    expiration = _utc_now() + timedelta(days=expiration_days)

    snapshot_table(
        source_table,
        dest_table,
        as_of=as_of,
        expiration=expiration,
        project=project,
        if_not_exists=(if_existing == "skip"),
    )
    return dest_table


def derived_source_fqn(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    project: str = DEFAULT_PROJECT,
) -> str:
    """Dest FQN :func:`derived_source_into_experiment` creates for these
    arguments. Pure: a caller can name the view before it exists, e.g. to
    list it among a run record's outputs."""
    return _experiment_table_fqn(
        source_table, experiment_id=experiment_id, role=role, project=project,
    )


def derived_source_into_experiment(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    where_clause: str,
    expiration_days: int = 7,
    materialise: bool = False,
    if_existing: Literal["fail", "skip"] = "skip",
    project: str = DEFAULT_PROJECT,
) -> str:
    """Create a derived view (or materialised table) over ``source_table``
    with ``WHERE <where_clause>`` applied, at the canonical
    ``<project>.tech_great_expectations`` dataset with a per-table TTL.
    Returns the destination FQN.

    Dest FQN shape (identical to ``snapshot_into_experiment``)::

        <project>.tech_great_expectations.dit_exp_<sanitised(experiment_id)>_<sanitised(role)>_<source_table_name>

    Sanitisation (``-`` -> ``_`` on both ``experiment_id`` and ``role``)
    and ``source_table_name`` (last ``.``-separated component of
    ``source_table``) follow the same rules as ``snapshot_into_experiment``.
    Callers using the two helpers in the same experiment keep the ``role``
    values disjoint per layer (e.g. ``"outage_pre"`` for the snapshot,
    ``"outage_pre_filtered"`` for the view on top) so the two artifacts
    don't collide on a table name.

    The new primitive layers ON TOP of ``snapshot_into_experiment``: the
    two concerns (pin source at a moment in time vs. mutate source via a
    SQL transform) are orthogonal and compose by passing one helper's
    output FQN as the other's ``source_table`` input. Either step is
    optional; the workflow picks what it needs. See
    ``docs/source-mutation-primitive-2026-06.md`` for the full design.

    ``materialise=False`` (the default) emits ``CREATE VIEW``; the source
    is queried at read time with predicate push-down to the underlying
    partitioned table. ``materialise=True`` switches to ``CREATE TABLE``
    (single CTAS); the result is stored once and read fast on multi-pass
    paths. Both honour ``expiration_timestamp`` and TTL-delete identically.

    ``where_clause`` is interpolated VERBATIM into the SQL. This is the
    same convention as the other ``dit.bq`` helpers; the caller controls
    the SQL fragment and is trusted not to inject. The string itself is
    a stable identifier the caller folds into ``canonical_params_dict`` so
    two runs with different mutations don't share a cache row.

    ``if_existing="skip"`` (the default) emits ``CREATE ... IF NOT EXISTS``
    for idempotent re-runs; ``if_existing="fail"`` drops it and lets a
    name collision raise. The same KNOWN FOOTGUN documented on
    ``snapshot_table`` applies: a re-run with the same dest name but a
    DIFFERENT ``where_clause`` silently keeps the prior artifact. Mitigated
    in practice by keeping ``role`` values disjoint per shape. The
    ``"verify_as_of"`` mode is the eventual parity follow-up shared with
    ``snapshot_into_experiment``.

    ``project`` defaults to ``world-fishing-827`` but is overridable for
    the cross-org dodge path (e.g. when both source and dest must live in
    the same org for downstream consumers).
    """
    dest_table = derived_source_fqn(
        source_table, experiment_id=experiment_id, role=role, project=project,
    )
    expiration = _utc_now() + timedelta(days=expiration_days)

    kind = "TABLE" if materialise else "VIEW"
    parts = [f"CREATE {kind}"]
    if if_existing == "skip":
        parts.append("IF NOT EXISTS")
    parts.append(
        f'`{dest_table}` OPTIONS(expiration_timestamp=TIMESTAMP("{expiration.isoformat()}"))'
    )
    parts.append(
        f"AS SELECT * FROM `{source_table}` WHERE {where_clause}"
    )
    sql = " ".join(parts)

    logger.info(
        "deriving %s `%s` <- `%s` WHERE %s",
        kind.lower(), dest_table, source_table, where_clause,
    )
    client = bigquery.Client(project=project)
    client.query(sql).result()
    return dest_table


# --------------------------------------------------------------------------
# Source pinning by copy
# --------------------------------------------------------------------------
#
# Pins a source by copying it into tech_great_expectations at run start,
# replacing BigQuery snapshots, which fail twice over: they cannot cross
# organisations (production sources sit in a different org than
# world-fishing-827), and a snapshot with an expiration needs
# bigquery.tables.deleteSnapshot, which no DIT identity has. A copy only
# reads the source (cross-org reads work) and needs bigquery.tables.create.
# It uses no time travel, which loses partition pruning on tables modified
# inside their time-travel window. `CREATE TABLE ... LIKE` keeps the
# source's partitioning and clustering, so pipelines read the copy as
# cheaply as the source.
#
# A source that is a view cannot be copied that way (`Cannot CREATE TABLE
# LIKE ..., which is VIEW`), and cannot be snapshotted either. It is copied
# with a plain `CREATE TABLE ... AS SELECT`: the copy is a table of the rows
# the view returned. See `pin_source_into_experiment`.


@dataclasses.dataclass(frozen=True)
class SourceWindow:
    """Half-open date window ``[start, end)`` on ``column`` of a source table.

    The predicate is ``DATE(column) >= start AND DATE(column) < end``, the
    form the pipelines use themselves. It prunes partitions of TIMESTAMP and
    DATE partition columns alike.
    """

    column: str
    start: date
    end: date

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError(
                f"SourceWindow end {self.end} must be after start {self.start}"
            )

    def predicate(self) -> str:
        return (
            f"DATE({self.column}) >= '{self.start.isoformat()}' "
            f"AND DATE({self.column}) < '{self.end.isoformat()}'"
        )

    def name_part(self) -> str:
        return f"{self.start:%Y%m%d}_{self.end:%Y%m%d}"


def format_pin_stamp(pinned_at: datetime) -> str:
    """``pinned_at`` (timezone-aware) in UTC, formatted as ``PIN_STAMP_FORMAT``."""
    if pinned_at.tzinfo is None:
        raise ValueError(f"pinned_at must be timezone-aware, got {pinned_at!r}")
    return pinned_at.astimezone(timezone.utc).strftime(PIN_STAMP_FORMAT)


def parse_pin_stamp(stamp: str) -> datetime:
    """Inverse of ``format_pin_stamp``; accepts either case."""
    try:
        parsed = datetime.strptime(stamp.lower(), PIN_STAMP_FORMAT)
    except ValueError as exc:
        raise ValueError(
            f"invalid pin stamp {stamp!r}; expected the form 20261022t171500z"
        ) from exc
    return parsed.replace(tzinfo=timezone.utc)


def pinned_source_fqn(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    pinned_at: datetime,
    window: SourceWindow | None = None,
    project: str = DEFAULT_PROJECT,
) -> str:
    """Dest FQN of a pinned copy of ``source_table``::

        <project>.tech_great_expectations.dit_exp_<experiment_id>_<role>_<source_table_name>
            _<window>_<pin stamp>

    (one name, wrapped here).

    ``<window>`` is ``<start>_<end>`` as ``YYYYMMDD`` (end exclusive), or
    ``all`` without a window. The pin stamp distinguishes copies of a table
    that has no window but still changes (e.g. ``segs_activity``), and the
    window distinguishes copies of one table over different ranges. Pure:
    callers reusing an earlier run's copies recompute the names from the
    same inputs.
    """
    return _experiment_table_fqn(
        source_table,
        experiment_id=experiment_id,
        role=role,
        project=project,
        name_suffix=(
            window.name_part() if window is not None else "all",
            format_pin_stamp(pinned_at),
        ),
    )


def _label_value(value: str) -> str:
    """``value`` as a valid BigQuery label value: lowercase letters, digits,
    ``_`` and ``-``, at most 63 characters."""
    return re.sub(r"[^a-z0-9_-]", "_", value.lower())[:63]


def _sql_string_literal(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n")
    return f"'{escaped}'"


def all_rows_predicate(partition_column: str) -> str:
    """A predicate that is true for every row and names ``partition_column``::

        (`col` IS NULL OR `col` IS NOT NULL)

    BigQuery rejects a query on a table with ``require_partition_filter``
    unless its WHERE filters on the partition column, so ``WHERE TRUE``
    cannot read such a table in full. This predicate passes that check and
    excludes nothing: not the rows whose partition column is NULL, which a
    plain comparison would drop, and no sentinel value. It prunes no
    partitions, so the read costs what the full table costs. A reader's own
    filter on the column, on top of it, still prunes.

    The idea is table-check's NULL-safe dummy partition filter, without its
    sentinel date. Also the filter to use in hand-written SQL that must read
    all of such a table.
    """
    return f"(`{partition_column}` IS NULL OR `{partition_column}` IS NOT NULL)"


def _whole_table_predicate(client: bigquery.Client, source_table: str) -> str:
    """``_all_rows_predicate_of`` the metadata of ``source_table``, read here."""
    return _all_rows_predicate_of(client.get_table(source_table), source_table)


def _all_rows_predicate_of(table: bigquery.Table, source_table: str) -> str:
    """The WHERE predicate for pinning all of ``source_table`` (no window),
    from its metadata ``table``.

    * Partitioned on a column (time-unit or integer-range):
      ``all_rows_predicate`` on that column, whether or not the table
      requires a partition filter today. A pipeline can switch the
      requirement on later (pipe-anchorages v5.0.1 did, on existing tables),
      and a view pinned before the switch must stay readable after it. The
      partition column is fixed for a table's life, so the predicate, and
      with it a view's definition, depends on nothing that can change.
    * Not partitioned, or a view: ``TRUE``.
    * Partitioned by ingestion time: ``TRUE``, unless the table requires a
      partition filter. Then ``ValueError``: the only column to filter on is
      the ``_PARTITIONTIME`` pseudo-column, which ``SELECT *`` does not
      carry, so a pin could not keep the rows' partitions. The caller passes
      a window on the pseudo-column instead.
    """
    column = next(
        (
            partitioning.field
            for partitioning in (table.time_partitioning, table.range_partitioning)
            if partitioning is not None and partitioning.field
        ),
        None,
    )
    if column is not None:
        return all_rows_predicate(column)
    if table.require_partition_filter:
        raise ValueError(
            f"{source_table} requires a partition filter and is partitioned by "
            f"ingestion time, so it has no partition column to build an all-rows "
            f"filter on. Pin it with a window on its pseudo-column instead, e.g. "
            f"SourceWindow(column='_PARTITIONTIME', ...)."
        )
    return "TRUE"


def _rows_line(window: SourceWindow | None, predicate: str) -> str:
    """The ``Rows:`` line of a pin's description."""
    if window is not None:
        return f"Rows: WHERE {predicate}"
    if predicate == "TRUE":
        return "Rows: all (no filter)"
    return (
        f"Rows: all (WHERE {predicate} excludes no row; it names the partition "
        f"column so the read passes a required partition filter)"
    )


def _pin_ddl(
    *,
    source_table: str,
    dest_table: str,
    predicate: str,
    labels: Sequence[tuple[str, str]],
    description: str,
    expiration: datetime,
) -> str:
    """``CREATE TABLE ... LIKE ... AS SELECT`` for a pinned copy.

    ``LIKE`` copies the source's partitioning, clustering and options. The
    options that would mislead on a copy are overridden: ``labels`` and
    ``description`` are replaced, not merged, and ``partition_expiration_days``
    is cleared, since a source keeping e.g. 365 days of partitions would
    otherwise drop an older window's partitions as they land.
    """
    return (
        f"CREATE TABLE `{dest_table}` LIKE `{source_table}` "
        f"OPTIONS("
        f"expiration_timestamp=TIMESTAMP('{expiration.isoformat()}'), "
        f"partition_expiration_days=NULL, "
        f"labels=[{_label_list(labels)}], "
        f"description={_sql_string_literal(description)}) "
        f"AS SELECT * FROM `{source_table}` WHERE {predicate}"
    )


def _label_list(labels: Sequence[tuple[str, str]]) -> str:
    return ", ".join(
        f"({_sql_string_literal(k)}, {_sql_string_literal(v)})" for k, v in labels
    )


#: ``table_type`` of a source that ``CREATE TABLE ... LIKE`` refuses and that
#: is copied with a plain ``CREATE TABLE ... AS SELECT`` instead.
_VIEW_TABLE_TYPE = "VIEW"

#: Month-truncation function per column type, for the partitioning of a
#: windowed copy of a view.
_MONTH_TRUNC_BY_TYPE = {
    "TIMESTAMP": "TIMESTAMP_TRUNC",
    "DATE": "DATE_TRUNC",
    "DATETIME": "DATETIME_TRUNC",
}


def _view_copy_partition_by(
    table: bigquery.Table, source_table: str, window: SourceWindow,
) -> str:
    """The ``PARTITION BY`` expression of a windowed copy of the view
    ``source_table``: the window column truncated to the month.

    A view has no partitioning to copy, so a windowed copy gets one on the
    column its readers filter on, and they prune it as they would the table
    behind the view. Months, because a window of many years would exceed
    BigQuery's partition limits by day. ``ValueError`` when the column is not
    a top-level TIMESTAMP, DATE or DATETIME column of the view.
    """
    field_type = next(
        (field.field_type for field in table.schema if field.name == window.column),
        None,
    )
    trunc = _MONTH_TRUNC_BY_TYPE.get(field_type)
    if trunc is None:
        raise ValueError(
            f"cannot window the view {source_table} on {window.column!r}: it is "
            f"{'not a column of the view' if field_type is None else f'a {field_type} column'}, "
            f"and a window needs a TIMESTAMP, DATE or DATETIME column. Pin the "
            f"view whole (no window) instead."
        )
    return f"{trunc}({window.column}, MONTH)"


def _view_pin_ddl(
    *,
    source_table: str,
    dest_table: str,
    predicate: str,
    partition_by: str | None,
    labels: Sequence[tuple[str, str]],
    description: str,
    expiration: datetime,
) -> str:
    """Plain ``CREATE TABLE ... AS SELECT`` for a pinned copy of a view.

    No ``LIKE``: BigQuery refuses it on a view. The options are the copy's
    own, since nothing is inherited. With ``partition_by`` (a windowed copy)
    ``partition_expiration_days`` is cleared as for table sources, so that a
    dataset default cannot drop an old window's partitions.
    """
    partitioning = f"PARTITION BY {partition_by} " if partition_by is not None else ""
    partition_option = "partition_expiration_days=NULL, " if partition_by is not None else ""
    return (
        f"CREATE TABLE `{dest_table}` {partitioning}"
        f"OPTIONS("
        f"expiration_timestamp=TIMESTAMP('{expiration.isoformat()}'), "
        f"{partition_option}"
        f"labels=[{_label_list(labels)}], "
        f"description={_sql_string_literal(description)}) "
        f"AS SELECT * FROM `{source_table}` WHERE {predicate}"
    )


def pin_source_into_experiment(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    pinned_at: datetime,
    window: SourceWindow | None = None,
    expiration_days: int = 7,
    max_bytes: int = DEFAULT_PIN_MAX_BYTES,
    dry_run: bool = False,
    project: str = DEFAULT_PROJECT,
) -> str:
    """Copy ``source_table`` (or its ``window``) into
    ``<project>.tech_great_expectations`` and return the copy's FQN
    (``pinned_source_fqn``).

    The copy is what a run reads instead of the moving source, so runs that
    share it see identical inputs. Its data is the source as of the start
    of the copy job; ``pinned_at`` only names the copy and groups the copies
    of one run, so callers pass the same ``pinned_at`` to every source they
    pin. Copies of several sources start seconds apart.

    The copy keeps the source's partitioning and clustering, and carries:

    * ``expiration_timestamp`` = now + ``expiration_days``;
    * labels ``dit_artifact=source_pin``, ``dit_experiment_id``,
      ``dit_role``, ``dit_pin`` (the pin stamp) and ``dit_source_table``;
    * a description naming the source FQN, the filter, the pin and the copy
      job id (chosen before submission so the description can name it).

    Without a window the whole table is copied. The predicate is then
    ``TRUE``, or for a source partitioned on a column
    ``all_rows_predicate`` on that column, which BigQuery also accepts when
    the source requires a partition filter (``WHERE TRUE`` is rejected
    there) and which keeps the rows whose partition column is NULL. See
    ``_whole_table_predicate``, also for ingestion-time partitioning. The
    copy inherits the requirement through ``LIKE``. What stops an expensive
    full copy is the cost guard, not the partition filter.

    A source that is a view (read from the source's metadata) is copied with
    a plain ``CREATE TABLE ... AS SELECT``, because BigQuery refuses ``LIKE``
    on a view. The copy is a table of the rows the view returned at copy
    time, with the same name shape, labels, description, expiration and cost
    guard. What differs:

    * Whole (no window): no partitioning and no clustering, since a view has
      none to copy. The predicate is ``TRUE``. If a table behind the view
      requires a partition filter, BigQuery rejects that at the dry run and
      the caller passes a window.
    * Windowed: the predicate is the window's, on the view's column, and the
      copy is partitioned by month on that column
      (``_view_copy_partition_by``) so date-filtered readers still prune.
      Clustering is not carried over. Whether the read of the view itself
      prunes depends on the view's SQL; the cost guard reports it.

    Cost guard: the copy statement is dry-run first and refused with
    ``ValueError`` if it would process more than ``max_bytes``; the job
    also carries ``max_bytes`` as ``maximum_bytes_billed``. ``dry_run=True``
    stops after the check and creates nothing.

    There is no ``IF NOT EXISTS``: the pin stamp makes every run's names
    new, so an existing table means a reused stamp and the create fails.
    To reuse an earlier run's copies, recompute their names with
    ``pinned_source_fqn`` and check them with ``require_pinned_source``.
    """
    dest_table = pinned_source_fqn(
        source_table,
        experiment_id=experiment_id,
        role=role,
        pinned_at=pinned_at,
        window=window,
        project=project,
    )
    expiration = _utc_now() + timedelta(days=expiration_days)
    job_id = f"dit_pin_{uuid.uuid4().hex}"
    client = bigquery.Client(project=project)
    # One free metadata read: it tells a view from a table, and gives the
    # partition column for a pin without a window.
    source = client.get_table(source_table)
    is_view = source.table_type == _VIEW_TABLE_TYPE
    predicate = (
        window.predicate() if window is not None
        else _all_rows_predicate_of(source, source_table)
    )
    view_partition_by = (
        _view_copy_partition_by(source, source_table, window)
        if is_view and window is not None else None
    )
    labels = (
        ("dit_artifact", PIN_ARTIFACT_LABEL),
        ("dit_experiment_id", _label_value(experiment_id)),
        ("dit_role", _label_value(role)),
        ("dit_pin", format_pin_stamp(pinned_at)),
        ("dit_source_table", _label_value(source_table.rsplit(".", 1)[-1])),
    )
    view_lines = [
        "The source is a view: this table holds the rows it returned, "
        + (
            f"partitioned by {view_partition_by}, without clustering."
            if view_partition_by is not None
            else "without partitioning or clustering."
        )
    ] if is_view else []
    description = "\n".join([
        f"DIT pinned copy of a source {'view' if is_view else 'table'} "
        f"(data integration tests).",
        f"Source: {source_table}",
        *view_lines,
        _rows_line(window, predicate),
        f"Pinned at: {pinned_at.isoformat()}; the data is as of the start of "
        f"copy job {project}:{job_id}.",
        f"Experiment: {experiment_id}; role: {role}",
        f"Expires: {expiration.isoformat()}",
    ])
    ddl_kwargs = dict(
        source_table=source_table,
        dest_table=dest_table,
        predicate=predicate,
        labels=labels,
        description=description,
        expiration=expiration,
    )
    sql = (
        _view_pin_ddl(partition_by=view_partition_by, **ddl_kwargs) if is_view
        else _pin_ddl(**ddl_kwargs)
    )

    estimate = int(
        client.query(
            sql,
            job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False),
        ).total_bytes_processed
        or 0
    )
    logger.info(
        "pinning %s%s -> %s (%s): dry run estimates %.3f GB (cap %.1f GB)",
        source_table, " (a view)" if is_view else "", dest_table, predicate,
        estimate / 1e9, max_bytes / 1e9,
    )
    if estimate > max_bytes:
        raise ValueError(
            f"pinning {source_table} would process {estimate / 1e9:.1f} GB, above "
            f"the {max_bytes / 1e9:.1f} GB cap. Narrow the window, or raise the cap "
            f"deliberately."
        )
    if dry_run:
        logger.info("dry run: %s not created", dest_table)
        return dest_table

    # job_retry=None: the description names job_id, and BigQuery cannot
    # retry a job under the same id.
    client.query(
        sql,
        job_id=job_id,
        job_retry=None,
        job_config=bigquery.QueryJobConfig(maximum_bytes_billed=max_bytes),
    ).result()
    return dest_table


def require_pinned_source(dest_table: str, *, project: str = DEFAULT_PROJECT) -> str:
    """Return ``dest_table`` if it exists and carries the
    ``dit_artifact=source_pin`` (copy) or ``source_pin_view`` (time-travel
    view) label; raise ``ValueError`` otherwise.

    For reusing an earlier run's copies: the caller recomputes their names
    with ``pinned_source_fqn`` and checks each one here before any run reads
    it, so a missing or foreign table fails before any Dataflow job starts.
    """
    from google.cloud.exceptions import NotFound

    client = bigquery.Client(project=project)
    try:
        table = client.get_table(dest_table)
    except NotFound as exc:
        raise ValueError(
            f"pinned copy {dest_table} does not exist: it expired, or the pin "
            f"stamp, window, role or experiment id differ from the run that "
            f"created it"
        ) from exc
    artifact = (table.labels or {}).get("dit_artifact")
    if artifact not in (PIN_ARTIFACT_LABEL, PIN_VIEW_ARTIFACT_LABEL):
        raise ValueError(
            f"{dest_table} exists but is not a DIT source pin "
            f"(label dit_artifact={artifact!r})"
        )
    return dest_table


# --------------------------------------------------------------------------
# Output tables that must start empty
# --------------------------------------------------------------------------
#
# A workflow whose jobs read their own output tables as history (an
# incremental chain reading the state of the day before) must start each chain
# from empty tables: rows left by another run would be read as this run's
# history. Lifted from workflows/pipe_segment/ais.py (2026-12-02) when port
# visits' incremental mode became the second consumer.


def nonempty_tables(fqns: Sequence[str], *, project: str = DEFAULT_PROJECT) -> list[str]:
    """Those of ``fqns`` that exist and hold rows, in the given order. Free
    metadata reads (``get_table``), no query."""
    from google.cloud.exceptions import NotFound

    client = bigquery.Client(project=project)

    def rows(fqn: str) -> int:
        try:
            return client.get_table(fqn).num_rows or 0
        except NotFound:
            return 0

    return [fqn for fqn in fqns if rows(fqn) > 0]


def require_empty_tables(
    fqns: Sequence[str],
    *,
    why: str,
    nonempty=None,
    project: str = DEFAULT_PROJECT,
) -> None:
    """Raise ``SystemExit`` listing those of ``fqns`` that already hold rows,
    followed by ``why`` (what reads them, and how to get out of it).

    ``nonempty`` finds the tables holding rows; default :func:`nonempty_tables`.
    A caller passes its own module-level name when its tests patch it there.
    """
    found = (nonempty or nonempty_tables)(fqns, project=project)
    if found:
        raise SystemExit(
            "error: these output tables already hold rows:\n  " + "\n  ".join(found)
            + "\n" + why
        )


def dry_run_bytes(sql: str, *, project: str = DEFAULT_PROJECT) -> int:
    """Bytes ``sql`` would process, from a BigQuery dry run. Free; creates
    nothing; runs with the caller's identity, so it also checks that the
    tables can be read. Raises what BigQuery raises (an unreadable or missing
    table, a bad query). Billed from ``project``.

    Added 2026-12-10 for the dry run of ``workflows/encounters/ais.py``.
    """
    job = bigquery.Client(project=project).query(
        sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False),
    )
    return int(job.total_bytes_processed or 0)


# --------------------------------------------------------------------------
# Source pinning by time-travel view
# --------------------------------------------------------------------------
#
# A copy pins a source as of "now". A production-baseline test (PIPELINE-4703)
# must pin a source as of a moment in the PAST: the moment production read its
# inputs, and the moment it finished writing its output. A view over
# `SELECT * FROM src FOR SYSTEM_TIME AS OF <t>` does that without copying
# anything and works across organisations. It stays readable only while <t>
# is inside the source dataset's time-travel window (48 h to 168 h at GFW),
# after which queries through it fail. Readers need access to the source
# tables, since these are not authorized views.


def table_last_modified(table_fqn: str, *, project: str = DEFAULT_PROJECT) -> datetime:
    """``lastModifiedTime`` of ``table_fqn``, timezone-aware.

    For a view this is when its definition last changed, not when the tables
    beneath it did: it does not show a change of a view's data.
    """
    return bigquery.Client(project=project).get_table(table_fqn).modified


def check_time_travel(
    source_table: str,
    *,
    as_of: datetime,
    margin_hours: float,
    project: str = DEFAULT_PROJECT,
) -> datetime:
    """Return when ``as_of`` leaves ``source_table``'s time-travel window,
    and raise ``ValueError`` if that is less than ``margin_hours`` (the
    expected run duration) away, so a run cannot outlive the pins it reads.

    The window is the source dataset's ``max_time_travel_hours``
    (``DEFAULT_TIME_TRAVEL_HOURS`` when unset).
    """
    if as_of.tzinfo is None:
        raise ValueError(f"as_of must be timezone-aware, got {as_of!r}")
    now = _utc_now()
    if as_of > now:
        raise ValueError(f"as_of {as_of.isoformat()} is in the future")
    dataset = ".".join(source_table.split(".")[:2])
    hours = bigquery.Client(project=project).get_dataset(dataset).max_time_travel_hours
    window = timedelta(hours=int(hours) if hours else DEFAULT_TIME_TRAVEL_HOURS)
    deadline = as_of + window
    if now + timedelta(hours=margin_hours) >= deadline:
        raise ValueError(
            f"{source_table} as of {as_of.isoformat()} leaves time travel at "
            f"{deadline.isoformat()} ({dataset} keeps {window}), less than the "
            f"{margin_hours} h this run needs. Pin a newer production run, or copy "
            f"the source manually while it is still readable."
        )
    return deadline


def pin_view_into_experiment(
    source_table: str,
    *,
    experiment_id: str,
    role: str,
    as_of: datetime,
    window: SourceWindow | None = None,
    expiration_days: int = 7,
    max_bytes: int = DEFAULT_PIN_MAX_BYTES,
    dry_run: bool = False,
    project: str = DEFAULT_PROJECT,
) -> str:
    """Create a view of ``source_table`` (or its ``window``) as of ``as_of``
    in ``<project>.tech_great_expectations`` and return its FQN
    (``pinned_source_fqn``, stamped with ``as_of``).

    The DDL is ``CREATE VIEW IF NOT EXISTS <fqn> OPTIONS(...) AS SELECT *
    FROM <src> FOR SYSTEM_TIME AS OF TIMESTAMP(<as_of>) WHERE <predicate>``.
    ``IF NOT EXISTS`` is safe here, unlike for copies: source, ``as_of`` and
    window are all in the name, so a view of that name always has the same
    definition and reruns are idempotent.

    The predicate is the window's, or without a window the one that selects
    every row (``_whole_table_predicate``): ``TRUE``, or for a source
    partitioned on a column ``all_rows_predicate`` on that column. That one
    lives in the view's definition, so a plain ``SELECT`` over the view
    works even when the source requires a partition filter, and a reader's
    own filter on the partition column still prunes.

    Labels match the copies' (``dit_artifact=source_pin_view``); the
    description names the source, the filter and ``as_of``.

    Cost guard: the full read through the view is dry-run and refused with
    ``ValueError`` above ``max_bytes``, so reading a large source in full is
    a deliberate choice of cap. ``dry_run=True`` stops after the check and
    creates nothing. Callers check ``check_time_travel`` first.

    ``as_of`` must be whole seconds, the precision of the stamp in the name.
    """
    if as_of.microsecond:
        raise ValueError(
            f"as_of must be whole seconds (the pin stamp's precision), got {as_of.isoformat()}"
        )
    dest_table = pinned_source_fqn(
        source_table,
        experiment_id=experiment_id,
        role=role,
        pinned_at=as_of,
        window=window,
        project=project,
    )
    expiration = _utc_now() + timedelta(days=expiration_days)
    client = bigquery.Client(project=project)
    predicate = (
        window.predicate() if window is not None
        else _whole_table_predicate(client, source_table)
    )
    as_of_utc = as_of.astimezone(timezone.utc).isoformat()
    select = (
        f"SELECT * FROM `{source_table}` FOR SYSTEM_TIME AS OF TIMESTAMP('{as_of_utc}') "
        f"WHERE {predicate}"
    )
    labels = (
        ("dit_artifact", PIN_VIEW_ARTIFACT_LABEL),
        ("dit_experiment_id", _label_value(experiment_id)),
        ("dit_role", _label_value(role)),
        ("dit_pin", format_pin_stamp(as_of)),
        ("dit_source_table", _label_value(source_table.rsplit(".", 1)[-1])),
    )
    label_list = ", ".join(
        f"({_sql_string_literal(k)}, {_sql_string_literal(v)})" for k, v in labels
    )
    description = "\n".join([
        "DIT pinned time-travel view of a source table (data integration tests).",
        f"Source: {source_table}",
        _rows_line(window, predicate),
        f"As of: {as_of_utc}",
        f"Experiment: {experiment_id}; role: {role}",
        f"Expires: {expiration.isoformat()} (unreadable earlier once {as_of_utc} "
        f"leaves the source dataset's time-travel window)",
    ])
    sql = (
        f"CREATE VIEW IF NOT EXISTS `{dest_table}` "
        f"OPTIONS("
        f"expiration_timestamp=TIMESTAMP('{expiration.isoformat()}'), "
        f"labels=[{label_list}], "
        f"description={_sql_string_literal(description)}) "
        f"AS {select}"
    )

    estimate = int(
        client.query(
            select,
            job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False),
        ).total_bytes_processed
        or 0
    )
    logger.info(
        "pinning view %s -> %s (as of %s, %s): a full read is estimated at "
        "%.1f GB (cap %.1f GB)",
        source_table, dest_table, as_of_utc, predicate, estimate / 1e9, max_bytes / 1e9,
    )
    if estimate > max_bytes:
        raise ValueError(
            f"reading {source_table} as of {as_of_utc} in full would process "
            f"{estimate / 1e9:.1f} GB, above the {max_bytes / 1e9:.1f} GB cap. "
            f"Raise the cap deliberately if the run needs the full read."
        )
    if dry_run:
        logger.info("dry run: view %s not created", dest_table)
        return dest_table
    client.query(sql).result()
    return dest_table


# --------------------------------------------------------------------------
# Expiry of DIT's output tables (owner decision 2026-12-03)
# --------------------------------------------------------------------------
#
# The tables the pipelines write for a run get an expiry, as the pinned input
# copies do (those keep their own 7 days). One expiry per run record: the size
# of the record's largest table chooses the days, and every output of the
# record, views included, gets the same expiration_timestamp. A view then
# never outlives its table, and the run cache's TTL (dit.cache.expires_at_for,
# the earliest expiry of a row's outputs) equals the tables' lifetime.

#: Days an output keeps by the size of its record's largest table: ``(bytes,
#: days)`` pairs. The largest threshold the table exceeds chooses; a record
#: that exceeds none keeps :data:`DEFAULT_OUTPUT_EXPIRATION_DAYS`. Edit here to
#: change the rule.
OUTPUT_EXPIRATION_BY_SIZE: tuple[tuple[int, int], ...] = ((2**40, 7),)

#: Days for a record whose largest table exceeds no threshold of
#: :data:`OUTPUT_EXPIRATION_BY_SIZE`.
DEFAULT_OUTPUT_EXPIRATION_DAYS = 30

#: ``Table.table_type`` of a view: it has no size of its own.
_VIEW = "VIEW"

#: The only dataset whose tables DIT gives an expiry: every DIT artifact lives
#: there (working agreement). An output name comes from ``--dest-dataset`` and
#: a user-supplied ``--suffix``, so outside it a name could be an existing
#: table that is not DIT's; giving that one an expiry would delete it later.
EXPIRY_DATASET = f"{DEFAULT_PROJECT}.{CANONICAL_DATASET}"


def output_expiration_days(
    sizes: Iterable[int | None],
    *,
    by_size: Sequence[tuple[int, int]] = OUTPUT_EXPIRATION_BY_SIZE,
    default: int = DEFAULT_OUTPUT_EXPIRATION_DAYS,
) -> int:
    """The days a run record's outputs keep, from its tables' sizes in bytes.
    Pure.

    The largest size counts (``None``, an unknown size, counts as 0): the
    largest threshold of ``by_size`` it exceeds chooses the days, else
    ``default``. With the defaults: more than 1 TiB, 7 days; else 30.
    """
    largest = max((size or 0 for size in sizes), default=0)
    return next(
        (days for threshold, days in sorted(by_size, reverse=True) if largest > threshold),
        default,
    )


@dataclasses.dataclass(frozen=True)
class OutputExpiration:
    """What :func:`set_output_expiration` did, per table.

    ``expires`` (UTC) is the expiry every table of ``tables`` now has;
    ``days`` how it was chosen (``overridden`` when the caller fixed it);
    ``largest_bytes`` the size of the largest table read, views left out.
    The other names got no expiry: ``missing`` do not exist (or were dropped
    in between), ``outside`` are not in :data:`EXPIRY_DATASET` and were not
    touched, ``failed`` holds ``(name, error)`` for the rest."""

    expires: datetime
    days: int
    overridden: bool
    largest_bytes: int
    tables: tuple[str, ...]
    missing: tuple[str, ...]
    outside: tuple[str, ...] = ()
    failed: tuple[tuple[str, str], ...] = ()


def _dataset_of(fqn: str) -> str | None:
    """``project.dataset`` of a plain ``project.dataset.table`` name, else
    ``None``. A table part with ``$`` (a partition decorator, ``t$20201231``)
    is not a plain table, so it counts as outside and is never touched."""
    parts = fqn.split(".")
    plain = len(parts) == 3 and all(parts) and "$" not in parts[2]
    return f"{parts[0]}.{parts[1]}" if plain else None


def _describe_error(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"


# What one table's update came to: ("set" | "missing" | "failed", error or "").
_Outcome = tuple[str, str]


def set_output_expiration(
    fqns: Sequence[str],
    *,
    days: int | None = None,
    now: datetime | None = None,
    client: bigquery.Client | None = None,
    project: str = DEFAULT_PROJECT,
    dataset: str = EXPIRY_DATASET,
) -> OutputExpiration:
    """Give the outputs of one run record one expiry: ``now`` (UTC) plus
    ``days``, or plus :func:`output_expiration_days` of their sizes when
    ``days`` is ``None``.

    Only names in ``dataset`` (``project.dataset``, by default the DIT
    dataset) are touched; the others are listed in ``outside`` and neither
    read nor changed. Reads each table's metadata (``get_table``:
    ``num_bytes``, ``table_type``); a view's size is not counted, since it has
    none. Sets ``expires`` with ``update_table(table, ["expires"])`` (a
    ``tables.patch`` of ``expirationTime``, which BigQuery accepts for views as
    for tables).

    Each table is handled on its own, so one failure leaves the others set: a
    name that does not exist, at the read or at the update (dropped in
    between), goes to ``missing``; a precondition failure at the update (the
    table changed since it was read, e.g. a job still writing) is retried once
    after a fresh read; any other error goes to ``failed`` with its message.
    Callers that log the outcome go through ``dit.workflow.expire_outputs``.
    """
    if days is not None and days < 1:
        raise ValueError(f"days must be >= 1; got {days}")
    from google.cloud.exceptions import NotFound, PreconditionFailed

    unique = list(dict.fromkeys(fqns))
    inside = [fqn for fqn in unique if _dataset_of(fqn) == dataset]
    outside = tuple(fqn for fqn in unique if _dataset_of(fqn) != dataset)
    client = client or bigquery.Client(project=project)

    def read(fqn: str) -> tuple[bigquery.Table | None, _Outcome | None]:
        try:
            return client.get_table(fqn), None
        except NotFound:
            return None, ("missing", "")
        except Exception as exc:  # per table, by contract
            return None, ("failed", _describe_error(exc))

    def update(fqn: str, table: bigquery.Table, expires: datetime, retry: bool) -> _Outcome:
        table.expires = expires
        try:
            client.update_table(table, ["expires"])
            return "set", ""
        except NotFound:
            return "missing", ""
        except PreconditionFailed as exc:
            if not retry:
                return "failed", _describe_error(exc)
            fresh, problem = read(fqn)
            return problem or update(fqn, fresh, expires, retry=False)
        except Exception as exc:  # per table, by contract
            return "failed", _describe_error(exc)

    reads = {fqn: read(fqn) for fqn in inside}
    found = {fqn: table for fqn, (table, _) in reads.items() if table is not None}
    # Only tables whose read succeeded count: a large table that failed its read
    # can leave the record at 30 days where it would have had 7.
    largest = max(
        (t.num_bytes or 0 for t in found.values() if t.table_type != _VIEW), default=0,
    )
    chosen = days if days is not None else output_expiration_days([largest])
    expires = (now or _utc_now()).astimezone(timezone.utc) + timedelta(days=chosen)
    outcomes: dict[str, _Outcome] = {
        fqn: problem if problem else update(fqn, table, expires, retry=True)
        for fqn, (table, problem) in reads.items()
    }
    return OutputExpiration(
        expires=expires,
        days=chosen,
        overridden=days is not None,
        largest_bytes=largest,
        tables=tuple(fqn for fqn, (status, _) in outcomes.items() if status == "set"),
        missing=tuple(fqn for fqn, (status, _) in outcomes.items() if status == "missing"),
        outside=outside,
        failed=tuple(
            (fqn, error) for fqn, (status, error) in outcomes.items() if status == "failed"
        ),
    )
