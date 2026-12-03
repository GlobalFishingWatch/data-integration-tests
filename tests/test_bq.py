"""Tests for ``dit.bq`` snapshot helpers.

Mock-based; no real BQ traffic. Both helpers shell out to
``bigquery.Client(...).query(sql).result()`` (with ``snapshot_dataset``
adding ``get_dataset`` + ``list_tables`` on top), so the tests assert on
the DDL string passed to ``client.query`` and on which tables the loop
visited.
"""

from __future__ import annotations

import dataclasses
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from google.cloud import bigquery

from dit.bq import (
    DEFAULT_PIN_MAX_BYTES,
    SourceWindow,
    all_rows_predicate,
    check_time_travel,
    derived_source_fqn,
    derived_source_into_experiment,
    format_pin_stamp,
    parse_pin_stamp,
    pin_source_into_experiment,
    pin_view_into_experiment,
    pinned_source_fqn,
    require_pinned_source,
    snapshot_dataset,
    snapshot_into_experiment,
    snapshot_table,
)


def _make_client_mock() -> MagicMock:
    client = MagicMock()
    client.query.return_value.result.return_value = None
    return client


def _captured_sql(client: MagicMock) -> str:
    assert client.query.call_count == 1, (
        f"expected exactly one query call, got {client.query.call_count}"
    )
    return client.query.call_args.args[0]


# -- snapshot_table ---------------------------------------------------------


def test_snapshot_table_plain_emits_clone_only() -> None:
    client = _make_client_mock()
    with patch("google.cloud.bigquery.Client", return_value=client) as ctor:
        snapshot_table(
            "world-fishing-827.src.tbl",
            "world-fishing-827.dst.tbl",
        )
    ctor.assert_called_once_with(project="world-fishing-827")
    sql = _captured_sql(client)
    assert "CREATE SNAPSHOT TABLE" in sql
    assert "IF NOT EXISTS" not in sql
    assert "`world-fishing-827.dst.tbl`" in sql
    assert "CLONE `world-fishing-827.src.tbl`" in sql
    assert "FOR SYSTEM_TIME AS OF" not in sql
    assert "OPTIONS(" not in sql


def test_snapshot_table_with_as_of() -> None:
    client = _make_client_mock()
    ts = datetime(2026, 5, 14, 12, 0, 0)
    with patch("google.cloud.bigquery.Client", return_value=client):
        snapshot_table(
            "p.src.t",
            "p.dst.t",
            as_of=ts,
        )
    sql = _captured_sql(client)
    assert f'FOR SYSTEM_TIME AS OF TIMESTAMP("{ts.isoformat()}")' in sql
    assert "OPTIONS(" not in sql


def test_snapshot_table_with_expiration() -> None:
    client = _make_client_mock()
    exp = datetime(2026, 6, 1, 0, 0, 0)
    with patch("google.cloud.bigquery.Client", return_value=client):
        snapshot_table(
            "p.src.t",
            "p.dst.t",
            expiration=exp,
        )
    sql = _captured_sql(client)
    assert f'OPTIONS(expiration_timestamp=TIMESTAMP("{exp.isoformat()}"))' in sql
    assert "FOR SYSTEM_TIME AS OF" not in sql


def test_snapshot_table_if_not_exists() -> None:
    client = _make_client_mock()
    with patch("google.cloud.bigquery.Client", return_value=client):
        snapshot_table(
            "p.src.t",
            "p.dst.t",
            if_not_exists=True,
        )
    sql = _captured_sql(client)
    assert "CREATE SNAPSHOT TABLE IF NOT EXISTS `p.dst.t`" in sql


def test_snapshot_table_as_of_and_expiration_both_present() -> None:
    client = _make_client_mock()
    as_of = datetime(2026, 5, 10)
    exp = datetime(2026, 7, 1)
    with patch("google.cloud.bigquery.Client", return_value=client):
        snapshot_table(
            "p.src.t",
            "p.dst.t",
            as_of=as_of,
            expiration=exp,
        )
    sql = _captured_sql(client)
    assert f'FOR SYSTEM_TIME AS OF TIMESTAMP("{as_of.isoformat()}")' in sql
    assert f'OPTIONS(expiration_timestamp=TIMESTAMP("{exp.isoformat()}"))' in sql
    # AS OF must precede OPTIONS in DDL grammar.
    assert sql.index("FOR SYSTEM_TIME") < sql.index("OPTIONS(")


def test_snapshot_table_custom_project() -> None:
    client = _make_client_mock()
    with patch("google.cloud.bigquery.Client", return_value=client) as ctor:
        snapshot_table("p.src.t", "p.dst.t", project="other-project")
    ctor.assert_called_once_with(project="other-project")


# -- snapshot_dataset -------------------------------------------------------


def _table_ref(table_id: str) -> SimpleNamespace:
    return SimpleNamespace(table_id=table_id)


def test_snapshot_dataset_lists_and_snapshots_each() -> None:
    client = MagicMock()
    client.get_dataset.return_value = MagicMock()

    def list_tables(dataset: str):
        if dataset == "p.src":
            return iter([_table_ref("a"), _table_ref("b"), _table_ref("c")])
        if dataset == "p.dst":
            return iter([])
        raise AssertionError(f"unexpected dataset: {dataset}")

    client.list_tables.side_effect = list_tables
    client.query.return_value.result.return_value = None

    with patch("google.cloud.bigquery.Client", return_value=client):
        created = snapshot_dataset("p.src", "p.dst")

    assert created == ["p.dst.a", "p.dst.b", "p.dst.c"]
    assert client.query.call_count == 3
    sqls = [call.args[0] for call in client.query.call_args_list]
    assert any("CLONE `p.src.a`" in s and "`p.dst.a`" in s for s in sqls)
    assert any("CLONE `p.src.b`" in s and "`p.dst.b`" in s for s in sqls)
    assert any("CLONE `p.src.c`" in s and "`p.dst.c`" in s for s in sqls)


def test_snapshot_dataset_filters_to_requested_tables() -> None:
    client = MagicMock()
    client.get_dataset.return_value = MagicMock()

    def list_tables(dataset: str):
        if dataset == "p.src":
            return iter([_table_ref("a"), _table_ref("b"), _table_ref("c")])
        if dataset == "p.dst":
            return iter([])
        raise AssertionError(f"unexpected dataset: {dataset}")

    client.list_tables.side_effect = list_tables
    client.query.return_value.result.return_value = None

    with patch("google.cloud.bigquery.Client", return_value=client):
        created = snapshot_dataset("p.src", "p.dst", tables=["a", "c"])

    assert created == ["p.dst.a", "p.dst.c"]
    assert client.query.call_count == 2


def test_snapshot_dataset_skips_existing_tables() -> None:
    client = MagicMock()
    client.get_dataset.return_value = MagicMock()

    def list_tables(dataset: str):
        if dataset == "p.src":
            return iter([_table_ref("a"), _table_ref("b")])
        if dataset == "p.dst":
            return iter([_table_ref("a")])
        raise AssertionError(f"unexpected dataset: {dataset}")

    client.list_tables.side_effect = list_tables
    client.query.return_value.result.return_value = None

    with patch("google.cloud.bigquery.Client", return_value=client):
        created = snapshot_dataset("p.src", "p.dst")

    assert created == ["p.dst.b"]
    assert client.query.call_count == 1
    sql = client.query.call_args.args[0]
    assert "CLONE `p.src.b`" in sql


def test_snapshot_dataset_raises_when_dest_missing() -> None:
    from google.cloud.exceptions import NotFound

    client = MagicMock()
    client.get_dataset.side_effect = NotFound("nope")

    with patch("google.cloud.bigquery.Client", return_value=client):
        with pytest.raises(ValueError, match="destination dataset does not exist"):
            snapshot_dataset("p.src", "p.dst")

    client.list_tables.assert_not_called()
    client.query.assert_not_called()


def test_snapshot_dataset_forwards_as_of_and_expiration() -> None:
    client = MagicMock()
    client.get_dataset.return_value = MagicMock()

    def list_tables(dataset: str):
        if dataset == "p.src":
            return iter([_table_ref("a")])
        if dataset == "p.dst":
            return iter([])
        raise AssertionError(f"unexpected dataset: {dataset}")

    client.list_tables.side_effect = list_tables
    client.query.return_value.result.return_value = None

    as_of = datetime(2026, 5, 10)
    exp = datetime(2026, 7, 1)

    with patch("google.cloud.bigquery.Client", return_value=client):
        snapshot_dataset("p.src", "p.dst", as_of=as_of, expiration=exp)

    sql = client.query.call_args.args[0]
    assert f'FOR SYSTEM_TIME AS OF TIMESTAMP("{as_of.isoformat()}")' in sql
    assert f'OPTIONS(expiration_timestamp=TIMESTAMP("{exp.isoformat()}"))' in sql


# -- snapshot_into_experiment ----------------------------------------------
#
# The helper composes:
#   * a dest FQN under <project>.tech_great_expectations using a deterministic
#     naming convention (sanitised experiment_id + role + source table name);
#   * an expiration_timestamp computed from _utc_now() + expiration_days;
#   * a delegation to snapshot_table with if_not_exists=(if_existing=="skip").
# Tests pin all four mechanical pieces; the underlying snapshot_table DDL
# emission is exercised by the tests above.


_FIXED_NOW = datetime(2026, 6, 8, 12, 0, 0, tzinfo=timezone.utc)


def test_snapshot_into_experiment_default_dest_and_expiration() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="cross_version",
        )
    expected_dest = (
        "world-fishing-827.tech_great_expectations."
        "dit_exp_exp1_cross_version_tbl"
    )
    assert dest == expected_dest

    sql = _captured_sql(client)
    assert "CREATE SNAPSHOT TABLE IF NOT EXISTS" in sql, sql  # default if_existing="skip"
    assert f"`{expected_dest}` CLONE `world-fishing-827.src_ds.tbl`" in sql

    # Default 7-day expiration -> 2026-06-15T12:00:00+00:00
    expected_exp_ts = '2026-06-15T12:00:00+00:00'
    assert f'OPTIONS(expiration_timestamp=TIMESTAMP("{expected_exp_ts}"))' in sql


def test_snapshot_into_experiment_sanitises_hyphenated_experiment_id() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="pipeline-1465",
            role="cross_version",
        )
    assert "dit_exp_pipeline_1465_cross_version_tbl" in dest
    assert "pipeline-1465" not in dest  # hyphen must be sanitised


def test_snapshot_into_experiment_sanitises_hyphenated_role() -> None:
    """``role`` is sanitised the same way as ``experiment_id`` so a
    caller-supplied label containing hyphens doesn't produce a dest
    table id that needs special quoting."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="cross-version",  # hyphenated
        )
    assert "dit_exp_exp1_cross_version_tbl" in dest
    assert "cross-version" not in dest  # hyphen must be sanitised


def test_snapshot_into_experiment_strips_source_fqn_to_table_name() -> None:
    """source_table_name is the last `.`-separated component."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = snapshot_into_experiment(
            "some-project.some_ds.research_messages",
            experiment_id="exp1",
            role="outage_pre",
        )
    assert dest.endswith(".dit_exp_exp1_outage_pre_research_messages")


def test_snapshot_into_experiment_threads_as_of() -> None:
    client = _make_client_mock()
    as_of = datetime(2026, 5, 14, 12, 0, 0, tzinfo=timezone.utc)
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="cross_version",
            as_of=as_of,
        )
    sql = _captured_sql(client)
    assert f'FOR SYSTEM_TIME AS OF TIMESTAMP("{as_of.isoformat()}")' in sql


def test_snapshot_into_experiment_if_existing_fail_drops_if_not_exists() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="cross_version",
            if_existing="fail",
        )
    sql = _captured_sql(client)
    assert sql.startswith("CREATE SNAPSHOT TABLE `"), sql  # no IF NOT EXISTS
    assert "IF NOT EXISTS" not in sql


def test_snapshot_into_experiment_if_existing_skip_includes_if_not_exists() -> None:
    """Explicit ``if_existing="skip"`` matches the default."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="cross_version",
            if_existing="skip",
        )
    sql = _captured_sql(client)
    assert "CREATE SNAPSHOT TABLE IF NOT EXISTS" in sql


def test_snapshot_into_experiment_custom_expiration_days() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        snapshot_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="cross_version",
            expiration_days=30,
        )
    sql = _captured_sql(client)
    # 2026-06-08T12:00:00Z + 30d = 2026-07-08T12:00:00+00:00
    assert 'OPTIONS(expiration_timestamp=TIMESTAMP("2026-07-08T12:00:00+00:00"))' in sql


def test_snapshot_into_experiment_custom_project_threads_through() -> None:
    """``project`` controls both the BQ client target AND the dest FQN."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client) as ctor,
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = snapshot_into_experiment(
            "gfw-int-vms-v3.pipe_vms_v3_internal.research_messages",
            experiment_id="exp1",
            role="outage_pre",
            project="gfw-int-vms-v3",  # cross-org dodge path
        )
    ctor.assert_called_once_with(project="gfw-int-vms-v3")
    assert dest.startswith("gfw-int-vms-v3.tech_great_expectations.")
    sql = _captured_sql(client)
    assert "`gfw-int-vms-v3.tech_great_expectations.dit_exp_exp1_outage_pre_research_messages`" in sql


# -- derived_source_into_experiment ---------------------------------------
#
# Same shape as the snapshot_into_experiment block above: mock the BQ
# client, assert dest FQN naming + DDL string + expiration. The naming
# convention is shared so the two helpers compose without collision when
# the caller keeps `role` values disjoint per layer.


def test_derived_source_into_experiment_default_view_and_expiration() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = derived_source_into_experiment(
            "world-fishing-827.src_ds.messages_positions",
            experiment_id="exp1",
            role="outage_pre_filtered",
            where_clause="DATE(timestamp) NOT BETWEEN '2020-08-25' AND '2020-08-26'",
        )
    expected_dest = (
        "world-fishing-827.tech_great_expectations."
        "dit_exp_exp1_outage_pre_filtered_messages_positions"
    )
    assert dest == expected_dest

    sql = _captured_sql(client)
    assert sql.startswith("CREATE VIEW IF NOT EXISTS"), sql
    assert f"`{expected_dest}`" in sql
    assert "AS SELECT * FROM `world-fishing-827.src_ds.messages_positions`" in sql
    assert "WHERE DATE(timestamp) NOT BETWEEN '2020-08-25' AND '2020-08-26'" in sql
    # Default 7-day expiration -> 2026-06-15T12:00:00+00:00
    assert 'OPTIONS(expiration_timestamp=TIMESTAMP("2026-06-15T12:00:00+00:00"))' in sql


@pytest.mark.parametrize("project", ["world-fishing-827", "gfw-int-vms-v3"])
def test_derived_source_fqn_names_what_derived_source_into_experiment_creates(project) -> None:
    """The pure name helper (a run record lists the view before it exists)
    agrees with the helper that creates it, sanitisation included."""
    client = _make_client_mock()
    with patch("google.cloud.bigquery.Client", return_value=client):
        created = derived_source_into_experiment(
            "p.d.port_visits_state_sfx_2_bfd_inc", experiment_id="pr-184",
            role="state-20201231", where_clause="TRUE", project=project,
        )
    named = derived_source_fqn(
        "p.d.port_visits_state_sfx_2_bfd_inc", experiment_id="pr-184",
        role="state-20201231", project=project,
    )
    assert named == created == (
        f"{project}.tech_great_expectations."
        "dit_exp_pr_184_state_20201231_port_visits_state_sfx_2_bfd_inc"
    )


def test_derived_source_into_experiment_materialise_true_emits_create_table() -> None:
    """``materialise=True`` switches the DDL verb from VIEW to TABLE; rest
    of the SQL (dest FQN, OPTIONS, SELECT body, WHERE) is byte-identical."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        derived_source_into_experiment(
            "world-fishing-827.src_ds.messages_positions",
            experiment_id="exp1",
            role="outage_pre_filtered",
            where_clause="DATE(timestamp) IS NOT NULL",
            materialise=True,
        )
    sql = _captured_sql(client)
    assert sql.startswith("CREATE TABLE IF NOT EXISTS"), sql
    assert "CREATE VIEW" not in sql
    # Materialised tables honour expiration_timestamp identically.
    assert 'OPTIONS(expiration_timestamp=TIMESTAMP("2026-06-15T12:00:00+00:00"))' in sql


def test_derived_source_into_experiment_sanitises_hyphenated_experiment_id() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = derived_source_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="pipeline-1465",
            role="outage_pre_filtered",
            where_clause="TRUE",
        )
    assert "dit_exp_pipeline_1465_outage_pre_filtered_tbl" in dest
    assert "pipeline-1465" not in dest


def test_derived_source_into_experiment_sanitises_hyphenated_role() -> None:
    """``role`` sanitisation mirrors ``snapshot_into_experiment`` so a
    hyphenated label doesn't produce a dest table id needing quoting."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = derived_source_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="outage-pre-filtered",
            where_clause="TRUE",
        )
    assert "dit_exp_exp1_outage_pre_filtered_tbl" in dest
    assert "outage-pre-filtered" not in dest


def test_derived_source_into_experiment_where_clause_interpolated_verbatim() -> None:
    """``where_clause`` is the caller's SQL fragment, dropped into the DDL
    after ``WHERE``. No quoting / no escaping by the helper. Pin this
    behaviour explicitly so a future "be helpful and add quoting" change
    can't silently rewrite the caller's SQL."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        derived_source_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="role",
            where_clause="ssvid IN ('123','456') AND DATE(timestamp) > '2020-01-01'",
        )
    sql = _captured_sql(client)
    assert "WHERE ssvid IN ('123','456') AND DATE(timestamp) > '2020-01-01'" in sql


def test_derived_source_into_experiment_strips_source_fqn_to_table_name() -> None:
    """source_table_name is the last `.`-separated component."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = derived_source_into_experiment(
            "some-project.some_ds.research_messages",
            experiment_id="exp1",
            role="outage_pre_filtered",
            where_clause="TRUE",
        )
    assert dest.endswith(".dit_exp_exp1_outage_pre_filtered_research_messages")


def test_derived_source_into_experiment_if_existing_fail_drops_if_not_exists() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        derived_source_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="role",
            where_clause="TRUE",
            if_existing="fail",
        )
    sql = _captured_sql(client)
    assert sql.startswith("CREATE VIEW `"), sql  # no IF NOT EXISTS
    assert "IF NOT EXISTS" not in sql


def test_derived_source_into_experiment_custom_expiration_days() -> None:
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        derived_source_into_experiment(
            "world-fishing-827.src_ds.tbl",
            experiment_id="exp1",
            role="role",
            where_clause="TRUE",
            expiration_days=30,
        )
    sql = _captured_sql(client)
    # 2026-06-08T12:00:00Z + 30d = 2026-07-08T12:00:00+00:00
    assert 'OPTIONS(expiration_timestamp=TIMESTAMP("2026-07-08T12:00:00+00:00"))' in sql


def test_derived_source_into_experiment_custom_project_threads_through() -> None:
    """``project`` controls both the BQ client target AND the dest FQN."""
    client = _make_client_mock()
    with (
        patch("google.cloud.bigquery.Client", return_value=client) as ctor,
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        dest = derived_source_into_experiment(
            "gfw-int-vms-v3.pipe_vms_v3_internal.research_messages",
            experiment_id="exp1",
            role="outage_pre_filtered",
            where_clause="TRUE",
            project="gfw-int-vms-v3",
        )
    ctor.assert_called_once_with(project="gfw-int-vms-v3")
    assert dest.startswith("gfw-int-vms-v3.tech_great_expectations.")
    sql = _captured_sql(client)
    assert "`gfw-int-vms-v3.tech_great_expectations.dit_exp_exp1_outage_pre_filtered_research_messages`" in sql


# -- pin_source_into_experiment ---------------------------------------------

_PINNED_AT = datetime(2026, 10, 22, 17, 15, 0, tzinfo=timezone.utc)
_WINDOW = SourceWindow(column="timestamp", start=date(2026, 9, 1), end=date(2026, 10, 1))


def _source_table(**api_fields) -> bigquery.Table:
    """Source-table metadata as ``client.get_table`` returns it, built from
    the REST fields that describe partitioning (no BigQuery call)."""
    return bigquery.Table.from_api_repr({
        "tableReference": {"projectId": "p", "datasetId": "d", "tableId": "t"},
        **api_fields,
    })


_UNPARTITIONED = _source_table()
#: Production port visits since pipe-anchorages v5.0.1.
_REQUIRES_FILTER = _source_table(
    timePartitioning={"type": "MONTH", "field": "end_timestamp"},
    requirePartitionFilter=True,
)
_ALL_END_TIMESTAMPS = "(`end_timestamp` IS NULL OR `end_timestamp` IS NOT NULL)"


def _make_pin_client_mock(
    estimate: int = 5 * 10**9, source: bigquery.Table = _UNPARTITIONED,
) -> MagicMock:
    """First ``query`` call is the dry run (returns ``estimate`` bytes), the
    second the copy itself. ``source`` is the source table's metadata, read
    only when a pin has no window."""
    client = MagicMock()
    client.query.return_value.total_bytes_processed = estimate
    client.query.return_value.result.return_value = None
    client.get_table.return_value = source
    return client


def _pin(client: MagicMock, **overrides) -> str:
    kwargs = dict(
        experiment_id="pipeline-4690",
        role="cross_version",
        pinned_at=_PINNED_AT,
        window=_WINDOW,
    )
    kwargs.update(overrides)
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        return pin_source_into_experiment(
            "gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions", **kwargs,
        )


def test_pin_stamp_round_trips_and_is_lowercase() -> None:
    stamp = format_pin_stamp(_PINNED_AT)
    assert stamp == "20261022t171500z"
    assert parse_pin_stamp(stamp) == _PINNED_AT
    assert parse_pin_stamp(stamp.upper()) == _PINNED_AT


def test_pin_stamp_rejects_naive_and_malformed_input() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        format_pin_stamp(datetime(2026, 10, 22, 17, 15))
    with pytest.raises(ValueError, match="invalid pin stamp"):
        parse_pin_stamp("2026-10-22T17:15:00Z")


def test_source_window_predicate_and_name() -> None:
    """DATE(column) prunes TIMESTAMP and DATE partition columns alike and
    matches the pipelines' own filters; the end is exclusive."""
    assert _WINDOW.predicate() == (
        "DATE(timestamp) >= '2026-09-01' AND DATE(timestamp) < '2026-10-01'"
    )
    assert _WINDOW.name_part() == "20260901_20261001"
    with pytest.raises(ValueError, match="must be after start"):
        SourceWindow(column="timestamp", start=date(2026, 9, 1), end=date(2026, 9, 1))


def test_pinned_source_fqn_encodes_window_and_stamp() -> None:
    windowed = pinned_source_fqn(
        "gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions",
        experiment_id="pipeline-4690", role="cross_version",
        pinned_at=_PINNED_AT, window=_WINDOW,
    )
    whole = pinned_source_fqn(
        "global-fishing-watch.pipe_ais_v3_published.segs_activity",
        experiment_id="pipeline-4690", role="cross_version", pinned_at=_PINNED_AT,
    )
    assert windowed == (
        "world-fishing-827.tech_great_expectations."
        "dit_exp_pipeline_4690_cross_version_messages_positions_20260901_20261001_20261022t171500z"
    )
    assert whole == (
        "world-fishing-827.tech_great_expectations."
        "dit_exp_pipeline_4690_cross_version_segs_activity_all_20261022t171500z"
    )


def test_pin_emits_create_table_like_with_overrides() -> None:
    """LIKE keeps partitioning and clustering; labels and description are
    replaced (LIKE would otherwise carry the source's), partition expiration
    cleared, and no IF NOT EXISTS (a name collision means a reused stamp)."""
    client = _make_pin_client_mock()
    dest = _pin(client)

    assert client.query.call_count == 2
    dry_sql = client.query.call_args_list[0].args[0]
    sql = client.query.call_args_list[1].args[0]
    assert dry_sql == sql
    source = "gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions"
    assert sql.startswith(f"CREATE TABLE `{dest}` LIKE `{source}` ")
    assert "IF NOT EXISTS" not in sql
    assert "expiration_timestamp=TIMESTAMP('2026-06-15T12:00:00+00:00')" in sql
    assert "partition_expiration_days=NULL" in sql
    assert "('dit_artifact', 'source_pin')" in sql
    assert "('dit_experiment_id', 'pipeline-4690')" in sql
    assert "('dit_role', 'cross_version')" in sql
    assert "('dit_pin', '20261022t171500z')" in sql
    assert "('dit_source_table', 'messages_positions')" in sql
    assert "Source: gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions" in sql
    assert sql.endswith(
        "AS SELECT * FROM `gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions` "
        "WHERE DATE(timestamp) >= '2026-09-01' AND DATE(timestamp) < '2026-10-01'"
    )


def test_pin_description_names_the_job_it_submits() -> None:
    client = _make_pin_client_mock()
    _pin(client)

    copy_call = client.query.call_args_list[1]
    job_id = copy_call.kwargs["job_id"]
    assert job_id.startswith("dit_pin_")
    assert copy_call.kwargs["job_retry"] is None  # a retry cannot reuse the id
    assert f"copy job world-fishing-827:{job_id}." in copy_call.args[0]


def test_pin_without_window_copies_the_whole_table() -> None:
    client = _make_pin_client_mock()
    dest = _pin(client, window=None)

    sql = client.query.call_args_list[1].args[0]
    assert dest.endswith("_messages_positions_all_20261022t171500z")
    assert sql.endswith("WHERE TRUE")
    assert "Rows: all (no filter)" in sql
    client.get_table.assert_called_once_with(
        "gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions"
    )


# -- whole-table pins of partitioned sources ---------------------------------
#
# A pin without a window must select every row. ``WHERE TRUE`` does, but
# BigQuery rejects it on a table that requires a partition filter, so
# column-partitioned sources get a predicate that names the partition column
# and still excludes nothing. Copies and views share the rule.

_PIN_HELPERS = pytest.mark.parametrize("pin", ["copy", "view"])


def _run_pin(pin: str, client: MagicMock, **overrides) -> str:
    """Pin through the copy helper or the view helper."""
    return _pin(client, **overrides) if pin == "copy" else _pin_view(client, **overrides)


def _pin_sql(pin: str, source: bigquery.Table, **overrides) -> tuple[MagicMock, str]:
    """Dry-run a pin (without a window unless overridden) of a source with
    the metadata ``source``; return the client and the dry-run statement."""
    client = _make_pin_client_mock(source=source)
    _run_pin(pin, client, **{"window": None, "dry_run": True, **overrides})
    return client, client.query.call_args_list[0].args[0]


def test_all_rows_predicate_names_the_column_and_keeps_null_rows() -> None:
    """IS NULL OR IS NOT NULL is true for every row, including the rows whose
    partition column is NULL, which `col >= <anything>` would drop. The
    column is quoted, so a reserved word as a column name still parses."""
    assert all_rows_predicate("end_timestamp") == _ALL_END_TIMESTAMPS
    assert all_rows_predicate("date") == "(`date` IS NULL OR `date` IS NOT NULL)"


@_PIN_HELPERS
def test_whole_table_pin_of_a_source_that_requires_a_partition_filter(pin: str) -> None:
    client, sql = _pin_sql(pin, _REQUIRES_FILTER)

    assert sql.endswith(f"WHERE {_ALL_END_TIMESTAMPS}")
    assert "WHERE TRUE" not in sql
    client.get_table.assert_called_once()


@_PIN_HELPERS
def test_whole_table_pin_does_not_depend_on_the_requirement_being_set(pin: str) -> None:
    """A pipeline can switch require_partition_filter on for an existing
    table. The predicate follows the partition column, which cannot change,
    so a view's definition stays fixed by its name and a view pinned before
    the switch stays readable after it."""
    not_required = _source_table(timePartitioning={"type": "MONTH", "field": "end_timestamp"})
    _, sql = _pin_sql(pin, not_required)

    assert sql.endswith(f"WHERE {_ALL_END_TIMESTAMPS}")


@_PIN_HELPERS
def test_whole_table_pin_of_an_integer_range_partitioned_source(pin: str) -> None:
    by_range = _source_table(
        rangePartitioning={
            "field": "bucket", "range": {"start": "0", "end": "10", "interval": "1"},
        },
        requirePartitionFilter=True,
    )
    _, sql = _pin_sql(pin, by_range)

    assert sql.endswith("WHERE (`bucket` IS NULL OR `bucket` IS NOT NULL)")


@_PIN_HELPERS
def test_whole_table_pin_of_an_unpartitioned_source_or_a_view_stays_where_true(pin: str) -> None:
    _, sql = _pin_sql(pin, _UNPARTITIONED)

    assert sql.endswith("WHERE TRUE")


@_PIN_HELPERS
def test_whole_table_pin_of_an_ingestion_time_source(pin: str) -> None:
    """No partition column exists, only the _PARTITIONTIME pseudo-column,
    which SELECT * does not carry. Without the requirement WHERE TRUE works
    as before; with it the pin is refused before any query, and the message
    names the way out."""
    _, sql = _pin_sql(pin, _source_table(timePartitioning={"type": "DAY"}))
    assert sql.endswith("WHERE TRUE")

    required = _source_table(timePartitioning={"type": "DAY"}, requirePartitionFilter=True)
    client = _make_pin_client_mock(source=required)
    with pytest.raises(ValueError, match="partitioned by ingestion time.*_PARTITIONTIME"):
        _run_pin(pin, client, window=None)
    client.query.assert_not_called()


@_PIN_HELPERS
def test_a_window_is_used_as_given_whatever_the_source_metadata_says(pin: str) -> None:
    """The source's partitioning never changes a window's predicate. The copy
    helper still reads the metadata once, to tell a view from a table; the
    time-travel view helper does not read it at all."""
    client, sql = _pin_sql(pin, _REQUIRES_FILTER, window=_WINDOW)

    assert sql.endswith("WHERE DATE(timestamp) >= '2026-09-01' AND DATE(timestamp) < '2026-10-01'")
    if pin == "copy":
        client.get_table.assert_called_once()
    else:
        client.get_table.assert_not_called()


# -- copies of view sources ---------------------------------------------------
#
# BigQuery refuses `CREATE TABLE ... LIKE` on a view ("Cannot CREATE TABLE
# LIKE ..., which is VIEW"), so a view is copied with a plain CTAS.

_VIEW_SOURCE = "world-fishing-827.pipe_ais_test_202408290000_published.identity_authorization"
_VIEW = _source_table(
    type="VIEW",
    view={"query": "SELECT * FROM `p.d.identity_authorization`"},
    schema={"fields": [
        {"name": "ssvid", "type": "STRING"},
        {"name": "authorized_from", "type": "TIMESTAMP"},
        {"name": "authorized_day", "type": "DATE"},
        {"name": "authorized_local", "type": "DATETIME"},
    ]},
)
_VIEW_WINDOW = SourceWindow(
    column="authorized_from", start=date(2020, 1, 1), end=date(2021, 1, 1),
)


def _pin_a_view(client: MagicMock, **overrides) -> str:
    kwargs = dict(
        experiment_id="xv", role="cross_version_fishing", pinned_at=_PINNED_AT, window=None,
    )
    kwargs.update(overrides)
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        return pin_source_into_experiment(_VIEW_SOURCE, **kwargs)


def test_pin_of_a_view_is_a_plain_ctas_without_like() -> None:
    """Same name shape, labels, expiration and no IF NOT EXISTS as a table's
    copy; no LIKE, and no partition option on an unpartitioned copy."""
    client = _make_pin_client_mock(source=_VIEW)
    dest = _pin_a_view(client)

    assert dest == (
        "world-fishing-827.tech_great_expectations."
        "dit_exp_xv_cross_version_fishing_identity_authorization_all_20261022t171500z"
    )
    dry_sql, sql = (call.args[0] for call in client.query.call_args_list)
    assert dry_sql == sql
    assert sql.startswith(
        f"CREATE TABLE `{dest}` "
        "OPTIONS(expiration_timestamp=TIMESTAMP('2026-06-15T12:00:00+00:00'), "
        "labels=[('dit_artifact', 'source_pin'), "
    )
    assert " LIKE " not in sql
    assert "PARTITION BY" not in sql
    assert "partition_expiration_days" not in sql
    assert "IF NOT EXISTS" not in sql
    assert "('dit_experiment_id', 'xv')" in sql
    assert "('dit_role', 'cross_version_fishing')" in sql
    assert "('dit_pin', '20261022t171500z')" in sql
    assert "('dit_source_table', 'identity_authorization')" in sql
    assert sql.endswith(f"AS SELECT * FROM `{_VIEW_SOURCE}` WHERE TRUE")
    client.get_table.assert_called_once_with(_VIEW_SOURCE)


def test_pin_of_a_view_says_so_in_the_description() -> None:
    client = _make_pin_client_mock(source=_VIEW)
    _pin_a_view(client)

    copy_call = client.query.call_args_list[1]
    sql = copy_call.args[0]
    assert "DIT pinned copy of a source view (data integration tests)." in sql
    assert "this table holds the rows it returned, without partitioning or clustering." in sql
    assert "Rows: all (no filter)" in sql
    assert f"copy job world-fishing-827:{copy_call.kwargs['job_id']}." in sql


def test_pin_of_a_view_keeps_the_dry_run_cap_and_the_billing_cap() -> None:
    client = _make_pin_client_mock(source=_VIEW)
    _pin_a_view(client, max_bytes=5 * 10**10)
    dry_config, copy_config = (
        call.kwargs["job_config"] for call in client.query.call_args_list
    )
    assert dry_config.dry_run is True
    assert copy_config.maximum_bytes_billed == 5 * 10**10

    client = _make_pin_client_mock(estimate=2 * 10**12, source=_VIEW)
    with pytest.raises(ValueError, match="above the 1000.0 GB cap"):
        _pin_a_view(client)
    assert client.query.call_count == 1  # the dry run only

    client = _make_pin_client_mock(source=_VIEW)
    _pin_a_view(client, dry_run=True)
    assert client.query.call_count == 1


@pytest.mark.parametrize(
    ("column", "partition_by"),
    [
        ("authorized_from", "TIMESTAMP_TRUNC(authorized_from, MONTH)"),
        ("authorized_day", "DATE_TRUNC(authorized_day, MONTH)"),
        ("authorized_local", "DATETIME_TRUNC(authorized_local, MONTH)"),
    ],
)
def test_windowed_pin_of_a_view_is_partitioned_by_month_on_the_window_column(
    column: str, partition_by: str,
) -> None:
    """A view has no partitioning to copy; the copy gets one on the column
    its readers filter on, so they still prune."""
    client = _make_pin_client_mock(source=_VIEW)
    window = dataclasses.replace(_VIEW_WINDOW, column=column)
    dest = _pin_a_view(client, window=window)

    sql = client.query.call_args_list[1].args[0]
    assert dest.endswith("_identity_authorization_20200101_20210101_20261022t171500z")
    assert sql.startswith(
        f"CREATE TABLE `{dest}` PARTITION BY {partition_by} "
        "OPTIONS(expiration_timestamp=TIMESTAMP('2026-06-15T12:00:00+00:00'), "
        "partition_expiration_days=NULL, labels=["
    )
    assert " LIKE " not in sql
    assert f"partitioned by {partition_by}, without clustering." in sql
    assert sql.endswith(
        f"AS SELECT * FROM `{_VIEW_SOURCE}` "
        f"WHERE DATE({column}) >= '2020-01-01' AND DATE({column}) < '2021-01-01'"
    )


@pytest.mark.parametrize(
    ("column", "reason"),
    [("ssvid", "a STRING column"), ("_PARTITIONTIME", "not a column of the view")],
)
def test_windowed_pin_of_a_view_needs_a_date_like_column(column: str, reason: str) -> None:
    client = _make_pin_client_mock(source=_VIEW)
    with pytest.raises(ValueError, match=f"cannot window the view .*{reason}"):
        _pin_a_view(client, window=dataclasses.replace(_VIEW_WINDOW, column=column))
    client.query.assert_not_called()


def test_a_table_source_keeps_the_like_copy_when_its_metadata_names_its_type() -> None:
    """`type: TABLE` (what the API returns for a table) takes the LIKE path."""
    client = _make_pin_client_mock(source=_source_table(type="TABLE"))
    _pin(client)

    sql = client.query.call_args_list[1].args[0]
    assert " LIKE `gfw-int-pipe-v3.pipe_ais_v3_internal.messages_positions` " in sql
    assert "DIT pinned copy of a source table (data integration tests)." in sql
    assert "The source is a view" not in sql


@_PIN_HELPERS
def test_whole_table_pin_description_says_the_predicate_excludes_nothing(pin: str) -> None:
    client = _make_pin_client_mock(source=_REQUIRES_FILTER)
    _run_pin(pin, client, window=None)

    ddl = client.query.call_args_list[1].args[0]
    assert f"Rows: all (WHERE {_ALL_END_TIMESTAMPS} excludes no row" in ddl
    assert "Rows: all (no filter)" not in ddl


def test_pin_dry_runs_first_and_caps_the_copy_job() -> None:
    client = _make_pin_client_mock()
    _pin(client, max_bytes=2 * 10**12)

    dry_config = client.query.call_args_list[0].kwargs["job_config"]
    copy_config = client.query.call_args_list[1].kwargs["job_config"]
    assert dry_config.dry_run is True
    assert copy_config.dry_run is not True
    assert copy_config.maximum_bytes_billed == 2 * 10**12


def test_pin_default_cap_is_one_terabyte() -> None:
    assert DEFAULT_PIN_MAX_BYTES == 10**12


def test_pin_above_the_cap_raises_before_creating_anything() -> None:
    client = _make_pin_client_mock(estimate=3_646_137_592_813)  # a month of prod messages
    with pytest.raises(ValueError, match="3646.1 GB, above the 1000.0 GB cap"):
        _pin(client)
    assert client.query.call_count == 1  # the dry run only


def test_pin_dry_run_creates_nothing() -> None:
    client = _make_pin_client_mock()
    dest = _pin(client, dry_run=True)

    assert client.query.call_count == 1
    assert client.query.call_args.kwargs["job_config"].dry_run is True
    assert dest.endswith("_20261022t171500z")


def test_pin_escapes_quotes_in_the_description_and_labels() -> None:
    client = _make_pin_client_mock()
    _pin(client, role="it's")

    sql = client.query.call_args_list[1].args[0]
    assert "role: it\\'s" in sql
    assert "('dit_role', 'it_s')" in sql


# -- require_pinned_source ---------------------------------------------------


def test_require_pinned_source_accepts_a_labelled_copy() -> None:
    client = MagicMock()
    client.get_table.return_value = SimpleNamespace(labels={"dit_artifact": "source_pin"})
    with patch("google.cloud.bigquery.Client", return_value=client):
        assert require_pinned_source("p.d.t") == "p.d.t"
    client.get_table.assert_called_once_with("p.d.t")


def test_require_pinned_source_rejects_missing_and_foreign_tables() -> None:
    from google.cloud.exceptions import NotFound

    client = MagicMock()
    client.get_table.side_effect = NotFound("gone")
    with patch("google.cloud.bigquery.Client", return_value=client):
        with pytest.raises(ValueError, match="does not exist"):
            require_pinned_source("p.d.t")

    client = MagicMock()
    client.get_table.return_value = SimpleNamespace(labels={"project": "ais"})
    with patch("google.cloud.bigquery.Client", return_value=client):
        with pytest.raises(ValueError, match="not a DIT source pin"):
            require_pinned_source("p.d.t")


def test_require_pinned_source_accepts_a_labelled_view() -> None:
    client = MagicMock()
    client.get_table.return_value = SimpleNamespace(labels={"dit_artifact": "source_pin_view"})
    with patch("google.cloud.bigquery.Client", return_value=client):
        assert require_pinned_source("p.d.v") == "p.d.v"


# -- time-travel views (pin_view_into_experiment, check_time_travel) --------

_AS_OF = datetime(2026, 6, 7, 7, 46, 26, tzinfo=timezone.utc)
_PROD_OUTPUT = "gfw-int-ais-datalake.port_visits_v1.port_visits"


def _pin_view(client: MagicMock, **overrides) -> str:
    kwargs = dict(experiment_id="pipeline-4690", role="production_output", as_of=_AS_OF)
    kwargs.update(overrides)
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        return pin_view_into_experiment(_PROD_OUTPUT, **kwargs)


def test_pin_view_emits_a_time_travel_view_named_after_as_of() -> None:
    """IF NOT EXISTS is safe for views: source, as_of and window are all in
    the name, so a view of that name always has the same definition.

    The source here is production's port-visits table, which requires a
    partition filter since pipe-anchorages v5.0.1: the whole-table view
    filters on the partition column inside its definition, so the dry run
    passes and a plain SELECT over the view needs no filter of its own."""
    client = _make_pin_client_mock(source=_REQUIRES_FILTER)
    dest = _pin_view(client)

    assert dest == (
        "world-fishing-827.tech_great_expectations."
        "dit_exp_pipeline_4690_production_output_port_visits_all_20260607t074626z"
    )
    assert client.query.call_count == 2
    sql = client.query.call_args_list[1].args[0]
    assert sql.startswith(f"CREATE VIEW IF NOT EXISTS `{dest}` OPTIONS(")
    assert "expiration_timestamp=TIMESTAMP('2026-06-15T12:00:00+00:00')" in sql
    assert "('dit_artifact', 'source_pin_view')" in sql
    assert "('dit_pin', '20260607t074626z')" in sql
    assert "('dit_source_table', 'port_visits')" in sql
    assert "As of: 2026-06-07T07:46:26+00:00" in sql
    select = (
        f"SELECT * FROM `{_PROD_OUTPUT}` "
        "FOR SYSTEM_TIME AS OF TIMESTAMP('2026-06-07T07:46:26+00:00') "
        f"WHERE {_ALL_END_TIMESTAMPS}"
    )
    assert sql.endswith(f"AS {select}")
    # The dry run is the view's own SELECT, so it fails exactly when a read
    # through the view would.
    assert client.query.call_args_list[0].args[0] == select
    client.get_table.assert_called_once_with(_PROD_OUTPUT)


def test_pin_view_windows_rows_and_dry_runs_the_select_it_wraps() -> None:
    client = _make_pin_client_mock()
    _pin_view(client, window=_WINDOW)

    dry_call, create_call = client.query.call_args_list
    assert dry_call.kwargs["job_config"].dry_run is True
    assert create_call.args[0].endswith(f"AS {dry_call.args[0]}")
    assert dry_call.args[0].endswith(
        "WHERE DATE(timestamp) >= '2026-09-01' AND DATE(timestamp) < '2026-10-01'"
    )


def test_pin_view_writes_as_of_in_utc() -> None:
    client = _make_pin_client_mock()
    _pin_view(client, as_of=_AS_OF.astimezone(timezone(timedelta(hours=2))))

    assert "AS OF TIMESTAMP('2026-06-07T07:46:26+00:00')" in client.query.call_args.args[0]


def test_pin_view_rejects_sub_second_as_of() -> None:
    """The name's stamp has second precision; two as_of values within one
    second would share a name but not a definition."""
    with pytest.raises(ValueError, match="whole seconds"):
        _pin_view(_make_pin_client_mock(), as_of=_AS_OF.replace(microsecond=500))


def test_pin_view_above_the_cap_raises_and_dry_run_creates_nothing() -> None:
    client = _make_pin_client_mock(estimate=1_150 * 10**9)
    with pytest.raises(ValueError, match="1150.0 GB, above the 1000.0 GB cap"):
        _pin_view(client)
    assert client.query.call_count == 1

    client = _make_pin_client_mock()
    _pin_view(client, dry_run=True)
    assert client.query.call_count == 1


def _dataset_client(hours) -> MagicMock:
    client = MagicMock()
    client.get_dataset.return_value = SimpleNamespace(max_time_travel_hours=hours)
    return client


def _check(client: MagicMock, *, as_of: datetime, margin_hours: float = 6.0) -> datetime:
    with (
        patch("google.cloud.bigquery.Client", return_value=client),
        patch("dit.bq._utc_now", return_value=_FIXED_NOW),
    ):
        return check_time_travel(
            "global-fishing-watch.pipe_ais_v3_published.segment_info",
            as_of=as_of, margin_hours=margin_hours,
        )


def test_check_time_travel_returns_the_deadline_from_the_dataset_window() -> None:
    client = _dataset_client("48")
    deadline = _check(client, as_of=_AS_OF)

    client.get_dataset.assert_called_once_with("global-fishing-watch.pipe_ais_v3_published")
    assert deadline == datetime(2026, 6, 9, 7, 46, 26, tzinfo=timezone.utc)


def test_check_time_travel_refuses_a_run_that_would_outlive_the_window() -> None:
    """28.2 h of a 48 h window are used up; a 20 h margin does not fit."""
    with pytest.raises(ValueError, match="leaves time travel at 2026-06-09T07:46:26"):
        _check(_dataset_client(48), as_of=_AS_OF, margin_hours=20)


def test_check_time_travel_defaults_to_seven_days() -> None:
    deadline = _check(_dataset_client(None), as_of=_AS_OF)
    assert deadline == datetime(2026, 6, 14, 7, 46, 26, tzinfo=timezone.utc)


def test_check_time_travel_rejects_naive_and_future_times() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        _check(_dataset_client(48), as_of=datetime(2026, 6, 7, 7, 46, 26))
    with pytest.raises(ValueError, match="in the future"):
        _check(_dataset_client(48), as_of=datetime(2026, 6, 9, tzinfo=timezone.utc))


# --- output tables that must start empty (lifted from pipe_segment/ais.py) -------------

class _MetadataClient:
    """``get_table`` only: ``missing`` raises NotFound, ``held`` has 7 rows."""

    def __init__(self, project):
        self.project = project
        self.queries = []

    def get_table(self, fqn):
        from google.cloud.exceptions import NotFound

        if fqn.endswith("missing"):
            raise NotFound("no such table")
        return SimpleNamespace(num_rows=7 if fqn.endswith("held") else 0)

    def query(self, sql):  # pragma: no cover - must never be called
        raise AssertionError("nonempty_tables must not run a query")


def test_nonempty_tables_reads_metadata_only_and_keeps_order() -> None:
    from dit import bq as dit_bq

    with patch.object(bigquery, "Client", _MetadataClient):
        assert dit_bq.nonempty_tables(
            ["p.d.b_held", "p.d.missing", "p.d.empty", "p.d.a_held"],
        ) == ["p.d.b_held", "p.d.a_held"]


def test_require_empty_tables_lists_the_tables_and_says_why() -> None:
    from dit import bq as dit_bq

    seen = []

    def finder(fqns, **kwargs):
        seen.append((list(fqns), kwargs))
        return [fqn for fqn in fqns if fqn.endswith("held")]

    with pytest.raises(SystemExit) as exc:
        dit_bq.require_empty_tables(["p.d.x", "p.d.y_held"], why="Because.", nonempty=finder)
    assert str(exc.value) == "error: these output tables already hold rows:\n  p.d.y_held\nBecause."
    assert seen == [(["p.d.x", "p.d.y_held"], {"project": "world-fishing-827"})]
    # Nothing held: no error.
    dit_bq.require_empty_tables(["p.d.x"], why="Because.", nonempty=finder)


def test_require_empty_tables_defaults_to_the_metadata_read() -> None:
    from dit import bq as dit_bq

    with (
        patch.object(bigquery, "Client", _MetadataClient),
        pytest.raises(SystemExit, match="p.d.held"),
    ):
        dit_bq.require_empty_tables(["p.d.held", "p.d.missing"], why="w")
