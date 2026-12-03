"""Which raw tables a unit's production cutover copies into the history layer.

A unit's first production dlt load replaces the tables Airbyte loaded, and raw
snapshot expiry then removes their older Iceberg snapshots. What Airbyte
accrued (keys deleted at the source, earlier versions in append tables) is in
no other table, so each table is copied into the history schema first
(INGESTION_INVENTORY_SPEC.md §10.4). The copy is made by the dbt macro
``archive_airbyte_raw_tables``; this module only decides what it copies.

It also decides which Airbyte tables leave the Glue catalog before the first
dlt load, which dlt cannot make into its own (see :func:`unregister_tables`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ol_dbt_cli.lib.glue_schema import CatalogEntry
from ol_dbt_cli.lib.inventory import DATABASE_LAYERS, RenderError, Unit, _tables_by_stream

ARCHIVE_PREFIX = "airbyte_archive__"


def active_connections(unit: Unit, environment: str) -> list[str]:
    """Return the names of the unit's connections in one environment still marked active.

    An archive taken while one of them still syncs can miss the rows of a sync
    that lands after its row-count check, so an archive waits until the unit's
    file records every connection loading that environment's lake as paused.

    :param unit: The inventory unit being archived.
    :param environment: The connection environment, ``production`` or ``qa``.
    :returns: The active connections' names.
    :rtype: list[str]
    """
    return [
        str(connection["name"])
        for connection in unit.connections
        if connection["environment"] == environment and connection["status"] == "active"
    ]


@dataclass(frozen=True)
class ArchiveTable:
    """One raw table to copy, the columns the copy leaves out, and its key."""

    raw_table: str
    exclude_columns: tuple[str, ...] = ()
    primary_key: tuple[str, ...] = ()

    @property
    def archive_table(self) -> str:
        return f"{ARCHIVE_PREFIX}{self.raw_table}"

    def as_arg(self) -> dict[str, Any]:
        """Return the table as the archive and diff macros' ``tables`` argument expects it."""
        return {
            "raw_table": self.raw_table,
            "exclude_columns": list(self.exclude_columns),
            "primary_key": list(self.primary_key),
        }


def archive_tables(unit: Unit) -> list[ArchiveTable]:
    """Return the raw tables a unit's production Airbyte connections load.

    Every stream of every production connection counts, active or not and
    modeled or not: snapshots cover modeled tables only, so for the rest the
    copy is the only record. A unit whose dlt source appends to the same tables
    gets none, because those tables go on holding every row Airbyte wrote.

    :param unit: The inventory unit being cut over.
    :returns: The tables to copy, ordered by raw table name.
    :rtype: list[ArchiveTable]
    :raises RenderError: When the unit has no production connection, or a
        stream has no table entry.
    """
    if _dlt_appends(unit):
        return []
    streams = {
        stream
        for connection in unit.connections
        if connection["environment"] == "production"
        for stream in connection["streams"]
    }
    if not streams:
        msg = f"{unit.key} has no production Airbyte connection, so there is nothing to archive"
        raise RenderError(msg)
    tables = _tables_by_stream(unit)
    missing = sorted(streams - tables.keys())
    if missing:
        msg = f"{unit.key}: production streams with no table entry: {', '.join(missing)}"
        raise RenderError(msg)
    return sorted((_archive_table(tables[stream]) for stream in streams), key=lambda table: table.raw_table)


def diff_tables(unit: Unit) -> list[ArchiveTable]:
    """Return the raw tables to compare with their archives after a unit's first dlt load.

    Every table the unit declares. The cutover change that flips the unit to
    ``loader: dlt`` also removes its ``airbyte:`` block (the validator requires
    one iff the other), so the connections that chose the archived tables are
    gone by the time the comparison runs. A table with no archive fails the
    comparison rather than being skipped.

    :param unit: The inventory unit cut over.
    :returns: The tables to compare, ordered by raw table name, or none for a
        unit whose dlt source appends, which has no archive.
    :rtype: list[ArchiveTable]
    :raises RenderError: When a table's key is a nested path, which the
        comparison cannot join on.
    """
    if _dlt_appends(unit):
        return []
    nested = sorted(
        str(table["raw_table"])
        for table in unit.tables
        if any(len(path) > 1 for path in table.get("primary_key") or [])
    )
    if nested:
        msg = (
            f"{unit.key}: the archive comparison joins on columns, and these keys are nested paths: {', '.join(nested)}"
        )
        raise RenderError(msg)
    return sorted((_archive_table(table) for table in unit.tables), key=lambda table: table.raw_table)


def _archive_table(table: dict[str, Any]) -> ArchiveTable:
    return ArchiveTable(
        raw_table=str(table["raw_table"]),
        exclude_columns=tuple((table.get("history") or {}).get("exclude_columns", [])),
        # Only the comparison reads the key, and diff_tables refuses a nested
        # path, so the first segment is the whole key column there.
        primary_key=tuple(path[0] for path in table.get("primary_key") or []),
    )


@dataclass(frozen=True)
class UnregisterPlan:
    """A unit's raw tables sorted by what the Glue catalog holds for each name."""

    airbyte: dict[str, CatalogEntry]
    absent: list[str]
    elsewhere: dict[str, CatalogEntry]


def raw_lake(environment: str) -> tuple[str, str]:
    """Return the Glue database and S3 bucket of an environment's raw lake.

    :param environment: ``production`` or ``qa``.
    :returns: The Glue database name and the bucket name.
    :rtype: tuple[str, str]
    """
    return f"ol_warehouse_{environment}_raw", f"ol-data-lake-raw-{environment}"


def unregister_tables(unit: Unit) -> list[str]:
    """Return the raw tables whose Airbyte catalog entries a unit's first dlt load needs gone.

    Airbyte's Iceberg tables declare ``_airbyte_raw_id``, ``_airbyte_extracted_at``,
    ``_airbyte_meta`` and ``_airbyte_generation_id`` required, and dlt's replace
    load overwrites through pyiceberg, which refuses data without a required
    column. With no entry under the name, dlt creates its own table under its
    source's prefix.

    Only the unit's modeled tables count, because those are the tables a
    database dlt source loads (ol_dlt's
    ``test_spec_matches_the_modeled_tables_of_the_inventory_unit``; MITx
    Online's source, which also loads its unmodeled tables, is already cut
    over). An unmodeled Airbyte table keeps its entry, so it stays readable as
    the archive left it instead of disappearing with nothing to replace it.
    The list is the same before and after the cutover change.

    :param unit: The inventory unit being cut over.
    :returns: The raw table names, sorted.
    :rtype: list[str]
    :raises RenderError: When the unit is not a database unit, whose source is
        not held to its modeled tables, has no ``dlt:`` block, so nothing would
        recreate the tables, or its dlt source appends, which keeps the Airbyte
        tables as the record.
    """
    if unit.data.get("layer") not in DATABASE_LAYERS:
        msg = f"{unit.key} is not a database unit, so its dlt source need not load its modeled tables"
        raise RenderError(msg)
    if not unit.data.get("dlt"):
        msg = f"{unit.key} has no dlt source, so nothing would recreate its raw tables"
        raise RenderError(msg)
    if _dlt_appends(unit):
        msg = f"{unit.key}'s dlt source appends to its Airbyte tables, which stay the record"
        raise RenderError(msg)
    return sorted(str(table["raw_table"]) for table in unit.tables if table.get("modeled", False))


def plan_unregister(tables: list[str], entries: dict[str, CatalogEntry], bucket: str) -> UnregisterPlan:
    """Sort a unit's tables by whether their catalog entry is Airbyte's.

    Airbyte writes each table at ``s3://<bucket>/<raw table>``; dlt writes under
    ``s3://<bucket>/<source>/<dataset>/<raw table>``. Only an entry at Airbyte's
    location is removed, so a second run, or one after the first dlt load, leaves
    dlt's tables alone.

    :param tables: The unit's raw table names.
    :param entries: The Glue entries found, by table name. A name with none is absent.
    :param bucket: The raw lake's bucket.
    :returns: The tables at Airbyte's location, those absent, and those elsewhere.
    :rtype: UnregisterPlan
    """
    airbyte: dict[str, CatalogEntry] = {}
    elsewhere: dict[str, CatalogEntry] = {}
    for table in tables:
        entry = entries.get(table)
        if entry is None:
            continue
        target = airbyte if entry.location.rstrip("/") == f"s3://{bucket}/{table}" else elsewhere
        target[table] = entry
    return UnregisterPlan(
        airbyte=airbyte, absent=[table for table in tables if table not in entries], elsewhere=elsewhere
    )


def _dlt_appends(unit: Unit) -> bool:
    return (unit.data.get("dlt") or {}).get("write_disposition") == "append"
