"""Which raw tables the load-side history guard checks, and how it reads dbt's answer.

A load that leaves a raw table short makes its raw history snapshot record a
delete for every missing key, and the history table cannot be rebuilt. The
snapshot-side guard (``raw_history_delete_guard``) fails such a snapshot run.
This is the load-side half: a ``history_load_not_short`` check on each raw table
a live, ``absence: deleted`` snapshot reads, and the snapshot's automation
condition waits for that check to pass against the latest load
(``raw_load_check_passed``). The check is defined here for every loader, so it
runs on the snapshot's engine through dbt: in the ``sync_and_stage_*`` run for
an Airbyte table, and in a run of its own after the load for a table another
code location loads (dlt, in data_loading), which has no dbt.

The counting is the dbt macro ``raw_history_load_guard``, so it reads the same
relations on the same engine as the snapshot, and trips on the same rule, vars and
per-table ``max_delete_fraction`` as the snapshot-side guard.

Kept apart from ``assets.history_load_guard`` so it can be tested without a
parsed manifest.
"""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from dagster import AssetCheckKey, AssetKey
from ol_dbt_cli.lib.inventory import Unit

from lakehouse.lib.non_airbyte_staging import AIRBYTE_LOADER

# The dbt source name of the raw tables, and so the first part of their keys.
RAW_DATA_SOURCE = "ol_warehouse_raw_data"
CHECK_NAME = "history_load_not_short"
# Each table's line from the raw_history_load_guard macro starts with this.
LOG_PREFIX = "raw_history_load_guard "


@dataclass(frozen=True)
class GuardedTable:
    """A raw table whose load the guard checks, and the snapshot it protects."""

    snapshot: str
    raw_table: str
    unique_key: tuple[str, ...]
    max_delete_fraction: float | None = None

    @property
    def raw_key(self) -> AssetKey:
        """The raw table's asset key, as the dbt source and loaders name it."""
        return AssetKey([RAW_DATA_SOURCE, self.raw_table])

    def macro_arg(self) -> dict[str, Any]:
        """Return this table's entry in the macro's ``tables`` argument."""
        return {
            "snapshot": self.snapshot,
            "raw_table": self.raw_table,
            "unique_key": list(self.unique_key),
            "max_delete_fraction": self.max_delete_fraction,
        }


def is_raw_history_snapshot(dbt_resource_props: Mapping[str, Any]) -> bool:
    """Whether a dbt node is one of the generated raw history snapshots.

    :param dbt_resource_props: the manifest node.
    :returns: True for a snapshot carrying ``raw_history`` meta.
    :rtype: bool
    """
    return (
        dbt_resource_props["resource_type"] == "snapshot"
        and "raw_history" in dbt_resource_props["config"]["meta"]
    )


def is_guarded_snapshot(dbt_resource_props: Mapping[str, Any]) -> bool:
    """Whether a dbt node is a raw history snapshot that records deletes.

    An ``absence: aged_out`` snapshot leaves a missing record as it was, so a
    short load writes nothing there that a later load cannot correct.

    :param dbt_resource_props: the manifest node.
    :returns: True for a generated raw history snapshot with ``absence: deleted``.
    :rtype: bool
    """
    return (
        is_raw_history_snapshot(dbt_resource_props)
        and dbt_resource_props["config"]["meta"]["raw_history"]["absence"] == "deleted"
    )


def snapshot_raw_table(dbt_resource_props: Mapping[str, Any]) -> str:
    """Return the raw table a raw history snapshot keeps the history of.

    The snapshot also reads its keyset table where it has one, so that source
    is left out.

    :param dbt_resource_props: the manifest node of a raw history snapshot.
    :returns: the raw table's name in the ``ol_warehouse_raw_data`` source.
    :rtype: str
    :raises ValueError: when the snapshot reads other than one raw table.
    """
    keyset = dbt_resource_props["config"]["meta"]["raw_history"].get("keyset_table")
    raw = []
    for dep in dbt_resource_props["depends_on"]["nodes"]:
        # source.<project>.<source name>.<table>
        kind, _, source, table = dep.split(".")
        if kind == "source" and source == RAW_DATA_SOURCE and table != keyset:
            raw.append(table)
    if len(raw) != 1:
        msg = (
            f"{dbt_resource_props['name']} reads {raw or 'no'} raw tables; "
            "expected exactly one"
        )
        raise ValueError(msg)
    return raw[0]


def non_airbyte_load_groups(units: Iterable[Unit]) -> dict[AssetKey, str]:
    """Group the raw tables of every unit not loaded by Airbyte by their unit.

    Their checks run in lakehouse, after the other code location's load,
    one check per unit.

    :param units: Parsed inventory units.
    :returns: each raw table's asset key, mapped to ``<deployment>__<layer>``.
    :rtype: dict[AssetKey, str]
    """
    return {
        AssetKey([RAW_DATA_SOURCE, table["raw_table"]]): (
            f"{unit.data['deployment']}__{unit.data['layer']}"
        )
        for unit in units
        if unit.data["loader"] != AIRBYTE_LOADER
        for table in unit.tables
    }


def load_check_key(dbt_resource_props: Mapping[str, Any]) -> AssetCheckKey:
    """Return the guard check a raw history snapshot waits on.

    The snapshot's gate passes for a key with no check behind it, which is
    a raw table no inventory unit or Airbyte group covers.

    :param dbt_resource_props: the manifest node of a raw history snapshot.
    :returns: the ``history_load_not_short`` check key on its raw table.
    :rtype: AssetCheckKey
    """
    raw_key = AssetKey([RAW_DATA_SOURCE, snapshot_raw_table(dbt_resource_props)])
    return AssetCheckKey(raw_key, CHECK_NAME)


def guarded_tables(manifest: Mapping[str, Any]) -> list[GuardedTable]:
    """Every raw table a live, delete-recording raw history snapshot reads.

    Only enabled snapshots are under ``nodes``; a unit not rolled out
    (``history.live: false``) generates disabled ones, so it gets no check.

    :param manifest: the parsed dbt manifest.
    :returns: one entry per guarded snapshot, sorted by snapshot name.
    :rtype: list[GuardedTable]
    """
    tables = []
    for node in manifest["nodes"].values():
        if not is_guarded_snapshot(node):
            continue
        unique_key = node["config"]["unique_key"]
        keys = [unique_key] if isinstance(unique_key, str) else unique_key
        tables.append(
            GuardedTable(
                snapshot=node["name"],
                raw_table=snapshot_raw_table(node),
                # raw_history_snapshot quotes a key that is not a plain lower-case
                # identifier before it reaches the config ("Id"), with the parse
                # target's quote. The macro quotes for the engine it runs on, so
                # it takes the bare name.
                unique_key=tuple(key.strip('"') for key in keys),
                max_delete_fraction=node["config"]["meta"]["raw_history"].get(
                    "max_delete_fraction"
                ),
            )
        )
    return sorted(tables, key=lambda table: table.snapshot)


def allowed_delete_snapshots(
    allow: Iterable[str], selected_nodes: Iterable[Mapping[str, Any]]
) -> list[str]:
    """Resolve a run's ``raw_history_allow_deletes`` to the snapshots it names.

    An entry is a guarded snapshot's name or its raw table's, so the name given
    to the load check's ``allow_short`` works here too. An entry that names no
    guarded snapshot in the run raises rather than being dropped: the operator
    would otherwise think the deletes were allowed while the guard still fails.

    :param allow: the run config's snapshot or raw table names.
    :param selected_nodes: the manifest nodes the run builds.
    :returns: the snapshot names, sorted, for the dbt var.
    :rtype: list[str]
    :raises ValueError: for an entry that names no guarded snapshot in the run.
    """
    snapshot_by_name = {}
    for node in selected_nodes:
        if is_guarded_snapshot(node):
            snapshot_by_name[node["name"]] = node["name"]
            snapshot_by_name[snapshot_raw_table(node)] = node["name"]
    if unknown := sorted(set(allow) - snapshot_by_name.keys()):
        msg = (
            "raw_history_allow_deletes names no raw history snapshot that records "
            f"deletes in this run: {', '.join(unknown)}"
        )
        raise ValueError(msg)
    return sorted({snapshot_by_name[name] for name in allow})


@dataclass(frozen=True)
class LoadCount:
    """One table's line from the macro."""

    snapshot: str
    raw_table: str
    loaded_keys: int
    snapshot_open_records: int | None
    missing_keys: int
    max_fraction: float
    min_count: int
    short: bool

    def describe(self) -> str:
        """Return a one-line account of the comparison, for the check's result."""
        if self.snapshot_open_records is None:
            return (
                f"{self.loaded_keys} keys loaded; {self.snapshot} has not run yet, "
                "so there is nothing to compare with"
            )
        verdict = "short" if self.short else "within the limit"
        return (
            f"{self.missing_keys} of the {self.snapshot_open_records} open records "
            f"in {self.snapshot} are missing from the load of {self.loaded_keys} "
            f"keys, {verdict} "
            f"(fails above {self.max_fraction} of them, unless no more than "
            f"{self.min_count} and under half)"
        )


def parse_load_counts(messages: Iterable[str]) -> dict[str, LoadCount]:
    """Read the macro's lines out of dbt's log messages, keyed by raw table.

    :param messages: the ``msg`` of each dbt log event.
    :returns: one count per table the macro reported.
    :rtype: dict[str, LoadCount]
    """
    counts = {}
    for message in messages:
        if message.startswith(LOG_PREFIX):
            count = LoadCount(**json.loads(message.removeprefix(LOG_PREFIX)))
            counts[count.raw_table] = count
    return counts
