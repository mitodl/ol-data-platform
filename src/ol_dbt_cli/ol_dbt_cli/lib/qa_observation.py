"""What the QA raw layer actually holds, per inventory table — RFC 12711 step 5.

The QA branch contract has two halves (docs/specs/QA_DATA_TOPOLOGY_SPEC.md §2).
Declarations contradicting the inventory need nothing but text. A declared
branch that is empty, or a mirror past its ``mirror_max_age_days``, needs an
observation of the QA lake, and CI holds no AWS credentials. So the
observation is taken out of band by ``ol-dbt inventory observe`` and committed
as ``ingestion/inventory/qa_observation.json``; ``ol-dbt validate`` reads the
file.

Emptiness comes from the current snapshot in each table's Iceberg metadata, not
from Glue ``UpdateTime``: the 2026-09-08 JSONL->Iceberg conversion rewrote
``UpdateTime`` on 2,354 QA tables, and converted empty shells have no snapshot
at all (spec §7, "How it was measured").
"""

from __future__ import annotations

import gzip
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from pyiceberg.schema import Schema

    from ol_dbt_cli.lib.inventory import Unit

OBSERVATION_FILENAME = "qa_observation.json"
QA_GLUE_DATABASE = "ol_warehouse_qa_raw"
QA_STRATEGIES = frozenset({"ingest", "mirror"})
"""The strategies under which QA holds a unit. Anything else is `omit`."""


def qa_strategy(unit: Unit) -> str | None:
    return (unit.data.get("strategies") or {}).get("qa")


_METADATA_FETCH_WORKERS = 16


@dataclass(frozen=True)
class TableState:
    present: bool
    iceberg: bool = False
    rows: int | None = None
    snapshot_at: datetime | None = None
    error: str | None = None
    """Why an Iceberg table's rows could not be counted, e.g. equality deletes."""

    def to_json(self) -> dict[str, Any]:
        data = asdict(self)
        data["snapshot_at"] = self.snapshot_at.isoformat() if self.snapshot_at else None
        if self.error is None:
            del data["error"]
        return data

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> TableState:
        snapshot_at = data.get("snapshot_at")
        return cls(
            present=data["present"],
            iceberg=data.get("iceberg", False),
            rows=data.get("rows"),
            snapshot_at=datetime.fromisoformat(snapshot_at) if snapshot_at else None,
            error=data.get("error"),
        )


@dataclass(frozen=True)
class Observation:
    glue_database: str
    observed_at: datetime
    tables: dict[str, TableState]


def observed_tables(units: list[Unit]) -> set[str]:
    """Raw tables of every unit a QA contract can legally declare."""
    return {str(table["raw_table"]) for unit in units if qa_strategy(unit) in QA_STRATEGIES for table in unit.tables}


def load_observation(path: Path) -> Observation | None:
    if not path.exists():
        return None
    raw = json.loads(path.read_text())
    return Observation(
        glue_database=raw["glue_database"],
        observed_at=datetime.fromisoformat(raw["observed_at"]),
        tables={name: TableState.from_json(state) for name, state in raw["tables"].items()},
    )


def render_observation(observation: Observation) -> str:
    """One table per line, so a refresh diffs as the tables whose state changed."""
    header = {
        "glue_database": observation.glue_database,
        "observed_at": observation.observed_at.isoformat(),
    }
    lines = [f"  {json.dumps(key)}: {json.dumps(value)}," for key, value in header.items()]
    entries = [
        f"    {json.dumps(name)}: {json.dumps(observation.tables[name].to_json(), sort_keys=True)}"
        for name in sorted(observation.tables)
    ]
    return "\n".join(["{", *lines, '  "tables": {', ",\n".join(entries), "  }", "}", ""])


def _read_metadata(s3: Any, location: str) -> dict[str, Any]:
    parsed = urlparse(location)
    body = s3.get_object(Bucket=parsed.netloc, Key=parsed.path.lstrip("/"))["Body"].read()
    if location.endswith(".gz") or ".gz." in location:
        body = gzip.decompress(body)
    return json.loads(body)


class UncountedTableError(Exception):
    """A table whose rows the observation can't count, for a reason it recognizes.

    Raised only for equality deletes, a snapshot missing a record total, and a
    schema with no column to scan. Anything else (corrupt metadata, an
    unreadable data file) is not one of these and aborts the observation, so it
    can't be recorded as an uncounted gap and waived.
    """

    def __init__(self, message: str, taken_at: datetime | None = None) -> None:
        super().__init__(message)
        self.taken_at = taken_at
        """The snapshot's time, when the snapshot was found before the count failed."""


@dataclass(frozen=True)
class _SnapshotSummary:
    records: int
    """``total-records``: every row in the snapshot's data files, deleted or not."""
    position_deletes: int
    taken_at: datetime


def _current_snapshot(metadata: dict[str, Any]) -> _SnapshotSummary | None:
    """Return the current snapshot's record totals and time, or ``None`` without one.

    The totals are optional summary statistics in the Iceberg spec. Defaulting
    any of them to 0 would miscount silently (a populated table recorded as
    empty could be baselined as a QA gap), so a snapshot without them can't be
    counted. Nor can one with equality deletes: an equality delete row can
    remove any number of rows, and pyiceberg cannot apply them in a scan. Both
    raise :class:`UncountedTableError` carrying the snapshot's time.
    """
    current = metadata.get("current-snapshot-id")
    for snapshot in metadata.get("snapshots") or []:
        if snapshot["snapshot-id"] == current:
            summary = snapshot.get("summary") or {}
            where = f"snapshot {current} of {metadata.get('location')}"
            taken_at = datetime.fromtimestamp(snapshot["timestamp-ms"] / 1000, tz=UTC)
            for statistic in ("total-records", "total-position-deletes", "total-equality-deletes"):
                if statistic not in summary:
                    msg = f"{where} has no {statistic} statistic"
                    raise UncountedTableError(msg, taken_at)
            if int(summary["total-equality-deletes"]):
                msg = f"{where} has equality deletes, so its row count cannot be read"
                raise UncountedTableError(msg, taken_at)
            return _SnapshotSummary(
                records=int(summary["total-records"]),
                position_deletes=int(summary["total-position-deletes"]),
                taken_at=taken_at,
            )
    return None


def _scan_row_count(metadata_location: str, region: str) -> int:
    """Count a table's live rows with its position deletes applied.

    ``DataScan.count`` takes ``record_count`` from the manifest for a data file
    no delete file touches, and reads only the files that have deletes, here
    one primitive column of them.
    """
    from pyiceberg.table import StaticTable  # noqa: PLC0415

    table = StaticTable.from_metadata(metadata_location, properties={"s3.region": region})
    column = _count_column(table.schema(), metadata_location)
    return table.scan(selected_fields=(column,)).count()


def _count_column(schema: Schema, location: str) -> str:
    """Pick the column a row-count scan reads: a top-level primitive one.

    A string or binary column can hold a whole JSON document per row, so one of
    another type is preferred, and the scan reads a few bytes a row instead.
    """
    from pyiceberg.types import BinaryType, StringType  # noqa: PLC0415

    primitives = [field for field in schema.fields if field.field_type.is_primitive]
    if not primitives:
        msg = f"{location} has no top-level primitive column to count its rows by"
        raise UncountedTableError(msg)
    return min(primitives, key=lambda field: isinstance(field.field_type, StringType | BinaryType)).name


def _live_rows(snapshot: _SnapshotSummary, scan: Callable[[], int]) -> int:
    """Return the snapshot's live row count, scanning only when the summary can't give it.

    ``total-records`` includes rows a position delete has removed: a Trino
    merge-on-read update leaves the old rows in place behind position deletes,
    so production's raw__global_alumni__bigquery__api_enrollments read 143,740
    total-records against 71,870 rows in a scan. Subtracting
    ``total-position-deletes`` is not exact either, because pyiceberg's
    overwrite keeps delete files whose data files it removed, so a replace load
    after such an update would leave the total too low, down to 0 or below.
    Hence the scan, which only tables with position deletes pay for.
    """
    return scan() if snapshot.position_deletes else snapshot.records


def observe_glue(tables: set[str], database: str = QA_GLUE_DATABASE, region: str = "us-east-1") -> Observation:
    """Read presence, row count and snapshot time for *tables* from Glue and S3.

    Glue stores table names lowercased, while some inventory names (salesforce)
    are mixed case, so the lookup is case-insensitive and the result is keyed by
    the inventory's spelling.

    A table whose rows can't be counted (equality deletes, a snapshot without
    its record totals, no primitive column to scan) is recorded with an
    ``error`` and its snapshot time instead of aborting the observation, so one
    such table doesn't hide every other table's state. AWS errors, corrupt
    metadata and unreadable data files still abort.
    """
    import boto3  # noqa: PLC0415

    glue = boto3.client("glue", region_name=region)
    s3 = boto3.client("s3", region_name=region)
    wanted = {name.lower(): name for name in tables}
    found: dict[str, dict[str, Any]] = {}
    for page in glue.get_paginator("get_tables").paginate(DatabaseName=database):
        for table in page["TableList"]:
            if table["Name"] in wanted:
                found[wanted[table["Name"]]] = table

    def state(name: str) -> TableState:
        table = found.get(name)
        if table is None:
            return TableState(present=False)
        params = table.get("Parameters") or {}
        if params.get("table_type", "").upper() != "ICEBERG":
            return TableState(present=True)
        location = params["metadata_location"]
        metadata = _read_metadata(s3, location)
        # An uncounted table keeps its snapshot time, so a stale mirror copy is
        # still caught when its rows can't be counted.
        try:
            snapshot = _current_snapshot(metadata)
        except UncountedTableError as error:
            return TableState(present=True, iceberg=True, snapshot_at=error.taken_at, error=str(error))
        if snapshot is None:
            return TableState(present=True, iceberg=True)
        try:
            rows = _live_rows(snapshot, lambda: _scan_row_count(location, region))
        except UncountedTableError as error:
            return TableState(present=True, iceberg=True, snapshot_at=snapshot.taken_at, error=str(error))
        return TableState(present=True, iceberg=True, rows=rows, snapshot_at=snapshot.taken_at)

    names = sorted(tables)
    with ThreadPoolExecutor(max_workers=_METADATA_FETCH_WORKERS) as pool:
        states = dict(zip(names, pool.map(state, names), strict=True))
    return Observation(glue_database=database, observed_at=datetime.now(tz=UTC), tables=states)


def holds_rows(state: TableState) -> bool:
    """Whether QA can serve the table: an Iceberg table whose current snapshot has rows."""
    return state.present and state.iceberg and bool(state.rows)


def uncounted_tables(observation: Observation) -> list[str]:
    """Return ``"<table>: <error>"`` for every table whose rows could not be counted."""
    return [f"{name}: {state.error}" for name, state in sorted(observation.tables.items()) if state.error]


def observation_drift(committed: Observation, live: Observation) -> list[str]:
    """Return how *live* differs from *committed* in ways the QA branch contract reads.

    The contract reads whether a table holds rows, whether its rows could be
    counted, and whether it is observed at all. Row counts and snapshot times
    move on every load, so a difference in those alone is not drift: a check on
    them would fail after every QA load and say nothing about whether the
    committed file is still right.
    """

    def describe(state: TableState) -> str:
        if state.error:
            return f"could not be counted ({state.error})"
        return f"holds {state.rows} rows" if holds_rows(state) else "holds no rows"

    def reading(state: TableState) -> bool | None:
        return None if state.error else holds_rows(state)

    findings: dict[str, str] = {}
    for name, after in live.tables.items():
        before = committed.tables.get(name)
        if before is None:
            findings[name] = f"not in the committed observation; QA {describe(after)}"
        elif reading(before) != reading(after):
            findings[name] = f"committed observation {describe(before)}, QA now {describe(after)}"
    for name in committed.tables.keys() - live.tables.keys():
        findings[name] = "in the committed observation, no longer an inventory table QA ingests or mirrors"
    return [f"{name}: {findings[name]}" for name in sorted(findings)]
