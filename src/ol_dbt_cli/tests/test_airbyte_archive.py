"""Tests for the choice of raw tables a unit's dlt cutover archives."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from ol_dbt_cli.commands import inventory as inventory_command
from ol_dbt_cli.lib.airbyte_archive import (
    ArchiveTable,
    active_connections,
    archive_tables,
    diff_tables,
    plan_unregister,
    raw_lake,
    unregister_tables,
)
from ol_dbt_cli.lib.glue_schema import CatalogEntry
from ol_dbt_cli.lib.inventory import RenderError, Unit, load_units

REAL_INVENTORY = Path(__file__).resolve().parents[3] / "ingestion" / "inventory"


def _connection(environment: str, streams: list[str], status: str = "active") -> dict[str, Any]:
    return {
        "environment": environment,
        "name": f"{environment} connection",
        "status": status,
        "sync_interval_hours": 6 if environment == "production" else None,
        "streams": streams,
    }


def _table(name: str, **extra: Any) -> dict[str, Any]:
    return {"name": name, "raw_table": f"raw__app__{name}", "sync_mode": "incremental_deduped_history", **extra}


def _unit(connections: list[dict[str, Any]], tables: list[dict[str, Any]], **extra: Any) -> Unit:
    data = {
        "deployment": "app",
        "layer": "app_postgres",
        "airbyte": {"source_kind": "source-postgres", "connections": connections},
        "tables": tables,
        **extra,
    }
    return Unit(path=Path("app__app_postgres.yml"), data=data)


def test_every_production_stream_is_archived_modeled_or_not() -> None:
    unit = _unit(
        [_connection("production", ["b", "a"]), _connection("production", ["c"], status="inactive")],
        [_table("a", modeled=True), _table("b", modeled=False), _table("c"), _table("qa_only")],
        dlt={"source_module": "ol_dlt.sources.app", "write_disposition": "replace"},
    )
    assert [table.raw_table for table in archive_tables(unit)] == [
        "raw__app__a",
        "raw__app__b",
        "raw__app__c",
    ]


def test_qa_connections_are_not_archived() -> None:
    unit = _unit(
        [_connection("production", ["a"]), _connection("qa", ["b"])],
        [_table("a"), _table("b")],
    )
    assert [table.raw_table for table in archive_tables(unit)] == ["raw__app__a"]


def test_history_excludes_carry_over_and_name_the_archive() -> None:
    unit = _unit(
        [_connection("production", ["a"])],
        [_table("a", history={"exclude_columns": ["extra_data"]})],
    )
    assert archive_tables(unit) == [ArchiveTable(raw_table="raw__app__a", exclude_columns=("extra_data",))]
    assert archive_tables(unit)[0].archive_table == "airbyte_archive__raw__app__a"
    assert archive_tables(unit)[0].as_arg() == {
        "raw_table": "raw__app__a",
        "exclude_columns": ["extra_data"],
        "primary_key": [],
        "dlt_appends": False,
    }


def test_the_primary_key_is_passed_for_the_archive_diff() -> None:
    unit = _unit(
        [_connection("production", ["a", "b"])],
        [_table("a", primary_key=[["id"]]), _table("b", primary_key=[["user_id"], ["course_id"]])],
    )
    assert [table.as_arg()["primary_key"] for table in archive_tables(unit)] == [["id"], ["user_id", "course_id"]]


def test_the_diff_reads_the_unit_tables_after_the_flip_removes_the_connections() -> None:
    flipped = Unit(
        path=Path("app__app_postgres.yml"),
        data={
            "deployment": "app",
            "layer": "app_postgres",
            "loader": "dlt",
            "dlt": {"source_module": "ol_dlt.sources.app", "write_disposition": "replace"},
            "tables": [_table("b", primary_key=[["id"]]), _table("a", primary_key=[["id"]])],
        },
    )
    assert [table.as_arg() for table in diff_tables(flipped)] == [
        {"raw_table": "raw__app__a", "exclude_columns": [], "primary_key": ["id"], "dlt_appends": False},
        {"raw_table": "raw__app__b", "exclude_columns": [], "primary_key": ["id"], "dlt_appends": False},
    ]


def test_the_diff_refuses_a_nested_key_path() -> None:
    unit = _unit([_connection("production", ["a"])], [_table("a", primary_key=[["data", "id"]])])
    with pytest.raises(RenderError, match="nested paths: raw__app__a"):
        diff_tables(unit)
    # The archive never reads the key, so it still copies the table.
    assert [table.raw_table for table in archive_tables(unit)] == ["raw__app__a"]


def test_an_appending_dlt_source_is_cut_over_like_any_other() -> None:
    # pyiceberg's append refuses data missing Airbyte's required columns just as
    # its overwrite does, so an appending source gets tables of its own and the
    # archive keeps what Airbyte appended.
    unit = _unit(
        [_connection("production", ["a"])],
        [_table("a", sync_mode="incremental_append", modeled=True)],
        dlt={"source_module": "ol_dlt.sources.app", "write_disposition": "append"},
    )
    # The comparison reads its raw side at the latest load per key, since an
    # appending source can load a key more than once. Both lists carry the flag.
    assert [(table.raw_table, table.dlt_appends) for table in archive_tables(unit)] == [("raw__app__a", True)]
    assert [(table.raw_table, table.dlt_appends) for table in diff_tables(unit)] == [("raw__app__a", True)]
    assert unregister_tables(unit) == ["raw__app__a"]


def test_active_connections_are_named_per_environment() -> None:
    unit = _unit(
        [
            _connection("production", ["a"]),
            _connection("production", ["b"], status="inactive"),
            _connection("qa", ["a"]),
        ],
        [_table("a"), _table("b")],
    )
    assert active_connections(unit, "production") == ["production connection"]
    assert active_connections(unit, "qa") == ["qa connection"]


def test_no_production_connection_fails() -> None:
    unit = _unit([_connection("qa", ["a"])], [_table("a")])
    with pytest.raises(RenderError, match="no production Airbyte connection"):
        archive_tables(unit)


def test_a_stream_with_no_table_entry_fails() -> None:
    unit = _unit([_connection("production", ["a", "missing"])], [_table("a")])
    with pytest.raises(RenderError, match="missing"):
        archive_tables(unit)


def test_next_cutover_unit_archives_every_production_stream() -> None:
    units = {unit.key: unit for unit in load_units(REAL_INVENTORY)}
    unit = units["micromasters/app_postgres"]
    streams = {
        stream
        for connection in unit.connections
        if connection["environment"] == "production"
        for stream in connection["streams"]
    }
    archived = archive_tables(unit)
    assert len(archived) == len(streams)
    assert all(table.raw_table.startswith("raw__micromasters__app__postgres__") for table in archived)
    # Every table the diff compares needs its key, or it falls back to row counts.
    assert [table.raw_table for table in archived if not table.primary_key] == []


BUCKET = "ol-data-lake-raw-production"


def _entry(location: str) -> CatalogEntry:
    return CatalogEntry(location=location, metadata_location=f"{location}/metadata/00001-a.metadata.json")


DLT_REPLACE = {"source_module": "ol_dlt.sources.app", "write_disposition": "replace"}


def test_unregister_covers_the_modeled_tables_before_and_after_the_flip() -> None:
    # `modeled` defaults to false in the unit schema, so a table may leave it out.
    tables = [_table("c", modeled=True), _table("a", modeled=True), _table("b", modeled=False), _table("d")]
    before = _unit([_connection("production", ["a", "b", "c", "d"])], tables, dlt=DLT_REPLACE)
    after = Unit(path=before.path, data={**before.data, "loader": "dlt", "airbyte": None})
    assert unregister_tables(before) == unregister_tables(after) == ["raw__app__a", "raw__app__c"]


def test_a_unit_with_no_dlt_source_is_refused() -> None:
    unit = _unit([_connection("production", ["a"])], [_table("a", modeled=True)])
    with pytest.raises(RenderError, match="no dlt source"):
        unregister_tables(unit)


def test_a_non_database_unit_is_refused() -> None:
    unit = _unit([_connection("production", ["a"])], [_table("a", modeled=True)], layer="api", dlt=DLT_REPLACE)
    with pytest.raises(RenderError, match="not a database unit"):
        unregister_tables(unit)


def test_only_entries_at_airbyte_locations_are_removed() -> None:
    airbyte = _entry(f"s3://{BUCKET}/raw__app__a")
    trailing_slash = _entry(f"s3://{BUCKET}/raw__app__b/")
    dlt = _entry(f"s3://{BUCKET}/app/ol_warehouse_production_raw/raw__app__c")
    plan = plan_unregister(
        ["raw__app__a", "raw__app__b", "raw__app__c", "raw__app__d"],
        {"raw__app__a": airbyte, "raw__app__b": trailing_slash, "raw__app__c": dlt},
        BUCKET,
    )
    assert plan.airbyte == {"raw__app__a": airbyte, "raw__app__b": trailing_slash}
    assert plan.elsewhere == {"raw__app__c": dlt}
    assert plan.absent == ["raw__app__d"]


def test_another_bucket_is_not_airbytes_location() -> None:
    entry = _entry("s3://ol-data-lake-raw-qa/raw__app__a")
    assert plan_unregister(["raw__app__a"], {"raw__app__a": entry}, BUCKET).elsewhere == {"raw__app__a": entry}


def test_raw_lake_names_follow_the_environment() -> None:
    assert raw_lake("production") == ("ol_warehouse_production_raw", BUCKET)
    assert raw_lake("qa") == ("ol_warehouse_qa_raw", "ol-data-lake-raw-qa")


def _inventory(tmp_path: Path, status: str) -> Path:
    unit = _unit(
        [_connection("production", ["a", "b"], status=status)],
        [_table("a", modeled=True), _table("b", modeled=True)],
        dlt=DLT_REPLACE,
    )
    (tmp_path / "units").mkdir()
    (tmp_path / "units" / unit.path.name).write_text(yaml.safe_dump(unit.data))
    return tmp_path


def _fake_glue(monkeypatch: pytest.MonkeyPatch, entries: dict[str, CatalogEntry]) -> list[str]:
    deleted: list[str] = []
    monkeypatch.setattr(inventory_command, "catalog_entries", lambda _database, _tables: dict(entries))
    monkeypatch.setattr(inventory_command, "delete_catalog_entries", lambda _database, tables: deleted.extend(tables))
    return deleted


def test_unregister_saves_each_entry_before_removing_and_keeps_earlier_backups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    inventory_dir = _inventory(tmp_path, status="inactive")
    backup = tmp_path / "entries.json"
    earlier = {"location": "x", "metadata_location": "y"}
    backup.write_text(
        json.dumps(
            {
                "ol_warehouse_production_raw": {"raw__app__earlier": earlier},
                "ol_warehouse_qa_raw": {"raw__app__a": earlier},
            }
        )
    )
    entries = {"raw__app__a": _entry(f"s3://{BUCKET}/raw__app__a")}
    deleted = _fake_glue(monkeypatch, entries)
    inventory_command.unregister_airbyte(
        "app/app_postgres", environment="production", backup=backup, execute=True, inventory_dir=inventory_dir
    )
    assert deleted == ["raw__app__a"]
    assert json.loads(backup.read_text()) == {
        "ol_warehouse_production_raw": {
            "raw__app__a": {
                "location": f"s3://{BUCKET}/raw__app__a",
                "metadata_location": f"s3://{BUCKET}/raw__app__a/metadata/00001-a.metadata.json",
            },
            "raw__app__earlier": earlier,
        },
        "ol_warehouse_qa_raw": {"raw__app__a": earlier},
    }
    assert not backup.with_name("entries.json.tmp").exists()


def test_unregister_dry_run_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inventory_dir = _inventory(tmp_path, status="active")
    backup = tmp_path / "entries.json"
    deleted = _fake_glue(monkeypatch, {"raw__app__a": _entry(f"s3://{BUCKET}/raw__app__a")})
    inventory_command.unregister_airbyte(
        "app/app_postgres", environment="production", backup=backup, inventory_dir=inventory_dir
    )
    assert deleted == []
    assert not backup.exists()


def test_unregister_refuses_while_a_connection_is_active(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inventory_dir = _inventory(tmp_path, status="active")
    deleted = _fake_glue(monkeypatch, {"raw__app__a": _entry(f"s3://{BUCKET}/raw__app__a")})
    with pytest.raises(SystemExit):
        inventory_command.unregister_airbyte(
            "app/app_postgres",
            environment="production",
            backup=tmp_path / "entries.json",
            execute=True,
            inventory_dir=inventory_dir,
        )
    assert deleted == []
