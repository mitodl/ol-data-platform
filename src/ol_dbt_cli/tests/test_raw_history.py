"""Tests for the raw history snapshot generator and its inventory rules."""

from __future__ import annotations

import copy
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from ol_dbt_cli.commands import inventory as inventory_command
from ol_dbt_cli.lib.inventory import (
    LEARNER_ACTIVITY_TABLES,
    RenderError,
    Unit,
    keyset_raw_tables,
    load_units,
    reconcile_dbt,
    reconcile_warehouse,
    validate_inventory,
)
from ol_dbt_cli.lib.raw_history import (
    DELETE_FILTER_MACRO_PATH,
    KEYSET_SOURCES_PATH,
    LOADER_COLUMN_PREFIXES,
    SECRET_PATTERNS,
    SNAPSHOT_DIR,
    history_tables,
    render_history,
    stale_history_files,
    write_history_files,
)
from ol_dbt_cli.lib.validation import Severity, ValidationReport
from ol_dbt_cli.lib.yaml_registry import YamlColumn, YamlSourceTable, collect_source_table_definitions

REPO_ROOT = Path(__file__).resolve().parents[3]
REAL_INVENTORY = REPO_ROOT / "ingestion" / "inventory"

PILOT_TABLES = {
    "cms_certificatepage",
    "cms_externalcoursepage",
    "cms_externalcoursepage_topics",
    "courses_courserun",
    "courses_coursetopic",
    "ecommerce_product",
    "ecommerce_productversion",
    "wagtailcore_page",
}

DB_UNIT: dict[str, Any] = {
    "schema_version": 1,
    "deployment": "mitxonline",
    "layer": "mysql",
    "scope": "scoped",
    "strategies": {"qa": "ingest", "local": "fixture"},
    "loader": "airbyte",
    "table_prefix": "raw__mitxonline__openedx__mysql__",
    "airbyte": {
        "source_kind": "source-mysql",
        "replication_method": "cursor",
        "connections": [
            {
                "environment": "production",
                "name": "MITx Online Open edX DB → S3 Data Lake",
                "status": "active",
                "sync_interval_hours": 12,
                "streams": ["auth_user", "course_overviews", "student_courseenrollment"],
            }
        ],
    },
    "tables": [
        {
            "name": "auth_user",
            "raw_table": "raw__mitxonline__openedx__mysql__auth_user",
            "sync_mode": "incremental_deduped_history",
            "cursor_field": ["id"],
            "primary_key": [["id"]],
            "modeled": True,
        },
        {
            "name": "course_overviews",
            "raw_table": "raw__mitxonline__openedx__mysql__course_overviews",
            "sync_mode": "full_refresh_overwrite",
            "primary_key": [["id"]],
            "modeled": True,
        },
        {
            "name": "student_courseenrollment",
            "raw_table": "raw__mitxonline__openedx__mysql__student_courseenrollment",
            "sync_mode": "full_refresh_overwrite",
            "modeled": True,
        },
    ],
}

FEED_UNIT: dict[str, Any] = {
    "schema_version": 1,
    "deployment": "youtube",
    "layer": "api",
    "scope": "scoped",
    "strategies": {"qa": "ingest", "local": "fixture"},
    "loader": "dlt",
    "table_prefix": "raw__youtube__api__",
    "history": {"absence": "deleted"},
    "dlt": {"source_module": "ol_dlt.sources.youtube", "write_disposition": "merge"},
    "tables": [
        {
            "name": "raw__youtube__api__videos",
            "raw_table": "raw__youtube__api__videos",
            "sync_mode": "full_refresh_overwrite_deduped",
            "primary_key": [["video_id"]],
            "modeled": True,
        }
    ],
}


def _unit(data: dict[str, Any], name: str = "unit.yml") -> Unit:
    return Unit(path=Path(name), data=data)


def _render(units: list[Unit], columns: dict[str, list[str]] | None = None) -> dict[Path, str]:
    """Render with a dbt source for every history table: *columns* by raw table, else only its key."""
    columns = columns or {}
    sources = {
        table.raw_table: YamlSourceTable(
            name=table.raw_table,
            source_name="ol_warehouse_raw_data",
            columns={
                name: YamlColumn(name=name, description=f"{name} column")
                for name in columns.get(table.raw_table, list(table.keys))
            },
        )
        for rows in history_tables(units).values()
        for table in rows
    }
    return render_history(units, sources)


def _by_name(units: list[Unit]) -> dict[str, Any]:
    return {table.name: table for rows in history_tables(units).values() for table in rows}


@pytest.fixture
def inventory(tmp_path: Path) -> Path:
    root = tmp_path / "inventory"
    (root / "units").mkdir(parents=True)
    (root / "schema").mkdir()
    (root / "schema" / "unit.schema.json").write_text((REAL_INVENTORY / "schema" / "unit.schema.json").read_text())
    (root / "vocabulary.yml").write_text((REAL_INVENTORY / "vocabulary.yml").read_text())
    return root


def _validate(root: Path, *units: tuple[str, dict[str, Any]]) -> ValidationReport:
    for name, data in units:
        (root / "units" / f"{name}.yml").write_text(yaml.safe_dump(data, sort_keys=False, allow_unicode=True))
    report = ValidationReport()
    validate_inventory(root, report)
    return report


def _errors(report: ValidationReport) -> list[str]:
    return [issue.message for issue in report.issues if issue.severity == Severity.ERROR]


class TestCommittedFiles:
    def test_generated_files_are_current(self) -> None:
        """A hand edit, or an inventory change not regenerated, fails here and in CI."""
        rendered = render_history(
            load_units(REAL_INVENTORY),
            collect_source_table_definitions(REPO_ROOT / "src" / "ol_dbt" / "models", "ol_warehouse_raw_data"),
        )
        assert stale_history_files(REPO_ROOT, rendered) == [], "Run `ol-dbt inventory history --write`."

    def test_column_rules_match_the_snapshot_macro(self) -> None:
        """The docs leave out what raw_history_snapshot leaves out; the two lists live apart."""
        macro = (REPO_ROOT / "src" / "ol_dbt" / "macros" / "raw_history_snapshot.sql").read_text()
        prefixes = re.search(r"set loader_prefixes = \[(.*?)\]", macro)
        patterns = re.search(r"macro raw_history_secret_patterns\(\) %}\s*{{ return\(\[(.*?)\]\)", macro)
        assert prefixes is not None
        assert patterns is not None
        assert tuple(re.findall(r"'([^']*)'", prefixes.group(1))) == LOADER_COLUMN_PREFIXES
        assert tuple(re.findall(r"'([^']*)'", patterns.group(1))) == SECRET_PATTERNS

    def test_real_scope(self) -> None:
        """360 tables: 339 on 2026-11-10, plus mitxonline courses_paidcourserun.

        Less mitx's five unmodeled assessment_ai* tables, plus zendesk macros once
        it synced incremental_deduped_history, plus ocw external_resources_externalresourcestate
        once it was modeled, plus micromasters roles_role, plus youtube transcripts
        once it was modeled, plus xpro wagtailcore_revision once it was modeled, less
        salesforce Opportunity and OpportunityLineItem when the unit was retired, plus xpro's
        five product page section tables once they were modeled, plus zendesk groups and
        ticket_fields once dlt replaced what Airbyte appended, plus superset's slices,
        dashboards, tables, dbs and ab_user once they were modeled, plus mitlearn's
        offeror, platform, channel and channel unit tables once they were modeled, plus
        keycloak user_entity once it was modeled, plus mitpe's and see's course pages and
        oll's API courses, plus zendesk's Help Center articles, sections and categories
        once they were modeled, less edxorg program_entitlement when the unit was retired.
        """
        selected = history_tables(load_units(REAL_INVENTORY))
        raw_tables = {table.raw_table for rows in selected.values() for table in rows}
        assert len(raw_tables) == 360  # noqa: PLR2004
        assert not raw_tables & LEARNER_ACTIVITY_TABLES

    def test_live_snapshots_are_the_cut_over_app_databases_podcasts_and_zendesk(self) -> None:
        """Renaming a pilot snapshot would orphan its production table."""
        selected = history_tables(load_units(REAL_INVENTORY))
        live = {table.snapshot_name for rows in selected.values() for table in rows if table.live}
        pilots = {f"snapshot_raw__xpro__app__postgres__{name}" for name in PILOT_TABLES}
        xpro = {table.snapshot_name for table in selected["xpro/app_postgres"]}
        mitxonline = {table.snapshot_name for table in selected["mitxonline/app_postgres"]}
        micromasters = {table.snapshot_name for table in selected["micromasters/app_postgres"]}
        mitlearn = {table.snapshot_name for table in selected["mitlearn/app_postgres"]}
        podcasts = {table.snapshot_name for table in selected["podcast/rss"]}
        zendesk = {table.snapshot_name for table in selected["zendesk/api"]}
        assert pilots <= xpro
        assert live == xpro | mitxonline | micromasters | mitlearn | podcasts | zendesk


class TestScope:
    def test_rule(self) -> None:
        selected = _by_name([_unit(DB_UNIT)])
        # No primary key, so not yet.
        assert set(selected) == {"auth_user", "course_overviews"}

    def test_opting_out(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][0]["history"] = {"in_scope": False, "reason": "too big"}
        assert "auth_user" not in _by_name([_unit(data)])

    def test_learner_activity_tables_are_out(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][0]["raw_table"] = "raw__mitxonline__openedx__mysql__courseware_studentmodule"
        assert "auth_user" not in _by_name([_unit(data)])

    def test_append_and_unmodeled_tables_are_out(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][0]["sync_mode"] = "incremental_append"
        data["tables"][1]["modeled"] = False
        assert _by_name([_unit(data)]) == {}


class TestSettings:
    def test_database_unit_defaults_to_deleted_and_off(self) -> None:
        table = _by_name([_unit(DB_UNIT)])["course_overviews"]
        assert (table.absence, table.live) == ("deleted", False)

    def test_table_live_overrides_the_unit(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"live": True}
        data["tables"][1]["history"] = {"live": False}
        selected = _by_name([_unit(data)])
        assert (selected["auth_user"].live, selected["course_overviews"].live) == (True, False)

    def test_incremental_database_table_gets_a_keyset_filter(self) -> None:
        spec = _by_name([_unit(DB_UNIT)])["auth_user"].delete_filter
        assert spec is not None
        assert (spec.kind, spec.key, spec.loader_time_column, spec.max_age_hours) == (
            "keyset",
            "id",
            "_airbyte_extracted_at",
            24,
        )

    def test_keyset_filter_has_no_lake_column_when_every_lake_uses_the_production_loader(self) -> None:
        spec = _by_name([_unit(DB_UNIT)])["auth_user"].delete_filter
        assert spec is not None
        assert spec.lake_loader_time_columns == ()

    def test_keyset_filter_names_the_column_of_a_lake_dlt_loads(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["dlt"] = {"source_module": "ol_dlt.sources.mitxonline_app", "write_disposition": "merge"}
        units = [_unit(data)]
        spec = _by_name(units)["auth_user"].delete_filter
        assert spec is not None
        assert spec.lake_loader_time_columns == (("qa", "_dlt_load_id"),)
        assert (
            "'raw__mitxonline__openedx__mysql__auth_user': {'kind': 'keyset', "
            "'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, "
            "'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},"
        ) in _render(units)[DELETE_FILTER_MACRO_PATH]

    def test_keyset_filter_names_the_lakes_the_unit_declares(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"keyset_lakes": ["qa", "local"]}
        units = [_unit(data)]
        spec = _by_name(units)["auth_user"].delete_filter
        assert spec is not None
        assert spec.keyset_lakes == ("local", "qa")
        assert "'keyset_lakes': ['local', 'qa']}," in _render(units)[DELETE_FILTER_MACRO_PATH]

    def test_keyset_snapshot_meta_names_its_keyset_and_lakes(self) -> None:
        """The lakehouse location starts these snapshots from the keyset, where it runs."""
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"keyset_lakes": ["qa"]}
        docs = yaml.safe_load(_render([_unit(data)])[SNAPSHOT_DIR / "_mitxonline__mysql__snapshots.yml"])
        meta = {snapshot["name"]: snapshot["config"]["meta"]["raw_history"] for snapshot in docs["snapshots"]}
        assert meta["snapshot_raw__mitxonline__openedx__mysql__auth_user"]["keyset_table"] == (
            "raw__mitxonline__openedx__mysql__auth_user__keyset"
        )
        assert meta["snapshot_raw__mitxonline__openedx__mysql__auth_user"]["keyset_lakes"] == ["qa"]
        assert "keyset_table" not in meta["snapshot_raw__mitxonline__openedx__mysql__course_overviews"]

    def test_full_read_needs_no_filter(self) -> None:
        assert _by_name([_unit(DB_UNIT)])["course_overviews"].delete_filter is None

    def test_dlt_merge_feed_reads_the_latest_load(self) -> None:
        spec = _by_name([_unit(FEED_UNIT)])["raw__youtube__api__videos"].delete_filter
        assert spec is not None
        assert spec.kind == "latest_load"

    def test_aged_out_feed_reads_every_load(self) -> None:
        data = copy.deepcopy(FEED_UNIT)
        data["history"]["absence"] = "aged_out"
        assert _by_name([_unit(data)])["raw__youtube__api__videos"].delete_filter is None

    def test_table_absence_overrides_the_unit_and_keeps_the_keyset_filter(self) -> None:
        """A table the source replaces with new keys each load: aged out, still read through its keyset.

        The keyset filter keeps the snapshot's input to the live rows, so ids the
        source dropped are not read back from raw.
        """
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"keyset_lakes": ["qa"]}
        data["tables"][0]["history"] = {"absence": "aged_out"}
        units = [_unit(data)]
        selected = _by_name(units)
        assert (selected["auth_user"].absence, selected["course_overviews"].absence) == ("aged_out", "deleted")
        spec = selected["auth_user"].delete_filter
        assert spec is not None
        assert spec.kind == "keyset"
        docs = yaml.safe_load(_render(units)[SNAPSHOT_DIR / "_mitxonline__mysql__snapshots.yml"])
        meta = {snapshot["name"]: snapshot["config"]["meta"]["raw_history"] for snapshot in docs["snapshots"]}
        # delete_capture, not keyset_table, is what starts a snapshot from its keyset in lakehouse.
        assert meta["snapshot_raw__mitxonline__openedx__mysql__auth_user"]["delete_capture"] == "aged_out"
        assert meta["snapshot_raw__mitxonline__openedx__mysql__course_overviews"]["absence"] == "deleted"

    def test_non_database_unit_without_absence_stops_the_render(self) -> None:
        data = copy.deepcopy(FEED_UNIT)
        del data["history"]
        with pytest.raises(RenderError, match=r"history\.absence"):
            history_tables([_unit(data)])

    def test_table_absence_stands_in_for_a_missing_unit_absence(self) -> None:
        data = copy.deepcopy(FEED_UNIT)
        del data["history"]
        for table in data["tables"]:
            table["history"] = {"absence": "aged_out"}
        rows = history_tables([_unit(data)])["youtube/api"]
        assert {row.absence for row in rows} == {"aged_out"}

    def test_markers_reach_only_their_tables(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        marker = {"at": "2026-11-12T14:00Z", "kind": "loader_cutover", "tables": ["auth_user"], "note": "dlt"}
        data["history"] = {"markers": [marker]}
        selected = _by_name([_unit(data)])
        assert selected["auth_user"].markers == (marker,)
        assert selected["course_overviews"].markers == ()


class TestRender:
    def test_snapshot_call_spells_every_setting(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"live": True}
        data["tables"][1]["history"] = {
            "exclude_columns": ["notes"],
            "ignore_columns": ["modified"],
            "varchar_array_columns": ["goals"],
            "max_delete_fraction": 0.75,
        }
        sql = _render([_unit(data)])[SNAPSHOT_DIR / "mitxonline__mysql.sql"]
        assert "{% snapshot snapshot_raw__mitxonline__openedx__mysql__course_overviews %}" in sql
        assert (
            "    exclude_columns=['notes'],\n    ignore_columns=['modified'],\n"
            "    varchar_array_columns=['goals'],\n    max_delete_fraction=0.75,\n    live=true\n"
        ) in sql
        assert "absence=" not in sql

    def test_meta_carries_the_delete_fraction_to_the_load_guard(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"max_delete_fraction": 0.75}
        files = _render([_unit(data)])
        (docs,) = (text for path, text in files.items() if path.suffix == ".yml" and "mitxonline__mysql" in path.name)
        meta = {s["name"]: s["config"]["meta"]["raw_history"] for s in yaml.safe_load(docs)["snapshots"]}
        assert meta["snapshot_raw__mitxonline__openedx__mysql__course_overviews"]["max_delete_fraction"] == 0.75
        assert "max_delete_fraction" not in meta["snapshot_raw__mitxonline__openedx__mysql__auth_user"]

    def test_docs_name_the_columns_that_are_not_versioned(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"ignore_columns": ["modified"]}
        files = _render([_unit(data)])
        (docs,) = (text for path, text in files.items() if path.suffix == ".yml" and "mitxonline__mysql" in path.name)
        snapshots = {snapshot["name"]: snapshot for snapshot in yaml.safe_load(docs)["snapshots"]}
        assert (
            "Not versioned: modified."
            in snapshots["snapshot_raw__mitxonline__openedx__mysql__course_overviews"]["description"]
        )
        assert "Not versioned" not in snapshots["snapshot_raw__mitxonline__openedx__mysql__auth_user"]["description"]

    def test_docs_list_the_source_columns_the_snapshot_stores(self) -> None:
        """A model reading the snapshot is checked against these, so they follow the macro's rules."""
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"exclude_columns": ["notes"]}
        raw_table = "raw__mitxonline__openedx__mysql__course_overviews"
        rendered = _render(
            [_unit(data)],
            {raw_table: ["id", "display_name", "_airbyte_extracted_at", "_dlt_id", "api_token", "Notes", "modified"]},
        )
        docs = yaml.safe_load(rendered[SNAPSHOT_DIR / "_mitxonline__mysql__snapshots.yml"])
        columns = {snapshot["name"]: snapshot["columns"] for snapshot in docs["snapshots"]}[f"snapshot_{raw_table}"]
        assert [column["name"] for column in columns] == [
            "id",
            "display_name",
            "modified",
            "dbt_scd_id",
            "dbt_updated_at",
            "dbt_valid_from",
            "dbt_valid_to",
            "dbt_is_deleted",
        ]
        assert columns[0]["description"].startswith("primary key of")
        assert columns[1]["description"] == "display_name column"

    def test_docs_list_a_composite_key_once_whatever_the_source_casing(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["primary_key"] = [["Email"], ["Program Title"]]
        raw_table = "raw__mitxonline__openedx__mysql__course_overviews"
        rendered = _render([_unit(data)], {raw_table: ["email", "program title", "Award Date"]})
        docs = yaml.safe_load(rendered[SNAPSHOT_DIR / "_mitxonline__mysql__snapshots.yml"])
        columns = {snapshot["name"]: snapshot["columns"] for snapshot in docs["snapshots"]}[f"snapshot_{raw_table}"]
        assert [column["name"] for column in columns][:3] == ["Email", "Program Title", "Award Date"]

    def test_docs_list_a_named_column_the_source_yaml_lacks_once(self) -> None:
        """The macro fails a run that does not store a named column, so it is always there to read."""
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {
            "ignore_columns": ["modified", "synced_on", "notes", "sync_token"],
            "varchar_array_columns": ["modified", "synced_on", "goals"],
            "exclude_columns": ["notes"],
        }
        raw_table = "raw__mitxonline__openedx__mysql__course_overviews"
        rendered = _render([_unit(data)], {raw_table: ["id", "modified"]})
        docs = yaml.safe_load(rendered[SNAPSHOT_DIR / "_mitxonline__mysql__snapshots.yml"])
        columns = {snapshot["name"]: snapshot["columns"] for snapshot in docs["snapshots"]}[f"snapshot_{raw_table}"]
        assert [column["name"] for column in columns][:5] == ["id", "modified", "synced_on", "goals", "dbt_scd_id"]

    def test_a_history_table_no_dbt_source_declares_stops_the_render(self) -> None:
        with pytest.raises(RenderError, match="no dbt source declares"):
            render_history([_unit(DB_UNIT)], {})

    def test_a_sources_file_that_does_not_parse_is_named(
        self, tmp_path: Path, inventory: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Skipping it would leave its tables undeclared, and the render would blame the unit instead."""
        (inventory / "units" / "mitxonline__mysql.yml").write_text(yaml.safe_dump(DB_UNIT, sort_keys=False))
        staging = tmp_path / "src" / "ol_dbt" / "models" / "staging"
        staging.mkdir(parents=True)
        bad = staging / "_mitxonline__sources.yml"
        bad.write_text("sources:\n  - name: ol_warehouse_raw_data\n    tables: [\n")
        monkeypatch.setattr(inventory_command, "get_repo_root", lambda _start: tmp_path)
        with pytest.raises(SystemExit) as exc:
            inventory_command.history(inventory_dir=inventory)
        assert exc.value.code == 1
        err = capsys.readouterr().err.replace("\n", "")
        assert str(bad) in err
        assert "no dbt source declares" not in err

    def test_composite_key_is_a_list(self) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["primary_key"] = [["Email"], ["Program Title"]]
        sql = _render([_unit(data)])[SNAPSHOT_DIR / "mitxonline__mysql.sql"]
        assert "unique_key=['Email', 'Program Title']," in sql

    def test_aged_out_docs_have_no_deleted_column(self) -> None:
        data = copy.deepcopy(FEED_UNIT)
        data["history"]["absence"] = "aged_out"
        rendered = _render([_unit(data)])
        docs = yaml.safe_load(rendered[SNAPSHOT_DIR / "_youtube__api__snapshots.yml"])
        snapshot = docs["snapshots"][0]
        assert "dbt_is_deleted" not in {column["name"] for column in snapshot["columns"]}
        assert snapshot["config"]["meta"]["raw_history"]["delete_capture"] == "aged_out"
        assert "absence='aged_out'" in rendered[SNAPSHOT_DIR / "youtube__api.sql"]

    def test_keyset_sources_and_filter_map(self) -> None:
        rendered = _render([_unit(DB_UNIT), _unit(FEED_UNIT)])
        sources = yaml.safe_load(rendered[KEYSET_SOURCES_PATH])["sources"][0]
        assert [table["name"] for table in sources["tables"]] == ["raw__mitxonline__openedx__mysql__auth_user__keyset"]
        macro = rendered[DELETE_FILTER_MACRO_PATH]
        assert (
            "'raw__mitxonline__openedx__mysql__auth_user': {'kind': 'keyset', "
            "'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, "
            "'keyset_lakes': []}," in macro
        )
        assert "'raw__youtube__api__videos': {'kind': 'latest_load', 'loader_time_column': '_dlt_load_id'}," in macro


class TestFiles:
    def test_an_empty_inventory_renders_nothing(self) -> None:
        """A wrong --inventory-dir loads no units, and --write would then delete every file."""
        with pytest.raises(RenderError, match="no inventory units"):
            render_history([], {})

    def test_hand_edit_and_leftover_are_stale_and_write_fixes_both(self, tmp_path: Path) -> None:
        rendered = _render([_unit(DB_UNIT)])
        write_history_files(tmp_path, rendered)
        assert stale_history_files(tmp_path, rendered) == []

        sql = tmp_path / SNAPSHOT_DIR / "mitxonline__mysql.sql"
        sql.write_text(sql.read_text() + "-- edited\n")
        leftover = tmp_path / SNAPSHOT_DIR / "retired__unit.sql"
        leftover.write_text("")
        assert stale_history_files(tmp_path, rendered) == [
            SNAPSHOT_DIR / "mitxonline__mysql.sql",
            SNAPSHOT_DIR / "retired__unit.sql",
        ]

        write_history_files(tmp_path, rendered)
        assert not leftover.exists()
        assert stale_history_files(tmp_path, rendered) == []


class TestValidation:
    def test_valid_units_pass(self, inventory: Path) -> None:
        assert _errors(_validate(inventory, ("mitxonline__mysql", DB_UNIT), ("youtube__api", FEED_UNIT))) == []

    def test_non_database_unit_must_state_absence(self, inventory: Path) -> None:
        data = copy.deepcopy(FEED_UNIT)
        del data["history"]
        assert any(
            "states no history.absence" in message for message in _errors(_validate(inventory, ("youtube__api", data)))
        )

    def test_table_absences_satisfy_a_unit_without_one(self, inventory: Path) -> None:
        data = copy.deepcopy(FEED_UNIT)
        del data["history"]
        for table in data["tables"]:
            table["history"] = {"absence": "aged_out"}
        assert _errors(_validate(inventory, ("youtube__api", data))) == []

    def test_keyset_lakes_need_keyset_tables(self, inventory: Path) -> None:
        data = copy.deepcopy(FEED_UNIT)
        data["history"] = {**data["history"], "keyset_lakes": ["qa"]}
        assert any(
            "keyset_lakes is set but the unit has no keyset tables" in message
            for message in _errors(_validate(inventory, ("youtube__api", data)))
        )

    def test_keyset_lakes_are_known_lakes(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"keyset_lakes": ["staging"]}
        assert _errors(_validate(inventory, ("mitxonline__mysql", data)))

    def test_keyset_lakes_with_a_composite_keyset_key_is_reported_not_raised(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"keyset_lakes": ["qa"]}
        data["tables"][0]["primary_key"] = [["id"], ["username"]]
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("is not one column, which the keyset module cannot read" in message for message in errors)
        assert not any("has no keyset tables" in message for message in errors)

    def test_declared_keyset_lakes_pass(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {"keyset_lakes": ["qa"]}
        assert _errors(_validate(inventory, ("mitxonline__mysql", data))) == []

    def test_opting_out_needs_a_reason(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][0]["history"] = {"in_scope": False}
        assert any("reason" in message for message in _errors(_validate(inventory, ("mitxonline__mysql", data))))

    def test_settings_on_a_table_out_of_scope(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][2]["history"] = {"exclude_columns": ["notes"]}
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("is not in history scope" in message for message in errors)

    def test_key_columns_cannot_be_excluded(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"ignore_columns": ["ID"]}
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("key column(s) ['id']" in message for message in errors)

    @pytest.mark.parametrize("column", ["ID", "Notes"])
    def test_array_columns_cannot_be_excluded_or_keys(self, inventory: Path, column: str) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"exclude_columns": ["notes"], "varchar_array_columns": ["goals", column]}
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any(f"names ['{column.lower()}'] in varchar_array_columns" in message for message in errors)

    @pytest.mark.parametrize("fraction", [0, 1, 1.5, "0.5"])
    def test_delete_fraction_is_between_zero_and_one(self, inventory: Path, fraction: object) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"max_delete_fraction": fraction}
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("max_delete_fraction" in message for message in errors)

    def test_delete_fraction_needs_a_table_that_records_deletes(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["history"] = {"max_delete_fraction": 0.75}
        assert _errors(_validate(inventory, ("mitxonline__mysql", data))) == []
        data["tables"][1]["history"]["absence"] = "aged_out"
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("sets history.max_delete_fraction but its absence is aged_out" in message for message in errors)

    def test_marker_names_unknown_table(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["history"] = {
            "markers": [{"at": "2026-11-12T14:00Z", "kind": "schema_change", "tables": ["nope"], "note": "x"}]
        }
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("unknown tables ['nope']" in message for message in errors)

    def test_nested_key_fails_without_a_history_block(self, inventory: Path) -> None:
        data = copy.deepcopy(DB_UNIT)
        data["tables"][1]["primary_key"] = [["payload", "id"]]
        errors = _errors(_validate(inventory, ("mitxonline__mysql", data)))
        assert any("has a nested path" in message for message in errors)

    def test_keyless_candidate_is_reported_as_info(self, inventory: Path) -> None:
        report = _validate(inventory, ("mitxonline__mysql", DB_UNIT))
        infos = [issue.message for issue in report.issues if issue.severity == Severity.INFO]
        assert any("student_courseenrollment is left out of raw history" in message for message in infos)


class TestReconcile:
    def test_keyset_tables_are_accounted_for(self, inventory: Path) -> None:
        units = [_unit(DB_UNIT)]
        keysets = keyset_raw_tables(units)
        assert keysets == {"raw__mitxonline__openedx__mysql__auth_user__keyset"}
        declared = {str(table["raw_table"]) for table in DB_UNIT["tables"]}

        report = ValidationReport()
        reconcile_dbt(units, declared | keysets, inventory, report)
        reconcile_warehouse(units, declared | keysets, report)
        assert report.issues == []
