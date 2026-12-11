"""Tests for selecting the staging models no sync_and_stage job builds."""

from pathlib import Path
from typing import Any

from lakehouse.lib.inventory import INVENTORY_DIR
from lakehouse.lib.non_airbyte_staging import (
    non_airbyte_raw_tables,
    staged_after_load_raw_tables,
    staging_models_reading,
)
from ol_dbt_cli.lib.inventory import Unit, load_units


def _unit(loader: str, *raw_tables: str) -> Unit:
    return Unit(
        path=Path(f"{loader}.yml"),
        data={
            "loader": loader,
            "tables": [{"name": t, "raw_table": t} for t in raw_tables],
        },
    )


def _source(name: str) -> dict[str, Any]:
    return {"name": name}


def _model(
    name: str, folder: str, *parents: str, schema: str | None = None
) -> dict[str, Any]:
    return {
        "name": name,
        "resource_type": "model",
        "fqn": ["open_learning", folder, name],
        "config": {"schema": schema or folder},
        "depends_on": {"nodes": list(parents)},
    }


SRC = "source.open_learning.ol_warehouse_raw_data"

MANIFEST = {
    "sources": {
        f"{SRC}.raw__dlt_table": _source("raw__dlt_table"),
        f"{SRC}.raw__airbyte_table": _source("raw__airbyte_table"),
    },
    "nodes": {
        "model.open_learning.stg__dlt": _model(
            "stg__dlt", "staging", f"{SRC}.raw__dlt_table"
        ),
        "model.open_learning.stg__airbyte": _model(
            "stg__airbyte", "staging", f"{SRC}.raw__airbyte_table"
        ),
        # Reads the dlt table directly but is not staging, so the automation
        # sensor already covers it.
        "model.open_learning.int__reads_raw": _model(
            "int__reads_raw", "intermediate", f"{SRC}.raw__dlt_table"
        ),
        # Downstream of the dlt staging model, not of the raw table, so nothing
        # else builds it either.
        "model.open_learning.stg__second_hop": _model(
            "stg__second_hop", "staging", "model.open_learning.stg__dlt"
        ),
        "model.open_learning.stg__third_hop": _model(
            "stg__third_hop", "staging", "model.open_learning.stg__second_hop"
        ),
        # Staging built into a schema of its own (e.g. platform_usage).
        "model.open_learning.stg__own_schema": _model(
            "stg__own_schema",
            "staging",
            f"{SRC}.raw__dlt_table",
            schema="platform_usage",
        ),
        # Downstream of an Airbyte staging model only. Out of this selection's
        # scope: its sync_and_stage job reaches depth 1, so nothing builds a
        # model shaped like this (none exists).
        "model.open_learning.stg__airbyte_second_hop": _model(
            "stg__airbyte_second_hop", "staging", "model.open_learning.stg__airbyte"
        ),
        # Downstream of the dlt staging model but not staging: the automation
        # sensor covers it.
        "model.open_learning.int__reads_staging": _model(
            "int__reads_staging", "intermediate", "model.open_learning.stg__dlt"
        ),
        "model.open_learning.stg__reads_int": _model(
            "stg__reads_int", "staging", "model.open_learning.int__reads_staging"
        ),
        "test.open_learning.not_null_stg__dlt_id": {
            "name": "not_null_stg__dlt_id",
            "resource_type": "test",
            "fqn": ["open_learning", "staging", "not_null_stg__dlt_id"],
            "config": {"schema": "staging"},
            "depends_on": {"nodes": [f"{SRC}.raw__dlt_table"]},
        },
    },
}


def test_raw_tables_exclude_airbyte_units() -> None:
    units = [
        _unit("airbyte", "raw__airbyte_table"),
        _unit("dlt", "raw__dlt_table"),
        _unit("dagster", "raw__dagster_table"),
    ]

    assert non_airbyte_raw_tables(units) == {"raw__dlt_table", "raw__dagster_table"}


def test_selects_staging_models_on_those_sources_through_staging() -> None:
    assert staging_models_reading(MANIFEST, {"raw__dlt_table"}) == {
        "stg__dlt",
        "stg__own_schema",
        "stg__second_hop",
        "stg__third_hop",
    }


def test_excluded_model_is_not_walked_through() -> None:
    # A job without stg__second_hop would read a relation it never built.
    assert staging_models_reading(
        MANIFEST, {"raw__dlt_table"}, excluded={"stg__second_hop"}
    ) == {"stg__dlt", "stg__own_schema"}


def test_unknown_raw_table_selects_nothing() -> None:
    assert staging_models_reading(MANIFEST, {"raw__not_a_source"}) == set()


def _dlt_unit(loader: str, raw_table: str, **dlt: str) -> Unit:
    unit = _unit(loader, raw_table)
    unit.data["dlt"] = {"source_module": "ol_dlt.sources.x", **dlt}
    return unit


def test_only_dlt_units_that_opt_in_are_staged_after_load() -> None:
    units = [
        _dlt_unit("dlt", "raw__after_load", staging="after_load"),
        _dlt_unit("dlt", "raw__daily"),
        # Still loaded by Airbyte in production: its sync_and_stage job builds
        # staging until the loader flips.
        _dlt_unit("airbyte", "raw__not_cut_over", staging="after_load"),
    ]

    assert staged_after_load_raw_tables(units) == {"raw__after_load"}


def test_real_inventory_opts_in_every_sub_daily_unit() -> None:
    # The seven units whose production Airbyte sync is every 6 or 12 hours.
    # Their staging moves to the sensor with the loader flip and not before,
    # which holds on either side of each cutover.
    units = {unit.key: unit for unit in load_units(INVENTORY_DIR)}
    staged = staged_after_load_raw_tables(units.values())
    for key in (
        "mitxonline/app_postgres",
        "xpro/app_postgres",
        "ocw/app_postgres",
        "learn_ai/app_postgres",
        "mitxonline/mysql",
        "mitx/mysql",
        "xpro/mysql",
    ):
        unit = units[key]
        assert unit.data["dlt"]["staging"] == "after_load"
        cut_over = unit.data["loader"] == "dlt"
        assert all((table["raw_table"] in staged) == cut_over for table in unit.tables)


def test_real_inventory_includes_the_edxorg_database_tables() -> None:
    # The unit whose migration to dlt left seven staging models unbuilt.
    raw_tables = non_airbyte_raw_tables(load_units(INVENTORY_DIR))

    assert "raw__edxorg__s3__tables__student_courseenrollment" in raw_tables
    assert "raw__edxorg__s3__tables__auth_user" in raw_tables
