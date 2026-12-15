import json
from pathlib import Path

import yaml
from lakehouse.lib.parallel_build import (
    PARALLEL_SCHEMA,
    PARALLEL_TARGET,
    SEEDED_MODELS,
    create_profile_schema_sql,
    missing_seeded_tables,
    parallel_build_vars,
    parallel_schema,
    summarize_run_results,
)

DBT_DIR = Path(__file__).parents[3] / "src" / "ol_dbt"


def test_profile_writes_the_parallel_schema_with_a_vault_login():
    profiles = yaml.safe_load((DBT_DIR / "profiles.yml").read_text())
    output = profiles["open_learning"]["outputs"][PARALLEL_TARGET]
    assert output["catalog"] == "ol_data_lake_production"
    assert output["schema"] == PARALLEL_SCHEMA
    assert "DBT_STARROCKS_USERNAME" in output["username"]


def test_parallel_target_applies_no_grants():
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())
    assert PARALLEL_TARGET not in project["vars"]["grant_targets"]


def test_vars_strip_to_the_canonical_raw_schema():
    flag, payload = parallel_build_vars()
    values = json.loads(payload)
    assert flag == "--vars"
    # The raw sources resolve `target.schema.replace(schema_suffix, '').rstrip('_')`.
    raw_base = PARALLEL_SCHEMA.replace(values["schema_suffix"], "").rstrip("_")
    assert raw_base == "ol_warehouse_production"
    assert values["dagster_source_schema"] == "ol_warehouse_production"


def test_seeded_models_exist_in_the_project():
    model_files = {p.stem for p in (DBT_DIR / "models").rglob("*.sql")}
    seeded = {m for models in SEEDED_MODELS.values() for m in models}
    assert seeded <= model_files


def test_missing_seeded_tables_lists_absent_ones():
    present = {
        parallel_schema("staging"): set(SEEDED_MODELS["staging"][1:]),
    }
    missing = missing_seeded_tables(lambda database: present.get(database, set()))
    assert missing == [
        f"{parallel_schema('staging')}.{SEEDED_MODELS['staging'][0]}",
        *(
            f"{parallel_schema('dimensional')}.{m}"
            for m in SEEDED_MODELS["dimensional"]
        ),
    ]


def test_missing_seeded_tables_empty_when_all_present():
    present = {
        parallel_schema(layer): set(models) for layer, models in SEEDED_MODELS.items()
    }
    assert missing_seeded_tables(lambda database: present[database]) == []


def test_summarize_run_results_counts_and_lists_failures():
    results = {
        "results": [
            {"unique_id": "model.a", "status": "success", "message": "OK"},
            {"unique_id": "model.b", "status": "error", "message": "1064 bad\nmore"},
            {"unique_id": "test.c", "status": "fail", "message": None},
            {"unique_id": "test.d", "status": "pass", "message": None},
            {"unique_id": "model.e", "status": "skipped", "message": None},
        ]
    }
    counts, failed = summarize_run_results(results)
    assert counts == {"success": 1, "error": 1, "fail": 1, "pass": 1, "skipped": 1}
    assert failed == ["model.b: 1064 bad", "test.c: "]


def test_profile_schema_gets_the_project_location():
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())
    sql = create_profile_schema_sql(project["vars"]["iceberg_schema_location_roots"])
    schema = "ol_warehouse_production_starrocks"
    location = f"s3://ol-data-lake-staging-production/processed/{schema}"
    assert sql == (
        f"CREATE DATABASE IF NOT EXISTS `ol_data_lake_production`.`{schema}` "
        f'PROPERTIES ("location" = "{location}")'
    )
