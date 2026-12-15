import importlib
import json
import sys
import types
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import pytest
import yaml
from dagster import Failure, build_op_context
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


DBT_MODULE = "lakehouse.assets.lakehouse.dbt"
OP_MODULE = "lakehouse.assets.lakehouse.dbt_parallel"


class _StubStarRocks:
    def __init__(self, tables: dict[str, set[str]]):
        self.tables = tables
        self.executed: list[str] = []

    def fetch(self, sql: str) -> list[dict[str, str]]:
        if sql.startswith("SHOW DATABASES"):
            return [{"Database": name} for name in self.tables]
        database = sql.rsplit("`.`", 1)[1].rstrip("`")
        return [{"Tables_in_db": name} for name in self.tables[database]]

    def execute(self, sql: str) -> None:
        self.executed.append(sql)


class _StubInvocation:
    def __init__(
        self, target_path: Path, run_results: dict[str, Any] | None, *, success: bool
    ):
        self.target_path = target_path
        if run_results is not None:
            (target_path / "run_results.json").write_text(json.dumps(run_results))
        self.success = success

    def wait(self) -> "_StubInvocation":
        return self

    def is_successful(self) -> bool:
        return self.success


@pytest.fixture
def op_module(tmp_path, monkeypatch):
    """Import the op module without a dbt manifest, with dbt stood in for.

    Importing the dbt asset module reads target/manifest.json, which the pytest
    job lacks, so it is replaced by the two names the op module takes from it.
    """

    monkeypatch.setitem(
        sys.modules,
        DBT_MODULE,
        types.SimpleNamespace(DBT_REPO_DIR=DBT_DIR, dbt_project=None),
    )
    monkeypatch.delitem(sys.modules, OP_MODULE, raising=False)
    module = importlib.import_module(OP_MODULE)
    calls: list[list[str]] = []
    outcome: dict[str, Any] = {}

    class _StubDbt:
        def __init__(self, **kwargs):
            assert kwargs["target"] == PARALLEL_TARGET

        def cli(self, args, *, raise_on_error):
            assert raise_on_error is False
            calls.append(args)
            return _StubInvocation(
                tmp_path,
                outcome.get("run_results"),
                success=outcome.get("success", True),
            )

    monkeypatch.setattr(module, "DbtCliResource", _StubDbt)
    monkeypatch.setattr(
        module, "starrocks_credentials", lambda _starrocks: nullcontext()
    )
    yield module, calls, outcome
    sys.modules.pop(OP_MODULE, None)


def _seeded_tables() -> dict[str, set[str]]:
    return {
        parallel_schema(layer): set(models) for layer, models in SEEDED_MODELS.items()
    }


def _run(module, starrocks, config=None):
    with build_op_context() as context:
        module.build_starrocks_parallel_warehouse(
            context, config or module.ParallelBuildConfig(), starrocks
        )


def test_op_refuses_to_build_without_the_seeded_tables(op_module):
    module, calls, _ = op_module
    tables = _seeded_tables()
    tables.pop(parallel_schema("dimensional"))
    starrocks = _StubStarRocks(tables)
    with pytest.raises(Failure) as failure:
        _run(module, starrocks)
    assert "tfact_problem_events" in str(failure.value.metadata["missing"])
    assert not calls
    assert not starrocks.executed


def test_op_creates_the_profile_schema_and_builds(op_module):
    module, calls, outcome = op_module
    outcome["run_results"] = {
        "results": [{"unique_id": "model.p.a", "status": "success"}]
    }
    starrocks = _StubStarRocks(_seeded_tables())
    _run(module, starrocks)
    assert starrocks.executed == [
        create_profile_schema_sql(
            yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())["vars"][
                "iceberg_schema_location_roots"
            ]
        )
    ]
    (args,) = calls
    assert args[0] == "build"
    assert args[-2:] == parallel_build_vars()


@pytest.mark.parametrize(
    ("run_results", "success", "expected"),
    [
        (
            {
                "results": [
                    {"unique_id": "model.p.a", "status": "error", "message": "boom"}
                ]
            },
            False,
            "1 nodes failed",
        ),
        (
            {"results": [{"unique_id": "model.p.a", "status": "success"}]},
            False,
            "exited non-zero",
        ),
        (None, False, "before writing run_results.json"),
    ],
)
def test_op_fails_on_a_failed_node_or_exit(op_module, run_results, success, expected):
    module, _, outcome = op_module
    outcome["run_results"] = run_results
    outcome["success"] = success
    with pytest.raises(Failure, match=expected):
        _run(module, _StubStarRocks(_seeded_tables()))


def test_vars_carry_the_allowed_deletes():
    _, payload = parallel_build_vars(["raw_history__a"])
    assert json.loads(payload)["raw_history_allow_deletes"] == ["raw_history__a"]
    assert "raw_history_allow_deletes" not in json.loads(parallel_build_vars()[1])


RAW_SOURCE = "source.open_learning.ol_warehouse_raw_data."


def _with_snapshot_manifest(module, tmp_path, monkeypatch):
    snapshot = {
        "name": "snapshot_raw__x__a",
        "resource_type": "snapshot",
        "config": {
            "meta": {"raw_history": {"absence": "deleted"}},
            "unique_key": "id",
        },
        "depends_on": {"nodes": [f"{RAW_SOURCE}raw__x__a"]},
    }
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps({"nodes": {"snapshot.open_learning.snapshot_raw__x__a": snapshot}})
    )
    monkeypatch.setattr(
        module, "dbt_project", types.SimpleNamespace(manifest_path=manifest)
    )


def test_op_passes_the_allowed_deletes_by_raw_table_name(
    op_module, tmp_path, monkeypatch
):
    module, calls, outcome = op_module
    _with_snapshot_manifest(module, tmp_path, monkeypatch)
    outcome["run_results"] = {
        "results": [{"unique_id": "model.p.a", "status": "success"}]
    }
    _run(
        module,
        _StubStarRocks(_seeded_tables()),
        module.ParallelBuildConfig(raw_history_allow_deletes=["raw__x__a"]),
    )
    (args,) = calls
    assert args[-2:] == parallel_build_vars(["snapshot_raw__x__a"])


def test_op_fails_cleanly_on_an_allowed_delete_naming_no_snapshot(
    op_module, tmp_path, monkeypatch
):
    module, calls, _ = op_module
    _with_snapshot_manifest(module, tmp_path, monkeypatch)
    with pytest.raises(Failure, match="raw__x__nope"):
        _run(
            module,
            _StubStarRocks(_seeded_tables()),
            module.ParallelBuildConfig(raw_history_allow_deletes=["raw__x__nope"]),
        )
    assert not calls
