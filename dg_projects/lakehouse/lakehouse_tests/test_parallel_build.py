import importlib
import json
import sys
import types
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import pytest
import yaml
from dagster import DagsterInstance, DagsterRunStatus, Failure
from dagster_dbt.asset_utils import extract_runtime_selection_from_args
from dagster_k8s.job import get_user_defined_k8s_config
from lakehouse.lib.dbt_environment import SKIP_UNIT_TESTS_ARGS
from lakehouse.lib.parallel_build import (
    PARALLEL_SCHEMA,
    PARALLEL_TARGET,
    PARTIAL_DELETE_TAG,
    PARTIAL_DELETE_UNKNOWN,
    SEEDED_MODELS,
    TAGGED_BY_RUN_TAG,
    create_profile_schema_sql,
    interrupted_attempt,
    merge_retry_results,
    missing_seeded_tables,
    node_loss_retry,
    parallel_build_vars,
    parallel_schema,
    partial_delete_models,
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
            if "interrupt" in outcome:
                raise outcome["interrupt"]
            if "per_call" in outcome:
                # One (run_results, success) per dbt invocation, in order.
                run_results, success = outcome["per_call"].pop(0)
            else:
                run_results = outcome.get("run_results")
                success = outcome.get("success", True)
            target_path = tmp_path / f"invocation_{len(calls)}"
            target_path.mkdir()
            if "manifest_nodes" in outcome:
                (target_path / "manifest.json").write_text(
                    json.dumps({"nodes": outcome["manifest_nodes"]})
                )
            return _StubInvocation(target_path, run_results, success=success)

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


def _run(module, starrocks, config=None, instance=None):
    return module.starrocks_parallel_build_job.execute_in_process(
        run_config={
            "ops": {"build_starrocks_parallel_warehouse": {"config": config or {}}}
        },
        resources={"starrocks": starrocks},
        instance=instance or DagsterInstance.ephemeral(),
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
        {"raw_history_allow_deletes": ["raw__x__a"]},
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
            {"raw_history_allow_deletes": ["raw__x__nope"]},
        )
    assert not calls


def _model(name: str, strategy: str | None) -> dict[str, Any]:
    return {
        "name": name,
        "resource_type": "model",
        "config": {"incremental_strategy": strategy},
    }


def _test(name: str, *parents: str) -> dict[str, Any]:
    return {
        "name": name,
        "resource_type": "test",
        "config": {},
        "depends_on": {"nodes": list(parents)},
    }


NODES = {
    "model.p.tfact_problem_events": _model("tfact_problem_events", "delete+insert"),
    "model.p.dim_user": _model("dim_user", None),
    "model.p.stg_x": _model("stg_x", "insert_then_delete"),
    "test.p.unique_dim_user_id": _test("unique_dim_user_id", "model.p.dim_user"),
    "test.p.source_not_null_raw_t_id": _test(
        "source_not_null_raw_t_id", "source.p.raw.t"
    ),
}


def _results(**statuses: str) -> dict[str, Any]:
    return {
        "results": [
            {"unique_id": f"model.p.{name}", "status": status}
            for name, status in statuses.items()
        ]
    }


def test_partial_delete_models_are_the_failed_delete_insert_ones():
    results = _results(tfact_problem_events="error", dim_user="error", stg_x="error")
    assert partial_delete_models(results, NODES) == ["tfact_problem_events"]
    assert partial_delete_models(_results(tfact_problem_events="success"), NODES) == []


def _last_tag(instance: DagsterInstance) -> str | None:
    return instance.get_runs(limit=1)[0].tags.get(PARTIAL_DELETE_TAG)


def test_a_partial_delete_blocks_later_builds_until_checked(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    outcome["manifest_nodes"] = NODES
    outcome["run_results"] = _results(tfact_problem_events="error")
    outcome["success"] = False
    with pytest.raises(Failure, match="1 nodes failed"):
        _run(module, starrocks, instance=instance)
    assert _last_tag(instance) == "tfact_problem_events"

    outcome["run_results"] = _results(tfact_problem_events="success")
    outcome["success"] = True
    for _ in range(2):
        with pytest.raises(Failure, match="previous_run_checked"):
            _run(module, starrocks, instance=instance)
        # The refused run carries the models forward.
        assert _last_tag(instance) == "tfact_problem_events"
    assert len(calls) == 1

    _run(module, starrocks, {"previous_run_checked": True}, instance)
    _run(module, starrocks, instance=instance)
    assert len(calls) == 3


def test_a_build_stopped_inside_dbt_blocks_the_next_one(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    outcome["interrupt"] = RuntimeError("pod evicted")
    with pytest.raises(RuntimeError):
        _run(module, starrocks, instance=instance)
    assert _last_tag(instance) == PARTIAL_DELETE_UNKNOWN

    del outcome["interrupt"]
    with pytest.raises(Failure, match="unknown"):
        _run(module, starrocks, instance=instance)
    assert len(calls) == 1


def test_the_run_pod_is_pinned_to_on_demand_nodes(op_module):
    module, _, _ = op_module
    config = get_user_defined_k8s_config(module.starrocks_parallel_build_job.tags)
    step_config = get_user_defined_k8s_config(
        module.build_starrocks_parallel_warehouse.tags
    )
    assert config.pod_spec_config == {
        "node_selector": {"karpenter.sh/capacity-type": "on-demand"}
    }
    assert step_config == config


@pytest.mark.parametrize("checked", [False, True])
def test_a_resumed_run_does_not_build_over_its_interrupted_attempt(op_module, checked):
    module, calls, _ = op_module
    instance = DagsterInstance.ephemeral()
    # Run monitoring resumes under the same run id, with the tags the first
    # attempt wrote.
    run = instance.create_run_for_job(module.starrocks_parallel_build_job)
    instance.add_run_tags(
        run.run_id,
        {PARTIAL_DELETE_TAG: PARTIAL_DELETE_UNKNOWN, TAGGED_BY_RUN_TAG: run.run_id},
    )
    context = types.SimpleNamespace(
        instance=instance, run_id=run.run_id, job_name=run.job_name
    )
    with pytest.raises(Failure, match="earlier attempt of this run"):
        module.build_starrocks_parallel_warehouse.compute_fn.decorated_fn(
            context,
            module.ParallelBuildConfig(previous_run_checked=checked),
            _StubStarRocks(_seeded_tables()),
        )
    assert calls == []


def test_a_build_records_that_this_run_started_dbt(op_module):
    module, _, outcome = op_module
    instance = DagsterInstance.ephemeral()
    outcome["interrupt"] = RuntimeError("pod evicted")
    with pytest.raises(RuntimeError):
        _run(module, _StubStarRocks(_seeded_tables()), instance=instance)
    run = instance.get_runs(limit=1)[0]
    assert interrupted_attempt(run.tags, run.run_id) == PARTIAL_DELETE_UNKNOWN


def _finished_run(instance, module, status, tags=None) -> None:
    """Record a run that ended without entering the op."""
    instance.create_run_for_job(
        module.starrocks_parallel_build_job, status=status, tags=tags
    )


@pytest.mark.parametrize(
    "status", [DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED]
)
@pytest.mark.parametrize(
    "tags",
    [
        None,
        # Copied by the UI from a run that finished cleanly.
        {PARTIAL_DELETE_TAG: "none", TAGGED_BY_RUN_TAG: "parent"},
    ],
)
def test_a_run_that_never_built_does_not_lift_the_block(op_module, status, tags):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    _interrupted_build(module, outcome, instance, starrocks)
    _finished_run(instance, module, status, tags)
    with pytest.raises(Failure, match="previous_run_checked"):
        _run(module, starrocks, instance=instance)
    assert len(calls) == 1


def _interrupted_build(module, outcome, instance, starrocks) -> None:
    outcome["interrupt"] = RuntimeError("pod evicted")
    with pytest.raises(RuntimeError):
        _run(module, starrocks, instance=instance)
    del outcome["interrupt"]
    outcome["run_results"] = _results(tfact_problem_events="success")


def test_a_checked_run_that_fails_before_dbt_still_clears_the_block(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    _interrupted_build(module, outcome, instance, starrocks)
    with pytest.raises(Failure, match="lack the tables"):
        _run(
            module,
            _StubStarRocks({}),
            config={"previous_run_checked": True},
            instance=instance,
        )
    _run(module, starrocks, instance=instance)
    assert len(calls) == 2


def test_reexecuting_a_checked_run_does_not_lift_its_block(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    _interrupted_build(module, outcome, instance, starrocks)
    parent = instance.get_runs(limit=1)[0]
    run = instance.create_run_for_job(
        module.starrocks_parallel_build_job,
        parent_run_id=parent.run_id,
        root_run_id=parent.run_id,
        tags=dict(parent.tags),
    )
    context = types.SimpleNamespace(
        instance=instance, run=run, run_id=run.run_id, job_name=run.job_name
    )
    with pytest.raises(Failure, match="new run with previous_run_checked"):
        module.build_starrocks_parallel_warehouse.compute_fn.decorated_fn(
            context, module.ParallelBuildConfig(previous_run_checked=True), starrocks
        )
    tags = instance.get_run_by_id(run.run_id).tags
    assert tags[PARTIAL_DELETE_TAG] == PARTIAL_DELETE_UNKNOWN
    assert len(calls) == 1


def test_a_search_that_gives_up_blocks(op_module, monkeypatch):
    module, calls, outcome = op_module
    monkeypatch.setattr(module, "MAX_RUNS_SEARCHED", 2)
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    _interrupted_build(module, outcome, instance, starrocks)
    for _ in range(2):
        _finished_run(instance, module, DagsterRunStatus.FAILURE)
    with pytest.raises(Failure, match="previous_run_checked"):
        _run(module, starrocks, instance=instance)
    assert len(calls) == 1


def test_tags_copied_from_a_refused_run_do_not_block_after_clearing(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    _interrupted_build(module, outcome, instance, starrocks)
    with pytest.raises(Failure, match="previous_run_checked"):
        _run(module, starrocks, instance=instance)
    refused = instance.get_runs(limit=1)[0]
    _run(module, starrocks, config={"previous_run_checked": True}, instance=instance)
    _finished_run(instance, module, DagsterRunStatus.CANCELED, dict(refused.tags))
    _run(module, starrocks, instance=instance)
    assert len(calls) == 3


def test_failing_to_get_credentials_does_not_block_later_builds(op_module, monkeypatch):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    outcome["run_results"] = _results(tfact_problem_events="success")
    with monkeypatch.context() as patch:

        def no_credentials(_starrocks):
            raise ConnectionError

        patch.setattr(module, "starrocks_credentials", no_credentials)
        with pytest.raises(ConnectionError):
            _run(module, starrocks, instance=instance)
    assert _last_tag(instance) is None
    _run(module, starrocks, instance=instance)
    assert len(calls) == 1


def test_a_reexecution_is_not_a_resumed_attempt():
    # The UI copies the parent run's tags onto the new run.
    tags = {PARTIAL_DELETE_TAG: PARTIAL_DELETE_UNKNOWN, TAGGED_BY_RUN_TAG: "parent"}
    assert interrupted_attempt(tags, "child") is None


def test_an_attempt_that_finished_dbt_cleanly_can_resume():
    tags = {PARTIAL_DELETE_TAG: "none", TAGGED_BY_RUN_TAG: "run"}
    assert interrupted_attempt(tags, "run") is None


def test_a_failure_outside_delete_insert_models_does_not_block(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    starrocks = _StubStarRocks(_seeded_tables())
    outcome["manifest_nodes"] = NODES
    outcome["run_results"] = _results(dim_user="error", stg_x="error")
    outcome["success"] = False
    with pytest.raises(Failure, match="2 nodes failed"):
        _run(module, starrocks, instance=instance)

    outcome["run_results"] = _results(dim_user="success")
    outcome["success"] = True
    _run(module, starrocks, instance=instance)
    assert len(calls) == 2


NODE_LOST = (
    "Database Error in model stg_x (models/stg_x.sql)\n"
    "  5609 (22000): Backend node not found. Check if any backend node is down."
)


def _result(name: str, status: str, message: str | None = None) -> dict[str, Any]:
    return {"unique_id": f"model.p.{name}", "status": status, "message": message}


def test_node_loss_retry_selects_node_loss_failures_and_their_descendants():
    results = {
        "results": [
            _result("stg_x", "error", NODE_LOST),
            _result("dim_user", "error", "Memory of query_pool exceed limit"),
            _result("tfact_problem_events", "error", NODE_LOST),
        ]
    }
    # The failed delete+insert model is held back whatever it failed on, and
    # dim_user, which failed on something else, with its descendants.
    assert node_loss_retry(results, NODES) == (
        ["stg_x+"],
        ["dim_user+", "tfact_problem_events+"],
    )


def test_node_loss_retry_holds_back_what_a_failed_test_skipped():
    results = {
        "results": [
            _result("stg_x", "error", NODE_LOST),
            {
                "unique_id": "test.p.unique_dim_user_id",
                "status": "fail",
                "message": "Got 3 results",
            },
            {
                "unique_id": "test.p.source_not_null_raw_t_id",
                "status": "error",
                "message": "Query exceeded time limit",
            },
        ]
    }
    assert node_loss_retry(results, NODES) == (
        ["stg_x+"],
        ["dim_user+", "source:raw.t+"],
    )


def test_node_loss_retry_is_empty_without_a_node_loss():
    results = {"results": [_result("dim_user", "error", "Memory exceeded")]}
    assert node_loss_retry(results, NODES) == ([], ["dim_user+"])


def test_merge_retry_results_takes_the_retried_nodes_results():
    first = {
        "elapsed_time": 1,
        "results": [
            _result("stg_x", "error", NODE_LOST),
            _result("dim_user", "skipped"),
        ],
    }
    retry = {"results": [_result("stg_x", "success"), _result("dim_user", "success")]}
    assert merge_retry_results(first, retry) == {
        "elapsed_time": 1,
        "results": [_result("stg_x", "success"), _result("dim_user", "success")],
    }


def test_op_builds_again_what_lost_a_node_and_passes_when_it_succeeds(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    outcome["manifest_nodes"] = NODES
    outcome["per_call"] = [
        (
            {
                "results": [
                    _result("stg_x", "error", NODE_LOST),
                    _result("dim_user", "skipped"),
                ]
            },
            False,
        ),
        (
            {
                "results": [
                    _result("stg_x", "success"),
                    _result("dim_user", "success"),
                ]
            },
            True,
        ),
    ]
    _run(module, _StubStarRocks(_seeded_tables()), instance=instance)
    first, retry = calls
    assert first[:1] == ["build"]
    assert retry[:3] == ["build", "--select", "stg_x+"]
    assert "--exclude" not in retry
    assert extract_runtime_selection_from_args(retry)[1:] == (["stg_x+"], [])
    assert retry[-2:] == parallel_build_vars()
    assert _last_tag(instance) == "none"


def test_op_retries_once_and_tags_a_held_back_delete_insert_model(op_module):
    module, calls, outcome = op_module
    instance = DagsterInstance.ephemeral()
    outcome["manifest_nodes"] = NODES
    outcome["per_call"] = [
        (
            {
                "results": [
                    _result("stg_x", "error", NODE_LOST),
                    _result("tfact_problem_events", "error", NODE_LOST),
                ]
            },
            False,
        ),
        ({"results": [_result("stg_x", "error", NODE_LOST)]}, False),
    ]
    with pytest.raises(Failure, match="2 nodes failed"):
        _run(module, _StubStarRocks(_seeded_tables()), instance=instance)
    assert len(calls) == 2
    # Read as DbtCliResource.cli reads it, so a value it drops shows up here.
    args, selects, excludes = extract_runtime_selection_from_args(calls[1])
    assert selects == ["stg_x+"]
    assert excludes == ["tfact_problem_events+"]
    assert args == ["build", *SKIP_UNIT_TESTS_ARGS, *parallel_build_vars()]
    assert _last_tag(instance) == "tfact_problem_events"


def test_op_does_not_retry_failures_that_are_not_node_loss(op_module):
    module, calls, outcome = op_module
    outcome["manifest_nodes"] = NODES
    outcome["run_results"] = {"results": [_result("dim_user", "error", "boom")]}
    outcome["success"] = False
    with pytest.raises(Failure, match="1 nodes failed"):
        _run(module, _StubStarRocks(_seeded_tables()))
    assert len(calls) == 1
