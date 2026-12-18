"""Which raw tables the load-side history guard checks, and reading dbt's answer."""

import importlib
import json
import sys
import types
from collections.abc import Iterator
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import pytest
from dagster import (
    AssetCheckEvaluation,
    AssetCheckKey,
    AssetCheckSeverity,
    AssetKey,
    AssetMaterialization,
    AssetSelection,
    AssetSpec,
    AutomationCondition,
    DagsterInstance,
    Definitions,
    ExecuteInProcessResult,
    asset,
    define_asset_job,
    evaluate_automation_conditions,
    multi_asset,
)
from lakehouse.lib.automation_targets import sync_and_stage_target
from lakehouse.lib.history_load_guard import (
    CHECK_NAME,
    LOG_PREFIX,
    GuardedTable,
    allowed_delete_snapshots,
    guarded_tables,
    non_airbyte_load_groups,
    parse_load_counts,
)
from ol_dbt_cli.lib.inventory import Unit
from ol_orchestrate.lib.automation_policies import raw_load_check_passed

SOURCE = "source.open_learning.ol_warehouse_raw_data."
DBT_MODULE = "lakehouse.assets.lakehouse.dbt"
ASSET_MODULE = "lakehouse.assets.history_load_guard"


@pytest.fixture
def asset_module() -> Iterator[types.ModuleType]:
    """Import the check module without a dbt manifest.

    It imports dbt_credentials and dbt_vars from the dbt asset module,
    which reads target/manifest.json at import, and the pytest job has none.
    Running a check calls both, so they are stood in for: no credentials to
    inject, and no dev vars.
    """
    import lakehouse.assets  # noqa: PLC0415

    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(
            sys.modules,
            DBT_MODULE,
            types.SimpleNamespace(
                dbt_credentials=lambda _starrocks: nullcontext(), dbt_vars=list
            ),
        )
        patch.delitem(sys.modules, ASSET_MODULE, raising=False)
        try:
            yield importlib.import_module(ASSET_MODULE)
        finally:
            sys.modules.pop(ASSET_MODULE, None)
            if hasattr(lakehouse.assets, "history_load_guard"):
                del lakehouse.assets.history_load_guard


def _snapshot(
    name: str,
    raw_tables: list[str],
    *,
    absence: str = "deleted",
    unique_key: str | list[str] = "id",
    keyset_table: str | None = None,
) -> dict[str, Any]:
    raw_history: dict[str, Any] = {
        "unit": "x/app_postgres",
        "absence": absence,
        "delete_capture": "keyset" if keyset_table else "full_read",
    }
    if keyset_table:
        raw_history |= {"keyset_table": keyset_table, "keyset_lakes": ["qa"]}
    return {
        "name": name,
        "resource_type": "snapshot",
        "config": {"meta": {"raw_history": raw_history}, "unique_key": unique_key},
        "depends_on": {"nodes": [SOURCE + table for table in raw_tables]},
    }


def _manifest(*nodes: dict[str, Any]) -> dict[str, Any]:
    return {
        "metadata": {"project_name": "open_learning"},
        "nodes": {f"snapshot.open_learning.{node['name']}": node for node in nodes},
    }


def test_a_live_delete_recording_snapshot_guards_its_raw_table() -> None:
    manifest = _manifest(_snapshot("snapshot_raw__x__a", ["raw__x__a"]))

    assert guarded_tables(manifest) == [
        GuardedTable(
            snapshot="snapshot_raw__x__a", raw_table="raw__x__a", unique_key=("id",)
        )
    ]


def test_a_keyset_snapshot_guards_the_raw_table_not_the_keyset() -> None:
    manifest = _manifest(
        _snapshot(
            "snapshot_raw__x__a",
            ["raw__x__a", "raw__x__a__keyset"],
            keyset_table="raw__x__a__keyset",
        )
    )

    assert [table.raw_table for table in guarded_tables(manifest)] == ["raw__x__a"]


def test_a_composite_key_is_kept_whole() -> None:
    manifest = _manifest(
        _snapshot("snapshot_raw__x__a", ["raw__x__a"], unique_key=["a", "b"])
    )

    assert guarded_tables(manifest)[0].unique_key == ("a", "b")


def test_the_snapshot_delete_fraction_reaches_the_macro() -> None:
    node = _snapshot("snapshot_raw__x__a", ["raw__x__a"])
    node["config"]["meta"]["raw_history"]["max_delete_fraction"] = 0.75
    other = _snapshot("snapshot_raw__x__b", ["raw__x__b"])

    tables = guarded_tables(_manifest(node, other))

    assert [table.macro_arg()["max_delete_fraction"] for table in tables] == [
        0.75,
        None,
    ]


def test_a_key_the_snapshot_quoted_is_passed_bare() -> None:
    """The macro quotes it again for its own engine; twice breaks the SQL."""
    manifest = _manifest(
        _snapshot(
            "snapshot_raw__x__a",
            ["raw__x__a"],
            unique_key=['"Email"', '"Program Title"'],
        )
    )

    assert guarded_tables(manifest)[0].unique_key == ("Email", "Program Title")


@pytest.mark.parametrize(
    "node",
    [
        _snapshot("snapshot_raw__x__a", ["raw__x__a"], absence="aged_out"),
        {**_snapshot("model_a", ["raw__x__a"]), "resource_type": "model"},
        {
            **_snapshot("snapshot_hand_written", ["raw__x__a"]),
            "config": {"meta": {}, "unique_key": "id"},
        },
    ],
    ids=["aged-out", "model", "hand-written-snapshot"],
)
def test_other_nodes_are_not_guarded(node: dict[str, Any]) -> None:
    assert guarded_tables(_manifest(node)) == []


def test_a_snapshot_reading_two_raw_tables_is_refused() -> None:
    manifest = _manifest(_snapshot("snapshot_raw__x__a", ["raw__x__a", "raw__x__b"]))

    with pytest.raises(ValueError, match="expected exactly one"):
        guarded_tables(manifest)


def test_the_allow_list_takes_snapshot_or_raw_table_names() -> None:
    selected = [
        _snapshot("snapshot_raw__x__a", ["raw__x__a"]),
        _snapshot("snapshot_raw__x__b", ["raw__x__b"]),
        {**_snapshot("model_c", ["raw__x__c"]), "resource_type": "model"},
    ]

    assert allowed_delete_snapshots(
        ["raw__x__b", "snapshot_raw__x__a", "snapshot_raw__x__b"], selected
    ) == ["snapshot_raw__x__a", "snapshot_raw__x__b"]


@pytest.mark.parametrize(
    "name",
    ["raw__x__z", "snapshot_raw__x__aged", "raw__x__aged"],
    ids=["not-selected", "aged-out-snapshot", "aged-out-raw-table"],
)
def test_an_allow_list_entry_that_would_allow_nothing_is_refused(name: str) -> None:
    """A run that names the wrong table must fail, not let the guard trip anyway."""
    selected = [
        _snapshot("snapshot_raw__x__a", ["raw__x__a"]),
        _snapshot("snapshot_raw__x__aged", ["raw__x__aged"], absence="aged_out"),
    ]

    with pytest.raises(ValueError, match=name):
        allowed_delete_snapshots(["raw__x__a", name], selected)


def _line(**overrides: Any) -> str:
    fields = {
        "snapshot": "snapshot_raw__x__a",
        "raw_table": "raw__x__a",
        "loaded_keys": 40,
        "snapshot_open_records": 100,
        "missing_keys": 60,
        "max_fraction": 0.1,
        "min_count": 10,
        "short": True,
    } | overrides
    return LOG_PREFIX + json.dumps(fields)


def test_the_macro_lines_are_read_and_other_messages_skipped() -> None:
    counts = parse_load_counts(
        ["Running with dbt=1.10", _line(), _line(raw_table="raw__x__b", short=False)]
    )

    assert set(counts) == {"raw__x__a", "raw__x__b"}
    assert counts["raw__x__a"].short
    assert not counts["raw__x__b"].short


def test_a_snapshot_not_yet_run_says_so() -> None:
    count = parse_load_counts(
        [_line(snapshot_open_records=None, missing_keys=0, short=False)]
    )["raw__x__a"]

    assert "has not run yet" in count.describe()


def test_checks_are_built_per_airbyte_group_for_the_tables_lakehouse_loads(
    asset_module: types.ModuleType,
) -> None:
    tables = [
        GuardedTable("snapshot_raw__x__a", "raw__x__a", ("id",)),
        GuardedTable("snapshot_raw__x__b", "raw__x__b", ("id",)),
        GuardedTable("snapshot_raw__y__c", "raw__y__c", ("id",)),
        # Loaded by dlt in data_loading: no Airbyte group, so no check here.
        GuardedTable("snapshot_raw__z__d", "raw__z__d", ("id",)),
    ]
    groups = {
        AssetKey(["ol_warehouse_raw_data", "raw__x__a"]): "x_app",
        AssetKey(["ol_warehouse_raw_data", "raw__x__b"]): "x_app",
        AssetKey(["ol_warehouse_raw_data", "raw__y__c"]): "y_app",
    }

    checks = asset_module.build_history_load_guard_checks(tables, groups)

    by_group = {
        check.node_def.name: {spec.key for spec in check.check_specs}
        for check in checks
    }
    assert by_group == {
        "history_load_guard_x_app": {
            AssetCheckKey(AssetKey(["ol_warehouse_raw_data", "raw__x__a"]), CHECK_NAME),
            AssetCheckKey(AssetKey(["ol_warehouse_raw_data", "raw__x__b"]), CHECK_NAME),
        },
        "history_load_guard_y_app": {
            AssetCheckKey(AssetKey(["ol_warehouse_raw_data", "raw__y__c"]), CHECK_NAME)
        },
    }
    # Blocking would hold back staging for the whole connection on one failure.
    assert not any(spec.blocking for check in checks for spec in check.check_specs)


GUARDED = [
    GuardedTable("snapshot_raw__x__a", "raw__x__a", ("id",)),
    GuardedTable("snapshot_raw__x__b", "raw__x__b", ("id",)),
]


class _Event:
    def __init__(self, msg: str) -> None:
        self.raw_event = {"info": {"msg": msg}}


class FakeDbt:
    """Stands in for DbtCliResource: replays log lines, then optionally fails."""

    def __init__(self, lines: list[str], error: Exception | None = None) -> None:
        """Replay ``lines`` as dbt log messages, then raise ``error`` if given."""
        self.lines = lines
        self.error = error
        self.calls: list[list[str]] = []

    def cli(self, args: list[str], *, raise_on_error: bool) -> "FakeDbt":
        """Record the invocation; a dbt error must fail the step."""
        assert raise_on_error
        self.calls.append(args)
        return self

    def stream_raw_events(self) -> Iterator[_Event]:
        """Yield the lines, then fail as a dbt process dying mid-stream would."""
        yield from (_Event(line) for line in self.lines)
        if self.error:
            raise self.error

    def tables_asked_for(self) -> list[str]:
        """Return the raw tables passed to the macro in the one invocation."""
        (args,) = self.calls
        return [
            t["raw_table"] for t in json.loads(args[args.index("--args") + 1])["tables"]
        ]


def _count(table: str, *, short: bool) -> str:
    return _line(
        snapshot=f"snapshot_{table}",
        raw_table=table,
        short=short,
        missing_keys=60 if short else 0,
    )


def _run_check(
    asset_module: types.ModuleType,
    dbt: FakeDbt,
    *,
    tables: list[GuardedTable] = GUARDED,
    allow_short: tuple[str, ...] = (),
) -> ExecuteInProcessResult:
    (check,) = asset_module.build_history_load_guard_checks(
        GUARDED, {table.raw_key: "x_app" for table in GUARDED}
    )
    defs = Definitions(
        assets=[AssetSpec(table.raw_key) for table in GUARDED],
        asset_checks=[check],
        resources={"dbt": dbt, "starrocks": object()},
        jobs=[
            define_asset_job(
                "guard",
                selection=AssetSelection.checks(
                    *(AssetCheckKey(table.raw_key, CHECK_NAME) for table in tables)
                ),
            )
        ],
    )
    run_config = {
        "ops": {
            "history_load_guard_x_app": {"config": {"allow_short": list(allow_short)}}
        }
    }
    return defs.resolve_job_def("guard").execute_in_process(
        run_config=run_config, raise_on_error=False
    )


def _evaluations(result: ExecuteInProcessResult) -> dict[str, Any]:
    return {
        evaluation.asset_key.path[-1]: evaluation
        for evaluation in result.get_asset_check_evaluations()
    }


def test_a_short_load_fails_at_error_and_a_full_one_passes(
    asset_module: types.ModuleType,
) -> None:
    dbt = FakeDbt([_count("raw__x__a", short=True), _count("raw__x__b", short=False)])

    evaluations = _evaluations(_run_check(asset_module, dbt))

    assert not evaluations["raw__x__a"].passed
    assert evaluations["raw__x__a"].severity == AssetCheckSeverity.ERROR
    assert evaluations["raw__x__b"].passed


def test_only_the_selected_tables_are_counted(asset_module: types.ModuleType) -> None:
    dbt = FakeDbt([_count("raw__x__b", short=False)])

    result = _run_check(asset_module, dbt, tables=GUARDED[1:])

    assert dbt.tables_asked_for() == ["raw__x__b"]
    assert set(_evaluations(result)) == {"raw__x__b"}


def test_allow_short_passes_a_short_load_and_says_so(
    asset_module: types.ModuleType,
) -> None:
    dbt = FakeDbt([_count("raw__x__a", short=True), _count("raw__x__b", short=False)])

    evaluations = _evaluations(
        _run_check(asset_module, dbt, allow_short=("raw__x__a",))
    )

    assert evaluations["raw__x__a"].passed
    assert "(allowed for this run)" in evaluations["raw__x__a"].description


@pytest.mark.parametrize(
    "dbt",
    [
        FakeDbt([_count("raw__x__a", short=False)]),
        FakeDbt([_count("raw__x__a", short=False)], error=RuntimeError("dbt died")),
    ],
    ids=["a-table-without-a-count", "dbt-fails-after-a-count"],
)
def test_an_incomplete_answer_records_no_result_for_any_table(
    asset_module: types.ModuleType, dbt: FakeDbt
) -> None:
    """No result for the latest load keeps every snapshot in the group waiting."""
    result = _run_check(asset_module, dbt)

    assert not result.success
    assert _evaluations(result) == {}


def _unit(deployment: str, layer: str, loader: str, *raw_tables: str) -> Unit:
    return Unit(
        path=Path(f"{deployment}__{layer}.yml"),
        data={
            "deployment": deployment,
            "layer": layer,
            "loader": loader,
            "tables": [{"name": t, "raw_table": t} for t in raw_tables],
        },
    )


def test_tables_another_location_loads_are_grouped_by_unit() -> None:
    groups = non_airbyte_load_groups(
        [
            _unit("x", "app_postgres", "dlt", "raw__x__a", "raw__x__b"),
            _unit("y", "api", "dagster", "raw__y__c"),
            # Airbyte tables are grouped by their connection instead.
            _unit("z", "app_postgres", "airbyte", "raw__z__d"),
        ]
    )

    assert groups == {
        AssetKey(["ol_warehouse_raw_data", "raw__x__a"]): "x__app_postgres",
        AssetKey(["ol_warehouse_raw_data", "raw__x__b"]): "x__app_postgres",
        AssetKey(["ol_warehouse_raw_data", "raw__y__c"]): "y__api",
    }


class _UnitGuard:
    """A unit's check, its sensor and one snapshot on an ephemeral instance.

    The load runs in data_loading, so lakehouse sees only its materialization,
    reported here as a runless event.
    """

    def __init__(self, asset_module: types.ModuleType) -> None:
        table = GUARDED[0]
        self.raw_key = table.raw_key
        self.check_key = AssetCheckKey(table.raw_key, CHECK_NAME)
        self.snapshot_key = AssetKey(table.snapshot)
        (check,), sensors = asset_module.build_unit_history_load_guards(
            [table], {table.raw_key: "x__app_postgres"}, automated=True
        )

        @asset(
            key=self.snapshot_key,
            deps=[table.raw_key],
            automation_condition=AutomationCondition.eager()
            & raw_load_check_passed(self.check_key),
        )
        def snapshot() -> None: ...

        self.defs = Definitions(
            assets=[snapshot],
            asset_checks=[check],
            sensors=sensors,
            resources={"dbt": FakeDbt([]), "starrocks": object()},
        )
        self.instance = DagsterInstance.ephemeral()
        self.cursor: Any = None

    def tick(self) -> set[Any]:
        result = evaluate_automation_conditions(
            defs=self.defs, instance=self.instance, cursor=self.cursor
        )
        self.cursor = result.cursor
        # get_num_requested counts asset keys only, so a check's request is
        # read from its result.
        return {r.key for r in result.results if r.true_subset.size}

    def load(self) -> None:
        self.instance.report_runless_asset_event(AssetMaterialization(self.raw_key))

    def check_result(self, *, passed: bool) -> None:
        self.instance.report_runless_asset_event(
            AssetCheckEvaluation(
                asset_key=self.raw_key, check_name=CHECK_NAME, passed=passed
            )
        )


def test_a_dlt_load_requests_its_check_and_a_short_one_holds_the_snapshot(
    asset_module: types.ModuleType,
) -> None:
    guard = _UnitGuard(asset_module)

    assert guard.tick() == set()

    guard.load()
    assert guard.tick() == {guard.check_key}

    guard.check_result(passed=False)
    assert guard.tick() == set()

    guard.load()
    assert guard.tick() == {guard.check_key}

    guard.check_result(passed=True)
    assert guard.tick() == {guard.snapshot_key}


def test_a_load_before_the_sensors_first_tick_is_checked(
    asset_module: types.ModuleType,
) -> None:
    """The cutover's first dlt load can finish before the new sensor ticks."""
    guard = _UnitGuard(asset_module)

    guard.load()
    assert guard.tick() == {guard.check_key}
    assert guard.tick() == set()


def test_a_load_checked_before_the_sensors_first_tick_is_not_checked_again(
    asset_module: types.ModuleType,
) -> None:
    """The last Airbyte sync before a cutover ran this check in its own job."""
    guard = _UnitGuard(asset_module)

    guard.load()
    guard.check_result(passed=True)
    assert guard.check_key not in guard.tick()


def test_unit_checks_get_a_condition_and_a_sensor_only_where_automated(
    asset_module: types.ModuleType,
) -> None:
    groups = {table.raw_key: "x__app_postgres" for table in GUARDED}

    checks, sensors = asset_module.build_unit_history_load_guards(
        GUARDED, groups, automated=True
    )
    (sensor,) = sensors
    assert sensor.name == "history_load_guard_automation_sensor"
    keys = {spec.key for check in checks for spec in check.check_specs}
    assert (
        sensor.asset_selection.resolve_checks(
            Definitions(
                asset_checks=checks,
                resources={"dbt": FakeDbt([]), "starrocks": object()},
            ).resolve_asset_graph()
        )
        == keys
    )
    assert all(
        spec.automation_condition is not None
        for check in checks
        for spec in check.check_specs
    )

    checks, sensors = asset_module.build_unit_history_load_guards(
        GUARDED, groups, automated=False
    )
    assert sensors == []
    assert all(
        spec.automation_condition is None
        for check in checks
        for spec in check.check_specs
    )


def test_no_unit_check_means_no_sensor(asset_module: types.ModuleType) -> None:
    """Today every guarded table loads by Airbyte, so nothing is registered."""
    assert asset_module.build_unit_history_load_guards(GUARDED, {}, automated=True) == (
        [],
        [],
    )


def test_a_paused_connections_job_leaves_out_the_units_check(
    asset_module: types.ModuleType,
) -> None:
    """A cut-over table its paused Airbyte connection still declares.

    The job would run the unit's check; a failed sync would then leave the
    check unexecuted against the latest dlt load and hold the snapshot.
    """
    airbyte_table, cut_over = GUARDED
    group = "x_s3_data_lake"

    @multi_asset(
        specs=[
            AssetSpec(airbyte_table.raw_key, group_name=group),
            AssetSpec(cut_over.raw_key, group_name=group),
        ]
    )
    def sync(): ...

    @asset(group_name="staging", deps=[cut_over.raw_key])
    def stg() -> None: ...

    @asset(
        key=AssetKey(cut_over.snapshot), group_name="history", deps=[cut_over.raw_key]
    )
    def snapshot() -> None: ...

    airbyte_checks = asset_module.build_history_load_guard_checks(
        [airbyte_table], {airbyte_table.raw_key: group}
    )
    unit_checks, _ = asset_module.build_unit_history_load_guards(
        [cut_over], {cut_over.raw_key: "x__app_postgres"}, automated=True
    )
    defs = Definitions(
        assets=[sync, stg, snapshot],
        asset_checks=[*airbyte_checks, *unit_checks],
        resources={"dbt": FakeDbt([]), "starrocks": object()},
    )
    graph = defs.resolve_asset_graph()
    selection = sync_and_stage_target(group, unit_checks)

    assert selection.resolve(graph) == {
        airbyte_table.raw_key,
        cut_over.raw_key,
        AssetKey("stg"),
    }
    assert selection.resolve_checks(graph) == {
        AssetCheckKey(airbyte_table.raw_key, CHECK_NAME)
    }
