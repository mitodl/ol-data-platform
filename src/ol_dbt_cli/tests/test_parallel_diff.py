from typing import Any

import pytest

from ol_dbt_cli.lib.parallel_diff import (
    ModelSpec,
    NoComparableColumnsError,
    compare_model,
    comparison_expression,
    fingerprint_sql,
    key_profile_sql,
    keyed_comparison_sql,
    model_specs,
    plan_columns,
    render_report,
)

CATALOG = "ol_data_lake_production"


def test_spec_names_both_relations():
    spec = ModelSpec("model.p.dim_user", "dimensional", "dim_user", ("user_pk",))
    assert spec.canonical == "ol_warehouse_production_dimensional.dim_user"
    assert spec.parallel == "ol_warehouse_production_starrocks_dimensional.dim_user"


@pytest.mark.parametrize(
    ("canonical_type", "parallel_type", "expected"),
    [
        ("varchar(65533)", "varchar(1048576)", "cast(`c` as varchar)"),
        ("bigint", "int", "cast(`c` as varchar)"),
        ("datetime", "datetime", "cast(`c` as varchar)"),
        ("date", "datetime", "cast(cast(`c` as datetime) as varchar)"),
        ("double", "decimal(38,5)", "cast(round(cast(`c` as double), 5) + 0.0 as varchar)"),
        ("decimal(38,2)", "decimal(38,5)", "cast(round(cast(`c` as double), 5) + 0.0 as varchar)"),
        ("decimal(38,10)", "decimal(38,10)", "cast(`c` as varchar)"),
        ("map<varchar,int>", "map<varchar,int>", "cast(to_json(`c`) as varchar)"),
        (
            "array<varchar>",
            "array<varchar(10)>",
            "array_join(array_map(e -> concat(cast(length(e) as varchar), ':', e), "
            "cast(`c` as array<varchar>)), '|', '#NULL#')",
        ),
        ("array<array<int>>", "array<array<int>>", None),
        ("array<varchar>", "varchar", None),
    ],
)
def test_comparison_expression(canonical_type, parallel_type, expected):
    assert comparison_expression("c", canonical_type, parallel_type) == expected


def test_plan_columns_splits_shared_one_sided_and_uncomparable():
    plan = plan_columns(
        {"id": "bigint", "name": "varchar", "tags": "array<array<int>>", "old": "int", "dbt_valid_from": "datetime"},
        {
            "id": "bigint",
            "name": "varchar(10)",
            "tags": "array<array<int>>",
            "new": "int",
            "dbt_valid_from": "datetime",
        },
    )
    assert plan.compared == ["id", "name"]
    assert plan.uncomparable == ["tags"]
    assert plan.only_canonical == ["old"]
    assert plan.only_parallel == ["new"]
    assert plan.type_differences == {"name": ("varchar", "varchar(10)")}


def test_plan_columns_refuses_nothing_to_compare():
    with pytest.raises(NoComparableColumnsError):
        plan_columns({"a": "int"}, {"b": "int"})


def test_fingerprint_marks_nulls_and_sums_as_largeint():
    plan = plan_columns({"a": "int", "b": "varchar"}, {"a": "int", "b": "varchar"})
    sql = fingerprint_sql(CATALOG, "s.t", plan)
    assert "coalesce(concat(cast(length(cast(`a` as varchar)) as varchar), ':', cast(`a` as varchar)), '#NULL#')" in sql
    assert "sum(cast(xx_hash3_64(concat_ws('|'," in sql
    assert sql.endswith(f"from {CATALOG}.s.t")


def test_keyed_comparison_is_null_safe_and_counts_one_sided_keys():
    spec = ModelSpec("m", "mart", "t", ("k1", "k2"))
    plan = plan_columns({"k1": "int", "k2": "int", "v": "varchar"}, {"k1": "int", "k2": "int", "v": "varchar"})
    sql = keyed_comparison_sql(CATALOG, spec, plan)
    assert "full outer join b on a.diff_key = b.diff_key" in sql
    assert "not (a.c2 <=> b.c2)" in sql
    assert sql.count("where `k1` is not null and `k2` is not null") == 2
    assert f"from {CATALOG}.ol_warehouse_production_mart.t" in sql
    assert f"from {CATALOG}.ol_warehouse_production_starrocks_mart.t" in sql


def _model(name, schema, materialized="table", unique_key=None, enabled=True):
    return {
        "resource_type": "model",
        "name": name,
        "alias": name,
        "config": {"schema": schema, "materialized": materialized, "unique_key": unique_key, "enabled": enabled},
    }


def _test(attached, name, **kwargs):
    return {"resource_type": "test", "attached_node": attached, "test_metadata": {"name": name, "kwargs": kwargs}}


def test_model_specs_picks_tables_and_the_narrowest_tested_key():
    manifest = {
        "nodes": {
            "model.p.a": _model("a", "mart"),
            "model.p.b": _model("b", "mart", materialized="incremental", unique_key=["x", "y"]),
            "model.p.c": _model("c", "mart", materialized="view"),
            "model.p.d": _model("d", "staging"),
            "model.p.e": _model("e", "mart", enabled=False),
            "test.p.1": _test("model.p.a", "unique_combination_of_columns", combination_of_columns=["a1", "a2"]),
            "test.p.2": _test("model.p.a", "unique", column_name="a_pk"),
            "test.p.3": _test("model.p.a", "not_null", column_name="a_pk"),
        }
    }
    specs = model_specs(manifest, ["mart"])
    assert [(s.table, s.key) for s in specs] == [("a", ("a_pk",)), ("b", ("x", "y"))]


def _fake_query(
    tables: dict[str, dict[str, str]],
    fingerprints: dict[str, dict[str, Any]],
    keyed: dict[str, Any],
    profile: dict[str, Any] | None = None,
):
    executed = []
    profile = profile or {"null_keys": 0, "duplicate_keys": 0}

    def query(sql: str) -> list[dict[str, Any]]:
        executed.append(sql)
        if sql.startswith("describe"):
            relation = sql.removeprefix(f"describe {CATALOG}.")
            if relation not in tables:
                raise LookupError(relation)
            return [{"Field": c, "Type": t} for c, t in tables[relation].items()]
        if "row_hash_sum" in sql:
            relation = sql.rsplit(f"from {CATALOG}.", 1)[1]
            return [fingerprints[relation]]
        if "duplicate_keys" in sql:
            return [profile]
        return [keyed]

    return query, executed


SPEC = ModelSpec("model.p.t", "mart", "t", ("id",))
COLUMNS = {"id": "bigint", "v": "varchar"}


def test_compare_model_match_skips_the_join():
    same = {"row_count": 3, "row_hash_sum": 42}
    query, executed = _fake_query(
        {SPEC.canonical: COLUMNS, SPEC.parallel: COLUMNS}, {SPEC.canonical: same, SPEC.parallel: same}, {}
    )
    result = compare_model(SPEC, query, CATALOG)
    assert result["status"] == "match"
    assert result["rows"] == {"canonical": 3, "parallel": 3}
    assert not any("full outer join" in sql for sql in executed)


def test_compare_model_differs_reports_columns():
    query, _ = _fake_query(
        {SPEC.canonical: COLUMNS, SPEC.parallel: COLUMNS},
        {SPEC.canonical: {"row_count": 3, "row_hash_sum": 1}, SPEC.parallel: {"row_count": 4, "row_hash_sum": 2}},
        {"joined_rows": 4, "only_canonical": 0, "only_parallel": 1, "c0": 0, "c1": 2},
    )
    result = compare_model(SPEC, query, CATALOG)
    assert result["status"] == "differs"
    assert result["keyed"] == {
        "joined_rows": 4,
        "only_canonical": 0,
        "only_parallel": 1,
        "mismatched_columns": {"v": 2},
    }
    assert result["duplicate_keys"] == {"canonical": 0, "parallel": 0}
    assert result["null_keys"] == {"canonical": 0, "parallel": 0}


def test_compare_model_missing_side():
    query, _ = _fake_query({SPEC.canonical: COLUMNS}, {}, {})
    assert compare_model(SPEC, query, CATALOG)["status"] == "missing_parallel"


def test_render_report_groups_by_layer_and_lists_differences_first():
    report = render_report(
        [
            {"layer": "mart", "table": "a", "status": "match", "rows": {"canonical": 1, "parallel": 1}},
            {
                "layer": "mart",
                "table": "b",
                "status": "differs",
                "rows": {"canonical": 2, "parallel": 3},
                "keyed": {"joined_rows": 3, "only_canonical": 0, "only_parallel": 1, "mismatched_columns": {"v": 1}},
            },
            {"layer": "dimensional", "table": "c", "status": "missing_parallel"},
        ]
    )
    assert "| mart | 2 | 1 | 0 | 1 | 0 | 0 |" in report
    assert "| dimensional | 1 | 0 | 0 | 0 | 1 | 0 |" in report
    mart = report.split("## mart", 1)[1]
    assert mart.index("| b | differs") < mart.index("| a | match")
    assert "keys only in Trino 0, only in StarRocks 1; columns: v 1" in report


def test_copy_prefix_names_another_copy():
    manifest = {"nodes": {"model.p.a": _model("a", "staging")}}
    (spec,) = model_specs(manifest, copy_prefix="ol_warehouse_production_tmacey_rebuild")
    assert spec.parallel == "ol_warehouse_production_tmacey_rebuild_staging.a"
    assert spec.canonical == "ol_warehouse_production_staging.a"


def test_model_specs_prefers_unique_key_and_skips_filtered_and_expression_tests():
    manifest = {
        "nodes": {
            "model.p.dim": _model(
                "dim", "dimensional", materialized="incremental", unique_key=["pk", "effective_date"]
            ),
            "model.p.fact": _model("fact", "dimensional"),
            "model.p.expr": _model("expr", "dimensional"),
            "model.p.b2b": {**_model("b2b", "b2b_learner_records"), "tags": ["starrocks"]},
            "test.p.1": {
                **_test("model.p.dim", "unique", column_name="pk"),
                "config": {"where": "is_current = true"},
            },
            "test.p.2": {
                **_test("model.p.fact", "unique_combination_of_columns", combination_of_columns=["a", "b"]),
                "config": {"where": "a is not null"},
            },
            "test.p.3": _test("model.p.expr", "unique", column_name="concat(a, b)"),
        }
    }
    assert [(s.table, s.key) for s in model_specs(manifest)] == [
        ("dim", ("pk", "effective_date")),
        ("expr", ()),
        ("fact", ()),
    ]


def test_compare_model_skips_the_join_when_a_key_repeats():
    query, executed = _fake_query(
        {SPEC.canonical: COLUMNS, SPEC.parallel: COLUMNS},
        {SPEC.canonical: {"row_count": 3, "row_hash_sum": 1}, SPEC.parallel: {"row_count": 4, "row_hash_sum": 2}},
        {},
        profile={"null_keys": 5, "duplicate_keys": 1},
    )
    result = compare_model(SPEC, query, CATALOG)
    assert result["unkeyed_reason"] == "the key repeats on a side"
    assert result["null_keys"] == {"canonical": 5, "parallel": 5}
    assert not any("full outer join" in sql for sql in executed)


def test_compare_model_match_on_shared_columns_only():
    same = {"row_count": 3, "row_hash_sum": 42}
    query, _ = _fake_query(
        {SPEC.canonical: {**COLUMNS, "gone": "int"}, SPEC.parallel: COLUMNS},
        {SPEC.canonical: same, SPEC.parallel: same},
        {},
    )
    result = compare_model(SPEC, query, CATALOG)
    assert result["status"] == "match_shared_columns"
    assert result["only_canonical"] == ["gone"]


def test_keyed_comparison_renders_keys_through_the_value_expressions():
    spec = ModelSpec("m", "mart", "t", ("amount",))
    plan = plan_columns({"amount": "double", "v": "int"}, {"amount": "decimal(38,5)", "v": "int"})
    sql = keyed_comparison_sql(CATALOG, spec, plan)
    rounded = "cast(round(cast(`amount` as double), 5) + 0.0 as varchar)"
    assert (
        f"concat_ws('|', coalesce(concat(cast(length({rounded}) as varchar), ':', {rounded}), '#NULL#')) as diff_key"
        in sql
    )


@pytest.mark.parametrize(
    ("message", "missing"),
    [
        # StarRocks 4.1.9, DESCRIBE of an absent table and of an absent database.
        ("1064 (HY000): Getting analyzing error. Detail message: table : no_such_table_xyz not exists.", True),
        ("1064 (HY000): Getting analyzing error. Detail message: Database[ol_x_mart] does not exist..", True),
        ("1064 (HY000): Failed to open s3://bucket/metadata/00001.metadata.json: file not found", False),
    ],
)
def test_missing_relation_matches_only_an_absent_table_or_database(message, missing):
    from ol_dbt_cli.commands.starrocks import _MISSING_RELATION  # noqa: PLC0415

    assert bool(_MISSING_RELATION.search(message)) is missing


def test_model_specs_refuses_a_name_that_is_not_an_identifier():
    manifest = {"nodes": {"model.p.a": _model("a; drop table x", "mart")}}
    with pytest.raises(ValueError, match="not a plain identifier"):
        model_specs(manifest)


def test_key_profile_counts_keys_as_the_join_renders_them():
    plan = plan_columns({"amount": "double", "v": "int"}, {"amount": "decimal(38,5)", "v": "int"})
    sql = key_profile_sql(CATALOG, "s.t", ("amount",), plan)
    assert "count(distinct cast(round(cast(`amount` as double), 5) + 0.0 as varchar))" in sql
