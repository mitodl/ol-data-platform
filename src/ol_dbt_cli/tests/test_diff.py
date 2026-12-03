"""Tests for commands/diff.py — column reconciliation, audit_helper wrapping, CLI."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, ClassVar

import pytest

from ol_dbt_cli.commands import diff as diff_mod
from ol_dbt_cli.commands.diff import (
    InvalidIdentifierError,
    TypeDifference,
    Verdict,
    _column_bucket_aliases,
    _compare_relations_sql,
    _extract_show_rows,
    _format_sample_mismatches,
    _jinja_list,
    _relation_jinja,
    _require_non_empty,
    _resolve_raw_columns,
    _split_columns,
    _summarize_relations,
    _surrogate_alias,
    _validate_identifiers,
    column_type_differences,
    diff,
    reconcile_columns,
    utc_normalized_columns,
)

# Kept before the autouse fixture below replaces it on the module.
_real_resolve_column_types = diff_mod._resolve_column_types


def _plain(sql: str) -> str:
    """Strip ``adapter.quote`` from generated SQL, leaving the bare column names.

    The per-column query quotes every column through dbt; with the quoting
    stripped, its shape can be asserted and its SQL run on DuckDB without dbt.
    ``TestColumnQuoting`` covers the quoting itself.
    """
    sql = re.sub(r"\{\{ adapter\.quote\('(\w+)'\) \}\}", r"\1", sql)
    return re.sub(r"adapter\.quote\('(\w+)'\)", r"'\1'", sql)


def _compare_columns_sql(*args: Any, **kwargs: Any) -> str:
    return _plain(diff_mod._compare_columns_sql(*args, **kwargs))


@pytest.fixture(autouse=True)
def _no_column_types(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip the column-types query, which the command tests' blanket ``_run_dbt_show`` stubs can't answer.

    Tests of the type handling patch ``_resolve_column_types`` themselves.
    """
    monkeypatch.setattr(diff_mod, "_resolve_column_types", lambda *a, **k: ({}, {}))


def _is_column_query(inline_sql: str) -> bool:
    """Whether *inline_sql* is the per-column comparison (the only query with a full outer join)."""
    return "full outer join" in inline_sql


def _column_row(total: int, buckets: list[tuple[int, int, int]]) -> dict[str, int]:
    """Build the per-column comparison's one result row.

    *buckets* holds ``(mismatched, missing_in_old, missing_in_new)`` per column, in column order.
    """
    row = {"total_rows": total}
    for index, counts in enumerate(buckets):
        row.update(zip(_column_bucket_aliases(index), counts, strict=True))
    return row


def _all_match_row(n_columns: int, total: int) -> dict[str, int]:
    return _column_row(total, [(0, 0, 0)] * n_columns)


class TestReconcileColumns:
    def test_identical(self) -> None:
        r = reconcile_columns({"a", "b"}, {"a", "b"}, set())
        assert r.only_in_old == [] and r.only_in_new == []
        assert r.compared == ["a", "b"]
        assert not r.diverged

    def test_only_in_new(self) -> None:
        r = reconcile_columns({"a"}, {"a", "b"}, set())
        assert r.only_in_new == ["b"]
        assert r.only_in_old == []
        assert r.diverged

    def test_only_in_old(self) -> None:
        r = reconcile_columns({"a", "b"}, {"a"}, set())
        assert r.only_in_old == ["b"]
        assert r.diverged

    def test_excluded_column_is_not_a_divergence(self) -> None:
        # 'b' only in old but excluded -> not a divergence, and not compared
        r = reconcile_columns({"a", "b"}, {"a"}, {"b"})
        assert not r.diverged
        assert r.compared == ["a"]

    def test_exclude_is_case_insensitive(self) -> None:
        r = reconcile_columns({"a", "LoadedAt"}, {"a"}, {"loadedat"})
        assert not r.diverged


class TestExtractShowRows:
    def test_plain_show_object(self) -> None:
        payload = '{"node": "inline", "show": [{"x": 1}, {"x": 2}]}'
        assert _extract_show_rows(payload) == [{"x": 1}, {"x": 2}]

    def test_bare_list(self) -> None:
        assert _extract_show_rows('[{"x": 1}]') == [{"x": 1}]

    def test_log_prefixed_json(self) -> None:
        payload = (
            "12:00:00  Running with dbt=1.9\n"
            "12:00:01  Previewing inline node:\n"
            '{"node": "inline", "show": [{"in_a": true, "in_b": false, "count": 3}]}\n'
        )
        rows = _extract_show_rows(payload)
        assert rows == [{"in_a": True, "in_b": False, "count": 3}]

    def test_no_json_document_returns_none(self) -> None:
        # No JSON found at all is an anomaly (None), NOT an empty result ([]).
        assert _extract_show_rows("no json here") is None
        assert _extract_show_rows("") is None
        assert _extract_show_rows("12:00 [info] running") is None

    def test_explicit_empty_result_is_empty_list(self) -> None:
        # A genuinely empty result set is [] (distinct from the None anomaly).
        assert _extract_show_rows('{"show": []}') == []
        assert _extract_show_rows("[]") == []
        assert _extract_show_rows('12:00:00  Preview\n{"show": []}\n') == []

    def test_log_prefixed_bare_list(self) -> None:
        # A bare JSON array preceded by log lines must still be extracted.
        payload = '12:00:00  Running with dbt=1.9\n[{"in_a": true, "in_b": true, "count": 5}]\n'
        assert _extract_show_rows(payload) == [{"in_a": True, "in_b": True, "count": 5}]

    def test_json_with_trailing_log_lines(self) -> None:
        # raw_decode must tolerate trailing text after the JSON document.
        payload = '{"show": [{"x": 1}]}\n12:00:02  Done.\n'
        assert _extract_show_rows(payload) == [{"x": 1}]


class TestRunDbtShowParseAnomaly:
    def test_raises_when_dbt_exits_0_but_output_unparseable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import subprocess

        # dbt returns 0 but emits no JSON document (e.g. an unexpected future format).
        # This must raise, not silently return [] and look like a difference-free run.
        fake = subprocess.CompletedProcess(args=["dbt"], returncode=0, stdout="12:00 [info] weird output", stderr="")
        monkeypatch.setattr(diff_mod.subprocess, "run", lambda *a, **k: fake)
        with pytest.raises(RuntimeError, match="could not parse rows"):
            diff_mod._run_dbt_show("{{ x }}", tmp_path, "dev_local", 10)

    def test_returns_empty_for_explicit_empty_result(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        import subprocess

        fake = subprocess.CompletedProcess(args=["dbt"], returncode=0, stdout='{"show": []}', stderr="")
        monkeypatch.setattr(diff_mod.subprocess, "run", lambda *a, **k: fake)
        assert diff_mod._run_dbt_show("{{ x }}", tmp_path, "dev_local", 10) == []


class TestRunDbtShowOSError:
    def test_an_oversized_argument_becomes_a_runtime_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def too_long(*a: Any, **k: Any) -> Any:
            raise OSError(7, "Argument list too long")

        monkeypatch.setattr(diff_mod.subprocess, "run", too_long)
        with pytest.raises(RuntimeError, match="Argument list too long"):
            diff_mod._run_dbt_show("select 1", tmp_path, "dev_local", limit=1)


class TestSummarizeRelations:
    def test_perfect_match(self) -> None:
        rows = [{"in_a": True, "in_b": True, "count": 100}]
        counts, mismatched = _summarize_relations(rows)
        assert counts == {"old": 100, "new": 100, "delta": 0}
        assert mismatched == 0

    def test_rows_missing_from_new(self) -> None:
        rows = [
            {"in_a": True, "in_b": True, "count": 90},
            {"in_a": True, "in_b": False, "count": 10},
        ]
        counts, mismatched = _summarize_relations(rows)
        assert counts == {"old": 100, "new": 90, "delta": -10}
        assert mismatched == 10

    def test_rows_on_both_sides(self) -> None:
        rows = [
            {"in_a": True, "in_b": True, "count": 80},
            {"in_a": True, "in_b": False, "count": 5},
            {"in_a": False, "in_b": True, "count": 7},
        ]
        counts, mismatched = _summarize_relations(rows)
        assert counts == {"old": 85, "new": 87, "delta": 2}
        assert mismatched == 12


class TestFormatSampleMismatches:
    def test_value_diff_shows_only_differing_fields(self) -> None:
        # a_row/b_row share id=1 but differ only in "name" -- "other" must NOT
        # appear in the output even though it's present in both raw rows.
        rows = [
            {"id": 1, "name": "old", "other": "same", "in_a": True, "in_b": False},
            {"id": 1, "name": "new", "other": "same", "in_a": False, "in_b": True},
        ]
        lines = _format_sample_mismatches(rows, ["id"], "old_side", "new_side")
        assert lines == ["id=1: name: 'old' → 'new'"]

    def test_row_present_only_on_one_side(self) -> None:
        rows = [{"id": 2, "name": "x", "in_a": True, "in_b": False}]
        lines = _format_sample_mismatches(rows, ["id"], "old_side", "new_side")
        assert lines == ["id=2: only in old_side"]

    def test_flags_when_key_group_has_more_than_two_rows(self) -> None:
        # A non-unique primary key can put >2 rows in one group -- must flag
        # the extras rather than silently comparing only the first pair.
        rows = [
            {"id": 3, "name": "a", "in_a": True, "in_b": False},
            {"id": 3, "name": "b", "in_a": True, "in_b": False},
            {"id": 3, "name": "c", "in_a": True, "in_b": False},
        ]
        lines = _format_sample_mismatches(rows, ["id"], "old_side", "new_side")
        assert lines == ["id=3: only in old_side (+1 more rows in this key group, not shown)"]


class TestSplitColumns:
    """Comma-separated and repeated column arguments must be equivalent."""

    def test_repeated_flags(self) -> None:
        assert _split_columns(("a", "b", "c")) == ["a", "b", "c"]

    def test_comma_separated_single_token(self) -> None:
        assert _split_columns(("a,b,c",)) == ["a", "b", "c"]

    def test_comma_and_repeat_are_equivalent(self) -> None:
        assert _split_columns(("a,b,c",)) == _split_columns(("a", "b", "c"))

    def test_mixed_forms(self) -> None:
        assert _split_columns(("a,b", "c")) == ["a", "b", "c"]

    def test_surrounding_whitespace_is_stripped(self) -> None:
        # `-k "a, b"` is a single shell token; the space must not become part of
        # the identifier, or _validate_identifiers rejects a legitimate key.
        assert _split_columns(("a, b",)) == ["a", "b"]

    def test_order_is_preserved(self) -> None:
        assert _split_columns(("z,a,m",)) == ["z", "a", "m"]

    def test_duplicates_dropped_so_a_key_is_not_emitted_twice(self) -> None:
        assert _split_columns(("a,b,a",)) == ["a", "b"]
        assert _split_columns(("a", "a")) == ["a"]

    def test_empty_segments_discarded(self) -> None:
        # A trailing comma or an empty value must not reach _validate_identifiers
        # as an empty-string identifier.
        assert _split_columns(("a,",)) == ["a"]
        assert _split_columns(("a,,b",)) == ["a", "b"]
        assert _split_columns(("",)) == []

    def test_no_arguments(self) -> None:
        assert _split_columns(()) == []


class TestSplitColumnsCaseInsensitivity:
    """Warehouse identifiers are case-insensitive; dedup must match that."""

    def test_case_differing_duplicates_are_collapsed(self) -> None:
        # `-k id,ID` previously emitted the column twice AND pushed a single-column
        # key onto the composite path.
        assert _split_columns(("id,ID",)) == ["id"]

    def test_first_spelling_is_the_one_kept(self) -> None:
        # The user's spelling is what should reach the emitted SQL.
        assert _split_columns(("ID,id",)) == ["ID"]
        assert _split_columns(("Id", "iD")) == ["Id"]

    def test_case_dedup_across_separate_flags(self) -> None:
        assert _split_columns(("id", "ID")) == ["id"]

    def test_a_case_duplicate_collapses_to_the_single_key_path(self) -> None:
        # Consequence of the above: one real column must not take the composite path.
        sql = _compare_columns_sql("old_m", "new_m", _split_columns(("id,ID",)), ["some_col"])
        assert "on a_query.id = b_query.id" in sql
        assert "diff_composite_key" not in sql

    def test_distinct_names_are_not_collapsed(self) -> None:
        assert _split_columns(("k1,K2",)) == ["k1", "K2"]


class TestRequireNonEmpty:
    """An option supplied but empty must fail, not silently mean "not supplied"."""

    @pytest.mark.parametrize("given", [("",), (",",), (" ",), ("", ""), (" , ",)])
    def test_supplied_but_empty_is_rejected(self, given: tuple[str, ...]) -> None:
        with pytest.raises(InvalidIdentifierError):
            _require_non_empty("primary key", "--primary-key", given, _split_columns(given))

    def test_not_supplied_is_fine(self) -> None:
        _require_non_empty("primary key", "--primary-key", (), [])

    def test_supplied_and_usable_is_fine(self) -> None:
        _require_non_empty("primary key", "--primary-key", ("a,b",), _split_columns(("a,b",)))

    def test_error_names_the_flag_and_the_offending_values(self) -> None:
        with pytest.raises(InvalidIdentifierError, match="--primary-key"):
            _require_non_empty("primary key", "--primary-key", ("",), [])


class TestSurrogateAlias:
    """The synthetic join-key alias must never collide with a real column."""

    def test_default_alias_when_nothing_collides(self) -> None:
        assert _surrogate_alias(["k1", "k2", "some_col"]) == "ol_dbt_diff_surrogate_key"

    def test_collision_with_compared_column_is_avoided(self) -> None:
        # A model column actually named ol_dbt_diff_surrogate_key would otherwise
        # be emitted twice; audit_helper would bind primary_key and
        # column_to_compare to the same identifier and DuckDB silently resolves
        # to the FIRST match -- comparing the generated key against itself and
        # reporting a perfect match however much the real values differ.
        alias = _surrogate_alias(["k1", "k2", "ol_dbt_diff_surrogate_key"])
        assert alias != "ol_dbt_diff_surrogate_key"

    def test_collision_check_is_case_insensitive(self) -> None:
        # Warehouse identifiers are case-insensitive, so an upper/mixed-case
        # column still collides.
        for name in ("OL_DBT_DIFF_SURROGATE_KEY", "Ol_Dbt_Diff_Surrogate_Key"):
            assert _surrogate_alias(["k1", name]).lower() != name.lower()

    def test_collision_with_a_key_column_is_avoided(self) -> None:
        alias = _surrogate_alias(["ol_dbt_diff_surrogate_key", "k2", "some_col"])
        assert alias != "ol_dbt_diff_surrogate_key"

    def test_escalates_until_free(self) -> None:
        # Pathological but must terminate on a distinct, still-valid identifier.
        taken = ["ol_dbt_diff_surrogate_key", "ol_dbt_diff_surrogate_key_x"]
        alias = _surrogate_alias(taken)
        assert alias == "ol_dbt_diff_surrogate_key_x_x"

    def test_result_is_always_a_plain_identifier(self) -> None:
        # Must keep satisfying _validate_identifiers' pattern.
        taken = ["ol_dbt_diff_surrogate_key", "ol_dbt_diff_surrogate_key_x"]
        _validate_identifiers("primary key", [_surrogate_alias(taken)])


class TestSqlBuilders:
    def test_jinja_list(self) -> None:
        assert _jinja_list(["a", "b"]) == "['a', 'b']"

    def test_compare_relations_single_pk_and_exclude(self) -> None:
        sql = _compare_relations_sql("old_m", "new_m", ["id"], ["_loaded_at"], summarize=True)
        assert "ref('old_m')" in sql
        assert "ref('new_m')" in sql
        assert "primary_key='id'" in sql
        assert "exclude_columns=['_loaded_at']" in sql
        assert "summarize=true" in sql

    def test_compare_relations_composite_pk_is_comma_joined_not_a_jinja_list(self) -> None:
        # audit_helper interpolates primary_key straight into the summarize=false
        # `order by`, so a Jinja list reaches the database as the literal text
        # `['k1', 'k2']` and fails to parse. A comma-joined column list is the
        # only form that renders to valid SQL there.
        sql = _compare_relations_sql("a", "b", ["k1", "k2"], [], summarize=False)
        assert "primary_key='k1, k2'" in sql
        assert "['k1', 'k2']" not in sql
        assert "summarize=false" in sql

    def test_compare_relations_no_pk(self) -> None:
        sql = _compare_relations_sql("a", "b", [], [], summarize=True)
        assert "primary_key" not in sql


class TestRelationJinja:
    def test_non_raw_uses_ref(self) -> None:
        assert _relation_jinja("dim_user") == "ref('dim_user')"

    def test_raw_defaults_to_target_database_and_schema(self) -> None:
        expr = _relation_jinja("glue__ol_warehouse_production_reporting__enrollment_detail_report", raw=True)
        assert expr == (
            "api.Relation.create(database=target.database, schema=target.schema, "
            "identifier='glue__ol_warehouse_production_reporting__enrollment_detail_report')"
        )

    def test_raw_with_explicit_database_and_schema(self) -> None:
        expr = _relation_jinja(
            "enrollment_detail_report",
            raw=True,
            database="ol_data_lake_production",
            schema="ol_warehouse_production_reporting",
        )
        assert expr == (
            "api.Relation.create(database='ol_data_lake_production', "
            "schema='ol_warehouse_production_reporting', identifier='enrollment_detail_report')"
        )

    def test_compare_relations_sql_with_old_raw(self) -> None:
        sql = _compare_relations_sql(
            "glue__x__y",
            "new_m",
            ["id"],
            [],
            summarize=True,
            old_raw=True,
            old_schema="main",
        )
        assert "ref('glue__x__y')" not in sql
        assert "api.Relation.create(database=target.database, schema='main', identifier='glue__x__y')" in sql
        assert "ref('new_m')" in sql

    def test_compare_columns_sql_with_both_raw(self) -> None:
        sql = _compare_columns_sql(
            "old_tbl",
            "new_tbl",
            ["id"],
            ["some_col"],
            old_raw=True,
            old_database="db_a",
            old_schema="schema_a",
            new_raw=True,
            new_database="db_b",
            new_schema="schema_b",
        )
        assert "api.Relation.create(database='db_a', schema='schema_a', identifier='old_tbl')" in sql
        assert "api.Relation.create(database='db_b', schema='schema_b', identifier='new_tbl')" in sql
        assert "ref(" not in sql

    def test_compare_columns_sql_narrows_to_primary_key_and_columns(self) -> None:
        # Only the key and the compared columns ride through the join.
        sql = _compare_columns_sql("old_m", "new_m", ["id"], ["some_col", "other_col"])
        assert sql.count("select id, some_col, other_col from") == 2
        assert "select *" not in sql

    def test_compare_columns_sql_is_one_join_for_every_column(self) -> None:
        columns = [f"col{n}" for n in range(40)]
        sql = _compare_columns_sql("old_m", "new_m", ["id"], columns)
        assert sql.count("full outer join") == 1
        assert "count(*) as total_rows" in sql
        for index, column in enumerate(columns):
            assert f"a_query.{column} = b_query.{column}" in sql
            for alias in _column_bucket_aliases(index):
                assert f"as {alias}" in sql

    def test_compare_columns_sql_follows_audit_helpers_bucket_order(self) -> None:
        # The order decides the bucket: equal and both-null rows are matches
        # before a missing key is considered, as in compare_column_values.
        sql = _compare_columns_sql("old_m", "new_m", ["id"], ["amt"])
        matched = "when a_query.amt = b_query.amt then null when a_query.amt is null and b_query.amt is null then null"
        assert f"count(case {matched} when a_query.id is null then 1 end) as c0_missing_in_old" in sql
        assert (
            f"count(case {matched} when a_query.id is null then null when b_query.id is null then 1 end)"
            " as c0_missing_in_new"
        ) in sql
        assert (
            f"count(case {matched} when a_query.id is null then null when b_query.id is null then null else 1 end)"
            " as c0_mismatched"
        ) in sql

    def test_compare_columns_sql_composite_pk_uses_a_surrogate_join_key(self) -> None:
        # The equi-join needs one key column on both sides, so a composite key is
        # collapsed into one hashed column inside a_query/b_query.
        sql = _compare_columns_sql("old_m", "new_m", ["k1", "k2"], ["some_col"])
        assert "on a_query.ol_dbt_diff_surrogate_key = b_query.ol_dbt_diff_surrogate_key" in sql
        # Must NOT be dbt_utils.generate_surrogate_key -- it joins components with
        # a literal '-' without encoding boundaries, so ('a-b','c') and ('a','b-c')
        # collide and would pair two distinct keys as one row.
        assert "generate_surrogate_key" not in sql
        assert "a_query.k1" not in sql

    def test_compare_columns_sql_composite_pk_selects_key_on_both_sides(self) -> None:
        # The surrogate must exist in a_query AND b_query for the join to resolve.
        sql = _compare_columns_sql("old_m", "new_m", ["k1", "k2"], ["some_col"])
        select_clause = "select {{ diff_composite_key(['k1', 'k2']) }} as ol_dbt_diff_surrogate_key, some_col from"
        assert sql.count(select_clause) == 2

    def test_compare_columns_sql_alias_does_not_shadow_a_compared_column(self) -> None:
        # Regression for the silent false negative: comparing a column that is
        # itself named ol_dbt_diff_surrogate_key must not emit that identifier
        # twice in one select, wherever it sits in the column list.
        sql = _compare_columns_sql("old_m", "new_m", ["k1", "k2"], ["a", "ol_dbt_diff_surrogate_key"])
        assert "as ol_dbt_diff_surrogate_key," not in sql
        assert "as ol_dbt_diff_surrogate_key_x, a, ol_dbt_diff_surrogate_key from" in sql
        assert "on a_query.ol_dbt_diff_surrogate_key_x = b_query.ol_dbt_diff_surrogate_key_x" in sql
        assert "a_query.ol_dbt_diff_surrogate_key = b_query.ol_dbt_diff_surrogate_key then" in sql

    def test_compare_columns_sql_single_pk_keeps_the_real_column(self) -> None:
        # No surrogate for a single key -- the real column joins directly.
        sql = _compare_columns_sql("old_m", "new_m", ["id"], ["some_col"])
        assert "on a_query.id = b_query.id" in sql
        assert "surrogate_key" not in sql


class TestCompareColumns:
    """Bucket accounting for the one-row per-column comparison."""

    def _run(
        self,
        rows: list[dict[str, Any]],
        columns: list[str],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> list[diff_mod.ColumnMismatch]:
        calls: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            calls.append(inline_sql)
            return rows

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        result = diff_mod._compare_columns("old_m", "new_m", ["id"], columns, tmp_path, "dev_local")
        assert len(calls) == 1
        return result

    def test_only_value_differences_count_toward_mismatch_rate(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [_column_row(10, [(4, 1, 3), (0, 1, 3)])]
        amt, name = self._run(rows, ["amt", "name"], tmp_path, monkeypatch)
        assert (amt.column, amt.mismatched_rows, amt.mismatch_rate) == ("amt", 4, 0.4)  # 4 of 10 joined rows
        assert (amt.missing_in_old, amt.missing_in_new) == (1, 3)
        # Rows present on one side only are not a value mismatch.
        assert (name.column, name.mismatched_rows, name.mismatch_rate) == ("name", 0, 0.0)
        assert (name.missing_in_old, name.missing_in_new) == (1, 3)

    def test_upper_case_output_names_are_read(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        rows = [{key.upper(): value for key, value in _column_row(5, [(2, 0, 0)]).items()}]
        (amt,) = self._run(rows, ["amt"], tmp_path, monkeypatch)
        assert amt.mismatched_rows == 2

    def test_returns_nothing_when_the_join_is_empty(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self._run([_all_match_row(1, 0)], ["amt"], tmp_path, monkeypatch) == []

    def test_a_result_that_is_not_one_row_raises(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        with pytest.raises(RuntimeError, match="returned 0 rows"):
            self._run([], ["amt"], tmp_path, monkeypatch)

    def test_a_missing_bucket_raises_rather_than_reading_as_zero(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with pytest.raises(RuntimeError, match="missing c0_mismatched, c0_missing_in_old, c0_missing_in_new"):
            self._run([{"total_rows": 10}], ["amt"], tmp_path, monkeypatch)

    def test_columns_past_the_inline_sql_budget_split_into_more_queries(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        columns = [f"a_rather_long_column_name_number_{n:03d}" for n in range(400)]
        queries: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            queries.append(inline_sql)
            return [_column_row(10, [(1, 0, 0)] * inline_sql.count("_mismatched"))]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        result = diff_mod._compare_columns("old_m", "new_m", ["id"], columns, tmp_path, "dev_local")
        assert len(queries) > 1
        assert all(len(q.encode()) <= diff_mod._MAX_INLINE_SQL_BYTES for q in queries)
        assert [m.column for m in result] == columns

    def test_one_query_while_under_the_budget(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        columns = [f"col{n}" for n in range(40)]
        result = self._run([_column_row(10, [(0, 0, 0)] * 40)], columns, tmp_path, monkeypatch)
        assert [m.column for m in result] == columns


class TestCompareColumnsSqlOnDuckDB:
    """Run the generated SQL, so the bucket rules are checked against an engine and not only as text.

    Each key covers one case audit_helper's compare_column_values buckets
    differently; the expected counts are what its 0.12 macro returns for the
    same rows.
    """

    _OLD = [
        (1, "a", "same", 1),  # equal
        (2, "a", "old", 2),  # values differ
        (3, "a", None, None),  # both null
        (4, "a", None, 4),  # null in old only
        (5, "a", "five", None),  # null in new only
        (6, "a", "x", 6),  # only in old, non-null: missing from new
        (8, "a", None, None),  # only in old, null: counts as both-null, a match
        (10, None, "nullkey", 10),  # k2 null on both sides
    ]
    _NEW = [
        (1, "a", "same", 1),
        (2, "a", "new", 3),
        (3, "a", None, None),
        (4, "a", "four", 4),
        (5, "a", None, 5),
        (7, "a", None, None),  # only in new, null: a match
        (9, "a", "y", 9),  # only in new, non-null: missing from old
        (10, None, "nullkey", 11),
    ]

    def _run(self, primary_key: list[str]) -> dict[str, tuple[int, ...]]:
        import duckdb

        con = duckdb.connect()
        for name, rows in (("old_t", self._OLD), ("new_t", self._NEW)):
            con.execute(f"create table {name} (k1 int, k2 varchar, c1 varchar, c2 int)")
            con.executemany(f"insert into {name} values (?, ?, ?, ?)", rows)  # noqa: S608
        sql = (
            _compare_columns_sql("old_m", "new_m", primary_key, ["c1", "c2"])
            .replace("{{ ref('old_m') }}", "old_t")
            .replace("{{ ref('new_m') }}", "new_t")
            # Stands in for the diff_composite_key macro, which needs dbt to render.
            .replace(
                "{{ diff_composite_key(['k1', 'k2']) }}",
                "coalesce(cast(k1 as varchar), '~') || '|' || coalesce(k2, '~')",
            )
        )
        cursor = con.execute(sql)
        row = dict(zip([d[0] for d in cursor.description], cursor.fetchone() or (), strict=True))
        return {
            column: (row["total_rows"], *(row[alias] for alias in _column_bucket_aliases(index)))
            for index, column in enumerate(["c1", "c2"])
        }

    # (total, mismatched, missing_in_old, missing_in_new) per column.
    _EXPECTED: ClassVar[dict[str, tuple[int, ...]]] = {"c1": (10, 3, 1, 1), "c2": (10, 3, 1, 1)}

    def test_scalar_key(self) -> None:
        assert self._run(["k1"]) == self._EXPECTED

    def test_composite_key(self) -> None:
        # The composite key encodes k2's null instead of dropping it, so key 10 still pairs.
        assert self._run(["k1", "k2"]) == self._EXPECTED


class TestResolveRawColumns:
    def test_returns_lowercased_keys_from_sampled_row(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        monkeypatch.setattr(diff_mod, "_run_dbt_show", lambda *a, **k: [{"Id": 1, "NAME": "x"}])
        cols, error = _resolve_raw_columns("some_view", tmp_path, "dev_local")
        assert cols == {"id", "name"}
        assert error is None

    def test_empty_result_returns_empty_set_no_error(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        monkeypatch.setattr(diff_mod, "_run_dbt_show", lambda *a, **k: [])
        cols, error = _resolve_raw_columns("some_view", tmp_path, "dev_local")
        assert cols == set()
        assert error is None

    def test_dbt_failure_returns_empty_set_and_surfaces_error(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        def boom(*a: Any, **k: Any) -> list[dict[str, Any]]:
            msg = "dbt show failed: relation glue__x__y not found"
            raise RuntimeError(msg)

        monkeypatch.setattr(diff_mod, "_run_dbt_show", boom)
        cols, error = _resolve_raw_columns("missing_view", tmp_path, "dev_local")
        assert cols == set()
        assert error == "dbt show failed: relation glue__x__y not found"


def _make_project(tmp_path: Path, old_sql: str, new_sql: str, *, new_name: str = "m_new") -> Path:
    """Create a minimal dbt project dir with two leaf models and audit_helper "installed"."""
    dbt_dir = tmp_path / "ol_dbt"
    (dbt_dir / "models").mkdir(parents=True)
    (dbt_dir / "dbt_packages" / "audit_helper").mkdir(parents=True)
    (dbt_dir / "dbt_project.yml").write_text("name: test\nprofile: test\n")
    (dbt_dir / "models" / "m_old.sql").write_text(old_sql)
    (dbt_dir / "models" / f"{new_name}.sql").write_text(new_sql)
    return dbt_dir


class TestValidateIdentifiers:
    def test_accepts_plain_identifiers(self) -> None:
        # Should not raise.
        diff_mod._validate_identifiers("model name", ["dim_user", "_stg__x", "a1"])

    @pytest.mark.parametrize(
        "bad",
        ["x{{ config }}", "a b", "a'b", "1abc", "a);drop", "ref('x')", ""],
    )
    def test_rejects_injection_and_non_identifiers(self, bad: str) -> None:
        with pytest.raises(diff_mod.InvalidIdentifierError):
            diff_mod._validate_identifiers("model name", [bad])


class TestDiffCommand:
    def test_missing_project_exits_1(self, tmp_path: Path) -> None:
        with pytest.raises(SystemExit) as exc:
            diff(old="a", new="b", dbt_dir_path=str(tmp_path / "does_not_exist"))
        assert exc.value.code == 1

    def test_injection_identifier_exits_1_before_comparison(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")

        def boom(*a: Any, **k: Any) -> list[dict[str, Any]]:
            msg = "must reject the bad identifier before ever invoking dbt"
            raise AssertionError(msg)

        monkeypatch.setattr(diff_mod, "_run_dbt_show", boom)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", primary_key=("id; drop table x",), dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_match_exits_0(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name",
        )
        monkeypatch.setattr(
            diff_mod,
            "_run_dbt_show",
            lambda *a, **k: [{"in_a": True, "in_b": True, "count": 10}],
        )
        # A clean match returns normally (no SystemExit).
        diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir))

    def test_unresolved_columns_warns_that_schema_gate_skipped(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # Models whose columns cannot be resolved (no such files, no manifest/YAML)
        # must not silently pass the schema gate — a stderr warning is emitted.
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        monkeypatch.setattr(
            diff_mod,
            "_run_dbt_show",
            lambda *a, **k: [{"in_a": True, "in_b": True, "count": 1}],
        )
        diff(old="ghost_old", new="ghost_new", dbt_dir_path=str(dbt_dir))
        err = capsys.readouterr().err
        assert "schema-divergence" in err
        assert "Warning" in err

    def test_primary_key_not_compared_per_column(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name",
        )
        compared: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if _is_column_query(inline_sql):
                compared.append(inline_sql)
                return [_all_match_row(1, 10)]
            return [{"in_a": True, "in_b": True, "count": 10}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(old="m_old", new="m_new", primary_key=("id",), dbt_dir_path=str(dbt_dir))
        assert len(compared) == 1
        assert "a_query.name = b_query.name" in _plain(compared[0])
        assert "a_query.id = b_query.id then" not in _plain(compared[0])
        assert "c1_mismatched" not in compared[0]

    def test_every_column_of_a_wide_model_is_compared_in_one_query(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:

        columns = [f"col{n:02d}" for n in range(30)]
        select = "select 1 as id, " + ", ".join(f"1 as {c}" for c in columns)
        dbt_dir = _make_project(tmp_path, select, select)
        compared: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if _is_column_query(inline_sql):
                compared.append(inline_sql)
                # Only the last column, past where the old 25-column cap cut off, differs.
                return [_column_row(10, [(0, 0, 0)] * 29 + [(1, 0, 0)])]
            return [{"in_a": True, "in_b": True, "count": 10}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", primary_key=("id",), dbt_dir_path=str(dbt_dir), output_format="json")
        assert exc.value.code == 1
        assert len(compared) == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["column_mismatches"] == [
            {
                "column": "col29",
                "mismatch_rate": 0.1,
                "mismatched_rows": 1,
                "missing_in_old": 0,
                "missing_in_new": 0,
            }
        ]
        assert not [note for note in payload["notes"] if "capped" in note]

    def test_comma_separated_primary_key_reaches_comparison_as_composite(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # End-to-end through the CLI entrypoint: `-k a,b` must behave exactly like
        # `-k a -k b`, i.e. produce the composite surrogate-key join rather than a
        # single key named "a,b" (which _validate_identifiers would reject).
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as k1, 2 as k2, 'x' as name",
            "select 1 as k1, 2 as k2, 'x' as name",
        )
        seen: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if _is_column_query(inline_sql):
                seen.append(inline_sql)
                return [_all_match_row(1, 10)]
            return [{"in_a": True, "in_b": True, "count": 10}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(old="m_old", new="m_new", primary_key=("k1,k2",), dbt_dir_path=str(dbt_dir))

        # Only `name` is compared -- both key columns were recognised as keys.
        assert len(seen) == 1
        assert "a_query.name = b_query.name" in _plain(seen[0])
        assert "c1_mismatched" not in seen[0]
        assert "diff_composite_key(['k1', 'k2'])" in _plain(seen[0])

    def test_comma_and_repeated_primary_key_produce_identical_sql(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as k1, 2 as k2, 'x' as name",
            "select 1 as k1, 2 as k2, 'x' as name",
        )

        def run(pk: tuple[str, ...]) -> list[str]:
            captured: list[str] = []

            def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
                captured.append(inline_sql)
                if _is_column_query(inline_sql):
                    return [_all_match_row(1, 10)]
                return [{"in_a": True, "in_b": True, "count": 10}]

            monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
            diff(old="m_old", new="m_new", primary_key=pk, dbt_dir_path=str(dbt_dir))
            return captured

        assert run(("k1,k2",)) == run(("k1", "k2"))

    def test_comma_separated_exclude_columns_are_all_excluded(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as a, 'y' as b",
            "select 1 as id, 'x' as a, 'y' as b",
        )
        seen: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            seen.append(inline_sql)
            if _is_column_query(inline_sql):
                return [_all_match_row(1, 10)]
            return [{"in_a": True, "in_b": True, "count": 10}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(
            old="m_old",
            new="m_new",
            primary_key=("id",),
            exclude_columns=("a,b",),
            dbt_dir_path=str(dbt_dir),
        )
        relations = [q for q in seen if "compare_relations" in q]
        assert "exclude_columns=['a', 'b']" in relations[0]
        # Both excluded, so nothing is left to compare per-column.
        assert not [q for q in seen if _is_column_query(q)]

    def test_empty_primary_key_exits_1_instead_of_silently_skipping(self, tmp_path: Path) -> None:
        # `-k ""` must not degrade into "no --primary-key given", which would
        # silently skip the per-column comparison the user asked for.
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", primary_key=("",), dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_empty_exclude_columns_exits_1(self, tmp_path: Path) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", exclude_columns=(",",), dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_unknown_primary_key_column_exits_1_before_any_warehouse_call(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A typo is a valid identifier, so identifier validation cannot catch it;
        # without this guard it reaches the warehouse as a raw column-not-found error.
        dbt_dir = _make_project(tmp_path, "select 1 as id, 'x' as name", "select 1 as id, 'x' as name")
        called: list[str] = []

        def fake_show(*a: Any, **k: Any) -> list[dict[str, Any]]:
            called.append("ran")
            return []

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", primary_key=("idd",), dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1
        assert called == []

    def test_known_primary_key_accepted_case_insensitively(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The guard must not reject a correct key spelled in a different case.
        dbt_dir = _make_project(tmp_path, "select 1 as id, 'x' as name", "select 1 as id, 'x' as name")

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if _is_column_query(inline_sql):
                return [_all_match_row(1, 1)]
            return [{"in_a": True, "in_b": True, "count": 1}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(old="m_old", new="m_new", primary_key=("ID",), dbt_dir_path=str(dbt_dir))

    def test_row_mismatch_exits_1(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name",
        )

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if "summarize=true" in inline_sql:
                return [
                    {"in_a": True, "in_b": True, "count": 9},
                    {"in_a": True, "in_b": False, "count": 1},
                ]
            return [{"id": 42}]  # sample mismatched rows

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_schema_divergence_exits_1_without_comparing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name, 2 as extra",
        )

        def boom(*a: Any, **k: Any) -> list[dict[str, Any]]:
            msg = "comparison should be skipped on schema divergence"
            raise AssertionError(msg)

        monkeypatch.setattr(diff_mod, "_run_dbt_show", boom)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_json_output_schema(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:

        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name",
        )
        monkeypatch.setattr(
            diff_mod,
            "_run_dbt_show",
            lambda *a, **k: [{"in_a": True, "in_b": True, "count": 10}],
        )
        diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir), output_format="json")
        payload = json.loads(capsys.readouterr().out)
        assert payload["verdict"] == Verdict.MATCH.value
        for key in (
            "old",
            "new",
            "target",
            "primary_key",
            "excluded_columns",
            "column_reconciliation",
            "row_counts",
            "column_mismatches",
            "sample_mismatches",
            "old_label",
            "new_label",
        ):
            assert key in payload
        assert set(payload["column_reconciliation"]) == {"only_in_old", "only_in_new", "compared", "type_differences"}
        assert payload["row_counts"] == {"old": 10, "new": 10, "delta": 0}

    def test_sample_mismatches_respect_limit(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:

        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name",
        )
        captured_limits: list[int] = []

        def fake_show(inline_sql: str, dbt_dir: Path, target: str, limit: int) -> list[dict[str, Any]]:
            captured_limits.append(limit)
            if "summarize=true" in inline_sql:
                return [
                    {"in_a": True, "in_b": True, "count": 5},
                    {"in_a": True, "in_b": False, "count": 5},
                ]
            # honor the limit the command passed for the sample query
            return [{"id": i} for i in range(limit)]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        with pytest.raises(SystemExit):
            diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir), limit=3, output_format="json")
        payload = json.loads(capsys.readouterr().out)
        assert len(payload["sample_mismatches"]) == 3
        # the sample query was invoked with the user's --limit
        assert 3 in captured_limits

    def test_dbt_failure_exits_1(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(
            tmp_path,
            "select 1 as id, 'x' as name",
            "select 1 as id, 'x' as name",
        )

        def raise_runtime(*a: Any, **k: Any) -> list[dict[str, Any]]:
            msg = "dbt show failed: boom"
            raise RuntimeError(msg)

        monkeypatch.setattr(diff_mod, "_run_dbt_show", raise_runtime)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1


class TestDiffCommandRaw:
    def test_old_schema_without_old_raw_exits_1(self, tmp_path: Path) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", old_schema="main", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_new_database_without_new_raw_exits_1(self, tmp_path: Path) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", new_database="db_b", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_injected_schema_override_rejected(self, tmp_path: Path) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", old_raw=True, old_schema="a; drop table x", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1

    def test_old_raw_match_exits_0_and_notes_resolution(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # "old" is a raw relation (e.g. a Glue view) that isn't a dbt model at all —
        # it must not go through static column resolution or ref().
        dbt_dir = _make_project(tmp_path, "select 1 as id, 'x' as name", "select 1 as id, 'x' as name")
        seen_inline: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            seen_inline.append(inline_sql)
            if "audit_helper" not in inline_sql:
                return [{"id": 1, "name": "x"}]  # raw column sample
            return [{"in_a": True, "in_b": True, "count": 10}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(
            old="glue__ol_warehouse_production_reporting__enrollment_detail_report",
            new="m_new",
            old_raw=True,
            old_schema="main",
            dbt_dir_path=str(dbt_dir),
        )
        err = capsys.readouterr().err
        assert "schema-divergence" not in err
        # ref() must never be called for the raw side.
        assert not any("ref('glue__" in sql for sql in seen_inline)
        assert any("api.Relation.create(database=target.database, schema='main'" in sql for sql in seen_inline)

    def test_auto_build_skips_raw_sides(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id, 'x' as name", "select 1 as id, 'x' as name")

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if "compare_relations" in inline_sql:
                return [{"in_a": True, "in_b": True, "count": 1}]
            return [{"id": 1, "name": "x"}]  # raw column sample, matching m_new's parsed columns

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        build_calls: list[list[str]] = []

        def fake_run(cmd: list[str], **kwargs: Any) -> Any:
            build_calls.append(cmd)
            import subprocess

            return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

        monkeypatch.setattr(diff_mod.subprocess, "run", fake_run)
        diff(
            old="glue__x__y",
            new="m_new",
            old_raw=True,
            auto_build=True,
            dbt_dir_path=str(dbt_dir),
        )
        assert len(build_calls) == 1
        select_idx = build_calls[0].index("--select") + 1
        assert build_calls[0][select_idx] == "m_new"

    def test_auto_build_skipped_entirely_when_both_raw(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id, 'x' as name", "select 1 as id, 'x' as name")
        monkeypatch.setattr(
            diff_mod,
            "_run_dbt_show",
            lambda *a, **k: [{"in_a": True, "in_b": True, "count": 1}],
        )

        def boom(*a: Any, **k: Any) -> Any:
            msg = "dbt build must not run when both sides are raw"
            raise AssertionError(msg)

        monkeypatch.setattr(diff_mod.subprocess, "run", boom)
        diff(
            old="glue__x__y",
            new="glue__a__b",
            old_raw=True,
            new_raw=True,
            auto_build=True,
            dbt_dir_path=str(dbt_dir),
        )


class TestDiffCommandLabels:
    def test_plain_diff_labels_are_unannotated(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # A plain ref()-vs-ref() diff (no --*-raw) is already unambiguous — the
        # header must not grow a "(raw)" annotation.
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        monkeypatch.setattr(diff_mod, "_run_dbt_show", lambda *a, **k: [{"in_a": True, "in_b": True, "count": 1}])
        diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir))
        out = capsys.readouterr().out
        assert "m_old → m_new" in out
        assert "(raw)" not in out

    def test_old_raw_label_annotated_with_raw(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id, 'x' as name", "select 1 as id, 'x' as name")

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            if "audit_helper" not in inline_sql:
                return [{"id": 1, "name": "x"}]
            return [{"in_a": True, "in_b": True, "count": 1}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(old="glue__x__y", new="m_new", old_raw=True, dbt_dir_path=str(dbt_dir))
        out = capsys.readouterr().out
        assert "glue__x__y (raw) → m_new" in out


class TestColumnTypes:
    @pytest.mark.parametrize(
        ("data_type", "kind"),
        [
            ("timestamp with time zone", "zoned"),
            ("timestamptz", "zoned"),
            ("timestamp(6) with time zone", "zoned"),
            ("timestamp", "plain"),
            ("timestamp(6)", "plain"),
            ("timestamp without time zone", "plain"),
            ("varchar", None),
            ("date", None),
            ("timestamp with time zone[]", None),
            ("datetime", None),
        ],
    )
    def test_timestamp_kind(self, data_type: str, kind: str | None) -> None:
        assert diff_mod._timestamp_kind(data_type) == kind

    def test_type_differences_cover_compared_columns_only(self) -> None:
        old = {"id": "bigint", "ts": "timestamp with time zone", "amount": "double", "gone": "varchar"}
        new = {"id": "bigint", "ts": "timestamp", "amount": "decimal(38,5)", "added": "varchar"}
        diffs = column_type_differences(old, new, ["amount", "id", "ts"])
        assert [(d.column, d.old_type, d.new_type) for d in diffs] == [
            ("amount", "double", "decimal(38,5)"),
            ("ts", "timestamp with time zone", "timestamp"),
        ]

    def test_utc_normalized_columns_pick_the_zoned_side(self) -> None:
        diffs = [
            TypeDifference("a", "timestamp with time zone", "timestamp"),
            TypeDifference("b", "timestamp(6)", "timestamp(6) with time zone"),
            TypeDifference("c", "double", "decimal(38,5)"),
            TypeDifference("d", "timestamp", "varchar"),
        ]
        assert utc_normalized_columns(diffs) == (frozenset({"a"}), frozenset({"b"}))

    def test_resolve_column_types_splits_rows_by_side(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        seen: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            seen.append(inline_sql)
            return [
                {"side": "old", "column_name": "ID", "data_type": "BIGINT"},
                {"side": "old", "column_name": "ts", "data_type": "TIMESTAMP WITH TIME ZONE "},
                {"side": "new", "column_name": "id", "data_type": "BIGINT"},
                {"side": "new", "column_name": "ts", "data_type": "TIMESTAMP"},
            ]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        old, new = _real_resolve_column_types("a_tbl", "b_tbl", tmp_path, "dev_local", old_raw=True)
        assert old == {"id": "bigint", "ts": "timestamp with time zone"}
        assert new == {"id": "bigint", "ts": "timestamp"}
        assert "adapter.get_columns_in_relation" in seen[0]
        assert "api.Relation.create(database=target.database, schema=target.schema, identifier='a_tbl')" in seen[0]
        assert "ref('b_tbl')" in seen[0]


class TestColumnQuoting:
    def test_per_column_query_quotes_every_column(self) -> None:
        sql = diff_mod._compare_columns_sql("a", "b", ["id"], ["end"], old_utc=frozenset({"end"}))
        assert "{{ diff_timestamptz_as_utc(adapter.quote('end')) }} as {{ adapter.quote('end') }}" in sql
        assert "a_query.{{ adapter.quote('end') }} = b_query.{{ adapter.quote('end') }}" in sql
        assert "on a_query.{{ adapter.quote('id') }} = b_query.{{ adapter.quote('id') }}" in sql

    def test_composite_key_components_are_quoted(self) -> None:
        sql = diff_mod._compare_columns_sql("a", "b", ["id", "end"], ["v"])
        assert "{{ diff_composite_key([adapter.quote('id'), adapter.quote('end')]) }}" in sql


class TestUtcNormalizedSql:
    def test_compare_relations_unchanged_without_utc_columns(self) -> None:
        sql = _compare_relations_sql("a", "b", ["id"], [], summarize=True, columns=["id", "ts"])
        assert sql.startswith("{{ audit_helper.compare_relations(")

    def test_compare_queries_converts_only_the_zoned_side(self) -> None:
        sql = _compare_relations_sql(
            "a", "b", ["id"], [], summarize=False, columns=["id", "ts"], new_utc=frozenset({"ts"})
        )
        assert (
            "{% set a_query %}select {{ adapter.quote('id') }}, {{ adapter.quote('ts') }}"
            " from {{ ref('a') }}{% endset %}" in sql
        )
        assert (
            "{% set b_query %}select {{ adapter.quote('id') }},"
            " {{ diff_timestamptz_as_utc(adapter.quote('ts')) }} as {{ adapter.quote('ts') }}"
            " from {{ ref('b') }}{% endset %}" in sql
        )
        assert (
            "audit_helper.compare_queries(a_query=a_query, b_query=b_query, primary_key='id', summarize=false)" in sql
        )

    def test_composite_key_converts_the_zoned_component(self) -> None:
        sql = _compare_columns_sql("a", "b", ["id", "ts"], ["v"], new_utc=frozenset({"ts"}))
        assert "{{ diff_composite_key(['id', 'ts']) }}" in sql
        assert "{{ diff_composite_key(['id', diff_timestamptz_as_utc('ts')]) }}" in sql

    def test_compare_columns_converts_only_the_zoned_side(self) -> None:
        sql = _compare_columns_sql("a", "b", ["id"], ["ts"], old_utc=frozenset({"ts"}))
        assert "a_query as (select id, {{ diff_timestamptz_as_utc('ts') }} as ts from" in sql
        assert "b_query as (select id, ts from" in sql


class TestUtcNormalizedSqlOnDuckDB:
    """Zoned vs plain timestamps holding the same instants, compared under a non-UTC session zone."""

    def _buckets(self, primary_key: list[str], columns: list[str], old_utc: frozenset[str]) -> tuple[int, ...]:
        import duckdb

        con = duckdb.connect()
        con.execute("set TimeZone = 'America/New_York'")
        con.execute("create table zoned (id int, ts timestamptz, v int)")
        con.execute("create table plain (id int, ts timestamp, v int)")
        con.execute(
            "insert into zoned values"
            " (1, '2025-01-18 19:49:36.76991-05:00', 10), (2, '2025-07-26 01:43:24.815507+00', 20)"
        )
        con.execute(
            "insert into plain values (1, '2025-01-19 00:49:36.76991', 10), (2, '2025-07-26 01:43:24.815507', 20)"
        )
        # Rendering the macros needs dbt, so their DuckDB expansions stand in:
        # duckdb__diff_timestamptz_as_utc, and a reduced diff_composite_key.
        sql = (
            _compare_columns_sql("old_m", "new_m", primary_key, columns, old_utc=old_utc)
            .replace("{{ ref('old_m') }}", "zoned")
            .replace("{{ ref('new_m') }}", "plain")
            .replace(
                "{{ diff_composite_key(['id', diff_timestamptz_as_utc('ts')]) }}",
                "md5(cast(id as varchar) || '|' || cast(timezone('UTC', ts) as varchar))",
            )
            .replace("{{ diff_composite_key(['id', 'ts']) }}", "md5(cast(id as varchar) || '|' || cast(ts as varchar))")
            .replace("{{ diff_timestamptz_as_utc('ts') }}", "timezone('UTC', ts)")
        )
        assert "{{" not in sql
        cursor = con.execute(sql)
        row = dict(zip([d[0] for d in cursor.description], cursor.fetchone() or (), strict=True))
        return (row["total_rows"], *(row[alias] for alias in _column_bucket_aliases(0)))

    def test_unconverted_comparison_misses_every_row(self) -> None:
        # (total_rows, mismatched, missing_in_old, missing_in_new)
        assert self._buckets(["id"], ["ts"], frozenset()) == (2, 2, 0, 0)

    def test_utc_conversion_matches_every_row(self) -> None:
        assert self._buckets(["id"], ["ts"], frozenset({"ts"})) == (2, 0, 0, 0)

    def test_unconverted_composite_key_pairs_no_row(self) -> None:
        _, mismatched, missing_in_old, missing_in_new = self._buckets(["id", "ts"], ["v"], frozenset())
        assert (mismatched, missing_in_old, missing_in_new) == (0, 2, 2)

    def test_converted_composite_key_pairs_every_row(self) -> None:
        assert self._buckets(["id", "ts"], ["v"], frozenset({"ts"})) == (2, 0, 0, 0)


class TestDiffCommandColumnTypes:
    def test_reports_type_differences_and_compares_zoned_timestamps_in_utc(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id, ts, amount", "select 1 as id, ts, amount")
        monkeypatch.setattr(
            diff_mod,
            "_resolve_column_types",
            lambda *a, **k: (
                {"id": "integer", "ts": "timestamp with time zone", "amount": "double"},
                {"id": "integer", "ts": "timestamp", "amount": "decimal(38,5)"},
            ),
        )
        queries: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            queries.append(inline_sql)
            if _is_column_query(inline_sql):
                return [_all_match_row(2, 5)]
            return [{"in_a": True, "in_b": True, "count": 5}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(old="m_old", new="m_new", primary_key=("id",), output_format="json", dbt_dir_path=str(dbt_dir))
        result = json.loads(capsys.readouterr().out)
        assert result["verdict"] == "match"
        # In the old relation's column order.
        assert result["column_reconciliation"]["type_differences"] == [
            {"column": "ts", "old_type": "timestamp with time zone", "new_type": "timestamp"},
            {"column": "amount", "old_type": "double", "new_type": "decimal(38,5)"},
        ]
        assert any("Compared as UTC timestamps" in n and "ts" in n for n in result["notes"])
        assert any(n.startswith("2 compared column(s) have different types") for n in result["notes"])
        # The row-level and the per-column queries both convert the zoned (old) side.
        assert queries
        assert all("diff_timestamptz_as_utc(" in q for q in queries)
        assert "audit_helper.compare_queries(" in queries[0]

    def test_types_are_checked_when_static_columns_do_not_resolve(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # Neither model file exists, so the static schema gate is skipped; the
        # warehouse types still drive the conversion and the row-level columns.
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        monkeypatch.setattr(
            diff_mod,
            "_resolve_column_types",
            lambda *a, **k: (
                {"id": "integer", "ts": "timestamp(6) with time zone", "note": "varchar"},
                {"id": "integer", "ts": "timestamp(6)", "note": "varchar"},
            ),
        )
        queries: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            queries.append(inline_sql)
            return [{"in_a": True, "in_b": True, "count": 3}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(old="not_a_model", new="also_not", output_format="json", dbt_dir_path=str(dbt_dir))
        result = json.loads(capsys.readouterr().out)
        assert result["column_reconciliation"]["type_differences"] == [
            {"column": "ts", "old_type": "timestamp(6) with time zone", "new_type": "timestamp(6)"}
        ]
        assert "{{ adapter.quote('note') }}" in queries[0]
        assert "diff_timestamptz_as_utc(adapter.quote('ts'))" in queries[0]

    def test_unreadable_types_leave_a_note_and_compare_as_before(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")

        def no_types(*a: Any, **k: Any) -> tuple[dict[str, str], dict[str, str]]:
            msg = "dbt show failed: boom"
            raise RuntimeError(msg)

        monkeypatch.setattr(diff_mod, "_resolve_column_types", no_types)
        monkeypatch.setattr(diff_mod, "_run_dbt_show", lambda *a, **k: [{"in_a": True, "in_b": True, "count": 1}])
        diff(old="m_old", new="m_new", output_format="json", dbt_dir_path=str(dbt_dir))
        result = json.loads(capsys.readouterr().out)
        assert result["verdict"] == "match"
        assert result["column_reconciliation"]["type_differences"] == []
        assert any("Column types could not be read" in n for n in result["notes"])

    @staticmethod
    def _no_comparison(*a: Any, **k: Any) -> list[dict[str, Any]]:
        msg = "comparison should be skipped on schema divergence"
        raise AssertionError(msg)

    def test_a_live_only_column_is_a_divergence(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # The static column sets match (as with a stale manifest), but the new
        # relation has lost `ts` in the warehouse.
        dbt_dir = _make_project(tmp_path, "select 1 as id, ts", "select 1 as id, ts")
        monkeypatch.setattr(
            diff_mod,
            "_resolve_column_types",
            lambda *a, **k: ({"id": "integer", "ts": "timestamp with time zone"}, {"id": "integer"}),
        )
        monkeypatch.setattr(diff_mod, "_run_dbt_show", self._no_comparison)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", output_format="json", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1
        result = json.loads(capsys.readouterr().out)
        assert result["verdict"] == "schema_divergence"
        assert result["column_reconciliation"]["only_in_old"] == ["ts"]

    def test_an_excluded_live_only_column_is_not_a_divergence(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        monkeypatch.setattr(
            diff_mod, "_resolve_column_types", lambda *a, **k: ({"id": "integer", "ts": "timestamp"}, {"id": "integer"})
        )
        monkeypatch.setattr(diff_mod, "_run_dbt_show", lambda *a, **k: [{"in_a": True, "in_b": True, "count": 1}])
        diff(old="m_old", new="m_new", exclude_columns=("ts",), output_format="json", dbt_dir_path=str(dbt_dir))
        assert json.loads(capsys.readouterr().out)["verdict"] == "match"

    def test_static_divergence_still_reports_type_differences(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id, ts", "select 1 as id, ts, 2 as extra")
        monkeypatch.setattr(
            diff_mod,
            "_resolve_column_types",
            lambda *a, **k: (
                {"id": "integer", "ts": "timestamp with time zone"},
                {"id": "integer", "ts": "timestamp", "extra": "integer"},
            ),
        )
        monkeypatch.setattr(diff_mod, "_run_dbt_show", self._no_comparison)
        with pytest.raises(SystemExit):
            diff(old="m_old", new="m_new", output_format="json", dbt_dir_path=str(dbt_dir))
        result = json.loads(capsys.readouterr().out)
        assert result["verdict"] == "schema_divergence"
        assert result["column_reconciliation"]["only_in_new"] == ["extra"]
        assert [d["column"] for d in result["column_reconciliation"]["type_differences"]] == ["ts"]

    def test_an_excluded_zoned_key_is_still_converted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id, ts, v", "select 1 as id, ts, v")
        monkeypatch.setattr(
            diff_mod,
            "_resolve_column_types",
            lambda *a, **k: (
                {"id": "integer", "ts": "timestamp with time zone", "v": "integer"},
                {"id": "integer", "ts": "timestamp", "v": "integer"},
            ),
        )
        queries: list[str] = []

        def fake_show(inline_sql: str, *a: Any, **k: Any) -> list[dict[str, Any]]:
            queries.append(inline_sql)
            if _is_column_query(inline_sql):
                return [_all_match_row(1, 3)]
            return [{"in_a": True, "in_b": True, "count": 3}]

        monkeypatch.setattr(diff_mod, "_run_dbt_show", fake_show)
        diff(
            old="m_old",
            new="m_new",
            primary_key=("id,ts",),
            exclude_columns=("ts",),
            output_format="json",
            dbt_dir_path=str(dbt_dir),
        )
        assert json.loads(capsys.readouterr().out)["column_reconciliation"]["type_differences"] == []
        column_query = next(q for q in queries if _is_column_query(q))
        assert "diff_composite_key([adapter.quote('id'), diff_timestamptz_as_utc(adapter.quote('ts'))])" in column_query
        assert "diff_composite_key([adapter.quote('id'), adapter.quote('ts')])" in column_query

    def test_an_unsafe_warehouse_column_name_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        dbt_dir = _make_project(tmp_path, "select 1 as id", "select 1 as id")
        bad = "x') }}{{ run_query('drop table y') }}{{ ('"
        monkeypatch.setattr(
            diff_mod,
            "_resolve_column_types",
            lambda *a, **k: ({"id": "integer", bad: "int"}, {"id": "integer", bad: "int"}),
        )
        monkeypatch.setattr(diff_mod, "_run_dbt_show", self._no_comparison)
        with pytest.raises(SystemExit) as exc:
            diff(old="m_old", new="m_new", dbt_dir_path=str(dbt_dir))
        assert exc.value.code == 1
        assert "--exclude-columns" in capsys.readouterr().err
