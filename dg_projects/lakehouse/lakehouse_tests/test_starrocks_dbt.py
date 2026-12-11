"""Tests for the StarRocks dbt retry classifier and MV-relation derivation.

The failure texts below are verbatim from the production Dagster run that
motivated this module (run acc2b10c, 2026-07-22), not invented -- the point of
the retry pattern is that it matches what StarRocks actually emits.
"""

import ast
import logging
import os
import re
from pathlib import Path

import lakehouse
import pytest
from lakehouse.lib.starrocks_dbt import (
    MAX_BUILD_ATTEMPTS,
    MAX_MV_REFRESH_ATTEMPTS,
    MV_REFRESH_RETRY_DELAY_SECONDS,
    OM_ARTIFACTS,
    RETRIABLE_ERROR_PATTERN,
    RETRY_BASE_DELAY,
    TOMBSTONE_RETENTION_DAYS,
    ChangeTrackedView,
    MaterializedViewRefreshError,
    MissingBaseTablesError,
    ViewGrain,
    base_table_relations,
    change_tracked_views,
    documented_columns,
    drifted_relations,
    duplicate_keys_sql,
    duplicated_grains,
    live_column_query,
    live_columns,
    looks_retriable,
    materialized_view_relations,
    refresh_materialized_views,
    retry_delay,
    seed_change_log_sql,
    stamp_change_log,
    stamp_change_log_sql,
    starrocks_credentials,
    unreadable_base_tables,
    view_grains,
    views_reading,
    without_nodes,
)
from lakehouse.resources.starrocks import _RETRIABLE_ERRORS

from lakehouse_tests.asset_source import parse_asset_module

# Verbatim from the failed run: an FE rolling restart began 39s into the build,
# so the follower dbt was connected to could no longer forward DDL to the leader.
FE_ROLLOUT_FAILURE = """The dbt CLI process with command

`dbt build --target starrocks_production --select tag:starrocks`

failed with exit code `2`.

Errors parsed from dbt logs:

2 of 7 ERROR creating sql materialized_view model \
b2b_analytics.mv_b2b_contract_utilization  [ERROR in 46.99s]

  Database Error in model mv_b2b_contract_utilization
  1064 (HY000): java.net.SocketTimeoutException: Connect timed out

Encountered an error:
Database Error
  1064 (HY000): forward failed: unknown result
"""

# Verbatim from the 2026-09-03 17:31 UTC run, after the Trino project rebuilt the
# `dimensional` Iceberg tables.  dbt's first four concurrent models all failed on
# dim_organization; models 5-8 built OK in that same invocation and a re-run 60s
# later built all eight -- which is what makes this signature worth retrying.
BASE_TABLE_DROPPED_FAILURE = """The dbt CLI process with command

`dbt build --target starrocks_production --select tag:starrocks`

failed with exit code `1`.

Errors parsed from dbt logs:

3 of 8 ERROR creating sql materialized_view model \
b2b_analytics.mv_b2b_contract_monthly_engagement_trend  [ERROR in 0.61s]

  Database Error in model mv_b2b_contract_monthly_engagement_trend
  1064 (HY000): Getting analyzing error. Detail message: base-table dropped: \
dim_organization.
"""

CLEAN_BUILD_OUTPUT = """
1 of 7 OK created sql materialized_view model b2b_analytics.mv_b2b_program_funnel \
[SUCCESS in 12.06s]
Done. PASS=7 WARN=0 ERROR=0 SKIP=0 TOTAL=7
"""


class TestLooksRetriable:
    def test_fe_rollout_failure_is_retriable(self):
        """The whole point: both signatures arrive wrapped in a generic 1064,
        so a numbers-only pattern would let this fail the build outright.
        """
        assert looks_retriable(Exception(FE_ROLLOUT_FAILURE))

    @pytest.mark.parametrize(
        "message",
        [
            "1064 (HY000): forward failed: unknown result",
            "1064 (HY000): java.net.SocketTimeoutException: Connect timed out",
        ],
    )
    def test_fe_forwarding_signatures(self, message):
        assert looks_retriable(Exception(message))

    @pytest.mark.parametrize(
        ("code", "meaning"),
        [
            (1044, "ER_DBACCESS_DENIED_ERROR -- Vault user not yet propagated"),
            (1045, "ER_ACCESS_DENIED_ERROR -- Vault user not yet propagated"),
            (2003, "CR_CONN_HOST_ERROR -- fresh connect to an FE that is gone"),
            (2006, "CR_SERVER_GONE_ERROR"),
            (2013, "CR_SERVER_LOST"),
        ],
    )
    def test_wire_protocol_codes(self, code, meaning):
        assert looks_retriable(Exception(f"{code} (HY000): {meaning}"))

    def test_stale_external_base_table_is_retriable(self):
        """A rebuilt Iceberg base table leaves StarRocks' cached handle stale for
        a window.  The same invocation went on to build the remaining models and
        a re-run went green, so this is worth another attempt rather than a red
        asset.
        """
        assert looks_retriable(Exception(BASE_TABLE_DROPPED_FAILURE))

    def test_base_table_dropped_signature(self):
        assert looks_retriable(
            Exception(
                "1064 (HY000): Getting analyzing error. Detail message: "
                "base-table dropped: dim_organization."
            )
        )

    def test_successful_build_output_is_not_retriable(self):
        assert not looks_retriable(Exception(CLEAN_BUILD_OUTPUT))

    def test_unrelated_1064_is_not_retriable(self):
        """A genuine SQL error also surfaces as 1064. Retrying a bad query three
        more times just burns 210s before failing the same way.
        """
        assert not looks_retriable(
            Exception(
                "1064 (HY000): Getting analyzing error. Detail message: "
                "Unknown table 'mv_b2b_typo'."
            )
        )

    def test_embedded_digits_do_not_trip_the_word_boundary(self):
        assert not looks_retriable(Exception("Rows affected: 20130, 12006, 110445"))


class TestRetriableCodesAgreeWithTheResource:
    def test_same_wire_protocol_codes_on_both_paths(self):
        """The drift preflight runs through StarRocksResource, not through the
        dbt build's retry loop, so a code the classifier here treats as
        transient but the resource re-raises would abort the whole asset before
        the build ever starts. 2003 CR_CONN_HOST_ERROR was exactly that gap.
        """
        classifier_codes = {
            int(code) for code in re.findall(r"\d{4}", RETRIABLE_ERROR_PATTERN.pattern)
        }
        assert classifier_codes == set(_RETRIABLE_ERRORS)

    def test_a_failed_connect_is_retriable(self):
        assert 2003 in _RETRIABLE_ERRORS


class TestRetryDelay:
    def test_schedule_doubles(self):
        assert [retry_delay(a) for a in range(1, MAX_BUILD_ATTEMPTS)] == [30, 60, 120]

    def test_total_sleep_outlasts_an_fe_rolling_restart(self):
        """The 2026-07-22 rollout ran 20:24:37 -> 20:27:33, i.e. 176s. Every
        attempt has to not land inside the next one, or the retry is decorative:
        the previous 3-attempt/1s-base schedule slept 3s in total and failed.
        """
        observed_rollout_seconds = 176
        total = sum(retry_delay(a) for a in range(1, MAX_BUILD_ATTEMPTS))
        assert total > observed_rollout_seconds

    def test_initial_attempt_never_waits(self):
        """Attempt 0 is the initial build, not a retry. `2 ** -1` would make
        this 15.0 -- a float, and a nonsensical wait before the first try.
        """
        assert retry_delay(0) == 0
        assert isinstance(retry_delay(0), int)

    def test_every_delay_is_an_int(self):
        """time.sleep tolerates a float, but the annotation says int and a
        fractional delay would mean the schedule isn't what the comment claims.
        """
        assert all(isinstance(retry_delay(a), int) for a in range(MAX_BUILD_ATTEMPTS))

    def test_first_retry_is_not_instant(self):
        """A follower FE that just lost the leader needs the election to settle;
        retrying a second later just burns an attempt.
        """
        assert retry_delay(1) == RETRY_BASE_DELAY
        assert RETRY_BASE_DELAY >= 30


def _model_node(
    name, *, schema="b2b_analytics", materialized, tags, columns=None, meta=None
):
    return {
        "resource_type": "model",
        "schema": schema,
        "alias": name,
        "tags": tags,
        "config": {"materialized": materialized, "tags": tags, "meta": meta or {}},
        # dbt keys `columns` by name and nests the docs under it; only the keys
        # matter here.
        "columns": {name: {"name": name} for name in columns or []},
    }


def _manifest(nodes):
    return {"nodes": {f"model.open_learning.{n['alias']}": n for n in nodes}}


class TestMaterializedViewRelations:
    def test_qualifies_with_the_schema_dbt_resolved(self):
        """Not the connection's default database. This is the bug that produced
        `Can not find materialized view` -- dbt built into one schema while the
        refresh asset issued an unqualified statement against another.
        """
        manifest = _manifest(
            [
                _model_node(
                    "mv_b2b_contract_utilization",
                    materialized="materialized_view",
                    tags=["starrocks"],
                )
            ]
        )
        assert materialized_view_relations(manifest) == [
            "b2b_analytics.mv_b2b_contract_utilization"
        ]

    def test_follows_a_schema_change_without_a_python_edit(self):
        manifest = _manifest(
            [
                _model_node(
                    "mv_b2b_contract_utilization",
                    schema="b2b_analytics_b2b_analytics",
                    materialized="materialized_view",
                    tags=["starrocks"],
                )
            ]
        )
        assert materialized_view_relations(manifest) == [
            "b2b_analytics_b2b_analytics.mv_b2b_contract_utilization"
        ]

    def test_excludes_non_materialized_view_models(self):
        """A starrocks-tagged model that materializes as a table must be left
        out: REFRESH MATERIALIZED VIEW against a plain table is an error.
        """
        manifest = _manifest(
            [
                _model_node(
                    "mv_b2b_program_funnel",
                    materialized="materialized_view",
                    tags=["starrocks"],
                ),
                _model_node(
                    "b2b_seed_table",
                    materialized="table",
                    tags=["starrocks", "b2b_analytics"],
                ),
            ]
        )
        assert materialized_view_relations(manifest) == [
            "b2b_analytics.mv_b2b_program_funnel"
        ]

    def test_excludes_models_not_tagged_starrocks(self):
        manifest = _manifest(
            [
                _model_node(
                    "mv_b2b_program_funnel",
                    materialized="materialized_view",
                    tags=["starrocks"],
                ),
                _model_node(
                    "some_trino_mv",
                    schema="ol_warehouse_production_mart",
                    materialized="materialized_view",
                    tags=["mart"],
                ),
            ]
        )
        assert materialized_view_relations(manifest) == [
            "b2b_analytics.mv_b2b_program_funnel"
        ]

    def test_ignores_non_model_nodes(self):
        manifest = _manifest(
            [
                _model_node(
                    "mv_b2b_program_funnel",
                    materialized="materialized_view",
                    tags=["starrocks"],
                )
            ]
        )
        manifest["nodes"]["test.open_learning.not_null_x"] = {
            "resource_type": "test",
            "schema": "b2b_analytics",
            "alias": "not_null_x",
            "tags": ["starrocks"],
            "config": {"materialized": "test", "tags": ["starrocks"]},
        }
        assert materialized_view_relations(manifest) == [
            "b2b_analytics.mv_b2b_program_funnel"
        ]

    def test_result_is_sorted(self):
        manifest = _manifest(
            [
                _model_node(name, materialized="materialized_view", tags=["starrocks"])
                for name in ("mv_b2b_program_funnel", "mv_b2b_contract_utilization")
            ]
        )
        assert materialized_view_relations(manifest) == [
            "b2b_analytics.mv_b2b_contract_utilization",
            "b2b_analytics.mv_b2b_program_funnel",
        ]

    def test_raises_rather_than_silently_refreshing_nothing(self):
        """An empty list would let the asset report success while every MV goes
        stale -- the exact failure the hand-maintained list could produce.
        """
        manifest = _manifest(
            [_model_node("some_table", materialized="table", tags=["starrocks"])]
        )
        with pytest.raises(ValueError, match="No materialized_view models tagged"):
            materialized_view_relations(manifest)


def _mv_node(name, columns, *, schema="b2b_analytics"):
    return _model_node(
        name,
        schema=schema,
        materialized="materialized_view",
        tags=["starrocks"],
        columns=columns,
    )


def _rows(relation, columns):
    schema, table = relation.split(".")
    return [
        {"table_schema": schema, "table_name": table, "column_name": column}
        for column in columns
    ]


class TestDocumentedColumns:
    def test_keys_by_relation_and_lowercases(self):
        manifest = _manifest(
            [_mv_node("mv_b2b_program_funnel", ["Org_Key", "STARTED"])]
        )
        assert documented_columns(manifest) == {
            "b2b_analytics.mv_b2b_program_funnel": {"org_key", "started"}
        }

    def test_omits_models_with_no_documented_columns(self):
        """An empty set differs from every live MV, so treating "undocumented"
        as "expects nothing" would drop and recreate the view on every run.
        `+meta: required_docs: true` should keep this unreachable.
        """
        manifest = _manifest([_mv_node("mv_b2b_program_funnel", [])])
        assert documented_columns(manifest) == {}

    def test_ignores_tables_and_other_engines(self):
        manifest = _manifest(
            [
                _mv_node("mv_b2b_program_funnel", ["org_key"]),
                _model_node(
                    "b2b_seed_table",
                    materialized="table",
                    tags=["starrocks"],
                    columns=["org_key"],
                ),
                _model_node(
                    "some_trino_mv",
                    schema="ol_warehouse_production_mart",
                    materialized="materialized_view",
                    tags=["mart"],
                    columns=["org_key"],
                ),
            ]
        )
        assert set(documented_columns(manifest)) == {
            "b2b_analytics.mv_b2b_program_funnel"
        }


class TestLiveColumnQuery:
    def test_one_placeholder_per_distinct_schema(self):
        query, params = live_column_query(
            {
                "b2b_analytics.mv_a": set(),
                "b2b_analytics.mv_b": set(),
                "b2b_analytics_qa.mv_a": set(),
            }
        )
        assert params == ("b2b_analytics", "b2b_analytics_qa")
        assert query.count("%s") == len(params)

    def test_schema_names_are_bound_not_interpolated(self):
        query, params = live_column_query({"b2b_analytics.mv_a": set()})
        assert "b2b_analytics" not in query
        assert params == ("b2b_analytics",)


class TestLiveColumns:
    def test_folds_rows_into_relations(self):
        rows = _rows("b2b_analytics.mv_a", ["org_key", "started"]) + _rows(
            "b2b_analytics.mv_b", ["org_key"]
        )
        assert live_columns(rows) == {
            "b2b_analytics.mv_a": {"org_key", "started"},
            "b2b_analytics.mv_b": {"org_key"},
        }

    def test_lowercases_column_names(self):
        assert live_columns(_rows("b2b_analytics.mv_a", ["Org_Key"])) == {
            "b2b_analytics.mv_a": {"org_key"}
        }


class TestDriftedRelations:
    def test_added_column_is_drift(self):
        """PR #2520: the dbt model grew five cohort columns and the deployed MV
        kept the old SELECT.
        """
        documented = {"b2b_analytics.mv_a": {"org_key", "video_watchers"}}
        live = {"b2b_analytics.mv_a": {"org_key"}}
        assert drifted_relations(documented, live) == ["b2b_analytics.mv_a"]

    def test_renamed_column_is_drift(self):
        documented = {"b2b_analytics.mv_a": {"org_key", "video_watchers"}}
        live = {"b2b_analytics.mv_a": {"org_key", "video_viewers"}}
        assert drifted_relations(documented, live) == ["b2b_analytics.mv_a"]

    def test_removed_column_is_drift(self):
        """Only reachable as equality, not as "documented columns are missing".
        Safe to assert because ol-dbt validate errors on a SQL column the YAML
        omits (#2555), so a live column absent from `documented` really is one
        the model no longer emits -- not one nobody got around to documenting.
        """
        documented = {"b2b_analytics.mv_a": {"org_key"}}
        live = {"b2b_analytics.mv_a": {"org_key", "dropped_col"}}
        assert drifted_relations(documented, live) == ["b2b_analytics.mv_a"]

    def test_matching_columns_are_not_drift(self):
        """The common case -- it must not force a full refresh."""
        columns = {"org_key", "video_watchers"}
        assert (
            drifted_relations(
                {"b2b_analytics.mv_a": columns}, {"b2b_analytics.mv_a": columns}
            )
            == []
        )

    def test_a_view_that_does_not_exist_yet_is_not_drift(self):
        """This build creates it with the current SELECT; nothing to refresh."""
        assert drifted_relations({"b2b_analytics.mv_new": {"org_key"}}, {}) == []

    def test_ignores_live_relations_dbt_does_not_own(self):
        """The query filters by schema, so tables created outside dbt come back
        in the same result set.
        """
        documented = {"b2b_analytics.mv_a": {"org_key"}}
        live = {
            "b2b_analytics.mv_a": {"org_key"},
            "b2b_analytics.some_manual_table": {"whatever"},
        }
        assert drifted_relations(documented, live) == []

    def test_result_is_sorted(self):
        documented = {
            "b2b_analytics.mv_b": {"org_key", "new_col"},
            "b2b_analytics.mv_a": {"org_key", "new_col"},
        }
        live = {"b2b_analytics.mv_a": {"org_key"}, "b2b_analytics.mv_b": {"org_key"}}
        assert drifted_relations(documented, live) == [
            "b2b_analytics.mv_a",
            "b2b_analytics.mv_b",
        ]


# Verbatim (stack traces trimmed) from the 2026-09-25 b2b_analytics_starrocks_job
# runs 4b143bb3 and 46b45b4f, which overlapped a Trino rebuild of
# bridge_organization_courserun.
BASE_TABLE_MID_SWAP_FAILURE = (
    "(1064, 'execute task mv-1199507 failed: Refresh mv mv_b2b_learner_enrollment "
    "failed after 1 times, try lock failed: 0, error-msg : "
    "com.starrocks.sql.common.DmlException: Materialized view "
    "b2b_learner_records.mv_b2b_learner_enrollment refresh failed: base table "
    "ol_data_lake_production.ol_warehouse_production_dimensional."
    "bridge_organization_courserun does not exist when collecting snapshot infos')"
)
BASE_TABLE_RECREATED_FAILURE = (
    '(1064, "execute task mv-1199471 failed: Refresh mv mv_b2b_contract_utilization '
    "failed after 1 times, try lock failed: 0, error-msg : "
    "com.starrocks.sql.common.DmlException: Materialized view "
    "b2b_analytics.mv_b2b_contract_utilization set inactive: base table "
    "'bridge_organization_courserun' (catalog=ol_data_lake_production, "
    "db=ol_warehouse_production_dimensional) was recreated but its table type is "
    "not supported for automatic meta repair. Only Hive tables support automatic "
    'repair. Please manually refresh the MV.")'
)
# Verbatim (stack trace trimmed) from the 2026-12-03 b2b_analytics_starrocks_job
# run d94177b9, whose retry overlapped a Trino rebuild of bridge_user_contract.
BASE_TABLE_DISAPPEARED_FAILURE = (
    "(1064, 'execute task mv-2311936 failed: Refresh mv "
    "mv_b2b_contract_member_enrollment failed after 1 times, try lock failed: 0, "
    "error-msg : com.starrocks.sql.common.DmlException: Materialized view "
    "b2b_learner_records.mv_b2b_contract_member_enrollment refresh failed: base "
    "table ol_data_lake_production.ol_warehouse_production_dimensional."
    "bridge_user_contract disappeared after metadata refresh')"
)
# Verbatim (stack trace trimmed) from a StarRocks 4.1.7 REFRESH ... WITH SYNC MODE
# while another INSERT held the batch group's only slot (2026-11-25).
BATCH_QUEUE_PENDING_TIMEOUT_FAILURE = (
    "(1064, 'execute task mv-11018 failed: Refresh mv mv_batch failed after 1 "
    "times, try lock failed: 0, error-msg : com.starrocks.common.StarRocksException: "
    "Failed to allocate resource to query: pending timeout [5s], you could modify "
    "the session variable [query_queue_pending_timeout_second] to pending more time')"
)
UNRELATED_REFRESH_FAILURE = (
    "(1064, 'Getting analyzing error. Detail message: Unknown column org_key.')"
)


class ScriptedStarRocks:
    """Plays back a per-relation sequence of failures, then succeeds."""

    def __init__(self, failures: dict[str, list[str]]) -> None:
        self.failures = {name: list(msgs) for name, msgs in failures.items()}
        self.statements: list[str] = []

    def execute(self, sql: str) -> None:
        self.statements.append(sql)
        relation = sql.split()[3]
        pending = self.failures.get(relation)
        if pending:
            raise RuntimeError(pending.pop(0))


def _refresh(starrocks, relations, sleeps):
    refresh_materialized_views(
        relations,
        starrocks.execute,
        log=logging.getLogger("test"),
        sleep=sleeps.append,
    )


class TestRefreshMaterializedViews:
    @pytest.mark.parametrize(
        "message",
        [
            BASE_TABLE_MID_SWAP_FAILURE,
            BASE_TABLE_DISAPPEARED_FAILURE,
            BASE_TABLE_RECREATED_FAILURE,
            BATCH_QUEUE_PENDING_TIMEOUT_FAILURE,
        ],
    )
    def test_a_transient_failure_is_retried(self, message):
        """Both 09-25 failures clear on the next REFRESH once the new table exists,
        and a batch queue timeout clears once a slot frees.
        """
        starrocks = ScriptedStarRocks({"b2b_analytics.mv_a": [message]})
        sleeps: list[float] = []
        _refresh(starrocks, ["b2b_analytics.mv_a"], sleeps)
        assert (
            starrocks.statements
            == ["REFRESH MATERIALIZED VIEW b2b_analytics.mv_a WITH SYNC MODE"] * 2
        )
        assert sleeps == [MV_REFRESH_RETRY_DELAY_SECONDS]

    def test_the_recreate_error_after_a_mid_swap_failure(self):
        """The 09-25 sequence on one MV: first the swap, then the meta-repair
        refusal on the first REFRESH that sees the new table.
        """
        starrocks = ScriptedStarRocks(
            {
                "b2b_analytics.mv_a": [
                    BASE_TABLE_MID_SWAP_FAILURE,
                    BASE_TABLE_RECREATED_FAILURE,
                ]
            }
        )
        _refresh(starrocks, ["b2b_analytics.mv_a"], [])
        assert len(starrocks.statements) == 3

    def test_two_base_tables_rebuilt_under_one_refresh(self):
        """The 12-03 sequence on one MV: dim_user recreated, then
        bridge_user_contract mid-swap, then its recreate on the next REFRESH.
        """
        starrocks = ScriptedStarRocks(
            {
                "b2b_analytics.mv_a": [
                    BASE_TABLE_RECREATED_FAILURE,
                    BASE_TABLE_DISAPPEARED_FAILURE,
                    BASE_TABLE_RECREATED_FAILURE,
                ]
            }
        )
        _refresh(starrocks, ["b2b_analytics.mv_a"], [])
        assert len(starrocks.statements) == 4

    def test_an_unrelated_error_is_not_retried(self):
        starrocks = ScriptedStarRocks(
            {"b2b_analytics.mv_a": [UNRELATED_REFRESH_FAILURE]}
        )
        sleeps: list[float] = []
        with pytest.raises(MaterializedViewRefreshError) as excinfo:
            _refresh(starrocks, ["b2b_analytics.mv_a"], sleeps)
        assert len(starrocks.statements) == 1
        assert sleeps == []
        assert set(excinfo.value.failures) == {"b2b_analytics.mv_a"}

    def test_gives_up_after_the_last_attempt(self):
        starrocks = ScriptedStarRocks(
            {"b2b_analytics.mv_a": [BASE_TABLE_RECREATED_FAILURE] * 10}
        )
        sleeps: list[float] = []
        with pytest.raises(MaterializedViewRefreshError):
            _refresh(starrocks, ["b2b_analytics.mv_a"], sleeps)
        assert len(starrocks.statements) == MAX_MV_REFRESH_ATTEMPTS
        # No sleep after the final attempt.
        assert sleeps == [MV_REFRESH_RETRY_DELAY_SECONDS] * (
            MAX_MV_REFRESH_ATTEMPTS - 1
        )

    def test_one_failure_does_not_stop_the_rest(self):
        """On 09-25 the first failure ended the asset, so every MV after it in
        the list kept the previous day's data.
        """
        starrocks = ScriptedStarRocks(
            {"b2b_analytics.mv_a": [UNRELATED_REFRESH_FAILURE]}
        )
        with pytest.raises(MaterializedViewRefreshError) as excinfo:
            _refresh(starrocks, ["b2b_analytics.mv_a", "b2b_analytics.mv_b"], [])
        assert starrocks.statements[-1] == (
            "REFRESH MATERIALIZED VIEW b2b_analytics.mv_b WITH SYNC MODE"
        )
        assert set(excinfo.value.failures) == {"b2b_analytics.mv_a"}

    def test_clean_run_does_not_sleep(self):
        starrocks = ScriptedStarRocks({})
        sleeps: list[float] = []
        _refresh(starrocks, ["b2b_analytics.mv_a", "b2b_analytics.mv_b"], sleeps)
        assert len(starrocks.statements) == 2
        assert sleeps == []


# Verbatim from production run 9031a9df, 2026-10-09 06:03 UTC. #2881 pointed
# four views at a fact table that production had never built.
UNKNOWN_BASE_TABLE_FAILURE = (
    "5502 (42602): Getting analyzing error. Detail message: Unknown table "
    "'ol_warehouse_production_dimensional.afact_learner_courserun_progress'."
)
# Verbatim from the same run, on a fifth view. It had cleared by the retry 30s
# later.
BASE_TABLE_DROPPED_PROBE_FAILURE = (
    "1064 (HY000): Getting analyzing error. Detail message: base-table dropped: "
    "afact_learner_courserun_daily_activity."
)

QA_DIMENSIONAL = "`ol_data_lake_qa`.`ol_warehouse_qa_dimensional`"
QA_LAKE = {"DBT_DATA_LAKE_ENV": "qa"}


def _source(table):
    """Build a `dimensional` source as the image's manifest holds it.

    It is rendered for production at build time, whatever environment the
    image runs in.
    """
    return {
        "database": "ol_data_lake_production",
        "schema": "ol_warehouse_production_dimensional",
        "identifier": table,
        "unrendered_database": (
            "ol_data_lake_{{ env_var('DBT_DATA_LAKE_ENV', 'production') }}"
        ),
        "unrendered_schema": (
            "ol_warehouse_{{ env_var('DBT_DATA_LAKE_ENV', 'production') }}_dimensional"
        ),
    }


def _reading(node, *unique_ids):
    return {**node, "depends_on": {"nodes": list(unique_ids)}}


def _manifest_reading(sources, nodes):
    return {
        **_manifest(nodes),
        "sources": {
            f"source.open_learning.dimensional.{table}": _source(table)
            for table in sources
        },
    }


class TestBaseTableRelations:
    def test_lists_each_source_the_views_read_once(self):
        manifest = _manifest_reading(
            ["tfact_enrollment", "dim_program", "dim_user"],
            [
                _reading(
                    _mv_node("mv_b2b_program_funnel", ["organization_key"]),
                    "source.open_learning.dimensional.tfact_enrollment",
                    "source.open_learning.dimensional.dim_program",
                ),
                _reading(
                    _mv_node("mv_b2b_contract_utilization", ["contract_pk"]),
                    "source.open_learning.dimensional.tfact_enrollment",
                    # Another view, which dbt builds itself.
                    "model.open_learning.mv_b2b_program_funnel",
                ),
            ],
        )
        assert base_table_relations(manifest, QA_LAKE, manifest["nodes"]) == [
            f"{QA_DIMENSIONAL}.`dim_program`",
            f"{QA_DIMENSIONAL}.`tfact_enrollment`",
        ]

    def test_names_the_lake_the_build_reads_not_the_one_the_image_was_parsed_for(
        self,
    ):
        manifest = _manifest_reading(
            ["dim_user"],
            [
                _reading(
                    _mv_node("mv_b2b_learner", ["user_pk"]),
                    "source.open_learning.dimensional.dim_user",
                )
            ],
        )
        assert base_table_relations(manifest, QA_LAKE, manifest["nodes"]) == [
            f"{QA_DIMENSIONAL}.`dim_user`"
        ]
        assert base_table_relations(
            manifest, {"DBT_DATA_LAKE_ENV": "production"}, manifest["nodes"]
        ) == [
            "`ol_data_lake_production`.`ol_warehouse_production_dimensional`.`dim_user`"
        ]

    def test_a_source_with_no_template_keeps_its_rendered_name(self):
        manifest = _manifest_reading(
            [],
            [
                _reading(
                    _mv_node("mv_b2b_learner", ["user_pk"]),
                    "source.open_learning.fixed.roster",
                )
            ],
        )
        manifest["sources"]["source.open_learning.fixed.roster"] = {
            "database": "default_catalog",
            "schema": "b2b_learner_records",
            "identifier": "roster",
            "unrendered_database": None,
            "unrendered_schema": None,
        }
        assert base_table_relations(manifest, {}, manifest["nodes"]) == [
            "`default_catalog`.`b2b_learner_records`.`roster`"
        ]

    def test_ignores_sources_of_models_on_other_engines(self):
        manifest = _manifest_reading(
            ["dim_user"],
            [
                _reading(
                    _model_node(
                        "marts__combined__users",
                        schema="mart",
                        materialized="table",
                        tags=[],
                    ),
                    "source.open_learning.dimensional.dim_user",
                )
            ],
        )
        assert base_table_relations(manifest, QA_LAKE, manifest["nodes"]) == []

    def test_ignores_sources_of_views_the_build_does_not_select(self):
        """An unselected view isn't dropped, so its base tables can't cost it."""
        manifest = _manifest_reading(
            ["dim_user", "dim_program"],
            [
                _reading(
                    _mv_node("mv_b2b_learner", ["user_pk"]),
                    "source.open_learning.dimensional.dim_user",
                ),
                _reading(
                    _mv_node("mv_b2b_program_funnel", ["organization_key"]),
                    "source.open_learning.dimensional.dim_program",
                ),
            ],
        )
        assert base_table_relations(
            manifest, QA_LAKE, {"model.open_learning.mv_b2b_learner"}
        ) == [f"{QA_DIMENSIONAL}.`dim_user`"]


def _probe(relations, failing):
    """Probe *relations*; *failing* maps a relation to the errors it raises
    in turn before it reads cleanly.
    """
    pending = {relation: list(messages) for relation, messages in failing.items()}
    statements: list[str] = []
    sleeps: list[float] = []

    def fetch(sql):
        statements.append(sql)
        for relation, messages in pending.items():
            if relation in sql and messages:
                raise RuntimeError(messages.pop(0))
        return []

    failures = unreadable_base_tables(
        relations, fetch, log=logging.getLogger("test"), sleep=sleeps.append
    )
    return failures, statements, sleeps


def _named_sources(manifest):
    """Add the `source_name` and `name` dbt gives every source."""
    for unique_id, source in manifest["sources"].items():
        source["source_name"], source["name"] = unique_id.split(".")[2:]
    return manifest


class TestViewsReading:
    def manifest(self):
        return _named_sources(
            _manifest_reading(
                ["bridge_user_contract", "dim_contract"],
                [
                    _reading(
                        _mv_node("mv_b2b_learner", ["user_pk"]),
                        "source.open_learning.dimensional.bridge_user_contract",
                        "source.open_learning.dimensional.dim_contract",
                    ),
                    _reading(
                        _mv_node("mv_b2b_contract_utilization", ["contract_pk"]),
                        "source.open_learning.dimensional.dim_contract",
                    ),
                    _reading(
                        _model_node(
                            "not_a_view",
                            materialized="table",
                            tags=["starrocks"],
                        ),
                        "source.open_learning.dimensional.bridge_user_contract",
                    ),
                ],
            )
        )

    def test_names_only_the_views_that_read_the_source(self):
        assert views_reading(self.manifest(), {"dimensional.bridge_user_contract"}) == {
            "model.open_learning.mv_b2b_learner"
        }

    def test_no_sources_leaves_every_view_in(self):
        assert views_reading(self.manifest(), frozenset()) == set()

    def test_an_unknown_source_raises(self):
        """A typo would otherwise exclude nothing, and the base-table check
        would fail every build on the table it was meant to name.
        """
        with pytest.raises(ValueError, match="bridge_user_contracts"):
            views_reading(self.manifest(), {"dimensional.bridge_user_contracts"})

    def test_without_nodes_drops_them_from_every_view_helper(self):
        manifest = self.manifest()
        kept = without_nodes(
            manifest, views_reading(manifest, {"dimensional.bridge_user_contract"})
        )
        assert materialized_view_relations(kept) == [
            "b2b_analytics.mv_b2b_contract_utilization"
        ]
        assert manifest["nodes"].keys() - kept["nodes"].keys() == {
            "model.open_learning.mv_b2b_learner"
        }


CONNECT_FAILURE = "(2003, \"Can't connect to MySQL server on 'starrocks-fe'\")"


class TestUnreadableBaseTables:
    def test_reports_the_table_starrocks_cannot_resolve(self):
        missing = f"{QA_DIMENSIONAL}.`afact_learner_courserun_progress`"
        present = f"{QA_DIMENSIONAL}.`tfact_enrollment`"
        failures, statements, sleeps = _probe(
            [missing, present], {missing: [UNKNOWN_BASE_TABLE_FAILURE]}
        )
        assert list(failures) == [missing]
        assert str(failures[missing]) == UNKNOWN_BASE_TABLE_FAILURE
        # One table failing doesn't hide a second missing one, and a missing
        # table is not worth waiting on.
        assert [sql.split()[3] for sql in statements] == [missing, present]
        assert all(sql.endswith(" limit 0") for sql in statements)
        assert sleeps == []

    @pytest.mark.parametrize(
        "message", [BASE_TABLE_DROPPED_PROBE_FAILURE, CONNECT_FAILURE]
    )
    def test_an_error_the_build_retries_is_probed_again(self, message):
        rebuilt = f"{QA_DIMENSIONAL}.`afact_learner_courserun_daily_activity`"
        present = f"{QA_DIMENSIONAL}.`tfact_enrollment`"
        failures, statements, sleeps = _probe([rebuilt, present], {rebuilt: [message]})
        assert failures == {}
        # Only the table that failed is probed a second time.
        assert [sql.split()[3] for sql in statements] == [rebuilt, present, rebuilt]
        assert sleeps == [RETRY_BASE_DELAY]

    def test_a_retriable_error_that_never_clears_stops_the_refresh(self):
        """The build would drop the views on its first attempt and then meet
        the same error.
        """
        rebuilt = f"{QA_DIMENSIONAL}.`afact_learner_courserun_daily_activity`"
        failures, statements, sleeps = _probe(
            [rebuilt],
            {rebuilt: [BASE_TABLE_DROPPED_PROBE_FAILURE] * MAX_BUILD_ATTEMPTS},
        )
        assert list(failures) == [rebuilt]
        assert len(statements) == MAX_BUILD_ATTEMPTS
        assert sleeps == [retry_delay(n) for n in range(1, MAX_BUILD_ATTEMPTS)]

    def test_a_table_that_goes_missing_on_a_retry_is_reported(self):
        rebuilt = f"{QA_DIMENSIONAL}.`afact_learner_courserun_daily_activity`"
        failures, _, sleeps = _probe(
            [rebuilt],
            {rebuilt: [BASE_TABLE_DROPPED_PROBE_FAILURE, UNKNOWN_BASE_TABLE_FAILURE]},
        )
        assert str(failures[rebuilt]) == UNKNOWN_BASE_TABLE_FAILURE
        assert sleeps == [RETRY_BASE_DELAY]

    def test_readable_tables_report_nothing(self):
        failures, _, sleeps = _probe([f"{QA_DIMENSIONAL}.`dim_user`"], {})
        assert failures == {}
        assert sleeps == []

    def test_the_error_names_every_table_and_says_the_views_are_intact(self):
        error = MissingBaseTablesError(
            {
                f"{QA_DIMENSIONAL}.`afact_learner_courserun_progress`": RuntimeError(
                    UNKNOWN_BASE_TABLE_FAILURE
                )
            }
        )
        assert "afact_learner_courserun_progress" in str(error)
        assert "still hold their previous definition" in str(error)


LEARNER_VIEW = ChangeTrackedView(
    relation="b2b_learner_records.mv_b2b_learner",
    key=("organization_key", "user_pk"),
    identity=("sso_organization_id", "user_global_id"),
    tracked=("email", "courses_enrolled"),
)


def _tracked_node(**tracking):
    return _model_node(
        "mv_b2b_learner",
        schema="b2b_learner_records",
        materialized="materialized_view",
        tags=["starrocks"],
        columns=[
            "organization_key",
            "sso_organization_id",
            "user_pk",
            "user_global_id",
            "email",
            "courses_enrolled",
        ],
        meta={"change_tracking": tracking},
    )


class TestBaseTablesAreCheckedBeforeEveryBuild:
    def test_the_check_is_not_conditional_on_a_full_refresh(self):
        """A plain build drops and recreates every view too, so a missing base
        table loses the views whether or not their columns drifted.
        """
        source = (
            Path(__file__).parents[1] / "lakehouse/assets/lakehouse/dbt_starrocks.py"
        ).read_text()
        asset = next(
            node
            for node in ast.parse(source).body
            if isinstance(node, ast.FunctionDef) and node.name == "starrocks_dbt_assets"
        )
        checks = [
            statement.lineno
            for statement in asset.body
            if isinstance(statement, ast.Expr)
            and isinstance(statement.value, ast.Call)
            and isinstance(statement.value.func, ast.Name)
            and statement.value.func.id == "_require_base_tables"
        ]
        builds = [
            node.lineno
            for node in ast.walk(asset)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "cli"
        ]
        assert checks, "the check must be a statement of its own in the asset"
        assert builds
        assert checks[0] < min(builds)


class TestChangeTrackedViews:
    def test_tracks_every_column_outside_the_key_and_identity(self):
        manifest = _manifest(
            [
                _tracked_node(
                    key=["organization_key", "user_pk"],
                    identity=["sso_organization_id", "user_global_id"],
                )
            ]
        )
        assert change_tracked_views(manifest) == [LEARNER_VIEW]

    def test_a_view_without_the_meta_key_is_not_tracked(self):
        manifest = _manifest(
            [
                _model_node(
                    "mv_b2b_program_funnel",
                    materialized="materialized_view",
                    tags=["starrocks"],
                    columns=["organization_key"],
                )
            ]
        )
        assert change_tracked_views(manifest) == []

    def test_an_undocumented_key_column_is_refused(self):
        """Otherwise it surfaces as an unknown column in StarRocks, after the
        refresh, with nothing pointing at the YAML.
        """
        manifest = _manifest(
            [_tracked_node(key=["organization_key", "learner_pk"], identity=[])]
        )
        with pytest.raises(ValueError, match="learner_pk"):
            change_tracked_views(manifest)

    def test_an_empty_key_is_refused(self):
        manifest = _manifest([_tracked_node(key=[], identity=[])])
        with pytest.raises(ValueError, match="non-empty key"):
            change_tracked_views(manifest)


class TestChangeLogSql:
    """The statements' behavior was checked against StarRocks 4.1.6, the
    deployed version, not only their text: an unchanged row keeps changed_on, a
    changed, new, removed or returning row takes the stamp's time, a removed
    row stays with is_deleted set, and a null turning into '' is a change.
    """

    def test_seed_only_creates_a_missing_log(self):
        sql = seed_change_log_sql(LEARNER_VIEW)
        assert sql.startswith(
            "create table if not exists b2b_learner_records.mv_b2b_learner_changes as"
        )

    def test_current_rows_are_grouped_by_the_key(self):
        """A key duplicated in the MV would otherwise be written to the log
        twice and multiplied again by every later stamp's join.
        """
        for sql in (
            seed_change_log_sql(LEARNER_VIEW),
            stamp_change_log_sql(LEARNER_VIEW),
        ):
            assert "group by `organization_key`, `user_pk`" in sql

    def test_a_duplicated_key_is_hashed_over_all_its_rows(self):
        """max() over the rows' hashes would not move when a row other than
        the greatest changed, and per-column maxima could pair identity values
        from different rows.
        """
        sql = stamp_change_log_sql(LEARNER_VIEW)
        assert (
            "md5(array_join(array_sort(array_agg(content_hash)), ',')) as row_hash"
            in sql
        )
        assert "max_by(`sso_organization_id`, content_hash)" in sql
        assert "max_by(`user_global_id`, content_hash)" in sql
        assert "max(`" not in sql

    def test_identity_columns_are_hashed_and_key_columns_are_not(self):
        sql = stamp_change_log_sql(LEARNER_VIEW)
        hashed = sql[sql.index("md5(concat_ws") : sql.index(" as content_hash")]
        assert re.findall(r"cast\(`(\w+)` as varchar\)", hashed) == [
            "sso_organization_id",
            "user_global_id",
            "email",
            "courses_enrolled",
        ]

    def test_stamp_overwrites_from_a_null_safe_join_on_the_key(self):
        sql = stamp_change_log_sql(LEARNER_VIEW)
        assert sql.startswith(
            "insert overwrite b2b_learner_records.mv_b2b_learner_changes "
            "(`organization_key`, `user_pk`, `sso_organization_id`, `user_global_id`, "
            "`row_hash`, `changed_on`, `is_deleted`) select"
        )
        assert (
            "full outer join b2b_learner_records.mv_b2b_learner_changes c "
            "on m.`organization_key` <=> c.`organization_key` "
            "and m.`user_pk` <=> c.`user_pk` where"
        ) in sql

    def test_stamp_drops_only_removals_older_than_the_retention(self):
        """ol-analytics-api refuses a cursor older than the retention, so an
        older removal can never be served. A live row with an old changed_on is
        a learner who hasn't changed, and stays.
        """
        sql = stamp_change_log_sql(LEARNER_VIEW)
        assert TOMBSTONE_RETENTION_DAYS == 90
        assert sql.endswith(
            "where not coalesce(m.row_hash is null and c.is_deleted and c.changed_on < "
            "date_sub(utc_timestamp(), interval 90 day), false)"
        )


class TestStampChangeLog:
    def test_seeds_then_stamps(self):
        statements: list[str] = []
        stamp_change_log(LEARNER_VIEW, statements.append, log=logging.getLogger("test"))
        assert statements == [
            seed_change_log_sql(LEARNER_VIEW),
            stamp_change_log_sql(LEARNER_VIEW),
        ]


class TestAfterRefresh:
    def _run(self, starrocks, relations, after_refresh):
        refresh_materialized_views(
            relations,
            starrocks.execute,
            log=logging.getLogger("test"),
            sleep=lambda _: None,
            after_refresh=after_refresh,
        )

    def test_a_failed_refresh_is_not_followed_up(self):
        """`dbt build` recreates an MV empty. Stamping a change
        log from one whose refresh then failed would mark every record deleted.
        """
        starrocks = ScriptedStarRocks(
            {"b2b_analytics.mv_a": [UNRELATED_REFRESH_FAILURE]}
        )
        seen: list[str] = []
        with pytest.raises(MaterializedViewRefreshError):
            self._run(
                starrocks, ["b2b_analytics.mv_a", "b2b_analytics.mv_b"], seen.append
            )
        assert seen == ["b2b_analytics.mv_b"]

    def test_runs_once_after_a_retried_refresh(self):
        starrocks = ScriptedStarRocks(
            {"b2b_analytics.mv_a": [BASE_TABLE_RECREATED_FAILURE]}
        )
        seen: list[str] = []
        self._run(starrocks, ["b2b_analytics.mv_a"], seen.append)
        assert seen == ["b2b_analytics.mv_a"]

    def test_a_failing_follow_up_does_not_rerun_the_refresh(self):
        """Even when its error reads like a rebuilt base table. The REFRESH
        already succeeded, and the retry loop is for the REFRESH alone.
        """

        def after_refresh(_relation):
            raise RuntimeError(BASE_TABLE_RECREATED_FAILURE)

        starrocks = ScriptedStarRocks({})
        with pytest.raises(MaterializedViewRefreshError) as excinfo:
            self._run(starrocks, ["b2b_analytics.mv_a"], after_refresh)
        assert starrocks.statements == [
            "REFRESH MATERIALIZED VIEW b2b_analytics.mv_a WITH SYNC MODE"
        ]
        assert set(excinfo.value.failures) == {"b2b_analytics.mv_a"}

    def test_a_failing_follow_up_is_reported_and_does_not_stop_the_rest(self):
        def after_refresh(relation):
            if relation == "b2b_analytics.mv_a":
                msg = "stamp failed"
                raise RuntimeError(msg)

        starrocks = ScriptedStarRocks({})
        with pytest.raises(MaterializedViewRefreshError) as excinfo:
            self._run(
                starrocks, ["b2b_analytics.mv_a", "b2b_analytics.mv_b"], after_refresh
            )
        assert set(excinfo.value.failures) == {"b2b_analytics.mv_a"}
        assert starrocks.statements[-1] == (
            "REFRESH MATERIALIZED VIEW b2b_analytics.mv_b WITH SYNC MODE"
        )


def test_the_build_uploads_its_artifacts_for_openmetadata():
    """Parsed, not imported: the asset module needs a dbt manifest on disk.

    OpenMetadata reads the tag:starrocks test outcomes from these uploads, and
    a failing build is the one it most needs, so both exits have to upload.
    """
    source = Path(lakehouse.__file__).parent / "assets/lakehouse/dbt_starrocks.py"
    asset = next(
        node
        for node in ast.walk(ast.parse(source.read_text()))
        if isinstance(node, ast.FunctionDef) and node.name == "starrocks_dbt_assets"
    )

    stream_guard = next(
        node
        for node in ast.walk(asset)
        if isinstance(node, ast.Try) and node.handlers[0].name == "exc"
    )
    uploads = [
        (call.lineno, [ast.unparse(arg) for arg in call.args])
        for call in ast.walk(asset)
        if isinstance(call, ast.Call)
        and getattr(call.func, "id", "") == "upload_build_artifacts_best_effort"
    ]
    assert len(uploads) == 3, "one upload per exit: failed, cancelled and passed"
    for _, args in uploads:
        assert args[1] == "starrocks_dbt_s3_artifacts", "not the Trino prefix"
        assert args[3] == "OM_ARTIFACTS"

    on_failure, on_cancel, on_success = sorted(line for line, _ in uploads)
    cancelled = stream_guard.handlers[1]
    assert cancelled.type is not None
    assert ast.unparse(cancelled.type) == "BaseException"
    assert cancelled.end_lineno is not None
    assert cancelled.lineno < on_cancel <= cancelled.end_lineno
    assert isinstance(cancelled.body[-1], ast.Raise)
    # Inside the branch that gives up, so a retried attempt uploads nothing.
    gives_up = stream_guard.handlers[0].body[0]
    assert isinstance(gives_up, ast.If)
    assert gives_up.end_lineno is not None
    assert gives_up.lineno < on_failure <= gives_up.end_lineno

    # In the finally around the yield: after the events, so an upload cannot
    # cost a materialization, and also when the run is cancelled mid-yield.
    yield_guard = next(
        node
        for node in ast.walk(asset)
        if isinstance(node, ast.Try)
        and any(
            isinstance(stmt, ast.Expr)
            and isinstance(stmt.value, ast.YieldFrom)
            and ast.unparse(stmt.value.value) == "events"
            for stmt in node.body
        )
    )
    assert yield_guard.finalbody
    assert yield_guard.finalbody[0].lineno <= on_success
    assert on_success <= (yield_guard.finalbody[-1].end_lineno or 0)


def test_openmetadata_gets_the_manifest_with_the_results():
    """Nothing else produces a manifest for the StarRocks target."""
    assert set(OM_ARTIFACTS) == {"run_results.json", "manifest.json"}


def _grain_test(model, columns, *, namespace="dbt_utils", where=None):
    return {
        "resource_type": "test",
        "attached_node": f"model.open_learning.{model}",
        "config": {"severity": "warn", "where": where},
        "test_metadata": {
            "name": "unique_combination_of_columns",
            "namespace": namespace,
            "kwargs": {"combination_of_columns": columns},
        },
    }


def _manifest_with_tests(models, tests):
    nodes = _manifest(models)["nodes"]
    nodes.update({f"test.open_learning.t{i}": test for i, test in enumerate(tests)})
    return {"nodes": nodes}


class TestViewGrains:
    def test_reads_the_grain_test_of_each_view(self):
        manifest = _manifest_with_tests(
            [
                _mv_node("mv_b", ["k1", "k2"], schema="b2b_learner_records"),
                _mv_node("mv_a", ["k"]),
            ],
            [_grain_test("mv_b", ["k1", "k2"]), _grain_test("mv_a", ["k"])],
        )
        assert view_grains(manifest) == [
            ViewGrain("b2b_analytics.mv_a", ("k",)),
            ViewGrain("b2b_learner_records.mv_b", ("k1", "k2")),
        ]

    def test_ignores_tests_on_models_the_refresh_does_not_own(self):
        trino_table = _model_node("dim_x", materialized="table", tags=[])
        manifest = _manifest_with_tests(
            [trino_table, _mv_node("mv_a", ["k"])],
            [_grain_test("dim_x", ["k"]), _grain_test("mv_a", ["k"])],
        )
        assert [g.relation for g in view_grains(manifest)] == ["b2b_analytics.mv_a"]

    def test_ignores_other_tests(self):
        not_utils = _grain_test("mv_a", ["k"], namespace="dbt_expectations")
        no_metadata = {
            "resource_type": "test",
            "attached_node": "model.open_learning.mv_a",
            "config": {},
        }
        manifest = _manifest_with_tests(
            [_mv_node("mv_a", ["k"])], [not_utils, no_metadata]
        )
        assert view_grains(manifest) == []

    def test_keeps_the_where_config(self):
        manifest = _manifest_with_tests(
            [_mv_node("mv_a", ["k"])], [_grain_test("mv_a", ["k"], where="k > 0")]
        )
        assert view_grains(manifest) == [
            ViewGrain("b2b_analytics.mv_a", ("k",), "k > 0")
        ]


class TestDuplicateKeysSql:
    def test_groups_by_the_grain(self):
        sql = duplicate_keys_sql(ViewGrain("s.mv", ("a", "b")))
        assert "from s.mv group by a, b having count(*) > 1" in sql

    def test_applies_the_where_config(self):
        sql = duplicate_keys_sql(ViewGrain("s.mv", ("a",), "a > 0"))
        assert "from s.mv where a > 0 group by a" in sql


class TestDuplicatedGrains:
    def test_reports_only_views_with_duplicates(self):
        counts = {
            "s.clean": {"duplicate_keys": 0, "duplicate_rows": 0},
            "s.dup": {"duplicate_keys": 4, "duplicate_rows": 11},
        }

        def fetch(sql):
            return [next(c for name, c in counts.items() if f" {name} " in sql)]

        grains = [ViewGrain("s.clean", ("a",)), ViewGrain("s.dup", ("a", "b"))]
        assert duplicated_grains(grains, fetch) == {
            "s.dup": {"columns": "a, b", "duplicate_keys": 4, "duplicate_rows": 11}
        }


class _VaultLogins:
    """Stands in for StarRocksResource: a new login on every request."""

    host = "fe.example"

    def __init__(self) -> None:
        self.issued = 0
        self.waited: list[tuple[str, str]] = []

    def generate_credentials(self) -> tuple[str, str]:
        self.issued += 1
        return f"v-user-{self.issued}", f"v-login-{self.issued}"

    def wait_for_login(self, username: str, password: str) -> None:
        # The login is exported only after every FE accepts it.
        assert os.environ["DBT_STARROCKS_USERNAME"] != username
        self.waited.append((username, password))


_CREDENTIAL_VARS = ("DBT_STARROCKS_USERNAME", "DBT_STARROCKS_PASSWORD")


@pytest.fixture
def credential_env(monkeypatch):
    """Restore the variables the helper sets, whatever they were before."""
    for name in (*_CREDENTIAL_VARS, "DBT_STARROCKS_HOST"):
        monkeypatch.setenv(name, "before")


@pytest.mark.usefixtures("credential_env")
class TestStarRocksCredentials:
    def test_a_spawn_inside_sees_a_fresh_login(self):
        logins = _VaultLogins()
        with starrocks_credentials(logins):
            first = [os.environ[name] for name in _CREDENTIAL_VARS]
            host = os.environ["DBT_STARROCKS_HOST"]
        with starrocks_credentials(logins):
            second = [os.environ[name] for name in _CREDENTIAL_VARS]
        assert first == ["v-user-1", "v-login-1"]
        assert second == ["v-user-2", "v-login-2"]
        assert host == "fe.example"
        assert logins.waited == [("v-user-1", "v-login-1"), ("v-user-2", "v-login-2")]

    def test_the_login_outlives_the_spawn(self):
        """dagster-dbt's column-metadata fetch connects after the spawn."""
        with starrocks_credentials(_VaultLogins()):
            pass
        assert os.environ["DBT_STARROCKS_USERNAME"] == "v-user-1"


def _spawns_outside(module: ast.Module, wrapper: str) -> list[str]:
    """Every ``.cli()`` call not lexically inside ``with <wrapper>(...)``."""
    wrapped: set[int] = set()
    for node in ast.walk(module):
        if isinstance(node, ast.With) and any(
            isinstance(item.context_expr, ast.Call)
            and getattr(item.context_expr.func, "id", "") == wrapper
            for item in node.items
        ):
            wrapped.update(id(child) for child in ast.walk(node))
    return [
        ast.unparse(node)
        for node in ast.walk(module)
        if isinstance(node, ast.Call)
        and getattr(node.func, "attr", "") == "cli"
        and id(node) not in wrapped
    ]


@pytest.mark.parametrize(
    ("module", "wrapper"),
    [
        ("dbt.py", "dbt_credentials"),
        ("dbt_starrocks.py", "starrocks_credentials"),
    ],
)
def test_every_dbt_spawn_gets_credentials(module, wrapper):
    """A spawn left out connects to a StarRocks target with no login at all.

    The main project's target is StarRocks in ci now and everywhere after the
    cutover; one missed spawn (the surrogate-key repair, docs, freshness) fails
    only there.
    """
    assert _spawns_outside(parse_asset_module(module), wrapper) == []
