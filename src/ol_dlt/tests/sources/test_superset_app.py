"""Tests for the Superset metadata-database source."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import sqlalchemy as sa
import yaml

from ol_dlt.sources import superset_app

# src/ol_dlt/tests/sources/ -> repo root.
UNIT = (
    Path(__file__).parents[4]
    / "ingestion"
    / "inventory"
    / "units"
    / "superset__app_postgres.yml"
)

# A ChartDataRestApi.data document of the shape production logs, with a native
# filter value a learner lookup would carry.
CHART_DATA = {
    "path": "/api/v1/chart/data?form_data=%7B%22slice_id%22%3A12%7D",
    "object_ref": "ChartDataRestApi.data",
    "dashboard_id": 7,
    "result_format": "csv",
    "result_type": "full",
    "is_cached": False,
    "datasource": {"id": 31, "type": "table"},
    "form_data": {
        "slice_id": 12,
        "adhoc_filters": [{"comparator": "learner@example.com"}],
    },
    "queries": [{"filters": [{"col": "user_email", "val": "learner@example.com"}]}],
}


def _table(name: str) -> superset_app.DatabaseTable:
    return next(t for t in superset_app.SUPERSET_APP_SPEC.tables if t.name == name)


def test_chart_data_keeps_the_chart_dataset_and_format_only() -> None:
    kept = json.loads(superset_app.sanitize_log_json(json.dumps(CHART_DATA)) or "")
    assert kept == {
        "object_ref": "ChartDataRestApi.data",
        "dashboard_id": 7,
        "result_format": "csv",
        "result_type": "full",
        "is_cached": False,
        "form_data_slice_id": 12,
        "datasource_id": 31,
        "datasource_type": "table",
    }


def test_chart_data_by_id_keeps_its_url_format() -> None:
    document = {
        "path": "/api/v1/chart/12/data/",
        "url_rule": "/api/v1/chart/<int:pk>/data/",
        "object_ref": "ChartDataRestApi.get_data",
        "pk": 12,
        "format": "csv",
        "type": "full",
        "form_data": {"adhoc_filters": [{"comparator": "learner@example.com"}]},
    }
    kept = json.loads(superset_app.sanitize_log_json(json.dumps(document)) or "")
    assert kept == {
        "url_rule": "/api/v1/chart/<int:pk>/data/",
        "object_ref": "ChartDataRestApi.get_data",
        "pk": 12,
        "format": "csv",
        "type": "full",
    }


def test_url_format_and_type_are_dropped_outside_chart_data() -> None:
    document = {
        "object_ref": "DashboardRestApi.get",
        "event_name": "mount_dashboard",
        "format": "learner@example.com",
        "type": "learner@example.com",
    }
    kept = json.loads(superset_app.sanitize_log_json(json.dumps(document)) or "")
    assert kept == {
        "object_ref": "DashboardRestApi.get",
        "event_name": "mount_dashboard",
    }


def test_url_format_and_type_are_dropped_on_the_post_chart_data_route() -> None:
    document = {**CHART_DATA, "format": "csv", "type": "full"}
    kept = json.loads(superset_app.sanitize_log_json(json.dumps(document)) or "")
    assert "format" not in kept
    assert "type" not in kept


def test_a_url_format_or_type_superset_does_not_accept_is_dropped() -> None:
    document = {
        "object_ref": "ChartDataRestApi.get_data",
        "pk": 12,
        "format": "learner@example.com",
        "type": ["full"],
    }
    kept = json.loads(superset_app.sanitize_log_json(json.dumps(document)) or "")
    assert kept == {"object_ref": "ChartDataRestApi.get_data", "pk": 12}


def test_frontend_event_keeps_its_name_and_drops_payloads() -> None:
    event = {
        "event_name": "change_dashboard_filter",
        "event_type": "user",
        "dashboard_id": 7,
        "ts": 1796233909000,
        "payload": {"value": "learner@example.com"},
        "applied_filters": [{"column": "user_email"}],
        "target_name": "Learner lookup",
    }
    kept = json.loads(superset_app.sanitize_log_json(json.dumps(event)) or "")
    assert kept == {
        "event_name": "change_dashboard_filter",
        "event_type": "user",
        "dashboard_id": 7,
        "ts": 1796233909000,
    }


def test_an_allow_listed_key_with_a_nested_value_is_dropped() -> None:
    kept = superset_app.sanitize_log_json(json.dumps({"schema": {"sql": "select"}}))
    assert kept == "{}"


def test_unparseable_and_non_object_documents_become_null() -> None:
    assert superset_app.sanitize_log_json(None) is None
    assert superset_app.sanitize_log_json('{"path": "/x\\') is None
    assert superset_app.sanitize_log_json("[1, 2]") is None
    # Python parses NaN, but writing it back would not be JSON.
    assert superset_app.sanitize_log_json('{"duration": NaN}') is None


def test_an_overflowing_number_is_dropped_not_written_as_infinity() -> None:
    kept = superset_app.sanitize_log_json('{"duration": 1e400, "pk": 3}')
    assert kept is not None
    assert json.loads(kept) == {"pk": 3}


def test_an_allow_listed_string_longer_than_the_cap_is_dropped() -> None:
    long_value = "x" * (superset_app.LOG_JSON_MAX_STRING_LENGTH + 1)
    kept = superset_app.sanitize_log_json(
        json.dumps({"schema": long_value, "source": "dashboard"})
    )
    assert kept is not None
    assert json.loads(kept) == {"source": "dashboard"}


def test_a_malformed_referrer_becomes_null() -> None:
    assert superset_app.strip_url_query("http://[::1/x") is None
    assert superset_app.strip_url_query("not a url at all") is None
    assert superset_app.strip_url_query("/superset/dashboard/3/") is None
    assert superset_app.strip_url_query("javascript:alert(1)") is None


def test_referrer_drops_user_info_and_keeps_host_and_port() -> None:
    assert (
        superset_app.strip_url_query(
            "https://user:secret@bi.ol.mit.edu:8443/x/?a=1"  # pragma: allowlist secret
        )
        == "https://bi.ol.mit.edu:8443/x/"
    )
    assert superset_app.strip_url_query("http://[::1]:8088/p") == "http://[::1]:8088/p"


def test_logs_reads_only_rows_older_than_the_settle_period() -> None:
    metadata = sa.MetaData()
    logs = sa.Table(
        "logs", metadata, sa.Column("id", sa.Integer), sa.Column("dttm", sa.DateTime)
    )
    query = superset_app.settled_logs_only(sa.select(logs), logs)
    where = query.whereclause
    assert where is not None
    assert str(where) == "logs.dttm < :dttm_1"
    cutoff = where.right.value
    expected = datetime.now(UTC).replace(tzinfo=None) - superset_app.LOGS_SETTLE_PERIOD
    assert abs(cutoff - expected) < timedelta(minutes=1)


def test_sanitize_logs_refuses_a_batch_missing_a_column() -> None:
    batch = pa.table({"id": pa.array([1], pa.int64()), "json": pa.array(["{}"])})
    with pytest.raises(ValueError, match="referrer"):
        superset_app.sanitize_logs(batch)


def test_referrer_loses_its_query_and_fragment() -> None:
    assert (
        superset_app.strip_url_query(
            "https://bi.ol.mit.edu/explore/?form_data=%7B%7D&slice_id=3#tab"
        )
        == "https://bi.ol.mit.edu/explore/"
    )
    assert superset_app.strip_url_query(None) is None


def test_sanitize_logs_rewrites_a_batch_and_keeps_its_schema() -> None:
    batch = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "json": pa.array([json.dumps(CHART_DATA), None], pa.string()),
            "referrer": pa.array(["https://bi.ol.mit.edu/x?q=1", None], pa.string()),
        }
    )
    out = superset_app.sanitize_logs(batch)
    assert out.schema == batch.schema
    rows = out.to_pylist()
    assert "learner@example.com" not in (rows[0]["json"] or "")
    assert rows[0]["referrer"] == "https://bi.ol.mit.edu/x"
    assert rows[1] == {"id": 2, "json": None, "referrer": None}


def test_logs_is_read_incrementally_and_sanitized() -> None:
    logs = _table("logs")
    assert logs.cursor_column == "id"
    assert logs.primary_key == "id"
    assert logs.transform is superset_app.sanitize_logs
    assert logs.write_disposition == "append"
    assert logs.max_rows_per_run == superset_app.LOGS_MAX_ROWS_PER_RUN
    assert logs.query_adapter is superset_app.settled_logs_only


def test_no_other_table_is_incremental() -> None:
    assert [
        table.name
        for table in superset_app.SUPERSET_APP_SPEC.tables
        if table.cursor_column
    ] == ["logs"]


def test_credentials_and_saved_definitions_are_excluded() -> None:
    assert "password" in _table("ab_user").excluded_columns
    assert {
        "sqlalchemy_uri",
        "password",
        "extra",
        "encrypted_extra",
        "server_cert",
    } <= set(_table("dbs").excluded_columns)
    assert {"params", "query_context"} <= set(_table("slices").excluded_columns)
    assert {"json_metadata", "position_json"} <= set(
        _table("dashboards").excluded_columns
    )
    assert {"sql", "params", "extra", "template_params"} <= set(
        _table("tables").excluded_columns
    )


def test_sql_lab_history_is_not_loaded() -> None:
    assert "query" not in {t.name for t in superset_app.SUPERSET_APP_SPEC.tables}


def _unit() -> dict[str, Any]:
    return yaml.safe_load(UNIT.read_text())


def test_spec_matches_the_inventory_unit() -> None:
    spec = superset_app.SUPERSET_APP_SPEC
    declared = {table["name"]: table for table in _unit()["tables"]}
    assert set(declared) == {table.name for table in spec.tables}
    for table in spec.tables:
        entry = declared[table.name]
        assert entry["raw_table"] == spec.raw_table_name(table)
        assert [table.primary_key] == [c for path in entry["primary_key"] for c in path]
        assert entry.get("cursor_field", [None]) == [table.cursor_column]
        assert sorted(entry.get("excluded_columns", [])) == sorted(
            table.excluded_columns
        )


def test_unit_names_this_source() -> None:
    assert _unit()["dlt"]["source_module"] == superset_app.__name__
