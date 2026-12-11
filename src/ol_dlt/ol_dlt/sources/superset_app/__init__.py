"""Superset metadata-database ingestion via dlt.

Loads production Superset's usage log and the assets, users and roles it refers
to, so who uses which dashboard, what gets downloaded, and which assets go
unused can be reported without querying the metadata database by hand.

Data flow:
    Superset RDS Postgres  ->  raw__superset__app__postgres__<table>

Superset has no read replica (ol-infrastructure#6129), so this reads the
primary. ``logs`` is the only large table (3.16M rows on 2026-12-02), and it is
read incrementally on its id: Superset inserts log rows and never updates them,
and production's ids are in timestamp order (no row has a dttm a minute or more
before its predecessor's). Only rows at least LOGS_SETTLE_PERIOD old are read:
Postgres hands out ids before commit, so a row a slow transaction commits after
a higher id would fall below the saved cursor and never be read. It is appended,
not merged, and each run reads at
most LOGS_MAX_ROWS_PER_RUN rows in id order, so the backfill takes several runs
and later runs read only new rows. The other tables are small and replaced each
run, which also carries deletes.

What is kept out, because the warehouse copy outlives Superset's own retention:

    logs.json         Kept only as an allow-list of scalar keys (event name,
                      chart, dashboard, dataset, export format, timings), and
                      a string only up to LOG_JSON_MAX_STRING_LENGTH. Superset
                      logs URL arguments under whatever key the client sends,
                      so an allow-listed key can still carry text.
                      The rest holds native-filter values, form data, list
                      searches and SQL, and learners' email addresses typed
                      into lookups have been found there.
    logs.referrer     Cut to scheme, host and path. 1.6M referrers carry a query
                      string, which can hold form data with filter values.
    slices.params, slices.query_context, dashboards.json_metadata,
    dashboards.position_json, tables.sql, tables.params, tables.extra,
    tables.template_params, tables.fetch_values_predicate
                      Saved chart and dataset definitions, which can hold filter
                      values and SQL. The asset names and ids are what usage
                      reporting needs.
    ab_user.password  A password hash.
    dbs.sqlalchemy_uri, dbs.password, dbs.extra, dbs.encrypted_extra,
    dbs.server_cert   Connection details and credentials.

The ``query`` table (SQL Lab history) is not loaded: its value is the SQL text,
which is what would have to be dropped. SQL Lab use is in ``logs`` as events.
"""

import json
import math
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pyarrow as pa
from sqlalchemy import Select, Table

from ol_dlt.database import (
    DatabaseSourceSpec,
    DatabaseTable,
    build_database_source,
    pipeline_for,
)

# Top-level keys of logs.json kept when their value is a scalar. Read from
# production on 2026-12-02 across the frontend `log` action and the API actions
# (ChartDataRestApi.data, DashboardRestApi.get, ExploreRestApi.get, ...).
LOG_JSON_KEYS = frozenset(
    {
        # Frontend `log` events.
        "event_name",
        "event_type",
        "event_id",
        "impression_id",
        "version",
        "ts",
        "source",
        "source_id",
        "trigger_event",
        "start_offset",
        "duration",
        "visibility",
        "dashboard_id",
        "slice_id",
        "chartId",
        "viz_type",
        "datasource",
        "is_cached",
        "row_count",
        "force_refresh",
        "has_extra_filters",
        "data_age",
        "mount_duration",
        "is_empty",
        "is_soft_navigation",
        "bootstrap_data_length",
        "is_published",
        "is_edit_mode",
        "edit_mode",
        "chartCount",
        "interval",
        "index",
        "has_err",
        "error_type",
        "query_count",
        "db_id",
        "schema",
        # API actions.
        "object_ref",
        "url_rule",
        "pk",
        "result_format",
        "result_type",
        "force",
        "datasource_id",
        "datasource_type",
        "database_id",
        "runAsync",
        "queryLimit",
        "permalink_key",
        "form_data_key",
        "dashboard_page_id",
    }
)
# GET /api/v1/chart/<pk>/data/ takes its result format and type as URL arguments,
# so a scripted CSV or Excel export of a saved chart is logged with these. Any
# request can carry them as URL arguments, so they are kept only on that route's
# rows, and only when the value is one Superset accepts (ChartDataResultFormat and
# ChartDataResultType in superset/common/chart_data.py, 6.1.0). Its object_ref is
# the handler's qualified name; the logs.action column reads ChartDataRestApi.data
# for it and for the POST route alike.
CHART_DATA_BY_ID_OBJECT_REF = "ChartDataRestApi.get_data"
CHART_DATA_BY_ID_LOG_JSON_VALUES: dict[str, frozenset[str]] = {
    "format": frozenset({"csv", "json", "xlsx"}),
    "type": frozenset(
        {
            "columns",
            "full",
            "query",
            "results",
            "samples",
            "timegrains",
            "post_processed",
            "drill_detail",
        }
    ),
}
_SCALAR = (str, int, float, bool)
# The longest allow-listed value in normal use is a url_rule or an opaque key.
LOG_JSON_MAX_STRING_LENGTH = 100
# A load holds all of its rows in memory, so the 3.16M-row backfill is split.
LOGS_MAX_ROWS_PER_RUN = 500_000
# A log row's transaction would have to stay open this long to be skipped.
LOGS_SETTLE_PERIOD = timedelta(hours=1)


def _keep(item: object) -> bool:
    if isinstance(item, str):
        return len(item) <= LOG_JSON_MAX_STRING_LENGTH
    if isinstance(item, float):
        # 1e400 parses to inf without reaching parse_constant.
        return math.isfinite(item)
    return isinstance(item, _SCALAR)


def settled_logs_only(query: Select[Any], table: Table) -> Select[Any]:
    """Limit a logs read to rows older than LOGS_SETTLE_PERIOD.

    :param query: The SELECT dlt built for logs.
    :param table: The reflected logs table.

    :returns: The query, restricted on dttm.
    :rtype: Select
    """
    # Superset writes dttm as naive UTC (datetime.utcnow), so compare naive UTC.
    cutoff = datetime.now(UTC).replace(tzinfo=None) - LOGS_SETTLE_PERIOD
    return query.where(table.c.dttm < cutoff)


def _reject_constant(name: str) -> None:
    msg = f"non-standard JSON constant {name}"
    raise ValueError(msg)


def sanitize_log_json(value: str | None) -> str | None:
    """Keep the allow-listed scalar keys of one logs.json document.

    Chart data calls carry the chart and dataset inside nested objects
    (``form_data.slice_id``, ``datasource.id``), so those two are lifted to
    ``form_data_slice_id``, ``datasource_id`` and ``datasource_type``. Nothing
    else nested is kept. On a ``GET /api/v1/chart/<pk>/data/`` row the ``format``
    and ``type`` URL arguments are also kept, when Superset accepts the value.

    :param value: The logs.json text, or None.

    :returns: The kept keys as JSON, or None for a null, unparseable or
        non-object document.
    :rtype: str | None
    """
    if value is None:
        return None
    try:
        # NaN and Infinity are refused: json.dumps would write them back out,
        # and the result would not be JSON.
        document = json.loads(value, parse_constant=_reject_constant)
    except ValueError:
        # Superset logs request data as it was sent, so a document need not be
        # valid JSON. One that can't be parsed can't be filtered, so it is
        # dropped whole.
        return None
    if not isinstance(document, dict):
        return None
    kept: dict[str, Any] = {
        key: item
        for key, item in document.items()
        if key in LOG_JSON_KEYS and _keep(item)
    }
    if document.get("object_ref") == CHART_DATA_BY_ID_OBJECT_REF:
        for key, accepted in CHART_DATA_BY_ID_LOG_JSON_VALUES.items():
            item = document.get(key)
            if isinstance(item, str) and item in accepted:
                kept[key] = item
    form_data = document.get("form_data")
    if isinstance(form_data, dict) and _keep(form_data.get("slice_id")):
        kept["form_data_slice_id"] = form_data["slice_id"]
    datasource = document.get("datasource")
    if isinstance(datasource, dict):
        for key in ("id", "type"):
            if _keep(datasource.get(key)):
                kept[f"datasource_{key}"] = datasource[key]
    return json.dumps(kept, sort_keys=True)


def strip_url_query(value: str | None) -> str | None:
    """Return ``value`` with its query string and fragment removed.

    :param value: A URL, or None.

    :returns: The URL's scheme, host, port and path, or None for a null value or
        anything but an absolute http(s) URL (the Referer header is whatever the
        client sent). User info is dropped, since it can hold a password.
    :rtype: str | None
    """
    if value is None:
        return None
    try:
        parts = urlsplit(value)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return None
    if parts.scheme not in {"http", "https"} or not host:
        return None
    if any(char.isspace() for char in host):
        return None
    authority = f"[{host}]" if ":" in host else host
    if port is not None:
        authority = f"{authority}:{port}"
    return urlunsplit((parts.scheme, authority, parts.path, "", ""))


def sanitize_logs(batch: pa.Table) -> pa.Table:
    """Rewrite a batch of logs rows: json to its allow-list, referrer to its path.

    :param batch: Rows read from logs.

    :returns: The same rows and columns, with those two columns rewritten.
    :rtype: pa.Table
    """
    for name, rewrite in (("json", sanitize_log_json), ("referrer", strip_url_query)):
        index = batch.schema.get_field_index(name)
        if index == -1:
            msg = f"logs batch has no {name} column to sanitize"
            raise ValueError(msg)
        column_field = batch.schema.field(index)
        rewritten = pa.array(
            [rewrite(value) for value in batch.column(index).to_pylist()],
            type=column_field.type,
        )
        batch = batch.set_column(index, column_field, rewritten)
    return batch


SUPERSET_APP_SPEC = DatabaseSourceSpec(
    name="superset_app",
    raw_table_prefix="raw__superset__app__postgres__",
    database="superset",
    vault_mount="postgres-superset",
    tables=(
        DatabaseTable(
            name="logs",
            primary_key="id",
            cursor_column="id",
            transform=sanitize_logs,
            insert_only=True,
            max_rows_per_run=LOGS_MAX_ROWS_PER_RUN,
            query_adapter=settled_logs_only,
            # json averages 853 bytes a row, and its largest in the 30 days to
            # 2026-12-02 was 4.5 MB.
            chunk_size=10_000,
        ),
        DatabaseTable(
            name="slices",
            primary_key="id",
            excluded_columns=("params", "query_context"),
        ),
        DatabaseTable(
            name="dashboards",
            primary_key="id",
            excluded_columns=("json_metadata", "position_json", "css"),
        ),
        DatabaseTable(name="dashboard_slices", primary_key="id"),
        DatabaseTable(name="dashboard_user", primary_key="id"),
        DatabaseTable(name="dashboard_roles", primary_key="id"),
        DatabaseTable(name="slice_user", primary_key="id"),
        DatabaseTable(
            name="tables",
            primary_key="id",
            excluded_columns=(
                "sql",
                "params",
                "extra",
                "template_params",
                "fetch_values_predicate",
            ),
        ),
        DatabaseTable(
            name="dbs",
            primary_key="id",
            excluded_columns=(
                "sqlalchemy_uri",
                "password",
                "extra",
                "encrypted_extra",
                "server_cert",
            ),
        ),
        DatabaseTable(name="ab_user", primary_key="id", excluded_columns=("password",)),
        DatabaseTable(name="ab_role", primary_key="id"),
        DatabaseTable(name="ab_user_role", primary_key="id"),
    ),
)

superset_app_pipeline = pipeline_for(SUPERSET_APP_SPEC)


def build_source(tables: list[str] | None = None) -> Any:  # noqa: ANN401
    """Instantiate the Superset metadata source (uniform entrypoint for Dagster)."""
    return build_database_source(SUPERSET_APP_SPEC, tables=tables)
