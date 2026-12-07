"""ODL Video Service application-database ingestion via dlt.

Loads the ODL Video Service app database into QA raw (RFC 12711), the way
``ocw_studio_app`` loads OCW Studio's. Production stays on the Airbyte
connection ``ODL Video Service → S3 Data Lake`` until the unit's dlt cutover.

Data flow:
    ODL Video Service RDS Postgres  ->  raw__ovs__postgres__<table>

Scope is the 6 tables the inventory unit ``ovs/app_postgres`` marks
``modeled: true``; the production connection syncs 26. Every table is loaded
with ``write_disposition="replace"`` and no cursor, for the reasons
``mitxonline_app`` gives.

``ui_edxendpoint``'s credential columns (``access_token``, ``client_id``,
``secret_key``) are excluded. No dbt model selects them.

The Vault mount has the same name in every environment.
"""

from typing import Any

from ol_dlt.database import (
    DatabaseSourceSpec,
    DatabaseTable,
    build_database_source,
    pipeline_for,
)

OVS_APP_SPEC = DatabaseSourceSpec(
    name="ovs_app",
    raw_table_prefix="raw__ovs__postgres__",
    database="odlvideo",
    vault_mount="postgres-odl-video-service",
    tables=(
        DatabaseTable(name="dj_elastictranscoder_encodejob", primary_key="id"),
        DatabaseTable(name="ui_collection", primary_key="id"),
        DatabaseTable(name="ui_collectionedxendpoint", primary_key="id"),
        DatabaseTable(
            name="ui_edxendpoint",
            primary_key="id",
            excluded_columns=("access_token", "client_id", "secret_key"),
        ),
        DatabaseTable(name="ui_encodejob", primary_key="id"),
        DatabaseTable(name="ui_video", primary_key="id"),
    ),
)

ovs_app_pipeline = pipeline_for(OVS_APP_SPEC)


def build_source(tables: list[str] | None = None) -> Any:  # noqa: ANN401
    """Instantiate the ODL Video Service app source (uniform entrypoint for Dagster)."""
    return build_database_source(OVS_APP_SPEC, tables=tables)
