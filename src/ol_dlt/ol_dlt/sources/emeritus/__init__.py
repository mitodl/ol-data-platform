"""Emeritus enrollments ingestion via dlt, from the partner's BigQuery.

Replaces the Airbyte connection "Emeritus BigQuery → S3 Data Lake" (inventory
unit emeritus/bigquery). Emeritus publishes one table of MIT xPRO enrollments,
``mit_xpro_api.api_enrollments``, in its own Google Cloud project.

Data flow:
    mit_xpro_api.api_enrollments -> raw__emeritus__bigquery__enrollments

Every load appends a full copy, as Airbyte's full_refresh_append did. The table
has no row id, and its ``opportunity_last_modified_date`` does not move on every
edit, so there is nothing to load incrementally on.

Emeritus also stops sending rows: on 2026-12-17, 2,527 of the 41,101 distinct
enrollments Airbyte had appended were missing from its latest sync. This source
cannot re-read those, so the dlt table has a name of its own and the Airbyte
table ``raw__emeritus__bigquery__api_enrollments`` stays as the only record of
them, for staging to read beside this one.

An empty table fails the load: Global Alumni's feed, the same kind of table,
went to 0 rows without an error. A smaller one loads. An append overwrites
nothing, and staging reads each enrollment from the newest load that has it, so
refusing a short load would only lose what it did hold.

The rows are read with a query job and downloaded over REST, which needs only
the permissions the Airbyte connector used. The Storage Read API in
``ol_dlt.bigquery`` needs another one, and cannot read a view.

The credential is a service account key Emeritus issued from its own project,
so only Emeritus can rotate it. It is resolved at run time: the qa and
production profiles read it from Vault (``EMERITUS_VAULT_MOUNT``/
``EMERITUS_VAULT_PATH``), any other profile from
EMERITUS_GOOGLE_SERVICE_ACCOUNT_JSON.

Run standalone:
    DLT_PROFILE=ci EMERITUS_GOOGLE_SERVICE_ACCOUNT_JSON="$(cat key.json)" \
        python -m ol_dlt.sources.emeritus
"""

import json
import logging
from collections.abc import Generator
from typing import Any

import dlt
import pyarrow as pa
from google.cloud import bigquery

from ol_dlt import config

logger = logging.getLogger(__name__)

# The dagster policy grants secret-data/pipelines/*.
EMERITUS_VAULT_MOUNT = "secret-data"
EMERITUS_VAULT_PATH = "pipelines/emeritus"

ENROLLMENTS_DATASET = "mit_xpro_api"
ENROLLMENTS_TABLE = "api_enrollments"
RAW_ENROLLMENTS_TABLE = "raw__emeritus__bigquery__enrollments"

WRITE_DISPOSITION = "append"

# What staging identifies an enrollment by. Without one of them, every row would
# read as a new enrollment beside its earlier copies.
ENROLLMENT_KEY_COLUMNS = frozenset({"batch_id", "email", "first_name", "last_name"})


def _parse_client(key: str) -> bigquery.Client | None:
    """Build a client from the key, or return None when the key is unusable.

    Nothing may raise while the key is a local: data_loading sends a failed
    step to Sentry with the local variables of every frame, and a JSON parse
    error carries the whole document.
    """
    try:
        # The client's default project, which the query resolves the dataset in
        # and is billed to, is the project that issued the key.
        return bigquery.Client.from_service_account_info(json.loads(key))
    except Exception as error:  # noqa: BLE001
        logger.error("Emeritus service account key: %s", type(error).__name__)  # noqa: TRY400
        return None


def _client() -> bigquery.Client:
    client = _parse_client(
        config.deployed_or_local_secret(
            None,
            "EMERITUS_GOOGLE_SERVICE_ACCOUNT_JSON",
            vault_mount=EMERITUS_VAULT_MOUNT,
            vault_path=EMERITUS_VAULT_PATH,
            vault_key="google_service_account_json",
        )
    )
    if client is None:
        msg = "Emeritus' service account key is not one google-auth can load"
        raise ValueError(msg)
    return client


def read_enrollments(client: bigquery.Client) -> pa.Table:
    """Return every row Emeritus currently publishes.

    Raises when the table is empty or lacks a column staging identifies an
    enrollment by. Both are checked before the rows are read into a table, so
    the error's frames hold no learner data.

    :param client: A client for the project that holds the dataset.

    :returns: The whole table, with BigQuery's own column types.
    :rtype: pa.Table
    """
    name = f"{ENROLLMENTS_DATASET}.{ENROLLMENTS_TABLE}"
    rows = client.query_and_wait(f"select * from `{name}`")  # noqa: S608
    if not rows.total_rows:
        msg = f"{name} returned no rows"
        raise ValueError(msg)
    # Upper case is fine: dlt loads Email and Batch_ID as email and batch_id.
    missing = ENROLLMENT_KEY_COLUMNS - {field.name.lower() for field in rows.schema}
    if missing:
        msg = f"{name} no longer has the column(s) {', '.join(sorted(missing))}"
        raise ValueError(msg)
    return rows.to_arrow(create_bqstorage_client=False)


@dlt.source(name="emeritus_ingest")
def emeritus_source() -> Generator[Any]:
    """Load a full copy of Emeritus' enrollments table."""

    @dlt.resource(
        name=RAW_ENROLLMENTS_TABLE,
        write_disposition=WRITE_DISPOSITION,
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def enrollments() -> Generator[pa.Table]:
        yield read_enrollments(_client())

    yield enrollments


emeritus_pipeline = config.pipeline_for("emeritus")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source for the Dagster wrapper and standalone runs."""
    return config.with_nullable_load_id(emeritus_source())
