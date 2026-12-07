"""Read the Google product exports that land in mitol01's BigQuery.

GA4 and Search Console both export to BigQuery datasets in the ``mitol01``
project (ol-infrastructure's gcp stack, "GA4 and Search Console exports for the
data platform"). Tables are read through the BigQuery Storage Read API, which
streams Arrow and bills per byte read rather than per query, so reading a day
never scans the rest of a table.

Credentials are Google's application default credentials. In QA and production
that is the ``external_account`` document ol-infrastructure's dagster stack
mounts into data_loading, federated to ``dagster-loading-<tier>@mitol01``.
Locally it is whoever ran ``gcloud auth application-default login``.
"""

import functools
from collections.abc import Iterator

import pyarrow as pa
from google.cloud import bigquery, bigquery_storage

from ol_dlt.json_text import as_text

EXPORT_PROJECT = "mitol01"


@functools.cache
def bigquery_client() -> bigquery.Client:
    """Return a BigQuery client billed to ``EXPORT_PROJECT``."""
    return bigquery.Client(project=EXPORT_PROJECT)


@functools.cache
def read_client() -> bigquery_storage.BigQueryReadClient:
    """Return a Storage Read API client."""
    return bigquery_storage.BigQueryReadClient()


def read_table(
    dataset: str, table: str, *, row_restriction: str | None = None
) -> Iterator[pa.RecordBatch]:
    """Yield a table's rows as Arrow batches, one read-stream page at a time.

    :param dataset: Dataset id in ``EXPORT_PROJECT``.
    :param table: Table id in ``dataset``.
    :param row_restriction: A SQL predicate the server filters rows with, e.g.
        ``data_date = DATE '2026-11-20'``. On a partitioned table, filtering on
        the partition column reads only that partition.

    :returns: Arrow batches with BigQuery's own column types.
    :rtype: Iterator[pa.RecordBatch]
    """
    client = read_client()
    session = client.create_read_session(
        parent=f"projects/{EXPORT_PROJECT}",
        read_session=bigquery_storage.types.ReadSession(
            table=f"projects/{EXPORT_PROJECT}/datasets/{dataset}/tables/{table}",
            data_format=bigquery_storage.types.DataFormat.ARROW,
            read_options=bigquery_storage.types.ReadSession.TableReadOptions(
                row_restriction=row_restriction or ""
            ),
        ),
        # One stream keeps the pages in one sequence. A day of either export is
        # small enough that parallel streams buy nothing.
        max_stream_count=1,
    )
    # A read that matches no rows comes back with no streams at all.
    if not session.streams:
        return
    reader = client.read_rows(session.streams[0].name)
    for page in reader.rows(session).pages:
        yield page.to_arrow()


def nested_as_json_text(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Replace every struct, list or map column with its JSON text.

    dlt would otherwise turn each repeated record into a child table and each
    struct field into a column of its own. Raw keeps the nested value whole, as
    the PostHog events keep their property blobs, and staging unpacks it.

    :param batch: A batch as the Storage Read API returns it.

    :returns: The batch with nested columns as nullable strings.
    :rtype: pa.RecordBatch
    """
    fields: list[pa.Field] = []
    columns: list[pa.Array] = []
    for field, column in zip(batch.schema, batch.columns, strict=True):
        if pa.types.is_nested(field.type):
            column = pa.array(  # noqa: PLW2901
                [as_text(value) for value in column.to_pylist()], type=pa.string()
            )
            field = pa.field(field.name, pa.string())  # noqa: PLW2901
        fields.append(field)
        columns.append(column)
    return pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields))


def with_constant_column(
    batch: pa.RecordBatch, name: str, value: object, type_: pa.DataType
) -> pa.RecordBatch:
    """Append a column holding ``value`` on every row.

    :param batch: The batch to extend.
    :param name: The new column's name.
    :param value: The value every row gets.
    :param type_: The new column's Arrow type.

    :returns: ``batch`` with the column appended.
    :rtype: pa.RecordBatch
    """
    return batch.append_column(name, pa.array([value] * batch.num_rows, type=type_))
