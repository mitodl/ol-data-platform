"""Search Console bulk export ingestion via dlt, from BigQuery.

Search Console's bulk data export writes one ``data_date`` partition a day to
two tables in the ``searchconsole`` dataset in mitol01 (see
``ol_dlt.bigquery``), and records each write in ``ExportLog``.
``searchdata_site_impression`` (by property) and ``searchdata_url_impression``
(by URL) each land in ``raw__search_console__bigquery__<table>``.

Search Console revises a day it already exported by rewriting its partition in
one commit and logging a higher ``epoch_version`` for it
(https://support.google.com/webmasters/answer/12917991). This source loads a
day the first time it appears in ``ExportLog`` and again whenever its
``epoch_version`` rises, appending the whole day each time with the
``epoch_version`` it read on every row. Staging keeps, per ``data_date``, only
the rows of the latest load.

Rows are not consolidated by date, site or URL, so staging sums ``clicks``,
``impressions`` and ``sum_top_position``/``sum_position`` rather than picking a
row. The property may cover more of mit.edu than learn.mit.edu; staging filters
on ``site_url``/``url``.

Run standalone (needs application default credentials that can read mitol01):
    DLT_PROFILE=dev python -m ol_dlt.sources.search_console
"""

import logging
from collections.abc import Generator, Iterable
from datetime import date
from typing import Any

import dlt
import pyarrow as pa

from ol_dlt import config
from ol_dlt.bigquery import read_table, with_constant_column

logger = logging.getLogger(__name__)

EXPORT_DATASET = "searchconsole"
EXPORT_LOG_TABLE = "ExportLog"
EXPORT_TABLES = ("searchdata_site_impression", "searchdata_url_impression")

# Days per load. The URL table carries a row per URL, query, country and device.
DAYS_PER_LOAD = 7

WRITE_DISPOSITION = "append"
SCHEMA_CONTRACT = config.JSON_API_SCHEMA_CONTRACT

_STATE_KEY = "loaded_epochs"


class UnknownExportNamespaceError(ValueError):
    """ExportLog names no table this source knows, so nothing would ever load."""


def resource_name(table: str) -> str:
    """Return the raw table an export table lands in."""
    return f"raw__search_console__bigquery__{table}"


def latest_epochs(export_log: Iterable[dict[str, Any]], table: str) -> dict[date, int]:
    """Return each ``data_date``'s highest ``epoch_version`` logged for ``table``.

    :param export_log: ExportLog rows (``namespace``, ``data_date``,
        ``epoch_version``).
    :param table: One of ``EXPORT_TABLES``.

    :returns: data_date to its latest epoch_version.
    :rtype: dict[date, int]
    :raises UnknownExportNamespaceError: when ExportLog has rows but none for
        any table in ``EXPORT_TABLES``, which means the namespace values are not
        the table names this source assumes.
    """
    rows = list(export_log)
    namespaces = {row["namespace"].lower() for row in rows}
    if rows and not namespaces & set(EXPORT_TABLES):
        msg = (
            f"ExportLog namespaces {sorted(namespaces)} match none of "
            f"{EXPORT_TABLES}; update how this source maps them."
        )
        raise UnknownExportNamespaceError(msg)
    epochs: dict[date, int] = {}
    for row in rows:
        if row["namespace"].lower() == table:
            day = row["data_date"]
            epochs[day] = max(epochs.get(day, -1), int(row["epoch_version"]))
    return epochs


def days_to_load(
    epochs: dict[date, int], *, loaded: dict[str, int]
) -> list[tuple[date, int]]:
    """Return ``(data_date, epoch_version)`` for days never loaded or revised since.

    :param epochs: ``latest_epochs`` output.
    :param loaded: ISO data_date to the epoch_version it was loaded at.

    :returns: The days to load, oldest first.
    :rtype: list[tuple[date, int]]
    """
    return [
        (day, epoch)
        for day, epoch in sorted(epochs.items())
        if epoch > loaded.get(day.isoformat(), -1)
    ]


def read_export_log() -> list[dict[str, Any]]:
    """Read every ExportLog row. It holds one row per table per exported day."""
    return [
        row
        for batch in read_table(EXPORT_DATASET, EXPORT_LOG_TABLE)
        for row in batch.to_pylist()
    ]


@dlt.source(name="search_console_ingest")
def search_console_source(
    table: str,
    days_per_load: int = DAYS_PER_LOAD,
    table_format: config.TableFormat | None = None,
) -> Generator[Any]:
    """Load one Search Console bulk export table from BigQuery.

    Args:
        table: One of ``EXPORT_TABLES``.
        days_per_load: ``data_date`` partitions this load reads. A caller drains
            a backlog by running the source until a load reads nothing.
        table_format: ``native`` (parquet) or ``iceberg``; defaults to the active
            profile's table format.
    """
    if table not in EXPORT_TABLES:
        msg = f"{table} is not a Search Console export table: {EXPORT_TABLES}"
        raise ValueError(msg)

    @dlt.resource(
        name=resource_name(table),
        write_disposition=WRITE_DISPOSITION,
        table_format=table_format or config.active_table_format(),
        schema_contract=SCHEMA_CONTRACT,
    )
    def export_table() -> Generator[pa.RecordBatch]:
        state = dlt.current.resource_state()
        loaded: dict[str, int] = state.setdefault(_STATE_KEY, {})
        pending = days_to_load(latest_epochs(read_export_log(), table), loaded=loaded)
        logger.info(
            "Search Console %s: %d day(s) to load, this load: %s",
            table,
            len(pending),
            [day.isoformat() for day, _ in pending[:days_per_load]],
        )
        for day, epoch in pending[:days_per_load]:
            for batch in read_table(
                EXPORT_DATASET,
                table,
                row_restriction=f"data_date = DATE '{day.isoformat()}'",
            ):
                yield with_constant_column(batch, "epoch_version", epoch, pa.int64())
            # dlt persists resource state with the load that carried these rows.
            loaded[day.isoformat()] = epoch

    yield export_table


def search_console_pipeline_for(table: str) -> dlt.Pipeline:
    """Return the pipeline for one export table.

    One per table, because the two tables load as concurrent steps of one run,
    and two processes sharing a pipeline's working directory and state lose
    each other's ``loaded_epochs``. The name keys that state, so it must stay
    stable: renaming it reloads every day.
    """
    return config.pipeline_for(
        "search_console", pipeline_name=f"search_console_{table}"
    )


def build_source(table: str) -> Any:  # noqa: ANN401
    """Instantiate the source for one export table, for the Dagster wrapper."""
    return config.with_nullable_load_id(search_console_source(table=table))
