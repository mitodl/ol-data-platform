"""GA4 raw event ingestion via dlt, from GA4's BigQuery export.

GA4 property 540859532 (MIT Learn, stream ``learn.mit.edu``) exports one
``events_YYYYMMDD`` table a day to the ``analytics_540859532`` dataset in
mitol01 (see ``ol_dlt.bigquery``). This source lands each day's table
unmodified in ``raw__ga4__learn__bigquery__events``. Nested columns
(``event_params``, ``user_properties``, ``items``, ``device``, ``geo``,
``traffic_source`` and the rest) are kept as JSON text, and dbt unpacks them.

GA4 keeps adding late events to a daily table through the table date plus three
days, and may reprocess older tables after a bug fix. So a table loads once it
is ``SETTLE_DAYS`` old, and a table loaded in the last ``REVISION_WINDOW_DAYS``
loads again when its modification time moves. A reload appends the whole day a
second time. Every row carries ``export_modified_at``, the table's modification
time when it was read, and staging keeps, per ``event_date``, only the rows of
the latest load.

The ``events_intraday_*`` tables a streaming export writes are not read: each
is replaced by its daily table.

Run standalone (needs application default credentials that can read mitol01):
    DLT_PROFILE=dev python -m ol_dlt.sources.ga4_events
"""

import logging
import re
from collections.abc import Generator, Iterable
from datetime import UTC, date, datetime, timedelta
from typing import Any

import dlt
import pyarrow as pa

from ol_dlt import config
from ol_dlt.bigquery import (
    EXPORT_PROJECT,
    bigquery_client,
    nested_as_json_text,
    read_table,
    with_constant_column,
)

logger = logging.getLogger(__name__)

GA4_PROPERTY_ID = "540859532"


def export_dataset(property_id: str) -> str:
    """Return the dataset GA4's BigQuery link creates for a property."""
    return f"analytics_{property_id}"


EXPORT_DATASET = export_dataset(GA4_PROPERTY_ID)
RESOURCE_NAME = "raw__ga4__learn__bigquery__events"

# GA4 updates a daily table "for up to 2 calendar days, plus today beyond the
# date of the table" (https://support.google.com/analytics/answer/9358801), so
# 20220101 changes through 20220104. Four days clears that in UTC whatever the
# property's time zone.
SETTLE_DAYS = 4
# How far back a loaded table's modification time is checked. Reprocessing older
# than this is not picked up.
REVISION_WINDOW_DAYS = 30
# Daily tables per load. dlt's Iceberg writer holds a whole load in memory, and a
# day averaged ~270K events over a week in November 2026, with bot surges on top.
TABLES_PER_LOAD = 1

WRITE_DISPOSITION = "append"
SCHEMA_CONTRACT = config.JSON_API_SCHEMA_CONTRACT

_STATE_KEY = "loaded_tables"
_DAILY_TABLE_RE = re.compile(r"^events_(\d{8})$")


def table_date(table_id: str) -> date | None:
    """Return the date of a daily ``events_YYYYMMDD`` table, None for any other."""
    match = _DAILY_TABLE_RE.fullmatch(table_id)
    return datetime.strptime(match.group(1), "%Y%m%d").date() if match else None  # noqa: DTZ007


def settled_tables(table_ids: Iterable[str], *, today: date) -> list[tuple[date, str]]:
    """Return ``(date, table_id)`` for the daily tables GA4 is done changing.

    :param table_ids: Every table id in the export dataset.
    :param today: Today's UTC date.

    :returns: The settled daily tables, oldest first.
    :rtype: list[tuple[date, str]]
    """
    cutoff = today - timedelta(days=SETTLE_DAYS)
    return sorted(
        (day, table_id)
        for table_id in table_ids
        if (day := table_date(table_id)) is not None and day <= cutoff
    )


def tables_to_load(
    settled: list[tuple[date, str]],
    *,
    loaded: dict[str, str],
    modified: dict[str, datetime],
    today: date,
) -> list[str]:
    """Return the settled tables never loaded, or changed since they were.

    :param settled: ``settled_tables`` output.
    :param loaded: Table id to the modification time it was loaded at.
    :param modified: Current modification times, for tables inside the revision
        window that were loaded before.
    :param today: Today's UTC date.

    :returns: Table ids, oldest first.
    :rtype: list[str]
    """
    window_start = today - timedelta(days=REVISION_WINDOW_DAYS)
    return [
        table_id
        for day, table_id in settled
        if table_id not in loaded
        or (
            day >= window_start
            and modified[table_id] > datetime.fromisoformat(loaded[table_id])
        )
    ]


@dlt.source(name="ga4_events_ingest")
def ga4_events_source(
    tables_per_load: int = TABLES_PER_LOAD,
    table_format: config.TableFormat | None = None,
) -> Generator[Any]:
    """Load GA4's daily event export tables from BigQuery.

    Args:
        tables_per_load: Daily tables this load reads. A caller drains a backlog
            by running the source until a load reads nothing.
        table_format: ``native`` (parquet) or ``iceberg``; defaults to the active
            profile's table format.
    """

    @dlt.resource(
        name=RESOURCE_NAME,
        write_disposition=WRITE_DISPOSITION,
        table_format=table_format or config.active_table_format(),
        schema_contract=SCHEMA_CONTRACT,
    )
    def events() -> Generator[pa.RecordBatch]:
        state = dlt.current.resource_state()
        loaded: dict[str, str] = state.setdefault(_STATE_KEY, {})
        today = datetime.now(UTC).date()
        client = bigquery_client()

        settled = settled_tables(
            (
                table.table_id
                for table in client.list_tables(f"{EXPORT_PROJECT}.{EXPORT_DATASET}")
            ),
            today=today,
        )
        window_start = today - timedelta(days=REVISION_WINDOW_DAYS)
        modified = {
            table_id: client.get_table(
                f"{EXPORT_PROJECT}.{EXPORT_DATASET}.{table_id}"
            ).modified
            for day, table_id in settled
            if table_id in loaded and day >= window_start
        }
        pending = tables_to_load(settled, loaded=loaded, modified=modified, today=today)
        logger.info(
            "GA4 export: %d settled daily table(s), %d to load: %s",
            len(settled),
            len(pending),
            pending[:tables_per_load],
        )

        for table_id in pending[:tables_per_load]:
            # Read before the rows, so a change made during the read moves the
            # modification time past this one and the next run reloads the day.
            table_modified = (
                modified.get(table_id)
                or client.get_table(
                    f"{EXPORT_PROJECT}.{EXPORT_DATASET}.{table_id}"
                ).modified
            )
            for batch in read_table(EXPORT_DATASET, table_id):
                yield with_constant_column(
                    nested_as_json_text(batch),
                    "export_modified_at",
                    table_modified,
                    pa.timestamp("us", tz="UTC"),
                )
            # dlt persists resource state with the load that carried these rows.
            loaded[table_id] = table_modified.isoformat()

    yield events


ga4_events_pipeline = config.pipeline_for("ga4", pipeline_name="ga4_events")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source for the Dagster wrapper."""
    return config.with_nullable_load_id(ga4_events_source())
