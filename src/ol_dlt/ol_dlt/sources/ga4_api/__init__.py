"""GA4 history from the Data API, via dlt.

GA4's BigQuery export (``ol_dlt.sources.ga4_events``) only holds days from the
link on. The days before it are read once from the Data API's aggregated
reports into ``raw__ga4__<property>__api__user_counts``, a table per property
of its own, so the API's aggregates are never mixed with the export's events.

A user count cannot be summed across days or hosts: a user active on three
days of a month is in all three daily counts, and one who reads two hosts
(e.g. ocw.mit.edu and a mirror) is in both hosts' counts. So each month is
read at up to three grains, each its own rows naming the period they cover:

- ``day``: per day.
- ``month``: over the whole month.
- ``year``: over the calendar year, read with the year's last month.

Each grain is read twice: once for the whole property (``host_name`` null), the
distinct count to report, and once per host name.

Periods are clipped to the backfill's range, so the first and last month and
year can be partial. ``period_start`` and ``period_end`` say what a row covers.
A year is read only once its last month is: December, or the month of the
range's configured end. A run that stops earlier, at the last processed month,
reads no year, so no row covers part of a year the range goes on into.

The range starts on the day the property was created (the Admin API's
``createTime``). A property in ``END_DATES`` ends on that day; any other ends
the day before its export's first daily table, so its backfill does not start
until the export has. Either way the range stops at the last month GA4 has
finished processing, so a month is never recorded as loaded while it is still
being counted. A month the API returns nothing for still moves the cursor past
it.

The calling identity needs read access on the GA4 property. In production that
is ``dagster-loading-production@mitol01``, added as Viewer in GA4 Admin >
Property access management (the inventory unit is ``qa: omit``). Locally it is
whoever ran
``gcloud auth application-default login --scopes=openid,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/analytics.readonly``.

Run standalone:
    DLT_PROFILE=dev python -m ol_dlt.sources.ga4_api ocw
"""

import logging
from collections.abc import Generator, Iterator, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

import dlt
from dateutil.relativedelta import relativedelta
from google.api_core.exceptions import NotFound
from google.auth.transport.requests import AuthorizedSession

from ol_dlt import config
from ol_dlt.bigquery import EXPORT_PROJECT, bigquery_client
from ol_dlt.google_api import authorized_session
from ol_dlt.sources.ga4_events import GA4_PROPERTY_ID, export_dataset, table_date

logger = logging.getLogger(__name__)

# Property name, as it appears in the raw table name, to GA4 property id.
PROPERTIES = {
    "learn": GA4_PROPERTY_ID,
    "ocw": "261688657",
}
# Properties with no BigQuery export, and the last day their history covers.
# OCW's runs through 2026 so it overlaps PostHog's OCW events, which start in
# July 2026.
END_DATES = {"ocw": date(2026, 12, 31)}
# Days after a month ends before its counts are read, a margin for GA4's
# processing delay.
PROCESSING_DAYS = 3
SCOPES = ("https://www.googleapis.com/auth/analytics.readonly",)
RUN_REPORT_URL = (
    "https://analyticsdata.googleapis.com/v1beta/properties/{property_id}:runReport"
)
PROPERTY_URL = "https://analyticsadmin.googleapis.com/v1beta/properties/{property_id}"
METRICS = (
    "activeUsers",
    "newUsers",
    "totalUsers",
    "sessions",
    "screenPageViews",
    "eventCount",
)
# The most rows runReport returns per request.
ROW_LIMIT = 250_000
REQUEST_TIMEOUT_SECONDS = 120
MONTHS_PER_LOAD = 12
DECEMBER = 12

WRITE_DISPOSITION = "append"
SCHEMA_CONTRACT = config.JSON_API_SCHEMA_CONTRACT

_STATE_KEY = "last_loaded_month"

Grain = Literal["day", "month", "year"]


def resource_name(property_name: str) -> str:
    """Return the raw table a property's API history lands in."""
    return f"raw__ga4__{property_name}__api__user_counts"


def months_to_load(
    *, last_loaded: date | None, start: date, end: date
) -> list[tuple[date, date]]:
    """Return each month after ``last_loaded`` (or from ``start``) through ``end``.

    :param last_loaded: The first day of the last month a previous load finished.
    :param start: The first day of the range.
    :param end: The last day of the range.

    :returns: ``(first, last)`` day of each month, clipped to the range, oldest
        first.
    :rtype: list[tuple[date, date]]
    """
    month = (
        last_loaded + relativedelta(months=1) if last_loaded else start.replace(day=1)
    )
    months = []
    while month <= end:
        month_end = month + relativedelta(months=1) - timedelta(days=1)
        months.append((max(month, start), min(month_end, end)))
        month += relativedelta(months=1)
    return months


def processed_through(today: date) -> date:
    """Return the last day of the last month GA4 has finished processing.

    :param today: The day of the run.

    :returns: The last day of the month that ended at least ``PROCESSING_DAYS``
        before ``today``.
    :rtype: date
    """
    return (today - timedelta(days=PROCESSING_DAYS)).replace(day=1) - timedelta(days=1)


def year_period(
    month: tuple[date, date], *, start: date, end: date
) -> tuple[date, date] | None:
    """Return the year a month closes, clipped to the range, or None.

    A month closes its year when it is December or the range's last month.

    :param month: ``(first, last)`` day of the month, as ``months_to_load``
        returns it.
    :param start: The first day of the range.
    :param end: The last day of the range.

    :returns: ``(first, last)`` day of the year, or None for any other month.
    :rtype: tuple[date, date] | None
    """
    _, month_end = month
    if month_end != end and month_end.month != DECEMBER:
        return None
    return max(month_end.replace(month=1, day=1), start), month_end


def report_quality(metadata: dict[str, Any]) -> dict[str, Any]:
    """Return what a report's metadata says about how exact its counts are.

    A sampled, thresholded or "(other)"-folded report undercounts or estimates,
    and nothing in its rows says so, so each stored row carries these fields.

    :param metadata: The ``metadata`` of a runReport response.

    :returns: ``subject_to_thresholding`` and ``data_loss_from_other_row``
        (False when the API leaves them out), and ``samples_read_count`` and
        ``sampling_space_size`` (None for an unsampled report).
    :rtype: dict[str, Any]
    """
    # One entry per date range when the report is sampled; we send one range.
    (sampling,) = metadata.get("samplingMetadatas") or [{}]
    return {
        "subject_to_thresholding": metadata.get("subjectToThresholding", False),
        "data_loss_from_other_row": metadata.get("dataLossFromOtherRow", False),
        "samples_read_count": (int(sampling["samplesReadCount"]) if sampling else None),
        "sampling_space_size": (
            int(sampling["samplingSpaceSize"]) if sampling else None
        ),
    }


def run_report(
    session: AuthorizedSession,
    property_id: str,
    *,
    period: tuple[date, date],
    dimensions: Sequence[str],
) -> Iterator[dict[str, Any]]:
    """Yield every row of one report, page by page.

    :param session: An authorized session with the analytics.readonly scope.
    :param property_id: The GA4 property.
    :param period: ``(first, last)`` day, inclusive.
    :param dimensions: Dimension API names.

    :returns: One dict per row, keyed by dimension and metric API name, values
        as the API returns them (strings), plus the report's ``report_quality``
        fields.
    :rtype: Iterator[dict[str, Any]]
    """
    first, last = period
    offset = 0
    while True:
        response = session.post(
            RUN_REPORT_URL.format(property_id=property_id),
            json={
                "dateRanges": [
                    {"startDate": first.isoformat(), "endDate": last.isoformat()}
                ],
                "dimensions": [{"name": name} for name in dimensions],
                "metrics": [{"name": name} for name in METRICS],
                "limit": ROW_LIMIT,
                "offset": offset,
                "returnPropertyQuota": True,
            },
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        body = response.json()
        logger.debug("GA4 property quota: %s", body.get("propertyQuota"))
        quality = report_quality(body.get("metadata", {}))
        # The REST encoding leaves out empty repeated fields: `rows` when the
        # report is empty, `dimensionValues` when it has no dimensions.
        rows = body.get("rows", [])
        for row in rows:
            values = [value["value"] for value in row.get("dimensionValues", [])] + [
                value["value"] for value in row["metricValues"]
            ]
            yield {
                **dict(zip((*dimensions, *METRICS), values, strict=True)),
                **quality,
            }
        offset += len(rows)
        if not rows or offset >= int(body.get("rowCount", 0)):
            return


def user_counts(
    session: AuthorizedSession,
    property_id: str,
    *,
    grain: Grain,
    period: tuple[date, date],
    by_host: bool,
) -> Iterator[dict[str, Any]]:
    """Yield one grain's rows for a period, as the raw table stores them.

    :param session: An authorized session with the analytics.readonly scope.
    :param property_id: The GA4 property.
    :param grain: ``day`` reads a row per day; ``month`` and ``year`` read the
        whole period as one.
    :param period: ``(first, last)`` day, inclusive.
    :param by_host: Read a row per host name, or one for the whole property
        with ``host_name`` None.

    :returns: One dict per row.
    :rtype: Iterator[dict[str, Any]]
    """
    dimensions = (("date",) if grain == "day" else ()) + (
        ("hostName",) if by_host else ()
    )
    for row in run_report(session, property_id, period=period, dimensions=dimensions):
        if grain == "day":
            day = datetime.strptime(row.pop("date"), "%Y%m%d").date()  # noqa: DTZ007
            covered = (day, day)
        else:
            covered = period
        yield {
            "grain": grain,
            "period_start": covered[0],
            "period_end": covered[1],
            "host_name": row.pop("hostName") if by_host else None,
            **{metric: int(row.pop(metric)) for metric in METRICS},
            **row,
        }


class ExportNotStartedError(RuntimeError):
    """The BigQuery export has written no daily table, so the backfill has no end."""


def first_export_date(property_id: str) -> date:
    """Return the date of the earliest daily table GA4 has exported.

    :param property_id: The GA4 property.

    :returns: The first day the export covers.
    :rtype: date
    :raises ExportNotStartedError: when the property has no export dataset or no
        daily table yet.
    """
    dataset = f"{EXPORT_PROJECT}.{export_dataset(property_id)}"
    try:
        days = [
            day
            for table in bigquery_client().list_tables(dataset)
            if (day := table_date(table.table_id)) is not None
        ]
    except NotFound:
        days = []
    if not days:
        msg = (
            f"GA4 property {property_id} has no daily table in {dataset} yet. Start "
            "the backfill once the BigQuery link has exported a day, or pass end_date."
        )
        raise ExportNotStartedError(msg)
    return min(days)


def property_created(session: AuthorizedSession, property_id: str) -> date:
    """Return the UTC day a GA4 property was created, from the Admin API."""
    response = session.get(
        PROPERTY_URL.format(property_id=property_id),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return datetime.fromisoformat(response.json()["createTime"]).date()


@dlt.source(name="ga4_api_ingest")
def ga4_api_source(
    property_name: str,
    start_date: date | None = None,
    end_date: date | None = None,
    months_per_load: int = MONTHS_PER_LOAD,
    table_format: config.TableFormat | None = None,
) -> Generator[Any]:
    """Load a GA4 property's user counts, a month at a time, from the Data API.

    Args:
        property_name: A key of ``PROPERTIES``.
        start_date: First day of the range. Defaults to the day the property
            was created.
        end_date: Last day of the range. Defaults to the property's
            ``END_DATES`` entry, else the day before the BigQuery export's
            first daily table. Clipped to ``processed_through`` today.
        months_per_load: Months with rows this load reads; months with none
            are crossed without counting. A caller drains the range by running
            the source until a load reads nothing.
        table_format: ``native`` (parquet) or ``iceberg``; defaults to the active
            profile's table format.
    """
    property_id = PROPERTIES[property_name]

    @dlt.resource(
        name=resource_name(property_name),
        write_disposition=WRITE_DISPOSITION,
        table_format=table_format or config.active_table_format(),
        schema_contract=SCHEMA_CONTRACT,
    )
    def counts() -> Generator[dict[str, Any]]:
        state = dlt.current.resource_state()
        session = authorized_session(SCOPES)
        start = start_date or property_created(session, property_id)
        if end_date:
            range_end = end_date
        elif property_name in END_DATES:
            range_end = END_DATES[property_name]
        else:
            range_end = first_export_date(property_id) - timedelta(days=1)
        end = min(range_end, processed_through(datetime.now(UTC).date()))
        stored = state.get(_STATE_KEY)
        months = months_to_load(
            last_loaded=date.fromisoformat(stored) if stored else None,
            start=start,
            end=end,
        )
        logger.info(
            "GA4 property %s (%s): %d month(s) left in %s to %s",
            property_name,
            property_id,
            len(months),
            start,
            end,
        )
        # Only months that returned rows count toward the load, so a load that
        # reads nothing has reached the end of the range, which is what the
        # Dagster drain loop takes an empty load to mean.
        months_with_rows = 0
        for month in months:
            if months_with_rows == months_per_load:
                break
            retrieved_at = datetime.now(UTC)
            rows = 0
            periods: list[tuple[Grain, tuple[date, date]]] = [
                ("day", month),
                ("month", month),
            ]
            # Against the configured end, not the processed one, so a run cut
            # short by processing reads no year it has not reached the end of.
            if year := year_period(month, start=start, end=range_end):
                periods.append(("year", year))
            for grain, period in periods:
                # A month with no daily rows has no monthly ones either.
                if grain == "month" and not rows:
                    continue
                for by_host in (False, True):
                    for row in user_counts(
                        session,
                        property_id,
                        grain=grain,
                        period=period,
                        by_host=by_host,
                    ):
                        rows += 1
                        yield {**row, "retrieved_at": retrieved_at}
            months_with_rows += bool(rows)
            # dlt persists resource state with the load that carried these rows.
            state[_STATE_KEY] = month[0].replace(day=1).isoformat()

    yield counts


def ga4_api_pipeline_for(property_name: str) -> dlt.Pipeline:
    """Return the pipeline for one property.

    The name keys the cursor's state, so it must stay stable: renaming it reads
    the whole range again.
    """
    return config.pipeline_for("ga4", pipeline_name=f"ga4_api_{property_name}")


def build_source(property_name: str) -> Any:  # noqa: ANN401
    """Instantiate the source for one property, for the Dagster wrapper."""
    return config.with_nullable_load_id(ga4_api_source(property_name))
