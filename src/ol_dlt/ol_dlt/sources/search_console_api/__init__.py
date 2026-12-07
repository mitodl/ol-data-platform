"""Search Console history from the Search Analytics API, via dlt.

The bulk export (``ol_dlt.sources.search_console``) only covers days from its
start. Search Console keeps about 16 months, so the days before the export are
read once from the Search Analytics API into
``raw__search_console__api__search_analytics``, a table of its own so the two
are never mixed. The API returns at most 50,000 rows a day per search type, top
rows by clicks, so long-tail queries are missing and its totals fall short of
the export's. Staging uses the API only for days the export does not have.

One row per day, page, query, country and device for web search, read one day
per request, 25,000 rows a page, with ``dataState: final`` so only finalized
data comes back. The range ends the day before the bulk export's first
``data_date`` in ExportLog, which is long finalized by the time the export has
started, so the backfill does not start until the export has. A day the API
returns nothing for still moves the cursor past it.

The calling identity must be a user on the Search Console property. In QA and
production that is ``dagster-loading-<tier>@mitol01``, added by a property
owner (ol-infrastructure's gcp stack README, "GA4 and Search Console exports
for the data platform"). Locally it is whoever ran
``gcloud auth application-default login --scopes=openid,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/webmasters.readonly``.

Run standalone:
    DLT_PROFILE=dev python -m ol_dlt.sources.search_console_api
"""

import logging
from collections.abc import Generator, Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import quote

import dlt
import google.auth
from dateutil.relativedelta import relativedelta
from google.auth.transport.requests import AuthorizedSession

from ol_dlt import config
from ol_dlt.sources.search_console import read_export_log

logger = logging.getLogger(__name__)

# The Search Console property MIT Learn's data is read from. Confirm against
# the property the owner grants access to: a Domain property is
# ``sc-domain:<domain>``, a URL-prefix property is the URL with its slash.
SITE_URL = "sc-domain:learn.mit.edu"
RESOURCE_NAME = "raw__search_console__api__search_analytics"
SCOPES = ("https://www.googleapis.com/auth/webmasters.readonly",)
QUERY_URL = (
    "https://searchconsole.googleapis.com/webmasters/v3/sites/{site}"
    "/searchAnalytics/query"
)
DIMENSIONS = ("date", "page", "query", "country", "device")
METRICS = ("clicks", "impressions", "ctr", "position")
ROW_LIMIT = 25_000
REQUEST_TIMEOUT_SECONDS = 120
# Search Console keeps 16 months. A first run starts at the oldest whole day
# still inside it.
RETENTION = relativedelta(months=16)
DAYS_PER_LOAD = 7

WRITE_DISPOSITION = "append"
SCHEMA_CONTRACT = config.JSON_API_SCHEMA_CONTRACT

_STATE_KEY = "last_loaded_date"


def days_to_load(*, last_loaded: date | None, start: date, end: date) -> list[date]:
    """Return every day after ``last_loaded`` (or from ``start``) through ``end``.

    :param last_loaded: The last day a previous load finished, if any.
    :param start: The first day to load on a first run.
    :param end: The last day to load.

    :returns: The days, oldest first.
    :rtype: list[date]
    """
    first = max(start, last_loaded + timedelta(days=1)) if last_loaded else start
    return [first + timedelta(days=offset) for offset in range((end - first).days + 1)]


def query_day(
    session: AuthorizedSession, site_url: str, day: date
) -> Iterator[dict[str, Any]]:
    """Yield every row the API returns for one day, page by page.

    :param session: An authorized session with the webmasters.readonly scope.
    :param site_url: The Search Console property.
    :param day: The day to read.

    :returns: One dict per row, keyed by dimension and metric.
    :rtype: Iterator[dict[str, Any]]
    """
    url = QUERY_URL.format(site=quote(site_url, safe=""))
    start_row = 0
    while True:
        response = session.post(
            url,
            json={
                "startDate": day.isoformat(),
                "endDate": day.isoformat(),
                "dimensions": list(DIMENSIONS),
                "type": "web",
                "dataState": "final",
                "rowLimit": ROW_LIMIT,
                "startRow": start_row,
            },
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        # `rows` is optional in the response; a page with no data may omit it.
        rows = response.json().get("rows", [])
        for row in rows:
            yield {
                **dict(zip(DIMENSIONS, row["keys"], strict=True)),
                **{metric: row[metric] for metric in METRICS},
            }
        if len(rows) < ROW_LIMIT:
            return
        start_row += ROW_LIMIT


class ExportNotStartedError(RuntimeError):
    """The bulk export has written nothing, so the backfill has no end."""


def first_export_date() -> date:
    """Return the earliest ``data_date`` the bulk export has written.

    :returns: The first day the export covers.
    :rtype: date
    :raises ExportNotStartedError: when ExportLog is empty.
    """
    export_log = read_export_log()
    if not export_log:
        msg = (
            "The Search Console bulk export has not written a day yet. Start the "
            "backfill once it has, or pass end_date."
        )
        raise ExportNotStartedError(msg)
    return min(row["data_date"] for row in export_log)


def authorized_session() -> AuthorizedSession:
    """Return a session authorized as the application default credentials."""
    credentials, _ = google.auth.default(scopes=list(SCOPES))
    return AuthorizedSession(credentials)


@dlt.source(name="search_console_api_ingest")
def search_console_api_source(
    site_url: str = SITE_URL,
    start_date: date | None = None,
    end_date: date | None = None,
    days_per_load: int = DAYS_PER_LOAD,
    table_format: config.TableFormat | None = None,
) -> Generator[Any]:
    """Load Search Analytics rows, one day at a time, from the API.

    Args:
        site_url: The Search Console property.
        start_date: First day on a first run. Defaults to the oldest day
            Search Console still keeps.
        end_date: Last day to load. Defaults to the day before the bulk
            export's first ``data_date``.
        days_per_load: Days with rows this load reads; days with none are
            crossed without counting. A caller drains the range by running the
            source until a load reads nothing.
        table_format: ``native`` (parquet) or ``iceberg``; defaults to the active
            profile's table format.
    """

    @dlt.resource(
        name=RESOURCE_NAME,
        write_disposition=WRITE_DISPOSITION,
        table_format=table_format or config.active_table_format(),
        schema_contract=SCHEMA_CONTRACT,
    )
    def search_analytics() -> Generator[dict[str, Any]]:
        state = dlt.current.resource_state()
        today = datetime.now(UTC).date()
        stored = state.get(_STATE_KEY)
        days = days_to_load(
            last_loaded=date.fromisoformat(stored) if stored else None,
            start=start_date or today - RETENTION + timedelta(days=1),
            end=end_date or first_export_date() - timedelta(days=1),
        )
        logger.info(
            "Search Analytics API: %d day(s) left, from %s", len(days), days[:1]
        )
        session = authorized_session()
        # Only days that returned rows count toward the load, so a load that
        # reads nothing has reached the end of the range, which is what the
        # Dagster drain loop takes an empty load to mean. A run of empty days is
        # crossed in one load rather than ending the drain early.
        days_with_rows = 0
        for day in days:
            if days_with_rows == days_per_load:
                break
            retrieved_at = datetime.now(UTC)
            rows = 0
            for row in query_day(session, site_url, day):
                rows += 1
                yield {**row, "retrieved_at": retrieved_at}
            days_with_rows += bool(rows)
            # dlt persists resource state with the load that carried these rows.
            state[_STATE_KEY] = day.isoformat()

    yield search_analytics


search_console_api_pipeline = config.pipeline_for(
    "search_console", pipeline_name="search_console_api"
)


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source for the Dagster wrapper."""
    return config.with_nullable_load_id(search_console_api_source())
