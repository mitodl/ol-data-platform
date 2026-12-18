"""Open Learning Library (OLL) course ingestion via dlt.

OLL course metadata is maintained as a static CSV in the mit-learn repository
at ``learning_resources/data/oll_metadata.csv``. This pipeline fetches that CSV
and loads it into the raw warehouse layer.

The CSV's description is one line. The text of a course's about page (overview,
requirements, what you'll learn, staff) comes from OLL's public Open edX courses
API, whose list leaves it out, so each course is read on its own.

Data flow:
    mit-learn oll_metadata.csv                   -> raw__oll__google_sheets__courses
    openlearninglibrary.mit.edu/api/courses/v1/  -> raw__oll__api__courses

Run standalone (writes to the active DLT_PROFILE's destination):
    DLT_PROFILE=dev python -m ol_dlt.sources.oll
"""

import csv
import logging
from collections.abc import Generator, Iterator
from datetime import UTC, datetime
from io import StringIO
from typing import Any
from urllib.parse import quote

import dlt
from dlt.sources.helpers import requests

from ol_dlt import config

logger = logging.getLogger(__name__)

_OLL_METADATA_CSV_URL = (
    "https://raw.githubusercontent.com/mitodl/mit-learn/main"
    "/learning_resources/data/oll_metadata.csv"
)


_OLL_COURSES_API_URL = "https://openlearninglibrary.mit.edu/api/courses/v1/courses/"
_OLL_API_PAGE_SIZE = 100

# The fields staging reads, declared so one that is null in every record still
# gets a column, and as text so dlt leaves the dates as the API sent them.
API_COURSE_COLUMNS = (
    "course_id",
    "name",
    "number",
    "org",
    "short_description",
    "overview",
    "effort",
    "start",
    "end",
)


@dlt.source(name="oll_ingest")
def oll_source(
    csv_url: str = _OLL_METADATA_CSV_URL,
) -> Generator[Any]:
    """Load Open Learning Library course metadata and course about pages.

    Args:
        csv_url: URL of the OLL metadata CSV file.
    """

    @dlt.resource(
        name="raw__oll__google_sheets__courses",
        primary_key=["readable_id"],
        write_disposition="replace",
        table_format=config.active_table_format(),
    )
    def courses() -> Generator[dict[str, Any]]:
        """Fetch and yield all OLL course rows."""
        logger.info("Fetching OLL course CSV from %s", csv_url)
        resp = requests.get(csv_url, timeout=30)
        resp.raise_for_status()
        records = list(csv.DictReader(StringIO(resp.content.decode("utf-8"))))
        config.guard_against_replace_truncation(
            "raw__oll__google_sheets__courses", len(records)
        )
        yield from records

    @dlt.resource(
        name="raw__oll__api__courses",
        primary_key=["course_id"],
        write_disposition="replace",
        columns={
            **{
                name: {"data_type": "text", "nullable": True}
                for name in API_COURSE_COLUMNS
            },
            "retrieved_at": {"data_type": "text", "nullable": False},
        },
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def api_courses() -> Iterator[dict[str, Any]]:
        """Yield each course OLL lists, with its overview HTML."""
        retrieved_at = datetime.now(tz=UTC).isoformat()
        course_ids: list[str] = []
        list_url: str | None = f"{_OLL_COURSES_API_URL}?page_size={_OLL_API_PAGE_SIZE}"
        while list_url:
            resp = requests.get(list_url, timeout=30)
            resp.raise_for_status()
            listing = resp.json()
            course_ids += [course["course_id"] for course in listing["results"]]
            list_url = listing["pagination"]["next"]
        config.guard_against_replace_truncation(
            "raw__oll__api__courses", len(course_ids)
        )
        for course_id in course_ids:
            resp = requests.get(
                f"{_OLL_COURSES_API_URL}{quote(course_id)}/", timeout=30
            )
            resp.raise_for_status()
            yield {**resp.json(), "retrieved_at": retrieved_at}

    yield courses
    yield api_courses


oll_pipeline = config.pipeline_for("oll")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the OLL source (uniform entrypoint for the Dagster wrapper)."""
    return config.with_nullable_load_id(oll_source())
