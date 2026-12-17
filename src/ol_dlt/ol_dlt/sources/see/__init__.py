"""Sloan Executive Education (MIT Learn etl_source ``see``) ingestion via dlt.

Loads the Sloan unified-portal API's courses and course offerings as the API
returns them. Both endpoints return the whole catalog as one JSON array, so each
table is fully replaced on every run, behind
``config.guard_against_replace_truncation``.

Records are loaded whole, including the offering's ``Format``, which MIT Learn's
Sloan ETL (learning_resources/etl/sloan.py) reads to decide a run's availability,
pace and format.

The API has a one-sentence description of each course. The overview, sample
schedule, audience and faculty are only on the course's page, so the pages are
fetched too and stored as sections (see ``ol_dlt.web_pages``).

Data flow:
    SEE_API_URL/courses           -> raw__see__api__courses
    SEE_API_URL/course-offerings  -> raw__see__api__course_offerings
    each course's URL             -> raw__see__web__course_pages

Run standalone:
    DLT_PROFILE=dev SEE_API_CLIENT_ID=... SEE_API_CLIENT_SECRET=... \
        SEE_API_ACCESS_TOKEN_URL=... python -m ol_dlt.sources.see
"""

import logging
from collections.abc import Generator, Iterator
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin

import dlt
from bs4 import BeautifulSoup
from dlt.sources.helpers import requests

from ol_dlt import config, oauth
from ol_dlt.web_pages import (
    PAGE_COLUMNS,
    Section,
    build_section,
    fetch_page_sections,
)

logger = logging.getLogger(__name__)

# The OAuth client the delivery location's sloan_api resource used to read.
SEE_OAUTH_VAULT_PATH = "pipelines/sloan/oauth-client"
# The same in every environment; mit-learn's SEE_API_URL in ol-infrastructure.
SEE_API_URL = "https://mit-unified-portal-prod-78eeds.43d8q2.usa-e2.cloudhub.io/api/"

# The fields staging reads, declared so a field that is null in every record of a
# load (Currency nearly always is) still gets a column. Normalized names.
COURSE_COLUMNS = (
    "course_id",
    "title",
    "description",
    "url",
    "certification_type",
    "topics",
    "image_src",
    "source_create_date",
    "source_last_modified_date",
)
COURSE_OFFERING_COLUMNS = (
    "co_title",
    "course_id",
    "start_date",
    "end_date",
    "delivery",
    "format",
    "duration",
    "price",
    "continuing_ed_credits",
    "time_commitment",
    "location",
    "currency",
    "faculty_name",
)


def _columns(names: tuple[str, ...]) -> dict[str, dict[str, Any]]:
    """Declare ``names`` as text, plus the two fields every record carries.

    Text rather than inferred: dlt's default iso_timestamp detection would load
    the dates and ``retrieved_at`` as timestamps.
    """
    return {
        **{name: {"data_type": "text", "nullable": True} for name in names},
        "retrieved_at": {"data_type": "text", "nullable": False},
        "api_position": {"data_type": "bigint", "nullable": False},
    }


# Where the course pages are. The API also links a partner's site.
SEE_SITE_URL = "https://executive.mit.edu"
# The sections every course page has
_EXPECTED_SECTIONS = frozenset(
    {"overview", "schedule", "who-should-attend", "faculty-and-team"}
)


def parse_course_page(page: BeautifulSoup) -> list[Section]:
    """Return a course page's tabs, named by their element ids, in page order.

    A tab can hold others (the modules of a schedule), which stay part of it.
    Each tab opens with its heading and a "Copy Link" control beside it.
    """
    sections = []
    for tab in page.select("div.tab-content[id]"):
        if tab.find_parent("div", class_="tab-content") or not tab["id"]:
            continue
        for control in tab.select('[class*="copy-link"]'):
            control.decompose()
        heading = tab.find(["h2", "h3"])
        title = heading.extract().get_text(" ", strip=True) if heading else None
        sections.append(build_section(str(tab["id"]), title, tab))
    return sections


@dlt.source(name="see_ingest")
def see_source(
    client_id: str | None = None,
    client_secret: str | None = None,
    access_token_url: str | None = None,
    api_url: str = SEE_API_URL,
) -> Generator[Any]:
    """Load Sloan Executive Education courses, course offerings and course pages.

    Credentials are resolved at execution time, so the module imports cleanly
    without secrets present. Under the qa and production profiles the OAuth
    client always comes from Vault and the first three arguments are ignored.

    Args:
        client_id: OAuth client ID (else SEE_API_CLIENT_ID). Local profiles only.
        client_secret: OAuth client secret (else SEE_API_CLIENT_SECRET). Local
            profiles only.
        access_token_url: Token endpoint URL (else SEE_API_ACCESS_TOKEN_URL).
            Local profiles only.
        api_url: Base URL of the Sloan API, with a trailing slash.
    """

    def _fetch_records(endpoint: str) -> list[dict[str, Any]]:
        headers = oauth.jwt_auth_headers(
            oauth.resolve_client_credentials(
                vault_path=SEE_OAUTH_VAULT_PATH,
                env_prefix="SEE_API",
                client_id=client_id,
                client_secret=client_secret,
                access_token_url=access_token_url,
            )
        )
        url = urljoin(api_url, endpoint)
        logger.info("Fetching Sloan %s from %s", endpoint, url)
        resp = requests.get(url, headers=headers, timeout=60)
        resp.raise_for_status()
        records: list[dict[str, Any]] = resp.json()
        return records

    def _fetch(table_name: str, endpoint: str) -> Iterator[dict[str, Any]]:
        records = _fetch_records(endpoint)
        config.guard_against_replace_truncation(table_name, len(records))
        # One timestamp per extraction, the time MIT Learn would have read it.
        retrieved_at = datetime.now(tz=UTC).isoformat()
        # api_position keeps the response order, which MIT Learn's ETL reads: a
        # course's continuing-ed credits are those of its first listed offering.
        for api_position, record in enumerate(records):
            yield {
                **record,
                "retrieved_at": retrieved_at,
                "api_position": api_position,
            }

    @dlt.resource(
        name="raw__see__api__courses",
        write_disposition="replace",
        columns=_columns(COURSE_COLUMNS),
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def courses() -> Iterator[dict[str, Any]]:
        yield from _fetch("raw__see__api__courses", "courses")

    @dlt.resource(
        name="raw__see__api__course_offerings",
        write_disposition="replace",
        columns=_columns(COURSE_OFFERING_COLUMNS),
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def course_offerings() -> Iterator[dict[str, Any]]:
        yield from _fetch("raw__see__api__course_offerings", "course-offerings")

    @dlt.resource(
        name="raw__see__web__course_pages",
        primary_key="course_id",
        write_disposition="replace",
        columns={"course_id": {"data_type": "text", "nullable": False}, **PAGE_COLUMNS},
        table_format=config.active_table_format(),
    )
    def course_pages() -> Iterator[dict[str, Any]]:
        """Yield the page of every course the API gives a URL on Sloan's site."""
        retrieved_at = datetime.now(tz=UTC).isoformat()
        course_urls = {
            record["Course_Id"]: record["URL"]
            for record in _fetch_records("courses")
            # Absent or null for a course with no page
            if record.get("URL")
        }
        pages = fetch_page_sections(
            dict.fromkeys(course_urls.values()),
            parse_course_page,
            site=SEE_SITE_URL,
            expected=_EXPECTED_SECTIONS,
        )
        # Courses can share a page, so there can be more rows than pages
        rows = [
            {
                "course_id": course_id,
                "url": url,
                "sections": pages[url],
                "retrieved_at": retrieved_at,
            }
            for course_id, url in course_urls.items()
            if url in pages
        ]
        config.guard_against_replace_truncation(
            "raw__see__web__course_pages", len(rows)
        )
        yield from rows

    yield courses
    yield course_offerings
    yield course_pages


see_pipeline = config.pipeline_for("see")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source (uniform entrypoint for Dagster)."""
    return config.with_nullable_load_id(see_source())
