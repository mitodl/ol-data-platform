"""Mailgun domains and events ingestion via dlt.

Replaces the Airbyte connection "Mailgun → S3 Data Lake" (inventory unit
mailgun/api), which syncs both tables daily from Mailgun's v3 API.

Data flow:
    <api>/v3/domains                -> raw__thirdparty__mailgun__destination_v2__domains
    <api>/v3/<domain>/events, for every domain the account lists
                                    -> raw__thirdparty__mailgun__destination_v2__events

The tables keep the names Airbyte gave them. Mailgun keeps events for a limited
time (30 days on a paid plan), so the source cannot re-read what Airbyte
appended, and the spec's per-unit cutover recipe (INGESTION_INVENTORY_SPEC.md,
"An appending dlt source gets tables of its own too") has such a unit keep its
table names and run archive, unregister and comparison. The archive copy is
then the only record of the events Airbyte loaded.

Domains are replaced on every run, behind
``config.guard_against_replace_truncation``. Events append, read in ascending
time from the ``timestamp`` cursor up to ``EVENTS_SETTLE`` ago: Mailgun's event
polling guidance treats a page as final only once its events are about half an
hour old, since events can be stored late.

Credentials are resolved at run time. The qa and production profiles read the
account API key from Vault (``MAILGUN_VAULT_MOUNT``/``MAILGUN_VAULT_PATH``);
any other profile reads MAILGUN_API_KEY.

Run standalone:
    DLT_PROFILE=dev MAILGUN_API_KEY=... python -m ol_dlt.sources.mailgun
"""

import logging
import math
import os
from collections.abc import Generator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import dlt
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import HttpBasicAuth
from dlt.sources.helpers.rest_client.paginators import (
    JSONLinkPaginator,
    OffsetPaginator,
)
from requests import Response

from ol_dlt import config

logger = logging.getLogger(__name__)

MAILGUN_US_API_URL = "https://api.mailgun.net"
MAILGUN_EU_API_URL = "https://api.eu.mailgun.net"

# Written from ol-infrastructure's vault/secrets.<env>.yaml by the vault
# secrets stack, and read by the apps that send mail. The dagster policy grants
# secret-global/*.
MAILGUN_VAULT_MOUNT = "secret-global"
MAILGUN_VAULT_PATH = "mailgun"

DOMAINS_TABLE = "raw__thirdparty__mailgun__destination_v2__domains"
EVENTS_TABLE = "raw__thirdparty__mailgun__destination_v2__events"

# The largest page each endpoint serves.
DOMAINS_PAGE_SIZE = 1000
EVENTS_PAGE_SIZE = 300

# How old an event must be before a read treats it as final.
EVENTS_SETTLE = timedelta(minutes=30)
# Where the first events load starts when MAILGUN_EVENTS_START is unset. Mailgun
# keeps events at least this long on every plan.
EVENTS_DEFAULT_LOOKBACK = timedelta(days=3)


class EventsPaginator(JSONLinkPaginator):
    """Follow ``paging.next`` until a page comes back empty.

    Mailgun returns a next-page URL on every page, the last one included, so
    the end of a time range is the first empty page.
    """

    def __init__(self) -> None:
        super().__init__(next_url_path="paging.next")

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop on an empty page."""
        super().update_state(response, data)
        if not data:
            self._next_reference = None


def _api_key(api_key: str | None) -> str:
    return config.deployed_or_local_secret(
        api_key,
        "MAILGUN_API_KEY",
        vault_mount=MAILGUN_VAULT_MOUNT,
        vault_path=MAILGUN_VAULT_PATH,
        vault_key="api_key",
        kv_version=2,
    )


def _domains(client: RESTClient) -> list[dict[str, Any]]:
    return [
        domain
        for page in client.paginate(
            "domains",
            paginator=OffsetPaginator(
                limit=DOMAINS_PAGE_SIZE,
                offset_param="skip",
                limit_param="limit",
                total_path="total_count",
            ),
        )
        for domain in page
    ]


@dlt.source(name="mailgun_ingest", max_table_nesting=0)
def mailgun_source(
    api_url: str = MAILGUN_US_API_URL,
    events_start: datetime | None = None,
    api_key: str | None = None,
) -> Generator[Any]:
    """Load the Mailgun account's domains and their events.

    Nested values (an event's ``message``, ``delivery-status``, ``tags``) are
    loaded as JSON rather than split into child tables.

    Args:
        api_url: Mailgun's API host for the account's region,
            ``MAILGUN_US_API_URL`` or ``MAILGUN_EU_API_URL``.
        events_start: Where the first events load starts. Later loads start
            from the latest event already loaded. Defaults to
            ``EVENTS_DEFAULT_LOOKBACK`` before the source is built.
        api_key: Mailgun API key (else MAILGUN_API_KEY). Local profiles only.
    """
    initial_timestamp = (
        events_start or datetime.now(tz=UTC) - EVENTS_DEFAULT_LOOKBACK
    ).timestamp()

    def _client() -> RESTClient:
        return RESTClient(
            base_url=f"{api_url.rstrip('/')}/v3",
            auth=HttpBasicAuth("api", _api_key(api_key)),
            data_selector="items",
        )

    @dlt.resource(
        name=DOMAINS_TABLE,
        primary_key="id",
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def domains() -> Iterator[list[dict[str, Any]]]:
        records = _domains(_client())
        config.guard_against_replace_truncation(DOMAINS_TABLE, len(records))
        yield records

    @dlt.resource(
        name=EVENTS_TABLE,
        primary_key="id",
        write_disposition="append",
        columns={
            "id": {"data_type": "text", "nullable": False},
            "timestamp": {"data_type": "double", "nullable": False},
            "domain_name": {"data_type": "text", "nullable": False},
        },
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def events(
        timestamp: dlt.sources.incremental[float] = dlt.sources.incremental(  # noqa: B008
            "timestamp", initial_value=initial_timestamp
        ),
    ) -> Iterator[list[dict[str, Any]]]:
        # Whole seconds: Mailgun documents begin/end as epoch seconds and does
        # not say it takes fractions. Flooring begin re-reads at most a second,
        # which dlt drops below the start value or dedups on id.
        begin = math.floor(timestamp.start_value)
        end = math.floor((datetime.now(tz=UTC) - EVENTS_SETTLE).timestamp())
        if begin >= end:
            logger.info("Mailgun events: nothing settled since %s", begin)
            return
        client = _client()
        for domain in _domains(client):
            name = domain["name"]
            logger.info(
                "Fetching Mailgun events for %s from %s to %s", name, begin, end
            )
            for page in client.paginate(
                f"{name}/events",
                params={
                    "begin": begin,
                    "end": end,
                    "ascending": "yes",
                    "limit": EVENTS_PAGE_SIZE,
                },
                paginator=EventsPaginator(),
            ):
                # An event names its recipient's domain, not the sending domain
                # it was read from.
                yield [{**event, "domain_name": name} for event in page]

    yield domains
    yield events


mailgun_pipeline = config.pipeline_for("mailgun")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source with the region and start point from the env.

    MAILGUN_API_URL overrides the US API host; MAILGUN_EVENTS_START (ISO 8601)
    sets where the first events load starts.
    """
    events_start = None
    if raw_start := os.getenv("MAILGUN_EVENTS_START"):
        events_start = datetime.fromisoformat(raw_start)
        # A naive time would be read in the container's local zone.
        if events_start.tzinfo is None:
            msg = f"MAILGUN_EVENTS_START needs a UTC offset, got {raw_start!r}"
            raise ValueError(msg)
    return config.with_nullable_load_id(
        mailgun_source(
            api_url=os.getenv("MAILGUN_API_URL", MAILGUN_US_API_URL),
            events_start=events_start,
        )
    )
