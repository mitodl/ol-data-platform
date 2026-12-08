"""Zendesk Support ingestion via dlt.

Replaces the Airbyte connection "Zendesk Support → S3 Data Lake" (inventory
unit zendesk/api) for the eight tables staging reads. Each table reads the
endpoint Airbyte's source-zendesk-support reads for its stream, so the two hold
the same records. Tables are raw__thirdparty__zendesk_support__<name>:

    /api/v2/brands                      -> brands
    /api/v2/groups                      -> groups
    /api/v2/macros                      -> macros
    /api/v2/organizations               -> organizations
    /api/v2/ticket_fields               -> ticket_fields
    /api/v2/incremental/users/cursor    -> users
    /api/v2/incremental/tickets/cursor  -> tickets
    /api/v2/incremental/ticket_events   -> ticket_comments
        (with include=comment_events, keeping the Comment child events)

The first six are read whole and replace their table on every run, behind
``config.guard_against_replace_truncation``, so a record missing from a load was
deleted in Zendesk. Tickets and comments append. Tickets read the cursor-based
export from the ``generated_timestamp`` of the newest ticket already loaded:
Zendesk compares ``start_time`` with ``generated_timestamp``, which moves on
every change to a ticket, including the system changes that leave
``updated_at`` alone. Comments read the time-based ticket event export, the only
form it has, from the ``timestamp`` of the newest comment already loaded.

The tables keep the names Airbyte gave them, and each column keeps the type
Airbyte's table has: an object is its JSON text, a list of ids or strings is a
native list, a list of objects is a list of JSON texts, and times are UTC
timestamps. Staging reads those shapes (``json_query_string`` on ``via``,
unnesting ``custom_fields`` and ``tags``), so each table is built as an Arrow
table from its declared schema rather than left to dlt's inference, which would
split objects into columns and lists into child tables. Fields a schema does not
declare are not loaded, as Airbyte did not load fields outside its stream
schema.

The tables keep Airbyte's names because Zendesk cannot re-read the ticket
versions Airbyte appended, only each ticket's current state, so the spec's
per-unit cutover recipe (INGESTION_INVENTORY_SPEC.md, "An appending dlt source
gets tables of its own too") has the unit archive, unregister and compare under
the same names.

Authentication is an OAuth client with the client_credentials grant. Zendesk
removes API tokens on 2027-04-30, and the grant returns no refresh token, so
``OAuth2ClientCredentials`` asks for a token at the start of each run and again
when it expires. The token acts as the admin who created the client. The qa and
production profiles read the client from Vault ``secret-data/pipelines/zendesk``
(keys ``id``, ``secret`` and ``token_url``); any other profile reads
ZENDESK_CLIENT_ID, ZENDESK_CLIENT_SECRET and ZENDESK_ACCESS_TOKEN_URL.

Run standalone:
    DLT_PROFILE=dev ZENDESK_CLIENT_ID=... ZENDESK_CLIENT_SECRET=... \
        ZENDESK_ACCESS_TOKEN_URL=https://odl.zendesk.com/oauth/tokens \
        python -m ol_dlt.sources.zendesk
"""

import logging
import os
from collections.abc import Callable, Generator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import dlt
import pyarrow as pa
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import OAuth2ClientCredentials
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from requests import Response

from ol_dlt import config, oauth
from ol_dlt.json_text import as_text

logger = logging.getLogger(__name__)

ZENDESK_API_URL = "https://odl.zendesk.com"
ZENDESK_OAUTH_VAULT_PATH = "pipelines/zendesk"
# Read-only access to everything the source reads. The client's own scope list
# can narrow it further.
OAUTH_SCOPE = "read"
# What the source asks a token to last, within Zendesk's 300 s to 2 day range,
# long enough that a full users read does not have to renew one.
TOKEN_LIFETIME = timedelta(hours=2)
# Zendesk's token response may leave out expires_in. A client created after
# 2026-04-30 then issues 30-minute tokens, so the client renews that often.
TOKEN_FALLBACK_LIFETIME = timedelta(minutes=30)

TABLE_PREFIX = "raw__thirdparty__zendesk_support__"
BRANDS_TABLE = f"{TABLE_PREFIX}brands"
GROUPS_TABLE = f"{TABLE_PREFIX}groups"
MACROS_TABLE = f"{TABLE_PREFIX}macros"
ORGANIZATIONS_TABLE = f"{TABLE_PREFIX}organizations"
TICKET_FIELDS_TABLE = f"{TABLE_PREFIX}ticket_fields"
USERS_TABLE = f"{TABLE_PREFIX}users"
TICKETS_TABLE = f"{TABLE_PREFIX}tickets"
TICKET_COMMENTS_TABLE = f"{TABLE_PREFIX}ticket_comments"

# The largest page each kind of endpoint serves.
LIST_PAGE_SIZE = 100
EXPORT_PAGE_SIZE = 1000

# Where the first comments load starts when ZENDESK_COMMENTS_START is unset. A
# production cutover sets it to just before the newest comment Airbyte loaded,
# since replaying every ticket event takes hours at the export's rate limit.
COMMENTS_DEFAULT_LOOKBACK = timedelta(days=30)
# Where the first tickets load starts when ZENDESK_TICKETS_START is unset: the
# whole account, each ticket as it is now.
TICKETS_DEFAULT_START = datetime(1970, 1, 1, tzinfo=UTC)

TEXT = pa.string()
INT = pa.int64()
BOOL = pa.bool_()
TIME = pa.timestamp("us", tz="UTC")
TEXTS = pa.list_(pa.string())
INTS = pa.list_(pa.int64())


def _schema(**columns: pa.DataType) -> pa.Schema:
    return pa.schema([pa.field(name, kind) for name, kind in columns.items()])


# Each table's columns and types as Airbyte's table holds them in production
# (Glue, 2026-12-07), less the _airbyte_* loader columns.
SCHEMAS: dict[str, pa.Schema] = {
    BRANDS_TABLE: _schema(
        id=INT,
        url=TEXT,
        logo=TEXT,
        name=TEXT,
        active=BOOL,
        default=BOOL,
        brand_url=TEXT,
        subdomain=TEXT,
        created_at=TIME,
        is_deleted=BOOL,
        updated_at=TIME,
        host_mapping=TEXT,
        has_help_center=BOOL,
        ticket_form_ids=TEXT,
        help_center_state=TEXT,
        signature_template=TEXT,
    ),
    GROUPS_TABLE: _schema(
        id=INT,
        url=TEXT,
        name=TEXT,
        default=BOOL,
        deleted=BOOL,
        is_public=BOOL,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
    ),
    MACROS_TABLE: _schema(
        id=INT,
        url=TEXT,
        title=TEXT,
        active=BOOL,
        actions=TEXTS,
        default=BOOL,
        position=INT,
        raw_title=TEXT,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
        restriction=TEXT,
    ),
    ORGANIZATIONS_TABLE: _schema(
        id=INT,
        url=TEXT,
        name=TEXT,
        tags=TEXTS,
        notes=TEXT,
        details=TEXT,
        group_id=INT,
        created_at=TIME,
        deleted_at=TIME,
        updated_at=TIME,
        external_id=TEXT,
        domain_names=TEXTS,
        shared_tickets=BOOL,
        shared_comments=BOOL,
        organization_fields=TEXT,
    ),
    TICKET_FIELDS_TABLE: _schema(
        id=INT,
        key=TEXT,
        tag=TEXT,
        url=TEXT,
        type=TEXT,
        title=TEXT,
        active=BOOL,
        position=INT,
        required=BOOL,
        raw_title=TEXT,
        removable=BOOL,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
        sub_type_id=INT,
        custom_statuses=TEXT,
        raw_description=TEXT,
        title_in_portal=TEXT,
        agent_description=TEXT,
        visible_in_portal=BOOL,
        editable_in_portal=BOOL,
        required_in_portal=BOOL,
        raw_title_in_portal=TEXT,
        collapsed_for_agents=BOOL,
        custom_field_options=TEXTS,
        system_field_options=TEXT,
        regexp_for_validation=TEXT,
    ),
    USERS_TABLE: _schema(
        id=INT,
        url=TEXT,
        name=TEXT,
        role=TEXT,
        tags=TEXTS,
        alias=TEXT,
        email=TEXT,
        notes=TEXT,
        phone=TEXT,
        photo=TEXT,
        active=BOOL,
        locale=TEXT,
        shared=BOOL,
        details=TEXT,
        verified=BOOL,
        chat_only=BOOL,
        locale_id=INT,
        moderator=BOOL,
        role_type=INT,
        signature=TEXT,
        suspended=BOOL,
        time_zone=TEXT,
        created_at=TIME,
        report_csv=BOOL,
        updated_at=TIME,
        external_id=TEXT,
        user_fields=TEXT,
        shared_agent=BOOL,
        last_login_at=TIME,
        custom_role_id=INT,
        iana_time_zone=TEXT,
        organization_id=INT,
        default_group_id=INT,
        restricted_agent=BOOL,
        ticket_restriction=TEXT,
        permanently_deleted=BOOL,
        shared_phone_number=BOOL,
        only_private_comments=BOOL,
        two_factor_auth_enabled=BOOL,
    ),
    TICKETS_TABLE: _schema(
        id=INT,
        url=TEXT,
        via=TEXT,
        tags=TEXTS,
        type=TEXT,
        due_at=TIME,
        fields=TEXTS,
        status=TEXT,
        subject=TEXT,
        brand_id=INT,
        group_id=INT,
        priority=TEXT,
        is_public=BOOL,
        recipient=TEXT,
        created_at=TIME,
        problem_id=INT,
        updated_at=TIME,
        assignee_id=INT,
        description=TEXT,
        external_id=TEXT,
        raw_subject=TEXT,
        email_cc_ids=INTS,
        follower_ids=INTS,
        followup_ids=INTS,
        requester_id=INT,
        submitter_id=INT,
        custom_fields=TEXTS,
        has_incidents=BOOL,
        forum_topic_id=INT,
        ticket_form_id=INT,
        organization_id=INT,
        collaborator_ids=INTS,
        custom_status_id=INT,
        allow_attachments=BOOL,
        allow_channelback=BOOL,
        generated_timestamp=INT,
        satisfaction_rating=TEXT,
        sharing_agreement_ids=INTS,
        deleted_ticket_form_id=INT,
        from_messaging_channel=BOOL,
        result_type=TEXT,
    ),
    TICKET_COMMENTS_TABLE: _schema(
        id=INT,
        via=TEXT,
        body=TEXT,
        type=TEXT,
        public=BOOL,
        uploads=TEXT,
        audit_id=INT,
        metadata=TEXT,
        author_id=INT,
        html_body=TEXT,
        ticket_id=INT,
        timestamp=INT,
        created_at=TIME,
        event_type=TEXT,
        plain_body=TEXT,
        attachments=TEXTS,
        via_reference_id=INT,
    ),
}


def _time(value: Any) -> datetime:  # noqa: ANN401
    # Zendesk writes ISO 8601 in UTC with a trailing Z.
    return datetime.fromisoformat(value).astimezone(UTC)


_CONVERTERS: dict[pa.DataType, Callable[[Any], Any]] = {
    TEXT: as_text,
    INT: int,
    BOOL: bool,
    TIME: _time,
    TEXTS: lambda values: [as_text(value) for value in values],
    INTS: lambda values: [int(value) for value in values],
}


def to_arrow(table_name: str, records: list[dict[str, Any]]) -> pa.Table:
    """Build ``table_name``'s Arrow table from API records, in Airbyte's shapes.

    :param table_name: One of ``SCHEMAS``.
    :param records: Records as the API returns them.
    :returns: One row per record, with only the declared columns.
    :rtype: pa.Table
    """
    schema = SCHEMAS[table_name]
    rows = [
        {
            field.name: None
            if record.get(field.name) is None
            else _CONVERTERS[field.type](record[field.name])
            for field in schema
        }
        for record in records
    ]
    return pa.Table.from_pylist(rows, schema=schema)


class ListPaginator(JSONLinkPaginator):
    """Follow ``links.next`` while ``meta.has_more`` says there is more.

    Zendesk's cursor pagination for list endpoints
    (https://developer.zendesk.com/api-reference/introduction/pagination/).
    """

    def __init__(self) -> None:
        super().__init__(next_url_path="links.next")

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop once ``meta.has_more`` is false."""
        super().update_state(response, data)
        if not response.json().get("meta", {}).get("has_more"):
            self._next_reference = None


class ExportPaginator(JSONLinkPaginator):
    """Follow an incremental export's next URL until ``end_of_stream``.

    The cursor exports name it ``after_url`` and the time-based ticket event
    export ``next_page``. Both still return a next URL on the last page.
    """

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop at the end of the stream."""
        super().update_state(response, data)
        if response.json().get("end_of_stream"):
            self._next_reference = None


def comments_from_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return the comments among ticket events, as Airbyte's ticket_comments rows.

    Each Comment child event gets its ticket event's ``ticket_id``,
    ``timestamp`` and ``via_reference_id``, as Airbyte's
    ``ZendeskSupportExtractorEvents`` gives it. A ``via`` that is not an object
    becomes null there too.
    """
    comments = []
    for event in events:
        for child in event.get("child_events") or []:
            if child.get("event_type") != "Comment":
                continue
            comment = {
                **child,
                "ticket_id": event.get("ticket_id"),
                "timestamp": event.get("timestamp"),
                "via_reference_id": event.get("via_reference_id"),
            }
            if not isinstance(comment.get("via"), dict):
                comment["via"] = None
            comments.append(comment)
    return comments


@dlt.source(name="zendesk_ingest", max_table_nesting=0)
def zendesk_source(  # noqa: PLR0913
    api_url: str = ZENDESK_API_URL,
    tickets_start: datetime = TICKETS_DEFAULT_START,
    comments_start: datetime | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
    access_token_url: str | None = None,
) -> Generator[Any]:
    """Load the eight Zendesk Support tables staging reads.

    Args:
        api_url: The account's Zendesk URL.
        tickets_start: Where the first tickets load starts. Later loads start
            from the newest ticket already loaded.
        comments_start: Where the first comments load starts. Later loads start
            from the newest comment already loaded. Defaults to
            ``COMMENTS_DEFAULT_LOOKBACK`` before the source is built.
        client_id: OAuth client ID (else ZENDESK_CLIENT_ID). Local profiles only.
        client_secret: OAuth client secret (else ZENDESK_CLIENT_SECRET). Local
            profiles only.
        access_token_url: The token endpoint (else ZENDESK_ACCESS_TOKEN_URL).
            Local profiles only.
    """
    tickets_initial = int(tickets_start.timestamp())
    comments_initial = int(
        (comments_start or datetime.now(tz=UTC) - COMMENTS_DEFAULT_LOOKBACK).timestamp()
    )

    def _client() -> RESTClient:
        creds = oauth.resolve_client_credentials(
            vault_path=ZENDESK_OAUTH_VAULT_PATH,
            env_prefix="ZENDESK",
            client_id=client_id,
            client_secret=client_secret,
            access_token_url=access_token_url,
        )
        return RESTClient(
            base_url=f"{api_url.rstrip('/')}/api/v2",
            auth=OAuth2ClientCredentials(
                access_token_url=creds["access_token_url"],
                client_id=creds["client_id"],
                client_secret=creds["client_secret"],
                access_token_request_data={
                    "scope": OAUTH_SCOPE,
                    "expires_in": int(TOKEN_LIFETIME.total_seconds()),
                },
                default_token_expiration=int(TOKEN_FALLBACK_LIFETIME.total_seconds()),
            ),
        )

    def _replace(
        table_name: str, pages: Iterator[list[dict[str, Any]]]
    ) -> Iterator[pa.Table]:
        # Every page is read before any is yielded, so a read that fails part
        # way leaves the table as the last load wrote it.
        tables = [to_arrow(table_name, page) for page in pages]
        config.guard_against_replace_truncation(
            table_name, sum(table.num_rows for table in tables)
        )
        yield from tables

    def _list_resource(table_name: str, path: str) -> Any:  # noqa: ANN401
        @dlt.resource(
            name=table_name,
            primary_key="id",
            write_disposition="replace",
            table_format=config.active_table_format(),
            schema_contract=config.JSON_API_SCHEMA_CONTRACT,
        )
        def resource() -> Iterator[pa.Table]:
            yield from _replace(
                table_name,
                _client().paginate(
                    path,
                    params={"page[size]": LIST_PAGE_SIZE},
                    paginator=ListPaginator(),
                    data_selector=path,
                ),
            )

        return resource

    @dlt.resource(
        name=USERS_TABLE,
        primary_key="id",
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def users() -> Iterator[pa.Table]:
        # The whole account on every run, so a user missing from a load was
        # deleted.
        yield from _replace(
            USERS_TABLE,
            _client().paginate(
                "incremental/users/cursor",
                params={"start_time": 0, "per_page": EXPORT_PAGE_SIZE},
                paginator=ExportPaginator(next_url_path="after_url"),
                data_selector="users",
            ),
        )

    @dlt.resource(
        name=TICKETS_TABLE,
        primary_key="id",
        write_disposition="append",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def tickets(
        generated_timestamp: dlt.sources.incremental[int] = dlt.sources.incremental(  # noqa: B008
            "generated_timestamp", initial_value=tickets_initial
        ),
    ) -> Iterator[pa.Table]:
        start = int(generated_timestamp.start_value)
        logger.info("Fetching Zendesk tickets changed since %s", start)
        for page in _client().paginate(
            "incremental/tickets/cursor",
            params={"start_time": start, "per_page": EXPORT_PAGE_SIZE},
            paginator=ExportPaginator(next_url_path="after_url"),
            data_selector="tickets",
        ):
            yield to_arrow(TICKETS_TABLE, page)

    @dlt.resource(
        name=TICKET_COMMENTS_TABLE,
        primary_key="id",
        write_disposition="append",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def ticket_comments(
        timestamp: dlt.sources.incremental[int] = dlt.sources.incremental(  # noqa: B008
            "timestamp", initial_value=comments_initial
        ),
    ) -> Iterator[pa.Table]:
        start = int(timestamp.start_value)
        logger.info("Fetching Zendesk ticket comments since %s", start)
        # A time-based export starts each page at the last timestamp of the one
        # before, so events of that second come twice.
        seen: set[int] = set()
        for page in _client().paginate(
            "incremental/ticket_events",
            params={
                "start_time": start,
                "include": "comment_events",
                "per_page": EXPORT_PAGE_SIZE,
            },
            paginator=ExportPaginator(next_url_path="next_page"),
            data_selector="ticket_events",
        ):
            comments = []
            for comment in comments_from_events(page):
                if comment["id"] not in seen:
                    seen.add(comment["id"])
                    comments.append(comment)
            if comments:
                yield to_arrow(TICKET_COMMENTS_TABLE, comments)

    yield _list_resource(BRANDS_TABLE, "brands")
    yield _list_resource(GROUPS_TABLE, "groups")
    yield _list_resource(MACROS_TABLE, "macros")
    yield _list_resource(ORGANIZATIONS_TABLE, "organizations")
    yield _list_resource(TICKET_FIELDS_TABLE, "ticket_fields")
    yield users
    yield tickets
    yield ticket_comments


zendesk_pipeline = config.pipeline_for("zendesk")


def _start_from_env(name: str) -> datetime | None:
    raw = os.getenv(name)
    if not raw:
        return None
    start = datetime.fromisoformat(raw)
    # A naive time would be read in the container's local zone.
    if start.tzinfo is None:
        msg = f"{name} needs a UTC offset, got {raw!r}"
        raise ValueError(msg)
    return start


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source with the account URL and start points from the env.

    ZENDESK_API_URL overrides the account URL. ZENDESK_TICKETS_START and
    ZENDESK_COMMENTS_START (ISO 8601 with an offset) set where the first
    tickets and comments loads start.
    """
    return config.with_nullable_load_id(
        zendesk_source(
            api_url=os.getenv("ZENDESK_API_URL", ZENDESK_API_URL),
            tickets_start=_start_from_env("ZENDESK_TICKETS_START")
            or TICKETS_DEFAULT_START,
            comments_start=_start_from_env("ZENDESK_COMMENTS_START"),
        )
    )
