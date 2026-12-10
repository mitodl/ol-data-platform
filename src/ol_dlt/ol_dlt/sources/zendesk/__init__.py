"""Zendesk Support ingestion via dlt.

Replaces the Airbyte connection "Zendesk Support → S3 Data Lake" (inventory
unit zendesk/api) for the eight tables staging reads, and loads the Help Center
of every brand. Each of the eight reads the endpoint Airbyte's
source-zendesk-support reads for its stream, so the two hold the same records.
Tables are raw__thirdparty__zendesk_support__<name>:

    /api/v2/brands                      -> brands
    /api/v2/groups                      -> groups
    /api/v2/macros                      -> macros
    /api/v2/incremental/organizations   -> organizations
    /api/v2/ticket_fields               -> ticket_fields
    /api/v2/incremental/users/cursor    -> users
    /api/v2/incremental/tickets/cursor  -> tickets
    /api/v2/incremental/ticket_events   -> ticket_comments
        (with include=comment_events, keeping the Comment child events)
    /api/v2/help_center/categories      -> categories  (on each brand's
    /api/v2/help_center/sections        -> sections     subdomain, with the
    /api/v2/help_center/articles        -> articles     brand's brand_id)

Help Center content belongs to a brand, and each brand is a product (MIT xPRO,
MITx Online, MIT Learn, OCW and so on), but a category, section or article names
no brand. Zendesk serves a brand's Help Center only on that brand's subdomain,
so the source lists the brands with an enabled Help Center and reads each one
there, stamping its ``brand_id`` on every row; ``brands`` gives the name. Airbyte
reads only the account's own subdomain, so its tables hold the default brand's
Help Center (MITx Support) alone.

All but tickets and comments are read whole and replace their table on every
run, so a record missing from a load was deleted in Zendesk. Users and
organizations, the two large ones, are behind
``config.guard_against_replace_truncation``. Tickets
and comments append. Tickets read the cursor-based export from the
``generated_timestamp`` of the newest ticket already loaded: Zendesk compares
``start_time`` with ``generated_timestamp``, which moves on every change to a
ticket, including the system changes that leave ``updated_at`` alone. Comments
read the time-based ticket event export, the only form it has, from the
``timestamp`` of the newest comment already loaded.

The tables keep the names Airbyte gave them, and each column keeps the type
Airbyte's table has: an object is its JSON text, a list of ids or strings is a
native list (except ``brands.ticket_form_ids`` and ``ticket_comments.uploads``,
which Airbyte's tables hold as JSON text), a list of objects is a list of JSON
texts, and times are UTC timestamps. Staging reads those shapes
(``json_query_string`` on ``via``, unnesting ``custom_fields`` and ``tags``), so
each table is built as an Arrow table from its declared schema rather than left
to dlt's inference, which would split objects into columns and lists into child
tables. Fields a schema does not declare are not loaded, as Airbyte did not load
fields outside its stream schema.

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
from urllib.parse import parse_qs, urlparse

import dlt
import pyarrow as pa
from dlt.common.configuration import configspec
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import OAuth2ClientCredentials
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from requests import Request, Response

from ol_dlt import config, oauth
from ol_dlt.json_text import as_text

logger = logging.getLogger(__name__)

ZENDESK_API_URL = "https://odl.zendesk.com"
ZENDESK_OAUTH_VAULT_PATH = "pipelines/zendesk"
# Read-only access to everything the source reads. Zendesk's Help Center
# endpoints name hc:read as their scope, so it is asked for as well. The
# client's own scope list can narrow it further.
OAUTH_SCOPE = "read hc:read"
# What the source asks a token to last, within Zendesk's 300 s to 2 day range,
# long enough that a full users read does not have to renew one.
TOKEN_LIFETIME = timedelta(hours=2)
# Zendesk's token response may leave out expires_in. A client created after
# 2026-04-30 then issues 30-minute tokens, so the client renews that often.
TOKEN_FALLBACK_LIFETIME = timedelta(minutes=30)
# How long before its expiry a token is renewed, longer than any Retry-After
# wait Zendesk asks for on the export endpoints.
TOKEN_RENEWAL_MARGIN = timedelta(minutes=5)

TABLE_PREFIX = "raw__thirdparty__zendesk_support__"
BRANDS_TABLE = f"{TABLE_PREFIX}brands"
GROUPS_TABLE = f"{TABLE_PREFIX}groups"
MACROS_TABLE = f"{TABLE_PREFIX}macros"
ORGANIZATIONS_TABLE = f"{TABLE_PREFIX}organizations"
TICKET_FIELDS_TABLE = f"{TABLE_PREFIX}ticket_fields"
USERS_TABLE = f"{TABLE_PREFIX}users"
TICKETS_TABLE = f"{TABLE_PREFIX}tickets"
TICKET_COMMENTS_TABLE = f"{TABLE_PREFIX}ticket_comments"
CATEGORIES_TABLE = f"{TABLE_PREFIX}categories"
SECTIONS_TABLE = f"{TABLE_PREFIX}sections"
ARTICLES_TABLE = f"{TABLE_PREFIX}articles"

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
    # Airbyte's columns for the Help Center tables, and the brand_id the
    # source adds. Airbyte holds outdated, label_names, content_tag_ids and
    # outdated_locales as text, so they stay text here.
    CATEGORIES_TABLE: _schema(
        id=INT,
        url=TEXT,
        name=TEXT,
        locale=TEXT,
        html_url=TEXT,
        outdated=TEXT,
        position=INT,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
        source_locale=TEXT,
        brand_id=INT,
    ),
    SECTIONS_TABLE: _schema(
        id=INT,
        url=TEXT,
        name=TEXT,
        locale=TEXT,
        html_url=TEXT,
        outdated=TEXT,
        position=INT,
        created_at=TIME,
        updated_at=TIME,
        category_id=INT,
        description=TEXT,
        source_locale=TEXT,
        theme_template=TEXT,
        parent_section_id=INT,
        brand_id=INT,
    ),
    ARTICLES_TABLE: _schema(
        id=INT,
        url=TEXT,
        body=TEXT,
        name=TEXT,
        draft=BOOL,
        title=TEXT,
        locale=TEXT,
        html_url=TEXT,
        outdated=BOOL,
        position=INT,
        promoted=BOOL,
        vote_sum=INT,
        author_id=INT,
        edited_at=TIME,
        created_at=TIME,
        section_id=INT,
        updated_at=TIME,
        vote_count=INT,
        label_names=TEXT,
        source_locale=TEXT,
        content_tag_ids=TEXT,
        user_segment_id=INT,
        outdated_locales=TEXT,
        comments_disabled=BOOL,
        permission_group_id=INT,
        brand_id=INT,
    ),
}

# The Help Center tables, each with the list endpoint it is read from on every
# brand's subdomain (and the key the endpoint returns its records under).
HELP_CENTER_TABLES: dict[str, str] = {
    CATEGORIES_TABLE: "categories",
    SECTIONS_TABLE: "sections",
    ARTICLES_TABLE: "articles",
}


def _time(value: Any) -> datetime:  # noqa: ANN401
    # Zendesk writes ISO 8601 in UTC with a trailing Z.
    return datetime.fromisoformat(value).astimezone(UTC)


def _int(value: Any) -> int:  # noqa: ANN401
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"expected an integer, got {value!r}"
        raise TypeError(msg)
    return value


def _bool(value: Any) -> bool:  # noqa: ANN401
    if not isinstance(value, bool):
        msg = f"expected a boolean, got {value!r}"
        raise TypeError(msg)
    return value


def _list(value: Any) -> list[Any]:  # noqa: ANN401
    if not isinstance(value, list):
        msg = f"expected a list, got {value!r}"
        raise TypeError(msg)
    return value


# A value of another type than its column's fails the load rather than being
# coerced: bool("false") is True, and int() truncates a float.
_CONVERTERS: dict[pa.DataType, Callable[[Any], Any]] = {
    TEXT: as_text,
    INT: _int,
    BOOL: _bool,
    TIME: _time,
    TEXTS: lambda values: [as_text(value) for value in _list(values)],
    INTS: lambda values: [_int(value) for value in _list(values)],
}


def _convert(table_name: str, field: pa.Field, value: Any) -> Any:  # noqa: ANN401
    if value is None:
        return None
    try:
        return _CONVERTERS[field.type](value)
    except (TypeError, ValueError) as error:
        msg = f"{table_name}.{field.name}: {error}"
        raise ValueError(msg) from error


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
            field.name: _convert(table_name, field, record.get(field.name))
            for field in schema
        }
        for record in records
    ]
    return pa.Table.from_pylist(rows, schema=schema)


@configspec
class ZendeskClientCredentials(OAuth2ClientCredentials):
    """Client credentials that renew a token ``TOKEN_RENEWAL_MARGIN`` early.

    dlt's client renews only once the expiry has passed, and its retries resend
    a request with the header it was first sent with, so a token that expires
    during a ``Retry-After`` wait would fail the retry with a 401.
    """

    def parse_expiration_in_seconds(self, response_json: Any) -> int:  # noqa: ANN401
        """Return the token's lifetime less the renewal margin."""
        lifetime = response_json.get("expires_in") or self.default_token_expiration
        return int(lifetime) - int(TOKEN_RENEWAL_MARGIN.total_seconds())


class ListPaginator(JSONLinkPaginator):
    """Follow ``links.next`` while ``meta.has_more`` says there is more.

    Zendesk's cursor pagination for list endpoints
    (https://developer.zendesk.com/api-reference/introduction/pagination/).
    A response without ``meta`` was not paged this way, and reading on would
    stop after its first page, so it fails the load.
    """

    def __init__(self) -> None:
        super().__init__(next_url_path="links.next")

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop once ``meta.has_more`` is false."""
        super().update_state(response, data)
        body = response.json()
        if "meta" not in body:
            msg = f"{response.url} did not page by cursor (no meta in the response)"
            raise ValueError(msg)
        if not body["meta"]["has_more"]:
            self._next_reference = None


class ExportPaginator(JSONLinkPaginator):
    """Follow an incremental export's next URL until ``end_of_stream``.

    The cursor exports name it ``after_url`` and the time-based exports
    ``next_page``. Both still return a next URL on the last page. dlt sends a
    next URL as it is, and Zendesk's carries the cursor or ``start_time`` but
    not necessarily the other parameters, so ``params`` go back on every page
    whose URL lacks them. Without ``include=comment_events`` a ticket event
    export page holds no comment bodies.
    """

    def __init__(self, next_url_path: str, params: dict[str, Any]) -> None:
        super().__init__(next_url_path=next_url_path)
        self.params = params

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop at the end of the stream."""
        super().update_state(response, data)
        if response.json().get("end_of_stream"):
            self._next_reference = None

    def update_request(self, request: Request) -> None:
        """Point the request at the next URL, keeping ``params`` on it."""
        super().update_request(request)
        sent = parse_qs(urlparse(str(request.url)).query)
        request.params = {k: v for k, v in self.params.items() if k not in sent}


def brand_url(api_url: str, subdomain: str) -> str:
    """Return a brand's Zendesk URL: ``api_url`` on the brand's subdomain.

    Zendesk serves each brand's Help Center API only there. A brand with a
    host mapping (MIT Learn's support.learn.mit.edu) keeps its subdomain too.
    """
    parsed = urlparse(api_url)
    domain = parsed.netloc.split(".", 1)[1]
    return f"{parsed.scheme}://{subdomain}.{domain}"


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
    """Load the eight Zendesk Support tables staging reads, and the Help Center.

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
    # One auth, and so one Vault read and one token, for every resource and
    # every brand's subdomain; a client for each base URL.
    auths: list[ZendeskClientCredentials] = []
    clients: dict[str, RESTClient] = {}
    help_center_brands: list[tuple[int, str]] = []

    def _auth() -> ZendeskClientCredentials:
        if not auths:
            creds = oauth.resolve_client_credentials(
                vault_path=ZENDESK_OAUTH_VAULT_PATH,
                env_prefix="ZENDESK",
                client_id=client_id,
                client_secret=client_secret,
                access_token_url=access_token_url,
            )
            auths.append(
                ZendeskClientCredentials(
                    access_token_url=creds["access_token_url"],
                    client_id=creds["client_id"],
                    client_secret=creds["client_secret"],
                    access_token_request_data={
                        "scope": OAUTH_SCOPE,
                        "expires_in": int(TOKEN_LIFETIME.total_seconds()),
                    },
                    default_token_expiration=int(
                        TOKEN_FALLBACK_LIFETIME.total_seconds()
                    ),
                )
            )
        return auths[0]

    def _client(base_url: str = api_url) -> RESTClient:
        if base_url not in clients:
            clients[base_url] = RESTClient(
                base_url=f"{base_url.rstrip('/')}/api/v2", auth=_auth()
            )
        return clients[base_url]

    def _list(path: str, data_selector: str, base_url: str = api_url) -> Any:  # noqa: ANN401
        return _client(base_url).paginate(
            path,
            params={"page[size]": LIST_PAGE_SIZE},
            paginator=ListPaginator(),
            data_selector=data_selector,
        )

    def _help_center_brands() -> list[tuple[int, str]]:
        # Read once for the three Help Center tables.
        if not help_center_brands:
            help_center_brands.extend(
                (brand["id"], brand_url(api_url, brand["subdomain"]))
                for page in _list("brands", "brands")
                for brand in page
                if brand.get("has_help_center")
                and brand.get("help_center_state") == "enabled"
            )
        return help_center_brands

    def _export(
        path: str, data_selector: str, next_url_path: str, **params: Any
    ) -> Iterator[list[dict[str, Any]]]:
        params["per_page"] = EXPORT_PAGE_SIZE
        return _client().paginate(
            path,
            params=params,
            paginator=ExportPaginator(
                next_url_path,
                {k: v for k, v in params.items() if k != "start_time"},
            ),
            data_selector=data_selector,
        )

    def _list_resource(table_name: str, path: str) -> Any:  # noqa: ANN401
        # Small tables are not behind the replace guard: one ordinary delete
        # in a table of a few rows drops it below its floor and would fail
        # every resource's load until someone reset its state.
        @dlt.resource(
            name=table_name,
            primary_key="id",
            write_disposition="replace",
            table_format=config.active_table_format(),
            schema_contract=config.JSON_API_SCHEMA_CONTRACT,
        )
        def resource() -> Iterator[pa.Table]:
            for page in _list(path, path):
                yield to_arrow(table_name, page)

        return resource

    def _help_center_resource(table_name: str, name: str) -> Any:  # noqa: ANN401
        # Small, like the list tables above, so not behind the replace guard.
        # A brand whose Help Center the token cannot read fails the load with
        # its HTTP error rather than loading no rows for it.
        @dlt.resource(
            name=table_name,
            primary_key="id",
            write_disposition="replace",
            table_format=config.active_table_format(),
            schema_contract=config.JSON_API_SCHEMA_CONTRACT,
        )
        def resource() -> Iterator[pa.Table]:
            for brand_id, base_url in _help_center_brands():
                for page in _list(f"help_center/{name}", name, base_url):
                    rows = [{**record, "brand_id": brand_id} for record in page]
                    if rows:
                        yield to_arrow(table_name, rows)

        return resource

    @dlt.resource(
        name=ORGANIZATIONS_TABLE,
        primary_key="id",
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def organizations() -> Iterator[pa.Table]:
        # The organization export, the endpoint Airbyte reads, so the two hold
        # the same organizations (staging reads deleted_at). It is time-based,
        # so a page repeats the last second of the one before; the last version
        # read of each id is kept.
        latest: dict[int, dict[str, Any]] = {}
        for page in _export(
            "incremental/organizations", "organizations", "next_page", start_time=0
        ):
            latest.update((record["id"], record) for record in page)
        config.guard_against_replace_truncation(ORGANIZATIONS_TABLE, len(latest))
        yield to_arrow(ORGANIZATIONS_TABLE, list(latest.values()))

    @dlt.resource(
        name=USERS_TABLE,
        primary_key="id",
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def users() -> Iterator[pa.Table]:
        # The whole account on every run, so a user missing from a load was
        # deleted. Pages are yielded as they are read, which dlt writes to
        # disk; the guard raising after the last one fails the extract, and
        # nothing is loaded.
        count = 0
        for page in _export(
            "incremental/users/cursor", "users", "after_url", start_time=0
        ):
            count += len(page)
            yield to_arrow(USERS_TABLE, page)
        config.guard_against_replace_truncation(USERS_TABLE, count)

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
        for page in _export(
            "incremental/tickets/cursor", "tickets", "after_url", start_time=start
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
        for page in _export(
            "incremental/ticket_events",
            "ticket_events",
            "next_page",
            start_time=start,
            include="comment_events",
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
    yield organizations
    yield _list_resource(TICKET_FIELDS_TABLE, "ticket_fields")
    yield users
    yield tickets
    yield ticket_comments
    for table_name, name in HELP_CENTER_TABLES.items():
        yield _help_center_resource(table_name, name)


zendesk_pipeline = config.pipeline_for("zendesk")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source with the account URL and start points from the env.

    ZENDESK_API_URL overrides the account URL. ZENDESK_TICKETS_START and
    ZENDESK_COMMENTS_START (ISO 8601 with an offset) set where the first
    tickets and comments loads start.
    """
    return config.with_nullable_load_id(
        zendesk_source(
            api_url=os.getenv("ZENDESK_API_URL", ZENDESK_API_URL),
            tickets_start=config.start_from_env("ZENDESK_TICKETS_START")
            or TICKETS_DEFAULT_START,
            comments_start=config.start_from_env("ZENDESK_COMMENTS_START"),
        )
    )
