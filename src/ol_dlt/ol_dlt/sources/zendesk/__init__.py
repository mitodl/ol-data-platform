"""Zendesk Support ingestion via dlt.

Replaces the Airbyte connection "Zendesk Support → S3 Data Lake" (inventory
unit zendesk/api): it loads every table the connection loads, and the Help
Center of every brand. Each table reads the endpoint Airbyte's
source-zendesk-support reads for its stream, except where noted, so the two hold
the same records. Tables are raw__thirdparty__zendesk_support__<name>.

Read whole on every run, replacing the table:

    /api/v2/brands, groups, macros, ticket_fields, group_memberships, tags,
        skips, community/topics, satisfaction_ratings (by cursor), and
        routing/attributes, slas/policies, ticket_forms, user_fields (by
        offset)                         -> the table of the same name
        (skips -> ticket_skips, routing/attributes -> account_attributes)
    /api/v2/incremental/organizations   -> organizations
    /api/v2/incremental/users/cursor    -> users
    /api/v2/help_center/categories      -> categories  (on each brand's
    /api/v2/help_center/sections        -> sections     subdomain, with the
    /api/v2/help_center/articles        -> articles     brand's brand_id)

Appended from the newest row already loaded:

    /api/v2/incremental/tickets/cursor  -> tickets
    /api/v2/incremental/tickets/cursor  -> ticket_metrics (its metric_sets
        sideload, where Airbyte asks each ticket's own metrics endpoint)
    /api/v2/incremental/users/cursor    -> user_identities (its identities
        sideload)
    /api/v2/incremental/ticket_events   -> ticket_events
    /api/v2/incremental/ticket_events   -> ticket_comments
        (with include=comment_events, keeping the Comment child events)
    /api/v2/incremental/ticket_metric_events -> ticket_metric_events
    /api/v2/ticket_audits               -> ticket_audits
    /api/v2/activities                  -> ticket_activities
    /api/v2/search/export               -> tickets_search
    /api/v2/tickets/{id}/audits         -> ticket_audits_per_ticket  (for each
    /api/v2/tickets/{id}/side_conversations -> side_conversations    ticket
        changed since the last run)

Help Center content belongs to a brand, and each brand is a product (MIT xPRO,
MITx Online, MIT Learn, OCW and so on), but a category, section or article names
no brand. Zendesk serves a brand's Help Center only on that brand's subdomain,
so the source lists the brands with an enabled Help Center and reads each one
there, stamping its ``brand_id`` on every row; ``brands`` gives the name. Airbyte
reads only the account's own subdomain, so its tables hold the default brand's
Help Center (MITx Support) alone.

A replaced table holds what Zendesk has now, so a record missing from a load was
deleted in Zendesk. Users, organizations and satisfaction ratings, the large
ones, are behind ``config.guard_against_replace_truncation``.

The appended tables are the ones whose source keeps no history of its own (each
ticket's metrics, audits and search record as it is now, activities for 30
days, audits of tickets not yet archived) or is a log of events. Tickets read
the cursor-based export from the ``generated_timestamp`` of the newest ticket
already loaded: Zendesk compares ``start_time`` with ``generated_timestamp``,
which moves on every change to a ticket, including the system changes that leave
``updated_at`` alone. The time-based exports (ticket events, comments, metric
events) read from the newest event's time. The first load of each starts at the
beginning of the account, so the table holds the whole of it: the event exports
go back to 2013, and they answer 10 requests a minute, so that load takes
hours. The two per-ticket tables are the exception. They ask one ticket at a
time, which for the whole account is a request for each of about 212,000
tickets, and every audit they hold is also an event in ``ticket_events`` (each
of the 1,309,250 ids in Airbyte's per-ticket table, 2026-12-10), so their first
load starts ``PER_TICKET_DEFAULT_LOOKBACK`` back. A ticket the export lists as
deleted is not asked for. One Zendesk refuses anyway (deleted since, or gated
by plan, brand or group) is skipped with a warning, with the statuses Airbyte
skips (``PER_TICKET_SKIPPED_STATUSES``).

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
deactivates API tokens on 2027-04-30, and the grant returns no refresh token, so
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
from dlt.sources.helpers.rest_client.client import PageData
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from requests import HTTPError, Request, Response

from ol_dlt import config, oauth
from ol_dlt.json_text import as_text

logger = logging.getLogger(__name__)

ZENDESK_API_URL = "https://odl.zendesk.com"
ZENDESK_OAUTH_VAULT_PATH = "pipelines/zendesk"
# Read-only access to every GET endpoint, Help Center's included (checked on
# every brand's subdomain, 2026-12-10). The client's own scope list must allow
# it.
OAUTH_SCOPE = "read"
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
ACCOUNT_ATTRIBUTES_TABLE = f"{TABLE_PREFIX}account_attributes"
GROUP_MEMBERSHIPS_TABLE = f"{TABLE_PREFIX}group_memberships"
SATISFACTION_RATINGS_TABLE = f"{TABLE_PREFIX}satisfaction_ratings"
SIDE_CONVERSATIONS_TABLE = f"{TABLE_PREFIX}side_conversations"
SLA_POLICIES_TABLE = f"{TABLE_PREFIX}sla_policies"
TAGS_TABLE = f"{TABLE_PREFIX}tags"
TICKET_ACTIVITIES_TABLE = f"{TABLE_PREFIX}ticket_activities"
TICKET_AUDITS_TABLE = f"{TABLE_PREFIX}ticket_audits"
TICKET_AUDITS_PER_TICKET_TABLE = f"{TABLE_PREFIX}ticket_audits_per_ticket"
TICKET_EVENTS_TABLE = f"{TABLE_PREFIX}ticket_events"
TICKET_FORMS_TABLE = f"{TABLE_PREFIX}ticket_forms"
TICKET_METRIC_EVENTS_TABLE = f"{TABLE_PREFIX}ticket_metric_events"
TICKET_METRICS_TABLE = f"{TABLE_PREFIX}ticket_metrics"
TICKET_SKIPS_TABLE = f"{TABLE_PREFIX}ticket_skips"
TICKETS_SEARCH_TABLE = f"{TABLE_PREFIX}tickets_search"
TOPICS_TABLE = f"{TABLE_PREFIX}topics"
USER_FIELDS_TABLE = f"{TABLE_PREFIX}user_fields"
USER_IDENTITIES_TABLE = f"{TABLE_PREFIX}user_identities"

# How Zendesk writes a time, and reads one in a search query.
ZENDESK_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# The largest page each kind of endpoint serves.
LIST_PAGE_SIZE = 100
EXPORT_PAGE_SIZE = 1000
# How long a ticket's update can take to reach Zendesk's search index. The
# tickets_search cursor is the newest updated_at loaded, so a ticket indexed
# after a newer one would fall behind it and never load; rows newer than this
# are left for the next load.
SEARCH_INDEX_SETTLING_TIME = timedelta(minutes=15)

# Where the first load of an appended table starts when no start is given: the
# beginning of the account.
ACCOUNT_START = datetime(1970, 1, 1, tzinfo=UTC)
# Where the first load of the two per-ticket tables starts when
# ZENDESK_PER_TICKET_START is unset. A production cutover within this long of
# pausing the Airbyte connection overlaps the last tickets Airbyte read.
PER_TICKET_DEFAULT_LOOKBACK = timedelta(days=30)

TEXT = pa.string()
INT = pa.int64()
FLOAT = pa.float64()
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
    # Airbyte's columns for the streams nothing models yet (Glue, 2026-12-10),
    # its odd types included (the doubles in topics and user_fields), so that
    # its archive and these tables read as one.
    ACCOUNT_ATTRIBUTES_TABLE: _schema(
        id=TEXT,
        url=TEXT,
        name=TEXT,
        created_at=TIME,
        updated_at=TIME,
    ),
    GROUP_MEMBERSHIPS_TABLE: _schema(
        id=INT,
        url=TEXT,
        default=BOOL,
        user_id=INT,
        group_id=INT,
        created_at=TIME,
        updated_at=TIME,
    ),
    SATISFACTION_RATINGS_TABLE: _schema(
        id=INT,
        url=TEXT,
        score=TEXT,
        reason=TEXT,
        comment=TEXT,
        group_id=INT,
        reason_id=INT,
        ticket_id=INT,
        created_at=TIME,
        updated_at=TIME,
        assignee_id=INT,
        requester_id=INT,
    ),
    SIDE_CONVERSATIONS_TABLE: _schema(
        id=TEXT,
        url=TEXT,
        state=TEXT,
        subject=TEXT,
        ticket_id=INT,
        created_at=TIME,
        updated_at=TIME,
        external_ids=TEXT,
        participants=TEXTS,
        preview_text=TEXT,
        message_added_at=TIME,
        state_updated_at=TIME,
    ),
    SLA_POLICIES_TABLE: _schema(
        id=INT,
        url=TEXT,
        title=TEXT,
        filter=TEXT,
        position=INT,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
        policy_metrics=TEXTS,
    ),
    TAGS_TABLE: _schema(
        name=TEXT,
        count=INT,
    ),
    TICKET_ACTIVITIES_TABLE: _schema(
        id=INT,
        url=TEXT,
        user=TEXT,
        verb=TEXT,
        actor=TEXT,
        title=TEXT,
        object=TEXT,
        target=TEXT,
        user_id=INT,
        actor_id=INT,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
    ),
    TICKET_AUDITS_TABLE: _schema(
        id=INT,
        via=TEXT,
        events=TEXTS,
        metadata=TEXT,
        author_id=INT,
        ticket_id=INT,
        created_at=TIME,
        attachments=TEXTS,
    ),
    # _ab_updated_at is Airbyte's name for the generated_timestamp of the
    # ticket the row was read for, the table's cursor.
    TICKET_AUDITS_PER_TICKET_TABLE: _schema(
        id=INT,
        via=TEXT,
        events=TEXTS,
        metadata=TEXT,
        author_id=INT,
        ticket_id=INT,
        created_at=TIME,
        attachments=TEXTS,
        _ab_updated_at=INT,
    ),
    TICKET_EVENTS_TABLE: _schema(
        id=INT,
        via=TEXT,
        system=TEXT,
        ticket_id=INT,
        timestamp=INT,
        created_at=TEXT,
        event_type=TEXT,
        updater_id=INT,
        child_events=TEXTS,
        via_reference_id=INT,
    ),
    TICKET_FORMS_TABLE: _schema(
        id=INT,
        url=TEXT,
        name=TEXT,
        active=BOOL,
        default=BOOL,
        position=INT,
        raw_name=TEXT,
        created_at=TIME,
        updated_at=TIME,
        display_name=TEXT,
        in_all_brands=BOOL,
        agent_conditions=TEXT,
        end_user_visible=BOOL,
        raw_display_name=TEXT,
        ticket_field_ids=INTS,
        end_user_conditions=TEXT,
        restricted_brand_ids=INTS,
    ),
    TICKET_METRIC_EVENTS_TABLE: _schema(
        id=INT,
        time=TEXT,
        type=TEXT,
        metric=TEXT,
        ticket_id=INT,
        instance_id=INT,
        sla=TEXT,
        status=TEXT,
        deleted=BOOL,
        group_sla=TEXT,
    ),
    TICKET_METRICS_TABLE: _schema(
        id=INT,
        url=TEXT,
        time=TEXT,
        type=TEXT,
        metric=TEXT,
        status=TEXT,
        reopens=INT,
        replies=INT,
        solved_at=TIME,
        ticket_id=INT,
        created_at=TIME,
        updated_at=TIME,
        assigned_at=TIME,
        instance_id=INT,
        _ab_updated_at=INT,
        group_stations=INT,
        assignee_stations=INT,
        status_updated_at=TIME,
        assignee_updated_at=TIME,
        generated_timestamp=INT,
        requester_updated_at=TIME,
        initially_assigned_at=TIME,
        reply_time_in_minutes=TEXT,
        reply_time_in_seconds=TEXT,
        latest_comment_added_at=TIME,
        on_hold_time_in_minutes=TEXT,
        custom_status_updated_at=TIME,
        agent_wait_time_in_minutes=TEXT,
        requester_wait_time_in_minutes=TEXT,
        full_resolution_time_in_minutes=TEXT,
        first_resolution_time_in_minutes=TEXT,
    ),
    TICKET_SKIPS_TABLE: _schema(
        id=INT,
        reason=TEXT,
        ticket=TEXT,
        user_id=INT,
        ticket_id=INT,
        created_at=TIME,
        updated_at=TIME,
    ),
    TICKETS_SEARCH_TABLE: _schema(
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
        result_type=TEXT,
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
    ),
    TOPICS_TABLE: _schema(
        id=FLOAT,
        url=TEXT,
        name=TEXT,
        html_url=TEXT,
        position=FLOAT,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
        community_id=INT,
        manageable_by=TEXT,
        follower_count=FLOAT,
        user_segment_id=FLOAT,
    ),
    USER_FIELDS_TABLE: _schema(
        id=FLOAT,
        key=TEXT,
        tag=TEXT,
        url=TEXT,
        type=TEXT,
        title=TEXT,
        active=BOOL,
        system=BOOL,
        position=FLOAT,
        raw_title=TEXT,
        created_at=TIME,
        updated_at=TIME,
        description=TEXT,
        raw_description=TEXT,
        regexp_for_validation=TEXT,
    ),
    USER_IDENTITIES_TABLE: _schema(
        id=INT,
        type=TEXT,
        value=TEXT,
        primary=BOOL,
        user_id=INT,
        verified=BOOL,
        created_at=TIME,
        updated_at=TIME,
    ),
}

# Each table's key, where it is not ``id``.
PRIMARY_KEYS: dict[str, str] = {TAGS_TABLE: "name"}

# The tables read whole from a list endpoint on every run: the endpoint's path
# and the key its records are under.
LIST_TABLES: dict[str, tuple[str, str]] = {
    BRANDS_TABLE: ("brands", "brands"),
    GROUPS_TABLE: ("groups", "groups"),
    MACROS_TABLE: ("macros", "macros"),
    TICKET_FIELDS_TABLE: ("ticket_fields", "ticket_fields"),
    GROUP_MEMBERSHIPS_TABLE: ("group_memberships", "group_memberships"),
    TAGS_TABLE: ("tags", "tags"),
    TICKET_SKIPS_TABLE: ("skips", "skips"),
    TOPICS_TABLE: ("community/topics", "topics"),
    SATISFACTION_RATINGS_TABLE: ("satisfaction_ratings", "satisfaction_ratings"),
    ACCOUNT_ATTRIBUTES_TABLE: ("routing/attributes", "attributes"),
    SLA_POLICIES_TABLE: ("slas/policies", "sla_policies"),
    TICKET_FORMS_TABLE: ("ticket_forms", "ticket_forms"),
    USER_FIELDS_TABLE: ("user_fields", "user_fields"),
}
# The list endpoints that page by offset (next_page), as Airbyte reads them; the
# rest page by cursor.
OFFSET_PAGED = frozenset(
    {
        ACCOUNT_ATTRIBUTES_TABLE,
        SLA_POLICIES_TABLE,
        TICKET_FORMS_TABLE,
        USER_FIELDS_TABLE,
    }
)
# Satisfaction ratings stopped growing when legacy CSAT was switched off in
# 2026-04 (66,472 in Airbyte's table), so a short read is a failed one.
GUARDED_LIST_TABLES = frozenset({SATISFACTION_RATINGS_TABLE})
# The per-ticket tables: the endpoint under /tickets/{id}/ and its records' key.
PER_TICKET_TABLES: dict[str, str] = {
    TICKET_AUDITS_PER_TICKET_TABLE: "audits",
    SIDE_CONVERSATIONS_TABLE: "side_conversations",
}
# The statuses with which Zendesk refuses one ticket's records, Airbyte's
# (manifest 5.8.2): 404 for a deleted ticket's audits, 403 for a deleted
# ticket's side conversations or a ticket this client may not see, and 422 for
# a ticket type without side conversations.
PER_TICKET_SKIPPED_STATUSES: dict[str, frozenset[int]] = {
    TICKET_AUDITS_PER_TICKET_TABLE: frozenset({403, 404}),
    SIDE_CONVERSATIONS_TABLE: frozenset({403, 404, 422}),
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


def _float(value: Any) -> float:  # noqa: ANN401
    if isinstance(value, bool) or not isinstance(value, int | float):
        msg = f"expected a number, got {value!r}"
        raise TypeError(msg)
    return float(value)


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
    FLOAT: _float,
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


class NextUrlPaginator(JSONLinkPaginator):
    """Follow the next URL at ``next_url_path``, resending ``params`` it lacks.

    dlt sends a next URL as it is, and Zendesk's carries the cursor, the page or
    ``start_time`` but not necessarily the other parameters, so ``params`` go
    back on every page whose URL lacks them. Without ``include=comment_events``
    a ticket event export page holds no comment bodies, and without its
    ``include`` a sideload is missing.
    """

    def __init__(self, next_url_path: str, params: dict[str, Any]) -> None:
        super().__init__(next_url_path=next_url_path)
        self.params = params

    def update_request(self, request: Request) -> None:
        """Point the request at the next URL, keeping ``params`` on it."""
        super().update_request(request)
        sent = parse_qs(urlparse(str(request.url)).query)
        request.params = {k: v for k, v in self.params.items() if k not in sent}


class ListPaginator(NextUrlPaginator):
    """Follow ``links.next`` while ``meta.has_more`` says there is more.

    Zendesk's cursor pagination for list endpoints
    (https://developer.zendesk.com/api-reference/introduction/pagination/).
    A response without ``meta`` was not paged this way, and reading on would
    stop after its first page, so it fails the load.
    """

    def __init__(self, params: dict[str, Any]) -> None:
        super().__init__("links.next", params)

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop once ``meta.has_more`` is false."""
        super().update_state(response, data)
        body = response.json()
        if "meta" not in body:
            msg = f"{response.url} did not page by cursor (no meta in the response)"
            raise ValueError(msg)
        if not body["meta"]["has_more"]:
            self._next_reference = None


class ExportPaginator(NextUrlPaginator):
    """Follow an incremental export's next URL until ``end_of_stream``.

    The cursor exports name it ``after_url`` and the time-based exports
    ``next_page``. Both still return a next URL on the last page. A next URL
    that repeats the one before would read the same page forever (a time-based
    export whose page is all one second), so it fails the load.
    """

    def __init__(self, next_url_path: str, params: dict[str, Any]) -> None:
        super().__init__(next_url_path, params)
        self.next_key = next_url_path
        self.previous_next: str | None = None

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop at the end of the stream."""
        super().update_state(response, data)
        body = response.json()
        if body.get("end_of_stream"):
            self._next_reference = None
            return
        if body[self.next_key] == self.previous_next:
            msg = f"{response.url} gave the same next URL as the page before"
            raise ValueError(msg)
        self.previous_next = body[self.next_key]


class UntilEmptyPaginator(NextUrlPaginator):
    """Follow the next URL until a page comes back empty.

    The ticket audit list's ``before_url``, as Airbyte reads it: Zendesk returns
    one on the last page too.
    """

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        """Take the next URL, or stop at an empty page."""
        super().update_state(response, data)
        if not data:
            self._next_reference = None


def _epoch(value: datetime | str) -> int:
    """Return a time, or Zendesk's ISO 8601 text of one, in Unix seconds."""
    return int((_time(value) if isinstance(value, str) else value).timestamp())


def _resource_for(table_name: str, write_disposition: str) -> Any:  # noqa: ANN401
    """Return the ``dlt.resource`` decorator for ``table_name``."""
    return dlt.resource(
        name=table_name,
        primary_key=PRIMARY_KEYS.get(table_name, "id"),
        write_disposition=write_disposition,
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )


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
def zendesk_source(  # noqa: C901, PLR0913, PLR0915
    api_url: str = ZENDESK_API_URL,
    tickets_start: datetime = ACCOUNT_START,
    comments_start: datetime = ACCOUNT_START,
    per_ticket_start: datetime | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
    access_token_url: str | None = None,
) -> Generator[Any]:
    """Load every Zendesk Support table, and each brand's Help Center.

    Args:
        api_url: The account's Zendesk URL.
        tickets_start: Where the first tickets and ticket metrics loads start.
            Later loads start from the newest ticket already loaded.
        comments_start: Where the first comments load starts. Later loads start
            from the newest comment already loaded.
        per_ticket_start: Where the first loads of the per-ticket tables start.
            Later loads start from the newest ticket the last one read.
            Defaults to ``PER_TICKET_DEFAULT_LOOKBACK`` before the source is
            built.
        client_id: OAuth client ID (else ZENDESK_CLIENT_ID). Local profiles only.
        client_secret: OAuth client secret (else ZENDESK_CLIENT_SECRET). Local
            profiles only.
        access_token_url: The token endpoint (else ZENDESK_ACCESS_TOKEN_URL).
            Local profiles only.
    """
    tickets_initial = int(tickets_start.timestamp())
    comments_initial = int(comments_start.timestamp())
    events_initial = _epoch(ACCOUNT_START)
    metric_events_initial = ACCOUNT_START.strftime(ZENDESK_TIME_FORMAT)
    per_ticket_initial = int(
        (
            per_ticket_start or datetime.now(tz=UTC) - PER_TICKET_DEFAULT_LOOKBACK
        ).timestamp()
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

    def _pages(
        path: str,
        data_selector: str,
        base_url: str = api_url,
        *,
        offset: bool = False,
        **params: Any,
    ) -> Iterator[PageData[dict[str, Any]]]:
        paginator: NextUrlPaginator
        if offset:
            params.setdefault("per_page", LIST_PAGE_SIZE)
            paginator = NextUrlPaginator("next_page", params)
        else:
            params.setdefault("page[size]", LIST_PAGE_SIZE)
            paginator = ListPaginator(params)
        return _client(base_url).paginate(
            path, params=params, paginator=paginator, data_selector=data_selector
        )

    def _help_center_brands() -> list[tuple[int, str]]:
        # Read once for the three Help Center tables.
        if not help_center_brands:
            help_center_brands.extend(
                (brand["id"], brand_url(api_url, brand["subdomain"]))
                for page in _pages("brands", "brands")
                for brand in page
                if brand.get("has_help_center")
                and brand.get("help_center_state") == "enabled"
            )
        return help_center_brands

    def _export(
        path: str, data_selector: str, next_url_path: str, **params: Any
    ) -> Iterator[PageData[dict[str, Any]]]:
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

    def _time_export(
        path: str, data_selector: str, start: int, **params: Any
    ) -> Iterator[list[dict[str, Any]]]:
        # A time-based export starts each page at the last time of the one
        # before, so the records of that second come twice; each is kept once.
        # Only the page before can hold them (ExportPaginator fails a page that
        # is all one second), so only its ids are kept.
        previous: set[int] = set()
        for page in _export(
            path, data_selector, "next_page", start_time=start, **params
        ):
            records = [record for record in page if record["id"] not in previous]
            previous = {record["id"] for record in page}
            if records:
                yield records

    def _list_resource(table_name: str) -> Any:  # noqa: ANN401
        # The small tables are not behind the replace guard: one ordinary
        # delete in a table of a few rows drops it below its floor and would
        # fail every resource's load until someone reset its state.
        path, data_selector = LIST_TABLES[table_name]

        @_resource_for(table_name, "replace")
        def resource() -> Iterator[pa.Table]:
            count = 0
            for page in _pages(path, data_selector, offset=table_name in OFFSET_PAGED):
                count += len(page)
                yield to_arrow(table_name, page)
            if table_name in GUARDED_LIST_TABLES:
                config.guard_against_replace_truncation(table_name, count)

        return resource

    def _help_center_resource(table_name: str, name: str) -> Any:  # noqa: ANN401
        # Small, like the list tables above, so not behind the replace guard.
        # A brand whose Help Center the token cannot read fails the load with
        # its HTTP error rather than loading no rows for it.
        @_resource_for(table_name, "replace")
        def resource() -> Iterator[pa.Table]:
            for brand_id, base_url in _help_center_brands():
                for page in _pages(f"help_center/{name}", name, base_url):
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

    @_resource_for(TICKET_COMMENTS_TABLE, "append")
    def ticket_comments(
        timestamp: dlt.sources.incremental[int] = dlt.sources.incremental(  # noqa: B008
            "timestamp", initial_value=comments_initial
        ),
    ) -> Iterator[pa.Table]:
        start = int(timestamp.start_value)
        logger.info("Fetching Zendesk ticket comments since %s", start)
        for events in _time_export(
            "incremental/ticket_events",
            "ticket_events",
            start,
            include="comment_events",
        ):
            if comments := comments_from_events(events):
                yield to_arrow(TICKET_COMMENTS_TABLE, comments)

    @_resource_for(TICKET_EVENTS_TABLE, "append")
    def ticket_events(
        timestamp: dlt.sources.incremental[int] = dlt.sources.incremental(  # noqa: B008
            "timestamp", initial_value=events_initial
        ),
    ) -> Iterator[pa.Table]:
        # The same export as the comments, without their bodies, as Airbyte
        # reads it.
        start = int(timestamp.start_value)
        for events in _time_export("incremental/ticket_events", "ticket_events", start):
            yield to_arrow(TICKET_EVENTS_TABLE, events)

    @_resource_for(TICKET_METRIC_EVENTS_TABLE, "append")
    def ticket_metric_events(
        time: dlt.sources.incremental[str] = dlt.sources.incremental(  # noqa: B008
            "time", initial_value=metric_events_initial
        ),
    ) -> Iterator[pa.Table]:
        # time is Zendesk's ISO 8601 text, which sorts as the time does.
        start = _epoch(time.start_value)
        for events in _time_export(
            "incremental/ticket_metric_events", "ticket_metric_events", start
        ):
            yield to_arrow(TICKET_METRIC_EVENTS_TABLE, events)

    @_resource_for(USER_IDENTITIES_TABLE, "append")
    def user_identities(
        updated_at: dlt.sources.incremental[datetime] = dlt.sources.incremental(  # noqa: B008
            "updated_at", initial_value=ACCOUNT_START
        ),
    ) -> Iterator[pa.Table]:
        # The users export's identities sideload, from the newest identity
        # loaded: the export compares start_time with each user's updated_at,
        # which a change to one of its identities moves.
        for page in _export(
            "incremental/users/cursor",
            "identities",
            "after_url",
            start_time=_epoch(updated_at.start_value),
            include="identities",
        ):
            if page:
                yield to_arrow(USER_IDENTITIES_TABLE, page)

    @_resource_for(TICKET_METRICS_TABLE, "append")
    def ticket_metrics(
        ab_updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(  # noqa: B008
            "_ab_updated_at", initial_value=tickets_initial
        ),
    ) -> Iterator[pa.Table]:
        # Each changed ticket's metric set, sideloaded on the ticket export,
        # with the ticket's generated_timestamp as the cursor Airbyte names
        # _ab_updated_at. Airbyte asks each ticket's own metrics endpoint, one
        # request a ticket; the sideload is the same record, archived tickets
        # included.
        start = int(ab_updated_at.start_value)
        for page in _export(
            "incremental/tickets/cursor",
            "metric_sets",
            "after_url",
            start_time=start,
            include="metric_sets",
        ):
            generated = {
                ticket["id"]: ticket["generated_timestamp"]
                for ticket in page.response.json()["tickets"]
            }
            rows = [
                {**metric_set, "_ab_updated_at": generated[metric_set["ticket_id"]]}
                for metric_set in page
            ]
            if rows:
                yield to_arrow(TICKET_METRICS_TABLE, rows)

    @_resource_for(TICKET_AUDITS_TABLE, "append")
    def ticket_audits(
        created_at: dlt.sources.incremental[datetime] = dlt.sources.incremental(  # noqa: B008
            "created_at", initial_value=ACCOUNT_START
        ),
    ) -> Iterator[pa.Table]:
        # Newest first, as Airbyte reads them, so the read stops at the first
        # page reaching back past the newest audit already loaded. The list
        # leaves out archived tickets.
        start = _epoch(created_at.start_value)
        params = {
            "limit": EXPORT_PAGE_SIZE,
            "sort_by": "created_at",
            "sort_order": "desc",
        }
        for page in _client().paginate(
            "ticket_audits",
            params=params,
            paginator=UntilEmptyPaginator("before_url", params),
            data_selector="audits",
        ):
            if not page:
                break
            yield to_arrow(TICKET_AUDITS_TABLE, page)
            if _epoch(page[-1]["created_at"]) < start:
                break

    @_resource_for(TICKET_ACTIVITIES_TABLE, "append")
    def ticket_activities(
        updated_at: dlt.sources.incremental[datetime] = dlt.sources.incremental(  # noqa: B008
            "updated_at", initial_value=ACCOUNT_START
        ),
    ) -> Iterator[pa.Table]:
        # Zendesk keeps 30 days of activities, so each run reads them all and
        # appends the ones newer than the last load.
        for page in _pages("activities", "activities"):
            if page:
                yield to_arrow(TICKET_ACTIVITIES_TABLE, page)

    @_resource_for(TICKETS_SEARCH_TABLE, "append")
    def tickets_search(
        updated_at: dlt.sources.incremental[datetime] = dlt.sources.incremental(  # noqa: B008
            "updated_at", initial_value=ACCOUNT_START
        ),
    ) -> Iterator[pa.Table]:
        since = datetime.fromtimestamp(_epoch(updated_at.start_value), UTC)
        params: dict[str, Any] = {
            "page[size]": EXPORT_PAGE_SIZE,
            "query": f"updated_at>={since.strftime(ZENDESK_TIME_FORMAT)}",
            "filter[type]": "ticket",
        }
        settled_before = datetime.now(UTC) - SEARCH_INDEX_SETTLING_TIME
        for page in _pages("search/export", "results", **params):
            settled = [
                ticket
                for ticket in page
                if _time(ticket["updated_at"]) < settled_before
            ]
            if settled:
                yield to_arrow(TICKETS_SEARCH_TABLE, settled)

    def _ticket_records(
        ticket_id: int, name: str, skipped_statuses: frozenset[int]
    ) -> list[dict[str, Any]]:
        # Zendesk refuses some tickets' records while the rest read fine: a
        # ticket deleted since the export listed it, or side conversations
        # gated by plan, brand or group. Airbyte skips those tickets too.
        try:
            return [
                record
                for page in _pages(f"tickets/{ticket_id}/{name}", name, offset=True)
                for record in page
            ]
        except HTTPError as error:
            if error.response is None or (
                error.response.status_code not in skipped_statuses
            ):
                raise
            logger.warning(
                "Skipping the %s of Zendesk ticket %s: %s",
                name,
                ticket_id,
                error.response.status_code,
            )
            return []

    def _per_ticket_resource(table_name: str, name: str) -> Any:  # noqa: ANN401
        # The endpoints take no start time, so the cursor is the
        # generated_timestamp of the newest ticket the last load read, kept in
        # the resource's state; a side conversation has no column to carry it.
        # A ticket changed again is read again, so its records are appended
        # again, as each read is a ticket's records as they are now. The export
        # serves the tickets of the start second again, so the ids of the
        # tickets read at the newest second are kept too, and skipped.
        skipped_statuses = PER_TICKET_SKIPPED_STATUSES[table_name]

        @_resource_for(table_name, "append")
        def resource() -> Iterator[pa.Table]:
            state = dlt.current.resource_state()
            start = state.get("generated_timestamp", per_ticket_initial)
            already_read = set(state.get("ticket_ids", []))
            newest, newest_ids = start, set(already_read)
            for tickets_page in _export(
                "incremental/tickets/cursor", "tickets", "after_url", start_time=start
            ):
                rows: list[dict[str, Any]] = []
                for ticket in tickets_page:
                    stamp = ticket["generated_timestamp"]
                    if stamp == start and ticket["id"] in already_read:
                        continue
                    if stamp > newest:
                        newest, newest_ids = stamp, set()
                    if stamp == newest:
                        newest_ids.add(ticket["id"])
                    if ticket["status"] == "deleted":
                        continue
                    rows.extend(
                        {
                            **record,
                            "ticket_id": ticket["id"],
                            "_ab_updated_at": stamp,
                        }
                        for record in _ticket_records(
                            ticket["id"], name, skipped_statuses
                        )
                    )
                if rows:
                    yield to_arrow(table_name, rows)
            state["generated_timestamp"] = newest
            state["ticket_ids"] = sorted(newest_ids)

        return resource

    for table_name in LIST_TABLES:
        yield _list_resource(table_name)
    yield organizations
    yield users
    yield user_identities
    yield tickets
    yield ticket_metrics
    yield ticket_comments
    yield ticket_events
    yield ticket_metric_events
    yield ticket_audits
    yield ticket_activities
    yield tickets_search
    for table_name, name in PER_TICKET_TABLES.items():
        yield _per_ticket_resource(table_name, name)
    for table_name, name in HELP_CENTER_TABLES.items():
        yield _help_center_resource(table_name, name)


zendesk_pipeline = config.pipeline_for("zendesk")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source with the account URL and start points from the env.

    ZENDESK_API_URL overrides the account URL. ZENDESK_TICKETS_START,
    ZENDESK_COMMENTS_START and ZENDESK_PER_TICKET_START (ISO 8601 with an
    offset) set where the first tickets, comments and per-ticket loads start.
    """
    return config.with_nullable_load_id(
        zendesk_source(
            api_url=os.getenv("ZENDESK_API_URL", ZENDESK_API_URL),
            tickets_start=config.start_from_env("ZENDESK_TICKETS_START")
            or ACCOUNT_START,
            comments_start=config.start_from_env("ZENDESK_COMMENTS_START")
            or ACCOUNT_START,
            per_ticket_start=config.start_from_env("ZENDESK_PER_TICKET_START"),
        )
    )
