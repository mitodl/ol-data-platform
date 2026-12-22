"""HubSpot CRM and forms ingestion via dlt, one load per HubSpot portal.

Replaces the two Airbyte connections "HubSpot MITx Online → S3 Data Lake" and
"HubSpot xPro → S3 Data Lake" (inventory units mitxonline/hubspot and
xpro/hubspot). Their newest rows were extracted on 2025-04-10 and 2025-04-15,
and no dbt model reads their tables, so the dlt tables get names of their own
(``raw__<deployment>__hubspot__api__*``) and the Airbyte tables that hold rows
stay frozen as the archive (retired.yml).

The deployments are separate portals: MITx Online's is ``PORTAL_IDS["mitxonline"]``
and xPRO's is ``PORTAL_IDS["xpro"]``, which MIT Learn's production site also
uses. Each load first checks that its token belongs to the portal it names.

Data flow, for each deployment:
    CRM objects (``CRM_OBJECTS``)   -> raw__<deployment>__hubspot__api__<object>
    deal associations              -> raw__<deployment>__hubspot__api__deal_associations
    owners                         -> raw__<deployment>__hubspot__api__owners
    deal and ticket pipelines      -> raw__<deployment>__hubspot__api__pipelines
    CRM property definitions       -> raw__<deployment>__hubspot__api__properties
    marketing forms                -> raw__<deployment>__hubspot__api__forms
    form submissions               -> raw__<deployment>__hubspot__api__form_submissions

CRM objects append the records modified in a window, read through the search
API and keyed on ``hs_object_id`` so a window of any size is read exactly (the
search API stops at 10,000 results per query, so the source never pages past
the first page; it re-queries above the last id instead). The search reads ids
only, because HubSpot refuses a search body over 3,000 characters and a
portal's property names alone pass that; each page's records are then read by
id through the batch read API, with their properties. A window ends
``SEARCH_SETTLE`` before the load starts, because the search index trails
writes. HubSpot gives no bound on that lag, so the next window starts
``REREAD_OVERLAP`` before the last one ended, and a record indexed late is read
by the load after. The first load has no window at all, so it reads every
record, including one whose last-modified property is empty. Each record keeps
its non-sensitive properties as one JSON column, since a portal has hundreds of
them and adds more without notice, and leaves out the ones with no value. Rows
repeat across loads, and staging takes the latest row per ``id``. The search API
does not return archived (deleted) records, so a delete never reaches raw.

Deal associations have a row per deal, associated record and association type,
because HubSpot returns every type that links two records: its own
(``association_category`` HUBSPOT_DEFINED, usually with no label) and any the
portal defines.

Form submissions append the submissions made since the previous load, per form,
with the same settle window and overlap, so staging dedups them too. The other
tables are small and are replaced on every load, behind
``config.guard_against_replace_truncation``.

Credentials are resolved at run time. The qa and production profiles read the
portal's private app token from Vault (``HUBSPOT_VAULT_MOUNT``/
``HUBSPOT_VAULT_PATH``, key ``<deployment>_private_app_token``); any other
profile reads HUBSPOT_PRIVATE_APP_TOKEN. The private app needs read access to
everything below: ``crm.objects.<object>.read`` for each object in
``CRM_OBJECTS`` (HubSpot's older names for products and tickets are
``e-commerce`` and ``tickets``), ``crm.schemas.<object>.read`` for contacts,
companies, deals and line items (the only objects that have one),
``crm.objects.owners.read``, ``sales-email-read`` (email engagement content)
and ``forms``.

Run standalone:
    DLT_PROFILE=dev HUBSPOT_PRIVATE_APP_TOKEN=... \
        python -m ol_dlt.sources.hubspot mitxonline
"""

import logging
from collections.abc import Generator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import dlt
from dlt.sources.helpers.requests import Response
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

from ol_dlt import config

logger = logging.getLogger(__name__)

HUBSPOT_API_URL = "https://api.hubapi.com"
# HubSpot dates its API versions (one each March and September) and stops
# supporting each 18 months after its release, so 2026-09 lasts until about
# March 2028: https://developers.hubspot.com/docs/developer-tooling/platform/versioning
HUBSPOT_API_VERSION = "2026-09"
# Forms have no 2026-09 endpoints. 2027-03 is the first version to list them,
# and these two go unsupported in September 2027.
FORMS_PATH = "marketing/v3/forms"
FORM_SUBMISSIONS_PATH = "form-integrations/v1/submissions/forms"

# Written by ol-infrastructure's dagster stack, production only, from the SOPS
# file src/bridge/secrets/ol_data/hubspot.production.yaml. The dagster policy
# grants secret-data/pipelines/*.
HUBSPOT_VAULT_MOUNT = "secret-data"
HUBSPOT_VAULT_PATH = "pipelines/hubspot"

# The production portal behind each deployment. Not secret: it is in the
# js.hs-scripts.com URL each site loads.
PORTAL_IDS = {"mitxonline": 20596155, "xpro": 4994459}

# CRM object type -> the property holding its last-modified time.
CRM_OBJECTS = {
    "contacts": "lastmodifieddate",
    "companies": "hs_lastmodifieddate",
    "deals": "hs_lastmodifieddate",
    "line_items": "hs_lastmodifieddate",
    "products": "hs_lastmodifieddate",
    "tickets": "hs_lastmodifieddate",
    "calls": "hs_lastmodifieddate",
    "emails": "hs_lastmodifieddate",
    "meetings": "hs_lastmodifieddate",
    "notes": "hs_lastmodifieddate",
    "tasks": "hs_lastmodifieddate",
}
DEAL_ASSOCIATION_TYPES = ("contacts", "companies", "line_items")
PIPELINE_OBJECTS = ("deals", "tickets")

# The largest page each endpoint serves.
SEARCH_PAGE_SIZE = 200
BATCH_READ_SIZE = 100
ASSOCIATIONS_BATCH_READ_SIZE = 1000
LIST_PAGE_SIZE = 100
FORM_SUBMISSIONS_PAGE_SIZE = 50

# How far behind writes the search index may run. A window ends this long
# before the load starts.
SEARCH_SETTLE = timedelta(minutes=10)
FORM_SUBMISSIONS_SETTLE = timedelta(minutes=10)
# How far before the last window's end the next one starts.
REREAD_OVERLAP = timedelta(hours=1)


def table_name(deployment: str, name: str) -> str:
    """Return the raw table a deployment's ``name`` loads into."""
    return f"raw__{deployment}__hubspot__api__{name}"


def _token(deployment: str, token: str | None) -> str:
    return config.deployed_or_local_secret(
        token,
        "HUBSPOT_PRIVATE_APP_TOKEN",
        vault_mount=HUBSPOT_VAULT_MOUNT,
        vault_path=HUBSPOT_VAULT_PATH,
        vault_key=f"{deployment}_private_app_token",
    )


def _ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def _ms_duration(duration: timedelta) -> int:
    return int(duration.total_seconds() * 1000)


def _check_portal(client: RESTClient, deployment: str) -> None:
    response = client.get(f"account-info/{HUBSPOT_API_VERSION}/details")
    response.raise_for_status()
    portal_id = response.json()["portalId"]
    if portal_id != PORTAL_IDS[deployment]:
        msg = (
            f"The HubSpot token for {deployment} belongs to portal {portal_id}, "
            f"not {deployment}'s portal {PORTAL_IDS[deployment]}"
        )
        raise ValueError(msg)


def _list(client: RESTClient, path: str, **params: Any) -> Iterator[dict[str, Any]]:
    for page in client.paginate(
        path,
        params={"limit": LIST_PAGE_SIZE, **params},
        paginator=JSONResponseCursorPaginator(
            cursor_path="paging.next.after", cursor_param="after"
        ),
        data_selector="results",
    ):
        yield from page


def _property_definitions(client: RESTClient, object_type: str) -> list[dict[str, Any]]:
    # A sensitive property needs its own scope, and has no place in raw.
    response = client.get(
        f"crm/properties/{HUBSPOT_API_VERSION}/{object_type}",
        params={"dataSensitivity": "non_sensitive"},
    )
    response.raise_for_status()
    return response.json()["results"]


def _batch_results(response: Response) -> list[dict[str, Any]]:
    """Return a batch read's results, raising on any error but a missing record.

    HubSpot answers 207 when part of a batch fails, which ``raise_for_status``
    lets through. OBJECT_NOT_FOUND is the category of a record deleted since it
    was listed and, in the associations API, of a record that has none (its
    subCategory is crm.associations.NO_ASSOCIATIONS_FOUND). HubSpot's reference
    documents neither.
    """
    response.raise_for_status()
    body = response.json()
    errors = body.get("errors") or []
    refused = [e for e in errors if e.get("category") != "OBJECT_NOT_FOUND"]
    if refused or (body.get("numErrors") and not errors):
        # The category only: a message can quote the records it is about.
        categories = sorted({str(e.get("category")) for e in refused})
        msg = (
            f"HubSpot batch read {response.url} failed for part of the batch: "
            f"{body.get('numErrors', len(refused))} errors, categories {categories}"
        )
        raise ValueError(msg)
    return body["results"]


def _search_modified(  # noqa: PLR0913
    client: RESTClient,
    object_type: str,
    modified_property: str,
    properties: list[str],
    start_ms: int | None,
    end_ms: int,
) -> Iterator[list[dict[str, Any]]]:
    """Yield pages of the records modified in ``[start_ms, end_ms)``, by id.

    With no ``start_ms`` (a first load), yield every record. A record deleted
    between the search and its batch read is left out.
    """
    window = (
        []
        if start_ms is None
        else [
            {
                "propertyName": modified_property,
                "operator": "GTE",
                "value": str(start_ms),
            },
            {"propertyName": modified_property, "operator": "LT", "value": str(end_ms)},
        ]
    )
    last_id = 0
    while True:
        response = client.post(
            f"crm/objects/{HUBSPOT_API_VERSION}/{object_type}/search",
            json={
                "filterGroups": [
                    {
                        "filters": [
                            {
                                "propertyName": "hs_object_id",
                                "operator": "GT",
                                "value": str(last_id),
                            },
                            *window,
                        ]
                    }
                ],
                "sorts": [{"propertyName": "hs_object_id", "direction": "ASCENDING"}],
                "properties": ["hs_object_id"],
                "limit": SEARCH_PAGE_SIZE,
            },
        )
        response.raise_for_status()
        ids = [result["id"] for result in response.json()["results"]]
        if not ids:
            return
        yield sorted(
            (
                record
                for start in range(0, len(ids), BATCH_READ_SIZE)
                for record in _batch_read(
                    client,
                    object_type,
                    ids[start : start + BATCH_READ_SIZE],
                    properties,
                )
            ),
            key=lambda record: int(record["id"]),
        )
        last_id = int(ids[-1])


def _batch_read(
    client: RESTClient, object_type: str, ids: list[str], properties: list[str]
) -> list[dict[str, Any]]:
    response = client.post(
        f"crm/objects/{HUBSPOT_API_VERSION}/{object_type}/batch/read",
        json={
            "properties": properties,
            "propertiesWithHistory": [],
            "inputs": [{"id": i} for i in ids],
        },
    )
    # HubSpot returns every requested property, set or not, and dlt's Iceberg
    # writer holds a table's whole load in memory. A median xPRO contact had 85
    # of 660 properties set in December 2026, with a properties JSON of 23.7 KB
    # (4.4 KB without the nulls), and its first contacts load was killed at a
    # 16 GiB limit. An absent key reads as null in staging, as a null one does.
    return [
        {
            **record,
            "properties": {
                name: value
                for name, value in record["properties"].items()
                if value is not None
            },
        }
        for record in _batch_results(response)
    ]


def _deal_associations(client: RESTClient) -> list[dict[str, Any]]:
    deal_ids = [
        deal["id"]
        for deal in _list(
            client,
            f"crm/objects/{HUBSPOT_API_VERSION}/deals",
            properties="hs_object_id",
        )
    ]
    return [
        row
        for to_type in DEAL_ASSOCIATION_TYPES
        for start in range(0, len(deal_ids), ASSOCIATIONS_BATCH_READ_SIZE)
        for row in _associations(
            client, to_type, deal_ids[start : start + ASSOCIATIONS_BATCH_READ_SIZE]
        )
    ]


def _associations(
    client: RESTClient, to_type: str, deal_ids: list[str]
) -> Iterator[dict[str, Any]]:
    inputs = [{"id": deal_id} for deal_id in deal_ids]
    while inputs:
        response = client.post(
            f"crm/associations/{HUBSPOT_API_VERSION}/deals/{to_type}/batch/read",
            json={"inputs": inputs},
        )
        # Each deal pages separately, so the next request asks only for the
        # deals that have more.
        inputs = []
        for result in _batch_results(response):
            deal_id = result["from"]["id"]
            for associated in result["to"]:
                for association in associated["associationTypes"]:
                    yield {
                        "deal_id": deal_id,
                        "to_object_type": to_type,
                        "to_object_id": str(associated["toObjectId"]),
                        "association_category": association["category"],
                        "association_type_id": association["typeId"],
                        "association_label": association.get("label"),
                    }
            if after := result.get("paging", {}).get("next", {}).get("after"):
                inputs.append({"id": deal_id, "after": after})


@dlt.source(name="hubspot_ingest", max_table_nesting=0)
def hubspot_source(deployment: str, token: str | None = None) -> Generator[Any]:
    """Load one HubSpot portal's CRM objects, reference data and form submissions.

    Nested values (a record's ``properties``, a pipeline's ``stages``) are
    loaded as JSON rather than split into child tables.

    Args:
        deployment: The deployment whose portal to load, a key of
            ``PORTAL_IDS``.
        token: The portal's private app token (else
            HUBSPOT_PRIVATE_APP_TOKEN). Local profiles only.
    """
    if deployment not in PORTAL_IDS:
        msg = f"No HubSpot portal for {deployment!r}; expected one of {PORTAL_IDS}"
        raise ValueError(msg)
    client: RESTClient | None = None

    def _client() -> RESTClient:
        nonlocal client
        if client is None:
            # Kept only once checked, so a resource read after a refusal checks
            # again rather than loading the wrong portal.
            candidate = RESTClient(
                base_url=HUBSPOT_API_URL,
                auth=BearerTokenAuth(_token(deployment, token)),
            )
            _check_portal(candidate, deployment)
            client = candidate
        return client

    def _crm_object(object_type: str, modified_property: str) -> Any:  # noqa: ANN401
        @dlt.resource(
            name=table_name(deployment, object_type),
            primary_key="id",
            write_disposition="append",
            columns={"id": {"data_type": "text", "nullable": False}},
            table_format=config.active_table_format(),
            schema_contract=config.JSON_API_SCHEMA_CONTRACT,
        )
        def records() -> Iterator[list[dict[str, Any]]]:
            state = dlt.current.resource_state()
            last_end_ms = state.get("modified_before_ms")
            start_ms = (
                None
                if last_end_ms is None
                else last_end_ms - _ms_duration(REREAD_OVERLAP)
            )
            end_ms = _ms(datetime.now(tz=UTC) - SEARCH_SETTLE)
            properties = [
                definition["name"]
                for definition in _property_definitions(_client(), object_type)
            ]
            logger.info(
                "Fetching HubSpot %s %s modified from %s to %s",
                deployment,
                object_type,
                start_ms,
                end_ms,
            )
            yield from _search_modified(
                _client(), object_type, modified_property, properties, start_ms, end_ms
            )
            state["modified_before_ms"] = end_ms

        return records

    @dlt.resource(
        name=table_name(deployment, "deal_associations"),
        write_disposition="replace",
        columns={"association_label": {"data_type": "text"}},
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def deal_associations() -> Iterator[list[dict[str, Any]]]:
        name = table_name(deployment, "deal_associations")
        rows = _deal_associations(_client())
        config.guard_against_replace_truncation(name, len(rows))
        yield rows

    @dlt.resource(
        name=table_name(deployment, "owners"),
        primary_key="id",
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def owners() -> Iterator[list[dict[str, Any]]]:
        rows = list(_list(_client(), f"crm/owners/{HUBSPOT_API_VERSION}"))
        config.guard_against_replace_truncation(
            table_name(deployment, "owners"), len(rows)
        )
        yield rows

    @dlt.resource(
        name=table_name(deployment, "pipelines"),
        primary_key=("object_type", "id"),
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def pipelines() -> Iterator[list[dict[str, Any]]]:
        rows: list[dict[str, Any]] = []
        for object_type in PIPELINE_OBJECTS:
            response = _client().get(
                f"crm/pipelines/{HUBSPOT_API_VERSION}/{object_type}"
            )
            response.raise_for_status()
            rows.extend(
                {**pipeline, "object_type": object_type}
                for pipeline in response.json()["results"]
            )
        config.guard_against_replace_truncation(
            table_name(deployment, "pipelines"), len(rows)
        )
        yield rows

    @dlt.resource(
        name=table_name(deployment, "properties"),
        primary_key=("object_type", "name"),
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def property_definitions() -> Iterator[list[dict[str, Any]]]:
        rows = [
            {**definition, "object_type": object_type}
            for object_type in CRM_OBJECTS
            for definition in _property_definitions(_client(), object_type)
        ]
        config.guard_against_replace_truncation(
            table_name(deployment, "properties"), len(rows)
        )
        yield rows

    @dlt.resource(
        name=table_name(deployment, "forms"),
        primary_key="id",
        write_disposition="replace",
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def forms() -> Iterator[list[dict[str, Any]]]:
        rows = list(_list(_client(), FORMS_PATH))
        config.guard_against_replace_truncation(
            table_name(deployment, "forms"), len(rows)
        )
        yield rows

    @dlt.resource(
        name=table_name(deployment, "form_submissions"),
        write_disposition="append",
        columns={
            "form_id": {"data_type": "text", "nullable": False},
            "submitted_at": {"data_type": "bigint", "nullable": False},
        },
        table_format=config.active_table_format(),
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def form_submissions() -> Iterator[list[dict[str, Any]]]:
        # Per form, where the last load's window ended. Submissions come newest
        # first, so each form is read until it is past the overlap before that.
        loaded = dlt.current.resource_state().setdefault("submitted_before_ms", {})
        end_ms = _ms(datetime.now(tz=UTC) - FORM_SUBMISSIONS_SETTLE)
        for form in _list(_client(), FORMS_PATH):
            form_id = form["id"]
            start_ms = (
                None
                if form_id not in loaded
                else loaded[form_id] - _ms_duration(REREAD_OVERLAP)
            )
            for page in _client().paginate(
                f"{FORM_SUBMISSIONS_PATH}/{form_id}",
                params={"limit": FORM_SUBMISSIONS_PAGE_SIZE},
                paginator=JSONResponseCursorPaginator(
                    cursor_path="paging.next.after", cursor_param="after"
                ),
                data_selector="results",
            ):
                rows = [
                    {**submission, "form_id": form_id}
                    for submission in page
                    if submission["submittedAt"] < end_ms
                    and (start_ms is None or submission["submittedAt"] >= start_ms)
                ]
                if rows:
                    yield rows
                if start_ms is not None and page and page[-1]["submittedAt"] < start_ms:
                    break
            loaded[form_id] = end_ms

    for object_type, modified_property in CRM_OBJECTS.items():
        yield _crm_object(object_type, modified_property)
    yield deal_associations
    yield owners
    yield pipelines
    yield property_definitions
    yield forms
    yield form_submissions


HUBSPOT_PIPELINES = {
    deployment: config.pipeline_for("hubspot", pipeline_name=f"hubspot_{deployment}")
    for deployment in PORTAL_IDS
}


def build_source(deployment: str) -> Any:  # noqa: ANN401
    """Instantiate the source for ``deployment``'s portal."""
    return config.with_nullable_load_id(hubspot_source(deployment))
