"""Unit + materialization tests for the HubSpot source, against a fake API."""

import json
import runpy
import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from ol_dlt import config, vault
from ol_dlt.sources import hubspot

TOKEN = "pat-test"  # pragma: allowlist secret
DEPLOYMENT = "mitxonline"
NOW_MS = int(datetime.now(tz=UTC).timestamp() * 1000)
HOUR_MS = 3_600_000
SEARCH_BODY_LIMIT = 3000


def _ms_ago(hours: float) -> int:
    return NOW_MS - int(hours * HOUR_MS)


class FakeHubSpot:
    """Serves the HubSpot endpoints the source reads, paging as HubSpot does.

    Search answers one page of the records matching every filter, sorted by
    id. Lists page with ``paging.next.after``. Form submissions come newest
    first.
    """

    def __init__(self) -> None:
        self.portal_id = hubspot.PORTAL_IDS[DEPLOYMENT]
        self.objects: dict[str, list[dict[str, Any]]] = {
            "contacts": [
                {"id": str(n), "modified": _ms_ago(48 - n)} for n in range(1, 8)
            ],
        }
        self.deals = [{"id": "900"}, {"id": "901"}, {"id": "902"}]
        default = {"category": "HUBSPOT_DEFINED", "typeId": 3, "label": None}
        labelled = {"category": "USER_DEFINED", "typeId": 28, "label": "Buyer"}
        # (to object type, deal id) -> its associations, one per page.
        self.associations: dict[tuple[str, str], list[dict[str, Any]]] = {
            ("contacts", "900"): [
                {"toObjectId": 1, "associationTypes": [default, labelled]},
                {"toObjectId": 2, "associationTypes": [default]},
            ],
            ("line_items", "900"): [
                {
                    "toObjectId": 70,
                    "associationTypes": [{**default, "typeId": 19}],
                }
            ],
        }
        # The category of the error a batch read reports beside its results.
        self.batch_error: str | None = None
        # Ids deleted since the search listed them.
        self.deleted: set[str] = set()
        # Properties every record leaves unset, which HubSpot returns as null.
        # Values every record has for a property, e.g. None for one never set.
        self.property_values: dict[str, Any] = {}
        self.property_definitions: list[dict[str, Any]] = [
            {"name": "email", "dataSensitivity": "non_sensitive"},
            {"name": "lastmodifieddate", "dataSensitivity": "non_sensitive"},
            {"name": "hs_ssn", "dataSensitivity": "highly_sensitive"},
        ]
        self.forms = [{"id": "form-a", "name": "Contact us"}]
        self.submissions: dict[str, list[dict[str, Any]]] = {
            "form-a": [
                {"submittedAt": _ms_ago(h), "values": [{"name": "email"}]}
                for h in (30, 20, 10, 5)
            ]
        }
        self.requests: list[requests.PreparedRequest] = []

    def send(self, request: requests.PreparedRequest) -> requests.Response:
        self.requests.append(request)
        url = urlparse(str(request.url))
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        path = url.path.strip("/")
        body = self._route(path, params, request)
        response = requests.Response()
        response.status_code = 207 if body.get("errors") else 200
        response._content = json.dumps(body).encode()  # noqa: SLF001
        response.headers["Content-Type"] = "application/json"
        response.url = str(request.url)
        response.request = request
        return response

    def _route(  # noqa: PLR0911
        self, path: str, params: dict[str, str], request: requests.PreparedRequest
    ) -> dict[str, Any]:
        if path == "account-info/2026-09/details":
            return {"portalId": self.portal_id}
        if path.startswith("crm/properties/2026-09/"):
            return {
                "results": [
                    d
                    for d in self.property_definitions
                    if d.get("dataSensitivity", "non_sensitive")
                    == params["dataSensitivity"]
                ]
            }
        if path.startswith("crm/associations/2026-09/deals/"):
            to_type = path.split("/")[4]
            return self._read_associations(to_type, json.loads(request.body or b"{}"))
        if path.endswith("/search"):
            # HubSpot answers a longer search body with a 400.
            assert len(request.body or b"") <= SEARCH_BODY_LIMIT
            object_type = path.split("/")[3]
            assert path == f"crm/objects/2026-09/{object_type}/search"
            return self._search(object_type, json.loads(request.body or b"{}"))
        if path.startswith("crm/objects/2026-09/") and path.endswith("/batch/read"):
            return self._batch_read(json.loads(request.body or b"{}"))
        if path == "crm/objects/2026-09/deals":
            return self._page(self.deals, params)
        if path == "crm/owners/2026-09":
            return self._page([{"id": "o1", "email": "owner@example.edu"}], params)
        if path.startswith("crm/pipelines/2026-09/"):
            return {"results": [{"id": "default", "stages": [{"id": "s1"}]}]}
        if path == "marketing/v3/forms":
            return self._page(self.forms, params)
        if path.startswith("form-integrations/v1/submissions/forms/"):
            form_id = path.rsplit("/", 1)[1]
            newest_first = sorted(
                self.submissions[form_id], key=lambda s: -s["submittedAt"]
            )
            return self._page(newest_first, params)
        msg = f"unexpected request {path}"
        raise AssertionError(msg)

    def _page(
        self, rows: list[dict[str, Any]], params: dict[str, str]
    ) -> dict[str, Any]:
        start, limit = int(params.get("after", 0)), int(params["limit"])
        body: dict[str, Any] = {"results": rows[start : start + limit]}
        if start + limit < len(rows):
            body["paging"] = {"next": {"after": str(start + limit)}}
        return body

    def _search(self, object_type: str, body: dict[str, Any]) -> dict[str, Any]:
        (group,) = body["filterGroups"]
        assert body["sorts"] == [
            {"propertyName": "hs_object_id", "direction": "ASCENDING"}
        ]
        assert "after" not in body

        def matches(record: dict[str, Any]) -> bool:
            for f in group["filters"]:
                value = (
                    int(record["id"])
                    if f["propertyName"] == "hs_object_id"
                    else record["modified"]
                )
                bound = int(f["value"])
                if not {
                    "GT": value > bound,
                    "GTE": value >= bound,
                    "LT": value < bound,
                }[f["operator"]]:
                    return False
            return True

        found = sorted(
            (r for r in self.objects.get(object_type, []) if matches(r)),
            key=lambda r: int(r["id"]),
        )[: body["limit"]]
        return {
            "total": len(found),
            "results": [
                {"id": r["id"], "properties": {"hs_object_id": r["id"]}} for r in found
            ],
        }

    def _errors(self, category: str | None) -> dict[str, Any]:
        if category is None:
            return {}
        error = {"category": category, "message": "quotes learner@example.edu"}
        return {"numErrors": 1, "errors": [error]}

    def _read_associations(self, to_type: str, body: dict[str, Any]) -> dict[str, Any]:
        assert len(body["inputs"]) <= 1000  # noqa: PLR2004
        results = []
        for read in body["inputs"]:
            rows = self.associations.get((to_type, read["id"]))
            if rows is None:
                continue
            start = int(read.get("after", 0))
            result = {"from": {"id": read["id"]}, "to": rows[start : start + 1]}
            if start + 1 < len(rows):
                result["paging"] = {"next": {"after": str(start + 1)}}
            results.append(result)
        # A deal with no associations is an error entry, not an empty result.
        missing = "OBJECT_NOT_FOUND" if len(results) < len(body["inputs"]) else None
        return {
            "status": "COMPLETE",
            "results": results,
            **self._errors(self.batch_error or missing),
        }

    def _batch_read(self, body: dict[str, Any]) -> dict[str, Any]:
        assert len(body["inputs"]) <= 100  # noqa: PLR2004
        assert body["propertiesWithHistory"] == []
        # Newest first, to show the source does not rely on HubSpot's order.
        asked = {i["id"] for i in body["inputs"]}
        ids = sorted(asked - self.deleted, key=lambda i: -int(i))
        missing = "OBJECT_NOT_FOUND" if asked & self.deleted else None
        return {
            "status": "COMPLETE",
            **self._errors(self.batch_error or missing),
            "results": [
                {
                    "id": record_id,
                    "properties": {
                        name: self.property_values.get(name, f"{record_id}-{name}")
                        for name in body["properties"]
                    },
                    "createdAt": "2026-01-01T00:00:00Z",
                    "updatedAt": "2026-01-02T00:00:00Z",
                    "archived": False,
                }
                for record_id in ids
            ],
        }

    def searches(self, object_type: str) -> list[dict[str, Any]]:
        return [
            json.loads(r.body or b"{}")
            for r in self.requests
            if urlparse(str(r.url)).path == f"/crm/objects/2026-09/{object_type}/search"
        ]


@pytest.fixture
def fake_hubspot(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeHubSpot]:
    api = FakeHubSpot()
    monkeypatch.setenv("HUBSPOT_PRIVATE_APP_TOKEN", TOKEN)
    monkeypatch.setattr(
        requests.Session, "send", lambda _self, request, **_kw: api.send(request)
    )
    # Small pages, so a handful of fixture rows spans several of them.
    monkeypatch.setattr(hubspot, "SEARCH_PAGE_SIZE", 3)
    monkeypatch.setattr(hubspot, "LIST_PAGE_SIZE", 1)
    monkeypatch.setattr(hubspot, "FORM_SUBMISSIONS_PAGE_SIZE", 1)
    yield api


def _rows(source: Any, name: str) -> list[dict[str, Any]]:  # noqa: ANN401
    return list(source.resources[hubspot.table_name(DEPLOYMENT, name)])


def test_a_first_load_reads_every_record_by_id_without_paging(
    fake_hubspot: FakeHubSpot,
) -> None:
    # Even one modified just now, or never stamped with a modified time.
    fake_hubspot.objects["contacts"].append({"id": "50", "modified": NOW_MS})
    contacts = _rows(hubspot.hubspot_source(DEPLOYMENT), "contacts")
    assert [c["id"] for c in contacts] == [*(str(n) for n in range(1, 8)), "50"]
    searches = fake_hubspot.searches("contacts")
    # Two full pages, a partial one, then the empty query that ends the read.
    assert [s["filterGroups"][0]["filters"] for s in searches] == [
        [{"propertyName": "hs_object_id", "operator": "GT", "value": last}]
        for last in ("0", "3", "6", "50")
    ]
    # The search reads ids only. Each page's properties come from batch reads,
    # which leave the sensitive ones out of raw.
    assert searches[0]["properties"] == ["hs_object_id"]
    assert contacts[0]["properties"] == {
        "email": "1-email",
        "lastmodifieddate": "1-lastmodifieddate",
    }


def test_a_wide_schema_keeps_each_search_within_hubspot_s_size_limit(
    fake_hubspot: FakeHubSpot, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_hubspot.property_definitions = [
        {"name": f"custom_property_number_{n}"} for n in range(500)
    ]
    monkeypatch.setattr(hubspot, "SEARCH_PAGE_SIZE", 250)
    contacts = _rows(hubspot.hubspot_source(DEPLOYMENT), "contacts")
    assert [c["id"] for c in contacts] == [str(n) for n in range(1, 8)]
    assert len(contacts[0]["properties"]) == 500  # noqa: PLR2004


def test_a_record_leaves_out_the_properties_it_has_no_value_for(
    fake_hubspot: FakeHubSpot,
) -> None:
    # A cleared property comes back as an empty string, and stays.
    fake_hubspot.property_values = {"email": None, "lastmodifieddate": ""}
    contacts = _rows(hubspot.hubspot_source(DEPLOYMENT), "contacts")
    assert contacts[0]["properties"] == {"lastmodifieddate": ""}


def _client() -> Any:  # noqa: ANN401
    return hubspot.RESTClient(base_url=hubspot.HUBSPOT_API_URL)


def test_a_later_load_reads_the_records_modified_in_its_window(
    fake_hubspot: FakeHubSpot,
) -> None:
    start, end = _ms_ago(44.5), _ms_ago(42.5)
    pages = list(
        hubspot._search_modified(  # noqa: SLF001
            _client(), "deals", "hs_lastmodifieddate", ["dealname"], start, end
        )
    )
    filters = fake_hubspot.searches("deals")[0]["filterGroups"][0]["filters"]
    assert filters[1:] == [
        {"propertyName": "hs_lastmodifieddate", "operator": "GTE", "value": str(start)},
        {"propertyName": "hs_lastmodifieddate", "operator": "LT", "value": str(end)},
    ]
    assert pages == []

    fake_hubspot.objects["deals"] = fake_hubspot.objects["contacts"]
    pages = list(
        hubspot._search_modified(  # noqa: SLF001
            _client(), "deals", "hs_lastmodifieddate", ["dealname"], start, end
        )
    )
    # Contacts 4 and 5 were modified 44 and 43 hours ago.
    assert [r["id"] for page in pages for r in page] == ["4", "5"]


def test_a_token_for_another_portal_is_refused(fake_hubspot: FakeHubSpot) -> None:
    fake_hubspot.portal_id = hubspot.PORTAL_IDS["xpro"]
    source = hubspot.hubspot_source(DEPLOYMENT)
    with pytest.raises(Exception, match="belongs to portal 4994459"):
        _rows(source, "owners")
    # Every resource of the source checks again, not only the first.
    with pytest.raises(Exception, match="belongs to portal 4994459"):
        _rows(source, "forms")


def test_an_unknown_deployment_is_refused() -> None:
    with pytest.raises(ValueError, match="No HubSpot portal"):
        hubspot.hubspot_source("bootcamps")


def test_deal_associations_have_a_row_per_association_type(
    fake_hubspot: FakeHubSpot,
) -> None:
    rows = _rows(hubspot.hubspot_source(DEPLOYMENT), "deal_associations")
    assert [
        (
            r["deal_id"],
            r["to_object_type"],
            r["to_object_id"],
            r["association_category"],
            r["association_type_id"],
            r["association_label"],
        )
        for r in rows
    ] == [
        ("900", "contacts", "1", "HUBSPOT_DEFINED", 3, None),
        ("900", "contacts", "1", "USER_DEFINED", 28, "Buyer"),
        ("900", "contacts", "2", "HUBSPOT_DEFINED", 3, None),
        ("900", "line_items", "70", "HUBSPOT_DEFINED", 19, None),
    ]
    # Every deal first, then only the one whose contacts have a second page.
    assert [
        json.loads(r.body or b"{}")["inputs"]
        for r in fake_hubspot.requests
        if urlparse(str(r.url)).path.endswith("/deals/contacts/batch/read")
    ] == [
        [{"id": "900"}, {"id": "901"}, {"id": "902"}],
        [{"id": "900", "after": "1"}],
    ]


def test_deal_associations_are_read_in_batches(
    fake_hubspot: FakeHubSpot, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hubspot, "ASSOCIATIONS_BATCH_READ_SIZE", 2)
    fake_hubspot.associations[("companies", "902")] = [
        {
            "toObjectId": 5,
            "associationTypes": [
                {"category": "HUBSPOT_DEFINED", "typeId": 5, "label": "Primary"}
            ],
        }
    ]
    rows = _rows(hubspot.hubspot_source(DEPLOYMENT), "deal_associations")
    assert [r["deal_id"] for r in rows if r["to_object_type"] == "companies"] == ["902"]


@pytest.mark.parametrize("resource", ["contacts", "deal_associations"])
def test_a_batch_read_that_partly_fails_stops_the_load(
    fake_hubspot: FakeHubSpot, resource: str
) -> None:
    fake_hubspot.batch_error = "INTERNAL_ERROR"
    with pytest.raises(Exception, match="INTERNAL_ERROR") as error:
        _rows(hubspot.hubspot_source(DEPLOYMENT), resource)
    assert "learner@example.edu" not in str(error.value)


def test_a_record_deleted_before_its_batch_read_is_left_out(
    fake_hubspot: FakeHubSpot,
) -> None:
    fake_hubspot.deleted = {"3"}
    contacts = _rows(hubspot.hubspot_source(DEPLOYMENT), "contacts")
    assert [c["id"] for c in contacts] == ["1", "2", "4", "5", "6", "7"]


def test_a_batch_read_that_counts_errors_without_listing_them_stops_the_load(
    fake_hubspot: FakeHubSpot, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fake_hubspot, "_errors", lambda _category: {"numErrors": 2, "errors": []}
    )
    with pytest.raises(Exception, match="2 errors"):
        _rows(hubspot.hubspot_source(DEPLOYMENT), "contacts")


def test_pipelines_name_their_object_type(fake_hubspot: FakeHubSpot) -> None:
    rows = _rows(hubspot.hubspot_source(DEPLOYMENT), "pipelines")
    assert sorted(r["object_type"] for r in rows) == ["deals", "tickets"]


def test_form_submissions_stop_short_of_the_settle_window(
    fake_hubspot: FakeHubSpot,
) -> None:
    fake_hubspot.submissions["form-a"].append({"submittedAt": NOW_MS, "values": []})
    rows = _rows(hubspot.hubspot_source(DEPLOYMENT), "form_submissions")
    assert sorted(r["submittedAt"] for r in rows) == sorted(
        _ms_ago(h) for h in (30, 20, 10, 5)
    )
    assert {r["form_id"] for r in rows} == {"form-a"}


def test_python_dash_m_runs_one_load(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(
        hubspot.HUBSPOT_PIPELINES["xpro"], "run", lambda source: calls.append(source)
    )
    monkeypatch.setattr(sys, "argv", ["hubspot", "xpro"])
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_module("ol_dlt.sources.hubspot", run_name="__main__")
    assert not exit_info.value.code
    assert len(calls) == 1


def test_requests_carry_the_token_as_a_bearer(fake_hubspot: FakeHubSpot) -> None:
    _rows(hubspot.hubspot_source(DEPLOYMENT), "owners")
    assert {r.headers["Authorization"] for r in fake_hubspot.requests} == {
        f"Bearer {TOKEN}"
    }


@pytest.mark.parametrize("profile", ["qa", "production"])
def test_deployed_profiles_read_the_portal_s_token_from_vault(
    fake_hubspot: FakeHubSpot, monkeypatch: pytest.MonkeyPatch, profile: str
) -> None:
    monkeypatch.delenv("HUBSPOT_PRIVATE_APP_TOKEN")
    monkeypatch.setenv("DLT_PROFILE", profile)
    reads: list[tuple[str, str, int]] = []

    def _read_kv_secret(mount: str, path: str, *, kv_version: int) -> dict[str, str]:
        reads.append((mount, path, kv_version))
        return {
            f"{d}_private_app_token": f"pat-{d}"  # pragma: allowlist secret
            for d in hubspot.PORTAL_IDS
        }

    monkeypatch.setattr(vault, "read_kv_secret", _read_kv_secret)
    _rows(hubspot.hubspot_source(DEPLOYMENT), "owners")
    assert reads == [("secret-data", "pipelines/hubspot", 1)]
    assert fake_hubspot.requests[0].headers["Authorization"] == "Bearer pat-mitxonline"


def test_a_missing_token_fails_loudly(
    fake_hubspot: FakeHubSpot, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("HUBSPOT_PRIVATE_APP_TOKEN")
    with pytest.raises(Exception, match="HUBSPOT_PRIVATE_APP_TOKEN"):
        _rows(hubspot.hubspot_source(DEPLOYMENT), "owners")
    assert not fake_hubspot.requests


@pytest.mark.integration
def test_the_next_load_starts_where_the_last_one_ended(
    fake_hubspot: FakeHubSpot, test_profile: Path
) -> None:
    """The second load reads what changed since an overlap before the first ended.

    Form submissions resume per form the same way, and stop reading a form's
    newest-first pages once past that point.
    """
    pipeline = config.pipeline_for("hubspot", pipeline_name="hubspot_test")
    info = pipeline.run(hubspot.hubspot_source(DEPLOYMENT))
    assert not info.has_failed_jobs
    resources = pipeline.state["sources"]["hubspot_ingest"]["resources"]
    first_end = resources[hubspot.table_name(DEPLOYMENT, "contacts")][
        "modified_before_ms"
    ]
    overlap_ms = int(hubspot.REREAD_OVERLAP.total_seconds() * 1000)

    fake_hubspot.objects["contacts"].append(
        {"id": "3", "modified": first_end + 1}  # an existing contact, edited
    )
    fake_hubspot.submissions["form-a"].append(
        {"submittedAt": first_end + 1, "values": []}
    )
    fake_hubspot.requests.clear()
    # Both new rows sit inside the second load's window only once it has moved
    # past them, so shift "now" forward by an hour.
    later = datetime.now(tz=UTC) + timedelta(hours=1)
    real_datetime = hubspot.datetime

    class _Later(real_datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Self:  # noqa: ANN401
            return cls.fromtimestamp(later.timestamp(), tz=UTC)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(hubspot, "datetime", _Later)
        info = pipeline.run(hubspot.hubspot_source(DEPLOYMENT))
    assert not info.has_failed_jobs

    search = fake_hubspot.searches("contacts")[0]
    _, lower, upper = search["filterGroups"][0]["filters"]
    assert (lower["operator"], lower["value"]) == ("GTE", str(first_end - overlap_ms))
    settle_ms = int(hubspot.SEARCH_SETTLE.total_seconds() * 1000)
    assert (upper["operator"], upper["value"]) == (
        "LT",
        str(int(later.timestamp() * 1000) - settle_ms),
    )
    # The new submission, then the page whose submission is past the overlap.
    form_pages = [
        r
        for r in fake_hubspot.requests
        if "/submissions/forms/form-a" in urlparse(str(r.url)).path
    ]
    assert len(form_pages) == 2  # noqa: PLR2004

    contacts = pipeline.dataset()[hubspot.table_name(DEPLOYMENT, "contacts")].arrow()
    ids = contacts.column("id").to_pylist()
    # Appended: contact 3 has a row per load, and staging takes the latest.
    assert sorted(ids, key=int) == ["1", "2", "3", "3", "4", "5", "6", "7"]
    # Properties land as one JSON column, not a column per property.
    assert "properties" in contacts.column_names
    assert not any(c.startswith("properties__") for c in contacts.column_names)

    submissions = pipeline.dataset()[
        hubspot.table_name(DEPLOYMENT, "form_submissions")
    ].arrow()
    assert submissions.num_rows == 5  # noqa: PLR2004
