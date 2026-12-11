"""Unit + materialization tests for the Zendesk source, against a fake API."""

import json
import runpy
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

import dlt
import pyarrow as pa
import pytest
import requests
import yaml
from pyiceberg.catalog import load_catalog
from requests.hooks import dispatch_hook

from ol_dlt import config
from ol_dlt.sources import zendesk
from tests.conftest import use_vault_oauth_client

API_URL = "https://example.zendesk.com"
TOKEN_URL = f"{API_URL}/oauth/tokens"
CLIENT_SECRET = "client-secret"  # pragma: allowlist secret
T0 = int(datetime(2026, 11, 2, tzinfo=UTC).timestamp())
COMMENTS_START = datetime(2026, 11, 1, tzinfo=UTC)
# src/ol_dlt/tests/sources/ -> repo root.
UNITS_DIR = Path(__file__).parents[4] / "ingestion" / "inventory" / "units"


def _ticket(ticket_id: int, generated: int) -> dict[str, Any]:
    return {
        "id": ticket_id,
        "url": f"{API_URL}/api/v2/tickets/{ticket_id}.json",
        "via": {"channel": "email", "source": {"from": {"address": "a@example.edu"}}},
        "tags": ["billing", "refund"],
        "status": "open",
        "subject": f"Ticket {ticket_id}",
        "created_at": "2026-11-01T12:00:00Z",
        "updated_at": "2026-11-02T08:30:00Z",
        "due_at": None,
        "email_cc_ids": [11, 12],
        "follower_ids": [],
        "custom_fields": [{"id": 360001, "value": "course_access"}],
        "fields": [{"id": 360001, "value": "course_access"}],
        "satisfaction_rating": {"score": "good", "reason": None},
        "generated_timestamp": generated,
        "not_in_airbyte_schema": "dropped",
    }


def _event(event_id: int, ticket_id: int, timestamp: int) -> dict[str, Any]:
    """A ticket event carrying one comment and one field change."""
    return {
        "id": event_id,
        "ticket_id": ticket_id,
        "timestamp": timestamp,
        "via_reference_id": None,
        "child_events": [
            {
                "id": event_id * 10,
                "event_type": "Comment",
                "type": "Comment",
                "body": f"Comment {event_id}",
                "html_body": f"<p>Comment {event_id}</p>",
                "plain_body": f"Comment {event_id}",
                "public": True,
                "author_id": 7,
                "audit_id": event_id,
                "attachments": [{"id": 1, "file_name": "a.png"}],
                "via": {"channel": "web"},
                "created_at": "2026-11-02T00:00:00Z",
            },
            {"id": event_id * 10 + 1, "event_type": "Change", "field_name": "status"},
        ],
    }


def _organization(org_id: int, updated: int, *, deleted: bool) -> dict[str, Any]:
    stamp = datetime.fromtimestamp(updated, tz=UTC).isoformat().replace("+00:00", "Z")
    return {
        "id": org_id,
        "name": f"Org {org_id}",
        "domain_names": ["mit.edu"],
        "tags": [],
        "updated_at": stamp,
        "deleted_at": stamp if deleted else None,
    }


def _updated_at(record: dict[str, Any]) -> int:
    return int(datetime.fromisoformat(record["updated_at"]).timestamp())


class FakeZendesk:
    """Serves the token endpoint and the source's endpoints as Zendesk pages them.

    List endpoints page by ``page[size]``/``page[after]`` and return
    ``links.next`` with ``meta.has_more``. Help Center endpoints answer only on
    a brand's subdomain, with that brand's content. The cursor exports return
    ``after_url`` on every page and ``end_of_stream`` on the last. The ticket
    event export starts each page at the timestamp of the previous page's last
    event, so that second's events come twice.
    """

    def __init__(self) -> None:
        self.lists: dict[str, list[dict[str, Any]]] = {
            "brands": [
                {
                    "id": 0,
                    "name": "MITx Support",
                    "subdomain": "support",
                    "has_help_center": True,
                    "help_center_state": "enabled",
                },
                {
                    "id": 1,
                    "name": "MIT xPRO",
                    "subdomain": "xpro",
                    "has_help_center": True,
                    "help_center_state": "enabled",
                },
                {
                    "id": 2,
                    "name": "UAI Pilot",
                    "subdomain": "pilot",
                    "has_help_center": False,
                    "help_center_state": "disabled",
                },
            ],
            "groups": [{"id": n, "name": f"Group {n}"} for n in range(2)],
            "macros": [
                {
                    "id": 1,
                    "title": "Close",
                    "actions": [{"field": "status", "value": "solved"}],
                    "restriction": {"type": "Group", "ids": [4]},
                }
            ],
            "ticket_fields": [
                {
                    "id": 360001,
                    "title": "Reason",
                    "custom_field_options": [{"name": "Access", "value": "access"}],
                }
            ],
            "group_memberships": [{"id": 50, "user_id": 1, "group_id": 0}],
            "tags": [{"name": "billing", "count": 2}, {"name": "refund", "count": 1}],
            "skips": [{"id": 60, "ticket_id": 1, "ticket": {"id": 1}}],
            "community/topics": [{"id": 70, "name": "Announcements", "position": 0}],
            "satisfaction_ratings": [
                {"id": 80 + n, "ticket_id": n, "score": "good"} for n in range(3)
            ],
            "activities": [
                {
                    "id": 90 + n,
                    "verb": "tickets.assignment",
                    "actor": {"id": 7, "name": "Agent"},
                    "updated_at": f"2026-11-0{n + 1}T00:00:00Z",
                }
                for n in range(3)
            ],
        }
        # Lists paged by offset: path -> (the records' key, the records).
        self.offset_lists: dict[str, tuple[str, list[dict[str, Any]]]] = {
            "routing/attributes": (
                "attributes",
                [{"id": "uuid-1", "name": "Language"}],
            ),
            "slas/policies": (
                "sla_policies",
                [{"id": 1, "title": "Urgent", "filter": {"all": []}}],
            ),
            "ticket_forms": (
                "ticket_forms",
                [{"id": 3, "name": "Default", "ticket_field_ids": [1, 2]}],
            ),
            "user_fields": ("user_fields", [{"id": 4, "key": "edx_id", "position": 0}]),
        }
        self.metric_events = [
            {
                "id": 200 + n,
                "ticket_id": 100,
                "metric": "reply_time",
                "time": datetime.fromtimestamp(T0 + n, tz=UTC)
                .isoformat()
                .replace("+00:00", "Z"),
                "sla": {"target": 60},
            }
            for n in range(5)
        ]
        self.identities = [
            {
                "id": 300 + n,
                "user_id": n,
                "type": "email",
                "updated_at": f"2026-11-0{n + 1}T00:00:00Z",
            }
            for n in range(5)
        ]
        # Ticket n's audit was created on day n + 1, its side conversation too.
        self.audits: list[dict[str, Any]] = [
            {
                "id": 400 + n,
                "ticket_id": n,
                "created_at": f"2026-11-0{n + 1}T00:00:00Z",
                "events": [{"type": "Change", "field_name": "status"}],
            }
            for n in range(5)
        ]
        self.side_conversations: list[dict[str, Any]] = [
            {
                "id": f"side-{n}",
                "ticket_id": n,
                "participants": [{"email": "a@example.edu"}],
            }
            for n in range(5)
        ]
        self.organizations = [
            _organization(5, T0, deleted=False),
            _organization(6, T0 + 1, deleted=True),
            _organization(7, T0 + 2, deleted=False),
        ]
        self.users = [
            {"id": n, "email": f"u{n}@example.edu", "photo": {"url": "x"}}
            for n in range(5)
        ]
        self.tickets = [_ticket(n, T0 + n) for n in range(5)]
        self.events = [_event(n, 100 + n, T0 + n) for n in range(6)]
        # Each brand's Help Center, by subdomain.
        self.help_center: dict[str, dict[str, list[dict[str, Any]]]] = {
            "support": {
                "categories": [{"id": 10, "name": "Knowledge Base"}],
                "sections": [{"id": 20, "category_id": 10, "name": "Accounts"}],
                "articles": [
                    {
                        "id": 30 + n,
                        "section_id": 20,
                        "title": f"Article {n}",
                        "body": "<p>Help</p>",
                        "label_names": ["canvas"],
                        "outdated": False,
                    }
                    for n in range(3)
                ],
            },
            "xpro": {
                "categories": [{"id": 11, "name": "Courses"}],
                "sections": [{"id": 21, "category_id": 11, "name": "Payments"}],
                "articles": [{"id": 40, "section_id": 21, "title": "Refunds"}],
            },
        }
        # (ticket id, endpoint) -> the status Zendesk refuses its records with.
        self.refused: dict[tuple[int, str], int] = {}
        self.requests: list[requests.PreparedRequest] = []

    def send(self, request: requests.PreparedRequest) -> requests.Response:
        self.requests.append(request)
        url = urlparse(str(request.url))
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        path = url.path.removeprefix("/api/v2/")
        if url.path == "/oauth/tokens":
            body: dict[str, Any] = {
                "access_token": "token-1",
                "token_type": "bearer",
                "scope": "read",
                "expires_in": 7200,
            }
        elif path.startswith("help_center/"):
            subdomain = url.netloc.split(".")[0]
            name = path.removeprefix("help_center/")
            items = self.help_center[subdomain][name]
            base = f"{url.scheme}://{url.netloc}/api/v2/{path}"
            body = self._list_page(name, items, base, params)
        elif path in self.lists:
            base = f"{API_URL}/api/v2/{path}"
            name = path.rsplit("/", 1)[-1]
            body = self._list_page(name, self.lists[path], base, params)
        elif path in self.offset_lists:
            key, items = self.offset_lists[path]
            body = self._offset_page(path, items, params, key=key)
        elif path.startswith("tickets/"):
            _, ticket_id, name = path.split("/")
            if self._ticket(int(ticket_id))["status"] == "deleted":
                # As Zendesk answers for a deleted ticket's audits.
                return self._response(request, 404, {"error": "RecordNotFound"})
            if (int(ticket_id), name) in self.refused:
                status = self.refused[int(ticket_id), name]
                return self._response(request, status, {"error": "Refused"})
            records = self.side_conversations if name != "audits" else self.audits
            mine = [r for r in records if r["ticket_id"] == int(ticket_id)]
            body = self._offset_page(path, mine, params, key=name)
        elif path == "incremental/users/cursor":
            body = self._cursor_page("users", self.users, params, key=None)
            if params.get("include") == "identities":
                ids = {user["id"] for user in body["users"]}
                body["identities"] = [
                    i
                    for i in self.identities
                    if i["user_id"] in ids
                    and _updated_at(i) >= int(params.get("start_time", 0))
                ]
        elif path == "incremental/tickets/cursor":
            body = self._cursor_page(
                "tickets", self.tickets, params, key="generated_timestamp"
            )
            if params.get("include") == "metric_sets":
                body["metric_sets"] = [
                    {"id": 500 + t["id"], "ticket_id": t["id"], "replies": t["id"]}
                    for t in body["tickets"]
                ]
        elif path == "incremental/organizations":
            body = self._time_page(
                "organizations", self.organizations, params, key=_updated_at
            )
        elif path == "incremental/ticket_events":
            body = self._time_page(
                "ticket_events", self.events, params, key=lambda e: e["timestamp"]
            )
            if params.get("include") != "comment_events":
                body["ticket_events"] = [
                    {
                        **event,
                        "child_events": [
                            c
                            for c in event["child_events"]
                            if c["event_type"] != "Comment"
                        ],
                    }
                    for event in body["ticket_events"]
                ]
        elif path == "incremental/ticket_metric_events":
            body = self._time_page(
                "ticket_metric_events",
                self.metric_events,
                params,
                key=lambda e: int(datetime.fromisoformat(e["time"]).timestamp()),
            )
        elif path == "ticket_audits":
            body = self._audits_page(params)
        elif path == "search/export":
            body = self._search_page(params)
        else:
            msg = f"unexpected request {request.url}"
            raise AssertionError(msg)
        return self._response(request, 200, body)

    def _response(
        self, request: requests.PreparedRequest, status: int, body: dict[str, Any]
    ) -> requests.Response:
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()  # noqa: SLF001
        response.headers["Content-Type"] = "application/json"
        response.url = str(request.url)
        response.request = request
        return response

    def _ticket(self, ticket_id: int) -> dict[str, Any]:
        (ticket,) = (t for t in self.tickets if t["id"] == ticket_id)
        return ticket

    def _offset_page(
        self,
        path: str,
        items: list[dict[str, Any]],
        params: dict[str, str],
        *,
        key: str,
    ) -> dict[str, Any]:
        size = int(params["per_page"])
        page = int(params.get("page", 1))
        chunk = items[(page - 1) * size : page * size]
        more = page * size < len(items)
        query = urlencode({"page": page + 1, "per_page": size})
        return {
            key: chunk,
            "next_page": f"{API_URL}/api/v2/{path}?{query}" if more else None,
            "count": len(items),
        }

    def _audits_page(self, params: dict[str, str]) -> dict[str, Any]:
        """Newest first, ``limit`` at a time, with a before_url on every page."""
        assert (params["sort_by"], params["sort_order"]) == ("created_at", "desc")
        newest_first = sorted(
            self.audits, key=lambda a: str(a["created_at"]), reverse=True
        )
        size, offset = int(params["limit"]), int(params.get("cursor", 0))
        query = urlencode({"cursor": offset + size})
        return {
            "audits": newest_first[offset : offset + size],
            "before_url": f"{API_URL}/api/v2/ticket_audits?{query}",
        }

    def _search_page(self, params: dict[str, str]) -> dict[str, Any]:
        assert params["filter[type]"] == "ticket"
        since = params["query"].removeprefix("updated_at>=")
        matching = [
            {**t, "result_type": "ticket"}
            for t in self.tickets
            if t["updated_at"] >= since
        ]
        base = f"{API_URL}/api/v2/search/export"
        body = self._list_page("results", matching, base, params)
        # Zendesk's next link carries the query and filter too.
        body["links"]["next"] += "&" + urlencode(
            {"query": params["query"], "filter[type]": "ticket"}
        )
        return body

    def _list_page(
        self,
        name: str,
        items: list[dict[str, Any]],
        base: str,
        params: dict[str, str],
    ) -> dict[str, Any]:
        size = int(params["page[size]"])
        after = int(params.get("page[after]", 0))
        more = after + size < len(items)
        query = urlencode({"page[size]": size, "page[after]": after + size})
        return {
            name: items[after : after + size],
            "meta": {"has_more": more},
            # Zendesk still returns a link on the last page.
            "links": {"next": f"{base}?{query}"},
        }

    def _cursor_page(
        self,
        name: str,
        records: list[dict[str, Any]],
        params: dict[str, str],
        *,
        key: str | None,
    ) -> dict[str, Any]:
        size = int(params["per_page"])
        if "cursor" in params:
            start, offset = (int(part) for part in params["cursor"].split(":"))
        else:
            start, offset = int(params["start_time"]), 0
        in_range = [r for r in records if key is None or r[key] >= start]
        # The URL carries the cursor only, so per_page has to be sent again.
        query = urlencode({"cursor": f"{start}:{offset + size}"})
        return {
            name: in_range[offset : offset + size],
            "after_url": f"{API_URL}/api/v2/incremental/{name}/cursor?{query}",
            "end_of_stream": offset + size >= len(in_range),
        }

    def _time_page(
        self,
        name: str,
        records: list[dict[str, Any]],
        params: dict[str, str],
        *,
        key: Any,  # noqa: ANN401
    ) -> dict[str, Any]:
        size, start = int(params["per_page"]), int(params["start_time"])
        page = [r for r in records if key(r) >= start][:size]
        last = key(page[-1]) if page else start
        # As Zendesk's example shows it, the next page carries start_time only.
        return {
            name: page,
            "count": len(page),
            "next_page": f"{API_URL}/api/v2/incremental/{name}?start_time={last}",
            "end_of_stream": len(page) < size,
        }

    def requests_to(self, path: str) -> list[requests.PreparedRequest]:
        return [r for r in self.requests if urlparse(str(r.url)).path == path]

    def hosts_of(self, path: str) -> list[str]:
        return [urlparse(str(r.url)).netloc for r in self.requests_to(path)]


@pytest.fixture
def fake_zendesk(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeZendesk]:
    api = FakeZendesk()
    monkeypatch.setenv("ZENDESK_CLIENT_ID", "client-id")
    monkeypatch.setenv("ZENDESK_CLIENT_SECRET", CLIENT_SECRET)
    monkeypatch.setenv("ZENDESK_ACCESS_TOKEN_URL", TOKEN_URL)
    # Session.send runs the request's response hooks, where dlt raises for an
    # error status, so the fake runs them too.
    monkeypatch.setattr(
        requests.Session,
        "send",
        lambda _self, request, **kw: dispatch_hook(
            "response", request.hooks, api.send(request), **kw
        ),
    )
    # Small pages, so a handful of fixture rows spans several of them.
    monkeypatch.setattr(zendesk, "LIST_PAGE_SIZE", 2)
    monkeypatch.setattr(zendesk, "EXPORT_PAGE_SIZE", 2)
    yield api


def _source(**kwargs: Any) -> Any:  # noqa: ANN401
    starts = {"comments_start": COMMENTS_START, "per_ticket_start": COMMENTS_START}
    return zendesk.zendesk_source(api_url=API_URL, **{**starts, **kwargs})


def _rows(table: str, **kwargs: Any) -> pa.Table:  # noqa: ANN401
    return pa.concat_tables(list(_source(**kwargs).resources[table]))


def _query(request: requests.PreparedRequest) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}


def test_list_endpoints_follow_links_while_there_is_more(
    fake_zendesk: FakeZendesk,
) -> None:
    rows = _rows(zendesk.BRANDS_TABLE)
    assert rows.column("id").to_pylist() == [0, 1, 2]
    pages = fake_zendesk.requests_to("/api/v2/brands")
    assert [_query(r) for r in pages] == [
        {"page[size]": "2"},
        {"page[size]": "2", "page[after]": "2"},
    ]


def test_users_read_the_whole_account_every_run(fake_zendesk: FakeZendesk) -> None:
    rows = _rows(zendesk.USERS_TABLE)
    assert rows.column("id").to_pylist() == list(range(5))
    first, *rest = fake_zendesk.requests_to("/api/v2/incremental/users/cursor")
    assert _query(first) == {"start_time": "0", "per_page": "2"}
    assert len(rest) == 2  # noqa: PLR2004
    assert all("start_time" not in _query(r) for r in rest)


def test_tickets_start_from_the_configured_time(fake_zendesk: FakeZendesk) -> None:
    start = datetime.fromtimestamp(T0 + 2, tz=UTC)
    rows = _rows(zendesk.TICKETS_TABLE, tickets_start=start)
    assert rows.column("id").to_pylist() == [2, 3, 4]
    first = fake_zendesk.requests_to("/api/v2/incremental/tickets/cursor")[0]
    assert _query(first) == {"start_time": str(T0 + 2), "per_page": "2"}


def test_comments_are_the_comment_child_events_once_each(
    fake_zendesk: FakeZendesk,
) -> None:
    rows = _rows(zendesk.TICKET_COMMENTS_TABLE).to_pylist()
    # Each page starts at the previous page's last event, so it comes twice.
    assert [row["id"] for row in rows] == [n * 10 for n in range(6)]
    first = rows[0]
    assert first["ticket_id"] == 100  # noqa: PLR2004
    assert first["timestamp"] == T0
    assert first["event_type"] == "Comment"
    assert json.loads(first["via"]) == {"channel": "web"}
    assert [json.loads(a) for a in first["attachments"]] == [
        {"id": 1, "file_name": "a.png"}
    ]
    request = fake_zendesk.requests_to("/api/v2/incremental/ticket_events")[0]
    assert _query(request) == {
        "start_time": str(int(COMMENTS_START.timestamp())),
        "include": "comment_events",
        "per_page": "2",
    }


def test_a_comment_via_that_is_not_an_object_is_null() -> None:
    event = _event(1, 100, T0)
    event["child_events"][0]["via"] = "web"
    (comment,) = zendesk.comments_from_events([event])
    assert comment["via"] is None


def test_columns_keep_the_airbyte_tables_types(fake_zendesk: FakeZendesk) -> None:
    """Objects are JSON text, id lists native, lists of objects JSON texts."""
    rows = _rows(zendesk.TICKETS_TABLE)
    assert rows.schema == zendesk.SCHEMAS[zendesk.TICKETS_TABLE]
    first = rows.to_pylist()[0]
    assert json.loads(first["via"])["channel"] == "email"
    assert first["tags"] == ["billing", "refund"]
    assert first["email_cc_ids"] == [11, 12]
    assert [json.loads(f) for f in first["custom_fields"]] == [
        {"id": 360001, "value": "course_access"}
    ]
    assert json.loads(first["satisfaction_rating"]) == {
        "score": "good",
        "reason": None,
    }
    assert first["created_at"] == datetime(2026, 11, 1, 12, tzinfo=UTC)
    assert first["due_at"] is None
    assert "not_in_airbyte_schema" not in rows.column_names
    macro = _rows(zendesk.MACROS_TABLE).to_pylist()[0]
    assert json.loads(macro["restriction"]) == {"type": "Group", "ids": [4]}
    assert [json.loads(a) for a in macro["actions"]] == [
        {"field": "status", "value": "solved"}
    ]


def test_every_schema_names_its_key() -> None:
    for table, schema in zendesk.SCHEMAS.items():
        assert zendesk.PRIMARY_KEYS.get(table, "id") in schema.names, table


def test_the_source_loads_every_table_of_the_inventory_unit() -> None:
    """Every stream the Airbyte connection loads, so its deletion loses none."""
    unit = yaml.safe_load((UNITS_DIR / "zendesk__api.yml").read_text())
    unit_tables = {table["raw_table"] for table in unit["tables"]}
    resources = set(_source().resources)
    assert resources == set(zendesk.SCHEMAS)
    assert resources == unit_tables


def test_requests_carry_the_client_credentials_token(
    fake_zendesk: FakeZendesk,
) -> None:
    list(_source().resources[zendesk.GROUPS_TABLE])
    (token_request,) = fake_zendesk.requests_to("/oauth/tokens")
    assert parse_qs(str(token_request.body)) == {
        "grant_type": ["client_credentials"],
        "client_id": ["client-id"],
        "client_secret": [CLIENT_SECRET],
        "scope": ["read"],
        "expires_in": ["7200"],
    }
    api = fake_zendesk.requests_to("/api/v2/groups")
    assert {r.headers["Authorization"] for r in api} == {"Bearer token-1"}


@pytest.mark.parametrize("profile", ["qa", "production"])
def test_deployed_profiles_read_the_client_from_vault(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch, profile: str
) -> None:
    reads = use_vault_oauth_client(
        monkeypatch,
        profile=profile,
        env_prefix="ZENDESK",
        secret={
            "id": "vault-id",
            "secret": "vault-secret",  # pragma: allowlist secret
            "token_url": TOKEN_URL,
        },
    )
    list(_source().resources[zendesk.GROUPS_TABLE])
    assert reads == [("secret-data", "pipelines/zendesk")]
    (token_request,) = fake_zendesk.requests_to("/oauth/tokens")
    assert parse_qs(str(token_request.body))["client_id"] == ["vault-id"]


def test_missing_credentials_fail_before_any_request(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ZENDESK_CLIENT_SECRET")
    with pytest.raises(Exception, match="client_secret"):
        list(_source().resources[zendesk.BRANDS_TABLE])
    assert not fake_zendesk.requests


def test_build_source_reads_the_start_points_from_the_env(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ZENDESK_API_URL", API_URL)
    monkeypatch.setenv("ZENDESK_TICKETS_START", "2026-11-02T00:00:03+00:00")
    monkeypatch.setenv("ZENDESK_COMMENTS_START", "2026-11-02T00:00:01+00:00")
    monkeypatch.setenv("ZENDESK_PER_TICKET_START", "2026-11-02T00:00:02+00:00")
    source = zendesk.build_source()
    list(source.resources[zendesk.TICKETS_TABLE])
    list(source.resources[zendesk.TICKET_COMMENTS_TABLE])
    list(source.resources[zendesk.TICKET_AUDITS_PER_TICKET_TABLE])
    tickets, per_ticket = (
        r
        for r in fake_zendesk.requests_to("/api/v2/incremental/tickets/cursor")
        if "start_time" in _query(r)
    )
    events = fake_zendesk.requests_to("/api/v2/incremental/ticket_events")[0]
    assert _query(tickets)["start_time"] == str(T0 + 3)
    assert _query(events)["start_time"] == str(T0 + 1)
    assert _query(per_ticket)["start_time"] == str(T0 + 2)


@pytest.mark.parametrize(
    "name",
    ["ZENDESK_TICKETS_START", "ZENDESK_COMMENTS_START", "ZENDESK_PER_TICKET_START"],
)
def test_a_start_without_an_offset_is_refused(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setenv(name, "2026-11-01T12:00:00")
    with pytest.raises(ValueError, match="UTC offset"):
        zendesk.build_source()


def test_python_dash_m_runs_one_load(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(
        zendesk.zendesk_pipeline, "run", lambda source: calls.append(source)
    )
    runpy.run_module("ol_dlt.sources.zendesk", run_name="__main__")
    assert len(calls) == 1


@pytest.mark.integration
def test_a_second_load_resumes_and_replaces(
    fake_zendesk: FakeZendesk, test_profile: Path
) -> None:
    """Tickets and comments resume at the newest row; the rest are replaced.

    The exports serve the newest row again, and dlt drops it by its id rather
    than appending it twice.
    """
    pipeline = config.pipeline_for("zendesk")
    assert not pipeline.run(_source()).has_failed_jobs

    fake_zendesk.tickets.append(_ticket(9, T0 + 10))
    fake_zendesk.events.append(_event(9, 109, T0 + 10))
    fake_zendesk.users.pop()
    fake_zendesk.requests.clear()
    assert not pipeline.run(_source()).has_failed_jobs

    # Tickets, their metrics and the two per-ticket tables all resume at the
    # newest ticket's generated_timestamp.
    ticket_starts = {
        _query(r)["start_time"]
        for r in fake_zendesk.requests_to("/api/v2/incremental/tickets/cursor")
        if "start_time" in _query(r)
    }
    assert ticket_starts == {str(T0 + 4)}
    # Comments and ticket events resume at the newest event.
    event_starts = [
        int(_query(r)["start_time"])
        for r in fake_zendesk.requests_to("/api/v2/incremental/ticket_events")
    ]
    assert min(event_starts) == T0 + 5
    metric_events = fake_zendesk.requests_to(
        "/api/v2/incremental/ticket_metric_events"
    )[0]
    assert _query(metric_events)["start_time"] == str(T0 + 4)
    # The export serves ticket 4 again, but the per-ticket tables read it last
    # time and do not append its records twice.
    assert not fake_zendesk.requests_to("/api/v2/tickets/4/audits")
    assert fake_zendesk.requests_to("/api/v2/tickets/9/audits")

    dataset = pipeline.dataset()
    for table in zendesk.PER_TICKET_TABLES:
        assert dataset[table].arrow().num_rows == 5, table  # noqa: PLR2004
    ticket_ids = dataset[zendesk.TICKETS_TABLE].arrow().column("id").to_pylist()
    assert sorted(ticket_ids) == [0, 1, 2, 3, 4, 9]
    comment_ids = (
        dataset[zendesk.TICKET_COMMENTS_TABLE].arrow().column("id").to_pylist()
    )
    assert sorted(comment_ids) == [*(n * 10 for n in range(6)), 90]
    users = dataset[zendesk.USERS_TABLE].arrow()
    # Within the replace guard's floor, so the shorter read replaces the table.
    assert sorted(users.column("id").to_pylist()) == [0, 1, 2, 3]
    # Nested values stay in their columns, with no child tables.
    assert set(pipeline.default_schema.data_table_names()) == set(zendesk.SCHEMAS)
    # One token for the run's resources, on every brand's subdomain.
    assert len(fake_zendesk.requests_to("/oauth/tokens")) == 1


@pytest.mark.integration
def test_a_truncated_read_does_not_replace_the_table(
    fake_zendesk: FakeZendesk, test_profile: Path
) -> None:
    pipeline = config.pipeline_for("zendesk")
    assert not pipeline.run(_source()).has_failed_jobs
    fake_zendesk.users = fake_zendesk.users[:1]
    with pytest.raises(Exception, match="refusing to replace"):
        pipeline.run(_source())
    users = pipeline.dataset()[zendesk.USERS_TABLE].arrow()
    assert users.num_rows == len(range(5))
    # The refused extract left nothing behind for a later run to load.
    assert not pipeline.has_pending_data


@pytest.mark.integration
def test_iceberg_keeps_the_airbyte_column_types(
    fake_zendesk: FakeZendesk, sqlite_iceberg_lake: Path, tmp_path: Path
) -> None:
    """The lists land as Iceberg lists and the objects as strings."""
    pipeline = dlt.pipeline(
        pipeline_name="zendesk_iceberg_test",
        destination=dlt.destinations.filesystem(
            bucket_url=sqlite_iceberg_lake.as_uri()
        ),
        dataset_name="raw",
        pipelines_dir=str(tmp_path / "pipelines"),
    )
    source = _source().with_resources(zendesk.TICKETS_TABLE)
    source.resources[zendesk.TICKETS_TABLE].apply_hints(table_format="iceberg")
    assert not pipeline.run(source, loader_file_format="parquet").has_failed_jobs

    catalog = load_catalog(
        "evolution_test",
        type="sql",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=sqlite_iceberg_lake.as_uri(),
    )
    schema = catalog.load_table(("raw", zendesk.TICKETS_TABLE)).schema()
    types = {field.name: str(field.field_type) for field in schema.fields}
    assert types["email_cc_ids"] == "list<long>"
    assert types["tags"] == "list<string>"
    assert types["custom_fields"] == "list<string>"
    assert types["via"] == "string"
    assert types["created_at"] == "timestamptz"
    assert types["generated_timestamp"] == "long"


def test_organizations_read_the_export_once_per_id(
    fake_zendesk: FakeZendesk,
) -> None:
    rows = _rows(zendesk.ORGANIZATIONS_TABLE).to_pylist()
    # The export repeats each page's last second, and each id loads once.
    assert sorted(row["id"] for row in rows) == [5, 6, 7]
    deleted = {row["id"]: row["deleted_at"] for row in rows}
    assert deleted[6] == datetime.fromtimestamp(T0 + 1, tz=UTC)
    assert deleted[5] is None
    pages = fake_zendesk.requests_to("/api/v2/incremental/organizations")
    assert _query(pages[0]) == {"start_time": "0", "per_page": "2"}
    assert all(_query(r)["per_page"] == "2" for r in pages)


def test_later_export_pages_resend_the_dropped_parameters(
    fake_zendesk: FakeZendesk,
) -> None:
    """Zendesk's next_page carries start_time only; include goes on every page."""
    list(_source().resources[zendesk.TICKET_COMMENTS_TABLE])
    pages = fake_zendesk.requests_to("/api/v2/incremental/ticket_events")
    assert len(pages) > 1
    for request in pages[1:]:
        query = _query(request)
        assert query["include"] == "comment_events"
        assert query["per_page"] == "2"
        assert "start_time" in query


def test_a_list_response_without_cursor_paging_fails(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An endpoint falling back to offset pages would stop after the first."""
    page = {"groups": [{"id": 1}], "next_page": f"{API_URL}/api/v2/groups?page=2"}
    monkeypatch.setattr(fake_zendesk, "_list_page", lambda *_args: page)
    with pytest.raises(Exception, match="did not page by cursor"):
        list(_source().resources[zendesk.GROUPS_TABLE])


def test_a_value_of_the_wrong_type_fails_naming_the_column() -> None:
    with pytest.raises(ValueError, match=r"__groups\.deleted: expected a boolean"):
        zendesk.to_arrow(zendesk.GROUPS_TABLE, [{"id": 1, "deleted": "false"}])
    with pytest.raises(ValueError, match=r"__groups\.id: expected an integer"):
        zendesk.to_arrow(zendesk.GROUPS_TABLE, [{"id": 1.5}])
    with pytest.raises(ValueError, match=r"__tickets\.tags: expected a list"):
        zendesk.to_arrow(zendesk.TICKETS_TABLE, [{"id": 1, "tags": "billing"}])


@pytest.mark.parametrize(
    ("response", "seconds"),
    [({"expires_in": 7200}, 6900), ({"expires_in": None}, 1500), ({}, 1500)],
)
def test_tokens_are_renewed_before_they_expire(
    response: dict[str, Any], seconds: int
) -> None:
    auth = zendesk.ZendeskClientCredentials(
        access_token_url=TOKEN_URL,
        client_id="client-id",
        client_secret=CLIENT_SECRET,
        default_token_expiration=1800,
    )
    assert auth.parse_expiration_in_seconds(response) == seconds


def test_help_center_rows_carry_their_brand(fake_zendesk: FakeZendesk) -> None:
    """Each brand's Help Center is read on its subdomain and stamped with its id."""
    source = _source()
    articles = pa.concat_tables(list(source.resources[zendesk.ARTICLES_TABLE]))
    sections = pa.concat_tables(list(source.resources[zendesk.SECTIONS_TABLE]))
    categories = pa.concat_tables(list(source.resources[zendesk.CATEGORIES_TABLE]))
    assert articles.schema == zendesk.SCHEMAS[zendesk.ARTICLES_TABLE]
    brand_of = {
        row["id"]: row["brand_id"]
        for table in (articles, sections, categories)
        for row in table.to_pylist()
    }
    assert brand_of == {30: 0, 31: 0, 32: 0, 40: 1, 20: 0, 21: 1, 10: 0, 11: 1}
    # The brand without a Help Center is never asked for one, and articles
    # page on the brand's own subdomain.
    assert fake_zendesk.hosts_of("/api/v2/help_center/articles") == [
        "support.zendesk.com",
        "support.zendesk.com",
        "xpro.zendesk.com",
    ]
    # The brands are listed once (two pages) for the three tables.
    assert len(fake_zendesk.requests_to("/api/v2/brands")) == 2  # noqa: PLR2004
    first = articles.to_pylist()[0]
    assert first["body"] == "<p>Help</p>"
    # Airbyte holds label_names as JSON text.
    assert json.loads(first["label_names"]) == ["canvas"]
    assert first["outdated"] is False


def test_brand_subdomains_share_one_token(fake_zendesk: FakeZendesk) -> None:
    list(_source().resources[zendesk.CATEGORIES_TABLE])
    assert len(fake_zendesk.requests_to("/oauth/tokens")) == 1
    requests_ = fake_zendesk.requests_to("/api/v2/help_center/categories")
    assert {r.headers["Authorization"] for r in requests_} == {"Bearer token-1"}


def test_brand_url_moves_the_api_url_to_the_brands_subdomain() -> None:
    assert (
        zendesk.brand_url("https://odl.zendesk.com", "mitlearn")
        == "https://mitlearn.zendesk.com"
    )


def test_small_tables_replace_after_an_ordinary_delete(
    fake_zendesk: FakeZendesk, test_profile: Path
) -> None:
    pipeline = config.pipeline_for("zendesk")
    source = _source().with_resources(zendesk.BRANDS_TABLE)
    assert not pipeline.run(source).has_failed_jobs
    fake_zendesk.lists["brands"] = fake_zendesk.lists["brands"][:1]
    source = _source().with_resources(zendesk.BRANDS_TABLE)
    assert not pipeline.run(source).has_failed_jobs
    assert pipeline.dataset()[zendesk.BRANDS_TABLE].arrow().num_rows == 1


def test_each_list_table_reads_its_endpoint(fake_zendesk: FakeZendesk) -> None:
    for table in zendesk.LIST_TABLES:
        rows = _rows(table)
        assert rows.num_rows > 0, table
        assert rows.schema == zendesk.SCHEMAS[table]


def test_offset_lists_follow_next_page(fake_zendesk: FakeZendesk) -> None:
    fake_zendesk.offset_lists["user_fields"] = (
        "user_fields",
        [{"id": n, "position": n} for n in range(3)],
    )
    rows = _rows(zendesk.USER_FIELDS_TABLE)
    # Airbyte's table holds these as doubles.
    assert rows.column("id").to_pylist() == [0.0, 1.0, 2.0]
    pages = fake_zendesk.requests_to("/api/v2/user_fields")
    assert [_query(r) for r in pages] == [
        {"per_page": "2"},
        {"page": "2", "per_page": "2"},
    ]


def test_tags_are_keyed_by_name(fake_zendesk: FakeZendesk) -> None:
    source = _source()
    assert source.resources[zendesk.TAGS_TABLE].compute_table_schema()["columns"][
        "name"
    ]["primary_key"]
    assert _rows(zendesk.TAGS_TABLE).column("name").to_pylist() == [
        "billing",
        "refund",
    ]


def test_ticket_events_are_read_without_the_comment_bodies(
    fake_zendesk: FakeZendesk,
) -> None:
    rows = _rows(zendesk.TICKET_EVENTS_TABLE).to_pylist()
    # Each page starts at the previous page's last event, so it comes twice.
    assert [row["id"] for row in rows] == list(range(6))
    assert [json.loads(c)["event_type"] for c in rows[0]["child_events"]] == ["Change"]
    first = fake_zendesk.requests_to("/api/v2/incremental/ticket_events")[0]
    # The first load starts at the beginning of the account.
    assert _query(first) == {"start_time": "0", "per_page": "2"}


def test_comments_replay_the_whole_account_by_default(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ZENDESK_API_URL", API_URL)
    rows = list(zendesk.build_source().resources[zendesk.TICKET_COMMENTS_TABLE])
    assert pa.concat_tables(rows).num_rows == len(fake_zendesk.events)
    first = fake_zendesk.requests_to("/api/v2/incremental/ticket_events")[0]
    assert _query(first)["start_time"] == "0"


def test_metric_events_are_read_from_their_export(fake_zendesk: FakeZendesk) -> None:
    rows = _rows(zendesk.TICKET_METRIC_EVENTS_TABLE).to_pylist()
    assert [row["id"] for row in rows] == [200 + n for n in range(5)]
    assert json.loads(rows[0]["sla"]) == {"target": 60}
    # Airbyte keeps time as Zendesk's text.
    assert rows[0]["time"] == "2026-11-02T00:00:00Z"
    first = fake_zendesk.requests_to("/api/v2/incremental/ticket_metric_events")[0]
    assert _query(first) == {"start_time": "0", "per_page": "2"}


def test_identities_are_the_users_export_sideload(fake_zendesk: FakeZendesk) -> None:
    rows = _rows(zendesk.USER_IDENTITIES_TABLE)
    assert rows.column("id").to_pylist() == [300 + n for n in range(5)]
    first, *rest = fake_zendesk.requests_to("/api/v2/incremental/users/cursor")
    assert _query(first) == {
        "start_time": "0",
        "include": "identities",
        "per_page": "2",
    }
    assert all(_query(r)["include"] == "identities" for r in rest)


def test_ticket_metrics_carry_their_tickets_generated_timestamp(
    fake_zendesk: FakeZendesk,
) -> None:
    rows = _rows(zendesk.TICKET_METRICS_TABLE).to_pylist()
    assert {row["ticket_id"]: row["_ab_updated_at"] for row in rows} == {
        n: T0 + n for n in range(5)
    }
    requests_ = fake_zendesk.requests_to("/api/v2/incremental/tickets/cursor")
    assert all(_query(r)["include"] == "metric_sets" for r in requests_)


def test_ticket_audits_stop_at_the_first_page_older_than_the_cursor(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(zendesk, "ACCOUNT_START", datetime(2026, 11, 4, tzinfo=UTC))
    rows = _rows(zendesk.TICKET_AUDITS_TABLE)
    # Newest first: 11-05 and 11-04 on the first page, then a page reaching
    # back past the start, whose older audits are dropped, and no third page.
    assert rows.column("id").to_pylist() == [404, 403]
    pages = fake_zendesk.requests_to("/api/v2/ticket_audits")
    assert len(pages) == 2  # noqa: PLR2004
    assert _query(pages[1]) == {
        "cursor": "2",
        "limit": "2",
        "sort_by": "created_at",
        "sort_order": "desc",
    }


@pytest.mark.integration
def test_a_second_ticket_audits_load_appends_only_the_new_audits(
    fake_zendesk: FakeZendesk, test_profile: Path
) -> None:
    """The resource yields a whole page before checking it against the cursor.

    The second load reads the cursor's own audit again, then a page of older
    ones before it stops, and dlt's incremental drops both.
    """
    pipeline = config.pipeline_for("zendesk")

    def load() -> None:
        source = _source().with_resources(zendesk.TICKET_AUDITS_TABLE)
        assert not pipeline.run(source).has_failed_jobs

    load()
    fake_zendesk.audits.append(
        {
            "id": 405,
            "ticket_id": 5,
            "created_at": "2026-11-06T00:00:00Z",
            "events": [{"type": "Change", "field_name": "status"}],
        }
    )
    fake_zendesk.requests.clear()
    load()

    # 405 and 404 (the cursor), then 403 and 402, older than it.
    assert len(fake_zendesk.requests_to("/api/v2/ticket_audits")) == 2  # noqa: PLR2004
    row_counts = pipeline.last_trace.last_normalize_info.row_counts
    assert row_counts[zendesk.TICKET_AUDITS_TABLE] == 1
    ids = pipeline.dataset()[zendesk.TICKET_AUDITS_TABLE].arrow().column("id")
    assert sorted(ids.to_pylist()) == list(range(400, 406))


def test_activities_append_the_ones_newer_than_the_cursor(
    fake_zendesk: FakeZendesk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(zendesk, "ACCOUNT_START", datetime(2026, 11, 2, tzinfo=UTC))
    rows = _rows(zendesk.TICKET_ACTIVITIES_TABLE).to_pylist()
    assert [row["id"] for row in rows] == [91, 92]
    assert json.loads(rows[0]["actor"]) == {"id": 7, "name": "Agent"}


def test_tickets_search_queries_from_the_cursor(fake_zendesk: FakeZendesk) -> None:
    rows = _rows(zendesk.TICKETS_SEARCH_TABLE)
    assert rows.column("id").to_pylist() == list(range(5))
    assert set(rows.column("result_type").to_pylist()) == {"ticket"}
    pages = fake_zendesk.requests_to("/api/v2/search/export")
    assert _query(pages[0]) == {
        "page[size]": "2",
        "query": "updated_at>=1970-01-01T00:00:00Z",
        "filter[type]": "ticket",
    }
    assert all(_query(r)["query"] == _query(pages[0])["query"] for r in pages)


def test_tickets_search_leaves_the_unsettled_tickets_for_the_next_load(
    fake_zendesk: FakeZendesk,
) -> None:
    just_updated = _ticket(9, T0)
    just_updated["updated_at"] = datetime.now(UTC).strftime(zendesk.ZENDESK_TIME_FORMAT)
    fake_zendesk.tickets.append(just_updated)
    rows = _rows(zendesk.TICKETS_SEARCH_TABLE)
    assert rows.column("id").to_pylist() == list(range(5))


def test_per_ticket_tables_read_each_changed_ticket_but_the_deleted(
    fake_zendesk: FakeZendesk,
) -> None:
    fake_zendesk._ticket(1)["status"] = "deleted"  # noqa: SLF001
    audits = _rows(zendesk.TICKET_AUDITS_PER_TICKET_TABLE).to_pylist()
    assert {row["ticket_id"]: row["_ab_updated_at"] for row in audits} == {
        n: T0 + n for n in (0, 2, 3, 4)
    }
    assert not fake_zendesk.requests_to("/api/v2/tickets/1/audits")
    sides = _rows(zendesk.SIDE_CONVERSATIONS_TABLE).to_pylist()
    assert [row["id"] for row in sides] == ["side-0", "side-2", "side-3", "side-4"]
    assert json.loads(sides[0]["participants"][0]) == {"email": "a@example.edu"}
    audit_pages = fake_zendesk.requests_to("/api/v2/tickets/0/audits")
    assert _query(audit_pages[0]) == {"per_page": "2"}


@pytest.mark.parametrize(
    ("table", "name", "status"),
    [
        (zendesk.TICKET_AUDITS_PER_TICKET_TABLE, "audits", 404),
        (zendesk.TICKET_AUDITS_PER_TICKET_TABLE, "audits", 403),
        (zendesk.SIDE_CONVERSATIONS_TABLE, "side_conversations", 422),
    ],
)
def test_a_ticket_refused_its_records_is_skipped(
    fake_zendesk: FakeZendesk, table: str, name: str, status: int
) -> None:
    """E.g. deleted after the export listed it, or gated by plan or brand."""
    fake_zendesk.refused[2, name] = status
    rows = _rows(table)
    assert sorted(rows.column("ticket_id").to_pylist()) == [0, 1, 3, 4]


def test_any_other_refusal_fails_the_load(fake_zendesk: FakeZendesk) -> None:
    fake_zendesk.refused[2, "audits"] = 410
    with pytest.raises(Exception, match="410"):
        _rows(zendesk.TICKET_AUDITS_PER_TICKET_TABLE)


def test_an_export_repeating_its_next_url_fails() -> None:
    """A page that is all one second would otherwise be read forever."""
    paginator = zendesk.ExportPaginator("next_page", {})
    page = requests.Response()
    page.url = f"{API_URL}/api/v2/incremental/ticket_metric_events"
    page._content = json.dumps(  # noqa: SLF001
        {"next_page": f"{page.url}?start_time={T0}", "end_of_stream": False}
    ).encode()
    paginator.update_state(page, [{"id": 1}])
    with pytest.raises(ValueError, match="same next URL"):
        paginator.update_state(page, [{"id": 1}])


def test_per_ticket_tables_start_30_days_back_by_default(
    fake_zendesk: FakeZendesk,
) -> None:
    source = zendesk.zendesk_source(api_url=API_URL)
    list(source.resources[zendesk.SIDE_CONVERSATIONS_TABLE])
    first = fake_zendesk.requests_to("/api/v2/incremental/tickets/cursor")[0]
    expected = datetime.now(tz=UTC) - zendesk.PER_TICKET_DEFAULT_LOOKBACK
    assert abs(int(_query(first)["start_time"]) - expected.timestamp()) < 60  # noqa: PLR2004


def test_a_number_column_refuses_a_boolean() -> None:
    with pytest.raises(ValueError, match=r"__topics\.id: expected a number"):
        zendesk.to_arrow(zendesk.TOPICS_TABLE, [{"id": True}])
