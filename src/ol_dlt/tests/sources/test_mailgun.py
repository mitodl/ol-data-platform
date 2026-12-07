"""Unit + materialization tests for the Mailgun source, against a fake API."""

import base64
import json
import runpy
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from ol_dlt import config, vault
from ol_dlt.sources import mailgun

API_KEY = "key-test"  # pragma: allowlist secret
EVENTS_START = datetime(2026, 11, 1, tzinfo=UTC)
# Well before the settle window, so every fixture event is final.
T0 = datetime(2026, 11, 2, tzinfo=UTC).timestamp()


def _event(event_id: str, timestamp: float) -> dict[str, Any]:
    return {
        "id": event_id,
        "event": "delivered",
        "timestamp": timestamp,
        "log-level": "info",
        "tags": ["welcome"],
        "message": {"headers": {"message-id": f"{event_id}@mail", "subject": "Hi"}},
    }


class FakeMailgun:
    """Serves /v3/domains and /v3/<domain>/events as Mailgun pages them.

    Domains page by ``skip``/``limit`` and report ``total_count``. Events
    return a ``paging.next`` URL on every page, the last one included, and an
    empty page past the end of the range.
    """

    def __init__(self, domains: list[str], events: dict[str, list[dict[str, Any]]]):
        self.domains = domains
        self.events = events
        self.requests: list[requests.PreparedRequest] = []

    def send(self, request: requests.PreparedRequest) -> requests.Response:
        self.requests.append(request)
        url = urlparse(str(request.url))
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        path = url.path.removeprefix("/v3/").split("/")
        if path == ["domains"]:
            skip, limit = int(params.get("skip", 0)), int(params["limit"])
            body: dict[str, Any] = {
                "total_count": len(self.domains),
                "items": [
                    {"id": f"id-{name}", "name": name, "state": "active"}
                    for name in self.domains[skip : skip + limit]
                ],
            }
        else:
            domain = path[0]
            if len(path) == 3:  # noqa: PLR2004
                params = json.loads(base64.urlsafe_b64decode(path[2]))
            body = self._events_page(url, domain, params)
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(body).encode()  # noqa: SLF001
        response.headers["Content-Type"] = "application/json"
        response.url = str(request.url)
        response.request = request
        return response

    def _events_page(
        self,
        url: Any,
        domain: str,
        params: dict[str, Any],  # noqa: ANN401
    ) -> dict[str, Any]:
        begin, end = float(params["begin"]), float(params["end"])
        limit, offset = int(params["limit"]), int(params.get("offset", 0))
        assert params["ascending"] == "yes"
        in_range = sorted(
            (e for e in self.events.get(domain, []) if begin <= e["timestamp"] < end),
            key=lambda e: e["timestamp"],
        )
        token = base64.urlsafe_b64encode(
            json.dumps({**params, "offset": offset + limit}).encode()
        ).decode()
        return {
            "items": in_range[offset : offset + limit],
            "paging": {
                "next": f"{url.scheme}://{url.netloc}/v3/{domain}/events/{token}",
                "previous": f"{url.scheme}://{url.netloc}/v3/{domain}/events/prev",
            },
        }

    def requests_to(self, path_prefix: str) -> list[requests.PreparedRequest]:
        return [
            r
            for r in self.requests
            if urlparse(str(r.url)).path.startswith(f"/v3/{path_prefix}")
        ]


@pytest.fixture
def fake_mailgun(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeMailgun]:
    api = FakeMailgun(
        domains=["mail.example.edu", "mail.example.org", "mail.example.net"],
        events={
            "mail.example.edu": [_event(f"edu-{n}", T0 + n) for n in range(5)],
            "mail.example.org": [_event("org-0", T0 + 2.5)],
        },
    )
    monkeypatch.setenv("MAILGUN_API_KEY", API_KEY)
    monkeypatch.setattr(
        requests.Session, "send", lambda _self, request, **_kw: api.send(request)
    )
    # Small pages, so a handful of fixture rows spans several of them.
    monkeypatch.setattr(mailgun, "DOMAINS_PAGE_SIZE", 1)
    monkeypatch.setattr(mailgun, "EVENTS_PAGE_SIZE", 2)
    yield api


def _query(request: requests.PreparedRequest) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}


def test_domains_page_by_skip_until_the_total(fake_mailgun: FakeMailgun) -> None:
    source = mailgun.mailgun_source(events_start=EVENTS_START)
    domains = list(source.resources[mailgun.DOMAINS_TABLE])
    assert [d["name"] for d in domains] == fake_mailgun.domains
    assert [_query(r) for r in fake_mailgun.requests_to("domains")] == [
        {"skip": "0", "limit": "1"},
        {"skip": "1", "limit": "1"},
        {"skip": "2", "limit": "1"},
    ]


def test_events_follow_paging_next_until_an_empty_page(
    fake_mailgun: FakeMailgun,
) -> None:
    source = mailgun.mailgun_source(events_start=EVENTS_START)
    events = list(source.resources[mailgun.EVENTS_TABLE])

    assert sorted(e["id"] for e in events) == sorted(
        [*(f"edu-{n}" for n in range(5)), "org-0"]
    )
    # Two full pages, a partial one, then the empty page that ends the range.
    edu = fake_mailgun.requests_to("mail.example.edu/events")
    assert len(edu) == 4  # noqa: PLR2004
    first = _query(edu[0])
    assert first["ascending"] == "yes"
    assert first["limit"] == "2"
    assert float(first["begin"]) == EVENTS_START.timestamp()
    # Later pages are the next URL as Mailgun gave it, without the first
    # request's query appended.
    assert all(not urlparse(str(r.url)).query for r in edu[1:])
    # A domain with no events costs one request.
    assert len(fake_mailgun.requests_to("mail.example.net/events")) == 1


def test_events_name_the_domain_they_were_read_from(
    fake_mailgun: FakeMailgun,
) -> None:
    source = mailgun.mailgun_source(events_start=EVENTS_START)
    by_id = {e["id"]: e for e in source.resources[mailgun.EVENTS_TABLE]}
    assert by_id["org-0"]["domain_name"] == "mail.example.org"
    assert by_id["edu-3"]["domain_name"] == "mail.example.edu"


def test_events_stop_short_of_the_settle_window(fake_mailgun: FakeMailgun) -> None:
    """Mailgun can store an event late, so the newest half hour is left for later."""
    recent = datetime.now(tz=UTC) - mailgun.EVENTS_SETTLE / 2
    fake_mailgun.events["mail.example.org"].append(
        _event("org-recent", recent.timestamp())
    )
    source = mailgun.mailgun_source(events_start=EVENTS_START)
    ids = {e["id"] for e in source.resources[mailgun.EVENTS_TABLE]}
    assert "org-recent" not in ids
    end = float(_query(fake_mailgun.requests_to("mail.example.org/events")[0])["end"])
    assert end < recent.timestamp()


def test_events_start_defaults_to_the_lookback(fake_mailgun: FakeMailgun) -> None:
    before = datetime.now(tz=UTC) - mailgun.EVENTS_DEFAULT_LOOKBACK
    list(mailgun.mailgun_source().resources[mailgun.EVENTS_TABLE])
    begin = float(
        _query(fake_mailgun.requests_to("mail.example.edu/events")[0])["begin"]
    )
    assert begin.is_integer()
    assert before.timestamp() - 1 <= begin <= before.timestamp() + 60


def test_build_source_reads_the_region_and_start_from_the_env(
    fake_mailgun: FakeMailgun, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAILGUN_API_URL", mailgun.MAILGUN_EU_API_URL)
    monkeypatch.setenv("MAILGUN_EVENTS_START", "2026-11-01T12:00:00+00:00")
    list(mailgun.build_source().resources[mailgun.EVENTS_TABLE])
    first = fake_mailgun.requests_to("mail.example.edu/events")[0]
    assert urlparse(str(first.url)).netloc == "api.eu.mailgun.net"
    assert (
        float(_query(first)["begin"])
        == (EVENTS_START + timedelta(hours=12)).timestamp()
    )


def test_an_events_start_without_an_offset_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MAILGUN_EVENTS_START", "2026-11-01T12:00:00")
    with pytest.raises(ValueError, match="UTC offset"):
        mailgun.build_source()


def test_python_dash_m_runs_one_load(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(
        mailgun.mailgun_pipeline, "run", lambda source: calls.append(source)
    )
    runpy.run_module("ol_dlt.sources.mailgun", run_name="__main__")
    assert len(calls) == 1


def test_requests_authenticate_as_api_with_the_key(fake_mailgun: FakeMailgun) -> None:
    list(mailgun.mailgun_source().resources[mailgun.DOMAINS_TABLE])
    expected = "Basic " + base64.b64encode(f"api:{API_KEY}".encode()).decode()
    assert {r.headers["Authorization"] for r in fake_mailgun.requests} == {expected}


@pytest.mark.parametrize("profile", ["qa", "production"])
def test_deployed_profiles_read_the_key_from_vault(
    fake_mailgun: FakeMailgun, monkeypatch: pytest.MonkeyPatch, profile: str
) -> None:
    monkeypatch.delenv("MAILGUN_API_KEY")
    monkeypatch.setenv("DLT_PROFILE", profile)
    reads: list[tuple[str, str, int]] = []

    def _read_kv_secret(mount: str, path: str, *, kv_version: int) -> dict[str, str]:
        reads.append((mount, path, kv_version))
        return {"api_key": "key-vault"}  # pragma: allowlist secret

    monkeypatch.setattr(vault, "read_kv_secret", _read_kv_secret)
    list(mailgun.mailgun_source().resources[mailgun.DOMAINS_TABLE])
    assert reads == [("secret-global", "mailgun", 2)]
    expected = "Basic " + base64.b64encode(b"api:key-vault").decode()
    assert fake_mailgun.requests[0].headers["Authorization"] == expected


def test_a_missing_key_fails_loudly(
    fake_mailgun: FakeMailgun, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("MAILGUN_API_KEY")
    with pytest.raises(Exception, match="MAILGUN_API_KEY"):
        list(mailgun.mailgun_source().resources[mailgun.DOMAINS_TABLE])
    assert not fake_mailgun.requests


@pytest.mark.integration
def test_the_cursor_resumes_from_the_latest_loaded_event(
    fake_mailgun: FakeMailgun, test_profile: Path
) -> None:
    """The second load starts at the newest event the first one loaded.

    Mailgun's ``begin`` is inclusive, so that event is served again, and dlt
    drops it by its id rather than appending it twice.
    """
    pipeline = config.pipeline_for("mailgun")
    info = pipeline.run(mailgun.mailgun_source(events_start=EVENTS_START))
    assert not info.has_failed_jobs
    latest = T0 + 4

    fake_mailgun.events["mail.example.org"].append(_event("org-1", T0 + 10))
    fake_mailgun.requests.clear()
    info = pipeline.run(mailgun.mailgun_source(events_start=EVENTS_START))
    assert not info.has_failed_jobs

    for domain in ("mail.example.edu", "mail.example.org"):
        first = _query(fake_mailgun.requests_to(f"{domain}/events")[0])
        assert float(first["begin"]) == latest
    events = pipeline.dataset()[mailgun.EVENTS_TABLE].arrow()
    ids = events.column("id").to_pylist()
    assert sorted(ids) == sorted([*(f"edu-{n}" for n in range(5)), "org-0", "org-1"])
    # Nested values land as JSON columns, not child tables.
    assert {"message", "tags", "log_level", "domain_name"} <= set(events.column_names)
    assert set(pipeline.default_schema.data_table_names()) == {
        mailgun.DOMAINS_TABLE,
        mailgun.EVENTS_TABLE,
    }
    domains = pipeline.dataset()[mailgun.DOMAINS_TABLE].arrow()
    assert domains.num_rows == len(fake_mailgun.domains)
