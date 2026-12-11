import asyncio
import json
import os
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import ol_notebook.publisher as client
import pytest
from ol_notebook_jupyterlab import routes
from tornado.httpclient import HTTPResponse

API = "/services/notebook-publisher/api/notebooks"
NOTEBOOK = """\
# /// script
# dependencies = ["marimo"]
# ///
import marimo

app = marimo.App()
"""
STATUS: dict[str, Any] = {
    "name": "report",
    "url": "https://apps.nb.example/report/",
    "access": "keycloak",
    "revision": "8f8cf25e",
    "published_at": "2026-12-04T00:00:00+00:00",
    "phase": "Running",
    "git_remote": None,
    "git_commit": None,
    "pod_phase": "Running",
    "ready": True,
    "restarts": 0,
    "events": [],
    "logs": "",
}
NOT_FOUND = (404, {"detail": "No notebook named report."})

Fetch = Callable[..., Awaitable[HTTPResponse]]


@dataclass
class FakePublisher:
    """Answers scripted responses and records every request it gets.

    A request whose method and path are in ``hold`` waits until the event is
    set, standing in for the publisher waiting on a rollout.
    """

    responses: dict[tuple[str, str], tuple[int, Any]] = field(default_factory=dict)
    requests: list[dict[str, Any]] = field(default_factory=list)
    hold: dict[tuple[str, str], threading.Event] = field(default_factory=dict)

    def respond(self, method: str, path: str, code: int, body: Any = None) -> None:
        self.responses[(method, path)] = (code, body)


@pytest.fixture
def publisher(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakePublisher]:
    fake = FakePublisher()

    class Handler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            fake.requests.append(
                {
                    "method": self.command,
                    "path": self.path,
                    "authorization": self.headers.get("Authorization"),
                    "body": json.loads(raw) if raw else None,
                }
            )
            if event := fake.hold.get((self.command, self.path)):
                event.wait(timeout=10)
            code, body = fake.responses.get(
                (self.command, self.path), (500, {"detail": "unscripted"})
            )
            payload = b"" if body is None else json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_PUT = _handle  # noqa: N815

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_port}"
    # The real publisher_url refuses http; ol-notebook's tests cover it.
    monkeypatch.setattr(client, "publisher_url", lambda: base_url + API)
    monkeypatch.setenv("JUPYTERHUB_API_TOKEN", "server-token")
    yield fake
    for event in fake.hold.values():
        event.set()
    server.shutdown()


@pytest.fixture
def fake_marimo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Put a `marimo` on PATH whose `check` exits with $FAKE_MARIMO_EXIT."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    marimo = bin_dir / "marimo"
    marimo.write_text(
        '#!/bin/sh\necho "checked $2"\nexit "${FAKE_MARIMO_EXIT:-0}"\n',
    )
    marimo.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    return marimo


@pytest.fixture
def notebook(jp_root_dir: Path) -> Path:
    path = jp_root_dir / "work" / "report.py"
    path.parent.mkdir()
    path.write_text(NOTEBOOK)
    return path


async def _start(
    jp_fetch: Fetch, path: str = "work/report.py", name: str = "report"
) -> HTTPResponse:
    return await jp_fetch(
        "ol-notebook-jupyterlab",
        "publish",
        method="POST",
        body=json.dumps({"path": path, "name": name}),
        raise_error=False,
    )


async def _poll(
    jp_fetch: Fetch, job_id: str, until: Callable[[dict[str, Any]], bool]
) -> dict[str, Any]:
    for _ in range(200):
        response = await jp_fetch("ol-notebook-jupyterlab", "publish", job_id)
        job: dict[str, Any] = json.loads(response.body)
        if until(job):
            return job
        await asyncio.sleep(0.05)
    msg = f"the job never got there: {job}"
    raise AssertionError(msg)


def _finished(job: dict[str, Any]) -> bool:
    return job["state"] in {"published", "failed"}


async def test_default_name(jp_fetch: Fetch, jp_root_dir: Path) -> None:
    (jp_root_dir / "Weekly Report_mo.py").write_text(NOTEBOOK)

    response = await jp_fetch(
        "ol-notebook-jupyterlab",
        "default-name",
        params={"path": "Weekly Report_mo.py"},
    )

    assert json.loads(response.body) == {"name": "weekly-report"}


async def test_publish_new_notebook(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond("GET", f"{API}/report", *NOT_FOUND)
    publisher.respond("POST", API, 201, STATUS)

    response = await _start(jp_fetch)

    assert response.code == 202
    started = json.loads(response.body)
    assert started["state"] == "checking"
    job = await _poll(jp_fetch, started["id"], _finished)
    assert job["state"] == "published"
    assert job["url"] == "https://apps.nb.example/report/"
    assert job["updated"] is False
    assert job["git_commit_recorded"] is False
    get, post = publisher.requests
    assert get["method"] == "GET"
    assert post["authorization"] == "token server-token"
    assert post["body"] == {"name": "report", "content": NOTEBOOK}


async def test_publish_reports_progress_while_the_app_starts(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond("GET", f"{API}/report", 200, STATUS)
    publisher.respond("PUT", f"{API}/report", 200, STATUS)
    rollout = publisher.hold[("PUT", f"{API}/report")] = threading.Event()

    started = json.loads((await _start(jp_fetch)).body)
    waiting = await _poll(
        jp_fetch, started["id"], lambda job: job["state"] == "publishing"
    )
    rollout.set()
    job = await _poll(jp_fetch, started["id"], _finished)

    assert waiting["updated"] is True
    assert waiting["url"] is None
    assert job["state"] == "published"
    assert publisher.requests[-1]["method"] == "PUT"
    assert publisher.requests[-1]["body"] == {"content": NOTEBOOK}


async def test_publish_of_a_name_in_progress_is_refused(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond("GET", f"{API}/report", *NOT_FOUND)
    publisher.respond("POST", API, 201, STATUS)
    rollout = publisher.hold[("POST", API)] = threading.Event()
    first = json.loads((await _start(jp_fetch)).body)
    await _poll(jp_fetch, first["id"], lambda job: job["state"] == "publishing")

    second = await _start(jp_fetch)
    rollout.set()
    await _poll(jp_fetch, first["id"], _finished)
    third = await _start(jp_fetch)

    assert second.code == 409
    assert "already being published" in json.loads(second.body)["message"]
    assert third.code == 202


async def test_failed_rollout_reports_the_apps_log(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond("GET", f"{API}/report", *NOT_FOUND)
    publisher.respond(
        "POST",
        API,
        422,
        {"detail": "The app didn't start.", "logs": "ModuleNotFoundError: polars"},
    )

    started = json.loads((await _start(jp_fetch)).body)
    job = await _poll(jp_fetch, started["id"], _finished)

    assert job["state"] == "failed"
    assert "The app didn't start." in job["message"]
    assert "ModuleNotFoundError: polars" in job["message"]


async def test_someone_elses_name_fails_before_the_check(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond(
        "GET", f"{API}/report", 403, {"detail": "report was published by someone else."}
    )

    started = json.loads((await _start(jp_fetch)).body)
    job = await _poll(jp_fetch, started["id"], _finished)

    assert job["state"] == "failed"
    assert job["updated"] is None
    assert "published by someone else" in job["message"]
    assert [r["method"] for r in publisher.requests] == ["GET"]


async def test_marimo_check_failure_fails_the_job(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    publisher.respond("GET", f"{API}/report", *NOT_FOUND)
    monkeypatch.setenv("FAKE_MARIMO_EXIT", "1")

    started = json.loads((await _start(jp_fetch)).body)
    job = await _poll(jp_fetch, started["id"], _finished)

    assert job["state"] == "failed"
    assert f"checked {notebook}" in job["message"]
    assert [r["method"] for r in publisher.requests] == ["GET"]


async def test_unexpected_error_fails_the_job(
    jp_fetch: Fetch,
    publisher: FakePublisher,  # noqa: ARG001
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Not a PublisherError: request() reads the token with os.environ[...].
    monkeypatch.delenv("JUPYTERHUB_API_TOKEN")

    started = json.loads((await _start(jp_fetch)).body)
    job = await _poll(jp_fetch, started["id"], _finished)

    assert job["state"] == "failed"
    assert "JUPYTERHUB_API_TOKEN" in job["message"]


async def test_reply_without_a_url_fails_the_job(
    jp_fetch: Fetch,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond("GET", f"{API}/report", *NOT_FOUND)
    publisher.respond("POST", API, 201)  # an empty body

    started = json.loads((await _start(jp_fetch)).body)
    job = await _poll(jp_fetch, started["id"], _finished)

    assert job["state"] == "failed"
    assert "unexpectedly" in job["message"]
    assert job["finished_at"] is not None


async def test_old_finished_jobs_are_pruned(
    jp_fetch: Fetch,
    jp_serverapp: Any,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,  # noqa: ARG001
) -> None:
    publisher.respond("GET", f"{API}/report", *NOT_FOUND)
    publisher.respond("POST", API, 201, STATUS)
    jobs = jp_serverapp.web_app.settings[routes.JOBS_SETTING]
    old = routes.PublishJob(path="work/report.py", name="old", state="published")
    old.finished_at = time.time() - routes.FINISHED_JOB_TTL_SECONDS - 1
    recent = routes.PublishJob(path="work/report.py", name="recent", state="failed")
    recent.finished_at = time.time()
    jobs.update({old.id: old, recent.id: recent})

    started = json.loads((await _start(jp_fetch)).body)
    await _poll(jp_fetch, started["id"], _finished)

    assert old.id not in jobs
    assert recent.id in jobs


@pytest.mark.parametrize(
    ("path", "name", "code", "message"),
    [
        ("work/report.py", "Report", 400, "can't be an app name"),
        ("work/report.py", "logout", 400, "reserved"),
        ("../outside.py", "report", 404, "No file"),
        ("work/escape.py", "report", 404, "No file"),
        ("work/missing.py", "report", 404, "No file"),
        ("work/notes.txt", "report", 400, "isn't a marimo notebook"),
    ],
)
async def test_bad_requests_send_nothing(
    path: str,
    name: str,
    code: int,
    message: str,
    jp_fetch: Fetch,
    publisher: FakePublisher,
    notebook: Path,
) -> None:
    (notebook.parent / "notes.txt").write_text(NOTEBOOK)
    outside = notebook.parent.parent.parent / "outside.py"
    outside.write_text(NOTEBOOK)
    (notebook.parent / "escape.py").symlink_to(outside)

    response = await _start(jp_fetch, path=path, name=name)

    assert response.code == code
    assert message in json.loads(response.body)["message"]
    assert publisher.requests == []


async def test_unknown_job_is_not_found(jp_fetch: Fetch) -> None:
    response = await jp_fetch(
        "ol-notebook-jupyterlab", "publish", "0" * 32, raise_error=False
    )

    assert response.code == 404


async def test_endpoints_require_authentication(
    jp_fetch: Fetch,
    notebook: Path,  # noqa: ARG001
) -> None:
    # A GET, so an XSRF check can't be what refuses it.
    response = await jp_fetch(
        "ol-notebook-jupyterlab",
        "default-name",
        params={"path": "work/report.py"},
        headers={"Authorization": ""},
        raise_error=False,
    )

    assert response.code == 403
