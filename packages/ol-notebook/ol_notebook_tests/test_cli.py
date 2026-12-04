import json
import os
import shutil
import subprocess
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import ol_notebook.cli as cli
import pytest

API = "/services/notebook-publisher/api/notebooks"
NOTEBOOK = """\
# /// script
# dependencies = ["marimo"]
# ///
import marimo

app = marimo.App()
"""
STATUS = {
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
    "events": ["Started container marimo"],
    "logs": "[marimo] serving\n",
}


@dataclass
class FakePublisher:
    """Answers scripted responses and records every request it gets."""

    responses: dict[tuple[str, str], tuple[int, Any, dict[str, str]]] = field(
        default_factory=dict
    )
    requests: list[dict[str, Any]] = field(default_factory=list)
    base_url: str = ""

    def respond(
        self,
        method: str,
        path: str,
        code: int,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.responses[(method, path)] = (code, body, headers or {})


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
            code, body, headers = fake.responses.get(
                (self.command, self.path), (500, {"detail": "unscripted"}, {})
            )
            payload = b"" if body is None else json.dumps(body).encode()
            self.send_response(code)
            for key, value in headers.items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        # BaseHTTPRequestHandler dispatches to do_<METHOD>.
        do_GET = do_POST = do_PUT = do_DELETE = _handle  # noqa: N815

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    fake.base_url = f"http://127.0.0.1:{server.server_port}"
    # The real publisher_url refuses http; it's tested on its own below.
    monkeypatch.setattr(cli, "publisher_url", lambda: fake.base_url + API)
    monkeypatch.setenv("JUPYTERHUB_API_TOKEN", "server-token")
    yield fake
    server.shutdown()


@pytest.fixture
def fake_marimo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Put a `marimo` on PATH whose `check` exits with $FAKE_MARIMO_EXIT."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    marimo = bin_dir / "marimo"
    marimo.write_text('#!/bin/sh\necho "checked $2"\nexit "${FAKE_MARIMO_EXIT:-0}"\n')
    marimo.chmod(0o755)
    git = shutil.which("git")
    assert git
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{Path(git).parent}")
    return marimo


@pytest.fixture
def notebook(tmp_path: Path) -> Path:
    path = tmp_path / "work" / "report.py"
    path.parent.mkdir()
    path.write_text(NOTEBOOK)
    return path


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(  # noqa: S603
        ["git", *args],  # noqa: S607
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_CONFIG_GLOBAL": "/dev/null"},
    ).stdout.strip()


def _commit(repo: Path, remote: str) -> str:
    _git(repo, "init", "-q")
    _git(repo, "remote", "add", "origin", remote)
    _git(repo, "add", ".")
    _git(
        repo,
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.com",
        "commit",
        "-qm",
        "notebook",
    )
    return _git(repo, "rev-parse", "HEAD")


@pytest.mark.parametrize(
    "api_url",
    ["https://nb.example/hub/api", "https://nb.example/hub/api/"],
)
def test_publisher_url_from_hub_api_url(
    api_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUPYTERHUB_API_URL", api_url)
    assert cli.publisher_url() == f"https://nb.example{API}"


def test_publisher_url_refuses_http(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JUPYTERHUB_API_URL", "http://hub:8081/hub/api")
    with pytest.raises(cli.PublisherError, match="not HTTPS"):
        cli.publisher_url()


@pytest.mark.parametrize(
    ("file_name", "expected"),
    [
        ("report.py", "report"),
        ("My Report_mo.py", "my-report"),
        ("weekly__enrollments.py", "weekly-enrollments"),
        (f"{'x' * 50}.py", "x" * 40),
    ],
)
def test_default_name(file_name: str, expected: str) -> None:
    assert cli._default_name(Path(file_name)) == expected


def test_publish_new_notebook(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    publisher.respond(
        "GET", f"{API}/report", 404, {"detail": "No notebook named report."}
    )
    publisher.respond("POST", API, 201, STATUS)

    cli.app(["publish", str(notebook)], result_action="return_value")

    get, post = publisher.requests
    assert get["method"] == "GET"
    assert post["method"] == "POST"
    assert post["authorization"] == "token server-token"
    assert post["body"] == {"name": "report", "content": NOTEBOOK}
    out = capsys.readouterr().out
    assert "Open https://apps.nb.example/report/" in out
    assert "records no git commit" in out


def test_publish_existing_notebook_updates_it(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
) -> None:
    publisher.respond("GET", f"{API}/daily", 200, STATUS)
    publisher.respond("PUT", f"{API}/daily", 200, STATUS)

    cli.app(["publish", str(notebook), "--name", "daily"], result_action="return_value")

    put = publisher.requests[-1]
    assert put["method"] == "PUT"
    assert put["body"] == {"content": NOTEBOOK}


def test_publish_records_git_provenance_without_credentials(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
) -> None:
    # pragma: allowlist nextline secret
    remote = "https://user:not-a-token@github.com/mitodl/notebooks.git"
    commit = _commit(notebook.parent, remote)
    publisher.respond(
        "GET", f"{API}/report", 404, {"detail": "No notebook named report."}
    )
    publisher.respond("POST", API, 201, STATUS)

    cli.app(["publish", str(notebook)], result_action="return_value")

    body = publisher.requests[-1]["body"]
    assert body["git_remote"] == "https://github.com/mitodl/notebooks.git"
    assert body["git_commit"] == commit


def test_uncommitted_changes_send_no_commit(notebook: Path) -> None:
    _commit(notebook.parent, "git@github.com:mitodl/notebooks.git")
    notebook.write_text(NOTEBOOK + "\n# edited\n")

    assert cli.git_provenance(notebook) == {
        "git_remote": "git@github.com:mitodl/notebooks.git"
    }


def test_ignored_notebook_sends_no_commit(notebook: Path) -> None:
    (notebook.parent / ".gitignore").write_text("report.py\n")
    _commit(notebook.parent, "git@github.com:mitodl/notebooks.git")

    assert "git_commit" not in cli.git_provenance(notebook)


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--name", "a b"], "can't be an app name"),
        (["--name", "report\n"], "can't be an app name"),
        (["--name", "logout"], "reserved"),
        ([], "can't be an app name"),  # 2024_report.py starts with a digit
    ],
)
def test_bad_names_fail_before_any_request(
    args: list[str],
    message: str,
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    notebook = tmp_path / "2024_report.py"
    notebook.write_text(NOTEBOOK)

    with pytest.raises(SystemExit):
        cli.app(["publish", str(notebook), *args], result_action="return_value")

    assert publisher.requests == []
    assert message in capsys.readouterr().err


def test_missing_file_fails_cleanly(
    publisher: FakePublisher, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit):
        cli.app(
            ["publish", str(tmp_path / "gone.py"), "--name", "gone"],
            result_action="return_value",
        )

    assert publisher.requests == []
    assert "Couldn't read" in capsys.readouterr().err


def test_gateway_timeout_says_the_publish_may_finish(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    publisher.respond(
        "GET", f"{API}/report", 404, {"detail": "No notebook named report."}
    )
    publisher.respond("POST", API, 504, {"error_msg": "upstream timed out"})

    with pytest.raises(SystemExit):
        cli.app(["publish", str(notebook)], result_action="return_value")

    assert "ol-notebook status" in capsys.readouterr().err


def test_logs_are_printed_verbatim(
    publisher: FakePublisher, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher.respond(
        "GET", f"{API}/report", 200, {**STATUS, "logs": "[bold]x[/bold] :warning:\n"}
    )

    cli.app(["logs", "report"], result_action="return_value")

    assert capsys.readouterr().out == "[bold]x[/bold] :warning:\n"


def test_someone_elses_name_fails(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    publisher.respond(
        "GET", f"{API}/report", 403, {"detail": "report was published by someone else."}
    )

    with pytest.raises(SystemExit) as exit_info:
        cli.app(["publish", str(notebook)], result_action="return_value")

    assert exit_info.value.code == 1
    assert [r["method"] for r in publisher.requests] == ["GET"]
    assert "published by someone else" in capsys.readouterr().err


def test_failed_rollout_prints_the_apps_log(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    publisher.respond(
        "GET", f"{API}/report", 404, {"detail": "No notebook named report."}
    )
    publisher.respond(
        "POST",
        API,
        422,
        {"detail": "The app didn't start.", "logs": "ModuleNotFoundError: [polars]"},
    )

    with pytest.raises(SystemExit):
        cli.app(["publish", str(notebook)], result_action="return_value")

    err = capsys.readouterr().err
    assert "The app didn't start." in err
    assert "ModuleNotFoundError: [polars]" in err


def test_redirect_is_not_followed(
    publisher: FakePublisher, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher.respond("GET", API, 302, headers={"Location": "/hub/login"})

    with pytest.raises(SystemExit):
        cli.app(["list"], result_action="return_value")

    assert [r["path"] for r in publisher.requests] == [API]
    assert "didn't accept this server's token" in capsys.readouterr().err


def test_missing_script_header_is_rejected_before_any_request(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    notebook.write_text("import marimo\n")

    with pytest.raises(SystemExit):
        cli.app(["publish", str(notebook)], result_action="return_value")

    assert publisher.requests == []
    assert "# /// script" in capsys.readouterr().err


def test_marimo_check_failure_is_rejected_before_any_request(
    publisher: FakePublisher,
    fake_marimo: Path,  # noqa: ARG001
    notebook: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FAKE_MARIMO_EXIT", "1")

    with pytest.raises(SystemExit):
        cli.app(["publish", str(notebook)], result_action="return_value")

    assert publisher.requests == []
    assert f"checked {notebook}" in capsys.readouterr().err


def test_list_status_logs_unpublish(
    publisher: FakePublisher, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher.respond("GET", API, 200, [STATUS])
    publisher.respond("GET", f"{API}/report", 200, STATUS)
    publisher.respond("DELETE", f"{API}/report", 204)

    cli.app(["list"], result_action="return_value")
    cli.app(["status", "report"], result_action="return_value")
    cli.app(["logs", "report"], result_action="return_value")
    cli.app(["unpublish", "report"], result_action="return_value")

    out = capsys.readouterr().out
    assert "report: https://apps.nb.example/report/" in out
    assert "pod: Running, ready, 0 restarts" in out
    assert "event: Started container marimo" in out
    assert "[marimo] serving" in out
    assert "Unpublished report." in out
    assert [r["method"] for r in publisher.requests] == ["GET", "GET", "GET", "DELETE"]
