"""Vault logins are shared within a process and revoked when it exits."""

import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from ol_orchestrate.resources.secrets import vault as vault_module
from ol_orchestrate.resources.secrets.vault import Vault


class FakeVault(ThreadingHTTPServer):
    """Answers a Kubernetes login, a token lookup and a self-revocation."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), FakeVaultHandler)
        self.lock = threading.Lock()
        self.issued: list[str] = []
        self.live: set[str] = set()
        self.revoke_status = 204
        self.login_delay = 0.0
        self.revoke_delay = 0.0
        self.revocations: list[str] = []

    @property
    def addr(self) -> str:
        return f"http://127.0.0.1:{self.server_port}"


class FakeVaultHandler(BaseHTTPRequestHandler):
    server: FakeVault  # ty: ignore[incompatible-mutable-override]

    def _reply(self, status: int, body: dict[str, object] | None = None) -> None:
        payload = json.dumps(body).encode() if body is not None else b""
        self.send_response(status)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:
        assert self.path == "/v1/auth/token/lookup-self"
        live = self.headers.get("X-Vault-Token") in self.server.live
        self._reply(200 if live else 403, {"data": {}})

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        revoking = self.path == "/v1/auth/token/revoke-self"
        if revoking:
            self.server.revocations.append(self.headers["X-Vault-Token"])
        time.sleep(self.server.revoke_delay if revoking else self.server.login_delay)
        with self.server.lock:
            if revoking:
                if self.server.revoke_status == 204:
                    self.server.live.discard(self.headers["X-Vault-Token"])
                self._reply(self.server.revoke_status)
                return
            assert self.path.startswith("/v1/auth/")
            token = f"token-{len(self.server.issued)}"
            self.server.issued.append(token)
            self.server.live.add(token)
        self._reply(200, {"auth": {"client_token": token}})

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass


@pytest.fixture
def fake_vault() -> Iterator[FakeVault]:
    server = FakeVault()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture(autouse=True)
def _own_login_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    token_path = tmp_path / "token"
    token_path.write_text("a-jwt")
    monkeypatch.setattr(vault_module, "SERVICE_ACCOUNT_TOKEN_PATH", token_path)
    monkeypatch.setattr(vault_module, "_kubernetes_logins", {})


def _resource(fake_vault: FakeVault, role: str = "dagster") -> Vault:
    return Vault(vault_addr=fake_vault.addr, vault_role=role, auth_mount="k8s")


def test_copies_of_the_resource_share_one_login(fake_vault: FakeVault) -> None:
    tokens = {_resource(fake_vault).client.token for _ in range(3)}

    assert tokens == {"token-0"}
    assert fake_vault.issued == ["token-0"]


def test_threads_starting_together_share_one_login(fake_vault: FakeVault) -> None:
    fake_vault.login_delay = 0.05
    start = threading.Barrier(4)

    def _token(_: int) -> str:
        resource = _resource(fake_vault)
        start.wait()
        return resource.client.token

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert set(pool.map(_token, range(4))) == {"token-0"}
    assert fake_vault.issued == ["token-0"]


def test_another_role_gets_its_own_login(fake_vault: FakeVault) -> None:
    first = _resource(fake_vault).client.token
    second = _resource(fake_vault, role="other").client.token

    assert first != second
    vault_module._revoke_logins()
    assert fake_vault.live == set()


def test_a_login_vault_no_longer_accepts_is_replaced(fake_vault: FakeVault) -> None:
    resource = _resource(fake_vault)
    assert resource.client.token == "token-0"  # noqa: S105
    fake_vault.live.clear()

    assert resource.client.token == "token-1"  # noqa: S105
    assert _resource(fake_vault).client.token == "token-1"  # noqa: S105
    # The rejected login is dead, so only its replacement is revoked at exit.
    vault_module._revoke_logins()
    assert fake_vault.revocations == ["token-1"]


@pytest.mark.parametrize("status", [403, 503])
def test_a_refused_revocation_does_not_raise(
    fake_vault: FakeVault, status: int
) -> None:
    fake_vault.revoke_status = status
    assert _resource(fake_vault).client.is_authenticated()
    assert _resource(fake_vault, role="other").client.is_authenticated()

    vault_module._revoke_logins()
    assert len(fake_vault.revocations) == 2


def test_an_unanswered_revocation_ends_the_clean_up(
    fake_vault: FakeVault, monkeypatch: pytest.MonkeyPatch
) -> None:
    """However many logins are left, exit waits for one timeout."""
    monkeypatch.setattr(vault_module, "REVOKE_TIMEOUT_SECONDS", 0.1)
    fake_vault.revoke_delay = 0.5
    for role in ("one", "two", "three"):
        assert _resource(fake_vault, role=role).client.is_authenticated()

    vault_module._revoke_logins()
    assert len(fake_vault.revocations) == 1


def test_no_login_outlives_a_multiprocess_run(
    fake_vault: FakeVault, tmp_path: Path
) -> None:
    """One login per process, and none left, once a run's processes have exited."""
    token_path = tmp_path / "token"
    token_path.write_text("a-jwt")
    home = tmp_path / "home"
    home.mkdir()
    (home / "dagster.yaml").write_text("telemetry:\n  enabled: false\n")

    result = subprocess.run(  # noqa: S603
        [
            sys.executable,
            "-m",
            "dagster",
            "job",
            "execute",
            "-f",
            str(Path(__file__).with_name("vault_login_job.py")),
            "-j",
            "two_steps",
        ],
        env={
            **os.environ,
            "DAGSTER_HOME": str(home),
            "TEST_SA_TOKEN_PATH": str(token_path),
            "TEST_VAULT_ADDR": fake_vault.addr,
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert result.returncode == 0, result.stderr
    # The process running the job, and one for each step.
    assert len(fake_vault.issued) == 3, result.stderr
    assert fake_vault.live == set()
