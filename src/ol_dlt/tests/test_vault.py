"""Tests for Vault credential resolution."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import hvac
import pytest
import requests

from ol_dlt import vault


@pytest.fixture(autouse=True)
def _clear_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    vault._CREDENTIAL_CACHE.clear()  # noqa: SLF001
    monkeypatch.setattr(vault, "_KUBERNETES_LOGINS", [])


class FakeVaultClient:
    """Records reads and returns a canned database-credentials response.

    ``read_delay`` widens the window between a cache miss and the cache write,
    which is what a real network round-trip to Vault does. Without it a fake
    read returns so fast that a racing thread is never actually scheduled
    inside the window, and a concurrency test passes whether or not the code
    under test is correct.
    """

    def __init__(
        self,
        response: Any = None,  # noqa: ANN401
        error: Exception | None = None,
        read_delay: float = 0.0,
    ) -> None:
        self.response = response
        self.error = error
        self.read_delay = read_delay
        self.reads: list[str] = []

    def read(self, path: str) -> Any:  # noqa: ANN401
        self.reads.append(path)
        if self.read_delay:
            time.sleep(self.read_delay)
        if self.error:
            raise self.error
        return self.response


def _credentials_response(lease_duration: int = 3600) -> dict[str, Any]:
    return {
        "lease_duration": lease_duration,
        "data": {
            "username": "v-user-1",
            "password": "v-pass-1",  # pragma: allowlist secret
        },
    }


def test_vault_address_prefers_the_explicit_env_var(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VAULT_ADDR", "https://vault.example.test")
    assert vault.vault_address() == "https://vault.example.test"


def test_vault_address_for_dev_points_at_qa(monkeypatch: pytest.MonkeyPatch) -> None:
    """Local development must never reach production Vault by default."""
    monkeypatch.delenv("VAULT_ADDR", raising=False)
    monkeypatch.setenv("DAGSTER_ENVIRONMENT", "dev")
    assert vault.vault_address() == "https://vault-qa.odl.mit.edu"


def test_vault_address_follows_the_dagster_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("VAULT_ADDR", raising=False)
    monkeypatch.setenv("DAGSTER_ENVIRONMENT", "production")
    assert vault.vault_address() == "https://vault-production.odl.mit.edu"


def test_reads_the_readonly_credentials_path(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeVaultClient(_credentials_response())
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    assert vault.read_database_credentials("postgres-keycloak") == (
        "v-user-1",
        "v-pass-1",
    )
    assert client.reads == ["postgres-keycloak/creds/readonly"]


def test_credentials_are_cached_within_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeVaultClient(_credentials_response(lease_duration=3600))
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    vault.read_database_credentials("postgres-keycloak")
    vault.read_database_credentials("postgres-keycloak")
    # One lease serves every table in a run rather than one lease per table.
    assert len(client.reads) == 1


def test_credentials_are_refetched_once_the_lease_is_half_spent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A code-location pod outlives any single lease, so the cache must expire."""
    client = FakeVaultClient(_credentials_response(lease_duration=100))
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    clock = [1000.0]
    monkeypatch.setattr(vault.time, "monotonic", lambda: clock[0])

    vault.read_database_credentials("postgres-keycloak")
    clock[0] += 60  # past 50% of the 100s lease
    vault.read_database_credentials("postgres-keycloak")
    assert len(client.reads) == 2  # noqa: PLR2004


def test_concurrent_callers_share_one_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parallel extraction must not open a lease per worker.

    Extraction is single-threaded today, but the cache's whole purpose is
    "one lease per run", so it should not quietly depend on that.
    """
    client = FakeVaultClient(
        _credentials_response(lease_duration=3600), read_delay=0.05
    )
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    start = threading.Barrier(8)

    def _fetch() -> tuple[str, str]:
        start.wait()  # maximize the odds of a check-then-act overlap
        return vault.read_database_credentials("postgres-keycloak")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = [
            future.result() for future in [pool.submit(_fetch) for _ in range(8)]
        ]

    assert len(client.reads) == 1
    assert set(results) == {("v-user-1", "v-pass-1")}


def test_a_response_without_credentials_names_the_likely_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-database mount must not surface as a bare KeyError."""
    kv_v2_shaped = {"lease_duration": 0, "data": {"data": {"foo": "bar"}}}
    monkeypatch.setattr(
        vault, "_authenticated_client", lambda: FakeVaultClient(kv_v2_shaped)
    )
    with pytest.raises(RuntimeError, match="database secrets-engine mount"):
        vault.read_database_credentials("secret-data")


def test_a_denied_path_names_the_policy_to_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeVaultClient(error=hvac.exceptions.Forbidden("denied"))
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    with pytest.raises(RuntimeError, match="dagster_server_policy.hcl"):
        vault.read_database_credentials("postgres-keycloak")


def test_a_missing_path_is_reported_clearly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(vault, "_authenticated_client", lambda: FakeVaultClient(None))
    with pytest.raises(RuntimeError, match="Vault path not found"):
        vault.read_database_credentials("postgres-nonexistent")


def test_no_kubernetes_token_and_no_vault_token_fails_loudly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,  # noqa: ANN401
) -> None:
    monkeypatch.setattr(vault, "K8S_SERVICE_ACCOUNT_TOKEN", tmp_path / "absent")
    monkeypatch.delenv("VAULT_TOKEN", raising=False)
    with pytest.raises(RuntimeError, match="No Vault Kubernetes service-account token"):
        vault._authenticated_client()  # noqa: SLF001


class FakeKvV1Client:
    """Stands in for ``hvac.Client`` with only ``secrets.kv.v1.read_secret``."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.reads: list[tuple[str, str]] = []
        self.secrets = self
        self.kv = self
        self.v1 = self

    def read_secret(self, path: str, mount_point: str) -> dict[str, Any]:
        self.reads.append((mount_point, path))
        if self.error:
            raise self.error
        return {"data": {"id": "cid"}, "lease_duration": 2764800}


def test_read_kv_secret_returns_the_secret_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeKvV1Client()
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    assert vault.read_kv_secret("secret-data", "pipelines/x") == {"id": "cid"}
    assert client.reads == [("secret-data", "pipelines/x")]


class FakeKvV2Client:
    """Stands in for ``hvac.Client`` with only ``secrets.kv.v2.read_secret_version``."""

    def __init__(self) -> None:
        self.reads: list[tuple[str, str]] = []
        self.secrets = self
        self.kv = self
        self.v2 = self

    def read_secret_version(
        self,
        path: str,
        mount_point: str,
        raise_on_deleted_version: bool,  # noqa: FBT001
    ) -> dict[str, Any]:
        assert raise_on_deleted_version
        self.reads.append((mount_point, path))
        return {"data": {"data": {"api_key": "k"}, "metadata": {"version": 3}}}


def test_read_kv_secret_unwraps_a_v2_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeKvV2Client()
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    assert vault.read_kv_secret("secret-global", "mailgun", kv_version=2) == {
        "api_key": "k"
    }
    assert client.reads == [("secret-global", "mailgun")]


def test_read_kv_secret_policy_denial_points_at_the_policy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeKvV1Client(error=hvac.exceptions.Forbidden("denied"))
    monkeypatch.setattr(vault, "_authenticated_client", lambda: client)
    with pytest.raises(RuntimeError, match="dagster_server_policy.hcl"):
        vault.read_kv_secret("secret-data", "pipelines/x")


class FakeKubernetesVault:
    """Stands in for ``hvac.Client``, counting logins and revocations.

    ``login_delay`` widens the window between finding no login and storing one,
    for the same reason ``FakeVaultClient`` has a ``read_delay``.
    """

    def __init__(self, ttl: int) -> None:
        self.ttl = ttl
        self.login_delay = 0.0
        self.logins = 0
        self.revoked: list[str] = []
        self.revoke_error: Exception | None = None
        self.revoke_attempts: list[tuple[str, float | None]] = []

    def client(
        self, url: str, token: str | None = None, timeout: float | None = None
    ) -> SimpleNamespace:
        client = SimpleNamespace(url=url, token=token)

        def login(**_kwargs: object) -> dict[str, Any]:
            time.sleep(self.login_delay)
            self.logins += 1
            client.token = f"login-{self.logins}"
            return {"auth": {"lease_duration": self.ttl}}

        def revoke_self() -> None:
            self.revoke_attempts.append((client.token, timeout))
            if self.revoke_error:
                raise self.revoke_error
            self.revoked.append(client.token)

        client.auth = SimpleNamespace(
            kubernetes=SimpleNamespace(login=login),
            token=SimpleNamespace(revoke_self=revoke_self),
        )
        client.is_authenticated = lambda: client.token not in self.revoked
        client.read = lambda _path: {
            "lease_duration": 32 * 24 * 3600,
            "data": {"username": f"user-of-{client.token}", "password": "p"},
        }
        client.secrets = SimpleNamespace(
            kv=SimpleNamespace(
                v1=SimpleNamespace(read_secret=lambda **_kwargs: {"data": {}})
            )
        )
        return client


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(vault, "time", SimpleNamespace(monotonic=lambda: clock.now))
    return clock


@pytest.fixture
def kubernetes_vault(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> FakeKubernetesVault:
    """Run as a pod does, with a login that lasts an hour."""
    token_path = tmp_path / "token"
    token_path.write_text("a-jwt")
    fake = FakeKubernetesVault(ttl=3600)
    monkeypatch.setattr(vault, "K8S_SERVICE_ACCOUNT_TOKEN", token_path)
    monkeypatch.setattr(vault.hvac, "Client", fake.client)
    return fake


def test_a_process_shares_one_kubernetes_login_and_revokes_it_at_exit(
    kubernetes_vault: FakeKubernetesVault,
) -> None:
    for mount in ("postgres-keycloak", "postgres-learn", "mariadb-xpro"):
        vault.read_database_credentials(mount)
    assert kubernetes_vault.logins == 1
    assert kubernetes_vault.revoked == []

    vault._revoke_logins()  # noqa: SLF001
    assert kubernetes_vault.revoked == ["login-1"]


def test_credentials_are_not_cached_past_the_login_that_issued_them(
    kubernetes_vault: FakeKubernetesVault, clock: SimpleNamespace
) -> None:
    """Vault revokes them with the login, long before their own 32-day lease."""
    assert vault.read_database_credentials("pg")[0] == "user-of-login-1"
    clock.now += 1799
    assert vault.read_database_credentials("pg")[0] == "user-of-login-1"
    clock.now += 2
    assert vault.read_database_credentials("pg")[0] == "user-of-login-2"

    # The first login has half its TTL left, and may have credentials in use.
    vault._revoke_logins()  # noqa: SLF001
    assert kubernetes_vault.revoked == ["login-1", "login-2"]


def test_expired_logins_are_not_revoked_at_exit(
    kubernetes_vault: FakeKubernetesVault, clock: SimpleNamespace
) -> None:
    for _ in range(5):
        vault.read_database_credentials("pg")
        clock.now += 3601
    vault.read_database_credentials("pg")

    vault._revoke_logins()  # noqa: SLF001
    assert kubernetes_vault.revoked == ["login-6"]


def test_a_login_vault_no_longer_accepts_is_replaced_with_its_credentials(
    kubernetes_vault: FakeKubernetesVault,
) -> None:
    vault.read_database_credentials("pg")
    kubernetes_vault.revoked.append("login-1")

    assert vault.read_database_credentials("other")[0] == "user-of-login-2"
    assert vault.read_database_credentials("pg")[0] == "user-of-login-2"


def test_kv_and_database_reads_at_once_share_one_login(
    kubernetes_vault: FakeKubernetesVault,
) -> None:
    kubernetes_vault.login_delay = 0.05
    start = threading.Barrier(2)

    def _read(read: Any, *args: str) -> None:  # noqa: ANN401
        start.wait()
        read(*args)

    with ThreadPoolExecutor(max_workers=2) as pool:
        for future in [
            pool.submit(_read, vault.read_kv_secret, "secret-data", "x"),
            pool.submit(_read, vault.read_database_credentials, "pg"),
        ]:
            future.result()

    assert kubernetes_vault.logins == 1


@pytest.mark.parametrize(
    ("error", "attempts"),
    [
        # Vault answered, so the next login is still worth trying.
        (hvac.exceptions.Forbidden("denied"), ["login-1", "login-2"]),
        (requests.ConnectTimeout("no answer"), ["login-1"]),
    ],
)
def test_a_failed_revocation_does_not_raise_or_stall_the_exit(
    kubernetes_vault: FakeKubernetesVault,
    clock: SimpleNamespace,
    error: Exception,
    attempts: list[str],
) -> None:
    vault.read_database_credentials("pg")
    clock.now += 1801
    vault.read_database_credentials("pg")
    kubernetes_vault.revoke_error = error

    vault._revoke_logins()  # noqa: SLF001
    assert kubernetes_vault.revoke_attempts == [
        (login, vault.REVOKE_TIMEOUT_SECONDS) for login in attempts
    ]
