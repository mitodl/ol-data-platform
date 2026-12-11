"""Tests for the revocation of the Vault database leases ol-dbt takes."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import hvac
import pytest
import requests

from ol_dbt_cli.commands import _vault_auth

VAULT = "https://vault-qa.odl.mit.edu"


@pytest.fixture
def vault(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    """Stand in for Vault: each read issues a numbered lease, and calls are recorded."""
    calls: dict[str, list[Any]] = {"read": [], "revoke": [], "atexit": []}

    def client(url: str, token: str | None = None) -> SimpleNamespace:
        def read(path: str) -> dict[str, Any]:
            calls["read"].append((url, token, path))
            number = len(calls["read"])
            return {
                "lease_id": f"{path}/lease{number}",
                "data": {"username": f"v-user{number}", "password": f"pw{number}"},  # pragma: allowlist secret
            }

        def revoke_lease(lease_id: str) -> None:
            if lease_id.endswith("denied"):
                raise hvac.exceptions.Forbidden("permission denied")
            if lease_id.endswith("offline"):
                raise requests.ConnectionError("Vault unreachable")
            if lease_id.endswith("malformed"):
                raise ValueError("unexpected response")
            calls["revoke"].append((url, token, lease_id))

        def revoke_self() -> None:
            calls["revoke"].append((url, token, "self"))

        return SimpleNamespace(
            read=read,
            sys=SimpleNamespace(revoke_lease=revoke_lease),
            auth=SimpleNamespace(token=SimpleNamespace(revoke_self=revoke_self)),
        )

    monkeypatch.setattr(_vault_auth, "_vault_client", client)
    monkeypatch.setattr(_vault_auth, "load_vault_token", lambda *_: "s.dev")
    monkeypatch.setattr(_vault_auth, "_db_leases", [])
    monkeypatch.setattr(_vault_auth, "_aws_tokens", {})
    monkeypatch.setattr(_vault_auth.atexit, "register", lambda func: calls["atexit"].append(func))
    monkeypatch.setattr(_vault_auth, "_exit_on_sigterm", lambda: calls["atexit"].append("sigterm"))
    return calls


def _lease(lease_id: str, *, developer: bool = False) -> Any:
    return _vault_auth._DbLease(VAULT, "s.dev", f"database-starrocks/creds/{lease_id}", developer)


def test_fetched_leases_are_revoked_at_exit(vault: dict[str, list[Any]]) -> None:
    """Each credential's StarRocks user goes when the run ends, not at the role's TTL."""
    first = _vault_auth.fetch_vault_db_credentials(VAULT, "database-starrocks", "qa", "readonly")
    _vault_auth.fetch_vault_db_credentials(VAULT, "database-starrocks", "qa", "admin", "admin")

    assert first == ("v-user1", "pw1")
    assert vault["atexit"] == [_vault_auth.revoke_db_leases, "sigterm"]
    assert [lease.developer for lease in _vault_auth._db_leases] == [True, False]
    _vault_auth.revoke_db_leases()
    _vault_auth.revoke_db_leases()
    assert sorted(vault["revoke"]) == [
        (VAULT, "s.dev", "database-starrocks/creds/admin/lease2"),
        (VAULT, "s.dev", "database-starrocks/creds/readonly/lease1"),
    ]


@pytest.mark.parametrize(("developer", "reported"), [(True, False), (False, True)])
def test_a_refused_revoke_is_reported_unless_the_token_is_a_developers(
    vault: dict[str, list[Any]], capsys: pytest.CaptureFixture[str], *, developer: bool, reported: bool
) -> None:
    """Developer tokens may not revoke and their users go in eight hours; an admin user lasts a month."""
    _vault_auth._db_leases.append(_lease("app/denied", developer=developer))

    _vault_auth.revoke_db_leases()

    assert ("Could not revoke Vault lease" in capsys.readouterr().err) is reported
    assert vault["revoke"] == []


@pytest.mark.parametrize("failure", ["offline", "malformed"])
def test_a_failed_revoke_is_reported_and_the_rest_still_revoked(
    vault: dict[str, list[Any]], capsys: pytest.CaptureFixture[str], failure: str
) -> None:
    _vault_auth._db_leases.extend([_lease("admin/lease1"), _lease(f"admin/{failure}"), _lease("admin/lease3")])

    _vault_auth.revoke_db_leases()

    assert f"Could not revoke Vault lease database-starrocks/creds/admin/{failure}" in capsys.readouterr().err
    assert sorted(call[2] for call in vault["revoke"]) == [
        "database-starrocks/creds/admin/lease1",
        "database-starrocks/creds/admin/lease3",
    ]


def test_sigterm_exits_through_the_atexit_revoke(monkeypatch: pytest.MonkeyPatch) -> None:
    """Python's default SIGTERM action skips atexit; an installed handler is kept."""
    installed: dict[int, Any] = {}
    monkeypatch.setattr(_vault_auth.signal, "getsignal", lambda _: _vault_auth.signal.SIG_DFL)
    monkeypatch.setattr(_vault_auth.signal, "signal", lambda signum, handler: installed.update({signum: handler}))

    _vault_auth._exit_on_sigterm()

    with pytest.raises(SystemExit) as exit_info:
        installed[_vault_auth.signal.SIGTERM](_vault_auth.signal.SIGTERM, None)
    assert exit_info.value.code == 128 + _vault_auth.signal.SIGTERM

    installed.clear()
    monkeypatch.setattr(_vault_auth.signal, "getsignal", lambda _: print)
    _vault_auth._exit_on_sigterm()
    assert installed == {}


def test_revoking_an_aws_token_forgets_its_leases(vault: dict[str, list[Any]]) -> None:
    """Vault revokes a token's leases with it, so there is nothing left to revoke one by one."""
    _vault_auth._aws_tokens[VAULT, "concourse-dbt-ci"] = "s.dev"
    _vault_auth.fetch_vault_db_credentials(VAULT, "database-starrocks", "ci", "admin")

    _vault_auth.revoke_aws_tokens()
    _vault_auth.revoke_db_leases()

    assert vault["revoke"] == [(VAULT, "s.dev", "self")]
