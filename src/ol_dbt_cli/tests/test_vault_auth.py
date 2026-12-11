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
    return calls


def test_fetched_leases_are_revoked_at_exit(vault: dict[str, list[Any]]) -> None:
    """Each credential's StarRocks user goes when the run ends, not at the role's TTL."""
    first = _vault_auth.fetch_vault_db_credentials(VAULT, "database-starrocks", "qa", "readonly")
    _vault_auth.fetch_vault_db_credentials(VAULT, "database-starrocks", "qa", "admin", "admin")

    assert first == ("v-user1", "pw1")
    assert vault["atexit"] == [_vault_auth.revoke_db_leases]
    _vault_auth.revoke_db_leases()
    _vault_auth.revoke_db_leases()
    assert sorted(vault["revoke"]) == [
        (VAULT, "s.dev", "database-starrocks/creds/admin/lease2"),
        (VAULT, "s.dev", "database-starrocks/creds/readonly/lease1"),
    ]


def test_a_developer_token_refused_the_revoke_says_nothing(
    vault: dict[str, list[Any]], capsys: pytest.CaptureFixture[str]
) -> None:
    """Developer tokens may not revoke; their users go with the eight-hour token."""
    _vault_auth._db_leases.append((VAULT, "s.dev", "database-starrocks/creds/app/denied"))

    _vault_auth.revoke_db_leases()

    assert capsys.readouterr().err == ""
    assert vault["revoke"] == []


def test_a_lease_vault_could_not_be_reached_for_is_reported(
    vault: dict[str, list[Any]], capsys: pytest.CaptureFixture[str]
) -> None:
    """A connection failure at exit is reported, and the other leases are still revoked."""
    _vault_auth._db_leases.extend(
        [
            (VAULT, "s.dev", "database-starrocks/creds/admin/lease1"),
            (VAULT, "s.dev", "database-starrocks/creds/admin/offline"),
        ]
    )

    _vault_auth.revoke_db_leases()

    assert "Could not revoke Vault lease database-starrocks/creds/admin/offline" in capsys.readouterr().err
    assert vault["revoke"] == [(VAULT, "s.dev", "database-starrocks/creds/admin/lease1")]


def test_revoking_an_aws_token_forgets_its_leases(vault: dict[str, list[Any]]) -> None:
    """Vault revokes a token's leases with it, so there is nothing left to revoke one by one."""
    _vault_auth._aws_tokens[VAULT, "concourse-dbt-ci"] = "s.dev"
    _vault_auth.fetch_vault_db_credentials(VAULT, "database-starrocks", "ci", "admin")

    _vault_auth.revoke_aws_tokens()
    _vault_auth.revoke_db_leases()

    assert vault["revoke"] == [(VAULT, "s.dev", "self")]
