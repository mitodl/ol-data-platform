"""Vault credential resolution for ol_dlt sources.

Pure ``hvac`` — this module must not import Dagster (see the ruff banned-api
rule in ``pyproject.toml``). It mirrors the authentication contract that
``ol_orchestrate.lib.utils.authenticate_vault`` uses in the Dagster code
locations, so a dlt pipeline resolves credentials the same way whether it runs
inside a Dagster pod or standalone:

  - In Kubernetes (the service-account token file exists): Vault Kubernetes
    auth with the role/mount from ``DAGSTER_VAULT_ROLE`` /
    ``DAGSTER_VAULT_MOUNT``.
  - Anywhere else: an existing token from ``VAULT_TOKEN`` (e.g. after
    ``vault login`` or ``bin/starrocks-auth``).

Credentials are fetched at pipeline *run* time (never at import), and cached
for a fraction of the Vault lease so every table in a single run shares one
lease instead of opening a new one per table. A Kubernetes login is likewise shared
within the process, and revoked when it exits.
"""

import atexit
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, NamedTuple

import hvac
from requests import RequestException

logger = logging.getLogger(__name__)

K8S_SERVICE_ACCOUNT_TOKEN = Path(
    "/var/run/secrets/kubernetes.io/serviceaccount/token"  # noqa: S108
)

# Re-fetch once this fraction of the lease has elapsed. Long-lived code-location
# pods outlive any single lease, so a process-lifetime cache would eventually
# hand out revoked credentials.
_LEASE_USE_FRACTION = 0.5

# Vault may be unreachable when the process exits, and the pod is waiting to stop.
REVOKE_TIMEOUT_SECONDS = 5


class _KubernetesLogin(NamedTuple):
    replace_at: float
    expires_at: float
    client: hvac.Client


# This process's Kubernetes logins that may still be live; the last is the one in
# use. Shared because a login left behind stays valid for the role's whole TTL.
_KUBERNETES_LOGINS: list[_KubernetesLogin] = []

# (mount, role) -> (expires_at_monotonic, username, password)
_CREDENTIAL_CACHE: dict[tuple[str, str], tuple[float, str, str]] = {}

# Guards the check-then-fetch on both of the above; reentrant because issuing
# credentials may need a login. Extraction is single-threaded today
# (``workers = 1`` in .dlt/config.toml), so nothing races for this lock — but
# that setting lives in another file for an unrelated reason (a dlt injectable-
# context bug), and raising it would otherwise silently turn "one lease per
# run" into "one lease per worker".
_VAULT_LOCK = threading.RLock()


def vault_address() -> str:
    """Return the Vault address for the current environment.

    Mirrors ``ol_orchestrate.lib.constants.VAULT_ADDRESS``: ``VAULT_ADDR`` wins,
    otherwise it is derived from ``DAGSTER_ENVIRONMENT`` (``dev`` points at QA
    so local development never touches production Vault).
    """
    explicit = os.getenv("VAULT_ADDR")
    if explicit:
        return explicit
    environment = os.getenv("DAGSTER_ENVIRONMENT", "dev")
    if environment == "dev":
        environment = "qa"
    return f"https://vault-{environment}.odl.mit.edu"


def _revoke_logins() -> None:
    """Revoke this process's logins, and the database credentials issued under them.

    Stops at the first request Vault doesn't answer, so that an outage delays the
    exit by one timeout and not by one for each login.
    """
    for login in _KUBERNETES_LOGINS:
        if login.expires_at <= time.monotonic():
            continue
        client = hvac.Client(
            url=login.client.url,
            token=login.client.token,
            timeout=REVOKE_TIMEOUT_SECONDS,
        )
        try:
            client.auth.token.revoke_self()
        except hvac.exceptions.VaultError as exc:
            logger.warning("Could not revoke a Vault login: %s", exc)
        except RequestException as exc:
            logger.warning("Vault did not answer; leaving logins to expire: %s", exc)
            return


atexit.register(_revoke_logins)


def _kubernetes_client() -> hvac.Client:
    """Return this process's Kubernetes login, made on first use.

    A login Vault no longer accepts is replaced, and the credentials it issued are
    forgotten because Vault revoked them with it. A login past half its TTL is
    replaced too, so that credentials issued under it always have at least that long
    left. That one is still revoked at exit, not before: they may be in use.
    """
    with _VAULT_LOCK:
        if _KUBERNETES_LOGINS:
            current = _KUBERNETES_LOGINS[-1]
            if time.monotonic() < current.replace_at:
                if current.client.is_authenticated():
                    return current.client
                _KUBERNETES_LOGINS.pop()
                # Older logins' credentials left the cache at their replace_at.
                _CREDENTIAL_CACHE.clear()
        client = hvac.Client(url=vault_address())
        response = client.auth.kubernetes.login(
            role=os.getenv("DAGSTER_VAULT_ROLE", "dagster"),
            jwt=K8S_SERVICE_ACCOUNT_TOKEN.read_text(),
            use_token=True,
            mount_point=os.getenv("DAGSTER_VAULT_MOUNT", "k8s-data"),
        )
        ttl = response["auth"]["lease_duration"]
        now = time.monotonic()
        _KUBERNETES_LOGINS[:] = [
            *(login for login in _KUBERNETES_LOGINS if login.expires_at > now),
            _KubernetesLogin(now + ttl * _LEASE_USE_FRACTION, now + ttl, client),
        ]
        return client


def _authenticated_client() -> hvac.Client:
    """Return an authenticated Vault client (Kubernetes auth, else token)."""
    if K8S_SERVICE_ACCOUNT_TOKEN.exists():
        return _kubernetes_client()
    client = hvac.Client(url=vault_address())
    token = os.getenv("VAULT_TOKEN")
    if not token:
        msg = (
            "No Vault Kubernetes service-account token and no VAULT_TOKEN in the "
            "environment. Authenticate first (`vault login`) or run against the "
            "dev profile, which uses the local-dev database instead of Vault."
        )
        raise RuntimeError(msg)
    client.token = token
    return client


def read_kv_secret(mount: str, path: str, *, kv_version: int = 1) -> dict[str, Any]:
    """Return the data held at a KV secret.

    Not cached: a KV secret carries no lease, and a source reads it once per
    run.

    Args:
        mount: KV mount point, e.g. ``secret-data`` (v1) or ``secret-global``
            (v2).
        path: Secret path within the mount.
        kv_version: The mount's KV engine version, 1 or 2.
    """
    client = _authenticated_client()
    try:
        if kv_version == 2:  # noqa: PLR2004
            return client.secrets.kv.v2.read_secret_version(
                path=path, mount_point=mount, raise_on_deleted_version=True
            )["data"]["data"]
        return client.secrets.kv.v1.read_secret(path=path, mount_point=mount)["data"]
    except hvac.exceptions.Forbidden as exc:
        msg = (
            f"Vault denied {mount}/{path!r} — the token's policy does not grant it. "
            "Add it to the dagster policy in ol-infrastructure "
            "(dagster_server_policy.hcl)."
        )
        raise RuntimeError(msg) from exc


def read_database_credentials(mount: str, role: str = "readonly") -> tuple[str, str]:
    """Return ``(username, password)`` from Vault's database secrets engine.

    Args:
        mount: Database secrets-engine mount point, e.g. ``postgres-keycloak``.
        role: Role to issue credentials for. ``readonly`` is the only role an
            ingestion pipeline should ever ask for.
    """
    cache_key = (mount, role)
    with _VAULT_LOCK:
        return _read_database_credentials_locked(cache_key, mount, role)


def _read_database_credentials_locked(
    cache_key: tuple[str, str], mount: str, role: str
) -> tuple[str, str]:
    """Return cached credentials, or issue and cache a fresh lease."""
    cached = _CREDENTIAL_CACHE.get(cache_key)
    if cached and time.monotonic() < cached[0]:
        return cached[1], cached[2]

    vault_path = f"{mount}/creds/{role}"
    client = _authenticated_client()
    try:
        response: dict[str, Any] | None = client.read(vault_path)
    except hvac.exceptions.Forbidden as exc:
        msg = (
            f"Vault denied {vault_path!r} — the token's policy does not grant it. "
            "Source database mounts must be added to the dagster policy in "
            "ol-infrastructure (dagster_server_policy.hcl)."
        )
        raise RuntimeError(msg) from exc
    if response is None:
        msg = f"Vault path not found: {vault_path!r} — check the mount and role name"
        raise RuntimeError(msg)

    lease_duration = int(response.get("lease_duration") or 0)
    issued = response.get("data") or {}
    username, password = issued.get("username"), issued.get("password")
    if not (username and password):
        # The realistic cause is a mount that exists but isn't a database
        # secrets engine (a KV-v2 mount, say, nests its payload under
        # data.data), which otherwise surfaces as a bare KeyError.
        msg = (
            f"Vault response from {vault_path!r} carries no username/password — "
            f"is {mount!r} a database secrets-engine mount?"
        )
        raise RuntimeError(msg)
    logger.info(
        "Issued Vault database credentials from %s (lease %ss)",
        vault_path,
        lease_duration,
    )
    use_until = time.monotonic() + lease_duration * _LEASE_USE_FRACTION
    if _KUBERNETES_LOGINS:
        # Vault revokes these credentials when the login that issued them ends.
        use_until = min(use_until, _KUBERNETES_LOGINS[-1].replace_at)
    _CREDENTIAL_CACHE[cache_key] = (
        use_until,
        username,
        password,
    )
    return username, password
