"""Vault OIDC authentication and dynamic credential helpers.

Shared by all ol-dbt commands that need Vault-issued credentials.
Tokens are cached at ~/.cache/starrocks-auth/vault-token-{env}.json so that
``bin/starrocks-auth --mode vault`` and ``ol-dbt starrocks`` share the same
authenticated session.

A job with no browser (Concourse) sets ``VAULT_AWS_AUTH_ROLE`` instead, and
logs in with the AWS credentials it already has. That token is kept in this
process only, and :func:`revoke_aws_tokens` revokes it, and with it every
database credential issued under it.

Each database credential is a Vault lease, and the database engine drops its
user only when the lease, or the Vault token that took it, ends: eight hours
for a developer token, a month for an admin one.
:func:`fetch_vault_db_credentials` records its lease and
:func:`revoke_db_leases` revokes it when the process exits, so an admin run
doesn't leave a StarRocks user behind for a month.
"""

from __future__ import annotations

import atexit
import http.server
import json
import os
import signal
import sys
import threading
import urllib.parse
import webbrowser
from pathlib import Path
from typing import Any, NamedTuple

import hvac

_VAULT_CALLBACK_PORT = 8250
_VAULT_REDIRECT_URI = f"http://localhost:{_VAULT_CALLBACK_PORT}/oidc/callback"
_VAULT_OIDC_ROLE = "developer"
_CACHE_DIR = Path(os.environ.get("XDG_CACHE_HOME", str(Path.home() / ".cache"))) / "starrocks-auth"
AWS_AUTH_ROLE_ENV_VAR = "VAULT_AWS_AUTH_ROLE"
# The generic AWS auth mount, where ol-infrastructure's Concourse worker roles live.
_AWS_AUTH_MOUNT = "aws"
# Vault address to the token AWS auth issued there, for this process's lifetime.
_aws_tokens: dict[tuple[str, str], str] = {}


class _DbLease(NamedTuple):
    """A database credential this process took, and the token that took it."""

    vault_addr: str
    token: str
    lease_id: str
    # A developer OIDC token may not revoke leases, and doesn't need to.
    developer: bool


_db_leases: list[_DbLease] = []


def _vault_client(vault_addr: str, token: str | None = None) -> hvac.Client:
    return hvac.Client(url=vault_addr, token=token)


def _oidc_callback(expected_state: str) -> str:
    """Start a one-shot HTTP server on port 8250 and return the auth code.

    Validates the returned `state` against *expected_state* -- without this,
    the local callback has no way to tell a legitimate redirect from Vault
    apart from an attacker directing the browser at
    localhost:8250/oidc/callback?code=... directly (CSRF / login mix-up).
    """
    result: dict[str, str] = {}

    class _Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002, ARG002
            pass

        def do_GET(self) -> None:
            params = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(self.path).query))
            error = params.get("error")
            if error:
                result["error"] = error
                self.send_response(400)
                self.end_headers()
                self.wfile.write(f"<h2>Vault authentication failed: {error}. You can close this tab.</h2>".encode())
            elif params.get("state") != expected_state:
                result["error"] = "state mismatch"
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"<h2>Vault authentication failed: state mismatch. You can close this tab.</h2>")
            else:
                result["code"] = params.get("code", "")
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"<h2>Vault authentication successful. You can close this tab.</h2>")
            threading.Thread(target=self.server.shutdown, daemon=True).start()

    server = http.server.HTTPServer(("localhost", _VAULT_CALLBACK_PORT), _Handler)
    server.serve_forever()
    if "error" in result:
        msg = f"Vault OIDC authentication denied: {result['error']}"
        raise RuntimeError(msg)
    code = result.get("code", "")
    if not code:
        msg = "Vault OIDC callback received no authorization code"
        raise RuntimeError(msg)
    return code


def _aws_login(vault_addr: str, role: str) -> str:
    """Log in to Vault's AWS IAM auth as *role* with the ambient AWS credentials."""
    import boto3  # noqa: PLC0415

    if (vault_addr, role) not in _aws_tokens:
        credentials = boto3.Session().get_credentials()
        if credentials is None:
            msg = f"{AWS_AUTH_ROLE_ENV_VAR} is set but no AWS credentials were found to log in to {vault_addr}"
            raise RuntimeError(msg)
        frozen = credentials.get_frozen_credentials()
        response = _vault_client(vault_addr).auth.aws.iam_login(
            frozen.access_key,
            frozen.secret_key,
            frozen.token,
            role=role,
            use_token=False,
            mount_point=_AWS_AUTH_MOUNT,
        )
        _aws_tokens[vault_addr, role] = str(response["auth"]["client_token"])
    return _aws_tokens[vault_addr, role]


def revoke_aws_tokens() -> None:
    """Revoke the tokens AWS auth issued to this process.

    Vault revokes a token's leases with it, so the StarRocks users created for
    its database credentials are dropped now rather than at their TTL.
    """
    while _aws_tokens:
        (vault_addr, _), token = _aws_tokens.popitem()
        _vault_client(vault_addr, token).auth.token.revoke_self()
        # Their leases went with the token.
        _db_leases[:] = [lease for lease in _db_leases if lease.token != token]


def revoke_db_leases() -> None:
    """Revoke the database leases this process took, so Vault drops their users now.

    Registered with atexit by :func:`fetch_vault_db_credentials`. A developer
    OIDC token may not revoke leases; its users go with the token in eight
    hours, so that refusal is silent. Any other failure is reported and leaves
    the lease to expire; the command's own result stands.
    """
    while _db_leases:
        lease = _db_leases.pop()
        try:
            _vault_client(lease.vault_addr, lease.token).sys.revoke_lease(lease.lease_id)
        except hvac.exceptions.Forbidden as error:
            if not lease.developer:
                _report_unrevoked(lease.lease_id, error)
        except Exception as error:  # noqa: BLE001 -- one failure must not skip the remaining leases
            _report_unrevoked(lease.lease_id, error)


def _report_unrevoked(lease_id: str, error: Exception) -> None:
    print(  # noqa: T201
        f"Could not revoke Vault lease {lease_id} ({error}); its database user lasts until the lease expires.",
        file=sys.stderr,
    )


def exit_on_sigterm() -> None:
    """Make SIGTERM unwind the stack, so atexit handlers (the lease revoke, the port-forward's stop) run.

    Python's default SIGTERM action exits without running them. A
    handler someone already installed (e.g. ``ol-dbt ci``'s) is left alone.
    """
    if threading.current_thread() is not threading.main_thread():
        return
    if signal.getsignal(signal.SIGTERM) is not signal.SIG_DFL:
        return

    def handler(_signum: int, _frame: object) -> None:
        sys.exit(128 + signal.SIGTERM)

    signal.signal(signal.SIGTERM, handler)


def load_vault_token(vault_addr: str, env_name: str, oidc_role: str = _VAULT_OIDC_ROLE) -> str:
    """Return a valid Vault token: AWS IAM auth when ``VAULT_AWS_AUTH_ROLE`` is set, else OIDC in a browser."""
    if aws_role := os.environ.get(AWS_AUTH_ROLE_ENV_VAR):
        return _aws_login(vault_addr, aws_role)
    cache_path = _CACHE_DIR / f"vault-token-{env_name}-{oidc_role}.json"
    if cache_path.exists():
        try:
            cached = json.loads(cache_path.read_text())
            token = str(cached.get("token", ""))
            if token:
                client = _vault_client(vault_addr, token)
                if client.is_authenticated():
                    return token
        except Exception:  # noqa: BLE001, S110
            pass

    client = _vault_client(vault_addr)
    auth_resp = client.auth.oidc.oidc_authorization_url_request(
        role=oidc_role,
        redirect_uri=_VAULT_REDIRECT_URI,
    )
    auth_url: str = auth_resp["data"]["auth_url"]
    if not auth_url:
        msg = f"Vault at {vault_addr} did not return an auth URL"
        raise RuntimeError(msg)

    qs = urllib.parse.parse_qs(urllib.parse.urlparse(auth_url).query)
    nonce_list = qs.get("nonce")
    state_list = qs.get("state")
    if not nonce_list or not state_list:
        msg = f"Vault OIDC auth URL missing nonce/state parameters: {auth_url}"
        raise RuntimeError(msg)
    nonce = nonce_list[0]
    state = state_list[0]

    print(  # noqa: T201
        f"Opening browser for Vault login ({vault_addr})…\nIf it does not open automatically, visit:\n{auth_url}",
        file=sys.stderr,
    )
    webbrowser.open(auth_url)
    code = _oidc_callback(state)

    login_resp = client.auth.oidc.oidc_callback(code=code, nonce=nonce, state=state)
    token = str(login_resp["auth"]["client_token"])

    _CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps({"token": token}))
    cache_path.chmod(0o600)
    return token


def fetch_vault_db_credentials(
    vault_addr: str,
    vault_mount: str,
    env_name: str,
    role: str,
    oidc_role: str = _VAULT_OIDC_ROLE,
) -> tuple[str, str]:
    """Fetch dynamic database credentials from Vault's database secrets engine.

    The lease is revoked when the process exits (:func:`revoke_db_leases`), so
    use the credentials within this process only.
    """
    token = load_vault_token(vault_addr, env_name, oidc_role)
    client = _vault_client(vault_addr, token)
    vault_path = f"{vault_mount}/creds/{role}"
    try:
        response: dict[str, Any] | None = client.read(vault_path)
    except hvac.exceptions.Forbidden as exc:
        msg = f"Vault permission denied: {vault_path!r} — check token policy"
        raise RuntimeError(msg) from exc
    if response is None:
        msg = f"Vault path not found: {vault_path!r} — check vault_mount and role name"
        raise RuntimeError(msg)
    if not _db_leases:
        atexit.register(revoke_db_leases)
        exit_on_sigterm()
    developer = oidc_role == _VAULT_OIDC_ROLE and not os.environ.get(AWS_AUTH_ROLE_ENV_VAR)
    _db_leases.append(_DbLease(vault_addr, token, response["lease_id"], developer))
    data: dict[str, str] = response["data"]
    return data["username"], data["password"]
