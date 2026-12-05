"""Vault OIDC authentication and dynamic credential helpers.

Shared by all ol-dbt commands that need Vault-issued credentials.
Tokens are cached at ~/.cache/starrocks-auth/vault-token-{env}.json so that
``bin/starrocks-auth --mode vault`` and ``ol-dbt starrocks`` share the same
authenticated session.

A job with no browser (Concourse) sets ``VAULT_AWS_AUTH_ROLE`` instead, and
logs in with the AWS credentials it already has. That token is kept in this
process only, and :func:`revoke_aws_tokens` revokes it, and with it every
database credential issued under it.
"""

from __future__ import annotations

import http.server
import json
import os
import sys
import threading
import urllib.parse
import webbrowser
from pathlib import Path
from typing import Any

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
    """Fetch dynamic database credentials from Vault's database secrets engine."""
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
    data: dict[str, str] = response["data"]
    return data["username"], data["password"]
