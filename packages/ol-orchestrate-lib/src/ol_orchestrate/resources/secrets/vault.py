import atexit
import contextlib
import json
import logging
import os
import threading
from pathlib import Path
from typing import cast

import boto3
import hvac
from dagster import ConfigurableResource
from hvac.exceptions import VaultError
from pydantic import PrivateAttr
from requests import RequestException

log = logging.getLogger(__name__)

SERVICE_ACCOUNT_TOKEN_PATH = Path("/var/run/secrets/kubernetes.io/serviceaccount/token")

# Vault may be unreachable when the process exits, and the pod is waiting to stop.
REVOKE_TIMEOUT_SECONDS = 5

# This process's Kubernetes logins, by (vault_addr, auth_mount, role). Dagster hands
# each step and sensor tick a fresh copy of a resource, so a login kept only on the
# resource would be made again by every copy. These clients are only for revoking:
# a resource's own client may be given another token.
_kubernetes_logins: dict[tuple[str, str, str | None], hvac.Client] = {}
# Sensor ticks run in threads, which would otherwise each find no login and make one.
_login_lock = threading.Lock()


def _revoke_logins() -> None:
    """Revoke this process's logins, and the database credentials issued under them.

    Every step process imports the definitions and logs in, and a login left
    behind stays valid for the role's whole TTL. A process that is killed never
    gets here, so its login still waits out the TTL.

    Stops at the first request Vault doesn't answer, so that an outage delays the
    exit by one timeout and not by one for each login.
    """
    for client in _kubernetes_logins.values():
        try:
            client.auth.token.revoke_self()
        except VaultError as exc:
            log.warning("Could not revoke a Vault login: %s", exc)
        except RequestException as exc:
            log.warning("Vault did not answer; leaving logins to expire: %s", exc)
            return


atexit.register(_revoke_logins)


class Vault(ConfigurableResource):
    vault_addr: str
    vault_token: str | None = None
    vault_role: str | None = None
    # can be one of ["aws-iam", "token", "kubernetes", "oidc", "jwt"]
    vault_auth_type: str = "kubernetes"
    auth_mount: str | None = None
    verify_tls: bool = True
    _client: hvac.Client = PrivateAttr(default=None)

    def _auth_aws_iam(self):
        self._initialize_client()
        session = boto3.Session()
        credentials: boto3.iam.Credentials = session.get_credentials()

        self._client.auth.aws.iam_login(
            credentials.access_key,
            credentials.secret_key,
            credentials.token,
            use_token=True,
            role=self.vault_role,
            mount_point=self.auth_mount or "aws",
        )

    def _auth_kubernetes(self):
        self._initialize_client()
        mount_point = self.auth_mount or "kubernetes"
        login_key = (self.vault_addr, mount_point, self.vault_role)
        with _login_lock:
            if shared := _kubernetes_logins.get(login_key):
                self._client.token = shared.token
                if self._client.is_authenticated():
                    return
                self._client.token = None

            login = self._client.auth.kubernetes.login(
                role=self.vault_role,
                jwt=SERVICE_ACCOUNT_TOKEN_PATH.read_text(),
                use_token=True,
                mount_point=mount_point,
            )
            _kubernetes_logins[login_key] = hvac.Client(
                url=self.vault_addr,
                token=login["auth"]["client_token"],
                verify=self.verify_tls,
                timeout=REVOKE_TIMEOUT_SECONDS,
            )

    def _get_token_cache_path(self) -> Path:
        """Get the path to the token cache file.

        Defaults to ``$XDG_CACHE_HOME/vault`` (``~/.cache/vault``). ``~/.vault``
        is avoided because the Vault CLI writes a ``~/.vault`` *file* there.
        ``VAULT_TOKEN_CACHE_DIR`` overrides the location, which is how the
        containers in docker-compose reuse a token minted on the host.
        """
        cache_override = os.environ.get("VAULT_TOKEN_CACHE_DIR")
        if cache_override:
            cache_dir = Path(cache_override)
        else:
            xdg_cache = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
            cache_dir = Path(xdg_cache) / "vault"
        # Read-only bind mount in the compose stack -- reads still work.
        with contextlib.suppress(OSError):
            cache_dir.mkdir(parents=True, exist_ok=True)
        # Use vault_addr and role to create unique cache file
        cache_key = f"{self.vault_addr}_{self.vault_role or 'default'}".replace(
            "/", "_"
        ).replace(":", "_")
        return cache_dir / f"{cache_key}.json"

    def _load_cached_token(self) -> str | None:
        """Load a cached token if it exists and is still valid."""
        cache_path = self._get_token_cache_path()
        if not cache_path.exists():
            return None

        try:
            with cache_path.open() as f:
                cache_data = json.load(f)

            cached_token = cache_data.get("token")
            if not cached_token:
                return None

            # Try using the cached token
            self._client.token = cached_token

            # Check if token is still valid by making a simple API call
            if self._client.is_authenticated():
                return cached_token

            # Token is invalid, remove cache file
            self._discard_cached_token(cache_path)

        except (json.JSONDecodeError, OSError):
            # Cache file is corrupted or unreadable, remove it
            self._discard_cached_token(cache_path)

        return None

    @staticmethod
    def _discard_cached_token(cache_path: Path) -> None:
        """Delete a stale cache entry, tolerating a read-only cache directory.

        The compose stack mounts the cache read-only, so unlink raises
        PermissionError there. Discarding is only an optimisation -- the caller
        re-authenticates either way -- and letting it propagate would replace
        the actionable message _auth_oidc raises next with a bare traceback.
        Note missing_ok only covers FileNotFoundError, not PermissionError.
        """
        with contextlib.suppress(OSError):
            cache_path.unlink(missing_ok=True)

    def _save_token_to_cache(self, token: str):
        """Save a token to the cache file."""
        cache_path = self._get_token_cache_path()
        try:
            with cache_path.open("w") as f:
                json.dump({"token": token}, f)
            # Set restrictive permissions (owner read/write only)
            cache_path.chmod(0o600)
        except OSError:
            # If we can't save the cache, continue anyway
            pass

    def _auth_jwt(self):
        """Authenticate using JWT/OIDC with a pre-obtained JWT token.

        This method is suitable for non-interactive environments where a JWT token
        is already available (e.g., from a file or environment variable).
        The token can be provided via:
        - VAULT_JWT_TOKEN environment variable
        - VAULT_JWT_TOKEN_PATH environment variable (path to file containing token)
        """
        self._initialize_client()
        jwt_token = os.environ.get("VAULT_JWT_TOKEN")
        if not jwt_token:
            # Try reading from a file path if provided
            jwt_token_path = os.environ.get("VAULT_JWT_TOKEN_PATH")
            if jwt_token_path:
                with Path(jwt_token_path).open() as f:
                    jwt_token = f.read().strip()

        if not jwt_token:
            err_msg = (
                "JWT token is required. Set VAULT_JWT_TOKEN"
                " or VAULT_JWT_TOKEN_PATH environment variable"
            )
            raise ValueError(err_msg)

        self._client.auth.oidc.jwt_login(
            role=self.vault_role,
            jwt=jwt_token,
            use_token=True,
            path=self.auth_mount or "oidc",
        )

    def _auth_oidc(self):
        """Authenticate using interactive OIDC (browser-based OAuth flow).

        This method requires an interactive environment with a web browser.
        It opens a browser window for authentication and handles the OAuth callback.

        Tokens are cached in ~/.cache/vault to avoid repeated browser flows, keyed
        by vault_addr and vault_role. See _get_token_cache_path().

        Containers cannot open a browser or receive the localhost:8250 redirect,
        so the compose stack mounts a token minted on the host by bin/vault-login
        and sets VAULT_OIDC_NONINTERACTIVE, which turns a cache miss into a clear
        error rather than a hang.

        Note: This method is not suitable for automated/non-interactive environments
        like Kubernetes pods or CI/CD pipelines. Use 'jwt' auth_type instead for
        those scenarios.
        """
        self._initialize_client()

        # Try to use a cached token first
        cached_token = self._load_cached_token()
        if cached_token:
            return

        if os.environ.get("VAULT_OIDC_NONINTERACTIVE"):
            err_msg = (
                "No valid cached Vault token, and the OIDC browser flow is "
                "disabled in this environment. Run `bin/vault-login` on the "
                "host to mint a token, then restart the stack."
            )
            raise RuntimeError(err_msg)

        # Import here to avoid dependency issues if not using interactive OIDC
        import urllib.parse  # noqa: PLC0415
        import webbrowser  # noqa: PLC0415
        from http.server import BaseHTTPRequestHandler, HTTPServer  # noqa: PLC0415

        # HTML page that auto-closes the browser window after successful auth
        SELF_CLOSING_PAGE = """
<!doctype html>
<html>
<head>
<script>
// Closes IE, Edge, Chrome, Brave
window.onload = function load() {
  window.open('', '_self', '');
  window.close();
};
</script>
</head>
<body>
  <p>Authentication successful, you can close the browser now.</p>
  <script>
    // Needed for Firefox security
    setTimeout(function() {
          window.close()
    }, 5000);
  </script>
</body>
</html>
"""

        # Configuration
        callback_port = int(os.environ.get("VAULT_OIDC_CALLBACK_PORT", "8250"))
        redirect_uri = os.environ.get(
            "VAULT_OIDC_REDIRECT_URI", f"http://localhost:{callback_port}/oidc/callback"
        )

        # Request authorization URL
        auth_url_response = self._client.auth.oidc.oidc_authorization_url_request(
            role=self.vault_role,
            redirect_uri=redirect_uri,
        )

        auth_url = auth_url_response.get("data", {}).get("auth_url", "")
        if not auth_url:
            err_msg = "Failed to get OIDC authorization URL from Vault"
            raise ValueError(err_msg)

        # Parse nonce and state from auth URL
        params = urllib.parse.parse_qs(auth_url.split("?")[1])
        auth_url_nonce = params["nonce"][0]
        auth_url_state = params["state"][0]

        # Open browser for authentication
        webbrowser.open(auth_url)

        # Start local HTTP server to handle callback
        class HttpServ(HTTPServer):
            def __init__(self, *args, **kwargs):
                HTTPServer.__init__(self, *args, **kwargs)
                self.code = None

        class AuthHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                params = urllib.parse.parse_qs(self.path.split("?")[1])
                # HttpServ below is the only server this handler is given.
                cast("HttpServ", self.server).code = params["code"][0]
                self.send_response(200)
                self.end_headers()
                self.wfile.write(SELF_CLOSING_PAGE.encode())

            def log_message(self, format, *args):  # noqa: A002
                pass  # Suppress log messages

        server_address = ("", callback_port)
        httpd = HttpServ(server_address, AuthHandler)
        httpd.handle_request()

        if not httpd.code:
            err_msg = "Failed to receive authorization code from OIDC provider"
            raise ValueError(err_msg)

        # Complete the authentication
        auth_result = self._client.auth.oidc.oidc_callback(
            code=httpd.code,
            path=self.auth_mount or "oidc",
            nonce=auth_url_nonce,
            state=auth_url_state,
        )

        # Set the token
        client_token = auth_result.get("auth", {}).get("client_token")
        if client_token:
            self._client.token = client_token
            # Cache the token for future use
            self._save_token_to_cache(client_token)
        else:
            err_msg = "Failed to obtain client token from OIDC authentication"
            raise ValueError(err_msg)

    def authenticate(self):
        if self.vault_auth_type == "aws-iam":
            self._auth_aws_iam()
        elif self.vault_auth_type == "kubernetes":
            self._auth_kubernetes()
        elif self.vault_auth_type == "jwt":
            self._auth_jwt()
        elif self.vault_auth_type == "oidc":
            self._auth_oidc()
        elif self.vault_auth_type == "token":
            if not self.vault_token:
                err_msg = "Vault token is required for token authentication"
                raise ValueError(err_msg)
            self.client.token = self.vault_token
        else:
            err_msg = f"Invalid auth type: {self.vault_auth_type}"
            raise ValueError(err_msg)

    @property
    def client(self) -> hvac.Client:
        self._initialize_client()
        if not self._client.is_authenticated():
            self.authenticate()
        return self._client

    def _initialize_client(self):
        if self._client is None:
            self._client = hvac.Client(url=self.vault_addr, verify=self.verify_tls)
