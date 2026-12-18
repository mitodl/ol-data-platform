"""Query the StarRocks warehouse as the person running the notebook.

StarRocks' ``keycloak_jwt`` security integration logs a user in with their own
Keycloak token over ``authentication_openid_connect_client``, so queries run
under that person's roles. The token comes from one of three places:

- In a terminal, ``bin/starrocks-auth --output env`` sets ``STARROCKS_USER``
  and ``STARROCKS_ID_TOKEN_FILE``, and that file is used.
- In a JupyterHub single-user server, the hub keeps the user's Keycloak tokens
  from their hub login (``enable_auth_state``) and refreshes them before they
  expire. The server's own ``JUPYTERHUB_API_TOKEN`` may read its user's auth
  state, so each connection asks the hub for the current ID token. Nothing in
  the pod holds a token longer than one login handshake.
- In a published app, APISIX logs the viewer in and forwards their access token
  in ``X-Access-Token``. marimo hands notebook code the request behind each
  kernel command through ``mo.app_meta().request`` (the WebSocket upgrade at
  page load, then the POST behind each UI interaction), and APISIX refreshes
  the token before it forwards an expired one.

``engine()`` reads the token again for every connection and pools nothing, so
each query logs in with the token of the request that triggered it. Nothing is
cached at module level, because marimo runs every viewer's session as a thread
in one process and a module-level connection would be shared between them.

The client plugin refuses to send a token without TLS, and the certificate is
checked against ``STARROCKS_HOST``. In a published app that host is the FE
certificate's name, which the publisher resolves to the in-cluster FE Service.
Set ``STARROCKS_TLS_VERIFY_IDENTITY=false`` for a ``kubectl port-forward`` to
127.0.0.1, where the name can't match.
"""

import base64
import binascii
import json
import os
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Generator
from contextlib import contextmanager
from http import HTTPStatus
from pathlib import Path
from typing import Any

import mysql.connector
import sqlalchemy
from mysql.connector.abstracts import MySQLConnectionAbstract
from sqlalchemy.pool import NullPool

ACCESS_TOKEN_HEADER = "x-access-token"  # noqa: S105  # a header name
# Set by the client's starrocks-username mapper in Keycloak. StarRocks'
# keycloak_jwt integration requires it to equal the login name.
PRINCIPAL_CLAIM = "starrocks_username"
DEFAULT_MYSQL_PORT = 9030
HUB_REQUEST_TIMEOUT_SECONDS = 10


class WarehouseAccessError(RuntimeError):
    """The notebook has no usable warehouse identity for this request."""


def engine() -> sqlalchemy.Engine:
    """Return a SQLAlchemy engine that logs in as the current user on each query.

    Assign it to a top-level variable so marimo's data sources panel lists the
    warehouse catalogs. Each connection reads the token afresh, so the engine
    can live for the whole session.

    :returns: An engine on ``ol_notebook.dialect`` with no connection pool.
    :rtype: sqlalchemy.Engine
    """
    return sqlalchemy.create_engine(
        "starrocks+mysqlconnector://", creator=connect, poolclass=NullPool
    )


def connect() -> MySQLConnectionAbstract:
    """Open a DB-API connection to StarRocks as the current user.

    :returns: An open mysql-connector-python connection. The caller closes it.
    :rtype: MySQLConnectionAbstract
    :raises WarehouseAccessError: If there is no token to log in with.
    """
    token_file = os.environ.get("STARROCKS_ID_TOKEN_FILE")
    if token_file:
        return _open(os.environ["STARROCKS_USER"], Path(token_file))
    # Set by JupyterHub in every single-user server, and absent in a published
    # app's pod.
    if os.environ.get("JUPYTERHUB_API_TOKEN"):
        token = hub_id_token()
    else:
        token = viewer_access_token()
    with _token_file(token) as path:
        return _open(login_name(token), path)


def hub_id_token() -> str:
    """Return the current Keycloak ID token the hub holds for this server's user.

    Reading the user model refreshes the tokens first when they are close to
    expiry (the hub's refresh_user_hook), so the token returned is good for at
    least the login handshake.

    :returns: The user's Keycloak ID token.
    :rtype: str
    :raises WarehouseAccessError: If the hub refuses the request or holds no
        token for the user.
    """
    api_url = os.environ["JUPYTERHUB_API_URL"]
    # The reply holds the user's refresh token, and the request carries a token
    # that can read it, so neither goes over plain HTTP. The hub deployment
    # points servers at its HTTPS name (KubeSpawner.hub_connect_url).
    if urllib.parse.urlsplit(api_url).scheme != "https":
        msg = (
            f"JUPYTERHUB_API_URL ({api_url}) is not HTTPS, so the notebook won't"
            " send it your server's token. Ask the platform team to fix the hub's"
            " hub_connect_url."
        )
        raise WarehouseAccessError(msg)
    user = urllib.parse.quote(os.environ["JUPYTERHUB_USER"], safe="")
    request = urllib.request.Request(  # noqa: S310  # scheme checked above
        f"{api_url}/users/{user}",
        headers={"Authorization": f"token {os.environ['JUPYTERHUB_API_TOKEN']}"},
    )
    try:
        with urllib.request.urlopen(  # noqa: S310
            request, timeout=HUB_REQUEST_TIMEOUT_SECONDS
        ) as response:
            model = json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == HTTPStatus.FORBIDDEN:
            # The hub answers 403 when it could not refresh the user's tokens,
            # i.e. the Keycloak session behind the hub login has ended.
            msg = (
                "Your JupyterHub login has expired. Reload the JupyterHub page"
                " and sign in again, then re-run this cell."
            )
            raise WarehouseAccessError(msg) from error
        raise
    id_token = (model.get("auth_state") or {}).get("id_token")
    if not id_token:
        # A server started before the hub granted its token admin:auth_state
        # keeps the old scopes until it restarts.
        msg = (
            "JupyterHub returned no Keycloak token for this server. Stop your"
            " server from the JupyterHub control panel (/hub/home), start it"
            " again and re-run this cell."
        )
        raise WarehouseAccessError(msg)
    return id_token


def viewer_access_token() -> str:
    """Return the access token APISIX forwarded with the current request.

    :returns: The viewer's Keycloak access token.
    :rtype: str
    :raises WarehouseAccessError: If the cell runs outside a request, or the
        request carries no token.
    """
    import marimo as mo  # noqa: PLC0415  # only present inside a marimo kernel

    request = mo.app_meta().request
    if request is None:
        msg = (
            "This cell ran without a browser request, so there is no viewer to"
            " query as. Interact with the app or reload the page."
        )
        raise WarehouseAccessError(msg)
    token = request.headers.get(ACCESS_TOKEN_HEADER)
    if not token:
        msg = (
            f"The request has no {ACCESS_TOKEN_HEADER} header. Published apps get"
            " it from the gateway's login; elsewhere, run"
            " `starrocks-auth --output env` and set STARROCKS_ID_TOKEN_FILE."
        )
        raise WarehouseAccessError(msg)
    return token


def token_claims(token: str) -> dict[str, Any]:
    """Return a Keycloak token's claims, without verifying its signature.

    The service the token is sent to verifies it.

    :param token: A Keycloak JWT.
    :returns: The token's payload.
    :rtype: dict[str, Any]
    :raises WarehouseAccessError: If the token isn't a JWT.
    """
    try:
        payload = token.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except (IndexError, ValueError, binascii.Error) as error:
        msg = "The access token is not a JWT."
        raise WarehouseAccessError(msg) from error


def login_name(token: str) -> str:
    """Return the StarRocks login name a Keycloak token was issued to.

    :param token: A Keycloak JWT.
    :returns: The token's ``starrocks_username`` claim.
    :rtype: str
    :raises WarehouseAccessError: If the token isn't a JWT or lacks the claim.
    """
    name = token_claims(token).get(PRINCIPAL_CLAIM)
    if not name:
        msg = (
            f"The access token has no {PRINCIPAL_CLAIM} claim, so StarRocks can't"
            " log this user in."
        )
        raise WarehouseAccessError(msg)
    return name


@contextmanager
def _token_file(token: str) -> Generator[Path]:
    # mysql-connector-python only takes the token as a file path. It reads the
    # file during the handshake, so the file can go as soon as connect returns.
    descriptor, name = tempfile.mkstemp(prefix="ol-notebook-", suffix=".jwt")
    path = Path(name)
    try:
        with os.fdopen(descriptor, "w") as token_file:
            token_file.write(token)
        yield path
    finally:
        path.unlink(missing_ok=True)


def _open(user: str, token_file: Path) -> MySQLConnectionAbstract:
    verify_identity = os.environ.get("STARROCKS_TLS_VERIFY_IDENTITY", "true") != "false"
    return mysql.connector.connect(
        host=os.environ["STARROCKS_HOST"],
        port=int(os.environ.get("STARROCKS_PORT", DEFAULT_MYSQL_PORT)),
        user=user,
        auth_plugin="authentication_openid_connect_client",
        openid_token_file=str(token_file),
        # The FE certificate is from a public CA, so the system trust store,
        # which mysql-connector-python always loads, verifies it.
        ssl_verify_cert=True,
        ssl_verify_identity=verify_identity,
        # The C extension crashed under concurrent connections in the dbt trial
        # (tk-provide-a-working-oidc-client-path-for-starrocks), and every viewer
        # of a published app is a thread in one process.
        use_pure=True,
    )
