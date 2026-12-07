"""Client for the notebook publisher, a JupyterHub service on the data hub.

The publisher is at ``/services/notebook-publisher/`` on the hub (ol-data-platform
services/notebook-publisher). Calls carry the single-user server's own
``JUPYTERHUB_API_TOKEN``. The ``ol-notebook`` command and the JupyterLab
"Publish notebook" command (packages/ol-notebook-jupyterlab) both publish
through :func:`publish`. The publisher runs the same checks again; the local
ones only fail faster.

Standard library only, so the JupyterLab server extension can import it
without the CLI's dependencies.
"""

import http.client
import json
import os
import re
import shutil
import socket
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from typing import IO, Any

PUBLISHER_SERVICE = "notebook-publisher"
# A publish answers once the app serves: up to 60s of `marimo check` plus a
# 300s rollout (the publisher's settings.py). The hub's gateway route waits as
# long (ol-infrastructure applications/jupyterhub_data, its
# BackendTrafficPolicy), and so does this client.
PUBLISH_TIMEOUT_SECONDS = 420
REQUEST_TIMEOUT_SECONDS = 30
# The publisher's marimo_check_timeout_seconds, so a check that would time out
# there fails here first.
MARIMO_CHECK_TIMEOUT_SECONDS = 60
# Idle time before the first TCP keepalive probe, and between probes: well
# under the 350s after which AWS NAT gateways and NLBs drop an idle flow.
KEEPALIVE_SECONDS = 60
# The publisher's NotebookName and RESERVED_NAMES (validation.py), checked here
# so a bad name fails before the notebook is sent.
NAME_PATTERN = re.compile(r"^[a-z]([-a-z0-9]{0,38}[a-z0-9])?$")
MAX_NAME_LENGTH = 40
RESERVED_NAMES = frozenset(
    {"logout", "login", "auth", "api", "healthz", "notebook-publisher"}
)


class PublisherError(Exception):
    """The publisher refused a request, or couldn't be reached."""

    def __init__(self, message: str, status: int | None = None) -> None:
        """Carry the HTTP status of a refusal, if the publisher answered."""
        super().__init__(message)
        self.status = status


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    # The hub redirects a request it can't authenticate to its login page.
    # Following it would only resend the token to another URL.
    def redirect_request(  # noqa: PLR0913  # the base class's signature
        self,
        req: urllib.request.Request,  # noqa: ARG002
        fp: IO[bytes],  # noqa: ARG002
        code: int,  # noqa: ARG002
        msg: str,  # noqa: ARG002
        headers: http.client.HTTPMessage,  # noqa: ARG002
        newurl: str,  # noqa: ARG002
    ) -> None:
        return None


def _enable_keepalive(sock: socket.socket) -> None:
    # A publish holds the connection silent for minutes. The NAT gateway and
    # the hub's NLB drop a TCP flow idle for 350s; a keepalive probe restarts
    # both timers.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, KEEPALIVE_SECONDS)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, KEEPALIVE_SECONDS)


class _KeepaliveHTTPConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        super().connect()
        _enable_keepalive(self.sock)


class _KeepaliveHTTPSConnection(http.client.HTTPSConnection):
    def connect(self) -> None:
        super().connect()
        _enable_keepalive(self.sock)


class _KeepaliveHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(_KeepaliveHTTPConnection, req)


class _KeepaliveHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        # No context, so HTTPSConnection builds its default one, as it does for
        # a stock HTTPSHandler: system CAs and hostname checking.
        return self.do_open(_KeepaliveHTTPSConnection, req)


_opener = urllib.request.build_opener(
    _NoRedirects, _KeepaliveHTTPHandler, _KeepaliveHTTPSHandler
)


def publisher_url() -> str:
    """Return the publisher's API base URL, derived from the hub API URL.

    :returns: e.g. ``https://nb.data.ol.mit.edu/services/notebook-publisher/api/notebooks``.
    :rtype: str
    :raises PublisherError: If the hub API URL isn't HTTPS; the request carries
        the server's hub token.
    """
    api_url = os.environ["JUPYTERHUB_API_URL"].rstrip("/")
    parts = urllib.parse.urlsplit(api_url)
    if parts.scheme != "https":
        msg = (
            f"JUPYTERHUB_API_URL ({api_url}) is not HTTPS, so ol-notebook won't send"
            " your hub token to it."
        )
        raise PublisherError(msg)
    hub_root = api_url.removesuffix("/api").removesuffix("/hub")
    return f"{hub_root}/services/{PUBLISHER_SERVICE}/api/notebooks"


def request(
    method: str,
    path: str = "",
    body: dict[str, Any] | None = None,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
) -> Any:  # the publisher's JSON
    """Call the publisher's API with the server's hub token.

    :param method: The HTTP method.
    :param path: Appended to :func:`publisher_url`, e.g. from :func:`api_path`.
    :param body: Sent as JSON.
    :param timeout: Seconds to wait on the connection.
    :returns: The decoded JSON reply, or None for an empty one.
    :raises PublisherError: If the publisher refused the request or couldn't be
        reached.
    """
    url = publisher_url() + path
    http_request = urllib.request.Request(  # noqa: S310  # publisher_url checks the scheme
        url,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={
            "Authorization": f"token {os.environ['JUPYTERHUB_API_TOKEN']}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    try:
        with _opener.open(http_request, timeout=timeout) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        raise PublisherError(_error_message(error), error.code) from None
    except (urllib.error.URLError, TimeoutError) as error:
        msg = f"Couldn't reach the notebook publisher at {url}: {error}"
        raise PublisherError(msg) from None
    # urllib wraps errors sending the request in URLError, but not one reading
    # the response, e.g. a load balancer closing a connection it saw as idle.
    except (ConnectionError, http.client.HTTPException) as error:
        msg = (
            f"The connection to the notebook publisher dropped ({error!r}). A"
            " publish may still finish: check with `ol-notebook status <name>`."
        )
        raise PublisherError(msg) from None
    return json.loads(raw) if raw else None


def _error_message(error: urllib.error.HTTPError) -> str:
    if 300 <= error.code < 400:  # noqa: PLR2004
        return (
            "The hub didn't accept this server's token for the notebook publisher."
            " Stop your server from the JupyterHub control panel (/hub/home) and"
            " start it again."
        )
    if error.code == HTTPStatus.GATEWAY_TIMEOUT:
        return (
            "The hub's gateway stopped waiting for the notebook publisher. The"
            " publish may still finish: check with `ol-notebook status <name>`."
        )
    raw = error.read()
    try:
        payload = json.loads(raw)
    except ValueError:
        return f"The notebook publisher answered {error.code}: {raw[:500]!r}"
    detail = payload.get("detail", payload) if isinstance(payload, dict) else payload
    message = detail if isinstance(detail, str) else json.dumps(detail, indent=2)
    logs = payload.get("logs") if isinstance(payload, dict) else None
    if logs:
        message += f"\n\nThe app's log:\n{logs}"
    return message


def default_name(notebook: Path) -> str:
    """Return the app name a notebook gets when none is given.

    :param notebook: The notebook file.
    :returns: The file name, lowercased, with runs of other characters as one
        hyphen. It may still fail :func:`check_name`, e.g. when it starts with
        a digit.
    :rtype: str
    """
    stem = notebook.stem.removesuffix("_mo").lower()
    name = "".join(c if c.isalnum() else "-" for c in stem).strip("-")
    while "--" in name:
        name = name.replace("--", "-")
    return name[:MAX_NAME_LENGTH].rstrip("-")


def check_name(name: str) -> None:
    """Refuse an app name the publisher would refuse.

    :param name: The app's name.
    :raises PublisherError: Saying what's wrong with it.
    """
    if not NAME_PATTERN.fullmatch(name):
        msg = (
            f"{name!r} can't be an app name: use up to {MAX_NAME_LENGTH} lowercase"
            " letters, digits and hyphens, starting with a letter and not ending"
            " with a hyphen."
        )
        raise PublisherError(msg)
    if name in RESERVED_NAMES:
        msg = f"{name!r} is reserved on the apps host; pick another name."
        raise PublisherError(msg)


def api_path(name: str) -> str:
    """Return the API path of one notebook, for :func:`request`.

    :param name: The app's name.
    :returns: ``/<name>``.
    :rtype: str
    :raises PublisherError: If the publisher would refuse the name.
    """
    check_name(name)
    return f"/{name}"


def read_notebook(notebook: Path) -> str:
    """Read the notebook, checking it has the header the publisher needs.

    :param notebook: The notebook file.
    :returns: The notebook's source.
    :rtype: str
    :raises PublisherError: If it can't be read or has no script header.
    """
    try:
        content = notebook.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        msg = f"Couldn't read {notebook}: {error}"
        raise PublisherError(msg) from None
    if "# /// script" not in content.splitlines():
        msg = (
            f"{notebook} has no `# /// script` header. The published app builds its"
            " environment from that header, so list the notebook's dependencies"
            " there (marimo writes one when you add a package in the editor)."
        )
        raise PublisherError(msg)
    return content


def marimo_check(notebook: Path) -> None:
    """Run `marimo check`, which the publisher runs too, on the notebook.

    :param notebook: The notebook file.
    :raises PublisherError: If the check fails or doesn't finish in time.
    """
    marimo = shutil.which("marimo")
    if marimo is None:
        msg = "marimo isn't on PATH, so the notebook can't be checked."
        raise PublisherError(msg)
    try:
        result = subprocess.run(  # noqa: S603  # fixed arguments, no shell
            [marimo, "check", str(notebook)],
            capture_output=True,
            text=True,
            check=False,
            timeout=MARIMO_CHECK_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        msg = (
            f"`marimo check` didn't finish in {MARIMO_CHECK_TIMEOUT_SECONDS}s, so"
            " the publisher would reject the notebook too."
        )
        raise PublisherError(msg) from None
    if result.returncode != 0:
        msg = f"`marimo check` found problems:\n{result.stdout}{result.stderr}"
        raise PublisherError(msg)


def _git(notebook: Path, *args: str) -> str | None:
    git = shutil.which("git")
    if git is None:
        return None
    result = subprocess.run(  # noqa: S603  # fixed arguments, no shell
        [git, "-C", str(notebook.parent), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    return result.stdout if result.returncode == 0 else None


def git_provenance(notebook: Path, content: str) -> dict[str, str]:
    """Return the notebook's git remote and commit, where they describe it.

    The commit is sent only when the notebook in that commit is ``content``,
    the source being published, since otherwise it doesn't identify what was
    published. Comparing against the commit rather than the working tree keeps
    a commit made while the notebook is checked from being recorded for the
    older source. Credentials in an https remote are dropped: the publisher
    stores the remote where others can read it.

    :param notebook: The notebook file.
    :param content: The source being published.
    :returns: ``git_remote`` and ``git_commit`` keys, each only when known.
    :rtype: dict[str, str]
    """
    provenance: dict[str, str] = {}
    remote = (_git(notebook, "remote", "get-url", "origin") or "").strip()
    if remote:
        parts = urllib.parse.urlsplit(remote)
        if parts.scheme and (parts.username or parts.password):
            netloc = parts.hostname or ""
            if parts.port:
                netloc += f":{parts.port}"
            remote = urllib.parse.urlunsplit(parts._replace(netloc=netloc))
        provenance["git_remote"] = remote
    commit = (_git(notebook, "rev-parse", "--verify", "HEAD") or "").strip()
    # "<commit>:./<name>" is relative to the notebook's directory (git -C).
    if commit and _git(notebook, "show", f"{commit}:./{notebook.name}") == content:
        provenance["git_commit"] = commit
    return provenance


def exists(name: str) -> bool:
    """Say whether the caller already published a notebook under this name.

    :param name: The app's name.
    :returns: False when the publisher has no notebook by that name.
    :rtype: bool
    :raises PublisherError: If someone else owns the name, or for any other
        refusal.
    """
    try:
        request("GET", api_path(name))
    except PublisherError as error:
        if error.status == HTTPStatus.NOT_FOUND:
            return False
        raise
    return True


@dataclass(frozen=True)
class Published:
    """A notebook the publisher now serves."""

    #: The publisher's NotebookStatus for it, with ``url`` among its keys.
    notebook: dict[str, Any]
    #: True when this was a new version of a notebook the caller had published.
    updated: bool
    #: False when the notebook isn't committed as it is on disk, so the app
    #: records no git commit.
    git_commit_recorded: bool


def publish(
    notebook: Path,
    name: str,
    on_upload: Callable[[bool], None] = lambda _updated: None,
) -> Published:
    """Publish a notebook, or a new version of one the caller already published.

    Returns once the app serves, which can take a few minutes while it installs
    its dependencies.

    :param notebook: The marimo notebook (.py) to publish.
    :param name: The app's path on the apps host.
    :param on_upload: Called after the local checks pass, just before the long
        wait for the app, with True when this publishes a new version.
    :returns: What the publisher serves.
    :rtype: Published
    :raises PublisherError: If a check fails or the publisher refuses it.
    """
    path = api_path(name)
    content = read_notebook(notebook)
    # Before `marimo check`, so a name someone else owns fails fast.
    updated = exists(name)
    marimo_check(notebook)
    body: dict[str, Any] = {"content": content}
    body.update(git_provenance(notebook, content))
    on_upload(updated)
    if updated:
        result = request("PUT", path, body, PUBLISH_TIMEOUT_SECONDS)
    else:
        result = request("POST", "", {"name": name, **body}, PUBLISH_TIMEOUT_SECONDS)
    return Published(
        notebook=result, updated=updated, git_commit_recorded="git_commit" in body
    )
