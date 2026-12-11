"""The "My published notebooks" page, for browsers logged in through the hub.

The page is the publisher's own: the hub proxies ``/services/<name>/`` here,
and a browser without a session is sent through the hub's OAuth flow, which
ends at ``oauth_callback`` with a hub token for the session cookie. The page
lists what ``GET /api/notebooks/<name>`` returns for each of the caller's
notebooks, and its unpublish button calls ``DELETE /api/notebooks/<name>``
with the cookie and the XSRF token rendered into the page.
"""

import hmac
import logging
import secrets
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from jinja2 import Environment, PackageLoader
from jupyterhub.services.auth import HubOAuth
from kubernetes import client
from starlette.concurrency import run_in_threadpool
from tornado.httputil import url_concat
from tornado.web import HTTPError

from notebook_publisher.auth import (
    HUB_SESSION_COOKIE,
    XSRF_HEADER,
    HubAuthDep,
    user_for_token,
    xsrf_token,
)
from notebook_publisher.service import (
    NotebookNotFoundError,
    NotebookStatus,
    NotebookSummary,
    NotOwnerError,
    Publisher,
)

log = logging.getLogger(__name__)

LOG_LINES_SHOWN = 20

# Notebook names, git commits and app logs are user content; autoescape keeps
# them text.
_templates = Environment(
    loader=PackageLoader("notebook_publisher"),
    autoescape=True,
    keep_trailing_newline=True,
)

router = APIRouter(include_in_schema=False)


def _set_cookie(
    response: Response,
    hub_auth: HubOAuth,
    name: str,
    value: str,
    max_age: int | None = None,
) -> None:
    # The hub is only served over HTTPS, though this service sees plain HTTP
    # from its proxy.
    response.set_cookie(
        name,
        value,
        max_age=max_age,
        path=hub_auth.cookie_path,
        secure=True,
        httponly=True,
        samesite="lax",
    )


def _login_redirect(hub_auth: HubOAuth) -> Response:
    """Send the browser to the hub to authorize this service, as HubOAuth does.

    Each login gets its own state cookie, so logins in two tabs at once don't
    overwrite each other's (HubOAuth.set_state_cookie suffixes the name only
    when another is present; always doing it lets ``oauth_callback`` tell a
    state this process issued from any other). The state is what ties the
    callback to this browser. The PKCE challenge goes along too, but only a hub
    that supports PKCE enforces it, and JupyterHub 5.5 ignores it.
    """
    code_verifier, code_challenge, method = hub_auth.generate_pkce_code_challenge()
    cookie_name = f"{hub_auth.state_cookie_name}-{secrets.token_hex(4)}"
    state = hub_auth.generate_state(
        code_verifier=code_verifier, cookie_name=cookie_name
    )
    response = RedirectResponse(
        url_concat(
            hub_auth.login_url,
            {
                "state": state,
                "code_challenge": code_challenge,
                "code_challenge_method": method,
            },
        ),
        status_code=status.HTTP_302_FOUND,
    )
    _set_cookie(
        response, hub_auth, cookie_name, state, max_age=hub_auth.oauth_state_max_age
    )
    return response


def _statuses(
    publisher: Publisher, user: str
) -> list[NotebookStatus | NotebookSummary]:
    """Return the caller's notebooks, each with its status where Kubernetes has it.

    A notebook whose pod, events or log Kubernetes won't return is listed from
    its summary, so the rest of the page renders and it can still be
    unpublished.
    """
    statuses: list[NotebookStatus | NotebookSummary] = []
    for summary in publisher.list_owned(user):
        try:
            statuses.append(publisher.status(user, summary.name))
        # Unpublished, and perhaps republished by someone else, since listing.
        except (NotebookNotFoundError, NotOwnerError):
            continue
        except client.ApiException:
            log.exception("Couldn't get the status of %s", summary.name)
            statuses.append(summary)
    return statuses


def _top_level_navigation(request: Request) -> bool:
    """Return whether the request is the browser opening the page itself.

    The page carries the XSRF token, so only a page that can't read the answer
    may get it. A user's server at /user/<name>/ is the same origin, so a
    script there can read anything it fetches, in no-cors mode too (a no-cors
    response is opaque only cross-origin), and anything it loads in an iframe,
    which is a navigation as well. Only a top-level navigation hides the page
    from whoever started it. A request without the Sec-Fetch headers comes
    from a browser too old to send them, or from no browser, and is let
    through.
    """
    return (
        request.headers.get("Sec-Fetch-Mode", "navigate") == "navigate"
        and request.headers.get("Sec-Fetch-Dest", "document") == "document"
    )


def _recent_log(logs: str) -> str:
    return "\n".join(logs.splitlines()[-LOG_LINES_SHOWN:])


@router.get("")
def page_without_slash(hub_auth: HubAuthDep) -> Response:
    """Redirect to the page, whose relative API URLs need the trailing slash."""
    return RedirectResponse(hub_auth.base_url, status_code=status.HTTP_302_FOUND)


@router.get("/")
async def notebooks_page(request: Request, hub_auth: HubAuthDep) -> Response:
    """List the caller's published notebooks, logging the browser in first."""
    if not _top_level_navigation(request):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, "Open this page in the browser's address bar."
        )
    token = request.cookies.get(hub_auth.cookie_name)
    user = (
        await user_for_token(
            hub_auth, token, request.cookies.get(HUB_SESSION_COOKIE, "")
        )
        if token
        else None
    )
    if token is None or user is None:
        return _login_redirect(hub_auth)
    publisher: Publisher = request.app.state.publisher
    notebooks = await run_in_threadpool(_statuses, publisher, user)
    nonce = secrets.token_urlsafe(16)
    html = _templates.get_template("notebooks.html").render(
        user=user,
        notebooks=[
            (
                notebook,
                _recent_log(notebook.logs)
                if isinstance(notebook, NotebookStatus)
                else None,
            )
            for notebook in notebooks
        ],
        log_lines=LOG_LINES_SHOWN,
        xsrf_header=XSRF_HEADER,
        xsrf_token=xsrf_token(hub_auth, token),
        nonce=nonce,
    )
    return HTMLResponse(
        html,
        headers={
            "Content-Security-Policy": (
                f"default-src 'none'; script-src 'nonce-{nonce}';"
                f" style-src 'nonce-{nonce}'; connect-src 'self'; base-uri 'none';"
                " form-action 'none'"
            ),
            # It carries the session's XSRF token and the apps' logs.
            "Cache-Control": "no-store",
        },
    )


@router.get("/oauth_callback")
async def oauth_callback(
    request: Request,
    hub_auth: HubAuthDep,
    code: Annotated[str, Query()],
    state: Annotated[str, Query()],
) -> Response:
    """Finish the hub's OAuth flow and keep the hub token in a session cookie.

    The state has to be one this process issued and hasn't consumed, and this
    browser has to hold it in that login's cookie. Otherwise a code obtained by
    someone else could log the browser in as them.
    """
    # A state _login_redirect issued names its own suffixed cookie; for any
    # other, HubOAuth falls back to the unsuffixed name, which is never set.
    cookie_name = hub_auth.get_state_cookie_name(state)
    cookie_state = request.cookies.get(cookie_name, "")
    if (
        cookie_name == hub_auth.state_cookie_name
        or not cookie_state
        or not hmac.compare_digest(cookie_state.encode(), state.encode())
    ):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            "The login doesn't match this browser's; reload the page to log in.",
        )
    code_verifier = hub_auth.get_code_verifier(state)
    hub_auth.clear_oauth_state(state)
    try:
        token = await hub_auth.token_for_code(
            code, code_verifier=code_verifier, sync=False
        )
    except HTTPError as error:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY,
            "JupyterHub didn't complete the login; reload the page to try again.",
        ) from error
    user = await user_for_token(
        hub_auth, token, request.cookies.get(HUB_SESSION_COOKIE, "")
    )
    if user is None:
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, "The login didn't identify a JupyterHub user."
        )
    response = RedirectResponse(
        hub_auth.base_url, status_code=status.HTTP_303_SEE_OTHER
    )
    _set_cookie(response, hub_auth, hub_auth.cookie_name, token)
    # Only this login's: another tab may be partway through its own, and an
    # abandoned one's cookie expires with its state.
    response.delete_cookie(
        cookie_name,
        path=hub_auth.cookie_path,
        secure=True,
        httponly=True,
        samesite="lax",
    )
    return response
