"""Identify callers by their JupyterHub token.

The publisher is a hub service, so it trusts the hub's answer for a token and
never a gateway header such as X-Userinfo. Pass 1 lets any hub user publish:
the only check is that the token belongs to a user and carries this service's
access scope.

A token arrives one of two ways. API clients such as ``ol-notebook`` send it in
the Authorization header. Browsers get one from the hub's OAuth flow (``web``
starts it and finishes it at ``oauth_callback``) and send it back in an
HttpOnly cookie. A cookie is sent on any request to the service's path, so a
cookie-authenticated request must also carry the XSRF token the page was
rendered with, unless it is a read the requesting page can't see the answer to
(``needs_xsrf``).
"""

import hashlib
import hmac
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request, status
from jupyterhub.services.auth import HubOAuth
from tornado.web import HTTPError

XSRF_HEADER = "X-XSRFToken"
READ_METHODS = frozenset({"GET", "HEAD"})
# The hub's own session cookie. The hub revokes the OAuth tokens it issued in a
# session when that session logs out, and keying HubAuth's cache on it stops a
# new hub login from reusing the old session's cached answer.
HUB_SESSION_COOKIE = "jupyterhub-session-id"


def build_hub_auth(service_prefix: str) -> HubOAuth:
    """Return a HubOAuth for this service, failing if it would admit no one.

    HubOAuth reads JUPYTERHUB_API_URL; JUPYTERHUB_SERVICE_NAME for the
    ``access:services!service=<name>`` scope a caller's token must carry; and,
    for browser logins, JUPYTERHUB_CLIENT_ID and JUPYTERHUB_API_TOKEN, the
    service's OAuth client id and secret.

    :param service_prefix: Where the hub proxies this service; the OAuth
        callback and the cookies live under it.
    """
    hub_auth = HubOAuth(base_url=service_prefix)
    if not hub_auth.access_scopes:
        msg = "Set JUPYTERHUB_SERVICE_NAME so HubAuth knows which scope to require."
        raise RuntimeError(msg)
    # HubOAuth's own not-empty check skips values read from the environment.
    if not (hub_auth.oauth_client_id and hub_auth.api_token):
        msg = (
            "Set JUPYTERHUB_CLIENT_ID and JUPYTERHUB_API_TOKEN, the service's OAuth"
            " client id and secret, so browsers can log in."
        )
        raise RuntimeError(msg)
    return hub_auth


def hub_auth_of(request: Request) -> HubOAuth:
    """Return the app's HubOAuth."""
    hub_auth: HubOAuth = request.app.state.hub_auth
    return hub_auth


HubAuthDep = Annotated[HubOAuth, Depends(hub_auth_of)]


def needs_xsrf(request: Request) -> bool:
    """Return whether a cookie-authenticated request must carry the XSRF token.

    A user's server at /user/<name>/ is the same origin as this service, so a
    script there can fetch anything here with the cookie and read the answer,
    in no-cors mode too: a no-cors response is opaque only cross-origin. Only a
    top-level navigation hides the answer from the page that asked, so only a
    GET or HEAD navigation goes without the token. A request without
    Sec-Fetch-Mode comes from a browser too old to send it, or from no
    browser, and is let through too.
    """
    if request.method not in READ_METHODS:
        return True
    return request.headers.get("Sec-Fetch-Mode", "unspecified") not in {
        "navigate",
        "unspecified",
    }


def xsrf_token(hub_auth: HubOAuth, token: str) -> str:
    """Return the XSRF token for a browser session's hub token.

    Bound to the session's token, so a value lifted from one session is
    useless in another, and keyed with the service's own secret, so only the
    publisher can compute it.
    """
    return hmac.new(
        hub_auth.api_token.encode(), b"xsrf:" + token.encode(), hashlib.sha256
    ).hexdigest()


async def user_for_token(
    hub_auth: HubOAuth, token: str, session_id: str = ""
) -> str | None:
    """Return the hub username behind a token, or None if the hub doesn't know it.

    :raises HTTPException: 502 if the hub can't be asked, 403 when the token
        lacks this service's access scope.
    """
    try:
        model = await hub_auth.user_for_token(token, session_id=session_id, sync=False)
    except HTTPError as error:
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY, "Couldn't check the token with JupyterHub."
        ) from error
    # A service's token has no hub user to own a notebook.
    if model is None or model.get("kind") != "user":
        return None
    if not hub_auth.check_scopes(hub_auth.access_scopes, model):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            f"The token lacks {sorted(hub_auth.access_scopes)}.",
        )
    return str(model["name"])


async def current_user(
    request: Request,
    hub_auth: HubAuthDep,
    authorization: Annotated[str | None, Header()] = None,
) -> str:
    """Return the hub username behind the request's token.

    The Authorization header wins over the browser cookie, and needs no XSRF
    token: a browser only sends it when a script has the token already.

    :raises HTTPException: 401 without a valid user token, 403 when the token
        lacks this service's access scope or a cookie-authenticated request
        that ``needs_xsrf`` lacks its XSRF token.
    """
    if authorization is not None:
        match = HubOAuth.auth_header_pat.fullmatch(authorization)
        token = match[1] if match else None
        session_id = ""
    else:
        token = request.cookies.get(hub_auth.cookie_name)
        session_id = request.cookies.get(HUB_SESSION_COOKIE, "")
        if token is not None and needs_xsrf(request):
            sent = request.headers.get(XSRF_HEADER, "").encode()
            if not hmac.compare_digest(sent, xsrf_token(hub_auth, token).encode()):
                raise HTTPException(
                    status.HTTP_403_FORBIDDEN,
                    f"Send the page's XSRF token in {XSRF_HEADER}; reload the page.",
                )
    if token is None:
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "Send a JupyterHub token: `Authorization: token <JUPYTERHUB_API_TOKEN>`.",
            headers={"WWW-Authenticate": "token"},
        )
    user = await user_for_token(hub_auth, token, session_id)
    if user is None:
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "The token doesn't belong to a JupyterHub user.",
            headers={"WWW-Authenticate": "token"},
        )
    return user
