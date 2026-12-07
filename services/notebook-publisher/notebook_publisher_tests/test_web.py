import base64
import hashlib
import re
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient
from kubernetes import client
from notebook_publisher.auth import build_hub_auth

from notebook_publisher_tests.conftest import (
    NOTEBOOK,
    SERVICE_PREFIX,
    FakeCluster,
    StubHubAuth,
)

PAGE = f"{SERVICE_PREFIX}/"
API = f"{SERVICE_PREFIX}/api/notebooks"
SESSION_COOKIE = "service-notebook-publisher"
XSRF_META = re.compile(r'<meta name="xsrf-token" content="([0-9a-f]+)">')
# What a browser sends for the address bar, for a same-origin iframe, and for a
# script's fetch().
NAVIGATE = {
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Site": "none",
}
IFRAME = {
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Dest": "iframe",
    "Sec-Fetch-Site": "same-origin",
}
SCRIPT_FETCH = {
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Site": "same-origin",
}


def _publish(api: TestClient, name: str, token: str) -> None:
    response = api.post(
        API,
        json={"name": name, "content": NOTEBOOK},
        headers={"Authorization": f"token {token}"},
    )
    assert response.status_code == 201, response.text


def _browser(api: TestClient) -> TestClient:
    return TestClient(api.app, base_url=str(api.base_url))


def _start_login(browser: TestClient) -> dict[str, list[str]]:
    """Open the page without a session.

    :returns: The query of the hub authorize URL it redirects to.
    """
    start = browser.get(PAGE, headers=NAVIGATE, follow_redirects=False)
    assert start.status_code == 302
    location = urlsplit(start.headers["location"])
    assert location.path == "/hub/api/oauth2/authorize"
    query = parse_qs(location.query)
    assert query["client_id"] == ["service-notebook-publisher"]
    assert query["redirect_uri"] == [f"{SERVICE_PREFIX}/oauth_callback"]
    assert query["response_type"] == ["code"]
    assert query["code_challenge_method"] == ["S256"]
    assert "Secure" in start.headers["set-cookie"]
    assert "HttpOnly" in start.headers["set-cookie"]
    return query


def _finish_login(browser: TestClient, token: str, state: str) -> int:
    """Come back from the hub with a code for the token.

    :returns: The callback's status code.
    """
    return browser.get(
        f"{SERVICE_PREFIX}/oauth_callback",
        params={"code": token, "state": state},
        headers=NAVIGATE,
        follow_redirects=False,
    ).status_code


def _login(browser: TestClient, token: str) -> str:
    """Log the browser in through the hub as the token's user.

    :returns: The XSRF token on the page.
    """
    query = _start_login(browser)
    done = browser.get(
        f"{SERVICE_PREFIX}/oauth_callback",
        params={"code": token, "state": query["state"][0]},
        headers=NAVIGATE,
        follow_redirects=False,
    )
    assert done.status_code == 303, done.text
    assert done.headers["location"] == PAGE
    assert SESSION_COOKIE in browser.cookies

    hub_auth: StubHubAuth = browser.app.state.hub_auth
    verifier = hub_auth.code_verifiers[-1]
    assert verifier is not None
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
    assert query["code_challenge"] == [challenge.decode().rstrip("=")]

    page = browser.get(PAGE, headers=NAVIGATE)
    assert page.status_code == 200, page.text
    match = XSRF_META.search(page.text)
    assert match is not None
    return match[1]


def test_page_sends_a_browser_without_a_session_to_the_hub(api: TestClient) -> None:
    response = api.get(PAGE, follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"].startswith("/hub/api/oauth2/authorize?")
    # Not even a bare session cookie gets past the hub login.
    api.cookies.set(SESSION_COOKIE, "unknown", path=PAGE)
    assert api.get(PAGE, follow_redirects=False).status_code == 302


def test_page_without_slash_redirects_to_page(api: TestClient) -> None:
    response = api.get(SERVICE_PREFIX, follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"] == PAGE


def test_login_needs_the_browsers_own_state(api: TestClient) -> None:
    api.get(PAGE, follow_redirects=False)
    response = api.get(
        f"{SERVICE_PREFIX}/oauth_callback",
        params={"code": "alice-token", "state": "someone-elses-state"},
        follow_redirects=False,
    )
    assert response.status_code == 403
    assert SESSION_COOKIE not in api.cookies


def test_login_refuses_a_token_without_the_access_scope(api: TestClient) -> None:
    start = api.get(PAGE, follow_redirects=False)
    state = parse_qs(urlsplit(start.headers["location"]).query)["state"][0]
    response = api.get(
        f"{SERVICE_PREFIX}/oauth_callback",
        params={"code": "unscoped-token", "state": state},
        follow_redirects=False,
    )
    assert response.status_code == 403
    assert SESSION_COOKIE not in api.cookies


def test_page_lists_only_the_callers_notebooks(api: TestClient) -> None:
    _publish(api, "alices-report", "alice-token")
    _publish(api, "bobs-report", "bob-token")
    _login(api, "alice-token")

    page = api.get(PAGE)
    assert "alices-report" in page.text
    assert "https://apps.nb-ci.data.ol.mit.edu/alices-report/" in page.text
    assert "bobs-report" not in page.text
    assert "Running, ready" in page.text
    assert "default-src 'none'" in page.headers["content-security-policy"]
    assert page.headers["cache-control"] == "no-store"


def test_page_escapes_log_lines(
    api: TestClient, cluster: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    _publish(api, "q3", "alice-token")
    monkeypatch.setattr(
        cluster,
        "pod_logs",
        lambda *_: "<script>alert(1)</script>\n?access_token=s3cret-token",
    )
    _login(api, "alice-token")

    page = api.get(PAGE).text
    assert "<script>alert(1)</script>" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page
    assert "s3cret-token" not in page


def test_cookie_unpublish_needs_the_sessions_xsrf_token(api: TestClient) -> None:
    _publish(api, "q3", "alice-token")
    alice_xsrf = _login(api, "alice-token")
    bob = _browser(api)
    bob_xsrf = _login(bob, "bob-token")

    assert api.delete(f"{API}/q3").status_code == 403
    assert api.delete(f"{API}/q3", headers={"X-XSRFToken": "0" * 64}).status_code == 403
    # Another session's token doesn't carry over.
    assert api.delete(f"{API}/q3", headers={"X-XSRFToken": bob_xsrf}).status_code == 403
    # Bob's own session may not unpublish Alice's notebook.
    assert bob.delete(f"{API}/q3", headers={"X-XSRFToken": bob_xsrf}).status_code == 403
    assert "q3" in api.get(PAGE).text

    # What the page's unpublish button sends: a script fetch with the token.
    page = api.get(PAGE, headers=NAVIGATE).text
    assert '["X-XSRFToken"]: xsrfToken' in page
    response = api.delete(
        f"{API}/q3", headers={**SCRIPT_FETCH, "X-XSRFToken": alice_xsrf}
    )
    assert response.status_code == 204, response.text
    assert "You have no published notebooks." in api.get(PAGE).text


def test_a_script_cannot_read_the_page_or_the_api_with_the_cookie(
    api: TestClient,
) -> None:
    # A script in a user's server at /user/<name>/ is the same origin.
    _publish(api, "q3", "alice-token")
    xsrf = _login(api, "alice-token")

    page = api.get(PAGE, headers=SCRIPT_FETCH)
    assert page.status_code == 403
    assert xsrf not in page.text
    assert api.get(API, headers=SCRIPT_FETCH).status_code == 403
    assert api.get(f"{API}/q3", headers=SCRIPT_FETCH).status_code == 403
    # A same-origin no-cors response is readable too, unlike a cross-origin one.
    for site in ("same-origin", "cross-site"):
        no_cors = {"Sec-Fetch-Mode": "no-cors", "Sec-Fetch-Site": site}
        page = api.get(PAGE, headers=no_cors)
        assert page.status_code == 403
        assert xsrf not in page.text
        assert api.get(API, headers=no_cors).status_code == 403

    with_token = api.get(f"{API}/q3", headers={**SCRIPT_FETCH, "X-XSRFToken": xsrf})
    assert with_token.json()["restarts"] == 0
    # Nothing opens the API in the address bar, so a navigation needs it too.
    assert api.get(API, headers=NAVIGATE).status_code == 403


def test_a_frame_cannot_load_the_page_or_the_api_with_the_cookie(
    api: TestClient,
) -> None:
    # An iframe load is a navigation too, and a same-origin parent reads it.
    _publish(api, "q3", "alice-token")
    xsrf = _login(api, "alice-token")

    page = api.get(PAGE, headers=IFRAME)
    assert page.status_code == 403
    assert xsrf not in page.text
    for path in (API, f"{API}/q3"):
        response = api.get(path, headers=IFRAME)
        assert response.status_code == 403
        assert "q3" not in response.text


def test_every_response_refuses_framing(api: TestClient) -> None:
    _publish(api, "q3", "alice-token")
    _login(api, "alice-token")
    responses = [
        api.get(API, headers={"Authorization": "token alice-token"}),
        api.get(f"{API}/q3", headers=IFRAME),
        api.get(PAGE, headers=NAVIGATE),
    ]
    assert [response.status_code for response in responses] == [200, 403, 200]
    for response in responses:
        assert response.headers["x-frame-options"] == "DENY"
        assert "frame-ancestors 'none'" in response.headers["content-security-policy"]
    # The page keeps its own policy alongside.
    assert "default-src 'none'" in responses[2].headers["content-security-policy"]


def test_page_lists_a_notebook_whose_status_kubernetes_wont_return(
    api: TestClient, cluster: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    _publish(api, "broken", "alice-token")
    _publish(api, "q3", "alice-token")
    pod_logs = cluster.pod_logs

    def logs_unless_broken(name: str, tail_lines: int) -> str:
        if name == "broken":
            raise client.ApiException(status=500, reason="Internal Server Error")
        return pod_logs(name, tail_lines)

    monkeypatch.setattr(cluster, "pod_logs", logs_unless_broken)
    xsrf = _login(api, "alice-token")

    page = api.get(PAGE, headers=NAVIGATE)
    assert page.status_code == 200, page.text
    assert "Status unavailable" in page.text
    assert 'data-unpublish="broken"' in page.text
    assert "Running, ready" in page.text
    response = api.delete(
        f"{API}/broken", headers={**SCRIPT_FETCH, "X-XSRFToken": xsrf}
    )
    assert response.status_code == 204, response.text


def test_login_refuses_a_state_this_browser_was_not_given(api: TestClient) -> None:
    # No state cookie at all, and an empty ?state=.
    assert _finish_login(api, "bob-token", "") == 403
    # A state the publisher issued to someone else's browser.
    attacker = _browser(api)
    attackers_state = _start_login(attacker)["state"][0]
    assert _finish_login(api, "bob-token", attackers_state) == 403
    # A state the publisher never issued, in a cookie under the unsuffixed name.
    api.cookies.set(f"{SESSION_COOKIE}-oauth-state", "forged", path=PAGE)
    assert _finish_login(api, "bob-token", "forged") == 403
    assert SESSION_COOKIE not in api.cookies


def test_login_state_is_used_once(api: TestClient) -> None:
    state = _start_login(api)["state"][0]
    [state_cookie] = [
        name for name in api.cookies if name.startswith(f"{SESSION_COOKIE}-oauth-")
    ]
    assert _finish_login(api, "alice-token", state) == 303
    replay = _browser(api)
    replay.cookies.set(state_cookie, state, path=PAGE)
    assert _finish_login(replay, "bob-token", state) == 403


def test_logins_in_two_tabs_at_once_both_finish(api: TestClient) -> None:
    first = _start_login(api)["state"][0]
    second = _start_login(api)["state"][0]
    assert _finish_login(api, "alice-token", second) == 303
    assert _finish_login(api, "alice-token", first) == 303


def test_token_requests_need_no_xsrf_token(api: TestClient) -> None:
    _publish(api, "q3", "alice-token")
    _login(api, "alice-token")
    # The Authorization header wins over the session cookie.
    response = api.delete(f"{API}/q3", headers={"Authorization": "token alice-token"})
    assert response.status_code == 204, response.text


def test_non_ascii_xsrf_token_and_state_are_refused(api: TestClient) -> None:
    _publish(api, "q3", "alice-token")
    _login(api, "alice-token")
    response = api.delete(f"{API}/q3", headers={"X-XSRFToken": "é".encode("latin-1")})
    assert response.status_code == 403
    api.get(PAGE, follow_redirects=False)
    response = api.get(
        f"{SERVICE_PREFIX}/oauth_callback",
        params={"code": "alice-token", "state": "é"},
        follow_redirects=False,
    )
    assert response.status_code == 403


@pytest.mark.parametrize("missing", ["JUPYTERHUB_CLIENT_ID", "JUPYTERHUB_API_TOKEN"])
def test_build_hub_auth_needs_oauth_client_credentials(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.setenv("JUPYTERHUB_SERVICE_NAME", "notebook-publisher")
    monkeypatch.setenv("JUPYTERHUB_CLIENT_ID", "service-notebook-publisher")
    monkeypatch.setenv("JUPYTERHUB_API_TOKEN", "publisher-api-token")
    assert build_hub_auth(SERVICE_PREFIX).cookie_path == PAGE
    monkeypatch.delenv(missing)
    with pytest.raises(RuntimeError, match=missing):
        build_hub_auth(SERVICE_PREFIX)
