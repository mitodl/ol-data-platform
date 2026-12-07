import base64
import json

import pytest
from notebook_publisher import render
from notebook_publisher.settings import Settings
from notebook_publisher.validation import NotebookUpdate
from pydantic import ValidationError

from notebook_publisher_tests.conftest import (
    APP_ENV,
    FE_HOST,
    HOST_ALIASES,
    NOTEBOOK,
    OIDC_PLUGIN,
)

OWNER = {
    "apiVersion": "marimo.io/v1alpha1",
    "kind": "MarimoNotebook",
    "name": "q3",
    "uid": "u-1",
}


def test_notebook_runs_as_the_published_service_account(settings: Settings) -> None:
    notebook = render.render_notebook(
        "q3",
        "someone@mit.edu",
        NotebookUpdate(content=NOTEBOOK, git_commit="abc1234"),
        "r1",
        "2026-11-25T00:00:00+00:00",
        settings,
    )
    spec = notebook["spec"]
    overrides = spec["podOverrides"]
    assert spec["mode"] == "run"
    assert spec["image"] == settings.runtime_image
    assert spec["auth"]["password"]["secretKeyRef"]["name"] == "q3-token-r1"
    assert overrides["serviceAccountName"] == "marimo-published"
    assert overrides["automountServiceAccountToken"] is False
    assert overrides["securityContext"]["runAsNonRoot"] is True
    # The marimo-published-notebooks admission policy in ol-infrastructure
    # (marimo_data) pins this list element for element, order included.
    assert overrides["containers"][0]["args"] == [
        "run",
        "--headless",
        "--host=0.0.0.0",
        "--port=2718",
        "--token-password-file",
        "/etc/marimo/password",
        "--base-url=/q3",
        "--allow-origins=https://apps.nb-ci.data.ol.mit.edu",
        "--sandbox",
        "/home/marimo/notebooks/notebook.py",
    ]
    assert {c["name"] for c in overrides["initContainers"]} == set(
        render.INIT_CONTAINERS
    )
    assert "sidecars" not in spec
    assert "mounts" not in spec
    metadata = notebook["metadata"]
    assert metadata["annotations"][render.OWNER_ANNOTATION] == "someone@mit.edu"
    assert metadata["annotations"][render.GIT_COMMIT_ANNOTATION] == "abc1234"
    assert render.GIT_REMOTE_ANNOTATION not in metadata["annotations"]
    assert metadata["labels"][render.ACCESS_LABEL] == "keycloak"
    assert all(len(value) <= 63 for value in metadata["labels"].values())


def test_notebook_reaches_the_starrocks_fe_by_its_certificate_name(
    settings: Settings,
) -> None:
    notebook = render.render_notebook(
        "q3",
        "someone@mit.edu",
        NotebookUpdate(content=NOTEBOOK),
        "r1",
        "2026-11-25T00:00:00+00:00",
        settings,
    )
    overrides = notebook["spec"]["podOverrides"]
    assert overrides["containers"][0]["env"] == [
        {"name": "STARROCKS_CATALOG", "value": "ol_data_lake_ci"},
        {"name": "STARROCKS_HOST", "value": FE_HOST},
    ]
    assert overrides["hostAliases"] == [{"ip": "10.100.12.34", "hostnames": [FE_HOST]}]


def test_settings_read_the_app_env_and_host_aliases_as_json(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("apps_host", "runtime_image", "shared_plugin_config_name"):
        monkeypatch.setenv(
            f"NOTEBOOK_PUBLISHER_{name.upper()}", getattr(settings, name)
        )
    monkeypatch.setenv(
        "NOTEBOOK_PUBLISHER_OIDC_PLUGIN_FILE", str(settings.oidc_plugin_file)
    )
    monkeypatch.setenv("NOTEBOOK_PUBLISHER_APP_ENV", json.dumps(APP_ENV))
    monkeypatch.setenv("NOTEBOOK_PUBLISHER_APP_HOST_ALIASES", json.dumps(HOST_ALIASES))
    from_env = Settings()
    assert from_env.app_env == APP_ENV
    assert from_env.app_host_aliases == HOST_ALIASES


def test_secrets_carry_the_token_and_its_basic_header(settings: Settings) -> None:
    token_secret, auth_secret = render.render_secrets(
        "q3", "r1", "tok", OWNER, settings
    )
    assert token_secret["metadata"]["name"] == "q3-token-r1"
    assert token_secret["stringData"] == {"password": "tok"}  # pragma: allowlist secret
    assert auth_secret["metadata"]["name"] == "q3-route-auth-r1"
    header = auth_secret["stringData"]["headers.set.Authorization"]
    assert base64.b64decode(header.removeprefix("Basic ")) == b"marimo:tok"
    assert token_secret["metadata"]["ownerReferences"] == [OWNER]


def test_route_forwards_only_the_access_token(settings: Settings) -> None:
    route = render.render_route("q3", "r1", OWNER, settings)
    assert route["spec"]["ingressClassName"] == "apache-apisix"
    assert route["metadata"]["ownerReferences"] == [OWNER]
    (http,) = route["spec"]["http"]
    assert http["match"] == {
        "hosts": ["apps.nb-ci.data.ol.mit.edu"],
        "paths": ["/q3", "/q3/*"],
    }
    assert http["websocket"] is True
    assert http["backends"] == [{"serviceName": "q3", "servicePort": 2718}]
    oidc, rewrite = http["plugins"]
    assert oidc["secretRef"] == OIDC_PLUGIN["secretRef"]
    config = oidc["config"]
    assert config["scope"] == "openid profile email"
    assert config["unauth_action"] == "auth"
    assert config["logout_path"] == "/q3/logout/oidc"
    assert config["set_access_token_header"] is True
    assert config["set_id_token_header"] is False
    assert config["set_userinfo_header"] is False
    assert rewrite["secretRef"] == "q3-route-auth-r1"  # pragma: allowlist secret
    assert set(rewrite["config"]["headers"]["remove"]) == {
        "Cookie",
        "X-ID-Token",
        "X-Userinfo",
        "X_Access_Token",
    }


def test_route_leaves_the_shared_oidc_config_alone(settings: Settings) -> None:
    render.render_route("q3", "r1", OWNER, settings)
    assert settings.oidc_plugin["config"]["logout_path"] == "/logout/oidc"


@pytest.mark.parametrize(
    ("app_env", "host_aliases", "problem"),
    [
        ({"STARROCKS_CATALOG": "ol_data_lake_ci"}, HOST_ALIASES, "no STARROCKS_HOST"),
        ({**APP_ENV, "STARROCKS_CATALOG": ""}, HOST_ALIASES, "no STARROCKS_CATALOG"),
        (APP_ENV, {}, "no entry for STARROCKS_HOST"),
        (APP_ENV, {FE_HOST: "fe.internal"}, "not an IP"),
    ],
    ids=["no-host", "empty-catalog", "no-alias", "alias-not-an-ip"],
)
def test_settings_refuse_apps_that_cannot_reach_starrocks(
    settings: Settings,
    app_env: dict[str, str],
    host_aliases: dict[str, str],
    problem: str,
) -> None:
    fields = settings.model_dump(include=set(Settings.model_fields) - {"app_env"})
    fields["app_host_aliases"] = host_aliases
    with pytest.raises(ValidationError, match=problem):
        Settings(**fields, app_env=app_env)


def test_hostnames_sharing_an_ip_render_as_one_alias(settings: Settings) -> None:
    # A strategic merge keys hostAliases by ip, so separate entries would collapse.
    shared = settings.model_copy(
        update={"app_host_aliases": {**HOST_ALIASES, "fe-2.example": "10.100.12.34"}}
    )
    assert render.host_aliases(shared) == [
        {"ip": "10.100.12.34", "hostnames": ["fe-2.example", FE_HOST]}
    ]
