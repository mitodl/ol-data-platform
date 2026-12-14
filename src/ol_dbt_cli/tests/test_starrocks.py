"""Tests for commands/starrocks.py — StarRocks target/env resolution and credential injection."""

from __future__ import annotations

import base64
import datetime
import importlib.machinery
import json
import os
import re
import socket
import threading
import time
import types
from collections import deque
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import yaml

from ol_dbt_cli.commands.run import IndirectSelection
from ol_dbt_cli.commands.starrocks import (
    _ENVS,
    _GLUE_DATABASE_NAME,
    _LAKE_TARGETS,
    _id_token_env_var,
    _local_port,
    _local_raw_row_counts,
    _port_is_free,
    _profile_schema,
    _report_local_branches,
    _start_port_forward,
    cleanup,
    list_orphan_grants,
    orphan_grants,
    run,
)

# ---------------------------------------------------------------------------
# _ENVS config consistency
# ---------------------------------------------------------------------------

_REQUIRED_ENV_KEYS = {
    "host",
    "eks_context",
    "k8s_namespace",
    "fe_service",
    "vault_addr",
    "vault_mount",
    "dbt_target",
    # Which lake to READ, independent of the cluster dbt_target connects to.
    # Required so adding an environment cannot leave it to be inferred from a
    # target name, which is the RFC 12711 step 1 defect.
    "data_lake_env",
}


@pytest.mark.parametrize("env_name", list(_ENVS))
def test_env_config_has_required_keys(env_name: str) -> None:
    assert _REQUIRED_ENV_KEYS <= _ENVS[env_name].keys()


@pytest.mark.parametrize("env_name", list(_ENVS))
def test_data_lake_env_is_a_real_catalog(env_name: str) -> None:
    """Interpolated into `ol_data_lake_<env>`, so a typo fails only at query time."""
    assert _ENVS[env_name]["data_lake_env"] in {"local", "ci", "qa", "production"}


def test_ci_reads_its_own_lake() -> None:
    """vault-ci has no QA logins, and a CI build must not read QA's changing data."""
    assert _ENVS["ci"]["data_lake_env"] == "ci"
    assert _ENVS["ci"]["vault_addr"] == "https://vault-ci.odl.mit.edu"


def test_dev_is_the_local_lake() -> None:
    """`dev` is the k3d lake: its own cluster and catalog, and no Vault."""
    assert _ENVS["dev"]["dbt_target"] == "starrocks_local"
    assert _ENVS["dev"]["host"] == "127.0.0.1"
    assert _ENVS["dev"]["data_lake_env"] == "local"
    assert _ENVS["dev"]["vault_addr"] is None
    assert _ENVS["dev"]["port_forward"] is False


def test_ci_connects_directly_like_production() -> None:
    """Ci has no port-forward and connects directly, like production.

    Both connect directly to their FE service, unlike qa's port-forwarded
    dev workflow.
    """
    assert _ENVS["ci"]["port_forward"] is False
    assert _ENVS["ci"]["dbt_target"] == _ENVS["production"]["dbt_target"]


def test_ci_logs_in_through_ci_vault() -> None:
    """CI StarRocks's database secrets engine is in vault-ci (mitodl/ol-data-platform#3185 for bin/starrocks-auth)."""
    assert _ENVS["ci"]["vault_addr"] == "https://vault-ci.odl.mit.edu"


# ---------------------------------------------------------------------------
# _LAKE_TARGETS against profiles.yml and dbt_project.yml
# ---------------------------------------------------------------------------

_DBT_DIR = Path(__file__).parents[2] / "ol_dbt"
_PROFILE_OUTPUTS = yaml.safe_load((_DBT_DIR / "profiles.yml").read_text())["open_learning"]["outputs"]
_STARROCKS_PROFILE_TARGETS = {name for name, output in _PROFILE_OUTPUTS.items() if output["type"] == "starrocks"}
_LOCATION_ROOTS = yaml.safe_load((_DBT_DIR / "dbt_project.yml").read_text())["vars"]["iceberg_schema_location_roots"]


def test_every_lake_profile_is_declared() -> None:
    """A lake profile missing here would reach dbt with no profile schema made for it."""
    lake_outputs = {
        name
        for name, output in _PROFILE_OUTPUTS.items()
        if output["type"] == "starrocks" and output.get("catalog", "default_catalog") != "default_catalog"
    }
    # The local-dev stack creates ol_warehouse_local itself.
    assert lake_outputs - {"starrocks_local"} == set(_LAKE_TARGETS)


@pytest.mark.parametrize("target", list(_LAKE_TARGETS))
def test_lake_target_matches_its_profile(target: str) -> None:
    lake = _LAKE_TARGETS[target]
    output = _PROFILE_OUTPUTS[target]
    assert output["catalog"] == lake.catalog
    assert output["schema"].startswith(lake.schema)
    assert ("schema_suffix" in output["schema"]) == (lake.suffix != "none")
    assert lake.env in _ENVS
    assert lake.catalog in _LOCATION_ROOTS


ALICE_LOGIN = "3f2a8b1c-0d4e-4f5a-9b6c-7d8e9f0a1b2c"


@pytest.fixture
def alice(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Log in as alice to QA and production, as `bin/starrocks-auth --output exec` would.

    Her StarRocks login is her Keycloak user id, which is not a Glue name, so a
    copy named after the login rather than STARROCKS_DEV_NAME would fail.
    """
    token_file = _id_token_file(tmp_path, expires_in=3600)
    monkeypatch.setenv("STARROCKS_USER", ALICE_LOGIN)
    monkeypatch.setenv("STARROCKS_DEV_NAME", "alice")
    for env in ("qa", "production"):
        monkeypatch.setenv(_id_token_env_var(env), str(token_file))
    return token_file


# (target, --vars given, schema_suffix the CLI passes dbt, schema). A login target
# gets the suffix from STARROCKS_DEV_NAME (alice) and schema_label.
_RENDER_CASES = [
    ("ci", {}, None, "ol_warehouse_ci"),
    ("ci", {"schema_suffix": ""}, None, "ol_warehouse_ci"),
    ("ci", {"schema_suffix": "pr_123"}, None, "ol_warehouse_ci_pr_123"),
    ("starrocks_dev_qa", {}, "alice", "ol_warehouse_qa_alice"),
    ("starrocks_qa_lake", {}, None, "ol_warehouse_qa"),
    ("starrocks_production_lake", {}, None, "ol_warehouse_production"),
    ("starrocks_dev_production", {}, "alice", "ol_warehouse_production_alice"),
    ("starrocks_dev_production", {"schema_label": "zendesk"}, "alice_zendesk", "ol_warehouse_production_alice_zendesk"),
]


@pytest.mark.parametrize(("target", "cli_vars", "login_suffix", "schema"), _RENDER_CASES)
def test_profile_schema_is_what_dbt_renders(
    alice: Path, target: str, cli_vars: dict[str, str], login_suffix: str | None, schema: str
) -> None:
    """_profile_schema has to name the database dbt will connect to, or dbt makes its own without a location."""
    profile = pytest.importorskip("dbt.config.profile")
    renderer = pytest.importorskip("dbt.config.renderer")
    from dbt_common.context import set_invocation_context  # noqa: PLC0415

    set_invocation_context(
        {
            "DBT_STARROCKS_USERNAME": "u",
            "DBT_STARROCKS_PASSWORD": "p",
            "STARROCKS_USER": ALICE_LOGIN,
            _id_token_env_var(_LAKE_TARGETS[target].env): str(alice),
        }
    )
    dbt_vars = cli_vars | ({"schema_suffix": login_suffix} if login_suffix else {})
    raw = yaml.safe_load((_DBT_DIR / "profiles.yml").read_text())["open_learning"]
    _, rendered = profile.Profile.render_profile(raw, "open_learning", target, renderer.ProfileRenderer(dbt_vars))

    assert rendered["schema"] == schema
    assert rendered["catalog"] == _LAKE_TARGETS[target].catalog
    assert _profile_schema(target, _LAKE_TARGETS[target], cli_vars) == (schema, login_suffix)


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_lake_target_refuses_another_env_s_cluster(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """The CI cluster reads ol_data_lake_qa but cannot write it, and production has no CI lake."""
    with pytest.raises(SystemExit):
        run(env="ci", target="starrocks_qa_lake")
    with pytest.raises(SystemExit):
        run(env="production", target="ci")

    mock_fetch.assert_not_called()
    mock_dbt_run.assert_not_called()


@pytest.mark.parametrize(
    ("env", "target", "cli_vars"),
    [
        # A developer copy is named after STARROCKS_DEV_NAME; a hand-picked name is refused.
        ("qa", "starrocks_dev_qa", "{schema_suffix: bob}"),
        ("production", "starrocks_dev_production", "{schema_suffix: ''}"),
        # schema_label means nothing to the other lake targets, so it isn't ignored silently.
        ("qa", "starrocks_qa_lake", "{schema_label: zendesk}"),
        ("ci", "ci", "{schema_label: zendesk}"),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_lake_target_refuses_a_var_it_would_not_use(  # noqa: PLR0913
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect, alice: Path, env: str, target: str, cli_vars: str
) -> None:
    with pytest.raises(SystemExit):
        run(env=env, target=target, vars=cli_vars)

    mock_fetch.assert_not_called()
    mock_connect.assert_not_called()
    mock_dbt_run.assert_not_called()


@pytest.mark.parametrize(
    ("dev_name", "cli_vars"),
    [
        # Names Glue can't load.
        ("alice", "{schema_label: my-branch}"),
        ("a.lice", None),
        # The sources strip schema_suffix with a plain replace: "use" is inside
        # "warehouse", and "stag" inside "staging".
        ("use", None),
        ("stag", None),
        # Would build into alice's own unlabelled staging schema.
        ("alice", "{schema_label: staging}"),
        # Starts with a layer name, so cleanup could never drop the copy.
        ("raw_example_com_3f2a8b1c", None),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_developer_lake_target_refuses_a_schema_name_it_cannot_use(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    mock_connect,
    alice: Path,
    monkeypatch: pytest.MonkeyPatch,
    dev_name: str,
    cli_vars: str | None,
) -> None:
    monkeypatch.setenv("STARROCKS_DEV_NAME", dev_name)
    with pytest.raises(SystemExit):
        run(env="qa", target="starrocks_dev_qa", vars=cli_vars)

    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_connect.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_developer_lake_target_keeps_the_other_vars(
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect, alice: Path
) -> None:
    """The rewritten --vars still carries what was passed, with its YAML types (a date stays a date)."""
    run(
        env="qa",
        target="starrocks_dev_qa",
        vars="{schema_label: zendesk, edxorg_migration_entitlement_expiration_cutoff: 2025-01-01}",
    )

    _, run_kwargs = mock_dbt_run.call_args
    assert yaml.safe_load(run_kwargs["vars"]) == {
        "schema_label": "zendesk",
        "schema_suffix": "alice_zendesk",
        "edxorg_migration_entitlement_expiration_cutoff": datetime.date(2025, 1, 1),
    }


@pytest.mark.parametrize(
    ("env", "target", "dev_name", "cli_vars"),
    [
        # Seeds would land in the canonical dimensional schema.
        ("production", "starrocks_dev_production", "dimensional", None),
        # The profile schema would be the raw schema the loaders write.
        ("production", "starrocks_dev_production", "raw", None),
        ("qa", "starrocks_dev_qa", "staging", None),
        ("ci", "ci", "alice", "{schema_suffix: mart}"),
    ],
)
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_suffixed_lake_target_refuses_a_canonical_schema(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    alice: Path,
    monkeypatch: pytest.MonkeyPatch,
    env: str,
    target: str,
    dev_name: str,
    cli_vars: str | None,
) -> None:
    monkeypatch.setenv("STARROCKS_DEV_NAME", dev_name)
    with pytest.raises(SystemExit) as exc_info:
        run(env=env, target=target, vars=cli_vars)

    assert exc_info.value.code == 1
    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_dbt_run.assert_not_called()


@pytest.mark.parametrize(
    ("env", "target", "cli_vars", "allow_canonical_writes"),
    [
        ("qa", "starrocks_qa_lake", "{schema_suffix: alice}", False),
        # YAML reads these as falsy values, and they were still passed.
        ("qa", "starrocks_qa_lake", "{schema_suffix: 0}", False),
        ("qa", "starrocks_qa_lake", "{schema_suffix: ''}", False),
        # The flag allows the canonical schemas, not a suffix the profile drops.
        ("production", "starrocks_production_lake", "{schema_suffix: alice}", True),
    ],
)
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_canonical_lake_target_refuses_a_schema_suffix(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    env: str,
    target: str,
    cli_vars: str,
    allow_canonical_writes: bool,  # noqa: FBT001
) -> None:
    """The profile drops the suffix, so dbt would build the canonical schemas the caller asked to avoid."""
    with pytest.raises(SystemExit) as exc_info:
        run(env=env, target=target, vars=cli_vars, allow_canonical_writes=allow_canonical_writes)

    assert exc_info.value.code == 1
    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_canonical_production_lake_target_needs_the_flag(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """A laptop build of starrocks_production_lake writes the schemas the production build owns."""
    with pytest.raises(SystemExit) as exc_info:
        run(env="production", target="starrocks_production_lake")

    assert exc_info.value.code == 1
    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_canonical_production_lake_target_runs_with_the_flag(
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect
) -> None:
    mock_fetch.return_value = ("user", "pass")
    run(env="production", target="starrocks_production_lake", allow_canonical_writes=True)

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == "starrocks_production_lake"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_production_default_target_needs_the_flag_to_write(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """--env production defaults to starrocks_production, which rebuilds the b2b_analytics views."""
    with pytest.raises(SystemExit) as exc_info:
        run(env="production")

    assert exc_info.value.code == 1
    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_readonly_does_not_exempt_an_oidc_profile(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """starrocks_qa logs in with its own OIDC identity, so the readonly Vault role says nothing about it."""
    with pytest.raises(SystemExit) as exc_info:
        run(env="production", target="starrocks_qa", vault_role="readonly")

    assert exc_info.value.code == 1
    mock_fetch.assert_not_called()
    mock_dbt_run.assert_not_called()


@pytest.mark.parametrize(("vault_role", "allow_canonical_writes"), [("readonly", False), (None, True)])
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_production_default_target_runs_readonly_or_with_the_flag(  # noqa: PLR0913
    mock_fetch, mock_port_forward, mock_dbt_run, vault_role: str | None, allow_canonical_writes: bool
) -> None:
    mock_fetch.return_value = ("user", "pass")
    run(env="production", vault_role=vault_role, allow_canonical_writes=allow_canonical_writes)

    _, run_kwargs = mock_dbt_run.call_args
    assert run_kwargs["target"] == "starrocks_production"


@pytest.mark.parametrize(
    ("env", "target", "cli_vars", "schema", "host"),
    [
        ("ci", "ci", None, "ol_warehouse_ci", _ENVS["ci"]["host"]),
        ("ci", "ci", "{schema_suffix: pr_123}", "ol_warehouse_ci_pr_123", _ENVS["ci"]["host"]),
        # qa reaches the FE through the port-forward. The developer targets log in
        # with OIDC; test_oidc_lake_target_builds_as_the_developer covers them.
        ("qa", "starrocks_qa_lake", None, "ol_warehouse_qa", "127.0.0.1"),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_lake_target_gets_its_profile_schema_with_a_location_first(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    mock_connect,
    env: str,
    target: str,
    cli_vars: str | None,
    schema: str,
    host: str,
) -> None:
    mock_fetch.return_value = ("user", "pass")
    mock_port_forward.return_value = 19030
    calls: list[str] = []
    mock_connect.return_value.cursor.return_value.execute.side_effect = lambda sql: calls.append(sql)
    mock_dbt_run.side_effect = lambda *_, **__: calls.append("dbt")

    run(env=env, target=target, vars=cli_vars)

    catalog = _LAKE_TARGETS[target].catalog
    _, kwargs = mock_connect.call_args
    assert (kwargs["user"], kwargs["password"]) == ("user", "pass")  # pragma: allowlist secret
    assert kwargs["host"] == host
    # Through the forward, whichever local port it chose; otherwise the FE's own.
    assert kwargs["port"] == (19030 if host == "127.0.0.1" else 9030)
    # app cannot create databases in a lake catalog.
    assert mock_fetch.call_args.args[3] == "admin"
    assert calls == [
        f"CREATE DATABASE IF NOT EXISTS `{catalog}`.`{schema}` "
        f'PROPERTIES ("location" = "{_LOCATION_ROOTS[catalog]}/{schema}")',
        "dbt",
    ]
    mock_connect.return_value.close.assert_called_once()


@pytest.mark.parametrize(
    ("env", "target", "token_var", "cli_vars", "schema"),
    [
        ("qa", "starrocks_dev_qa", "STARROCKS_QA_ID_TOKEN_FILE", None, "ol_warehouse_qa_alice"),
        (
            "production",
            "starrocks_dev_production",
            "STARROCKS_PRODUCTION_ID_TOKEN_FILE",
            "{schema_label: zendesk}",
            "ol_warehouse_production_alice_zendesk",
        ),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_oidc_lake_target_builds_as_the_developer(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    mock_connect,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env: str,
    target: str,
    token_var: str,
    cli_vars: str | None,
    schema: str,
) -> None:
    """The copy is named after STARROCKS_DEV_NAME, logs in as the login with its token; Vault is never asked."""
    token_file = _id_token_file(tmp_path, expires_in=3600)
    monkeypatch.setenv("STARROCKS_USER", ALICE_LOGIN)
    monkeypatch.setenv("STARROCKS_DEV_NAME", "alice")
    monkeypatch.setenv(token_var, str(token_file))
    calls: list[str] = []
    mock_connect.return_value.cursor.return_value.execute.side_effect = lambda sql: calls.append(sql)

    run(env=env, target=target, vars=cli_vars)

    mock_fetch.assert_not_called()
    assert "DBT_STARROCKS_PASSWORD" not in os.environ
    _, kwargs = mock_connect.call_args
    assert kwargs["user"] == ALICE_LOGIN
    assert kwargs["auth_plugin"] == "authentication_openid_connect_client"
    assert kwargs["openid_token_file"] == str(token_file)
    assert "password" not in kwargs
    catalog = _LAKE_TARGETS[target].catalog
    assert calls == [
        f"CREATE DATABASE IF NOT EXISTS `{catalog}`.`{schema}` "
        f'PROPERTIES ("location" = "{_LOCATION_ROOTS[catalog]}/{schema}")'
    ]
    _, run_kwargs = mock_dbt_run.call_args
    assert run_kwargs["target"] == target
    # The profile and dev_schema_source read the name through schema_suffix.
    assert f"{_LAKE_TARGETS[target].schema}_{yaml.safe_load(run_kwargs['vars'])['schema_suffix']}" == schema


def _jwt(claims: dict[str, Any]) -> str:
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


def _id_token_file(directory: Path, expires_in: int) -> Path:
    """Write a JWT-shaped token whose ``exp`` is *expires_in* seconds from now."""
    path = directory / "alice.id_token"
    path.write_text(_jwt({"exp": time.time() + expires_in}))
    return path


@pytest.mark.parametrize(
    ("setup", "vault_role"),
    [
        pytest.param({"STARROCKS_DEV_NAME": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "live"}, None, id="no-user"),
        # A token file left by --mode ci or an older starrocks-auth, which name no copy.
        pytest.param({"STARROCKS_USER": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "live"}, None, id="no-dev-name"),
        pytest.param({"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice"}, None, id="no-token-file"),
        # --mode vault, or --output env for production, leaves no QA token file.
        pytest.param(
            {"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice", "STARROCKS_PRODUCTION_ID_TOKEN_FILE": "live"},
            None,
            id="other-env",
        ),
        pytest.param(
            {"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "missing"},
            None,
            id="file-gone",
        ),
        pytest.param(
            {"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "expired"},
            None,
            id="expired",
        ),
        pytest.param(
            {"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "expiring"},
            None,
            id="expiring",
        ),
        pytest.param(
            {"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "garbage"},
            None,
            id="not-a-jwt",
        ),
        pytest.param(
            {"STARROCKS_USER": "alice", "STARROCKS_DEV_NAME": "alice", "STARROCKS_QA_ID_TOKEN_FILE": "live"},
            "readonly",
            id="vault-role",
        ),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_oidc_lake_target_refuses_without_a_live_token(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    mock_connect,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    setup: dict[str, str],
    vault_role: str | None,
) -> None:
    """Nothing connects unless bin/starrocks-auth left this env's token with time on it."""
    for name in ("live", "expired", "expiring"):
        (tmp_path / name).mkdir()
    (tmp_path / "garbage.id_token").write_text("not a token")
    files = {
        "live": str(_id_token_file(tmp_path / "live", expires_in=3600)),
        "expired": str(_id_token_file(tmp_path / "expired", expires_in=-60)),
        # Inside starrocks-auth's 30 s stale window.
        "expiring": str(_id_token_file(tmp_path / "expiring", expires_in=10)),
        "garbage": str(tmp_path / "garbage.id_token"),
        "missing": str(tmp_path / "missing.id_token"),
    }
    for key, value in setup.items():
        monkeypatch.setenv(key, files.get(value, value))

    with pytest.raises(SystemExit):
        run(env="qa", target="starrocks_dev_qa", vault_role=vault_role)

    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_connect.assert_not_called()
    mock_dbt_run.assert_not_called()


def test_cli_names_the_token_variable_starrocks_auth_sets() -> None:
    """The CLI reads the variable bin/starrocks-auth exports, not just one the profiles agree on."""
    script = (Path(__file__).parents[3] / "bin" / "starrocks-auth").read_text()
    assert 'return f"STARROCKS_{env_name.upper()}_ID_TOKEN_FILE"' in script
    assert _id_token_env_var("qa") == "STARROCKS_QA_ID_TOKEN_FILE"


def _starrocks_auth() -> Any:
    path = Path(__file__).parents[3] / "bin" / "starrocks-auth"
    module = types.ModuleType("starrocks_auth")
    importlib.machinery.SourceFileLoader(module.__name__, str(path)).exec_module(module)
    return module


@pytest.mark.parametrize(
    ("preferred_username", "dev_name"),
    [
        ("alice@mit.edu", "alice"),
        ("Alice@MIT.edu", "alice"),
        # Another domain keeps it, so jsmith@example.com can't share jsmith@mit.edu's copy.
        ("jsmith@example.com", "jsmith_example_com_3f2a8b1c"),
        ("Alice.Smith@example.org", "alice_smith_example_org_3f2a8b1c"),
        # An MIT alias with punctuation can't collide with a plain MIT username either.
        ("first.last@mit.edu", "first_last_mit_edu_3f2a8b1c"),
        ("-x--y.@mit.edu", "x_y_mit_edu_3f2a8b1c"),
        ("josé@mit.edu", "jos_mit_edu_3f2a8b1c"),
    ],
)
def test_starrocks_auth_names_copies_from_the_keycloak_username(preferred_username: str, dev_name: str) -> None:
    """The login may be a Keycloak user id; the copy's name has to be one Glue accepts."""
    token = _jwt({"sub": ALICE_LOGIN, "starrocks_username": ALICE_LOGIN, "preferred_username": preferred_username})
    assert _starrocks_auth()._dev_name(token) == dev_name
    assert _GLUE_DATABASE_NAME.fullmatch(f"ol_warehouse_qa_{dev_name}")


def test_starrocks_auth_tells_apart_addresses_that_normalize_alike() -> None:
    """alice.smith@ and alice-smith@ are different accounts, so they get different copies."""
    auth = _starrocks_auth()
    names = {
        auth._dev_name(_jwt({"sub": sub, "preferred_username": username}))
        for sub, username in [
            (ALICE_LOGIN, "alice.smith@example.org"),
            ("9c0d1e2f-3a4b-4c5d-8e6f-7a8b9c0d1e2f", "alice-smith@example.org"),
        ]
    }
    assert len(names) == 2  # noqa: PLR2004


@pytest.mark.parametrize(("output", "revoked"), [("exec", True), ("mysql", True), ("env", False), ("token", False)])
def test_starrocks_auth_revokes_a_vault_login_only_it_used(
    monkeypatch: pytest.MonkeyPatch, output: str, *, revoked: bool
) -> None:
    """Exec and mysql are done with the login at exit; env and token hand it to a later command."""
    auth = _starrocks_auth()
    registered: list[Any] = []

    def revoke() -> None:
        pass

    monkeypatch.setattr(auth, "_vault_credentials", lambda *_: ("v-user", "pw", revoke))
    monkeypatch.setattr(auth, "atexit", types.SimpleNamespace(register=registered.append))
    handlers: list[Any] = []
    monkeypatch.setattr(auth.signal, "getsignal", lambda _: auth.signal.SIG_DFL)
    monkeypatch.setattr(auth.signal, "signal", lambda _signum, handler: handlers.append(handler))
    for name in ("_output_token", "_output_env", "_output_exec", "_output_mysql"):
        monkeypatch.setattr(auth, name, lambda **_: None)
    monkeypatch.setattr("sys.argv", ["starrocks-auth", "--env", "qa", "--mode", "vault", "--output", output])

    auth.main()

    assert registered == ([revoke] if revoked else [])
    # SIGTERM has to unwind through the atexit revoke too.
    assert len(handlers) == (1 if revoked else 0)


@pytest.mark.parametrize("preferred_username", ["", "@", "z@", "..@"])
def test_starrocks_auth_refuses_a_name_too_short_for_a_copy(preferred_username: str) -> None:
    """Cleanup refuses a prefix under two characters, so a build must not make one."""
    token = _jwt({"starrocks_username": ALICE_LOGIN, "preferred_username": preferred_username})
    with pytest.raises(SystemExit, match="fewer than two"):
        _starrocks_auth()._dev_name(token)


def test_oidc_profiles_read_the_token_file_starrocks_auth_names() -> None:
    """Each developer profile reads its own environment's token, so a production token can't build QA."""
    for target, lake in _LAKE_TARGETS.items():
        output = _PROFILE_OUTPUTS[target]
        if lake.oidc:
            assert output["auth_plugin"] == "authentication_openid_connect_client"
            assert _id_token_env_var(lake.env) in output["openid_token_file"]
        else:
            assert "auth_plugin" not in output


@pytest.mark.parametrize(
    ("cli_vars", "location"),
    [
        (
            "{iceberg_schema_location_roots: {ol_data_lake_ci: 's3://elsewhere/processed'}}",
            "s3://elsewhere/processed/ol_warehouse_ci",
        ),
        # JSON is YAML, and is what the --vars help shows.
        (
            '{"schema_suffix": "pr_1", "iceberg_schema_location_roots": {"ol_data_lake_ci": "s3://elsewhere"}}',
            "s3://elsewhere/ol_warehouse_ci_pr_1",
        ),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_profile_schema_location_follows_a_vars_override(  # noqa: PLR0913
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect, cli_vars: str, location: str
) -> None:
    """starrocks__create_schema reads the var dbt was given, so the profile schema must too."""
    mock_fetch.return_value = ("user", "pass")
    run(env="ci", target="ci", vars=cli_vars)

    (sql,), _ = mock_connect.return_value.cursor.return_value.execute.call_args
    assert sql.endswith(f'PROPERTIES ("location" = "{location}")')


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_an_override_without_the_catalog_stops_before_dbt(
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect
) -> None:
    """Dbt replaces the whole map with the --vars one, so the macro would raise on it too."""
    mock_fetch.return_value = ("user", "pass")
    with pytest.raises(SystemExit):
        run(env="ci", target="ci", vars="{iceberg_schema_location_roots: {ol_data_lake_qa: 's3://x'}}")

    mock_connect.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_ci_lake_target_refuses_defer(mock_fetch, mock_port_forward, mock_dbt_run, mock_connect) -> None:
    """A deferred parent renders as schema.table, so on ci it would read QA's tables through ol_data_lake_ci."""
    with pytest.raises(SystemExit):
        run(env="ci", target="ci", defer=True)

    mock_fetch.assert_not_called()
    mock_connect.assert_not_called()
    mock_dbt_run.assert_not_called()


@pytest.mark.parametrize(("given", "expected"), [(None, "buildable"), ("eager", "eager")])
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_ci_lake_target_defaults_to_buildable_tests(  # noqa: PLR0913
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect, given: IndirectSelection | None, expected: str
) -> None:
    """With no deferral, a test on a model outside `+my_model` would read a table this build never made."""
    mock_fetch.return_value = ("user", "pass")
    run(env="ci", target="ci", indirect_selection=given)

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["defer"] is False
    assert kwargs["indirect_selection"] == expected


@pytest.mark.parametrize(
    ("env", "target", "cli_vars", "defers"),
    [
        ("ci", "ci", None, False),
        ("qa", "starrocks_dev_qa", None, True),
        ("qa", "starrocks_qa_vault", None, True),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_defer_default_follows_the_target(  # noqa: PLR0913
    mock_fetch,
    mock_port_forward,
    mock_dbt_run,
    mock_connect,
    alice: Path,
    env: str,
    target: str,
    cli_vars: str | None,
    defers: bool,  # noqa: FBT001
) -> None:
    mock_fetch.return_value = ("user", "pass")
    run(env=env, target=target, vars=cli_vars)

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["defer"] is defers


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_default_catalog_target_makes_no_schema(mock_fetch, mock_port_forward, mock_dbt_run, mock_connect) -> None:
    """The b2b targets' databases are provisioned in ol-infrastructure."""
    mock_fetch.return_value = ("user", "pass")
    run(env="ci")

    mock_connect.assert_not_called()
    mock_dbt_run.assert_called_once()
    assert mock_fetch.call_args.args[3] == "app"


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_dbt_does_not_start_when_the_profile_schema_cannot_be_made(
    mock_fetch, mock_port_forward, mock_dbt_run, mock_connect
) -> None:
    """Starting dbt anyway would create the database itself, with no location."""
    from mysql.connector import errors  # noqa: PLC0415

    mock_fetch.return_value = ("user", "pass")
    mock_connect.return_value.cursor.return_value.execute.side_effect = errors.ProgrammingError("Access denied")

    with pytest.raises(SystemExit):
        run(env="ci", target="ci", vault_role="app")

    mock_dbt_run.assert_not_called()


# ---------------------------------------------------------------------------
# _port_is_free
# ---------------------------------------------------------------------------


def test_port_is_free_when_unbound() -> None:
    # Bind to an ephemeral port, then release it, and confirm _port_is_free
    # observes it free again.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    assert _port_is_free(port) is True


def test_port_is_free_false_when_bound() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        port = holder.getsockname()[1]
        assert _port_is_free(port) is False


# ---------------------------------------------------------------------------
# _start_port_forward readiness
# ---------------------------------------------------------------------------

_KUBECTL_ENV = {"eks_context": "ctx", "k8s_namespace": "starrocks", "fe_service": "fe"}


@pytest.fixture(autouse=True)
def exit_on_sigterm(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Keep _start_port_forward from installing a SIGTERM handler in the test process."""
    installed = MagicMock()
    monkeypatch.setattr("ol_dbt_cli.commands.starrocks.exit_on_sigterm", installed)
    return installed


def _fake_kubectl(*scripts: str) -> tuple[list[list[str]], Any]:
    """Popen stand-in that records kubectl's argv and runs ``scripts`` in turn in its place.

    The last script runs for any further start.
    """
    import subprocess  # noqa: PLC0415
    import sys  # noqa: PLC0415

    argv: list[list[str]] = []
    children: list[subprocess.Popen[bytes]] = []
    # Captured now: the patch replaces subprocess.Popen itself, not a module-local name.
    real_popen = subprocess.Popen

    def popen(args: list[str], **kwargs: Any) -> subprocess.Popen[bytes]:
        argv.append(args)
        script = scripts[min(len(argv), len(scripts)) - 1]
        child = real_popen([sys.executable, "-c", script], **kwargs)  # noqa: S603
        children.append(child)
        return child

    popen.children = children  # type: ignore[attr-defined]
    return argv, popen


def test_port_forward_is_ready_when_kubectl_says_it_bound_the_port(exit_on_sigterm: MagicMock) -> None:
    argv, popen = _fake_kubectl(
        "import time; print('Forwarding from 127.0.0.1:19031 -> 9030', flush=True); time.sleep(30)"
    )
    stops: list[Any] = []
    with (
        patch("ol_dbt_cli.commands.starrocks._local_port", return_value=19031),
        patch("ol_dbt_cli.commands.starrocks.subprocess.Popen", popen),
        patch("ol_dbt_cli.commands.starrocks.atexit.register", stops.append),
    ):
        try:
            assert _start_port_forward(_KUBECTL_ENV) == 19031
        finally:
            for stop in stops:
                stop()
            for child in popen.children:
                child.kill()
    assert argv[0][argv[0].index("--address") + 1] == "127.0.0.1"
    assert argv[0][-1] == "19031:9030"
    # Python's default SIGTERM action skips atexit, so the stop registered there needs it.
    exit_on_sigterm.assert_called_once_with()


def test_port_forward_fails_when_another_tunnel_answers_on_the_port() -> None:
    """Two runs both picked the port; this one's kubectl lost the bind.

    The winner's listener answers on the port, so a connect test would pass and
    hand dbt a tunnel that may lead to another cluster.
    """
    script = (
        "import sys; print('Unable to listen on port {port}: bind: address already in use', flush=True); sys.exit(1)"
    )
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as winner:
        winner.bind(("127.0.0.1", 0))
        winner.listen(1)
        port = winner.getsockname()[1]
        _, popen = _fake_kubectl(script.format(port=port))
        with (
            patch("ol_dbt_cli.commands.starrocks._local_port", return_value=port),
            patch("ol_dbt_cli.commands.starrocks.subprocess.Popen", popen),
            pytest.raises(SystemExit),
        ):
            _start_port_forward(_KUBECTL_ENV)


_BINDS_THEN_DIES = "import time; print('Forwarding from 127.0.0.1:19031 -> 9030', flush=True); time.sleep(1)"
_PORT_TAKEN = (
    "import sys; print('Unable to listen on port 19031: bind: address already in use', flush=True); sys.exit(1)"
)
_BINDS_AND_STAYS = "import time; print('Forwarding from 127.0.0.1:19031 -> 9030', flush=True); time.sleep(30)"


def _wait_for(condition: Any, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def test_port_forward_is_replaced_on_the_same_port_when_its_fe_pod_goes() -> None:
    """An evicted FE pod takes its kubectl with it; dbt's next connection needs a tunnel."""
    argv, popen = _fake_kubectl(_BINDS_THEN_DIES, _BINDS_AND_STAYS)
    children = popen.children
    stops: list[Any] = []
    with (
        patch("ol_dbt_cli.commands.starrocks._local_port", return_value=19031),
        patch("ol_dbt_cli.commands.starrocks._PORT_FORWARD_RETRY_SECONDS", 0.05),
        patch("ol_dbt_cli.commands.starrocks.subprocess.Popen", popen),
        patch("ol_dbt_cli.commands.starrocks.atexit.register", stops.append),
    ):
        try:
            assert _start_port_forward(_KUBECTL_ENV) == 19031
            _wait_for(lambda: len(children) == 2)
            time.sleep(0.5)
            assert children[1].poll() is None, "the replacement is the live tunnel"
        finally:
            for stop in stops:
                stop()
            for child in children:
                child.kill()
    assert argv[0] == argv[1]
    assert argv[1][-1] == "19031:9030"


def test_run_stops_when_a_replacement_finds_the_port_taken() -> None:
    """Another run bound the port while ours was down; dbt must not connect through its tunnel."""
    argv, popen = _fake_kubectl(_BINDS_THEN_DIES, _PORT_TAKEN)
    children = popen.children
    stops: list[Any] = []
    abandoned = threading.Event()
    with (
        patch("ol_dbt_cli.commands.starrocks._local_port", return_value=19031),
        patch("ol_dbt_cli.commands.starrocks._PORT_FORWARD_RETRY_SECONDS", 0.05),
        patch("ol_dbt_cli.commands.starrocks.subprocess.Popen", popen),
        patch("ol_dbt_cli.commands.starrocks.atexit.register", stops.append),
        patch("ol_dbt_cli.commands.starrocks._abandon_run", abandoned.set),
    ):
        try:
            _start_port_forward(_KUBECTL_ENV)
            assert abandoned.wait(10)
            time.sleep(0.3)
        finally:
            for stop in stops:
                stop()
            for child in children:
                child.kill()
    assert len(argv) == 2, "no further replacement once the port is lost"


class _LaggingDeque(deque[str]):
    """A deque whose appends lag, as the output reader can behind kubectl's exit."""

    def append(self, line: str) -> None:
        time.sleep(0.5)
        super().append(line)


def test_port_taken_is_seen_when_kubectl_exits_before_its_output_is_read() -> None:
    argv, popen = _fake_kubectl(_BINDS_THEN_DIES, _PORT_TAKEN)
    stops: list[Any] = []
    abandoned = threading.Event()
    with (
        patch("ol_dbt_cli.commands.starrocks._local_port", return_value=19031),
        patch("ol_dbt_cli.commands.starrocks._PORT_FORWARD_RETRY_SECONDS", 0.05),
        patch("ol_dbt_cli.commands.starrocks.deque", _LaggingDeque),
        patch("ol_dbt_cli.commands.starrocks.subprocess.Popen", popen),
        patch("ol_dbt_cli.commands.starrocks.atexit.register", stops.append),
        patch("ol_dbt_cli.commands.starrocks._abandon_run", abandoned.set),
    ):
        try:
            _start_port_forward(_KUBECTL_ENV)
            assert abandoned.wait(5)
        finally:
            for stop in stops:
                stop()
            for child in popen.children:
                child.kill()
    assert len(argv) == 2


def test_stopped_port_forward_is_not_replaced() -> None:
    argv, popen = _fake_kubectl(_BINDS_AND_STAYS)
    children = popen.children
    stops: list[Any] = []
    with (
        patch("ol_dbt_cli.commands.starrocks._local_port", return_value=19031),
        patch("ol_dbt_cli.commands.starrocks._PORT_FORWARD_RETRY_SECONDS", 0.05),
        patch("ol_dbt_cli.commands.starrocks.subprocess.Popen", popen),
        patch("ol_dbt_cli.commands.starrocks.atexit.register", stops.append),
    ):
        try:
            _start_port_forward(_KUBECTL_ENV)
            (stop,) = stops
            stop()
            children[0].wait(timeout=5)
            time.sleep(0.3)
        finally:
            for child in children:
                child.kill()
    assert len(argv) == 1


# ---------------------------------------------------------------------------
# _local_port
# ---------------------------------------------------------------------------


def test_local_port_is_9030_when_free() -> None:
    with patch("ol_dbt_cli.commands.starrocks._port_is_free", return_value=True):
        assert _local_port(None) == 9030


def test_local_port_moves_off_a_taken_9030() -> None:
    """A local StarRocks on 9030 (the local lake) doesn't stop a remote build."""
    with patch("ol_dbt_cli.commands.starrocks._port_is_free", side_effect=lambda port: port != 9030):
        assert _local_port(None) == 19030


def test_local_port_asks_the_os_when_9030_and_19030_are_taken() -> None:
    with patch("ol_dbt_cli.commands.starrocks._port_is_free", side_effect=lambda port: port not in {9030, 19030}):
        port = _local_port(None)
    assert port not in {9030, 19030}
    assert _port_is_free(port)


def test_local_port_uses_the_port_asked_for(monkeypatch: pytest.MonkeyPatch) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        free = probe.getsockname()[1]
    assert _local_port(free) == free
    monkeypatch.setenv("STARROCKS_LOCAL_PORT", str(free))
    assert _local_port(None) == free


def test_local_port_refuses_a_taken_port_asked_for(monkeypatch: pytest.MonkeyPatch) -> None:
    """Asked for by name, a taken port is an error rather than quietly replaced."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        taken = holder.getsockname()[1]
        with pytest.raises(SystemExit):
            _local_port(taken)
        monkeypatch.setenv("STARROCKS_LOCAL_PORT", str(taken))
        with pytest.raises(SystemExit):
            _local_port(None)


@pytest.mark.parametrize(("env_port", "expected"), [(None, 9030), ("19030", 19030)])
@pytest.mark.parametrize("target", sorted(_STARROCKS_PROFILE_TARGETS))
def test_profile_port_comes_from_dbt_starrocks_port(target: str, env_port: str | None, expected: int) -> None:
    """Every StarRocks target renders DBT_STARROCKS_PORT, an int, defaulting to 9030."""
    profile = pytest.importorskip("dbt.config.profile")
    renderer = pytest.importorskip("dbt.config.renderer")
    from dbt_common.context import set_invocation_context  # noqa: PLC0415

    environ = {
        "DBT_STARROCKS_USERNAME": "x",
        "DBT_STARROCKS_PASSWORD": "x",  # pragma: allowlist secret
        "STARROCKS_USER": "x",
        "STARROCKS_QA_ID_TOKEN_FILE": "/dev/null",
        "STARROCKS_PRODUCTION_ID_TOKEN_FILE": "/dev/null",
    }
    if env_port is not None:
        environ["DBT_STARROCKS_PORT"] = env_port
    set_invocation_context(environ)
    raw = yaml.safe_load((_DBT_DIR / "profiles.yml").read_text())["open_learning"]
    _, rendered = profile.Profile.render_profile(
        raw, "open_learning", target, renderer.ProfileRenderer({"schema_suffix": "x"})
    )
    assert rendered["port"] == expected


# ---------------------------------------------------------------------------
# run() target/env resolution and credential injection
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "DBT_STARROCKS_USERNAME",
        "DBT_STARROCKS_PASSWORD",
        "DBT_STARROCKS_HOST",
        "DBT_STARROCKS_PORT",
        "STARROCKS_LOCAL_PORT",
        "DBT_DATA_LAKE_ENV",
        "STARROCKS_USER",
        "STARROCKS_QA_ID_TOKEN_FILE",
        "STARROCKS_PRODUCTION_ID_TOKEN_FILE",
    ):
        monkeypatch.delenv(key, raising=False)


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_default_env_uses_qa_target_and_port_forward(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    mock_fetch.return_value = ("v-token-user", "v-token-pass")
    mock_port_forward.return_value = 19030
    run()

    mock_port_forward.assert_called_once()
    assert os.environ["DBT_STARROCKS_USERNAME"] == "v-token-user"
    # dbt connects to whichever local port the forward chose.
    assert os.environ["DBT_STARROCKS_PORT"] == "19030"
    assert os.environ["DBT_STARROCKS_PASSWORD"] == "v-token-pass"  # noqa: S105  # pragma: allowlist secret
    assert os.environ["DBT_STARROCKS_HOST"] == "127.0.0.1"
    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == _ENVS["qa"]["dbt_target"]


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_local_port_is_passed_to_the_forward(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    mock_fetch.return_value = ("user", "pass")
    mock_port_forward.return_value = 19031
    run(local_port=19031)

    assert mock_port_forward.call_args.args[1] == 19031
    assert os.environ["DBT_STARROCKS_PORT"] == "19031"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_local_port_without_a_forward_is_refused(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """Without a tunnel dbt connects to the FE's 9030, so a local port would be ignored."""
    with pytest.raises(SystemExit):
        run(env="ci", local_port=19031)
    mock_fetch.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_ci_env_skips_port_forward_by_default(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    mock_fetch.return_value = ("user", "pass")
    run(env="ci")

    mock_port_forward.assert_not_called()
    assert os.environ["DBT_STARROCKS_HOST"] == _ENVS["ci"]["host"]
    assert os.environ["DBT_STARROCKS_PORT"] == "9030"
    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == _ENVS["ci"]["dbt_target"]


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_dev_env_reads_the_local_lake_without_vault(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """`--env dev` reaches the local StarRocks with no Vault login and no tunnel of its own."""
    run(env="dev")

    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    assert os.environ["DBT_STARROCKS_HOST"] == "127.0.0.1"
    assert os.environ["DBT_DATA_LAKE_ENV"] == "local"
    assert "DBT_STARROCKS_USERNAME" not in os.environ
    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == "starrocks_local"
    assert kwargs["indirect_selection"] == "buildable"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_indirect_selection_is_dbt_s_default_off_the_local_lake(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """Only the local lake changes the default: the other environments get dbt's own."""
    mock_fetch.return_value = ("user", "password")
    run(env="qa")

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["indirect_selection"] is None


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_explicit_indirect_selection_overrides_env_default(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    run(env="dev", indirect_selection="eager")

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["indirect_selection"] == "eager"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_exclude_reaches_dbt_run(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    run(env="dev", exclude="slow_model+")

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["exclude"] == "slow_model+"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_dev_env_accepts_the_local_b2b_target(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """The profile Dagster's `dev` builds the b2b views on is reachable from the CLI too."""
    run(env="dev", target="starrocks_local_b2b")

    mock_fetch.assert_not_called()
    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == "starrocks_local_b2b"


@pytest.mark.parametrize(
    ("env", "target"),
    [
        ("dev", "starrocks_production"),
        ("dev", "starrocks_qa_vault"),
        ("qa", "starrocks_local"),
        ("qa", "starrocks_local_b2b"),
    ],
)
@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_target_cannot_cross_between_local_and_vault(
    mock_fetch, mock_port_forward, mock_dbt_run, env: str, target: str
) -> None:
    """A Vault-backed target under `dev` has no credentials; the local one elsewhere has the wrong ones."""
    with pytest.raises(SystemExit):
        run(env=env, target=target)

    mock_fetch.assert_not_called()
    mock_port_forward.assert_not_called()
    mock_dbt_run.assert_not_called()


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_explicit_target_keeps_the_env_s_data_lake(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    """--target moves the cluster; it must not move the lake with it.

    The whole point of the split is that "which cluster" and "which lake" are
    answered separately, so overriding one must leave the other alone.
    """
    mock_fetch.return_value = ("user", "pass")
    run(env="production", target="starrocks_qa_vault", allow_canonical_writes=True)

    assert os.environ["DBT_DATA_LAKE_ENV"] == "production"
    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == "starrocks_qa_vault"

    run(env="qa", target="starrocks_production")
    assert os.environ["DBT_DATA_LAKE_ENV"] == "qa"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_explicit_target_overrides_env_default(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    mock_fetch.return_value = ("user", "pass")
    run(env="qa", target="starrocks_production")

    _, kwargs = mock_dbt_run.call_args
    assert kwargs["target"] == "starrocks_production"


@patch("ol_dbt_cli.commands.starrocks._dbt_run")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_explicit_port_forward_overrides_env_default(mock_fetch, mock_port_forward, mock_dbt_run) -> None:
    mock_fetch.return_value = ("user", "pass")
    run(env="ci", port_forward=True)

    mock_port_forward.assert_called_once()
    assert os.environ["DBT_STARROCKS_HOST"] == "127.0.0.1"


def test_unknown_env_exits() -> None:
    with pytest.raises(SystemExit):
        run(env="nonexistent")


# ---------------------------------------------------------------------------
# The branch report after a build on the local lake
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("env", "target", "reported"),
    [
        ("dev", None, True),
        # Reads default_catalog, not the raw schema the report counts.
        ("dev", "starrocks_local_b2b", False),
        ("qa", None, False),
    ],
)
@patch("ol_dbt_cli.commands.starrocks._report_local_branches")
@patch("ol_dbt_cli.commands.starrocks._dbt_run", side_effect=SystemExit(0))
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
def test_only_a_build_on_the_local_lake_reports_branches(  # noqa: PLR0913
    mock_fetch, mock_port_forward, mock_dbt_run, mock_report, env: str, target: str | None, reported: bool
) -> None:
    mock_fetch.return_value = ("user", "password")
    with pytest.raises(SystemExit):
        run(env=env, target=target)

    assert mock_report.called is reported


@patch("ol_dbt_cli.commands.starrocks._report_local_branches")
@patch("ol_dbt_cli.commands.starrocks._dbt_run", side_effect=SystemExit(1))
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
def test_branches_are_reported_on_a_failed_build_and_dbt_s_exit_code_survives(
    mock_port_forward, mock_dbt_run, mock_report
) -> None:
    """`ol-dbt run` leaves by sys.exit, and a failed build still built the models before the failure."""
    with pytest.raises(SystemExit) as exit_info:
        run(env="dev")

    assert exit_info.value.code == 1
    mock_report.assert_called_once()


@patch("ol_dbt_cli.commands.starrocks._report_local_branches", side_effect=RuntimeError("lake is gone"))
@patch("ol_dbt_cli.commands.starrocks._dbt_run", side_effect=SystemExit(2))
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
def test_a_report_that_fails_does_not_replace_dbt_s_exit_code(
    mock_port_forward, mock_dbt_run, mock_report, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        run(env="dev")

    assert exit_info.value.code == 2  # noqa: PLR2004
    assert "Branch report skipped" in capsys.readouterr().err


@patch("ol_dbt_cli.commands.starrocks._report_local_branches")
@patch("ol_dbt_cli.commands.starrocks._dbt_run", side_effect=KeyboardInterrupt)
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
def test_an_interrupted_build_reports_nothing(mock_port_forward, mock_dbt_run, mock_report) -> None:
    with pytest.raises(KeyboardInterrupt):
        run(env="dev")

    mock_report.assert_not_called()


def test_row_counts_cover_only_the_tables_the_raw_schema_holds() -> None:
    """A count on a table that is not there would fail the whole report."""
    cursor = MagicMock()
    cursor.fetchall.side_effect = [[("raw__a",), ("raw__other",)], [(7,)]]
    with patch("mysql.connector.connect") as mock_connect:
        mock_connect.return_value.cursor.return_value = cursor
        counts = _local_raw_row_counts({"raw__a", "raw__b"})

    assert counts == {"raw__a": 7}
    assert mock_connect.call_args.kwargs["host"] == "127.0.0.1"
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert statements == [
        "SHOW TABLES FROM `ol_data_lake_local`.`ol_warehouse_local_raw`",
        "SELECT count(*) FROM `ol_data_lake_local`.`ol_warehouse_local_raw`.`raw__a`",
    ]


def _source(table: str) -> dict[str, object]:
    return {
        "unique_id": f"source.pkg.raw.{table}",
        "name": table,
        "identifier": table,
        "source_name": "raw",
        "resource_type": "source",
        "original_file_path": "models/staging/_sources.yml",
    }


def _model(name: str, path: str, parents: list[str]) -> dict[str, object]:
    return {
        "unique_id": f"model.pkg.{name}",
        "name": name,
        "resource_type": "model",
        "original_file_path": path,
        "depends_on": {"nodes": parents},
    }


@pytest.fixture
def local_build(tmp_path: Path) -> Path:
    """Lay out a repo with two units, a fixture for one, and the artifacts of a build of a union of both."""
    inventory = tmp_path / "ingestion" / "inventory"
    for deployment in ("mitxonline", "xpro"):
        unit = {
            "deployment": deployment,
            "layer": "app_postgres",
            "strategies": {"qa": "ingest", "local": "fixture"},
            "tables": [{"raw_table": f"raw__{deployment}__users"}],
        }
        path = inventory / "units" / f"{deployment}__app_postgres.yml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(unit))
    fixture = inventory / "fixtures" / "mitxonline__app_postgres.yml"
    fixture.parent.mkdir()
    fixture.write_text("---\n")

    nodes = [
        _model("stg_mitxonline", "models/staging/a.sql", ["source.pkg.raw.raw__mitxonline__users"]),
        _model("stg_xpro", "models/staging/b.sql", ["source.pkg.raw.raw__xpro__users"]),
        _model("dim_user", "models/dimensional/dim_user.sql", ["model.pkg.stg_mitxonline", "model.pkg.stg_xpro"]),
    ]
    sources = [_source("raw__mitxonline__users"), _source("raw__xpro__users")]
    target = tmp_path / "src" / "ol_dbt" / "target"
    target.mkdir(parents=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {str(node["unique_id"]): node for node in nodes},
                "sources": {str(source["unique_id"]): source for source in sources},
            }
        )
    )
    results = [
        {"unique_id": "model.pkg.stg_mitxonline", "status": "success"},
        {"unique_id": "model.pkg.stg_xpro", "status": "success"},
        {"unique_id": "model.pkg.dim_user", "status": "success"},
        {"unique_id": "test.pkg.not_null_dim_user_id", "status": "pass"},
    ]
    (target / "run_results.json").write_text(json.dumps({"results": results}))
    return tmp_path


def test_report_names_the_branch_a_built_union_lacks(local_build: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with (
        patch("ol_dbt_cli.commands.starrocks.get_repo_root", return_value=local_build),
        patch(
            "ol_dbt_cli.commands.starrocks._local_raw_row_counts",
            return_value={"raw__mitxonline__users": 4},
        ) as mock_counts,
    ):
        _report_local_branches(local_build / "src" / "ol_dbt", time.time() - 60)

    mock_counts.assert_called_once_with({"raw__mitxonline__users", "raw__xpro__users"})
    out = capsys.readouterr().out
    assert "dim_user: 1 of 2 branches present" in out
    assert "xpro/app_postgres: absent (1 table(s)); no fixture committed for this unit" in out
    assert "mitxonline/app_postgres: present" in out


def test_report_skips_results_left_by_an_earlier_run(local_build: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """A dbt run that stops before its first node leaves the old run_results.json, which describes another build."""
    with patch("ol_dbt_cli.commands.starrocks._local_raw_row_counts") as mock_counts:
        _report_local_branches(local_build / "src" / "ol_dbt", time.time() + 60)

    mock_counts.assert_not_called()
    assert capsys.readouterr().out == ""


def test_report_opens_no_connection_when_the_build_made_no_union(
    local_build: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    results = local_build / "src" / "ol_dbt" / "target" / "run_results.json"
    results.write_text(json.dumps({"results": [{"unique_id": "model.pkg.stg_xpro", "status": "success"}]}))
    with (
        patch("ol_dbt_cli.commands.starrocks.get_repo_root", return_value=local_build),
        patch("ol_dbt_cli.commands.starrocks._local_raw_row_counts") as mock_counts,
    ):
        _report_local_branches(local_build / "src" / "ol_dbt", time.time() - 60)

    mock_counts.assert_not_called()
    assert capsys.readouterr().out == ""


def test_report_flags_a_union_rebuilt_without_its_parents(
    local_build: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    results = local_build / "src" / "ol_dbt" / "target" / "run_results.json"
    results.write_text(json.dumps({"results": [{"unique_id": "model.pkg.dim_user", "status": "success"}]}))
    with (
        patch("ol_dbt_cli.commands.starrocks.get_repo_root", return_value=local_build),
        patch(
            "ol_dbt_cli.commands.starrocks._local_raw_row_counts",
            return_value={"raw__mitxonline__users": 4, "raw__xpro__users": 2},
        ),
    ):
        _report_local_branches(local_build / "src" / "ol_dbt", time.time() - 60)

    out = capsys.readouterr().out
    assert "1 of 1 union model(s) built have rows in every branch" in out
    assert "built on parents this run did not rebuild" in out


def test_report_counts_a_snapshot_the_run_built(local_build: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """`dbt build` snapshots too, and its result must not read as a parent left alone."""
    target = local_build / "src" / "ol_dbt" / "target"
    manifest = json.loads((target / "manifest.json").read_text())
    manifest["nodes"]["snapshot.pkg.snapshot_xpro"] = {
        "unique_id": "snapshot.pkg.snapshot_xpro",
        "name": "snapshot_xpro",
        "resource_type": "snapshot",
        "original_file_path": "snapshots/xpro.sql",
        "depends_on": {"nodes": ["model.pkg.stg_xpro"]},
    }
    manifest["nodes"]["model.pkg.dim_user"]["depends_on"]["nodes"] = [
        "model.pkg.stg_mitxonline",
        "snapshot.pkg.snapshot_xpro",
    ]
    (target / "manifest.json").write_text(json.dumps(manifest))
    models = ["model.pkg.stg_mitxonline", "model.pkg.stg_xpro", "model.pkg.dim_user"]

    def report(unique_ids: list[str]) -> str:
        results = [{"unique_id": unique_id, "status": "success"} for unique_id in unique_ids]
        (target / "run_results.json").write_text(json.dumps({"results": results}))
        with (
            patch("ol_dbt_cli.commands.starrocks.get_repo_root", return_value=local_build),
            patch(
                "ol_dbt_cli.commands.starrocks._local_raw_row_counts",
                return_value={"raw__mitxonline__users": 4, "raw__xpro__users": 2},
            ),
        ):
            _report_local_branches(target.parent, time.time() - 60)
        return capsys.readouterr().out

    assert "built on parents this run did not rebuild" in report(models)
    assert "built on parents this run did not rebuild" not in report([*models, "snapshot.pkg.snapshot_xpro"])


# ---------------------------------------------------------------------------
# cleanup(): dropping a developer's copy of a lake
# ---------------------------------------------------------------------------

_QA_DATABASES = [
    "ol_warehouse_qa",
    "ol_warehouse_qa_raw",
    "ol_warehouse_qa_staging",
    "ol_warehouse_qa_alice",
    "ol_warehouse_qa_alice_staging",
    "ol_warehouse_qa_alice_zendesk",
    "ol_warehouse_qa_alice_zendesk_staging",
    "ol_warehouse_qa_alicia_staging",
    "ol_warehouse_qa_bob_staging",
]


def _fake_lake(mock_connect: MagicMock, failing: frozenset[str] = frozenset()) -> list[str]:
    """Answer SHOW DATABASES / SHOW TABLES from _QA_DATABASES, fail the *failing* statements, record every one.

    A DROP that doesn't fail removes what it names from later SHOW answers.
    """
    calls: list[str] = []
    cursor = mock_connect.return_value.cursor.return_value
    result: list[list[tuple[str]]] = [[]]
    dropped: set[str] = set()

    def execute(sql: str) -> None:
        from mysql.connector import errors  # noqa: PLC0415

        calls.append(sql)
        if sql.startswith("SHOW DATABASES"):
            result[0] = [(name,) for name in _QA_DATABASES if name not in dropped]
        elif sql.startswith("SHOW TABLES"):
            schema = sql.split("`.`")[1].rstrip("`")
            names = [f"{schema}_t1", f"{schema}_t2"]
            result[0] = [(name,) for name in names if f"{schema}.{name}" not in dropped]
        elif sql in failing:
            raise errors.ProgrammingError(msg="Database still contains non-Iceberg tables")
        elif sql.startswith("DROP"):
            dropped.add(".".join(part.strip("`") for part in sql.split()[4].split("`.`")[1:]))

    cursor.execute.side_effect = execute
    cursor.fetchall.side_effect = lambda: result[0]
    return calls


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        pytest.param({}, ["ol_warehouse_qa_alice", "ol_warehouse_qa_alice_staging"], id="the-unlabelled-copy"),
        pytest.param(
            {"label": "zendesk"},
            ["ol_warehouse_qa_alice_zendesk", "ol_warehouse_qa_alice_zendesk_staging"],
            id="one-labelled-copy",
        ),
        pytest.param({"suffix": "bob"}, ["ol_warehouse_qa_bob_staging"], id="legacy-suffix"),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=19030)
def test_cleanup_lists_only_the_copy(
    mock_port_forward, mock_connect, alice: Path, kwargs: dict[str, str], expected: list[str]
) -> None:
    """Without --execute it lists the copy's schemas and drops nothing.

    alicia is not alice, and alice's labelled copy is not her unlabelled one.
    """
    calls = _fake_lake(mock_connect)

    cleanup(env="qa", **kwargs)

    _, connect_kwargs = mock_connect.call_args
    assert connect_kwargs["user"] == ALICE_LOGIN
    assert connect_kwargs["port"] == 19030
    assert connect_kwargs["openid_token_file"] == str(alice)
    listed = [sql.split("`.`")[1].rstrip("`") for sql in calls if sql.startswith("SHOW TABLES")]
    assert listed == expected
    assert not [sql for sql in calls if sql.startswith("DROP")]


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_drops_tables_with_force_then_schemas(mock_port_forward, mock_connect, alice: Path) -> None:
    calls = _fake_lake(mock_connect)

    cleanup(env="qa", label="zendesk", execute=True, yes=True)

    drops = [sql for sql in calls if sql.startswith("DROP")]
    assert drops == [
        "DROP TABLE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk`."
        "`ol_warehouse_qa_alice_zendesk_t1` FORCE",
        "DROP TABLE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk`."
        "`ol_warehouse_qa_alice_zendesk_t2` FORCE",
        "DROP DATABASE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk`",
        "DROP TABLE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk_staging`."
        "`ol_warehouse_qa_alice_zendesk_staging_t1` FORCE",
        "DROP TABLE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk_staging`."
        "`ol_warehouse_qa_alice_zendesk_staging_t2` FORCE",
        "DROP DATABASE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk_staging`",
    ]


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_reports_a_schema_it_could_not_drop(mock_port_forward, mock_connect, alice: Path) -> None:
    """A schema still holding something StarRocks doesn't list (a Trino view) fails; the rest still go."""
    stuck = "DROP DATABASE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk`"
    calls = _fake_lake(mock_connect, failing=frozenset({stuck}))

    with pytest.raises(SystemExit) as exc:
        cleanup(env="qa", label="zendesk", execute=True, yes=True)

    assert exc.value.code == 1
    assert calls[-1] == "DROP DATABASE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk_staging`"


@patch("builtins.input", return_value="ol_warehouse_qa_alicex")
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_drops_nothing_without_the_typed_name(mock_port_forward, mock_connect, mock_input, alice) -> None:
    calls = _fake_lake(mock_connect)

    with pytest.raises(SystemExit):
        cleanup(env="qa", execute=True)

    assert not [sql for sql in calls if sql.startswith("DROP")]


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"suffix": "staging"}, id="layer-name"),
        pytest.param({"suffix": "raw_old"}, id="starts-with-raw"),
        pytest.param({"suffix": "b2b_analytics"}, id="two-word-layer-name"),
        pytest.param({"suffix": "alice_staging"}, id="ends-with-layer-name"),
        pytest.param({"label": "staging", "execute": True, "yes": True}, id="label-is-a-layer-name"),
        pytest.param({"label": "old_b2b_analytics"}, id="label-ends-with-layer-name"),
        pytest.param({"suffix": ""}, id="empty-suffix"),
        pytest.param({"suffix": "bob_"}, id="trailing-underscore"),
        pytest.param({"label": ""}, id="empty-label"),
        pytest.param({"suffix": "bob", "execute": True, "yes": True}, id="suffix-without-typing-the-name"),
        pytest.param({"suffix": "a"}, id="too-short"),
        pytest.param({"suffix": "Bob"}, id="not-a-glue-name"),
        pytest.param({"suffix": "bob", "label": "x"}, id="suffix-and-label"),
    ],
)
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
def test_cleanup_refuses_a_prefix_that_is_not_a_copy(
    mock_port_forward, mock_connect, alice: Path, kwargs: dict[str, Any]
) -> None:
    with pytest.raises(SystemExit):
        cleanup(env="qa", **kwargs)

    mock_connect.assert_not_called()
    mock_port_forward.assert_not_called()


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward")
def test_cleanup_needs_a_live_token(mock_port_forward, mock_connect) -> None:
    with pytest.raises(SystemExit):
        cleanup(env="production")

    mock_connect.assert_not_called()


_ANALYST_GRANTS = [
    (
        "ol_data_analyst",
        "ol_data_lake_qa",
        "GRANT SELECT ON TABLE ol_warehouse_qa_alice_zendesk.t1 TO ROLE 'ol_data_analyst'",
    ),
    (
        "ol_data_analyst",
        "ol_data_lake_qa",
        "GRANT SELECT ON TABLE ol_warehouse_qa_alice_zendesk_staging.gone TO ROLE 'ol_data_analyst' WITH GRANT OPTION",
    ),
    # A copy's schema, but in another catalog.
    (
        "ol_data_analyst",
        "ol_data_lake_production",
        "GRANT SELECT ON TABLE ol_warehouse_qa_alice_zendesk.t1 TO ROLE 'ol_data_analyst'",
    ),
    # The canonical staging schema, alice's unlabelled copy, and alicia's copy.
    (
        "ol_data_analyst",
        "ol_data_lake_qa",
        "GRANT SELECT ON TABLE ol_warehouse_qa_staging.t1 TO ROLE 'ol_data_analyst'",
    ),
    ("ol_data_analyst", "ol_data_lake_qa", "GRANT SELECT ON TABLE ol_warehouse_qa_alice.t1 TO ROLE 'ol_data_analyst'"),
    (
        "ol_data_analyst",
        "ol_data_lake_qa",
        "GRANT SELECT ON TABLE ol_warehouse_qa_alicia_staging.t1 TO ROLE 'ol_data_analyst'",
    ),
]
_RESEARCHER_GRANTS = [
    (
        "ol_researcher",
        "ol_data_lake_qa",
        "GRANT USAGE ON DATABASE ol_warehouse_qa_alice_zendesk TO ROLE 'ol_researcher'",
    ),
    ("ol_researcher", None, "GRANT OPERATE ON SYSTEM TO ROLE 'ol_researcher'"),
]


def _revoke_of(statement: str) -> str:
    match = re.fullmatch(r"GRANT (.+) TO ROLE ('[^']+')(?: WITH GRANT OPTION)?", statement)
    return f"REVOKE {match[1]} FROM ROLE {match[2]}" if match else ""


def _fake_admin(
    mock_connect: MagicMock,
    revoked_already: frozenset[str] = frozenset(),
    extra_grants: tuple[tuple[Any, ...], ...] = (),
    *,
    revokes_stick: bool = True,
) -> list[str]:
    """Make the second connect() an admin login answering SHOW ROLES / SHOW GRANTS; record every statement.

    A REVOKE removes its grant (unless *revokes_stick* is false). One in
    *revoked_already* removes it and then fails the way StarRocks rejects a grant
    that doesn't exist, as when someone revoked it after it was listed.
    """
    calls: list[str] = []
    admin = MagicMock()
    cursor = admin.cursor.return_value
    result: list[list[tuple[Any, ...]]] = [[]]
    grants: dict[str, list[tuple[Any, ...]]] = {
        "ol_data_analyst": [*_ANALYST_GRANTS, *extra_grants],
        "ol_researcher": list(_RESEARCHER_GRANTS),
    }

    def execute(sql: str) -> None:
        from mysql.connector import errors  # noqa: PLC0415

        calls.append(sql)
        if sql == "SHOW ROLES":
            result[0] = [(role, "false", None) for role in grants]
        elif sql.startswith("SHOW GRANTS FOR ROLE"):
            result[0] = grants[sql.split("`")[1]]
        elif sql.startswith("REVOKE"):
            if revokes_stick:
                for role, rows in grants.items():
                    grants[role] = [row for row in rows if _revoke_of(str(row[2])) != sql]
            if sql in revoked_already:
                raise errors.ProgrammingError(msg="There is no such grant defined on TABLE x.y")

    cursor.execute.side_effect = execute
    cursor.fetchall.side_effect = lambda: result[0]
    mock_connect.side_effect = [mock_connect.return_value, admin]
    return calls


_COPY_REVOKES = [
    "REVOKE SELECT ON TABLE ol_warehouse_qa_alice_zendesk.t1 FROM ROLE 'ol_data_analyst'",
    "REVOKE SELECT ON TABLE ol_warehouse_qa_alice_zendesk_staging.gone FROM ROLE 'ol_data_analyst'",
    "REVOKE USAGE ON DATABASE ol_warehouse_qa_alice_zendesk FROM ROLE 'ol_researcher'",
]


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_revokes_the_copys_grants_with_vault_admin(mock_port_forward, mock_connect, mock_vault, alice) -> None:
    """Every grant naming one of the copy's schemas goes, including one on a table already dropped."""
    _fake_lake(mock_connect)
    calls = _fake_admin(mock_connect, revoked_already=frozenset({_COPY_REVOKES[1]}))

    cleanup(env="qa", label="zendesk", execute=True, yes=True, vault_admin=True)

    mock_vault.assert_called_once_with("https://vault-qa.odl.mit.edu", "database-starrocks", "qa", "admin", "admin")
    _, admin_kwargs = mock_connect.call_args
    assert (admin_kwargs["user"], admin_kwargs["password"]) == ("v-admin", "secret")
    assert calls[0] == "SET CATALOG `ol_data_lake_qa`"
    assert [sql for sql in calls if sql.startswith("REVOKE")] == _COPY_REVOKES


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_lists_grants_without_revoking(mock_port_forward, mock_connect, mock_vault, alice) -> None:
    _fake_lake(mock_connect)
    calls = _fake_admin(mock_connect)

    cleanup(env="qa", label="zendesk", vault_admin=True)

    assert [sql for sql in calls if sql.startswith("SHOW GRANTS")]
    assert not [sql for sql in calls if sql.startswith("REVOKE")]


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("builtins.input", return_value="ol_warehouse_qa_alice_zendesk")
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_revokes_the_grants_of_a_copy_already_dropped(
    mock_port_forward, mock_connect, mock_input, mock_vault, alice
) -> None:
    """An admin finishing a developer's cleanup: no schema is left, only grants."""
    lake = _fake_lake(mock_connect)
    left = [name for name in _QA_DATABASES if "zendesk" not in name]
    with patch(f"{__name__}._QA_DATABASES", left):
        calls = _fake_admin(mock_connect)
        cleanup(env="qa", suffix="alice_zendesk", execute=True, vault_admin=True)

    assert not [sql for sql in lake if sql.startswith("DROP")]
    assert [sql for sql in calls if sql.startswith("REVOKE")] == _COPY_REVOKES


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials")
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_without_vault_admin_names_the_admin_command(
    mock_port_forward, mock_connect, mock_vault, alice, capsys: pytest.CaptureFixture[str]
) -> None:
    calls = _fake_lake(mock_connect)

    cleanup(env="qa", label="zendesk", execute=True, yes=True)

    mock_vault.assert_not_called()
    assert mock_connect.call_count == 1
    assert not [sql for sql in calls if sql.startswith(("SHOW GRANTS", "REVOKE"))]
    out = " ".join(capsys.readouterr().out.split())
    assert "ol-dbt starrocks cleanup --env qa --suffix alice_zendesk --vault-admin --execute" in out


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_fails_when_a_grant_survives_its_revoke(mock_port_forward, mock_connect, mock_vault, alice) -> None:
    """The grants are read back after the REVOKEs, so one still there fails the run."""
    _fake_lake(mock_connect)
    _fake_admin(mock_connect, revokes_stick=False)

    with pytest.raises(SystemExit) as exc:
        cleanup(env="qa", label="zendesk", execute=True, yes=True, vault_admin=True)

    assert exc.value.code == 1


@pytest.mark.parametrize(
    "statement",
    [
        pytest.param("GRANT SELECT ON TABLE ol_warehouse_qa_alice_zendesk.t1 TO USER x", id="no-role"),
        pytest.param(
            "GRANT SELECT ON TABLE ol_data_lake_qa.ol_warehouse_qa_alice_zendesk.t1 TO ROLE 'ol_data_analyst'",
            id="three-part-name",
        ),
    ],
)
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_stops_on_a_grant_it_cannot_parse(
    mock_port_forward, mock_connect, mock_vault, alice, statement: str
) -> None:
    """A row naming the copy in an unexpected form stops cleanup before it drops anything."""
    lake = _fake_lake(mock_connect)
    calls = _fake_admin(mock_connect, extra_grants=(("ol_data_analyst", "ol_data_lake_qa", statement),))

    with pytest.raises(SystemExit) as exc:
        cleanup(env="qa", label="zendesk", execute=True, yes=True, vault_admin=True)

    assert exc.value.code == 1
    assert not [sql for sql in lake + calls if sql.startswith(("DROP", "REVOKE"))]


@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_of_a_dropped_copy_still_names_the_admin_command(
    mock_port_forward, mock_connect, alice, capsys: pytest.CaptureFixture[str]
) -> None:
    """A copy dropped before cleanup revoked grants may have left them, so say how to clear them."""
    _fake_lake(mock_connect)

    cleanup(env="qa", label="gone")

    out = " ".join(capsys.readouterr().out.split())
    assert "No schemas match" in out
    assert "--suffix alice_gone --vault-admin --execute" in out


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_closes_its_login_when_the_admin_connect_fails(
    mock_port_forward, mock_connect, mock_vault, alice
) -> None:
    from mysql.connector import errors  # noqa: PLC0415

    own = mock_connect.return_value
    mock_connect.side_effect = [own, errors.InterfaceError(msg="refused")]

    with pytest.raises(errors.InterfaceError):
        cleanup(env="qa", label="zendesk", vault_admin=True)

    own.close.assert_called_once()


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_ignores_an_odd_grant_on_another_copy(mock_port_forward, mock_connect, mock_vault, alice) -> None:
    """alice_zendesk is not alice's unlabelled copy, so its grants neither block nor get revoked."""
    _fake_lake(mock_connect)
    odd = ("ol_data_analyst", "ol_data_lake_qa", "GRANT SELECT ON TABLE ol_warehouse_qa_alice_zendesk.t1 TO USER x")
    calls = _fake_admin(mock_connect, extra_grants=(odd,))

    cleanup(env="qa", execute=True, yes=True, vault_admin=True)

    assert [sql for sql in calls if sql.startswith("REVOKE")] == [
        "REVOKE SELECT ON TABLE ol_warehouse_qa_alice.t1 FROM ROLE 'ol_data_analyst'"
    ]


_SURVIVING_REVOKE = (
    "REVOKE SELECT ON TABLE ol_warehouse_qa_alice_zendesk.ol_warehouse_qa_alice_zendesk_t1 FROM ROLE 'ol_data_analyst'"
)


@pytest.mark.parametrize(
    ("failing", "kept"),
    [
        pytest.param(
            "DROP TABLE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk`."
            "`ol_warehouse_qa_alice_zendesk_t1` FORCE",
            [
                _SURVIVING_REVOKE,
                "REVOKE USAGE ON DATABASE ol_warehouse_qa_alice_zendesk FROM ROLE 'ol_researcher'",
            ],
            id="a-table",
        ),
        pytest.param(
            "DROP DATABASE IF EXISTS `ol_data_lake_qa`.`ol_warehouse_qa_alice_zendesk`",
            ["REVOKE USAGE ON DATABASE ol_warehouse_qa_alice_zendesk FROM ROLE 'ol_researcher'"],
            id="a-schema-holding-a-trino-view",
        ),
    ],
)
@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_cleanup_keeps_the_grants_of_what_it_failed_to_drop(
    mock_port_forward, mock_connect, mock_vault, alice, failing: str, kept: list[str]
) -> None:
    """Readers keep access to what survives; every other grant naming the copy still goes."""
    _fake_lake(mock_connect, failing=frozenset({failing}))
    on_surviving_table = (
        "ol_data_analyst",
        "ol_data_lake_qa",
        "GRANT SELECT ON TABLE ol_warehouse_qa_alice_zendesk.ol_warehouse_qa_alice_zendesk_t1 "
        "TO ROLE 'ol_data_analyst'",
    )
    calls = _fake_admin(mock_connect, extra_grants=(on_surviving_table,))

    with pytest.raises(SystemExit) as exc:
        cleanup(env="qa", label="zendesk", execute=True, yes=True, vault_admin=True)

    assert exc.value.code == 1
    listed = [*_COPY_REVOKES, _SURVIVING_REVOKE]
    assert [sql for sql in calls if sql.startswith("REVOKE")] == [r for r in listed if r not in kept]


# ---------------------------------------------------------------------------
# orphan_grants(): grants naming a table or database the lake no longer has
# ---------------------------------------------------------------------------

_LAKE_OBJECTS: dict[str, set[str]] = {"ol_warehouse_qa_mart": {"kept"}, "ol_warehouse_qa_reporting": set()}
_ORPHANS = [
    "GRANT SELECT ON TABLE ol_warehouse_qa_mart.retired TO ROLE 'ol_data_analyst'",
    "GRANT SELECT ON ALL TABLES IN DATABASE ol_warehouse_qa_migration TO ROLE 'ol_data_analyst'",
    "GRANT USAGE ON DATABASE ol_warehouse_qa_gone TO ROLE 'ol_researcher'",
]


def _fake_grants(extra: tuple[str, ...] = ()) -> tuple[MagicMock, list[str]]:
    """Answer SHOW ROLES / GRANTS / DATABASES / TABLES from _LAKE_OBJECTS; record every statement."""
    grants: dict[str, list[tuple[Any, ...]]] = {
        "ol_data_analyst": [
            (
                "ol_data_analyst",
                "ol_data_lake_qa",
                "GRANT SELECT ON TABLE ol_warehouse_qa_mart.kept TO ROLE 'ol_data_analyst'",
            ),
            # Glue names are lowercase; a grant may spell one otherwise and still match.
            (
                "ol_data_analyst",
                "ol_data_lake_qa",
                "GRANT SELECT ON TABLE ol_warehouse_qa_mart.KEPT TO ROLE 'ol_data_analyst'",
            ),
            ("ol_data_analyst", "ol_data_lake_qa", _ORPHANS[0]),
            (
                "ol_data_analyst",
                "ol_data_lake_qa",
                "GRANT SELECT ON ALL TABLES IN DATABASE ol_warehouse_qa_reporting TO ROLE 'ol_data_analyst'",
            ),
            ("ol_data_analyst", "ol_data_lake_qa", _ORPHANS[1]),
            # A grant on the Gravitino catalog is checked only in that catalog's pass.
            ("ol_data_analyst", "ol_governed_lake_qa", _ORPHANS[0]),
            *(("ol_data_analyst", "ol_data_lake_qa", statement) for statement in extra),
        ],
        "ol_researcher": [
            ("ol_researcher", "ol_data_lake_qa", _ORPHANS[2]),
            ("ol_researcher", "ol_data_lake_qa", "GRANT USAGE ON CATALOG ol_data_lake_qa TO ROLE 'ol_researcher'"),
            (
                "ol_researcher",
                "ol_data_lake_qa",
                "GRANT SELECT ON ALL TABLES IN ALL DATABASES TO ROLE 'ol_researcher' WITH GRANT OPTION",
            ),
            ("ol_researcher", None, "GRANT 'readonly' TO ROLE ol_researcher"),
        ],
    }
    calls: list[str] = []
    cursor = MagicMock()
    result: list[list[tuple[Any, ...]]] = [[]]

    def execute(sql: str) -> None:
        calls.append(sql)
        if sql == "SHOW ROLES":
            result[0] = [(role, "false", None) for role in grants]
        elif sql.startswith("SHOW GRANTS FOR ROLE"):
            result[0] = grants[sql.split("`")[1]]
        elif sql.startswith("SHOW DATABASES"):
            result[0] = [(name,) for name in _LAKE_OBJECTS]
        elif sql.startswith("SHOW TABLES"):
            result[0] = [(name,) for name in _LAKE_OBJECTS[sql.split("`.`")[1].rstrip("`")]]

    cursor.execute.side_effect = execute
    cursor.fetchall.side_effect = lambda: result[0]
    return cursor, calls


def test_list_orphan_grants_names_only_missing_objects() -> None:
    cursor, calls = _fake_grants()

    assert list_orphan_grants(cursor, "ol_data_lake_qa") == _ORPHANS
    assert calls[0] == "SET CATALOG `ol_data_lake_qa`"
    # One SHOW TABLES per database a table grant names, and none for a database that is gone.
    assert [sql for sql in calls if sql.startswith("SHOW TABLES")] == [
        "SHOW TABLES FROM `ol_data_lake_qa`.`ol_warehouse_qa_mart`"
    ]


def test_list_orphan_grants_checks_gravitino_grants_against_the_glue_tables() -> None:
    cursor, calls = _fake_grants()

    assert list_orphan_grants(cursor, "ol_governed_lake_qa", tables_from="ol_data_lake_qa") == [_ORPHANS[0]]
    # The Vault login has no Gravitino token, so nothing is listed through the Gravitino catalog.
    listing = [sql for sql in calls if sql.startswith(("SET CATALOG", "SHOW DATABASES", "SHOW TABLES"))]
    assert listing == [
        "SET CATALOG `ol_data_lake_qa`",
        "SHOW DATABASES FROM `ol_data_lake_qa`",
        "SHOW TABLES FROM `ol_data_lake_qa`.`ol_warehouse_qa_mart`",
    ]


def test_list_orphan_grants_stops_on_a_grant_it_cannot_check() -> None:
    cursor, _ = _fake_grants(extra=("GRANT SELECT ON TABLE ol_warehouse_qa_mart.odd-name TO ROLE 'ol_data_analyst'",))

    with pytest.raises(SystemExit) as exc:
        list_orphan_grants(cursor, "ol_data_lake_qa")

    assert exc.value.code == 1


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_orphan_grants_only_reports(mock_port_forward, mock_connect, mock_vault) -> None:
    cursor, calls = _fake_grants()
    mock_connect.return_value.cursor.return_value = cursor

    orphan_grants(env="qa")

    mock_vault.assert_called_once_with("https://vault-qa.odl.mit.edu", "database-starrocks", "qa", "admin", "admin")
    assert all(sql.startswith(("SET CATALOG", "SHOW ")) for sql in calls)
    # The Glue catalog's pass, then the Gravitino catalog's, both listed through Glue.
    assert [sql for sql in calls if sql.startswith("SET CATALOG")] == ["SET CATALOG `ol_data_lake_qa`"] * 2


@patch("ol_dbt_cli.commands.starrocks.fetch_vault_db_credentials", return_value=("v-admin", "secret"))
@patch("mysql.connector.connect")
@patch("ol_dbt_cli.commands.starrocks._start_port_forward", return_value=9030)
def test_orphan_grants_takes_the_port_forward_default_from_the_env(mock_port_forward, mock_connect, mock_vault) -> None:
    mock_connect.return_value.cursor.return_value = MagicMock()

    with patch("ol_dbt_cli.commands.starrocks.list_orphan_grants"):
        orphan_grants(env="ci")

    mock_port_forward.assert_not_called()
    assert mock_connect.call_args.kwargs["host"] == "lakehouse.ci.starrocks.ol.mit.edu"
