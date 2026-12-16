"""StarRocks-targeted dbt commands with Vault credential management.

Wraps ``ol-dbt run`` with automatic Vault dynamic-credential fetching and
kubectl port-forward setup, so local developers can run dbt against the
StarRocks lakehouse without manually managing credentials or tunnels.

StarRocks uses native-password auth for service accounts (dbt, Vault dynamic
users). Credentials are issued by Vault's database secrets engine
(vault-plugin-database-starrocks) and are short-lived (default TTL: 3 months,
max: 6 months). The canonical and default_catalog targets use them.

Two exceptions. ``--env dev``, the lake in the ol-infrastructure local-dev
cluster, has no Vault: the local StarRocks takes a passwordless root, and
``--vault-role`` / ``--vault-oidc-role`` are ignored. The developer lake targets
(``starrocks_dev_qa``, ``starrocks_dev_production``) log in as the developer
with the Keycloak ID token ``bin/starrocks-auth`` maintains, and name the copy
after that login.

Workflow::

    # One-shot: port-forward lives for the dbt run duration
    ol-dbt starrocks run

    # Explicit env / role
    ol-dbt starrocks run --env production --vault-role readonly

    # Pass dbt flags through
    ol-dbt starrocks run --full-refresh --select my_model+

    # The local lake in the ol-infrastructure local-dev cluster: no Vault
    ol-dbt starrocks run --env dev --select +integrations__learn__oll_courses

    # Your own copy of the QA warehouse, ol_data_lake_qa.ol_warehouse_qa_<name>_<layer>,
    # built as you (keycloak_jwt, your StarRocks roles). starrocks-auth writes the
    # ID token file and keeps it fresh for the whole build; Vault is not used.
    bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks run \
        --target starrocks_dev_qa --select +my_model

    # A second copy in ol_data_lake_production, ol_warehouse_production_<name>_zendesk_<layer>
    bin/starrocks-auth --env production --output exec -- ol-dbt starrocks run \
        --env production --target starrocks_dev_production --vars '{schema_label: zendesk}' \
        --select +my_model

    # A PR build in the CI lake: no deferral, so select the parents too
    ol-dbt starrocks run --env ci --target ci --vars '{schema_suffix: pr_123}' --select +my_model

dbt ``profiles.yml`` must reference the env vars this command injects::

    starrocks:
      outputs:
        dev:
          type: starrocks
          host: "{{ env_var('DBT_STARROCKS_HOST') }}"
          port: "{{ env_var('DBT_STARROCKS_PORT', '9030') | int }}"
          username: "{{ env_var('DBT_STARROCKS_USERNAME') }}"
          password: "{{ env_var('DBT_STARROCKS_PASSWORD') }}"
"""

from __future__ import annotations

import atexit
import base64
import contextlib
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, Literal, cast

import cyclopts
import yaml
from cyclopts import Parameter
from rich.console import Console

from ol_dbt_cli.commands._vault_auth import exit_on_sigterm, fetch_vault_db_credentials
from ol_dbt_cli.commands.fixtures import LOCAL_CATALOG, LOCAL_RAW_SCHEMA, connect_local_lake
from ol_dbt_cli.commands.run import IndirectSelection, _find_dbt_dir
from ol_dbt_cli.commands.run import run as _dbt_run
from ol_dbt_cli.lib.git_utils import get_repo_root
from ol_dbt_cli.lib.inventory import DEFAULT_INVENTORY_DIR, load_units
from ol_dbt_cli.lib.local_branches import (
    BUILT_RESOURCE_TYPES,
    local_branches,
    parents_not_built,
    render_local_branches,
    union_tables,
)
from ol_dbt_cli.lib.manifest import load_manifest
from ol_dbt_cli.lib.raw_fixtures import fixture_path, qualified_name

console = Console()
err_console = Console(stderr=True)

# The FE's MySQL port, and the local end of a port-forward unless that is taken.
_STARROCKS_PORT = 9030
_LOCAL_PORT_ENV_VAR = "STARROCKS_LOCAL_PORT"
# Tried before an OS-picked port. dbt re-parses the whole project when the
# profile's port changes, so a port that stays the same run to run is cheaper.
_FALLBACK_LOCAL_PORT = 19030
_LOCAL_DBT_TARGET = "starrocks_local"
# The second local profile writes StarRocks' own tables (the b2b materialized
# views) into default_catalog on the same cluster. Dagster's `dev` builds on it.
_LOCAL_DBT_TARGETS = frozenset({_LOCAL_DBT_TARGET, "starrocks_local_b2b"})
_PORT_FORWARD_TIMEOUT = 15
# Pause before replacing a port-forward whose FE pod went away, so a cluster with
# no ready FE isn't asked again in a tight loop.
_PORT_FORWARD_RETRY_SECONDS = 5

# Mirrors ENVS in bin/starrocks-auth; keep in sync when adding environments.
#
# Vault's "database-starrocks" mount is not environment-specific -- each
# environment runs its own, entirely separate Vault deployment, so the Vault
# server (vault_addr below), not the mount path, is what scopes the environment.
_VAULT_MOUNT = "database-starrocks"

# `dbt_target` names a CLUSTER and its auth; `data_lake_env` names the external
# catalog the b2b models READ. They are separate axes, and `ci` shows them
# coming apart: the target is *called* starrocks_production, but it connects to
# the CI cluster's own FE and reads the CI lake. Inferring one from the other --
# which `'qa' in target.name` did -- is what RFC 12711 step 1 exists to undo.
# Both are stated per environment rather than derived, so adding an environment
# forces both answers.
#
# Mirrors STARROCKS_DBT_TARGET_MAP / DATA_LAKE_ENV_MAP in
# lakehouse.lib.dbt_environment; keep the two in step. The `dev` targets differ
# on purpose (see its entry).
_ENVS: dict[str, dict[str, Any]] = {
    # `dev` is the local lake from ol-infrastructure's local-dev stack
    # (`data-platform` in enabled_apps): StarRocks in k3d, with the
    # ol_data_lake_local catalog on Gravitino and RustFS. It has no Vault
    # (`vault_addr: None`): the local StarRocks takes a passwordless root, which
    # the starrocks_local profile names itself. Tilt keeps 127.0.0.1:9030
    # forwarded, so no port-forward is started here unless --port-forward asks
    # for one.
    # Dagster's `dev` is the same cluster and lake, on the starrocks_local_b2b
    # profile: its StarRocks project builds only the b2b materialized views,
    # which belong in default_catalog. `--target starrocks_local_b2b` does the
    # same from here.
    "dev": {
        "host": "127.0.0.1",
        "eks_context": "k3d-local-dev",
        "k8s_namespace": "local-infra",
        "fe_service": "starrocks",
        "vault_addr": None,
        "vault_mount": None,
        "dbt_target": _LOCAL_DBT_TARGET,
        "data_lake_env": "local",
        "port_forward": False,
        # The local lake holds only what the developer built. dbt's default runs
        # a relationships test when either model it joins is selected, so
        # `--select +one_model` would fail on the tables of every model that
        # points at one of its parents.
        "indirect_selection": "buildable",
    },
    "qa": {
        "host": "lakehouse.qa.starrocks.ol.mit.edu",
        "eks_context": "data-qa",
        "k8s_namespace": "starrocks",
        "fe_service": "lakehouse-starrocks-fe-service",
        "vault_addr": "https://vault-qa.odl.mit.edu",
        "vault_mount": _VAULT_MOUNT,
        "dbt_target": "starrocks_qa_vault",
        "data_lake_env": "qa",
    },
    "production": {
        "host": "lakehouse.starrocks.ol.mit.edu",
        "eks_context": "data-production",
        "k8s_namespace": "starrocks",
        "fe_service": "lakehouse-starrocks-fe-service",
        "vault_addr": "https://vault-production.odl.mit.edu",
        "vault_mount": _VAULT_MOUNT,
        "dbt_target": "starrocks_production",
        "data_lake_env": "production",
    },
    # The b2b default stays starrocks_production. CI's own lake,
    # ol_data_lake_ci, is the `ci` target in _LAKE_TARGETS.
    "ci": {
        "host": "lakehouse.ci.starrocks.ol.mit.edu",
        "eks_context": "data-ci",
        "k8s_namespace": "starrocks",
        "fe_service": "lakehouse-starrocks-fe-service",
        "vault_addr": "https://vault-ci.odl.mit.edu",
        "vault_mount": _VAULT_MOUNT,
        "dbt_target": "starrocks_production",
        # Not QA: vault-ci issues no logins for QA's cluster, and a CI build
        # that read QA would test against data the QA environment is still
        # changing.
        "data_lake_env": "ci",
        "port_forward": False,
    },
}


# The default_catalog profiles that log in with the credential fetched from Vault,
# so --vault-role decides what they can do. starrocks_qa logs in with OIDC.
_VAULT_DEFAULT_CATALOG_TARGETS = frozenset({"starrocks_production", "starrocks_qa_vault"})


def _id_token_env_var(env: str) -> str:
    """Name the variable ``bin/starrocks-auth`` sets to the *env* ID token file.

    Mirrors ``_id_token_env_var`` there, and the ``openid_token_file`` of each
    ``starrocks_dev_*`` profile.
    """
    return f"STARROCKS_{env.upper()}_ID_TOKEN_FILE"


# bin/starrocks-auth's _EXPIRY_BUFFER: a token this close to its exp counts as expired.
_TOKEN_EXPIRY_BUFFER_SECONDS = 30


def _require_live_id_token(target: str, env: str) -> None:
    """Exit unless ``bin/starrocks-auth`` has left a token file with time left on it.

    StarRocks checks the token at every connection, and dbt opens one per node,
    so only ``--output exec`` (which refreshes the file) lasts a whole build. An
    ``--output env`` export is checked here only for having a token at all.

    :raises SystemExit: when the user, the developer-copy name or the token
        file is missing, or the token has expired.
    """
    token_var = _id_token_env_var(env)
    run_under = (
        f"Run this command under bin/starrocks-auth in its default browser mode, which writes that "
        f"file and keeps it fresh for the whole build: "
        f"bin/starrocks-auth --env {env} --output exec -- ol-dbt starrocks ..."
    )
    token_file = os.environ.get(token_var)
    if not (
        os.environ.get("STARROCKS_USER")
        and os.environ.get("STARROCKS_DEV_NAME")
        and token_file
        and Path(token_file).is_file()
    ):
        err_console.print(f"[red]--target {target} logs in as you, with the token file in {token_var}.[/] {run_under}")
        sys.exit(1)
    try:
        payload = Path(token_file).read_text().strip().split(".")[1]
        expires = float(json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))["exp"])
    except (IndexError, ValueError, KeyError, TypeError) as exc:
        # binascii.Error and json.JSONDecodeError are both ValueErrors.
        err_console.print(f"[red]{token_file} is not a JWT with an exp claim ({exc!r}).[/] {run_under}")
        sys.exit(1)
    if expires <= time.time() + _TOKEN_EXPIRY_BUFFER_SECONDS:
        err_console.print(f"[red]The token in {token_var} has expired.[/] {run_under}")
        sys.exit(1)


# Glue's database name rule as Iceberg's GlueCatalog enforces it. The same check
# generate_schema_name.sql makes on every layer schema.
_GLUE_DATABASE_NAME = re.compile(r"[a-z0-9_]{1,252}")


@dataclass(frozen=True)
class _LakeTarget:
    """A profile that writes the layered warehouse into an Iceberg catalog.

    :param env: The one ``_ENVS`` entry whose cluster can write ``catalog``.
    :param catalog: The profile's ``catalog``.
    :param schema: The profile's ``schema`` before any ``_<schema_suffix>``.
    :param suffix: How the profile's ``schema_suffix`` var is set. ``login``:
        always, by this command, to the developer's name (``STARROCKS_DEV_NAME``,
        which bin/starrocks-auth derives from their Keycloak username) plus an optional
        ``schema_label``, and the profile logs in as that developer with the
        Keycloak ID token ``bin/starrocks-auth`` writes rather than
        with a Vault credential. ``optional``: appended only when one is
        passed. ``none``: never.
    :param can_defer: Whether ``--defer`` may be used. dbt-starrocks records a
        lake relation as ``schema.table``, with no catalog, so a deferred parent
        resolves in this target's catalog whatever manifest it came from. A
        target whose catalog no other manifest describes (``ci``: the deferred
        parents would be QA's) builds its parents instead.
    """

    env: str
    catalog: str
    schema: str
    suffix: Literal["login", "optional", "none"]
    can_defer: bool = True

    @property
    def oidc(self) -> bool:
        """Whether the profile logs in as the developer rather than with Vault."""
        return self.suffix == "login"


# Every lake profile in profiles.yml except starrocks_local, whose schema the
# local-dev stack creates. dbt-starrocks connects to <catalog>.<schema> and, if
# that fails for any reason, runs a bare CREATE DATABASE for it before any macro
# can give it a location. Seeds build into that schema, so it has to exist with a
# location before dbt connects. _ensure_profile_schema makes it.
_LAKE_TARGETS: dict[str, _LakeTarget] = {
    "starrocks_qa_lake": _LakeTarget("qa", "ol_data_lake_qa", "ol_warehouse_qa", "none"),
    "starrocks_dev_qa": _LakeTarget("qa", "ol_data_lake_qa", "ol_warehouse_qa", "login"),
    "starrocks_production_lake": _LakeTarget(
        "production", "ol_data_lake_production", "ol_warehouse_production", "none"
    ),
    "starrocks_dev_production": _LakeTarget(
        "production", "ol_data_lake_production", "ol_warehouse_production", "login"
    ),
    # CI builds the parents of what it builds from the fixtures in its own raw
    # schema rather than reading QA's tables through ol_data_lake_ci.
    "ci": _LakeTarget("ci", "ol_data_lake_ci", "ol_warehouse_ci", "optional", can_defer=False),
}


def _profile_schema(target: str, lake: _LakeTarget, cli_vars: dict[str, Any]) -> tuple[str, str | None]:
    """Return the schema the *target* profile renders for these ``--vars``, and its suffix.

    A ``login`` target is named after the developer (``STARROCKS_DEV_NAME``,
    which ``bin/starrocks-auth`` derives from their Keycloak username, checked by
    ``_require_live_id_token`` first), plus the ``schema_label`` var when one is
    passed. Not after the StarRocks login, which need not be a Glue name (e.g. a
    Keycloak user id). The name is a convention, not a permission: roles holding
    ``db_admin`` can write any database in the catalog.

    :returns: The schema, and the ``schema_suffix`` var the caller passes to dbt
        for a ``login`` target (``None`` otherwise).
    :raises SystemExit: when a ``login`` target is passed a ``schema_suffix``, a
        canonical target either var, or the result is not a name Iceberg can
        load from Glue.
    """
    # dbt would accept the var and build some other schema, which is the
    # opposite of what passing one asks for. YAML can read the value as a falsy
    # one (`0`), so what counts is that it was passed.
    if lake.suffix == "login" and "schema_suffix" in cli_vars:
        err_console.print(
            f"[red]--target {target} names your copy after your Keycloak username, so it refuses "
            "schema_suffix.[/] For a second copy pass --vars '{schema_label: <label>}'."
        )
        sys.exit(1)
    if lake.suffix != "login" and "schema_label" in cli_vars:
        err_console.print(f"[red]--target {target} ignores schema_label:[/] only the starrocks_dev_* targets use it.")
        sys.exit(1)
    if lake.suffix == "none" and "schema_suffix" in cli_vars:
        suffixed = [
            name for name, other in _LAKE_TARGETS.items() if other.catalog == lake.catalog and other.suffix != "none"
        ]
        err_console.print(
            f"[red]--target {target} ignores schema_suffix:[/] it builds the canonical "
            f"{lake.catalog}.{lake.schema}_<layer> schemas. For your own copy use --target "
            f"{' or '.join(suffixed)}."
        )
        sys.exit(1)
    if lake.suffix == "login":
        label = cli_vars.get("schema_label")
        suffix: str | None = os.environ["STARROCKS_DEV_NAME"] + (f"_{label}" if label not in (None, "") else "")
        schema = f"{lake.schema}_{suffix}"
        rule = "your Keycloak username and schema_label"
    else:
        # The ci profile appends the var only when Jinja reads it as true, which
        # matches Python here.
        passed = cli_vars.get("schema_suffix")
        suffix = None
        schema = f"{lake.schema}_{passed}" if lake.suffix == "optional" and passed else lake.schema
        rule = "schema_suffix"
    if not _GLUE_DATABASE_NAME.fullmatch(schema):
        err_console.print(
            f"[red]Schema {schema!r} is not one Iceberg can load from Glue:[/] "
            f"{rule} must be 1-252 lowercase letters, digits and underscores in all."
        )
        sys.exit(1)
    return schema, suffix


def _layer_schemas(dbt_dir: Path) -> set[str]:
    """Return the custom schemas dbt_project.yml gives its resources, the ``<layer>`` of ``<schema>_<layer>``."""
    found: set[str] = set()

    def walk(config: dict[str, Any]) -> None:
        for key, value in config.items():
            if key == "+schema":
                found.add(value)
            elif isinstance(value, dict):
                walk(value)

    project = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text())
    for resource_type in ("models", "seeds", "snapshots"):
        walk(project.get(resource_type, {}))
    return found


def _refuse_canonical_schemas(target: str, lake: _LakeTarget, schema: str, dbt_dir: Path) -> None:
    """Exit when a suffixed *schema* would write one of the catalog's canonical schemas.

    A suffix named after a layer collides: ``dimensional`` makes the profile
    schema, where seeds land, ``ol_warehouse_production_dimensional``, and
    ``raw`` makes it the schema the loaders write.

    :raises SystemExit: when the profile schema or one of its layer schemas is a
        canonical layer schema or the raw schema.
    """
    layers = _layer_schemas(dbt_dir)
    canonical = {f"{lake.schema}_{layer}" for layer in layers | {"raw"}}
    written = {schema} | {f"{schema}_{layer}" for layer in layers}
    if clashes := sorted(written & canonical):
        err_console.print(
            f"[red]--target {target} would write the canonical {', '.join(clashes)} in {lake.catalog}:[/] "
            "pick a schema_suffix (or schema_label) that is not a layer name."
        )
        sys.exit(1)


def _refuse_ambiguous_login_suffix(
    target: str, lake: _LakeTarget, suffix: str, label: str | None, dbt_dir: Path
) -> None:
    """Exit when a login-derived suffix would name the wrong schema somewhere.

    The source definitions and warehouse_env strip schema_suffix from a schema
    name with a plain ``replace``, which removes it wherever it occurs, so the
    suffix can't appear in the base schema or a layer name (login ``use`` would
    turn ``ol_warehouse_qa`` into ``ol_wareh_qa``). A label named after a layer
    makes the profile schema the developer's own unlabelled copy of that layer.

    It also has to be a prefix ``ol-dbt starrocks cleanup`` accepts (e.g. not
    ``raw_example_com``, which starts with a layer name), or the copy could be
    built but never dropped.

    :raises SystemExit: in any of those cases.
    """
    _refuse_cleanup_prefix(lake, suffix, _layer_schemas(dbt_dir))
    layers = _layer_schemas(dbt_dir) | {"raw"}
    if suffix in lake.schema or any(suffix in layer for layer in layers):
        err_console.print(
            f"[red]--target {target} can't name a copy {lake.schema}_{suffix}:[/] {suffix!r} occurs inside "
            f"{lake.schema} or a layer name, and the dbt sources strip schema_suffix wherever it occurs. "
            "Add a schema_label to make it unique."
        )
        sys.exit(1)
    if label in layers:
        err_console.print(
            f"[red]--target {target} with schema_label {label!r} would build into your own unlabelled copy's "
            f"{label} schema.[/] Pick a label that is not a layer name."
        )
        sys.exit(1)


def _lake_connection(lake: _LakeTarget, host: str, port: int) -> Any:  # noqa: ANN401
    """Open an autocommit connection with the login *lake*'s profile uses.

    A ``login`` target connects as the developer with the ID token file
    ``bin/starrocks-auth`` maintains; the others with the Vault credential in
    ``DBT_STARROCKS_USERNAME`` / ``DBT_STARROCKS_PASSWORD``.
    """
    import mysql.connector  # noqa: PLC0415

    login: dict[str, Any] = (
        {
            "user": os.environ["STARROCKS_USER"],
            "auth_plugin": "authentication_openid_connect_client",
            "openid_token_file": os.environ[_id_token_env_var(lake.env)],
            "use_pure": True,
        }
        if lake.oidc
        else {"user": os.environ["DBT_STARROCKS_USERNAME"], "password": os.environ["DBT_STARROCKS_PASSWORD"]}
    )
    return mysql.connector.connect(host=host, port=port, autocommit=True, **login)


def _ensure_profile_schema(  # noqa: PLR0913
    lake: _LakeTarget, schema: str, host: str, port: int, dbt_dir: Path, cli_vars: dict[str, Any]
) -> None:
    """Create the profile's schema in *lake*'s catalog, with a location, if it is missing.

    The location follows starrocks__create_schema: ``<root>/<schema>``, with the
    root from the ``iceberg_schema_location_roots`` var. A ``--vars`` value for it
    replaces dbt_project.yml's whole map, as it does for dbt, so the root is read
    from the same place the macro reads it.
    ``IF NOT EXISTS`` leaves an existing database as it is, location or not.
    """
    from mysql.connector import errors  # noqa: PLC0415

    roots = (
        cli_vars.get("iceberg_schema_location_roots")
        or yaml.safe_load((dbt_dir / "dbt_project.yml").read_text())["vars"]["iceberg_schema_location_roots"]
    )
    if lake.catalog not in roots:
        err_console.print(
            f"[red]No entry for catalog {lake.catalog!r} in the iceberg_schema_location_roots var,[/] "
            f"so {schema!r} cannot be given a location."
        )
        sys.exit(1)
    location = f"{roots[lake.catalog]}/{schema}"
    try:
        # The same login the profile uses, so the database is made by whoever
        # the build runs as.
        connection = _lake_connection(lake, host, port)
        try:
            connection.cursor().execute(
                f"CREATE DATABASE IF NOT EXISTS {qualified_name(lake.catalog, schema)} "
                f'PROPERTIES ("location" = "{location}")'
            )
        finally:
            connection.close()
    except errors.Error as exc:
        # Starting dbt anyway would have it create the database with no location.
        err_console.print(f"[red]Could not create {lake.catalog}.{schema}:[/] {exc}")
        sys.exit(1)
    console.print(f"[dim]Profile schema:[/] {lake.catalog}.{schema} ({location})")


def _port_is_free(port: int) -> bool:
    """Return True if nothing is currently listening on 127.0.0.1:port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
        return True


def _local_port(requested: int | None) -> int:
    """Return the local port for a port-forward to the FE.

    A port asked for with --local-port or STARROCKS_LOCAL_PORT is used as given,
    and refused when something already listens on it. Otherwise 9030 if it is
    free, else 19030, else a port the OS picks, so a local StarRocks holding 9030
    (the local lake) doesn't stop a build against a remote cluster.

    Checking first is only for a clear error and for moving on to the next
    candidate. What makes the port ours is _start_port_forward binding it.
    """
    if requested is None and _LOCAL_PORT_ENV_VAR in os.environ:
        requested = int(os.environ[_LOCAL_PORT_ENV_VAR])
    if requested is not None:
        if not _port_is_free(requested):
            err_console.print(
                f"[red]Port {requested} is already in use locally[/] -- refusing to start a "
                f"port-forward on it. Stop what holds it (e.g. `lsof -i :{requested}`), or leave "
                f"--local-port and {_LOCAL_PORT_ENV_VAR} unset to have a free port picked."
            )
            sys.exit(1)
        return requested
    for port in (_STARROCKS_PORT, _FALLBACK_LOCAL_PORT):
        if _port_is_free(port):
            if port != _STARROCKS_PORT:
                err_console.print(f"[dim]Port {_STARROCKS_PORT} is in use locally; forwarding from {port}.[/]")
            return port
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port = int(probe.getsockname()[1])
    err_console.print(f"[dim]Port {_STARROCKS_PORT} is in use locally; forwarding from {port} instead.[/]")
    return port


_FORWARDING = re.compile(r"Forwarding from 127\.0\.0\.1:(\d+) -> ")


@dataclass
class _PortForward:
    """A kubectl port-forward from a port the OS picked, and kubectl's recent output.

    "Forwarding from 127.0.0.1:<port>" is where kubectl says which port it got.
    It also prints a line per connection, so its output is read until the pipe
    closes, or a long build would fill the pipe and stall the tunnel.
    """

    proc: subprocess.Popen[bytes]
    bound: threading.Event = field(default_factory=threading.Event)
    output: deque[str] = field(default_factory=lambda: deque(maxlen=20))
    port: int = 0
    _reader: threading.Thread = field(init=False)

    def __post_init__(self) -> None:
        self._reader = threading.Thread(target=self._drain, daemon=True)
        self._reader.start()

    def _drain(self) -> None:
        assert self.proc.stdout is not None  # noqa: S101
        for raw in self.proc.stdout:
            line = raw.decode(errors="replace").rstrip()
            self.output.append(line)
            if match := _FORWARDING.match(line):
                self.port = int(match[1])
                self.bound.set()

    @property
    def up(self) -> bool:
        return self.bound.is_set() and self.proc.poll() is None

    def wait(self) -> deque[str]:
        """Wait for kubectl to exit and for its last lines to be read, and return its output.

        kubectl can exit before the reader has taken what it printed last, which
        is where its error is.
        """
        self.proc.wait()
        self._reader.join()
        return self.output


def _spawn_port_forward(env_cfg: dict[str, Any]) -> _PortForward:
    """Start kubectl forwarding a port the OS picks to the FE's MySQL port."""
    proc = subprocess.Popen(
        [
            "kubectl",
            "--context",
            env_cfg["eks_context"],
            "-n",
            env_cfg["k8s_namespace"],
            "port-forward",
            "--address",
            "127.0.0.1",
            f"svc/{env_cfg['fe_service']}",
            f":{_STARROCKS_PORT}",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    return _PortForward(proc)


def _await_port_forward(forward: _PortForward) -> Literal["bound", "exited", "timeout"]:
    """Wait for kubectl to bind its port, terminating it if it takes too long."""
    deadline = time.monotonic() + _PORT_FORWARD_TIMEOUT
    while not forward.bound.wait(0.2):
        if forward.proc.poll() is not None:
            return "exited"
        if time.monotonic() > deadline:
            forward.proc.terminate()
            return "timeout"
    return "bound"


def _pipe(source: socket.socket, sink: socket.socket) -> None:
    """Copy ``source`` to ``sink`` until either end closes, then shut both."""
    with contextlib.suppress(OSError):
        while data := source.recv(65536):
            sink.sendall(data)
    for end in (source, sink):
        with contextlib.suppress(OSError):
            end.shutdown(socket.SHUT_RDWR)
    source.close()


def _serve(listener: socket.socket, upstream: Callable[[], _PortForward]) -> None:
    """Hand each connection dbt makes to the current kubectl, closing it while there is none."""
    while True:
        try:
            client, _ = listener.accept()
        except OSError:
            # stop() shut the listener.
            return
        forward = upstream()
        if not forward.up:
            client.close()
            continue
        try:
            server = socket.create_connection(("127.0.0.1", forward.port))
        except OSError:
            client.close()
            continue
        threading.Thread(target=_pipe, args=(client, server), daemon=True).start()
        threading.Thread(target=_pipe, args=(server, client), daemon=True).start()


def _keep_port_forward(env_cfg: dict[str, Any], listener: socket.socket, forward: _PortForward) -> Callable[[], None]:
    """Serve dbt's port through kubectl, replacing kubectl each time it exits, until the returned stop is called.

    kubectl resolves svc/<fe> to one FE pod and exits when that pod goes (a node
    drain, a rolling restart). dbt opens a connection per node, so without a
    replacement every node after that fails. Queries already running on the FE
    that went still fail: their session lived there.

    dbt's port stays bound here for the whole run, and each kubectl forwards
    from a port of its own. Were kubectl to hold dbt's port, another run could
    take it while no kubectl did, and dbt's next connections would reach that
    run's tunnel, possibly to another cluster. Between kubectls, dbt's
    connections are closed as soon as they are accepted.
    """
    lock = threading.Lock()
    stopping = threading.Event()
    current = forward
    port = listener.getsockname()[1]
    fe = f"{env_cfg['fe_service']}:{_STARROCKS_PORT}"

    def supervise() -> None:
        nonlocal current
        while True:
            output = current.wait()
            if stopping.is_set():
                return
            last = output[-1] if output else "no output"
            err_console.print(f"[yellow]Port-forward to {fe} exited[/] ({last}); starting another.")
            if stopping.wait(_PORT_FORWARD_RETRY_SECONDS):
                return
            with lock:
                if stopping.is_set():
                    return
                current = _spawn_port_forward(env_cfg)
            outcome = _await_port_forward(current)
            if outcome == "bound":
                err_console.print(f"[dim]Port-forward active again: localhost:{port} -> {fe}[/]")
            elif outcome == "timeout":
                err_console.print(f"[yellow]Port-forward to {fe} did not bind within {_PORT_FORWARD_TIMEOUT}s.[/]")

    def stop() -> None:
        stopping.set()
        with contextlib.suppress(OSError):
            listener.shutdown(socket.SHUT_RDWR)
        listener.close()
        with lock:
            current.proc.terminate()

    threading.Thread(target=_serve, args=(listener, lambda: current), daemon=True).start()
    threading.Thread(target=supervise, daemon=True).start()
    return stop


def _start_port_forward(env_cfg: dict[str, Any], local_port: int | None = None) -> int:
    """Serve a local port tunnelled to the FE's MySQL port through kubectl, for the whole run, and return it."""
    port = _local_port(local_port)
    try:
        listener = socket.create_server(("127.0.0.1", port))
    except OSError as error:
        err_console.print(
            f"[red]Could not listen on localhost:{port}[/] ({error}); another run may have just taken it."
        )
        sys.exit(1)
    forward = _spawn_port_forward(env_cfg)
    outcome = _await_port_forward(forward)
    if outcome == "exited":
        err_console.print(f"[red]kubectl port-forward exited early:[/] {' '.join(forward.wait())}")
        sys.exit(1)
    if outcome == "timeout":
        err_console.print(
            f"[red]Port-forward to {env_cfg['fe_service']}:{_STARROCKS_PORT} "
            f"did not become ready within {_PORT_FORWARD_TIMEOUT}s[/]"
        )
        sys.exit(1)

    err_console.print(f"[dim]Port-forward active: localhost:{port} -> {env_cfg['fe_service']}:{_STARROCKS_PORT}[/]")
    atexit.register(_keep_port_forward(env_cfg, listener, forward))
    exit_on_sigterm()
    return port


starrocks_app = cyclopts.App(
    name="starrocks",
    help="Run dbt against the StarRocks lakehouse using Vault dynamic credentials (none needed for --env dev).",
)


def _local_raw_row_counts(tables: set[str]) -> dict[str, int]:
    """Count the rows of each of ``tables`` that the local raw schema holds.

    StarRocks answers from the snapshot it has cached, which can trail an
    external write by up to 30 seconds. A staging model built in the same run
    read that snapshot too.
    """
    connection = connect_local_lake()
    cursor = connection.cursor()
    cursor.execute(f"SHOW TABLES FROM {qualified_name(LOCAL_CATALOG, LOCAL_RAW_SCHEMA)}")
    held = {str(name) for (name,) in cast("list[tuple[str]]", cursor.fetchall())}
    counts: dict[str, int] = {}
    for table in sorted(tables & held):
        cursor.execute(f"SELECT count(*) FROM {qualified_name(LOCAL_CATALOG, LOCAL_RAW_SCHEMA, table)}")  # noqa: S608
        ((counts[table],),) = cast("list[tuple[int]]", cursor.fetchall())
    connection.close()
    return counts


def _report_local_branches(dbt_dir: Path, started: float) -> None:
    """Say which ingestion branches the unions this build produced had rows for.

    The local raw schema holds what the developer loaded, so a union built here
    is usually missing branches, and dbt reports it as a success either way.
    """
    results_path = dbt_dir / "target" / "run_results.json"
    # dbt leaves the previous run's file in place when it stops before running a node.
    if not results_path.exists() or results_path.stat().st_mtime < started:
        return
    manifest = load_manifest(dbt_dir / "target" / "manifest.json")
    built = [
        manifest.nodes[result["unique_id"]]
        for result in json.loads(results_path.read_text())["results"]
        if result["status"] == "success" and result["unique_id"].split(".", 1)[0] in BUILT_RESOURCE_TYPES
    ]
    models = {node.name for node in built if node.is_model}
    inventory_dir = get_repo_root(dbt_dir) / DEFAULT_INVENTORY_DIR
    units = load_units(inventory_dir)
    unions = union_tables(manifest, units, models)
    if not unions:
        return
    rows = _local_raw_row_counts(
        {table for by_unit in unions.values() for tables in by_unit.values() for table in tables}
    )
    fixture_units = {unit.key for unit in units if fixture_path(inventory_dir, unit).exists()}
    lines = render_local_branches(
        local_branches(unions, units, rows, fixture_units),
        LOCAL_RAW_SCHEMA,
        parents_not_built(manifest, unions, {node.name for node in built}),
    )
    console.print()
    for line in lines:
        console.print(line, markup=False, highlight=False, soft_wrap=True)


@starrocks_app.default
def run(  # noqa: PLR0913
    subcommand: Annotated[
        Literal["build", "run", "test"],
        Parameter(show_default=True, help="dbt subcommand to execute."),
    ] = "build",
    *,
    env: Annotated[
        str,
        Parameter(
            name=["--env", "-e"],
            help="Target StarRocks environment (dev, qa, production, ci). `dev` is the local "
            "lake in the ol-infrastructure local-dev cluster and needs no Vault login.",
        ),
    ] = "qa",
    vault_role: Annotated[
        str | None,
        Parameter(
            name="--vault-role",
            help="Vault database role: readonly, app, admin. Default: admin for a lake target "
            "(app cannot create databases in a lake catalog), app otherwise. Refused with an "
            "starrocks_dev_* target, which runs under your own roles.",
            show_default=False,
        ),
    ] = None,
    vault_oidc_role: Annotated[
        str,
        Parameter(
            name="--vault-oidc-role",
            help="Vault OIDC auth role used to obtain a Vault token (default: developer). "
            "Use 'admin' when the developer role lacks policy for the target database mount.",
        ),
    ] = "developer",
    port_forward: Annotated[
        bool | None,
        Parameter(
            name="--port-forward",
            help="Tunnel StarRocks MySQL port via kubectl port-forward (default: true; false for ci, "
            "and for dev, where Tilt already forwards it).",
        ),
    ] = None,
    local_port: Annotated[
        int | None,
        Parameter(
            name="--local-port",
            help=f"Local end of the port-forward (default: ${_LOCAL_PORT_ENV_VAR}, else 9030 when "
            "free, else 19030 when free, else a free port). dbt is pointed at it through "
            "DBT_STARROCKS_PORT.",
            show_default=False,
        ),
    ] = None,
    target: Annotated[
        str | None,
        Parameter(name=["--target", "-t"], help="dbt target profile to use."),
    ] = None,
    select: Annotated[
        str | None,
        Parameter(name=["--select", "-s"], help="Explicit dbt node selection string."),
    ] = None,
    exclude: Annotated[
        str | None,
        Parameter(name="--exclude", help="dbt node selection to leave out (dbt's --exclude)."),
    ] = None,
    full_refresh: Annotated[
        bool,
        Parameter(name="--full-refresh", help="Force a complete rebuild of all models, ignoring state."),
    ] = False,
    defer: Annotated[
        bool | None,
        Parameter(
            name="--defer",
            help="Defer upstream refs to state manifest. Default: enabled, except on the `ci` "
            "target, which refuses it.",
            show_default=False,
        ),
    ] = None,
    save_state: Annotated[
        bool,
        Parameter(name="--save-state", help="Save state artifacts after run. Default: enabled."),
    ] = True,
    state_dir: Annotated[
        str | None,
        Parameter(name="--state-dir", help="Directory for state artifacts."),
    ] = None,
    vars: Annotated[
        str | None,
        Parameter(name="--vars", help="dbt variables as a YAML/JSON string."),
    ] = None,
    project_dir: Annotated[
        str | None,
        Parameter(name="--project-dir", help="Path to the dbt project root."),
    ] = None,
    indirect_selection: Annotated[
        IndirectSelection | None,
        Parameter(
            name="--indirect-selection",
            help=(
                "dbt's --indirect-selection. Default: buildable for --env dev and for targets that "
                "cannot defer (--target ci), dbt's own (eager) elsewhere."
            ),
            show_default=False,
        ),
    ] = None,
    allow_canonical_writes: Annotated[
        bool,
        Parameter(
            name="--allow-canonical-writes",
            help="Let --env production write its canonical schemas: the lake layer schemas "
            "(starrocks_production_lake) or the default_catalog b2b_analytics views. Without it "
            "those builds are refused. For the lake, build your own copy with "
            "starrocks_dev_production. For the views, --vault-role readonly only reads.",
        ),
    ] = False,
) -> None:
    """Run dbt against StarRocks with Vault-issued credentials.

    ``--env dev`` is the local lake and skips the Vault step. Otherwise this
    fetches a short-lived native-password credential from Vault's dynamic
    database secrets engine, optionally starts a kubectl port-forward to the
    StarRocks FE service, injects DBT_STARROCKS_USERNAME / DBT_STARROCKS_PASSWORD /
    DBT_STARROCKS_HOST / DBT_STARROCKS_PORT into the environment, then delegates to ``ol-dbt run``
    with full state-based incremental selection.

    The ``starrocks_dev_*`` lake targets skip Vault too: they log in as the
    developer with the Keycloak ID token file ``bin/starrocks-auth`` maintains,
    and name the copy after that login.
    """
    if env not in _ENVS:
        err_console.print(f"[red]Unknown environment:[/] {env!r}. Choose from: {', '.join(_ENVS)}")
        sys.exit(1)

    env_cfg = _ENVS[env]
    if port_forward is None:
        port_forward = env_cfg.get("port_forward", True)
    if local_port is not None and not port_forward:
        err_console.print("[red]--local-port needs --port-forward[/]: without a tunnel dbt connects to the FE's 9030.")
        sys.exit(1)
    # Print the lake alongside the cluster. Which data you are reading is not
    # inferable from the target name (`ci` builds starrocks_production on the CI lake),
    # and "you cannot tell which mode you are in" is the specific failure this
    # separation exists to fix -- so say it, every run.
    uses_vault = env_cfg["vault_addr"] is not None
    # The local profiles carry their own credentials and the others read the
    # ones fetched from Vault below, so a --target on the other side of that
    # line would run with credentials meant for a different cluster, or none.
    if target is not None and (target in _LOCAL_DBT_TARGETS) == uses_vault:
        err_console.print(
            f"[red]--target {target} cannot be used with --env {env}:[/] "
            f"{', '.join(sorted(_LOCAL_DBT_TARGETS))} are the targets for the local lake, "
            "and they only work there."
        )
        sys.exit(1)
    # Default to the env-appropriate dbt target if the caller didn't specify one.
    effective_target = target or env_cfg["dbt_target"]
    lake = _LAKE_TARGETS.get(effective_target)
    if lake is not None and not lake.can_defer:
        if defer:
            err_console.print(
                f"[red]--target {effective_target} cannot --defer:[/] a state manifest records "
                f"lake relations without their catalog, so its parents would be read from "
                f"{lake.catalog} under another environment's schema names. Build the parents "
                "from fixtures instead (e.g. --select +my_model)."
            )
            sys.exit(1)
        defer = False
        # With no deferral, a relationships test whose other model is outside
        # the selection reads a table this build never made (the same reason
        # `dev` defaults to buildable).
        indirect_selection = indirect_selection or "buildable"
    elif defer is None:
        defer = True
    if lake is not None and lake.env != env:
        err_console.print(
            f"[red]--target {effective_target} cannot be used with --env {env}:[/] it writes "
            f"{lake.catalog}, which only the {lake.env} cluster can write. Use --env {lake.env}."
        )
        sys.exit(1)
    oidc = lake is not None and lake.oidc
    if oidc and vault_role is not None:
        err_console.print(
            f"[red]--target {effective_target} runs under your own StarRocks roles, so --vault-role "
            "does not apply.[/] Vault roles are for the canonical and default_catalog targets."
        )
        sys.exit(1)
    if oidc:
        # Before the schema is named, since the name comes from STARROCKS_DEV_NAME.
        _require_live_id_token(effective_target, env)
    # dbt reads --vars as YAML too.
    cli_vars: dict[str, Any] = (yaml.safe_load(vars) or {}) if vars else {}
    lake_schema = None
    if lake is not None:
        lake_schema, login_suffix = _profile_schema(effective_target, lake, cli_vars)
        if lake_schema != lake.schema:
            _refuse_canonical_schemas(effective_target, lake, lake_schema, _find_dbt_dir(project_dir))
        if login_suffix is not None:
            _refuse_ambiguous_login_suffix(
                effective_target, lake, login_suffix, cli_vars.get("schema_label"), _find_dbt_dir(project_dir)
            )
            # The profile and macros such as dev_schema_source read schema_suffix,
            # so the login-derived name reaches dbt through it. YAML, as dbt reads
            # --vars, so values such as dates keep their type.
            cli_vars["schema_suffix"] = login_suffix
            vars = yaml.safe_dump(cli_vars, default_flow_style=True).strip()
    # The canonical production layer schemas are the ones the production Trino
    # build writes until the cutover (see profiles.yml).
    if lake is not None and lake.env == "production" and lake.suffix == "none" and not allow_canonical_writes:
        err_console.print(
            f"[red]--target {effective_target} writes the canonical {lake.catalog}.{lake_schema}_<layer> "
            "schemas.[/] Build your own copy, named after your Keycloak username, with --target "
            "starrocks_dev_production, or pass --allow-canonical-writes."
        )
        sys.exit(1)
    # The default_catalog targets write the b2b_analytics materialized views that
    # ol-analytics-api serves, and a build recreates each one empty until its next
    # refresh. Only a readonly role can't write them, and only the profiles that
    # log in with the Vault credential run as that role (starrocks_qa uses its own
    # OIDC identity). CI's views serve no production consumer, so --env ci
    # isn't guarded.
    reads_only = vault_role == "readonly" and effective_target in _VAULT_DEFAULT_CATALOG_TARGETS
    if env == "production" and lake is None and not reads_only and not allow_canonical_writes:
        err_console.print(
            f"[red]--target {effective_target} writes the production default_catalog schemas "
            "(b2b_analytics).[/] Pass --vault-role readonly to only read, or --allow-canonical-writes."
        )
        sys.exit(1)
    # substructure/starrocks grants `app` only USAGE on a lake catalog and DML on
    # its tables. Building one takes CREATE DATABASE and CREATE TABLE.
    if vault_role is None:
        vault_role = "admin" if lake is not None else "app"
    if oidc:
        login = f"{os.environ['STARROCKS_USER']} (OIDC, your own roles)"
    else:
        login = vault_role if uses_vault else "root (no Vault)"
    console.print(
        f"[bold]ol-dbt starrocks[/] — env: [cyan]{env}[/], "
        f"cluster: [cyan]{env_cfg['host']}[/], "
        f"reading: [cyan]ol_data_lake_{env_cfg['data_lake_env']}[/], "
        + (f"writing: [cyan]{lake.catalog}.{lake_schema}_<layer>[/], " if lake is not None else "")
        + f"target: [cyan]{effective_target}[/], "
        f"role: [cyan]{login}[/], "
        f"port-forward: [cyan]{port_forward}[/]"
    )

    if uses_vault and not oidc:
        console.print(f"[dim]Fetching Vault credentials ({env_cfg['vault_mount']}/creds/{vault_role})...[/]")
        username, password = fetch_vault_db_credentials(
            env_cfg["vault_addr"], env_cfg["vault_mount"], env, vault_role, vault_oidc_role
        )
        console.print(f"[dim]Vault user:[/] {username}")
        # Inject credentials into the current process environment so that the dbt
        # subprocess launched by _dbt_run() inherits them automatically.
        # Use the DBT_STARROCKS_* names that profiles.yml already references.
        os.environ["DBT_STARROCKS_USERNAME"] = username
        os.environ["DBT_STARROCKS_PASSWORD"] = password

    host = "127.0.0.1" if port_forward else env_cfg["host"]
    port = _start_port_forward(env_cfg, local_port) if port_forward else _STARROCKS_PORT

    os.environ["DBT_STARROCKS_HOST"] = host
    os.environ["DBT_STARROCKS_PORT"] = str(port)
    # Read by _b2b_analytics__sources.yml's env_var() to pick the external
    # catalog. Set from --env even when --target overrides the cluster, so
    # "which lake" stays the environment's answer rather than something
    # inferred from a target name.
    os.environ["DBT_DATA_LAKE_ENV"] = env_cfg["data_lake_env"]

    if lake is not None and lake_schema is not None:
        _ensure_profile_schema(lake, lake_schema, host, port, _find_dbt_dir(project_dir), cli_vars)

    started = time.time()
    try:
        _dbt_run(
            subcommand,
            target=effective_target,
            select=select,
            exclude=exclude,
            full_refresh=full_refresh,
            defer=defer,
            save_state=save_state,
            state_dir=state_dir,
            vars=vars,
            project_dir=project_dir,
            indirect_selection=indirect_selection or env_cfg.get("indirect_selection"),
        )
    except SystemExit:
        # _dbt_run always leaves this way, with dbt's return code. The b2b target
        # reads default_catalog, not the raw schema counted here.
        if effective_target == _LOCAL_DBT_TARGET:
            try:
                _report_local_branches(_find_dbt_dir(project_dir), started)
            except Exception as exc:  # noqa: BLE001
                # The report describes a build that is already over. Raising here
                # would replace dbt's exit code with a traceback's.
                err_console.print(f"[yellow]Branch report skipped:[/] {exc!r}")
        raise


# The developer lake target of each environment, the one whose copies cleanup drops.
_DEV_LAKE_TARGETS: dict[str, tuple[str, _LakeTarget]] = {
    lake.env: (name, lake) for name, lake in _LAKE_TARGETS.items() if lake.oidc
}


def _developer_schemas(
    schemas: list[str], lake: _LakeTarget, prefix: str, layers: set[str]
) -> tuple[list[str], list[str]]:
    """Split the *schemas* under ``<base>_<prefix>`` into the copy and the rest.

    The copy is the profile schema ``<base>_<prefix>`` and its
    ``<base>_<prefix>_<layer>`` schemas, and nothing else, so the name typed to
    confirm a drop covers every schema dropped. Any other ``<base>_<prefix>_*``
    schema (a labelled copy, or another suffix that starts with *prefix*) comes
    back second, to be named in its own run.

    :returns: the copy's schemas, then the other schemas sharing its prefix.
    :rtype: tuple[list[str], list[str]]
    """
    copy = f"{lake.schema}_{prefix}"
    canonical = {lake.schema} | {f"{lake.schema}_{layer}" for layer in layers | {"raw"}}
    members = ({copy} | {f"{copy}_{layer}" for layer in layers}) - canonical
    under = sorted(schema for schema in schemas if schema.startswith(f"{copy}_"))
    return sorted(schema for schema in schemas if schema in members), [s for s in under if s not in members]


def _refuse_cleanup_prefix(lake: _LakeTarget, prefix: str, layers: set[str]) -> None:
    """Exit when *prefix* could match schemas that are not a developer copy.

    :raises SystemExit: when *prefix* is shorter than two characters, is not a
        name Glue accepts, is or starts with a layer name
        (``ol_warehouse_qa_staging`` is the canonical staging schema), or ends
        with one (``alice_staging``, the prefix ``--label staging`` makes, is
        the staging schema of Alice's unlabelled copy).
    """
    valid = _GLUE_DATABASE_NAME.fullmatch(f"{lake.schema}_{prefix}") and not prefix.startswith("_")
    if len(prefix) < 2 or prefix.endswith("_") or not valid:  # noqa: PLR2004
        err_console.print(f"[red]{prefix!r} is not a schema suffix:[/] 2+ lowercase letters, digits and underscores.")
        sys.exit(1)
    protected = layers | {"raw"}
    if any(prefix == layer or prefix.startswith(f"{layer}_") for layer in protected):
        err_console.print(f"[red]{prefix!r} starts with a layer name,[/] so it would match canonical schemas.")
        sys.exit(1)
    if layer := next((layer for layer in protected if prefix.endswith(f"_{layer}")), None):
        owner = f"{lake.schema}_{prefix.removesuffix(f'_{layer}')}"
        err_console.print(
            f"[red]{lake.schema}_{prefix} is the {layer} schema of the copy {owner},[/] not a copy of its own. "
            "Pick a --label or --suffix that does not end with a layer name."
        )
        sys.exit(1)


@starrocks_app.command
def cleanup(  # noqa: C901, PLR0912, PLR0913, PLR0915
    *,
    env: Annotated[
        Literal["qa", "production"],
        Parameter(name=["--env", "-e"], help="Environment whose lake holds the copy."),
    ] = "qa",
    label: Annotated[
        str | None,
        Parameter(
            help="Drop the copy built with this schema_label (default: the unlabelled copy).",
            show_default=False,
        ),
    ] = None,
    suffix: Annotated[
        str | None,
        Parameter(
            help="Drop the schemas of this suffix instead of your own, e.g. a legacy dev_qa/dev_production "
            "schema_suffix that differs from your Keycloak username.",
            show_default=False,
        ),
    ] = None,
    port_forward: Annotated[
        bool,
        Parameter(name="--port-forward", help="Tunnel the FE's MySQL port with kubectl port-forward."),
    ] = True,
    local_port: Annotated[
        int | None,
        Parameter(
            name="--local-port",
            help="Local end of the port-forward (see `ol-dbt starrocks --help`).",
            show_default=False,
        ),
    ] = None,
    execute: Annotated[
        bool,
        Parameter(
            help="Drop the tables and schemas, and with --vault-admin revoke the grants (default: list them only)."
        ),
    ] = False,
    yes: Annotated[bool, Parameter(help="Skip the typed confirmation (not with --suffix).")] = False,
    vault_admin: Annotated[
        bool,
        Parameter(
            name="--vault-admin",
            help="Also find and revoke the grants that name the copy, with an admin login from Vault "
            "(Vault OIDC role admin). Your own login can't read or revoke grants.",
        ),
    ] = False,
) -> None:
    """Drop your developer copy of a lake: the ``starrocks_dev_<env>`` schemas named after you.

    ``<name>`` is ``STARROCKS_DEV_NAME``, the local part of your Keycloak
    username that ``bin/starrocks-auth`` exports. Lists
    ``ol_data_lake_<env>.ol_warehouse_<env>_<name>`` and its
    ``..._<name>_<layer>`` schemas, with their tables, and names the other
    ``..._<name>_*`` schemas (labelled copies) it leaves alone. With
    ``--execute`` it drops each table with FORCE, which deletes its data files
    as well as its Glue entry, then the emptied schemas. The schemas the legacy
    Trino ``dev_qa`` / ``dev_production`` targets made live in the same Glue
    databases, so ``--suffix <schema_suffix>`` clears those too. StarRocks
    lists only the Iceberg tables of a Glue database, so a schema that also
    holds a Trino view fails to drop; it is reported and left in place.

    StarRocks keeps a table's grants on an Iceberg catalog after DROP TABLE,
    still naming the table. Only a login with
    GRANT on SYSTEM can read or revoke them, which a developer's own login
    lacks, so ``--vault-admin`` fetches an admin credential from Vault and
    revokes every grant naming one of the copy's schemas, including the grants
    of a copy already dropped. Without it, cleanup prints the command an admin
    runs to finish.

    Runs as you, under ``bin/starrocks-auth``::

        bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa
        bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa --execute --vault-admin
    """
    target, lake = _DEV_LAKE_TARGETS[env]
    _require_live_id_token(target, env)
    # No --project-dir: the layer names are what keeps the canonical schemas out
    # of the match, so they come from this repo's project and nowhere else.
    layers = _layer_schemas(_find_dbt_dir(None))
    if suffix is not None and label is not None:
        err_console.print("[red]--suffix names the whole suffix;[/] --label only applies to your own copies.")
        sys.exit(1)
    if suffix is not None and yes:
        err_console.print("[red]--suffix needs the typed confirmation;[/] drop --yes.")
        sys.exit(1)
    if label == "":
        err_console.print("[red]--label is empty.[/]")
        sys.exit(1)
    prefix = suffix if suffix is not None else os.environ["STARROCKS_DEV_NAME"] + (f"_{label}" if label else "")
    _refuse_cleanup_prefix(lake, prefix, layers)

    env_cfg = _ENVS[env]
    admin_login = (
        fetch_vault_db_credentials(env_cfg["vault_addr"], env_cfg["vault_mount"], env, "admin", "admin")
        if vault_admin
        else None
    )
    host = "127.0.0.1" if port_forward else env_cfg["host"]
    port = _start_port_forward(env_cfg, local_port) if port_forward else _STARROCKS_PORT
    console.print(
        f"[bold]ol-dbt starrocks cleanup[/] — {lake.catalog}.{lake.schema}_{prefix}[_*] as "
        f"[cyan]{os.environ['STARROCKS_USER']}[/]"
        + (f", grants as [cyan]{admin_login[0]}[/]" if admin_login else "")
        + f", mode: [cyan]{'EXECUTE' if execute else 'LIST'}[/]"
    )
    connection = _lake_connection(lake, host, port)
    admin = None
    try:
        if admin_login is not None:
            import mysql.connector  # noqa: PLC0415

            admin = mysql.connector.connect(
                host=host, port=port, autocommit=True, user=admin_login[0], password=admin_login[1]
            )
        cursor = connection.cursor()
        tables = list_copy(cursor, lake, prefix, layers)
        revokes = list_copy_grants(admin.cursor(), lake, prefix, layers) if admin is not None else []
        if not tables and not revokes:
            if admin is None:
                _print_grants_left(env, prefix)
            return
        if not execute:
            console.print("Nothing dropped or revoked. Pass --execute to do it.")
            if admin is None:
                _print_grants_left(env, prefix)
            return
        if not yes:
            answer = input(f"Type {lake.schema}_{prefix} to drop these schemas and their data and revoke the grants: ")
            if answer.strip() != f"{lake.schema}_{prefix}":
                console.print("Aborted; nothing dropped.")
                sys.exit(1)
        dropped = drop_copy(cursor, lake, tables)
        revoked = True
        if admin is not None:
            if not dropped:
                # What failed to drop keeps its grants, so its readers keep access until a
                # rerun drops it. The rest go: a schema still holding a Trino view fails to
                # drop on every run, and its tables' grants would otherwise never be revoked.
                left = _objects_left(cursor, lake, tables)
                revokes = [revoke for revoke in revokes if _granted_object(revoke) not in left]
            revoked = revoke_grants(admin.cursor(), revokes)
            # Read back, so a grant the REVOKEs missed fails the run rather than passing unseen.
            if dropped:
                revoked = revoked and not list_copy_grants(admin.cursor(), lake, prefix, layers)
        if admin is None:
            _print_grants_left(env, prefix)
        if not (dropped and revoked):
            sys.exit(1)
    finally:
        connection.close()
        if admin is not None:
            admin.close()


def _objects_left(cursor: Any, lake: _LakeTarget, tables: dict[str, list[str]]) -> set[str]:  # noqa: ANN401
    """Return the schemas of *tables* still in *lake*, and their tables as ``schema.table``."""
    cursor.execute(f"SHOW DATABASES FROM `{lake.catalog}`")
    existing = {str(name) for (name,) in cursor.fetchall()}
    left: set[str] = set()
    for schema in tables:
        if schema in existing:
            left.add(schema)
            cursor.execute(f"SHOW TABLES FROM {qualified_name(lake.catalog, schema)}")
            left |= {f"{schema}.{name}" for (name,) in cursor.fetchall()}
    return left


def _granted_object(revoke: str) -> str:
    """Return the object a REVOKE from :func:`list_copy_grants` names: ``schema.table``, or a schema."""
    return revoke.rsplit(" FROM ROLE ", 1)[0].rsplit(" ", 1)[-1].replace("`", "")


def _print_grants_left(env: str, prefix: str) -> None:
    console.print(
        "Grants naming this copy's tables outlive the drop. Your login can't read or revoke them, "
        "so rerun with --vault-admin (Vault's admin "
        "OIDC role), or ask an admin to run "
        f"`ol-dbt starrocks cleanup --env {env} --suffix {prefix} --vault-admin --execute`.",
        markup=False,
        highlight=False,
    )


def list_copy(cursor: Any, lake: _LakeTarget, prefix: str, layers: set[str]) -> dict[str, list[str]]:  # noqa: ANN401
    """Print and return the schemas of the copy ``<base>_<prefix>`` in *lake*, with their tables.

    The other ``<base>_<prefix>_*`` schemas are named as left alone (see
    :func:`_developer_schemas`).

    :returns: each of the copy's schemas, to the Iceberg tables in it; empty
        when no schema matches.
    :rtype: dict[str, list[str]]
    """
    cursor.execute(f"SHOW DATABASES FROM `{lake.catalog}`")
    schemas, others = _developer_schemas([str(name) for (name,) in cursor.fetchall()], lake, prefix, layers)
    if others:
        console.print(
            f"Left alone (other copies; name one with --label or --suffix): {', '.join(others)}",
            markup=False,
            highlight=False,
        )
    if not schemas:
        console.print(f"No schemas match {lake.schema}_{prefix} in {lake.catalog}.")
        return {}
    tables: dict[str, list[str]] = {}
    for schema in schemas:
        cursor.execute(f"SHOW TABLES FROM {qualified_name(lake.catalog, schema)}")
        tables[schema] = sorted(str(name) for (name,) in cursor.fetchall())
        console.print(f"  {schema}: {len(tables[schema])} table(s)")
    total = sum(len(names) for names in tables.values())
    console.print(f"{len(schemas)} schema(s), {total} Iceberg table(s).")
    return tables


def drop_copy(cursor: Any, lake: _LakeTarget, tables: dict[str, list[str]]) -> bool:  # noqa: ANN401
    """Drop each table in *tables* with FORCE, then each schema left empty, and print what failed.

    :param tables: what :func:`list_copy` returned
    :returns: whether everything was dropped
    :rtype: bool
    """
    from mysql.connector import errors  # noqa: PLC0415

    failed: list[str] = []
    for schema, names in tables.items():
        left = False
        for table in names:
            try:
                cursor.execute(f"DROP TABLE IF EXISTS {qualified_name(lake.catalog, schema, table)} FORCE")
            except errors.Error as exc:
                left = True
                failed.append(f"{schema}.{table}: {exc}")
        if left:
            continue
        try:
            cursor.execute(f"DROP DATABASE IF EXISTS {qualified_name(lake.catalog, schema)}")
            console.print(f"  dropped {schema}")
        except errors.Error as exc:
            failed.append(f"{schema}: {exc}")
    if failed:
        err_console.print(f"[red]{len(failed)} object(s) not dropped:[/]")
        for line in failed:
            err_console.print(f"  {line}", markup=False, highlight=False)
    return not failed


# A row of SHOW GRANTS FOR ROLE, e.g. GRANT SELECT ON TABLE db.t TO ROLE 'r'.
# The object's name is the last word of `grant`.
_GRANT_STATEMENT = re.compile(r"GRANT (?P<grant>.+) TO ROLE (?P<role>'[^']+')(?: WITH GRANT OPTION)?")
_IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")


def list_copy_grants(cursor: Any, lake: _LakeTarget, prefix: str, layers: set[str]) -> list[str]:  # noqa: ANN401
    """Print and return a REVOKE for each grant that names a schema of the copy ``<base>_<prefix>``.

    Read from every role's SHOW GRANTS rather than from the copy's tables, since
    a dropped table's grants stay behind: a copy dropped earlier still has its
    grants found.

    A row in *lake*'s catalog that names one of the copy's schemas anywhere in
    its statement but doesn't parse to a REVOKE on that schema (output in an
    unexpected form, e.g. a three-part name) exits cleanup, since a grant it
    can't revoke would otherwise be left unreported.

    :param cursor: a cursor of a login with GRANT on SYSTEM
    :returns: the REVOKE statements, to run in *lake*'s catalog
    :rtype: list[str]
    :raises SystemExit: when a row naming the copy doesn't parse to a REVOKE on it
    """
    cursor.execute(f"SET CATALOG `{lake.catalog}`")
    cursor.execute("SHOW ROLES")
    roles = [str(row[0]) for row in cursor.fetchall()]
    revokes: list[str] = []
    unparsed: list[str] = []
    for role in roles:
        cursor.execute(f"SHOW GRANTS FOR ROLE `{role}`")
        for _, catalog, statement in cursor.fetchall():
            if catalog != lake.catalog:
                continue
            # Whole names only, so a grant on alice_zendesk doesn't count as alice's.
            names = _IDENTIFIER.findall(str(statement))
            if not _developer_schemas(names, lake, prefix, layers)[0]:
                continue
            match = _GRANT_STATEMENT.fullmatch(str(statement))
            schema = match["grant"].rsplit(" ", 1)[-1].replace("`", "").split(".")[0] if match else ""
            if match and _developer_schemas([schema], lake, prefix, layers)[0]:
                revokes.append(f"REVOKE {match['grant']} FROM ROLE {match['role']}")
            else:
                unparsed.append(str(statement))
    if unparsed:
        err_console.print(f"[red]{len(unparsed)} grant(s) name the copy in a form cleanup can't revoke:[/]")
        for statement in unparsed:
            err_console.print(f"  {statement}", markup=False, highlight=False)
        sys.exit(1)
    console.print(f"{len(revokes)} grant(s) naming the copy.")
    for revoke in revokes:
        console.print(f"  {revoke}", markup=False, highlight=False)
    return revokes


def revoke_grants(cursor: Any, revokes: list[str]) -> bool:  # noqa: ANN401
    """Run each REVOKE in *revokes*, and print what failed.

    A grant revoked since it was listed is not a failure: StarRocks rejects
    the REVOKE of a grant that doesn't exist.

    :returns: whether every grant is gone
    :rtype: bool
    """
    from mysql.connector import errors  # noqa: PLC0415

    failed: list[str] = []
    for revoke in revokes:
        try:
            cursor.execute(revoke)
        except errors.Error as exc:
            if "There is no such grant defined" not in str(exc):
                failed.append(f"{revoke}: {exc}")
    if failed:
        err_console.print(f"[red]{len(failed)} grant(s) not revoked:[/]")
        for line in failed:
            err_console.print(f"  {line}", markup=False, highlight=False)
    else:
        console.print(f"  revoked {len(revokes)} grant(s)")
    return not failed


# A grant on an object inside a database: ON TABLE db.t, ON DATABASE db,
# ON ALL TABLES IN DATABASE db. SHOW GRANTS reports every other object type
# under default_catalog, so these are the only forms a lake catalog's rows take.
_DATABASE_GRANT = re.compile(
    r"GRANT .+? ON (?P<kind>TABLE|DATABASE|ALL TABLES IN DATABASE) (?P<name>\S+) TO ROLE '[^']+'"
    r"(?: WITH GRANT OPTION)?"
)
# A grant that names no database, so no DROP can leave it behind.
_DATABASE_FREE_GRANT = re.compile(
    r"GRANT .+ ON (?:CATALOG \S+|SYSTEM|ALL DATABASES|ALL [A-Z ]+ IN ALL DATABASES) TO ROLE '[^']+'"
    r"(?: WITH GRANT OPTION)?"
)


def list_orphan_grants(cursor: Any, catalog: str, tables_from: str | None = None) -> list[str]:  # noqa: ANN401
    """Print and return each role's grant on *catalog* that names a table or database it lacks.

    A row on *catalog* that is neither a grant inside a database nor one that
    names no database exits the command, since its object can't be checked.

    :param cursor: a cursor of a login with GRANT on SYSTEM
    :param catalog: the Iceberg catalog whose grants to check
    :param tables_from: a catalog over the same lake to list databases and
        tables from, when the login can't list *catalog* itself (defaults to
        *catalog*)
    :returns: the GRANT statements, as SHOW GRANTS prints them
    :rtype: list[str]
    :raises SystemExit: when a row doesn't parse
    """
    listed = tables_from or catalog
    cursor.execute(f"SET CATALOG `{listed}`")
    cursor.execute("SHOW ROLES")
    roles = [str(row[0]) for row in cursor.fetchall()]
    rows: list[str] = []
    for role in roles:
        cursor.execute(f"SHOW GRANTS FOR ROLE `{role}`")
        rows += [str(statement) for _, grant_catalog, statement in cursor.fetchall() if grant_catalog == catalog]
    # External catalog names match case-insensitively in grants.
    cursor.execute(f"SHOW DATABASES FROM `{listed}`")
    databases = {str(name).lower() for (name,) in cursor.fetchall()}
    tables: dict[str, set[str]] = {}

    def exists(database: str, table: str | None) -> bool:
        if database not in databases:
            return False
        if table is None:
            return True
        if database not in tables:
            cursor.execute(f"SHOW TABLES FROM {qualified_name(listed, database)}")
            tables[database] = {str(name).lower() for (name,) in cursor.fetchall()}
        return table in tables[database]

    orphans: list[str] = []
    unparsed: list[str] = []
    for statement in rows:
        if _DATABASE_FREE_GRANT.fullmatch(statement):
            continue
        match = _DATABASE_GRANT.fullmatch(statement)
        parts = match["name"].replace("`", "").lower().split(".") if match else []
        in_database = match is not None and "DATABASE" in match["kind"]
        if not (match and len(parts) == (1 if in_database else 2) and all(map(_IDENTIFIER.fullmatch, parts))):
            unparsed.append(statement)
        elif not exists(parts[0], None if in_database else parts[1]):
            orphans.append(statement)
    if unparsed:
        err_console.print(f"[red]{len(unparsed)} grant(s) in a form orphan-grants can't check:[/]")
        for line in unparsed:
            err_console.print(f"  {line}", markup=False, highlight=False)
        sys.exit(1)
    console.print(f"{len(orphans)} of the {len(rows)} grant(s) on {catalog} name a table or database it lacks.")
    for statement in orphans:
        console.print(f"  {statement}", markup=False, highlight=False)
    return orphans


@starrocks_app.command(name="orphan-grants")
def orphan_grants(
    *,
    env: Annotated[
        Literal["qa", "production", "ci"],
        Parameter(name=["--env", "-e"], help="Environment whose cluster to check."),
    ] = "qa",
    port_forward: Annotated[
        bool | None,
        Parameter(
            name="--port-forward",
            help="Tunnel the FE's MySQL port with kubectl port-forward (default: true; false for ci).",
        ),
    ] = None,
    local_port: Annotated[
        int | None,
        Parameter(
            name="--local-port",
            help="Local end of the port-forward (see `ol-dbt starrocks --help`).",
            show_default=False,
        ),
    ] = None,
) -> None:
    """List the grants on the lake catalogs that name a table or database the lake lacks.

    StarRocks keeps a table's grants on an Iceberg catalog after DROP TABLE.
    ``cleanup --vault-admin`` revokes a developer copy's; this finds the rest,
    e.g. the grants of a model deleted from the dbt project, left on its
    canonical ``ol_warehouse_<env>_<layer>`` table. Reading grants takes GRANT
    on SYSTEM, so it logs in with an admin credential from Vault (Vault OIDC
    role ``admin``, or ``VAULT_AWS_AUTH_ROLE`` in a job with no browser).

    It only reports. Not every grant it lists is stale: ol-infrastructure grants
    each layer database and the tables in ``GOVERNANCE_TABLE_ACCESS`` before
    they exist, and a table this environment hasn't built yet, or that a build
    is replacing, is absent too. A grant ol-infrastructure made is revoked by
    moving its table to ``RETIRED_TABLE_ACCESS`` there; a REVOKE by hand lasts
    only until that grant SQL next changes.

    Both catalogs over the lake are checked: the Glue one dbt builds in
    (``ol_data_lake_<env>``) and the Gravitino one (``ol_governed_lake_<env>``),
    where dbt applies the per-model grants. The Gravitino catalog lists
    databases with the caller's own Gravitino token, which the Vault login has
    none of, so its grants are checked against the Glue catalog's tables, which
    are the same Iceberg tables.

    ::

        ol-dbt starrocks orphan-grants --env qa
    """
    import mysql.connector  # noqa: PLC0415

    env_cfg = _ENVS[env]
    if port_forward is None:
        port_forward = env_cfg.get("port_forward", True)
    catalog = next(lake.catalog for lake in _LAKE_TARGETS.values() if lake.env == env)
    user, password = fetch_vault_db_credentials(env_cfg["vault_addr"], env_cfg["vault_mount"], env, "admin", "admin")
    host = "127.0.0.1" if port_forward else env_cfg["host"]
    port = _start_port_forward(env_cfg, local_port) if port_forward else _STARROCKS_PORT
    # ol-infrastructure substructure/starrocks gravitino_catalog.catalog_name.
    governed = catalog.replace("ol_data_lake_", "ol_governed_lake_", 1)
    console.print(f"[bold]ol-dbt starrocks orphan-grants[/] — {catalog}, {governed} as [cyan]{user}[/]")
    connection = mysql.connector.connect(host=host, port=port, autocommit=True, user=user, password=password)
    try:
        cursor = connection.cursor()
        list_orphan_grants(cursor, catalog)
        list_orphan_grants(cursor, governed, tables_from=catalog)
    finally:
        connection.close()


# How StarRocks 4.1 reports a DESCRIBE of a table, or a database, the catalog lacks
# ("table : <t> not exists.", "Database[<db>] does not exist.").
_MISSING_RELATION = re.compile(r"table : \S+ not exists|Database\[\S+\] does not exist", re.IGNORECASE)


@starrocks_app.command(name="parallel-diff")
def parallel_diff(  # noqa: PLR0913
    *,
    output_dir: Annotated[
        Path,
        Parameter(name="--output-dir", help="Where each model's JSON result and report.md go."),
    ] = Path("parallel-diff"),
    layer: Annotated[
        tuple[str, ...],
        Parameter(name="--layer", help="Only models in these layers (repeatable). Default: every layer."),
    ] = (),
    select: Annotated[
        tuple[str, ...],
        Parameter(name="--select", help="Only these models, by table name (repeatable)."),
    ] = (),
    manifest_path: Annotated[
        Path | None,
        Parameter(
            name="--manifest",
            help="manifest.json to read models and keys from (default: src/ol_dbt/target). Any target's "
            "parse works: models tagged starrocks, which only a StarRocks build has, are left out.",
        ),
    ] = None,
    copy_prefix: Annotated[
        str,
        Parameter(
            name="--copy-prefix",
            help="Schema prefix of the copy to compare with canonical, e.g. a developer copy's "
            "ol_warehouse_production_<name>[_<label>] (default: the parallel run's).",
        ),
    ] = "ol_warehouse_production_starrocks",
    force: Annotated[
        bool,
        Parameter(
            name="--force",
            help="Compare models that already have a result in --output-dir again. "
            "Without it, only models whose last comparison errored are compared again.",
        ),
    ] = False,
    port_forward: Annotated[
        bool,
        Parameter(
            name="--port-forward",
            help="Tunnel the FE's MySQL port with kubectl port-forward (false in the cluster).",
        ),
    ] = True,
    query_timeout_seconds: Annotated[
        int,
        Parameter(name="--query-timeout", help="StarRocks query_timeout for each comparison, in seconds."),
    ] = 3600,
    local_port: Annotated[
        int | None,
        Parameter(
            name="--local-port",
            help="Local end of the port-forward (see `ol-dbt starrocks --help`).",
            show_default=False,
        ),
    ] = None,
) -> None:
    """Compare the parallel run's StarRocks-built tables with the Trino-built ones.

    For each table and incremental model in the manifest, reads
    ``ol_warehouse_production_<layer>.<model>`` (Trino) and
    ``ol_warehouse_production_starrocks_<layer>.<model>`` (the parallel build)
    on production StarRocks and records column and type differences, row
    counts and a fingerprint of each side, and, where the fingerprints differ
    and the model has a key, the rows per column whose values differ. See
    ``ol_dbt_cli.lib.parallel_diff`` for how values are compared.

    Each result is written to ``<output-dir>/<layer>/<model>.json`` as soon as
    it is done, and a rerun skips the models that have one for the same
    ``--copy-prefix``, unless it errored, so a lost connection costs only the
    model in flight. ``report.md`` is rewritten from every result for that
    prefix at the end, also when the run stops early. Logs in with a Vault admin credential, so the
    comparisons run in the batch resource group.

    ::

        ol-dbt starrocks parallel-diff --layer dimensional --layer mart
    """
    import mysql.connector  # noqa: PLC0415

    from ol_dbt_cli.lib.parallel_diff import compare_model, model_specs, render_report  # noqa: PLC0415

    dbt_dir = _find_dbt_dir(None)
    manifest_file = manifest_path or dbt_dir / "target" / "manifest.json"
    if not manifest_file.exists():
        console.print(f"[red]No manifest at {manifest_file}.[/] Run `dbt parse` in {dbt_dir} first.")
        sys.exit(1)
    if not _GLUE_DATABASE_NAME.fullmatch(copy_prefix) or not copy_prefix.startswith("ol_warehouse_production_"):
        console.print(f"[red]--copy-prefix {copy_prefix!r} is not an ol_warehouse_production_* schema prefix.[/]")
        sys.exit(1)
    specs = model_specs(json.loads(manifest_file.read_text()), layer or None, copy_prefix)
    if select:
        if unknown := sorted(set(select) - {s.table for s in specs}):
            console.print(f"[red]No table or incremental model named {', '.join(unknown)}[/] in {manifest_file}.")
            sys.exit(1)
        specs = [s for s in specs if s.table in select]
    env_cfg = _ENVS["production"]
    catalog = next(lake.catalog for lake in _LAKE_TARGETS.values() if lake.env == "production")

    def credentials() -> tuple[str, str]:
        return fetch_vault_db_credentials(env_cfg["vault_addr"], env_cfg["vault_mount"], "production", "admin", "admin")

    login = list(credentials())
    host = "127.0.0.1" if port_forward else env_cfg["host"]
    port = _start_port_forward(env_cfg, local_port) if port_forward else _STARROCKS_PORT
    console.print(f"[bold]ol-dbt starrocks parallel-diff[/] — {len(specs)} models as [cyan]{login[0]}[/]")

    def connect() -> Any:  # noqa: ANN401
        try:
            connection = mysql.connector.connect(
                host=host, port=port, autocommit=True, user=login[0], password=login[1]
            )
        except mysql.connector.Error:
            # The admin lease lasts a day, which a full run can outlast.
            login[:] = credentials()
            connection = mysql.connector.connect(
                host=host, port=port, autocommit=True, user=login[0], password=login[1]
            )
        cursor = connection.cursor()
        cursor.execute("set time_zone = 'UTC'")
        cursor.execute(f"set query_timeout = {int(query_timeout_seconds)}")
        return connection

    session = {"connection": connect()}

    def query(sql: str) -> list[dict[str, Any]]:
        cursor = session["connection"].cursor(dictionary=True)
        try:
            cursor.execute(sql)
        except mysql.connector.Error as exc:
            if sql.startswith("describe") and _MISSING_RELATION.search(str(exc)):
                raise LookupError(str(exc)) from exc
            raise
        return cast("list[dict[str, Any]]", cursor.fetchall())

    def read_result(path: Path) -> dict[str, Any] | None:
        try:
            return cast("dict[str, Any]", json.loads(path.read_text()))
        except (json.JSONDecodeError, UnicodeDecodeError):
            err_console.print(f"[yellow]Ignoring {path}: not a result file.[/]")
            return None

    def compared_already(result_file: Path) -> bool:
        if force or not result_file.exists():
            return False
        previous = read_result(result_file)
        if previous is None:
            return False
        return previous["status"] != "error" and previous.get("copy_prefix") == copy_prefix

    try:
        for index, spec in enumerate(specs, start=1):
            result_file = output_dir / spec.layer / f"{spec.table}.json"
            if compared_already(result_file):
                continue
            started = time.monotonic()
            try:
                result = compare_model(spec, query, catalog)
            except mysql.connector.Error as exc:
                result: dict[str, Any] = {
                    "unique_id": spec.unique_id,
                    "layer": spec.layer,
                    "table": spec.table,
                    "copy_prefix": copy_prefix,
                    "status": "error",
                    "error": str(exc),
                }
                if not session["connection"].is_connected():
                    session["connection"] = connect()
            result["seconds"] = round(time.monotonic() - started, 1)
            result_file.parent.mkdir(parents=True, exist_ok=True)
            # Written whole, then moved into place, so an interrupted run never
            # leaves a truncated result for the next run or the report to read.
            partial = result_file.with_suffix(".json.partial")
            partial.write_text(json.dumps(result, indent=2) + "\n")
            partial.replace(result_file)
            console.print(
                f"[{index}/{len(specs)}] {spec.layer}.{spec.table}: {result['status']} ({result['seconds']}s)"
            )
    finally:
        session["connection"].close()
        results = [
            r
            for r in (read_result(p) for p in sorted(output_dir.glob("*/*.json")))
            if r and r.get("copy_prefix") == copy_prefix
        ]
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "report.md").write_text(render_report(results))
        console.print(f"Report: {output_dir / 'report.md'} ({len(results)} models)")
