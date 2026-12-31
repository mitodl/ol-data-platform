"""Per-environment dbt wiring: which target to write, which data lake to read.

Lives in ``lakehouse.lib`` (rather than beside the assets that use it) so it
can be unit-tested without a parsed dbt manifest on disk -- importing
``assets.lakehouse.dbt`` evaluates a ``@dbt_assets`` decorator, which needs
one. Same reason ``lakehouse.lib.starrocks_dbt`` exists.

Three independent axes, and conflating the first two is what RFC 12711 step 1
exists to undo:

* **target** -- which cluster to connect to, and which warehouse to WRITE.
* **data lake env** -- which ``ol_data_lake_<env>`` catalog to READ.
* **automation** -- whether the dbt asset graph materializes itself here.

They diverge for ``ci``: its StarRocks target is ``starrocks_production``, but
it reads the CI lake. The b2b sources used to infer the lake from
``'qa' in target.name``, which conflated the two.

Every environment appears in every map. There is deliberately no fallback --
``qa`` used to be absent from the Trino map and fell through to ``production``,
so the QA code location wrote the production warehouse while the StarRocks
project next to it targeted QA. The two disagreed for months because neither
had to say what it meant.

``dev``
-------
``dev`` is the local environment for StarRocks: the k3d cluster from
ol-infrastructure's local-dev stack (``data-platform`` in ``enabled_apps``),
with its own object store and Iceberg catalog, and a root login that needs no
Vault credentials. A developer who wants the QA cluster runs with
``DAGSTER_ENVIRONMENT=qa``, as docker-compose.yaml does for this code location.
The b2b project then works through a port-forward, but the main project's qa
target is starrocks_qa_lake, which writes the canonical QA warehouse through
STARROCKS_HOST_MAP's in-cluster FE name, so dbt assets don't build from a
laptop in qa. The Trino map has not followed: ``dev`` there is still the
production Galaxy cluster.

Adding an environment
---------------------
A genuinely new ``DAGSTER_ENV`` value needs an entry in every map below, and
until it has one ``resolve_for_environment`` raises on it, which is the point:
the failure is a missing declaration, not a silently inherited warehouse.
Automation is the exception to that rule and deliberately so: a new environment
is simply absent from ``DBT_AUTOMATION_ENVIRONMENTS`` and therefore does not
materialize dbt models unattended. Deciding it should is a separate, later act.
"""

import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal, cast, get_args

import yaml
from ol_orchestrate.lib.constants import DAGSTER_ENV, VALID_DAGSTER_ENVS

# The main (layered warehouse) project's target. "dev" and "production" are
# Trino until the production cutover (ol-infrastructure ADR 0012).
#
# "qa" is StarRocks, ahead of production, so the QA builds find the StarRocks
# porting bugs before production does: starrocks_qa_lake writes the canonical
# ol_warehouse_qa_<layer> schemas in ol_data_lake_qa, through the QA cluster's
# in-cluster FE with a Vault login per invocation (see dbt_credentials in
# assets/lakehouse/dbt.py). Nothing builds QA on Trino any more, so the two
# engines never write the same QA tables. The asset graph reads the manifest
# the image bakes for this target (BAKED_MANIFEST_TARGET_PATHS).
#
# "ci" is the StarRocks output that writes CI's own lake,
# ol_data_lake_ci, as ol_warehouse_ci_<layer> (ol-infrastructure#6533), and the
# `ci` lake target in ol_dbt_cli/commands/starrocks.py. Nothing runs this
# project under DAGSTER_ENVIRONMENT=ci yet. A target whose profile type is
# starrocks gets Vault credentials for each dbt invocation (see
# dbt_target_type), but ol_warehouse_ci does not exist in Glue yet.
# `ol-dbt starrocks` creates it with a location; dbt run from here would create
# it bare (see the profile's comment), and seeds would then fail.
DBT_TARGET_MAP: Mapping[str, str] = {
    "dev": "dev_production",
    "ci": "ci",
    "qa": "starrocks_qa_lake",
    "production": "production",
}

# StarRocks. These name a CLUSTER and its auth, not a data lake. Which catalog
# each then reads is DATA_LAKE_ENV_MAP's job, not this map's.
#
# `dev` is the local cluster, and the one entry that differs from `dbt_target`
# in ol_dbt_cli/commands/starrocks.py's _ENVS. The project this map serves
# builds only tag:starrocks, the materialized views StarRocks keeps in
# default_catalog, so it takes the local profile that writes there. The CLI's
# `--env dev` defaults to starrocks_local, which writes the layered warehouse
# into the Iceberg catalog, and accepts this one through --target.
STARROCKS_LOCAL_TARGET = "starrocks_local_b2b"

# Every profile that logs in to the local cluster as a passwordless root. Same
# set as _LOCAL_DBT_TARGETS in the CLI.
STARROCKS_LOCAL_TARGETS: frozenset[str] = frozenset(
    {"starrocks_local", STARROCKS_LOCAL_TARGET}
)

# The FE each environment's `starrocks` resource connects to, and so the host
# exported to every StarRocks dbt invocation. Dagster runs in the same EKS
# cluster as that environment's StarRocks (data-ci, data-qa, data-production),
# so each reaches its FE through the in-cluster service; from a QA pod the
# external name lakehouse.qa.starrocks.ol.mit.edu times out. ci's own cluster
# serves both the `ci` lake target and the b2b views, which read
# ol_data_lake_ci, and its Vault (vault-ci) issues logins for it and not for
# QA's FE. dev is the local-dev cluster, which Tilt forwards
# to this port on the host.
STARROCKS_IN_CLUSTER_FE = "lakehouse-starrocks-fe-service.starrocks.svc.cluster.local"

STARROCKS_HOST_MAP: Mapping[str, str] = {
    "dev": "127.0.0.1",
    "ci": STARROCKS_IN_CLUSTER_FE,
    "qa": STARROCKS_IN_CLUSTER_FE,
    "production": STARROCKS_IN_CLUSTER_FE,
}

STARROCKS_DBT_TARGET_MAP: Mapping[str, str] = {
    "dev": STARROCKS_LOCAL_TARGET,
    # ci connects directly to its own FE service (no port-forward), same
    # connection shape as production -- matches _ENVS["ci"]["dbt_target"].
    "ci": "starrocks_production",
    "qa": "starrocks_qa_vault",
    "production": "starrocks_production",
}

# Whether this environment automates the dbt chain at all: whether dbt and
# Superset assets carry an AutomationCondition, and whether
# ``dbt_automation_sensor`` starts running.
#
# Until RFC 12711 step 1, DBT_TARGET_MAP had no ``qa`` entry and fell through to
# production, so anything running dbt from the QA code location hit the
# PRODUCTION warehouse. Things did. All 18 run_results.json objects in
# s3://dagster-data-qa/openmetadata/dbt-artifacts/runs/ predate that fix and
# every one reads ``"target": "production"``: 13 ``docs generate`` runs between
# 2026-05-11 and 2026-07-01, then 5 ``build`` runs to 2026-08-11. The generates
# filed production's catalog under QA's artifacts prefix, which is where QA's
# OpenMetadata reads from -- so QA metadata described production.
#
# None of that was this sensor, and saying so matters. The timestamps fit
# neither its four-hour interval nor any cron (two on some days), and it is
# stopped in QA. What triggered them is in the Dagster run history, not in S3;
# ``dbt_docs_artifacts_job`` is the only thing here that runs ``docs generate``.
# So this map does not retroactively fix those runs -- it closes a path that
# happened never to be taken. Nothing in the repo said the sensor was allowed to
# run in QA; that it did not was luck, and luck is what a declaration replaces.
#
# The paths that WERE taken are still ungated -- see SCOPE below.
#
# ``default_status`` alone would not have prevented it. It only seeds the
# instance state on first deploy; once a sensor has been toggled in the UI, the
# instance wins forever. So the enforcing half of this declaration is the
# AutomationCondition: with automation off, the assets carry no condition and a
# sensor someone starts by hand evaluates to nothing.
#
# ``qa`` is absent because a QA dbt build is empty or partial until RFC 12711
# step 8 lands the QA app_postgres layer -- an automated partial build of a union
# model emits data that looks fine and silently drops rows. Adding it belongs to
# that step.
#
# WHY OPT-IN, when the maps above are exhaustive and raise on a missing
# environment: because the two axes fail in opposite directions. A missing entry
# in DBT_TARGET_MAP means "write whichever warehouse the default names" -- there
# is no safe answer, so it has to raise, and that fall-through is precisely how
# QA came to build production. A missing entry here means "do not run", which is
# both safe and what a new environment wants on its first day. Making someone
# type ``off`` to get the behaviour they would get anyway is ceremony, not a
# guard -- and they are already in this file, because the three maps above will
# raise until they add entries there.
#
# SCOPE, so the name is not read for more than it does: this covers the
# AutomationCondition path only. The cron ScheduleDefinitions in definitions.py
# are the other way this code location starts work unattended, and they are
# declared separately in ``lakehouse.lib.scheduled_automation`` -- each with its
# own environment set rather than one answer covering all of them, because they
# disagree with each other about QA
# (the ingestion family belongs there, the dbt and GitHub-writing ones do not).
# Read the two together for the whole answer to "what may run here on its own".
# Still open for RFC 12711 (https://github.com/mitodl/hq/discussions/12711):
# whether production's synthesized default_automation_condition_sensor over
# staging (see dbt_automation_sensor's target in definitions.py) should be closed
# by dropping staging's condition rather than only excluding it from the target.
DBT_AUTOMATION_ENVIRONMENTS: frozenset[str] = frozenset({"production"})

if not set(VALID_DAGSTER_ENVS) >= DBT_AUTOMATION_ENVIRONMENTS:
    # The one direction opt-in does fail badly: a typo reads as "off
    # everywhere", so production would quietly stop materializing and nothing
    # downstream would report it -- the assets would just stop carrying a
    # condition. Cheap to rule out here.
    msg = (
        f"DBT_AUTOMATION_ENVIRONMENTS names environments that do not exist: "
        f"{sorted(DBT_AUTOMATION_ENVIRONMENTS - set(VALID_DAGSTER_ENVS))}. "
        f"Known environments: {sorted(VALID_DAGSTER_ENVS)}."
    )
    raise ValueError(msg)

DBT_AUTOMATION_ENABLED = DAGSTER_ENV in DBT_AUTOMATION_ENVIRONMENTS

# Which lake each StarRocks environment READS. Mirrors the `data_lake_env`
# entries in _ENVS in ol_dbt_cli/commands/starrocks.py; keep the two in step.
#
# Matches trino_catalog_map in definitions.py for qa and production only. Trino
# `dev` still reads production through the production Galaxy cluster, but
# StarRocks `dev` is the local cluster, whose only lake catalog is
# ol_data_lake_local; syncing that entry back to trino_catalog_map["dev"]
# breaks every dev b2b build. Galaxy has no CI lake, so trino_catalog_map["ci"]
# names QA, but StarRocks `ci` reads its own: a CI build that read QA would
# test against data the QA environment is still changing.
DATA_LAKE_ENV_MAP: Mapping[str, str] = {
    "dev": "local",
    "ci": "ci",
    "qa": "qa",
    "production": "production",
}


def resolve_for_environment(
    value_map: Mapping[str, str], *, override_env_var: str, what: str
) -> str:
    """Resolve *what* for this environment from *value_map*.

    Single source of truth shared by a DbtProject (which parses the manifest,
    and therefore the Dagster asset graph) and the DbtCliResource that executes
    it, so the graph always matches what actually runs. *override_env_var*
    takes precedence over the mapping when set.

    Raises KeyError when the current environment is absent from *value_map*:
    a fallback here is what let ``qa`` silently inherit production.
    """
    if override := os.environ.get(override_env_var):
        return override
    try:
        return value_map[DAGSTER_ENV]
    except KeyError:
        msg = (
            f"No {what} declared for DAGSTER_ENVIRONMENT={DAGSTER_ENV!r} "
            f"(known: {sorted(value_map)}). Add an explicit entry -- a fallback "
            f"here would let a new environment inherit another one's warehouse."
        )
        raise KeyError(msg) from None


DBT_TARGET = resolve_for_environment(
    DBT_TARGET_MAP,
    override_env_var="DAGSTER_DBT_TARGET",
    what="dbt target",
)

# Where the image bakes the main project's manifest for each deployed target
# (dg_projects/lakehouse/Dockerfile). The asset graph comes from it, and so do
# dagster-dbt's per-event lookups during a build: each test or model the build
# reports is looked up by unique_id, and each row count queries the node's
# relation_name. A manifest parsed for another target breaks both. The QA
# build on starrocks_qa_lake against the Trino production manifest failed on
# a test whose id differs between adapters (a `quote: true` column's
# test hashes the quoted name, "key" vs `key`), and its row counts queried
# "ol_data_lake_production"."ol_warehouse_production_staging"... in Trino's
# quoting.
BAKED_MANIFEST_TARGET_PATHS: Mapping[str, str] = {
    "production": "target",
    "starrocks_qa_lake": "target/starrocks_qa_lake",
}


def dbt_manifest_target_path(target: str, dagster_env: str) -> str:
    """Return the target path holding the manifest parsed for *target*.

    dev parses its own manifest at load (prepare_if_dev), so it takes dbt's
    default path whatever the target.

    :raises KeyError: when a deployed environment's target has no baked
        manifest, rather than loading one parsed for some other target.
    """
    if dagster_env == "dev":
        return "target"
    try:
        return BAKED_MANIFEST_TARGET_PATHS[target]
    except KeyError:
        msg = (
            f"The image bakes no manifest for dbt target {target!r} "
            f"(DAGSTER_ENVIRONMENT={dagster_env!r}; baked: "
            f"{sorted(BAKED_MANIFEST_TARGET_PATHS)}). Add a parse step for it to "
            f"dg_projects/lakehouse/Dockerfile and an entry here."
        )
        raise KeyError(msg) from None


DBT_PROFILE_NAME = "open_learning"


VAULT_LOGIN_VARIABLE = "DBT_STARROCKS_USERNAME"


def dbt_target_reads_vault_login(profiles_path: Path, target: str) -> bool:
    """Return whether *target* logs in with the DBT_STARROCKS_* variables.

    Those are the profiles a Vault dynamic login has to be exported for. Trino
    profiles, the local profiles (a passwordless root) and starrocks_qa (an
    OIDC token file) don't read them, and exporting one would only overwrite
    the host they connect to. Read from the profile rather than declared in
    another map, so it cannot disagree with how dbt connects, including under
    a DAGSTER_DBT_TARGET override.

    :raises KeyError: when profiles.yml has no output named *target*.
    """
    profiles = yaml.safe_load(profiles_path.read_text())
    output = profiles[DBT_PROFILE_NAME]["outputs"][target]
    return output["type"] == "starrocks" and VAULT_LOGIN_VARIABLE in output["username"]


STARROCKS_DBT_TARGET = resolve_for_environment(
    STARROCKS_DBT_TARGET_MAP,
    override_env_var="DAGSTER_DBT_STARROCKS_TARGET",
    what="StarRocks dbt target",
)


def starrocks_is_local(target: str, dagster_env: str) -> bool:
    """Whether *target* is the local one, which logs in as a passwordless root.

    The StarRocks host follows the environment and the login follows the
    target, so the two have to agree. DAGSTER_DBT_STARROCKS_TARGET could
    otherwise send the root login to a deployed FE, or Vault credentials for
    the QA cluster to whatever is listening on the local port.

    ``dev`` takes STARROCKS_LOCAL_TARGET and nothing else. The other local
    profile, starrocks_local, is refused everywhere: it would build the views
    in the Iceberg catalog while the refresh asset and the drift check look for
    them in default_catalog.

    :raises ValueError: when ``dev`` is paired with any other target, or a
        deployed environment with a local one.
    """
    is_dev = dagster_env == "dev"
    allowed = (
        target == STARROCKS_LOCAL_TARGET
        if is_dev
        else target not in STARROCKS_LOCAL_TARGETS
    )
    if not allowed:
        msg = (
            f"StarRocks dbt target {target!r} cannot be used with "
            f"DAGSTER_ENVIRONMENT={dagster_env!r}: dev takes "
            f"{STARROCKS_LOCAL_TARGET} and nothing else, and no other "
            f"environment takes a local target "
            f"({', '.join(sorted(STARROCKS_LOCAL_TARGETS))}). For the QA cluster "
            f"set DAGSTER_ENVIRONMENT=qa."
        )
        raise ValueError(msg)
    return is_dev


STARROCKS_IS_LOCAL = starrocks_is_local(STARROCKS_DBT_TARGET, DAGSTER_ENV)

DATA_LAKE_ENV = resolve_for_environment(
    DATA_LAKE_ENV_MAP,
    override_env_var="DAGSTER_DBT_DATA_LAKE_ENV",
    what="data lake environment",
)

# The b2b views' `dimensional` sources each lake does not have, as
# `<source>.<table>`. The b2b job and the MV refresh leave out the views that
# read one, so the rest still build there; with the whole set, the base-table
# check would fail every run.
STARROCKS_ABSENT_SOURCES_MAP: Mapping[str, frozenset[str]] = {
    "local": frozenset(),
    "ci": frozenset(),
    "qa": frozenset(),
    "production": frozenset(),
}
try:
    STARROCKS_ABSENT_SOURCES = STARROCKS_ABSENT_SOURCES_MAP[DATA_LAKE_ENV]
except KeyError:
    msg = (
        f"No StarRocks absent sources declared for lake {DATA_LAKE_ENV!r} "
        f"(declared: {sorted(STARROCKS_ABSENT_SOURCES_MAP)}). Add an entry to "
        f"STARROCKS_ABSENT_SOURCES_MAP, empty if the lake has every source."
    )
    raise KeyError(msg) from None

# Which engine compacts and analyzes the dbt-built Iceberg tables in
# iceberg_dbt_layer_maintenance. qa runs it on StarRocks ahead of the cutover
# (ol-infrastructure ADR 0012), against the Glue tables StarRocks builds
# there, so the StarRocks path is proven before production needs it.
# The nightly schedule is production-only (lib/scheduled_automation.py), so in
# qa the asset runs when materialized by hand.
# Production flips at the cutover; DAGSTER_ICEBERG_MAINTENANCE_ENGINE
# overrides the entry in one deployment without a release.
#
# ci maintains its own lake (WAREHOUSE_ENV_BY_DAGSTER_ENV), which only the CI
# cluster's ol_data_lake_ci catalog reaches; Galaxy has no CI catalog.
#
# "starrocks" in dev reaches the local cluster, whose only lake catalog is
# ol_data_lake_local, while WAREHOUSE_ENV keeps dev on production schemas. The
# catalog the resource names then does not exist there, and the asset fails.
IcebergMaintenanceEngineName = Literal["trino", "starrocks"]

ICEBERG_MAINTENANCE_ENGINE_MAP: Mapping[str, IcebergMaintenanceEngineName] = {
    "dev": "trino",
    "ci": "starrocks",
    "qa": "starrocks",
    "production": "trino",
}


def iceberg_maintenance_engine(name: str) -> IcebergMaintenanceEngineName:
    """Return *name* as an engine name, or raise on one that names no engine.

    :raises ValueError: when *name* is not one of ``trino`` or ``starrocks``.
    """
    engines = get_args(IcebergMaintenanceEngineName)
    if name not in engines:
        msg = f"Iceberg maintenance engine {name!r} is not one of {', '.join(engines)}."
        raise ValueError(msg)
    return cast("IcebergMaintenanceEngineName", name)


ICEBERG_MAINTENANCE_ENGINE = iceberg_maintenance_engine(
    resolve_for_environment(
        ICEBERG_MAINTENANCE_ENGINE_MAP,
        override_env_var="DAGSTER_ICEBERG_MAINTENANCE_ENGINE",
        what="Iceberg maintenance engine",
    )
)

# Exported to the dbt subprocess rather than passed as a --vars flag: dbt does
# not recursively render dbt_project.yml `vars` values, and an env var reaches
# both the manifest parse and the build without threading vars through
# DbtProject. Read by _b2b_analytics__sources.yml.
os.environ["DBT_DATA_LAKE_ENV"] = DATA_LAKE_ENV

# dbt reads the columns a unit test fixture may name from the physical relation,
# and for an incremental model's `this` fixture that relation is the deployed
# table. A fixture naming a column the model has just gained fails to compile,
# and so does any `this` fixture of a model that has never been built. Either
# way dbt skips the model, which is the only thing that would create the table
# or add the column, so the build cannot recover on its own.
#
# The builds that write a warehouse therefore leave unit tests out. They run in
# PR CI on DuckDB (`ol-dbt unit-test`), which means nothing runs them on Trino.
SKIP_UNIT_TESTS_ARGS = ["--exclude-resource-type", "unit_test"]


def problem_submission_lookback_vars(days: int | None) -> dict[str, int]:
    """Return the var that sets how far back a build looks for late submissions.

    :param days: the lookback in days, or None to keep dbt_project.yml's default.
    :returns: the var, or an empty dict for None.
    :rtype: dict[str, int]
    """
    return {} if days is None else {"problem_submission_lookback_days": days}


def dbt_cli_vars(
    values: Mapping[str, Any], dagster_env: str, schema_suffix: str
) -> list[str]:
    """Return the one ``--vars`` flag for a dbt invocation, or nothing.

    dbt takes a single ``--vars``, so everything an invocation sets goes
    through here. In dev, ``schema_suffix`` points it at the developer's
    schemas; elsewhere the target's own schemas are the real ones.

    :param values: the vars this invocation sets.
    :param dagster_env: the Dagster environment.
    :param schema_suffix: the developer's suffix (DBT_SCHEMA_SUFFIX), used in dev.
    :returns: ``["--vars", <json>]``, or an empty list when there is nothing to set.
    :rtype: list[str]
    :raises ValueError: for a blank suffix in dev. dev_production would render
        ``ol_warehouse_production__<layer>``, a valid name in the production lake.
    """
    merged = dict(values)
    if dagster_env == "dev":
        if not schema_suffix:
            msg = "DBT_SCHEMA_SUFFIX is blank; set it to your own suffix in dev"
            raise ValueError(msg)
        merged["schema_suffix"] = schema_suffix
    return ["--vars", json.dumps(merged)] if merged else []
