"""Tests for per-environment dbt target and data lake resolution.

These lock down RFC 12711 step 1. The bug was not that any single value was
wrong -- it was that nothing forced the two dbt projects in this code location
to answer the same question the same way, and nothing forced an environment to
answer at all. So the assertions here are mostly about agreement and
exhaustiveness rather than about specific target names.
"""

import importlib
import json
import re
from pathlib import Path

import pytest
import yaml
from lakehouse.lib import dbt_environment
from lakehouse.lib.dbt_environment import (
    BAKED_MANIFEST_TARGET_PATHS,
    DATA_LAKE_ENV_MAP,
    DBT_AUTOMATION_ENVIRONMENTS,
    DBT_TARGET_MAP,
    ICEBERG_MAINTENANCE_ENGINE_MAP,
    STARROCKS_ABSENT_SOURCES_MAP,
    STARROCKS_DBT_TARGET_MAP,
    STARROCKS_HOST_MAP,
    STARROCKS_LOCAL_TARGET,
    STARROCKS_LOCAL_TARGETS,
    dbt_cli_vars,
    dbt_manifest_target_path,
    dbt_target_reads_vault_login,
    iceberg_maintenance_engine,
    problem_submission_lookback_vars,
    resolve_for_environment,
    starrocks_is_local,
)
from ol_dbt_cli.commands import starrocks as starrocks_cli
from ol_orchestrate.lib import constants
from ol_orchestrate.lib.constants import VALID_DAGSTER_ENVS

ENVIRONMENTS = ("dev", "ci", "qa", "production")

PROFILES_PATH = Path(__file__).parents[3] / "src/ol_dbt/profiles.yml"
DOCKERFILE_PATH = Path(__file__).parents[1] / "Dockerfile"

ALL_MAPS = pytest.mark.parametrize(
    ("name", "value_map"),
    [
        ("DBT_TARGET_MAP", DBT_TARGET_MAP),
        ("STARROCKS_DBT_TARGET_MAP", STARROCKS_DBT_TARGET_MAP),
        ("DATA_LAKE_ENV_MAP", DATA_LAKE_ENV_MAP),
        ("ICEBERG_MAINTENANCE_ENGINE_MAP", ICEBERG_MAINTENANCE_ENGINE_MAP),
        ("STARROCKS_HOST_MAP", STARROCKS_HOST_MAP),
    ],
)


@ALL_MAPS
def test_every_environment_is_declared(name, value_map):
    """No environment may be reached by falling through to a default.

    `qa` was absent from the Trino map and inherited `default="production"`,
    so the QA code location built the production warehouse while the StarRocks
    project beside it targeted QA.
    """
    assert set(value_map) == set(ENVIRONMENTS), name


@ALL_MAPS
def test_unknown_environment_raises(name, value_map, monkeypatch):
    """A new environment must fail loudly rather than inherit another's."""
    monkeypatch.setattr("lakehouse.lib.dbt_environment.DAGSTER_ENV", "staging")
    with pytest.raises(KeyError, match="staging"):
        resolve_for_environment(
            value_map, override_env_var="NOT_SET_ANYWHERE", what=name
        )


# `dev` is excluded deliberately: the dev StarRocks target is the local k3d
# cluster while the dev Trino target is production. That divergence is real,
# and it is exactly why "which cluster" and "which lake" have to be separate
# axes.
DEPLOYED_ENVIRONMENTS = ("ci", "qa", "production")


@pytest.mark.parametrize("environment", DEPLOYED_ENVIRONMENTS)
def test_both_dbt_projects_agree_on_environment(environment, monkeypatch):
    """The Trino and StarRocks projects must resolve to the same environment.

    They are one Dagster code location, so `qa` meaning QA for one and
    production for the other is always a bug -- the immediate cause of the B2B
    dashboard 500s in RC. Compares which environment each target belongs to,
    not the target strings, which differ by engine.
    """
    monkeypatch.setattr("lakehouse.lib.dbt_environment.DAGSTER_ENV", environment)
    trino = resolve_for_environment(
        DBT_TARGET_MAP, override_env_var="UNSET", what="trino"
    )
    starrocks = resolve_for_environment(
        STARROCKS_DBT_TARGET_MAP, override_env_var="UNSET", what="starrocks"
    )
    assert ("qa" in trino) == ("qa" in starrocks), (
        f"{environment}: trino -> {trino}, starrocks -> {starrocks}"
    )


def test_dev_reads_the_lake_its_cluster_can_see():
    """`dev` is the local StarRocks, whose only lake catalog is the local one.

    Its target has to be the local one too: only that logs in without Vault.
    """
    assert STARROCKS_DBT_TARGET_MAP["dev"] == STARROCKS_LOCAL_TARGET
    assert DATA_LAKE_ENV_MAP["dev"] == "local"


def test_only_dev_is_local():
    """A deployed environment on a local target would log in as a bare root."""
    for environment in DEPLOYED_ENVIRONMENTS:
        assert STARROCKS_DBT_TARGET_MAP[environment] not in STARROCKS_LOCAL_TARGETS
        assert DATA_LAKE_ENV_MAP[environment] != "local"


def test_local_targets_are_declared_profiles():
    """A target missing from profiles.yml only fails when dbt parses."""
    profiles = yaml.safe_load(PROFILES_PATH.read_text())
    assert set(profiles["open_learning"]["outputs"]) >= STARROCKS_LOCAL_TARGETS


def test_local_targets_match_the_cli():
    """The CLI keeps its own copy of the set for the same guard."""
    assert starrocks_cli._LOCAL_DBT_TARGETS == STARROCKS_LOCAL_TARGETS


def test_local_profiles_take_no_credentials_from_the_environment():
    """Dagster exports Vault credentials as DBT_STARROCKS_*; these ignore them."""
    outputs = yaml.safe_load(PROFILES_PATH.read_text())["open_learning"]["outputs"]
    for target in STARROCKS_LOCAL_TARGETS:
        assert (outputs[target]["username"], outputs[target]["password"]) == (
            "root",
            "",
        )


@pytest.mark.parametrize("environment", ENVIRONMENTS)
def test_every_environment_s_own_target_passes_the_login_guard(environment):
    target = STARROCKS_DBT_TARGET_MAP[environment]
    assert starrocks_is_local(target, environment) is (environment == "dev")


@pytest.mark.parametrize(
    ("target", "environment"),
    [
        ("starrocks_local", "production"),
        # Passwordless and local, but it writes the Iceberg catalog, where the
        # refresh asset and the drift check would not find the views.
        ("starrocks_local", "dev"),
        ("starrocks_local_b2b", "qa"),
        ("starrocks_local_b2b", "ci"),
        ("starrocks_qa_vault", "dev"),
        ("starrocks_production", "dev"),
    ],
)
def test_an_override_cannot_cross_between_local_and_vault(target, environment):
    """The host follows the environment and the login follows the target.

    A local target under a deployed environment would send a bare root login to
    that environment's FE; a Vault target under dev would send QA credentials
    to the local port.
    """
    with pytest.raises(ValueError, match=target):
        starrocks_is_local(target, environment)


def test_data_lake_env_values_are_real_catalogs():
    """Values are interpolated into `ol_data_lake_<env>`, so typos are silent."""
    assert set(DATA_LAKE_ENV_MAP.values()) <= {"local", "ci", "qa", "production"}


def test_ci_reads_its_own_lake():
    """vault-ci has no QA logins, and a CI build must not read QA's changing data."""
    assert DATA_LAKE_ENV_MAP["ci"] == "ci"


@ALL_MAPS
def test_override_env_var_wins(name, value_map, monkeypatch):
    monkeypatch.setenv("DAGSTER_DBT_OVERRIDE_UNDER_TEST", "an_explicit_override")
    assert (
        resolve_for_environment(
            value_map,
            override_env_var="DAGSTER_DBT_OVERRIDE_UNDER_TEST",
            what=name,
        )
        == "an_explicit_override"
    )


def test_automation_environments_exist():
    """A typo here fails in the expensive direction.

    Opt-in means an unrecognized name reads as "automation off everywhere", so
    production would quietly stop materializing and nothing downstream would
    report it -- the assets would just stop carrying a condition. The module
    raises at import; this asserts the shipped set is clean.
    """
    assert set(VALID_DAGSTER_ENVS) >= DBT_AUTOMATION_ENVIRONMENTS


def test_only_production_automates():
    """No environment builds unattended against a warehouse it isn't for.

    `qa` in particular: with DBT_TARGET_MAP missing a `qa` entry, every dbt run
    from the QA code location hit the production warehouse -- all 18 pre-fix
    run_results.json objects in s3://dagster-data-qa/ read `"target":
    "production"`. Step 1 fixed where a QA build lands; this fixes whether one
    starts unasked. Adding `qa` belongs to RFC 12711 step 8, once the
    QA lake can actually fill the models.
    """
    assert frozenset({"production"}) == DBT_AUTOMATION_ENVIRONMENTS


@pytest.mark.parametrize(
    ("environment", "expected"),
    [(env, env == "production") for env in VALID_DAGSTER_ENVS],
)
def test_the_boolean_the_assets_read_follows_the_declaration(
    environment, expected, monkeypatch
):
    """The gate has to survive someone starting the sensor in the UI.

    `default_status` seeds the instance state once and is overridden forever
    after by a manual toggle -- exactly the invisible instance setting this
    replaces. So the enforcing half is that an environment outside the
    declaration produces assets with NO AutomationCondition, which a
    hand-started sensor evaluates to nothing. This asserts the boolean those
    assets read; the translator itself cannot be imported here without a parsed
    dbt manifest.

    Named environments rather than whichever one the test process happens to be
    running as. DBT_AUTOMATION_ENABLED is computed at import, so asserting it
    bare passes or fails on the developer's shell -- with
    DAGSTER_ENVIRONMENT=production set, this file used to fail here and nowhere
    else.

    Setting the variable is not enough on its own to move it: DAGSTER_ENV is
    resolved when `ol_orchestrate.lib.constants` is imported, so that module has
    to be reloaded before this one or the reload silently re-reads the old
    value. `monkeypatch.undo()` puts the real environment back before the
    restoring reload, so the module is left as the rest of the suite found it
    whatever the shell was set to.
    """
    monkeypatch.setenv("DAGSTER_ENVIRONMENT", environment)
    importlib.reload(constants)
    importlib.reload(dbt_environment)
    try:
        assert dbt_environment.DBT_AUTOMATION_ENABLED is expected
    finally:
        monkeypatch.undo()
        importlib.reload(constants)
        importlib.reload(dbt_environment)


def test_a_new_environment_does_not_automate_by_default(monkeypatch):
    """The whole argument for opt-in, asserted rather than assumed.

    An environment nobody has thought about yet must not materialize dbt models
    unattended. That is the safe direction, which is why this axis does not
    borrow the no-fallback rule the target maps need -- there, a missing entry
    would mean writing some other environment's warehouse.
    """
    monkeypatch.setattr(dbt_environment, "DAGSTER_ENV", "staging")
    assert "staging" not in dbt_environment.DBT_AUTOMATION_ENVIRONMENTS


def test_iceberg_maintenance_engine_per_environment():
    """QA proves the StarRocks path ahead of the cutover (ADR 0012).

    Production flips with that cutover, not ahead of it. dev stays on Trino
    because its local StarRocks has no catalog for the production schemas it
    maintains.
    """
    assert ICEBERG_MAINTENANCE_ENGINE_MAP == {
        "dev": "trino",
        "ci": "starrocks",
        "qa": "starrocks",
        "production": "trino",
    }


@pytest.mark.parametrize("name", ["trino", "starrocks"])
def test_each_engine_name_resolves(name):
    assert iceberg_maintenance_engine(name) == name


def test_an_override_naming_no_engine_raises():
    """A typo in DAGSTER_ICEBERG_MAINTENANCE_ENGINE fails at load, not at 02:00."""
    with pytest.raises(ValueError, match="starocks"):
        iceberg_maintenance_engine("starocks")


@pytest.mark.parametrize("environment", ENVIRONMENTS)
def test_every_main_target_names_a_profile_output(environment):
    """The code location reads the target's profile at import to decide on a login.

    A target missing from profiles.yml would fail the whole code location's
    load, not just its dbt build.
    """
    dbt_target_reads_vault_login(PROFILES_PATH, DBT_TARGET_MAP[environment])


@pytest.mark.parametrize(
    ("target", "reads_vault_login"),
    [
        # ci writes ol_data_lake_ci through StarRocks with a Vault login.
        ("ci", True),
        ("starrocks_qa_lake", True),
        ("starrocks_production", True),
        ("production", False),  # Trino
        ("starrocks_qa", False),  # OIDC token file
        ("starrocks_local", False),  # passwordless root
        ("starrocks_local_b2b", False),
    ],
)
def test_only_vault_login_profiles_get_one(target, reads_vault_login):
    """Exporting a login to a profile that ignores it only overwrites its host."""
    assert dbt_target_reads_vault_login(PROFILES_PATH, target) is reads_vault_login


def test_an_unknown_target_raises():
    with pytest.raises(KeyError, match="no_such_target"):
        dbt_target_reads_vault_login(PROFILES_PATH, "no_such_target")


@pytest.mark.parametrize("environment", DEPLOYED_ENVIRONMENTS)
def test_a_starrocks_target_gets_its_own_clusters_host(environment):
    """The exported host overrides the profile's, so it must be the profile's FE.

    ci pointed at QA's FE while its `ci` target writes ol_data_lake_ci, which
    only the CI cluster registers, and its Vault issues logins for the CI
    cluster only.
    """
    target = DBT_TARGET_MAP[environment]
    if not dbt_target_reads_vault_login(PROFILES_PATH, target):
        pytest.skip(f"{environment}'s target gets no exported login")
    profile = yaml.safe_load(PROFILES_PATH.read_text())["open_learning"]["outputs"]
    assert STARROCKS_HOST_MAP[environment] in profile[target]["host"]


# The environments that load this code location from the image. The data-ci
# cluster runs no Dagster, so ci has no baked manifest.
IMAGE_ENVIRONMENTS = ("qa", "production")


@pytest.mark.parametrize("environment", IMAGE_ENVIRONMENTS)
def test_every_deployed_target_has_a_baked_manifest(environment):
    """The asset graph must come from a manifest parsed for the target it builds.

    QA's first StarRocks build failed on a test whose id hashes differently on
    Trino.
    """
    assert dbt_manifest_target_path(DBT_TARGET_MAP[environment], environment)


def _dockerfile_dbt_commands() -> list[str]:
    """Return the Dockerfile's dbt invocations, each joined onto one line."""
    text = DOCKERFILE_PATH.read_text().replace("\\\n", " ")
    return [
        line for line in text.splitlines() if re.search(r"/dbt (parse|compile)", line)
    ]


@pytest.mark.parametrize(("target", "target_path"), BAKED_MANIFEST_TARGET_PATHS.items())
def test_the_dockerfile_bakes_each_declared_manifest(target, target_path):
    """A declared path the image never writes fails the code location's load."""
    for command in _dockerfile_dbt_commands():
        named_path = re.search(r"--target-path (\S+)", command)
        if re.search(rf"--target {target}( |$)", command) and (
            (named_path.group(1) if named_path else "target") == target_path
        ):
            return
    pytest.fail(f"Dockerfile parses no manifest for {target} into {target_path}")


def test_dev_parses_its_own_manifest():
    assert dbt_manifest_target_path("anything", "dev") == "target"


def test_an_unbaked_deployed_target_raises():
    with pytest.raises(KeyError, match="no_such_target"):
        dbt_manifest_target_path("no_such_target", "qa")


B2B_SOURCES_PATH = (
    Path(__file__).parents[3]
    / "src/ol_dbt/models/b2b_analytics/_b2b_analytics__sources.yml"
)


def test_every_lake_declares_its_absent_sources():
    """A lake missing here would fail the code location's import."""
    assert set(STARROCKS_ABSENT_SOURCES_MAP) == set(DATA_LAKE_ENV_MAP.values())


@pytest.mark.parametrize(("lake", "absent"), STARROCKS_ABSENT_SOURCES_MAP.items())
def test_absent_sources_name_sources_the_views_read(lake, absent):
    """views_reading raises on an unknown name, which would fail the deploy.

    Checked here against the sources YAML because CI never imports the code
    location (it needs a parsed manifest).
    """
    declared = {
        f"{source['name']}.{table['name']}"
        for source in yaml.safe_load(B2B_SOURCES_PATH.read_text())["sources"]
        for table in source["tables"]
    }
    assert absent <= declared, lake


def test_dbt_cli_vars_merge_into_one_flag_with_the_dev_suffix():
    """Dbt takes one --vars, so a second flag would drop the schema suffix."""
    args = dbt_cli_vars({"raw_history_allow_deletes": ["snapshot_x"]}, "dev", "me")

    assert args.count("--vars") == 1
    assert json.loads(args[args.index("--vars") + 1]) == {
        "raw_history_allow_deletes": ["snapshot_x"],
        "schema_suffix": "me",
    }


@pytest.mark.parametrize("environment", ["ci", "qa", "production"])
def test_dbt_cli_vars_outside_dev_carry_no_suffix(environment):
    assert dbt_cli_vars({}, environment, "me") == []
    assert json.loads(dbt_cli_vars({"a": 1}, environment, "me")[1]) == {"a": 1}


def test_an_unset_lookback_keeps_the_project_default():
    assert problem_submission_lookback_vars(None) == {}


def test_a_lookback_sets_the_var_dbt_project_declares():
    """A var dbt does not declare would be ignored and the run would recover nothing."""
    declared = yaml.safe_load((PROFILES_PATH.parent / "dbt_project.yml").read_text())[
        "vars"
    ]
    variables = problem_submission_lookback_vars(90)

    assert variables == {"problem_submission_lookback_days": 90}
    assert variables.keys() <= declared.keys()


def test_a_blank_dev_suffix_is_refused():
    """dev_production would build ol_warehouse_production__<layer> in the real lake."""
    with pytest.raises(ValueError, match="DBT_SCHEMA_SUFFIX"):
        dbt_cli_vars({}, "dev", "")
