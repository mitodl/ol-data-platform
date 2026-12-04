"""Tests for OpenEdxDeploymentComponent's definition wiring."""

from typing import Literal

import pytest
from dagster import (
    AssetsDefinition,
    DefaultScheduleStatus,
    FilesystemIOManager,
    SourceAsset,
)
from dagster._core.definitions.assets.graph.asset_graph import AssetGraph
from dagster_aws.s3 import S3Resource
from ol_orchestrate.lib.constants import VAULT_ADDRESS
from ol_orchestrate.lib.failed_partitions import (
    FAILED_PARTITION_CHECK_NAME,
    FAILED_PARTITION_JOB_NAME,
)
from ol_orchestrate.lib.utils import unauthenticated_vault
from openedx.components import openedx_deployment
from openedx.components.openedx_deployment import OpenEdxDeploymentComponent

DEPLOYMENT = "mitxonline"

# Stand-ins for what definitions.py supplies at the code-location level. The
# tests inspect definitions rather than executing them, so only the keys have
# to line up.
SHARED_RESOURCES = {
    "io_manager": FilesystemIOManager(),
    "s3file_io_manager": FilesystemIOManager(),
    "s3": S3Resource(),
    "learn_api": None,
    "tika": None,
}


@pytest.fixture
def component() -> OpenEdxDeploymentComponent:
    """Build the component with a Vault resource that is never dereferenced.

    Nothing here touches `.client`; the tests inspect definitions only.
    """
    return OpenEdxDeploymentComponent(
        deployment_name=DEPLOYMENT, vault=unauthenticated_vault(VAULT_ADDRESS)
    )


def _asset_graph(component: OpenEdxDeploymentComponent) -> AssetGraph:
    """Resolve the component's full asset graph, source assets included."""
    return (
        component.build_definitions(shared_resources=SHARED_RESOURCES)
        .get_repository_def()
        .asset_graph
    )


@pytest.mark.parametrize("deployment", ["mitx", "mitxonline", "xpro"])
def test_the_deployment_repository_loads(
    deployment: Literal["mitx", "mitxonline", "xpro"],
) -> None:
    """Load every job, schedule and sensor the way the code server does.

    Building the Definitions does not validate them. Name collisions between an
    asset's op and a job only raise in `load_all_definitions`, which is what
    the gRPC server calls at startup, so a collision passes every other test
    here and crash-loops the code location.
    """
    component = OpenEdxDeploymentComponent(
        deployment_name=deployment, vault=unauthenticated_vault(VAULT_ADDRESS)
    )

    component.build_definitions(
        shared_resources=SHARED_RESOURCES
    ).get_repository_def().load_all_definitions()


def test_the_courseware_source_asset_has_no_automation_condition(
    component: OpenEdxDeploymentComponent,
) -> None:
    """Nothing may auto-observe courseware per partition.

    An AutomationCondition here is evaluated once per partition, so it asks for
    one whole-deployment outline sweep per course. The observation sensor is the
    only thing that should be driving observation.
    """
    graph = _asset_graph(component)
    courseware_key = next(
        key for key in graph.get_all_asset_keys() if key.path[-1] == "courseware"
    )

    assert graph.get(courseware_key).automation_condition is None


def test_the_observation_sensor_is_wired_hourly(
    component: OpenEdxDeploymentComponent,
) -> None:
    """The sweep runs once an hour, and it is the only thing that observes."""
    sensors = component.build_sensors(component.build_assets())
    observation_sensor = next(
        sensor for sensor in sensors if sensor.name.endswith("_observation_sensor")
    )

    assert observation_sensor.minimum_interval_seconds == 60 * 60


def test_build_assets_returns_both_asset_types(
    component: OpenEdxDeploymentComponent,
) -> None:
    """Courseware is a SourceAsset while everything downstream is materializable."""
    assets = component.build_assets()

    assert isinstance(assets["courseware_asset"], SourceAsset)
    assert all(
        isinstance(asset, AssetsDefinition)
        for name, asset in assets.items()
        if name != "courseware_asset"
    )


def test_the_automation_sensor_targets_the_courseware_source_asset(
    component: OpenEdxDeploymentComponent,
) -> None:
    """A SourceAsset in the sensor target is supported, and load-bearing.

    The automation sensor is the only thing that requests the courseware
    observation, and the observation is the only thing that gives the rest of
    the graph a data version to react to. Filtering the target down to
    AssetsDefinitions -- the obvious-looking way to keep the list homogeneous --
    would silently stop every course export in the deployment.
    """
    assets = component.build_assets()
    sensors = component.build_sensors(assets)
    automation_sensor = next(
        sensor for sensor in sensors if sensor.name.endswith("_automation_sensor")
    )

    targeted = automation_sensor.asset_selection.resolve(_asset_graph(component))
    # The component's own keys, not the whole graph: the graph also holds the
    # dbt models the IRx drop depends on, which the lakehouse location owns.
    own_keys = {
        key
        for asset in assets.values()
        for key in (asset.keys if isinstance(asset, AssetsDefinition) else [asset.key])
    }

    assert assets["courseware_asset"].key in targeted
    assert targeted == own_keys, "nothing dropped from the target"


def test_the_discovery_sensor_does_not_target_the_source_asset(
    component: OpenEdxDeploymentComponent,
) -> None:
    """course_run_sensor can only select assets it could materialize."""
    assets = component.build_assets()
    sensors = component.build_sensors(assets)
    courseware_sensor = next(
        sensor for sensor in sensors if sensor.name.endswith("_courseware_sensor")
    )

    targeted = courseware_sensor.asset_selection.resolve(_asset_graph(component))

    assert assets["courseware_asset"].key not in targeted


def test_every_course_run_asset_has_a_failed_partition_check(
    component: OpenEdxDeploymentComponent,
) -> None:
    """A failed course run is retried once, so something has to keep saying so."""
    assets = component.build_assets()
    irx_keys = assets["irx_export_asset"].keys
    expected = {
        key
        for asset in assets.values()
        if isinstance(asset, AssetsDefinition)
        for key in asset.keys
        if key not in irx_keys
    }

    checks = component.build_failed_partition_checks(assets)

    assert {check.check_key.asset_key for check in checks} == expected
    assert {check.check_key.name for check in checks} == {FAILED_PARTITION_CHECK_NAME}


def test_the_irx_drop_has_no_failed_partition_check(
    component: OpenEdxDeploymentComponent,
) -> None:
    """A failed night is superseded by the next one, not re-materialized."""
    assets = component.build_assets()

    checked = {
        check.check_key.asset_key
        for check in component.build_failed_partition_checks(assets)
    }

    assert checked.isdisjoint(assets["irx_export_asset"].keys)


def test_the_failed_partition_inventory_is_scheduled(
    component: OpenEdxDeploymentComponent,
) -> None:
    """The checks only report when something evaluates them."""
    repository = component.build_definitions(
        shared_resources=SHARED_RESOURCES
    ).get_repository_def()

    schedule = repository.get_schedule_def(f"{FAILED_PARTITION_JOB_NAME}_schedule")

    assert schedule.job_name == FAILED_PARTITION_JOB_NAME


@pytest.mark.parametrize(
    ("environment", "status"),
    [
        ("production", DefaultScheduleStatus.RUNNING),
        ("qa", DefaultScheduleStatus.STOPPED),
    ],
)
def test_the_failed_partition_inventory_runs_by_default_only_in_production(
    component: OpenEdxDeploymentComponent,
    monkeypatch: pytest.MonkeyPatch,
    environment: str,
    status: DefaultScheduleStatus,
) -> None:
    """An inventory that has to be switched on by hand reports nothing until then."""
    monkeypatch.setattr(openedx_deployment, "DAGSTER_ENV", environment)
    assets = component.build_assets()

    schedules = component.build_schedules(
        assets, component.build_failed_partition_checks(assets)
    )

    (inventory,) = [
        schedule
        for schedule in schedules
        if schedule.name == f"{FAILED_PARTITION_JOB_NAME}_schedule"
    ]
    assert inventory.default_status == status
