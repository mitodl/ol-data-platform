"""Tests for the sensor that reports runs launched to change their pod."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from dagster import DagsterRunStatus, build_sensor_context
from dagster._core.test_utils import create_run_for_test, instance_for_test
from ol_orchestrate.sensors import run_launch_tripwire
from ol_orchestrate.sensors.run_launch_tripwire import (
    NO_PROVENANCE,
    POD_OVERRIDE,
    START_TIMEOUT_BURST,
    START_TIMEOUT_BURST_SIZE,
    START_TIMEOUT_WINDOW,
    run_findings,
    start_timeout_burst,
)

K8S_CONFIG_TAG = "dagster-k8s/config"
SCHEDULED = {"dagster/schedule_name": "nightly"}
NOW = datetime(2026, 12, 21, 12, tzinfo=UTC)


def k8s_tag(config: dict) -> dict[str, str]:
    return {K8S_CONFIG_TAG: json.dumps(config)}


def kinds(tags: dict[str, str], run_config: dict | None = None) -> set[str]:
    return {finding.kind for finding in run_findings(tags, run_config or {})}


def test_a_scheduled_run_with_allowed_overrides_is_not_reported():
    tags = SCHEDULED | k8s_tag(
        {
            "container_config": {
                "resources": {"limits": {"memory": "8Gi"}},
                "env": [{"name": "LOAD__WORKERS", "value": "4"}],
            }
        }
    )
    assert kinds(tags) == set()


@pytest.mark.parametrize(
    "config",
    [
        {"container_config": {"command": ["sh", "-c", "id"]}},
        {"container_config": {"args": ["-c", "id"]}},
        {"container_config": {"image": "attacker/image"}},
        {
            "container_config": {
                "env": [{"name": "PYTHONPATH", "value": "/srv/payload"}]
            }
        },
        {"pod_spec_config": {"service_account_name": "dagster"}},
        {"pod_spec_config": {"volumes": [{"name": "x", "emptyDir": {}}]}},
    ],
)
def test_a_tag_that_changes_the_pod_is_fatal(config):
    findings = run_findings(SCHEDULED | k8s_tag(config), {})
    assert [(f.kind, f.level) for f in findings] == [(POD_OVERRIDE, "fatal")]


def test_run_config_that_changes_step_pods_is_fatal():
    run_config = {"execution": {"config": {"job_image": "attacker/image"}}}
    assert kinds(SCHEDULED, run_config) == {POD_OVERRIDE}


def test_a_root_run_with_no_provenance_is_a_warning():
    findings = run_findings({}, {})
    assert [(f.kind, f.level) for f in findings] == [(NO_PROVENANCE, "warning")]


@pytest.mark.parametrize(
    "tag",
    [
        "dagster/schedule_name",
        "dagster/sensor_name",
        "dagster/backfill",
        "dagster/parent_run_id",
        "dagster/from_automation_condition",
        "user",
    ],
)
def test_any_provenance_tag_is_enough(tag):
    assert kinds({tag: "x"}) == set()


def test_a_burst_of_start_timeouts_is_reported_once_per_window():
    failed_at = [NOW - timedelta(minutes=1)] * START_TIMEOUT_BURST_SIZE
    burst = start_timeout_burst(failed_at, NOW, last_reported=None)
    assert burst is not None
    assert burst.kind == START_TIMEOUT_BURST
    reported_in_window = NOW - START_TIMEOUT_WINDOW + timedelta(minutes=1)
    assert start_timeout_burst(failed_at, NOW, reported_in_window) is None


def test_start_timeouts_below_the_threshold_or_outside_the_window_are_not():
    few = [NOW - timedelta(minutes=1)] * (START_TIMEOUT_BURST_SIZE - 1)
    assert start_timeout_burst(few, NOW, None) is None
    old = [NOW - START_TIMEOUT_WINDOW - timedelta(minutes=1)] * 10
    assert start_timeout_burst(old, NOW, None) is None


def test_the_sensor_reports_only_runs_created_after_its_first_tick(monkeypatch):
    reported = []
    monkeypatch.setattr(
        run_launch_tripwire,
        "report",
        lambda finding, run=None: reported.append((finding.kind, run)),
    )
    with instance_for_test() as instance:
        create_run_for_test(instance, job_name="before", tags={})
        context = build_sensor_context(instance=instance)
        run_launch_tripwire.run_launch_tripwire(context)
        assert reported == []

        create_run_for_test(
            instance,
            job_name="override",
            tags=k8s_tag({"container_config": {"command": ["sh"]}}),
            status=DagsterRunStatus.FAILURE,
        )
        context = build_sensor_context(instance=instance, cursor=context.cursor)
        run_launch_tripwire.run_launch_tripwire(context)
        assert sorted((kind, run.job_name) for kind, run in reported) == [
            (POD_OVERRIDE, "override"),
            (NO_PROVENANCE, "override"),
        ]

        reported.clear()
        context = build_sensor_context(instance=instance, cursor=context.cursor)
        run_launch_tripwire.run_launch_tripwire(context)
        assert reported == []


@pytest.mark.parametrize(
    "value", ["{not json", "[1]", '{"container_config": {"bogus": 1}}']
)
def test_an_unparseable_k8s_config_tag_is_fatal_not_raised(value):
    """A raise would stop every later tick on the same run."""
    findings = run_findings(SCHEDULED | {K8S_CONFIG_TAG: value}, {})
    assert [(f.kind, f.level) for f in findings] == [(POD_OVERRIDE, "fatal")]
    assert "unparseable" in findings[0].detail


def test_the_sensor_restarts_when_its_cursor_run_is_deleted(monkeypatch):
    reported = []
    monkeypatch.setattr(
        run_launch_tripwire,
        "report",
        lambda finding, run=None: reported.append((finding.kind, run)),
    )
    with instance_for_test() as instance:
        cursor_run = create_run_for_test(instance, job_name="cursor", tags=SCHEDULED)
        context = build_sensor_context(instance=instance)
        run_launch_tripwire.run_launch_tripwire(context)
        instance.delete_run(cursor_run.run_id)
        newer = create_run_for_test(instance, job_name="newer", tags=SCHEDULED)

        context = build_sensor_context(instance=instance, cursor=context.cursor)
        run_launch_tripwire.run_launch_tripwire(context)
        assert context.cursor == newer.run_id

        create_run_for_test(instance, job_name="override", tags={})
        context = build_sensor_context(instance=instance, cursor=context.cursor)
        run_launch_tripwire.run_launch_tripwire(context)
        assert [(kind, run.job_name) for kind, run in reported] == [
            (NO_PROVENANCE, "override")
        ]
