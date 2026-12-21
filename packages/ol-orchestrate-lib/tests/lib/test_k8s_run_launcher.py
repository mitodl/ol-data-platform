"""Tests for ol_orchestrate.lib.k8s_run_launcher.

The tag configs marked as allowed are the ones our jobs set (data_loading's
ingestion schedules and sensor, lakehouse's parallel build, the openedx
deployments). If a job needs another field, add it to the launcher's allowlist
and a case here.
"""

import json
from unittest import mock

import pytest
from dagster._core.launcher import LaunchRunContext, ResumeRunContext
from dagster._core.storage.dagster_run import DagsterRun
from dagster_k8s import K8sRunLauncher
from ol_orchestrate.lib.k8s_run_launcher import (
    DisallowedRunTagK8sConfigError,
    TagRestrictedK8sRunLauncher,
    disallowed_executor_config,
    disallowed_tag_k8s_config,
)

K8S_CONFIG_TAG = "dagster-k8s/config"


def k8s_config_tags(config: dict) -> dict[str, str]:
    return {K8S_CONFIG_TAG: json.dumps(config)}


ALLOWED_CONFIGS = {
    "memory": {
        "container_config": {
            "resources": {
                "requests": {"memory": "2Gi", "ephemeral-storage": "32Gi"},
                "limits": {"memory": "48Gi", "ephemeral-storage": "96Gi"},
            }
        }
    },
    "memory and load workers": {
        "container_config": {
            "resources": {"limits": {"memory": "16Gi"}},
            "env": [{"name": "LOAD__WORKERS", "value": "1"}],
        }
    },
    "on-demand nodes": {
        "pod_spec_config": {
            "node_selector": {"karpenter.sh/capacity-type": "on-demand"}
        }
    },
    "camelCase field": {
        "pod_spec_config": {"nodeSelector": {"karpenter.sh/capacity-type": "spot"}}
    },
}

DISALLOWED_CONFIGS = {
    "command": (
        {"container_config": {"command": ["sh", "-c", "env"]}},
        "container_config.command",
    ),
    "camelCase command": (
        {"container_config": {"workingDir": "/app", "command": ["sh"]}},
        "container_config.working_dir",
    ),
    "args": ({"container_config": {"args": ["-c", "env"]}}, "container_config.args"),
    "image": ({"container_config": {"image": "evil:latest"}}, "container_config.image"),
    "lifecycle hook": (
        {
            "container_config": {
                "lifecycle": {"postStart": {"exec": {"command": ["x"]}}}
            }
        },
        "container_config.lifecycle",
    ),
    "volume mount": (
        {"container_config": {"volume_mounts": [{"name": "v", "mount_path": "/app"}]}},
        "container_config.volume_mounts",
    ),
    "env from a secret": (
        {
            "container_config": {
                "env_from": [{"secret_ref": {"name": "dagster-static-secrets"}}]
            }
        },
        "container_config.env_from",
    ),
    "service account": (
        {"pod_spec_config": {"service_account_name": "dagster"}},
        "pod_spec_config.service_account_name",
    ),
    "volume": (
        {
            "pod_spec_config": {
                "volumes": [{"name": "v", "nfs": {"server": "x", "path": "/"}}]
            }
        },
        "pod_spec_config.volumes",
    ),
    "host network": (
        {"pod_spec_config": {"host_network": True}},
        "pod_spec_config.host_network",
    ),
    "extra container": (
        {"pod_spec_config": {"containers": [{"name": "x", "image": "evil"}]}},
        "pod_spec_config.containers",
    ),
    "pod annotations": (
        {"pod_template_spec_metadata": {"annotations": {"a": "b"}}},
        "pod_template_spec_metadata.annotations",
    ),
    "job spec": (
        {"job_spec_config": {"backoff_limit": 100}},
        "job_spec_config.backoff_limit",
    ),
    "unlisted env var": (
        {"container_config": {"env": [{"name": "PYTHONPATH", "value": "/x"}]}},
        "container_config.env[PYTHONPATH]",
    ),
    "env var from a secret": (
        {
            "container_config": {
                "env": [
                    {
                        "name": "LOAD__WORKERS",
                        "value_from": {"secret_key_ref": {"name": "s", "key": "k"}},
                    }
                ]
            }
        },
        "container_config.env[LOAD__WORKERS]",
    ),
    "env var expanding another env var": (
        {
            "container_config": {
                "env": [{"name": "LOAD__WORKERS", "value": "$(AWS_SECRET_ACCESS_KEY)"}]
            }
        },
        "container_config.env[LOAD__WORKERS]",
    ),
    "env var with a non-numeric value": (
        {"container_config": {"env": [{"name": "LOAD__WORKERS", "value": "1; x"}]}},
        "container_config.env[LOAD__WORKERS]",
    ),
    "shallow merge": (
        {"merge_behavior": "SHALLOW", "container_config": {"resources": {}}},
        "merge_behavior=SHALLOW",
    ),
    "node selector on another label": (
        {
            "pod_spec_config": {
                "node_selector": {"kubernetes.io/hostname": "ip-10-0-0-1"}
            }
        },
        "pod_spec_config.node_selector[kubernetes.io/hostname]",
    ),
}

DISALLOWED_RUN_CONFIGS = {
    "step pod command": (
        {
            "execution": {
                "config": {"step_k8s_config": {"container_config": {"command": ["sh"]}}}
            }
        },
        "execution.config.step_k8s_config",
    ),
    "per-step service account": (
        {
            "execution": {
                "config": {
                    "per_step_k8s_config": {
                        "op": {"pod_spec_config": {"service_account_name": "x"}}
                    }
                }
            }
        },
        "execution.config.per_step_k8s_config",
    ),
    "step image, older executor key": (
        {"execution": {"k8s": {"config": {"job_image": "evil:latest"}}}},
        "execution.k8s.config.job_image",
    ),
    "step image, executor nested under a selector": (
        {
            "execution": {
                "config": {"k8s_job_executor": {"config": {"job_image": "evil:latest"}}}
            }
        },
        "execution.config.k8s_job_executor.config.job_image",
    ),
    "field in both the current and older shapes": (
        {
            "execution": {
                "config": {"max_concurrent": 2},
                "k8s": {"config": {"volumes": [{"name": "v"}]}},
            }
        },
        "execution.k8s.config.volumes",
    ),
    "step volumes": (
        {"execution": {"config": {"volumes": [{"name": "v"}]}}},
        "execution.config.volumes",
    ),
}

ALLOWED_RUN_CONFIGS = {
    "no execution config": {"ops": {"op": {"config": {"a": 1}}}},
    "concurrency and retries": {
        "execution": {"config": {"max_concurrent": 4, "retries": {"enabled": {}}}}
    },
    "multiprocess executor": {
        "execution": {"multiprocess": {"config": {"start_method": {"spawn": {}}}}}
    },
}


@pytest.mark.parametrize(
    ("run_config", "violation"),
    DISALLOWED_RUN_CONFIGS.values(),
    ids=DISALLOWED_RUN_CONFIGS,
)
def test_pod_shaping_executor_config_is_reported(run_config, violation):
    assert violation in disallowed_executor_config(run_config)


@pytest.mark.parametrize(
    "run_config", ALLOWED_RUN_CONFIGS.values(), ids=ALLOWED_RUN_CONFIGS
)
def test_other_run_config_is_allowed(run_config):
    assert disallowed_executor_config(run_config) == []


def test_no_k8s_config_tag_is_allowed():
    assert disallowed_tag_k8s_config({"dagster/schedule_name": "x"}) == []


@pytest.mark.parametrize("config", ALLOWED_CONFIGS.values(), ids=ALLOWED_CONFIGS)
def test_fields_our_jobs_set_are_allowed(config):
    assert disallowed_tag_k8s_config(k8s_config_tags(config)) == []


def test_legacy_resource_requirements_tag_is_allowed():
    tags = {
        "dagster-k8s/resource_requirements": json.dumps({"limits": {"memory": "1Gi"}})
    }
    assert disallowed_tag_k8s_config(tags) == []


@pytest.mark.parametrize(
    ("config", "violation"), DISALLOWED_CONFIGS.values(), ids=DISALLOWED_CONFIGS
)
def test_other_fields_are_reported(config, violation):
    assert violation in disallowed_tag_k8s_config(k8s_config_tags(config))


def launcher() -> TagRestrictedK8sRunLauncher:
    # Construct without a cluster: the parent __init__ only loads kube config.
    with mock.patch("kubernetes.config.load_incluster_config"):
        return TagRestrictedK8sRunLauncher(
            service_account_name="dagster",
            instance_config_map="dagster-instance",
            dagster_home="/opt/dagster/dagster_home",
            load_incluster_config=True,
        )


def run_with_tags(tags: dict[str, str], run_config: dict | None = None) -> DagsterRun:
    return DagsterRun(
        job_name="job", run_id="0" * 36, tags=tags, run_config=run_config or {}
    )


def test_executor_config_stops_the_launch():
    context = LaunchRunContext(
        dagster_run=run_with_tags({}, DISALLOWED_RUN_CONFIGS["step pod command"][0]),
        workspace=None,
    )
    with (
        mock.patch.object(K8sRunLauncher, "launch_run") as parent_method,
        pytest.raises(DisallowedRunTagK8sConfigError, match=r"step_k8s_config"),
    ):
        launcher().launch_run(context)
    parent_method.assert_not_called()


@pytest.mark.parametrize("method", ["launch_run", "resume_run"])
def test_disallowed_tags_stop_the_launch(method):
    context_class = LaunchRunContext if method == "launch_run" else ResumeRunContext
    context = context_class(
        dagster_run=run_with_tags(k8s_config_tags(DISALLOWED_CONFIGS["command"][0])),
        workspace=None,
    )
    with (
        mock.patch.object(K8sRunLauncher, method) as parent_method,
        pytest.raises(
            DisallowedRunTagK8sConfigError, match=r"container_config\.command"
        ),
    ):
        getattr(launcher(), method)(context)
    parent_method.assert_not_called()


@pytest.mark.parametrize("method", ["launch_run", "resume_run"])
def test_allowed_tags_launch(method):
    context_class = LaunchRunContext if method == "launch_run" else ResumeRunContext
    context = context_class(
        dagster_run=run_with_tags(k8s_config_tags(ALLOWED_CONFIGS["memory"])),
        workspace=None,
    )
    with mock.patch.object(K8sRunLauncher, method) as parent_method:
        getattr(launcher(), method)(context)
    parent_method.assert_called_once_with(context)
