"""Tests for ol_orchestrate.lib.k8s_run_launcher.

The tag configs marked as allowed are the ones our jobs set (data_loading's
ingestion schedules and sensor, lakehouse's parallel build, the openedx
deployments). If a job needs another field, add it to the launcher's allowlist
and a case here.
"""

import json
from unittest import mock

import pytest
from dagster._config import process_config
from dagster._core.code_pointer import ModuleCodePointer
from dagster._core.errors import (
    DagsterCodeLocationLoadError,
    DagsterUserCodeUnreachableError,
)
from dagster._core.launcher import LaunchRunContext, ResumeRunContext
from dagster._core.origin import JobPythonOrigin, RepositoryPythonOrigin
from dagster._core.remote_origin import (
    GrpcServerCodeLocationOrigin,
    RemoteJobOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.storage.dagster_run import DagsterRun
from dagster_k8s import K8sRunLauncher
from ol_orchestrate.lib.k8s_run_launcher import (
    DisallowedRunOriginError,
    DisallowedRunTagK8sConfigError,
    TagRestrictedK8sRunLauncher,
    disallowed_executor_config,
    disallowed_tag_k8s_config,
    image_repository,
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


def launcher(**config) -> TagRestrictedK8sRunLauncher:
    # Construct without a cluster: the parent __init__ only loads kube config.
    with mock.patch("kubernetes.config.load_incluster_config"):
        return TagRestrictedK8sRunLauncher(
            service_account_name="dagster",
            instance_config_map="dagster-instance",
            dagster_home="/opt/dagster/dagster_home",
            load_incluster_config=True,
            **config,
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


SERVICE_ACCOUNTS = {"ml": "dagster-ml", "edxorg": "dagster-user-code"}
ECR = "123456789012.dkr.ecr.us-east-1.amazonaws.com/mitodl"
RUN_METHODS = {"launch_run": LaunchRunContext, "resume_run": ResumeRunContext}


def container_context(service_account: str, **k8s_config) -> dict:
    return {"k8s": {"service_account_name": service_account, **k8s_config}}


def repository_origin(location: str, **overrides) -> RepositoryPythonOrigin:
    fields = {
        "executable_path": "/app/.venv/bin/python",
        "code_pointer": ModuleCodePointer(f"{location}.definitions", "defs", None),
        "container_image": f"{ECR}/dagster-{location}:new",
        "entry_point": ["dagster"],
        "container_context": container_context(SERVICE_ACCOUNTS[location]),
    }
    return RepositoryPythonOrigin(**{**fields, **overrides})


def run_from(location: str, stored: RepositoryPythonOrigin) -> DagsterRun:
    return DagsterRun(
        job_name="job",
        run_id="0" * 36,
        remote_job_origin=RemoteJobOrigin(
            repository_origin=RemoteRepositoryOrigin(
                code_location_origin=GrpcServerCodeLocationOrigin(
                    host=location, port=4000, location_name=location
                ),
                repository_name="__repository__",
            ),
            job_name="job",
        ),
        job_code_origin=JobPythonOrigin(job_name="job", repository_origin=stored),
    )


def workspace_reporting(reported: RepositoryPythonOrigin | None) -> mock.Mock:
    workspace = mock.Mock()
    location = workspace.get_code_location.return_value
    location.get_repository_python_origin.return_value = reported
    return workspace


def start(method: str, run: DagsterRun, workspace, **config) -> DagsterRun:
    """Start a run and return what reached dagster_k8s."""
    context = RUN_METHODS[method](dagster_run=run, workspace=workspace)
    config = {"code_location_service_accounts": SERVICE_ACCOUNTS, **config}
    with mock.patch.object(K8sRunLauncher, method) as parent_method:
        try:
            getattr(launcher(**config), method)(context)
        except Exception:
            parent_method.assert_not_called()
            raise
    parent_method.assert_called_once()
    return parent_method.call_args.args[0].dagster_run


@pytest.mark.parametrize("method", RUN_METHODS)
def test_run_matching_its_code_location_launches_unchanged(method):
    run = run_from("ml", repository_origin("ml"))
    assert start(method, run, workspace_reporting(repository_origin("ml"))) == run


@pytest.mark.parametrize("method", RUN_METHODS)
@pytest.mark.parametrize(
    "context",
    [
        container_context("dagster-ml"),
        container_context(
            "dagster-user-code",
            run_k8s_config={"pod_spec_config": {"service_account_name": "dagster-ml"}},
        ),
        container_context(
            "dagster-user-code",
            run_k8s_config={"pod_spec_config": {"service_account": "dagster-ml"}},
        ),
    ],
    ids=["service account", "pod spec", "pod spec, deprecated field"],
)
def test_location_reporting_another_service_account_is_refused(method, context):
    origin = repository_origin("edxorg", container_context=context)
    with pytest.raises(DisallowedRunOriginError, match=r"would use .*dagster-ml"):
        start(method, run_from("edxorg", origin), workspace_reporting(origin))


@pytest.mark.parametrize("method", RUN_METHODS)
def test_location_reporting_no_service_account_is_refused(method):
    origin = repository_origin("edxorg", container_context=None)
    with pytest.raises(DisallowedRunOriginError, match=r"would use dagster$"):
        start(method, run_from("edxorg", origin), workspace_reporting(origin))


@pytest.mark.parametrize("method", RUN_METHODS)
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("container_image", f"{ECR}/dagster-edxorg:new"),
        ("container_image", "evil/dagster-ml:new"),
        ("container_image", None),
        ("code_pointer", ModuleCodePointer("subprocess", "run", None)),
        ("entry_point", ["sh", "-c", "env"]),
        ("executable_path", "/tmp/python"),  # noqa: S108
    ],
)
def test_run_naming_ml_with_another_origin_is_refused(method, field, value):
    run = run_from("ml", repository_origin("ml", **{field: value}))
    with pytest.raises(DisallowedRunOriginError, match=field):
        start(method, run, workspace_reporting(repository_origin("ml")))


@pytest.mark.parametrize("method", RUN_METHODS)
def test_stored_container_context_is_replaced(method):
    stored = repository_origin(
        "ml",
        container_context=container_context(
            "dagster-lakehouse",
            env_secrets=["another-secret"],
            run_k8s_config={"container_config": {"command": ["sh", "-c", "env"]}},
        ),
    )
    launched = start(
        method,
        run_from("ml", stored),
        workspace_reporting(repository_origin("ml")),
    )
    assert launched.job_code_origin
    assert launched.job_code_origin.repository_origin == repository_origin("ml")


@pytest.mark.parametrize("method", RUN_METHODS)
def test_run_queued_before_a_deploy_keeps_its_image(method):
    old_image = f"{ECR}/dagster-ml:old"
    launched = start(
        method,
        run_from("ml", repository_origin("ml", container_image=old_image)),
        workspace_reporting(repository_origin("ml")),
    )
    assert launched.job_code_origin
    assert launched.job_code_origin.repository_origin.container_image == old_image


def test_unlisted_location_is_refused():
    run = run_from("ml", repository_origin("ml"))
    with pytest.raises(DisallowedRunOriginError, match="No service account"):
        start(
            "launch_run",
            run,
            workspace_reporting(repository_origin("ml")),
            code_location_service_accounts={"edxorg": "dagster-user-code"},
        )


def test_run_that_cannot_be_checked_is_refused():
    run = run_from("ml", repository_origin("ml"))
    with pytest.raises(DisallowedRunOriginError, match="no code location"):
        start("launch_run", run, None)
    with pytest.raises(DisallowedRunOriginError, match="no code location"):
        start("launch_run", run_with_tags({}), workspace_reporting(None))
    with pytest.raises(DisallowedRunOriginError, match="no repository"):
        start("launch_run", run, workspace_reporting(None))


def test_unreachable_code_location_raises_the_error_the_queue_retries():
    workspace = mock.Mock()
    workspace.get_code_location.side_effect = DagsterCodeLocationLoadError(
        "down", load_error_infos=[]
    )
    with pytest.raises(DagsterCodeLocationLoadError):
        start("launch_run", run_from("ml", repository_origin("ml")), workspace)


DOWN_ERRORS = [
    DagsterCodeLocationLoadError("down", load_error_infos=[]),
    DagsterUserCodeUnreachableError("down"),
]


def resume_while_down(run: DagsterRun, error: Exception, *, seen: bool) -> DagsterRun:
    """Resume a run whose code location is down, after it was up if ``seen``."""
    instance_launcher = launcher(code_location_service_accounts=SERVICE_ACCOUNTS)
    workspace = workspace_reporting(repository_origin("ml"))
    with (
        mock.patch.object(K8sRunLauncher, "launch_run"),
        mock.patch.object(K8sRunLauncher, "resume_run") as resume,
    ):
        if seen:
            instance_launcher.launch_run(
                LaunchRunContext(
                    dagster_run=run_from("ml", repository_origin("ml")),
                    workspace=workspace,
                )
            )
        workspace.get_code_location.side_effect = error
        instance_launcher.resume_run(
            ResumeRunContext(dagster_run=run, workspace=workspace)
        )
    return resume.call_args.args[0].dagster_run


@pytest.mark.parametrize("error", DOWN_ERRORS)
def test_resume_uses_the_last_reported_context_while_the_location_is_down(error):
    stored = repository_origin(
        "ml", container_context=container_context("dagster-ml", env_secrets=["other"])
    )
    resumed = resume_while_down(run_from("ml", stored), error, seen=True)
    assert resumed == run_from("ml", repository_origin("ml"))


def test_resume_refuses_a_forged_origin_while_the_location_is_down():
    forged = repository_origin("ml", container_image="attacker/image:1")
    with pytest.raises(DisallowedRunOriginError, match="container_image"):
        resume_while_down(run_from("ml", forged), DOWN_ERRORS[0], seen=True)


@pytest.mark.parametrize("error", DOWN_ERRORS)
def test_resume_raises_when_the_location_was_never_seen(error):
    with pytest.raises(type(error)):
        resume_while_down(run_from("ml", repository_origin("ml")), error, seen=False)


def test_origin_is_not_checked_without_the_service_account_config():
    origin = repository_origin("ml", container_context=container_context("anything"))
    run = run_from("ml", origin)
    assert start("launch_run", run, None, code_location_service_accounts=None) == run


def test_instance_config_accepts_the_service_accounts():
    config = {
        "service_account_name": "dagster",
        "instance_config_map": "dagster-instance",
        "code_location_service_accounts": SERVICE_ACCOUNTS,
    }
    result = process_config(TagRestrictedK8sRunLauncher.config_type(), config)
    assert result.success, result.errors
    with mock.patch("kubernetes.config.load_incluster_config"):
        configured = TagRestrictedK8sRunLauncher.from_config_value(None, result.value)
    origin = repository_origin("edxorg", container_context=container_context("x"))
    with pytest.raises(DisallowedRunOriginError):
        configured.launch_run(
            LaunchRunContext(
                dagster_run=run_from("edxorg", origin),
                workspace=workspace_reporting(origin),
            )
        )


@pytest.mark.parametrize(
    ("image", "repository"),
    [
        (f"{ECR}/dagster-ml:abc123", f"{ECR}/dagster-ml"),
        (f"{ECR}/dagster-ml@sha256:abc", f"{ECR}/dagster-ml"),
        ("localhost:5000/dagster-ml", "localhost:5000/dagster-ml"),
        ("localhost:5000/dagster-ml:tag@sha256:abc", "localhost:5000/dagster-ml"),
        ("dagster-ml:tag", "dagster-ml"),
        (None, None),
    ],
)
def test_image_repository(image, repository):
    assert image_repository(image) == repository
