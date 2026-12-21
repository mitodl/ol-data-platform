"""A K8sRunLauncher that limits what a run's tags can change on its pod.

dagster_k8s applies the JSON in a run's ``dagster-k8s/config`` tag to the run
worker's Kubernetes Job, and that tag's container_config and pod_spec_config
accept any Kubernetes field (USER_DEFINED_K8S_JOB_CONFIG_SCHEMA in
dagster_k8s/job.py). Anyone who can launch a run through the webserver's GraphQL
API chooses its tags, so they can replace the container's command, args or
image, switch its service account, or mount a volume over the Python path, and
run code of their choosing with the run worker's credentials.

The launcher's own only_allow_user_defined_k8s_config_fields can't close this.
It checks the code location's container context and the tags as one merged
config, and the user-deployments chart puts volumes, volume mounts and the
service account in every code location's context, so allowing those for the
code locations allows them for tags too. This checks the tags on their own,
against the few fields our jobs set through tags.
"""

import re
from collections.abc import Mapping
from typing import Any

from dagster._core.launcher import LaunchRunContext, ResumeRunContext
from dagster._core.storage.dagster_run import DagsterRun
from dagster_k8s import K8sRunLauncher
from dagster_k8s.executor import _K8S_EXECUTOR_CONFIG_SCHEMA
from dagster_k8s.job import K8sConfigMergeBehavior, get_user_defined_k8s_config

# Fields a run tag may set, by section of the tag's k8s config. Every other
# section (pod_template_spec_metadata, job_config, job_metadata, job_spec_config
# and the server-only ones) must be empty.
ALLOWED_TAG_K8S_CONFIG_FIELDS: Mapping[str, frozenset[str]] = {
    # Memory requests and limits for large loads, and the env var below.
    "container_config": frozenset({"resources", "env"}),
    # Keeping long runs on on-demand nodes, the only node label tags select on.
    "pod_spec_config": frozenset({"node_selector"}),
}
ALLOWED_TAG_NODE_SELECTOR_KEYS = frozenset({"karpenter.sh/capacity-type"})

# Env vars a run tag may set, each with the pattern its literal value must fully
# match. An env var on a Python process can be enough to run code (e.g.
# PYTHONPATH, or PYTHONWARNINGS naming a module that reads BROWSER), so names are
# listed, not matched. Values are constrained too: Kubernetes expands $(VAR) in
# a value, which would copy another env var (a credential) into this one, and a
# parse error on it can print the value into the run's logs.
ALLOWED_TAG_ENV_VARS: Mapping[str, re.Pattern[str]] = {
    "LOAD__WORKERS": re.compile(r"[1-9][0-9]{0,2}"),
}

# The launch-time run config reaches step pods the same way tags reach the run
# pod: k8s_job_executor takes step_k8s_config, per_step_k8s_config, job_image,
# volumes, the service account and the rest of the job config from
# execution.config. Our one k8s_job_executor is .configured, which ignores run
# config, but a bare one would not be, so every k8s executor field that shapes
# a pod is refused here. These are the ones that don't.
SAFE_EXECUTOR_CONFIG_FIELDS = frozenset(
    {
        "retries",
        "max_concurrent",
        "tag_concurrency_limits",
        "step_dependency_config",
        "enable_owner_references",
    }
)
DISALLOWED_EXECUTOR_CONFIG_FIELDS = (
    frozenset(_K8S_EXECUTOR_CONFIG_SCHEMA) - SAFE_EXECUTOR_CONFIG_FIELDS
)


class DisallowedRunTagK8sConfigError(Exception):
    """A run's tags or run config set Kubernetes config the launcher doesn't allow."""


def disallowed_tag_k8s_config(tags: Mapping[str, str]) -> list[str]:
    """List the Kubernetes config a run's tags set outside the allowed fields.

    :param tags: The run's tags.
    :returns: One entry per disallowed field, empty when the tags are allowed.
    :rtype: list[str]
    """
    config = get_user_defined_k8s_config(tags)
    violations: list[str] = []
    for section, fields in config.to_dict().items():
        if section == "merge_behavior":
            # SHALLOW replaces the code location's lists (its env, its secrets)
            # instead of adding to them.
            if fields != K8sConfigMergeBehavior.DEEP.value:
                violations.append(f"merge_behavior={fields}")
            continue
        allowed = ALLOWED_TAG_K8S_CONFIG_FIELDS.get(section, frozenset())
        violations.extend(
            f"{section}.{field}" for field in fields if field not in allowed
        )
    env: list[Mapping[str, Any]] = config.container_config.get("env") or []
    violations.extend(
        f"container_config.env[{env_var.get('name')}]"
        for env_var in env
        if env_var.get("name") not in ALLOWED_TAG_ENV_VARS
        # value_from could read any Secret or ConfigMap in the namespace.
        or {key for key, value in env_var.items() if value is not None}
        != {"name", "value"}
        or not ALLOWED_TAG_ENV_VARS[env_var["name"]].fullmatch(str(env_var["value"]))
    )
    node_selector: Mapping[str, str] = config.pod_spec_config.get("node_selector") or {}
    violations.extend(
        f"pod_spec_config.node_selector[{key}]"
        for key in node_selector
        if key not in ALLOWED_TAG_NODE_SELECTOR_KEYS
    )
    return violations


def disallowed_executor_config(run_config: Mapping[str, Any]) -> list[str]:
    """List the pod-shaping k8s executor fields a run's launch config sets.

    :param run_config: The run's run config.
    :returns: One entry per disallowed field, empty when there are none.
    :rtype: list[str]
    """
    # The executor's config sits at execution.config, but an executor whose own
    # schema is a selector nests another {<name>: {config: ...}} level under it,
    # and older run configs use execution.<executor>.config. Rather than follow
    # each shape, refuse a pod-shaping field at any depth under execution.
    return _disallowed_executor_paths(run_config.get("execution"), "execution")


def _disallowed_executor_paths(node: Any, path: str) -> list[str]:
    if isinstance(node, Mapping):
        return [
            found
            for key, value in node.items()
            for found in (
                [f"{path}.{key}"]
                if key in DISALLOWED_EXECUTOR_CONFIG_FIELDS
                else _disallowed_executor_paths(value, f"{path}.{key}")
            )
        ]
    if isinstance(node, list):
        return [
            found
            for index, item in enumerate(node)
            for found in _disallowed_executor_paths(item, f"{path}[{index}]")
        ]
    return []


class TagRestrictedK8sRunLauncher(K8sRunLauncher):
    """K8sRunLauncher that refuses runs whose tags or run config set pod config.

    The check runs on launch and resume only. terminate, check_run_worker_health
    and get_run_worker_debug_info also build the run's container context, and
    they must keep working on a run that was launched before this was deployed.
    """

    def _check_run(self, run: DagsterRun) -> None:
        violations = [
            *disallowed_tag_k8s_config(run.tags),
            *disallowed_executor_config(run.run_config),
        ]
        if violations:
            msg = (
                "The run's tags or run config set Kubernetes fields a run may not "
                f"set at launch: {', '.join(violations)}"
            )
            raise DisallowedRunTagK8sConfigError(msg)

    def launch_run(self, context: LaunchRunContext) -> None:
        self._check_run(context.dagster_run)
        super().launch_run(context)

    def resume_run(self, context: ResumeRunContext) -> None:
        self._check_run(context.dagster_run)
        super().resume_run(context)
