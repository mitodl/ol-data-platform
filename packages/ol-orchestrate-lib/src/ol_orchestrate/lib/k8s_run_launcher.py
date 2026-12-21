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

from collections.abc import Mapping
from typing import Any

from dagster._core.launcher import LaunchRunContext, ResumeRunContext
from dagster_k8s import K8sRunLauncher
from dagster_k8s.job import K8sConfigMergeBehavior, get_user_defined_k8s_config

# Fields a run tag may set, by section of the tag's k8s config. Every other
# section (pod_template_spec_metadata, job_config, job_metadata, job_spec_config
# and the server-only ones) must be empty.
ALLOWED_TAG_K8S_CONFIG_FIELDS: Mapping[str, frozenset[str]] = {
    # Memory requests and limits for large loads, and the env var below.
    "container_config": frozenset({"resources", "env"}),
    # Keeping long runs on on-demand nodes (karpenter.sh/capacity-type).
    "pod_spec_config": frozenset({"node_selector"}),
}

# Env vars a run tag may set, each as a literal value. An env var on a Python
# process can be enough to run code (e.g. PYTHONPATH, or PYTHONWARNINGS naming a
# module that reads BROWSER), so this is a list of names, not a pattern.
ALLOWED_TAG_ENV_VARS = frozenset({"LOAD__WORKERS"})


class DisallowedRunTagK8sConfigError(Exception):
    """A run's tags set Kubernetes config the launcher doesn't allow from tags."""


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
    )
    return violations


class TagRestrictedK8sRunLauncher(K8sRunLauncher):
    """K8sRunLauncher that refuses to launch a run whose tags set disallowed k8s config.

    The check runs on launch and resume only. terminate, check_run_worker_health
    and get_run_worker_debug_info also build the run's container context, and
    they must keep working on a run that was launched before this was deployed.
    """

    def _check_run_tags(self, tags: Mapping[str, str]) -> None:
        violations = disallowed_tag_k8s_config(tags)
        if violations:
            msg = (
                "The run's dagster-k8s/config tag sets fields a run tag may not set: "
                f"{', '.join(violations)}"
            )
            raise DisallowedRunTagK8sConfigError(msg)

    def launch_run(self, context: LaunchRunContext) -> None:
        self._check_run_tags(context.dagster_run.tags)
        super().launch_run(context)

    def resume_run(self, context: ResumeRunContext) -> None:
        self._check_run_tags(context.dagster_run.tags)
        super().resume_run(context)
