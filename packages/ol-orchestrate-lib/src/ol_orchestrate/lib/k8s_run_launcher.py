"""A K8sRunLauncher that limits what a run can change on its pod.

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

The other source of pod config is the container context stored with the run: the
service account, image, env, secrets and volumes its code location reported over
gRPC. A code server can report another location's service account, and any
process that can write to the Dagster database can queue a run with whatever
origin it likes. So when the instance config sets code_location_service_accounts,
a run is launched with the context its code location reports now, not the stored
one, and only as the service account the instance config gives that location.

Resuming has no retry, and Dagster fails the run if it raises, so a run resumed
while its code server is down is checked against what the location last reported
to this process.

This can't stop a process that writes to the Dagster database from running code
as a code location's service account. The run worker reads its origin from the
database again when it starts (execute_run_command in dagster/_cli/api.py), so
the code pointer can change after the launch, and k8s_job_executor builds step
pods from the container context stored there.
"""

import re
from collections.abc import Mapping
from typing import Any

from dagster import Field, Map
from dagster._core.errors import (
    DagsterCodeLocationLoadError,
    DagsterUserCodeUnreachableError,
)
from dagster._core.launcher import LaunchRunContext, ResumeRunContext
from dagster._core.origin import RepositoryPythonOrigin
from dagster._core.storage.dagster_run import DagsterRun
from dagster._core.workspace.context import BaseWorkspaceRequestContext
from dagster._record import copy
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


class DisallowedRunOriginError(Exception):
    """A run's stored origin doesn't match the code location it names."""


def image_repository(image: str | None) -> str | None:
    """Drop the tag and digest from an image reference.

    :param image: The image reference, e.g. ``registry:5000/name:tag@sha256:...``.
    :returns: The reference's registry and repository name.
    :rtype: str | None
    """
    if image is None:
        return None
    name = image.partition("@")[0]
    registry, slash, last = name.rpartition("/")
    return f"{registry}{slash}{last.partition(':')[0]}"


def origin_mismatches(
    stored: RepositoryPythonOrigin, reported: RepositoryPythonOrigin
) -> list[str]:
    """List how a run's stored origin differs from what its code location reports.

    The image tag may differ, because a run can wait in the queue, or be resumed,
    across a deploy of its code location. The container context isn't compared for
    the same reason (it carries the image tag in its env): the launcher replaces it.

    :param stored: The origin stored with the run.
    :param reported: The origin the code location reports now.
    :returns: The names of the fields that differ, empty when there are none.
    :rtype: list[str]
    """
    mismatches = [
        field
        for field in ("executable_path", "code_pointer", "entry_point")
        if getattr(stored, field) != getattr(reported, field)
    ]
    if image_repository(stored.container_image) != image_repository(
        reported.container_image
    ):
        mismatches.append("container_image")
    return mismatches


class TagRestrictedK8sRunLauncher(K8sRunLauncher):
    """K8sRunLauncher that refuses runs that set pod config they shouldn't.

    The checks run on launch and resume only. terminate, check_run_worker_health
    and get_run_worker_debug_info also build the run's container context, and
    they must keep working on a run that was launched before this was deployed.

    :param code_location_service_accounts: The service account each code
        location's runs use, by location name. A run from any other location is
        refused. Unset, the run's origin isn't checked.
    """

    def __init__(
        self,
        *args: Any,
        code_location_service_accounts: Mapping[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._code_location_service_accounts = code_location_service_accounts
        # What each (code location, repository) last reported.
        self._reported_origins: dict[tuple[str, str], RepositoryPythonOrigin] = {}

    @classmethod
    def config_type(cls) -> dict[str, Any]:
        return {
            **super().config_type(),
            "code_location_service_accounts": Field(
                Map(str, str, key_label_name="code_location"),
                is_required=False,
                description=(
                    "The Kubernetes service account each code location's runs use."
                    " Set, a run is refused unless its code location is listed and"
                    " reports that account."
                ),
            ),
        }

    def _checked_run(
        self,
        run: DagsterRun,
        workspace: BaseWorkspaceRequestContext | None,
        *,
        resuming: bool = False,
    ) -> DagsterRun:
        """Check a run and return it as it should be launched."""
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
        if self._code_location_service_accounts is None:
            return run
        return self._run_with_checked_origin(
            run, workspace, self._code_location_service_accounts, resuming=resuming
        )

    def _run_with_checked_origin(
        self,
        run: DagsterRun,
        workspace: BaseWorkspaceRequestContext | None,
        service_accounts: Mapping[str, str],
        *,
        resuming: bool,
    ) -> DagsterRun:
        if (
            run.remote_job_origin is None
            or run.job_code_origin is None
            or workspace is None
        ):
            msg = "The run has no code location to check its origin against"
            raise DisallowedRunOriginError(msg)
        location_name = run.remote_job_origin.location_name
        if location_name not in service_accounts:
            msg = f"No service account is configured for code location {location_name}"
            raise DisallowedRunOriginError(msg)

        repository_name = run.remote_job_origin.repository_origin.repository_name
        reported = self._reported_origin(
            workspace, location_name, repository_name, resuming=resuming
        )
        stored = run.job_code_origin.repository_origin
        if mismatches := origin_mismatches(stored, reported):
            msg = (
                f"The run's origin differs from code location {location_name}'s: "
                f"{', '.join(mismatches)}"
            )
            raise DisallowedRunOriginError(msg)

        run = copy(
            run,
            job_code_origin=run.job_code_origin._replace(
                repository_origin=stored._replace(
                    container_context=reported.container_context
                )
            ),
        )
        expected = service_accounts[location_name]
        if (accounts := self._service_accounts(run)) != {expected}:
            msg = (
                f"Code location {location_name}'s runs use {expected}, but this one "
                f"would use {', '.join(sorted(accounts)) or 'none'}"
            )
            raise DisallowedRunOriginError(msg)
        return run

    def _reported_origin(
        self,
        workspace: BaseWorkspaceRequestContext,
        location_name: str,
        repository_name: str,
        *,
        resuming: bool,
    ) -> RepositoryPythonOrigin:
        """Get the origin a code location reports for one of its repositories."""
        key = (location_name, repository_name)
        try:
            location = workspace.get_code_location(location_name)
            reported = location.get_repository_python_origin(repository_name)
        except (DagsterCodeLocationLoadError, DagsterUserCodeUnreachableError):
            # The queue daemon retries a launch (max_user_code_failure_retries).
            if not resuming or key not in self._reported_origins:
                raise
            return self._reported_origins[key]
        if reported is None:
            msg = f"Code location {location_name} has no repository {repository_name}"
            raise DisallowedRunOriginError(msg)
        self._reported_origins[key] = reported
        return reported

    def _service_accounts(self, run: DagsterRun) -> set[str]:
        """Every service account named in the pod config the run would launch with."""
        # K8sContainerContext folds its service_account_name into this section.
        pod_spec = self.get_container_context_for_run(
            run
        ).run_k8s_config.pod_spec_config
        # service_account is Kubernetes' deprecated name for the same field.
        fields = ("service_account_name", "service_account")
        return {str(pod_spec[field]) for field in fields if field in pod_spec}

    def launch_run(self, context: LaunchRunContext) -> None:
        run = self._checked_run(context.dagster_run, context.workspace)
        super().launch_run(context._replace(dagster_run=run))

    def resume_run(self, context: ResumeRunContext) -> None:
        run = self._checked_run(context.dagster_run, context.workspace, resuming=True)
        super().resume_run(context._replace(dagster_run=run))
