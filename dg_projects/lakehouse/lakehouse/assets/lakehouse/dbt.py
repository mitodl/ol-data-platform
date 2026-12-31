import json
import os
from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import Any

from dagster import (
    AssetCheckSeverity,
    AssetDep,
    AssetExecutionContext,
    AssetSpec,
    AutomationCondition,
    Config,
    OpExecutionContext,
    build_column_schema_change_checks,
    job,
    op,
)
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliInvocation,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)
from dagster_dbt.asset_utils import DAGSTER_DBT_UNIQUE_ID_METADATA_KEY
from ol_orchestrate.lib.automation_policies import dbt_upstream_or_code_changes
from ol_orchestrate.lib.constants import DAGSTER_ENV
from pydantic import Field

from lakehouse.lib.dbt_environment import (
    DATA_LAKE_ENV,
    DBT_AUTOMATION_ENABLED,
    DBT_TARGET,
    SKIP_UNIT_TESTS_ARGS,
    STARROCKS_IS_LOCAL,
    dbt_cli_vars,
    dbt_manifest_target_path,
    dbt_target_reads_vault_login,
    problem_submission_lookback_vars,
)
from lakehouse.lib.history_load_guard import allowed_delete_snapshots
from lakehouse.lib.keyset_snapshots import (
    dbt_automation_condition,
    snapshot_keyset_key,
)
from lakehouse.lib.openmetadata_domains import assign_domains, load_domain_rules
from lakehouse.lib.stale_descendant_tests import (
    stale_descendant_test_names,
    unselected_model_test_names,
)
from lakehouse.lib.starrocks_dbt import starrocks_credentials
from lakehouse.lib.surrogate_key_drift import (
    SURROGATE_KEY_STATE_ARTIFACT,
    SurrogateKeyDrift,
    detect_drift,
    full_refresh_build_args,
)
from lakehouse.resources.dbt_s3_artifacts import DbtS3ArtifactsResource
from lakehouse.resources.starrocks import StarRocksResource

DBT_REPO_DIR = (
    Path(__file__).parents[5].joinpath("src/ol_dbt")
    if DAGSTER_ENV == "dev"
    else Path("/opt/dbt")
)

OPENMETADATA_DOMAINS_PATH = DBT_REPO_DIR / "openmetadata_domains.yml"
# ol-infrastructure's om-ingest-domains job reads this name.
OPENMETADATA_DOMAIN_RULES_ARTIFACT = "openmetadata_domains.json"

dbt_project = DbtProject(
    project_dir=DBT_REPO_DIR,
    target=DBT_TARGET,
    target_path=dbt_manifest_target_path(DBT_TARGET, DAGSTER_ENV),
)
dbt_project.prepare_if_dev()

# A deployed StarRocks target has no static login in the pod: every dbt
# invocation this project spawns needs a Vault login first. ci and qa build on
# StarRocks; dev and production follow when DBT_TARGET_MAP moves them off
# Trino. In dev the `starrocks` resource is the local root login, so a
# developer pointing DAGSTER_DBT_TARGET at a deployed profile keeps the
# DBT_STARROCKS_* they exported (bin/starrocks-auth) rather than having it
# replaced.
DBT_TARGET_NEEDS_VAULT_LOGIN = not STARROCKS_IS_LOCAL and dbt_target_reads_vault_login(
    DBT_REPO_DIR / "profiles.yml", DBT_TARGET
)


def dbt_credentials(starrocks: StarRocksResource) -> AbstractContextManager[None]:
    """Wrap the spawn of a dbt invocation that may need StarRocks credentials.

    Exports a fresh Vault login when the target reads one and does nothing
    otherwise (Trino, whose profile reads a static login from the pod, or a
    profile with its own login). Wrap only the ``.cli()`` call; see
    `starrocks_credentials`.
    """
    return (
        starrocks_credentials(starrocks)
        if DBT_TARGET_NEEDS_VAULT_LOGIN
        else nullcontext()
    )


def dbt_vars(**extra: Any) -> list[str]:
    """Return the ``--vars`` for an invocation in this environment (`dbt_cli_vars`)."""
    return dbt_cli_vars(extra, DAGSTER_ENV, os.getenv("DBT_SCHEMA_SUFFIX", "dev"))


class DbtBuildConfig(Config):
    """Run config for one dbt build, never a default."""

    raw_history_allow_deletes: list[str] = Field(
        default_factory=list,
        description=(
            "Raw history snapshots (or their raw tables) whose delete guard this "
            "run lets through, for a deliberate mass delete such as a loader "
            "cutover. Each has to be a delete-recording snapshot the run builds. "
            "Compare the guard's logged count with the expected deletes first. "
            "Run this before rerunning the load check with allow_short: a "
            "passing check starts an automation run without this config, which "
            "the guard fails."
        ),
    )
    problem_submission_lookback_days: int | None = Field(
        default=None,
        # The default in dbt_project.yml. A shorter lookback skips late submissions
        # that no later default run may reach.
        ge=14,
        description=(
            "How many days before its newest stored submission this run reads "
            "back, to recover ones that arrived late. Select "
            "tfact_studentmodule_problems and tfact_problem_events together: the "
            "second only looks for the recovered rows as far back as this run "
            "tells it to. Unset uses the default in dbt_project.yml."
        ),
    )


# Built once and reused rather than reconstructed for every dbt node. None
# outside DBT_AUTOMATION_ENVIRONMENTS -- see that declaration for why the
# condition, and not dbt_automation_sensor's default_status, is what actually
# holds an environment closed.
_DBT_AUTOMATION_CONDITION = (
    dbt_upstream_or_code_changes() if DBT_AUTOMATION_ENABLED else None
)


class DbtAutomationTranslator(DagsterDbtTranslator):
    def get_asset_spec(
        self,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: DbtProject | None,
    ) -> AssetSpec:
        """Add the keyset that a keyset-filtered history snapshot reads."""
        spec = super().get_asset_spec(manifest, unique_id, project)
        # Sources are under manifest["sources"], not "nodes".
        if unique_id not in manifest["nodes"]:
            return spec
        keyset = snapshot_keyset_key(manifest["nodes"][unique_id], DATA_LAKE_ENV)
        return spec.merge_attributes(deps=[AssetDep(keyset)]) if keyset else spec

    def get_automation_condition(
        self,
        dbt_resource_props: Mapping[str, Any],
    ) -> AutomationCondition | None:
        return dbt_automation_condition(
            dbt_resource_props, DATA_LAKE_ENV, _DBT_AUTOMATION_CONDITION
        )

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        """
        Extract the group name from the schema configuration in the dbt resource
        properties.
        """
        return dbt_resource_props.get("config", {}).get("schema", None)


def _surrogate_key_drift(
    context: AssetExecutionContext, dbt_s3_artifacts: DbtS3ArtifactsResource
) -> SurrogateKeyDrift | None:
    """Compare this image's surrogate keys against the last build's, or None.

    None means the check is unavailable, not that nothing drifted — without the
    artifacts bucket there is nowhere to keep the baseline, so there is nothing
    to compare against and nothing to record afterwards.

    The parsed manifest is decoded here (rather than through
    ``load_manifest``) because the hash inputs come from each node's
    ``raw_code``, which the registry deliberately does not retain.
    """
    if not dbt_s3_artifacts.s3_bucket:
        context.log.warning(
            "DBT_ARTIFACTS_S3_BUCKET is not configured; surrogate-key drift cannot be "
            "detected. A re-keyed dimension will silently orphan the FKs its "
            "incremental descendants hold."
        )
        return None
    manifest = json.loads(dbt_project.manifest_path.read_text())
    previous = dbt_s3_artifacts.read_json_artifact(
        SURROGATE_KEY_STATE_ARTIFACT, context
    )
    return detect_drift(manifest, previous)


def _selected_unique_ids(context: AssetExecutionContext) -> set[str]:
    """Return the dbt unique ids of the nodes this run selects."""
    return {
        context.assets_def.get_asset_spec(key).metadata[
            DAGSTER_DBT_UNIQUE_ID_METADATA_KEY
        ]
        for key in context.selected_asset_keys
    }


def _stale_descendant_test_args(context: AssetExecutionContext) -> list[str]:
    """``--exclude`` the tests this run would hold against tables it is not building.

    Empty for a run of the whole asset: every descendant is rebuilt in the same
    invocation, so nothing it tests is stale.

    Without the automation sensor nothing builds the models outside the
    selection, so there every test attached to one of them is excluded.

    A check the run selected is never excluded, so this only works for a job
    whose selection leaves out the checks on unselected assets (see
    ``dbt_job_target``). A bare ``build_dbt_asset_selection`` selects them.
    """
    if not context.is_subset:
        return []
    selected = _selected_unique_ids(context)
    test_names = (
        stale_descendant_test_names
        if DBT_AUTOMATION_ENABLED
        else unselected_model_test_names
    )
    tests = test_names(
        json.loads(dbt_project.manifest_path.read_text()),
        selected,
        keep={key.name for key in context.selected_asset_check_keys},
    )
    if not tests:
        return []
    context.log.info(
        "Skipping %d test(s) attached to models this run does not rebuild: %s",
        len(tests),
        ", ".join(tests),
    )
    return ["--exclude", " ".join(tests)]


def _allow_deletes_vars(
    context: AssetExecutionContext, config: DbtBuildConfig
) -> dict[str, list[str]]:
    """Return the ``raw_history_allow_deletes`` var for this run, or nothing.

    Resolved against the snapshots the run selects, so a name that would allow
    nothing fails the run before dbt starts.
    """
    if not config.raw_history_allow_deletes:
        return {}
    nodes = json.loads(dbt_project.manifest_path.read_text())["nodes"]
    snapshots = allowed_delete_snapshots(
        config.raw_history_allow_deletes,
        [nodes[unique_id] for unique_id in _selected_unique_ids(context)],
    )
    context.log.warning(
        "Letting raw_history_delete_guard pass this run's deletes for: %s",
        ", ".join(snapshots),
    )
    return {"raw_history_allow_deletes": snapshots}


def _models_built_by(invocation: DbtCliInvocation) -> set[str]:
    """Names of the models a finished invocation actually built.

    Read from run_results rather than from the asset selection: this asset is a
    subset build, and run_results is the only record of which models the subset
    resolved to.
    """
    results = invocation.get_artifact("run_results.json")["results"]
    return {
        result["unique_id"].split(".")[-1]
        for result in results
        if result["unique_id"].startswith("model.")
    }


def _repair_surrogate_key_drift(  # noqa: PLR0913
    context: AssetExecutionContext,
    dbt: DbtCliResource,
    starrocks: StarRocksResource,
    drift: SurrogateKeyDrift,
    built: set[str],
    build_vars: list[str],
) -> bool:
    """Rebuild the incremental models whose FKs this build's re-key invalidated.

    Returns whether the drift is now fully handled, which is the caller's cue
    to record the new key state. False leaves the previous state in place so
    the next run re-detects and finishes the job; raising (a failed repair
    build) has the same effect, since the caller never gets to the write.

    Runs *after* the main build, not before: the repair has to read the
    dimension's new keys, and those only exist once the build that regenerates
    them has run. Running first would rebuild the fact tables against the
    previous keys and orphan them all over again.

    Invoked without a Dagster context so it emits no second materialization for
    assets the main build already reported, and so its explicit ``--select``
    is not merged with the context's own selection.

    Without automation the repair refreshes only models the main build built,
    so it excludes the same tests the main build did:
    otherwise dbt's eager test selection runs relationships tests attached to
    models no job builds there, e.g. tfact_enrollment_order's test on
    tfact_enrollment. With automation it refreshes facts outside the run, whose
    own tests that exclusion would drop, so it runs them all.
    """
    models, complete = drift.resolved_against(built, automated=DBT_AUTOMATION_ENABLED)
    if models:
        context.log.info(
            "Surrogate-key drift since the last build -- rebuilding the affected "
            "incremental models from scratch so their foreign keys match the "
            "regenerated dimension (models that set full_refresh_unless_production "
            "build incrementally in production): %s",
            drift.describe(),
        )
        with dbt_credentials(starrocks):
            repair = dbt.cli(
                [
                    *full_refresh_build_args(models, build_vars),
                    *(
                        []
                        if DBT_AUTOMATION_ENABLED
                        else _stale_descendant_test_args(context)
                    ),
                ],
                raise_on_error=True,
            )
        repair.wait()
    unbuilt = sorted(set(drift.models) - set(models))
    if complete and unbuilt:
        context.log.warning(
            "Surrogate-key drift left unrepaired in models this job does not build, "
            "recorded as handled because no automation will build them: %s. "
            "Build them with --full-refresh, not incrementally.",
            ", ".join(unbuilt),
        )
    if not complete:
        context.log.warning(
            "This run did not build every model the surrogate-key drift touches, so "
            "the key state is not being recorded -- the next run will re-detect and "
            "finish the repair. Re-keyed models it did not build: %s",
            ", ".join(sorted({f.ancestor for f in drift.findings} - built)),
        )
    return complete


def assign_openmetadata_domains(
    context: AssetExecutionContext | OpExecutionContext,
    target_path: Path,
    dbt_s3_artifacts: DbtS3ArtifactsResource,
) -> None:
    """Fill in each node's OpenMetadata domain in target_path/manifest.json.

    Rewrites the file in place, so call it only on an invocation's own target
    directory, and only before uploading the manifest for OpenMetadata.

    Also uploads the rules beside it, for ol-infrastructure's om-ingest-domains
    job, which applies them to the lake tables dbt does not declare.
    """
    rules = load_domain_rules(OPENMETADATA_DOMAINS_PATH)
    manifest_path = target_path / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    counts, unassigned = assign_domains(manifest, rules)
    manifest_path.write_text(json.dumps(manifest))
    dbt_s3_artifacts.write_json_artifact(
        OPENMETADATA_DOMAIN_RULES_ARTIFACT, rules.model_dump(), context
    )
    context.log.info(
        "OpenMetadata domains in the manifest: %s",
        ", ".join(f"{domain}={n}" for domain, n in sorted(counts.items())),
    )
    if unassigned:
        context.log.warning(
            "%d dbt nodes match no rule in %s and have no OpenMetadata domain: %s",
            len(unassigned),
            OPENMETADATA_DOMAINS_PATH.name,
            ", ".join(unassigned),
        )


def upload_build_artifacts(
    context: AssetExecutionContext,
    dbt_s3_artifacts: DbtS3ArtifactsResource,
    invocation: DbtCliInvocation,
    artifacts: Sequence[str] = ("run_results.json",),
) -> None:
    """Upload a build's artifacts so OpenMetadata can ingest its outcomes.

    run_results.json is stored at a per-run versioned S3 key, so every
    incremental and full run is kept. Called whether or not the build succeeded.

    catalog.json is NOT generated here: producing it recompiles the whole
    project and queries every relation, which is far too expensive to repeat on
    each incremental subset build. That work lives in the dedicated
    `dbt_docs_artifacts_job`, which runs on a daily schedule and uploads the
    DBT_TARGET manifest.json with it.
    """
    if DAGSTER_ENV == "dev":
        return
    if not dbt_s3_artifacts.s3_bucket:
        context.log.warning(
            "DBT_ARTIFACTS_S3_BUCKET is not configured; dbt artifacts will "
            "not be uploaded to S3 for OpenMetadata ingestion."
        )
        return
    # dbt writes run_results.json once it has run its nodes, so a build that
    # died before that (e.g. a parse error) leaves none behind.
    written = [
        artifact
        for artifact in artifacts
        if (invocation.target_path / artifact).exists()
    ]
    if missing := sorted(set(artifacts) - set(written)):
        context.log.warning(
            "dbt build did not produce %s; not uploaded for OpenMetadata.",
            ", ".join(missing),
        )
    results = [artifact for artifact in written if artifact != "manifest.json"]
    dbt_s3_artifacts.upload_artifacts(invocation.target_path, results, context)
    # Last, so a broken domain rules file cannot cost the run its test results.
    if "manifest.json" in written:
        assign_openmetadata_domains(context, invocation.target_path, dbt_s3_artifacts)
        dbt_s3_artifacts.upload_artifacts(
            invocation.target_path, ["manifest.json"], context
        )


def upload_build_artifacts_best_effort(
    context: AssetExecutionContext,
    dbt_s3_artifacts: DbtS3ArtifactsResource,
    invocation: DbtCliInvocation,
    artifacts: Sequence[str] = ("run_results.json",),
) -> None:
    """Upload a build's artifacts, logging an upload error and not raising it.

    For the exits where something else has to decide the run's outcome: a
    failed build has its own error to report, and an upload that fails on top
    of it must not be raised in its place.
    """
    try:
        upload_build_artifacts(context, dbt_s3_artifacts, invocation, artifacts)
    except Exception:
        context.log.exception("Could not upload the dbt build's artifacts")


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    # Complementary partition with dbt_starrocks.py's starrocks_dbt_assets: tag a
    # model `starrocks` to move it from this DBT_TARGET asset set into that
    # default_catalog one without touching either Python asset definition.
    exclude="tag:starrocks",
    dagster_dbt_translator=DbtAutomationTranslator(
        settings=DagsterDbtTranslatorSettings(enable_code_references=True)
    ),
)
def full_dbt_project(
    context: AssetExecutionContext,
    config: DbtBuildConfig,
    dbt: DbtCliResource,
    dbt_s3_artifacts: DbtS3ArtifactsResource,
    starrocks: StarRocksResource,
):
    build_vars = dbt_vars(
        **_allow_deletes_vars(context, config),
        **problem_submission_lookback_vars(config.problem_submission_lookback_days),
    )

    drift = _surrogate_key_drift(context, dbt_s3_artifacts)

    with dbt_credentials(starrocks):
        build_invocation = dbt.cli(
            [
                "build",
                *SKIP_UNIT_TESTS_ARGS,
                *_stale_descendant_test_args(context),
                *build_vars,
            ],
            context=context,
        )
    # stream() raises once dbt exits non-zero, so the upload has to happen on
    # the failure path too: a build with a failing test is the one whose results
    # OpenMetadata most needs, and it never reaches the line after the try.
    try:
        yield from (
            build_invocation.stream().fetch_column_metadata().fetch_row_counts()
        )

        if drift is not None and _repair_surrogate_key_drift(
            context,
            dbt,
            starrocks,
            drift,
            _models_built_by(build_invocation),
            build_vars,
        ):
            dbt_s3_artifacts.write_json_artifact(
                SURROGATE_KEY_STATE_ARTIFACT, drift.current_state, context
            )
    except BaseException:
        upload_build_artifacts_best_effort(context, dbt_s3_artifacts, build_invocation)
        raise
    upload_build_artifacts(context, dbt_s3_artifacts, build_invocation)


@op(description="Generate dbt docs artifacts and upload them to S3 for OpenMetadata.")
def generate_dbt_docs_artifacts(
    context: OpExecutionContext,
    dbt: DbtCliResource,
    dbt_s3_artifacts: DbtS3ArtifactsResource,
    starrocks: StarRocksResource,
) -> None:
    if not dbt_s3_artifacts.s3_bucket:
        context.log.warning(
            "DBT_ARTIFACTS_S3_BUCKET is not configured; dbt docs artifacts will "
            "not be uploaded to S3 for OpenMetadata ingestion."
        )
        return

    # Run without a Dagster context so it covers the full project (not just a
    # selected subset) and doesn't emit redundant asset materialization events.
    with dbt_credentials(starrocks):
        docs_invocation = dbt.cli(["docs", "generate"], raise_on_error=False)
    docs_invocation.wait()

    # manifest.json and catalog.json are deduplicated by content hash, so they are
    # only re-uploaded when their content has actually changed.
    artifacts = ["manifest.json"]
    if (docs_invocation.target_path / "catalog.json").exists():
        artifacts.append("catalog.json")
    else:
        context.log.warning(
            "dbt docs generate did not produce catalog.json; "
            "it will be omitted from the OpenMetadata artifact upload"
        )

    assign_openmetadata_domains(context, docs_invocation.target_path, dbt_s3_artifacts)
    dbt_s3_artifacts.upload_artifacts(docs_invocation.target_path, artifacts, context)


@job(description="Regenerate dbt docs artifacts for OpenMetadata on a schedule.")
def dbt_docs_artifacts_job() -> None:
    generate_dbt_docs_artifacts()


# ---------------------------------------------------------------------------
# Runtime trust: freshness + column-schema-change signals on the dimensional layer.
#
# dagster-dbt already hoists every dbt test (including the dbt_expectations suite)
# into Dagster asset checks automatically, so those are NOT reimplemented here.
# These add the two runtime signals dbt tests cannot express, on the declared
# contract boundary (models/dimensional, see models/dimensional/README.md):
#   1. freshness      — has each dimensional table actually rebuilt recently?
#                       (a FreshnessPolicy, which definitions.py attaches since
#                       it needs the data contracts)
#   2. schema change  — did a table's column set/types drift between builds?
#
# The dimensional layer is the group whose asset-key first path component is
# "dimensional" (dbt config schema == group name; same selector definitions.py
# already uses to build the Superset datasets).
# ---------------------------------------------------------------------------
DIMENSIONAL_GROUP = "dimensional"

dimensional_asset_keys = [
    key for key in full_dbt_project.keys if key.path[0] == DIMENSIONAL_GROUP
]

# Column-schema-change checks compare each build's recorded TableSchema against
# the previous one; viable because full_dbt_project attaches column metadata via
# .fetch_column_metadata(). They ride along with the dimensional assets' runs.
# Guarded against an unparsed/empty manifest (the builder rejects empty input).
if dimensional_asset_keys:
    dimensional_schema_change_checks = build_column_schema_change_checks(
        assets=dimensional_asset_keys,
        severity=AssetCheckSeverity.WARN,
    )
else:
    dimensional_schema_change_checks = []


@op(
    description=(
        "Run `dbt source freshness` and upload sources.json to S3 for OpenMetadata."
    )
)
def check_dbt_source_freshness(
    context: OpExecutionContext,
    dbt: DbtCliResource,
    dbt_s3_artifacts: DbtS3ArtifactsResource,
    starrocks: StarRocksResource,
) -> None:
    # `source freshness` emits warn/error states per source; don't fail the Dagster
    # run on a stale source (raise_on_error=False) so the schedule keeps producing
    # the signal. sources.json carries the per-source status for OpenMetadata.
    with dbt_credentials(starrocks):
        freshness_invocation = dbt.cli(["source", "freshness"], raise_on_error=False)
    freshness_invocation.wait()

    if not dbt_s3_artifacts.s3_bucket:
        context.log.warning(
            "DBT_ARTIFACTS_S3_BUCKET is not configured; dbt source freshness results "
            "will not be uploaded to S3 for OpenMetadata ingestion."
        )
        return

    if (freshness_invocation.target_path / "sources.json").exists():
        dbt_s3_artifacts.upload_artifacts(
            freshness_invocation.target_path, ["sources.json"], context
        )
    else:
        context.log.warning(
            "dbt source freshness did not produce sources.json; "
            "nothing to upload for OpenMetadata."
        )


@job(description="Run dbt source freshness for configured sources on a schedule.")
def dbt_source_freshness_job() -> None:
    check_dbt_source_freshness()
