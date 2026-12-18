"""Register content-file run partitions and report each run's versions.

Each run is observed twice: its text version, which the chunks follow, and its
payload version, which only the Qdrant projection follows.
"""

import polars as pl
from dagster import (
    AssetObservation,
    DefaultSensorStatus,
    MultiPartitionKey,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)

# Not exported from the top-level dagster namespace; see openedx/sensors/openedx.py.
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from ml.assets.learn_embeddings import (
    CONTENT_FILE_PAYLOAD_KEY,
    CONTENT_FILE_RUNS,
    CONTENT_FILE_TEXT_KEY,
    content_file_versions,
    unbuilt_models,
)
from ml.lib.learn_embeddings import CONTENT_FILE_SOURCES
from ol_orchestrate.lib.dagster_helpers import contains_invalid_partition_strings
from ol_orchestrate.lib.embeddings.documents import md5_hex


@sensor(
    name="learn_content_file_text_sensor",
    minimum_interval_seconds=3600,
    default_status=DefaultSensorStatus.STOPPED,
    description=(
        "Registers a learn_content_file_run partition for every course run with "
        "content files and a known resource, and reports a digest of "
        "each run's files as learn_embeddings/learn_content_file_text's data version. "
        "learn_embeddings_automation_sensor then chunks and embeds the runs "
        "whose version moved. A digest of each run's payload-only fields goes to "
        "learn_embeddings/learn_content_file_payload, which only the Qdrant "
        "projection follows."
    ),
)
def learn_content_file_text_sensor(context: SensorEvaluationContext):
    """Report every run's text and payload versions, once per change.

    The cursor is a digest of every run's version, so a tick where none changed
    and no run is new reports nothing. Observations go out only for
    runs already registered: the daemon records asset events before it adds
    partitions, so a run registered on this tick is observed on the next, and the
    cursor is cleared until then. A registered run that lost its last file is
    observed with the empty version, so its partition is rebuilt with no rows.
    """
    registered = set(
        CONTENT_FILE_RUNS.get_partition_keys(dynamic_partitions_store=context.instance)
    )
    built = []
    for source in sorted(CONTENT_FILE_SOURCES):
        unbuilt = unbuilt_models(source)
        runs_relation = CONTENT_FILE_SOURCES[source].runs_relation
        if not unbuilt:
            built.append(source)
        elif runs_relation in unbuilt:
            # Sources share the files model, so only the runs model, which is
            # each source's own, says whether the environment has the source.
            context.log.warning(
                "Skipping %s: its runs model %s is not built", source, runs_relation
            )
        else:
            # Raising here would stop every other source's runs from being
            # observed too. A skipped source's runs keep their last version, so
            # nothing is emptied while it is skipped.
            context.log.error(
                "Skipping %s: %s not built", source, ", ".join(sorted(unbuilt))
            )
    if not built:
        return SensorResult()
    versions = pl.concat(
        [content_file_versions(source, registered=registered) for source in built]
    )
    digest = md5_hex("\n".join("|".join(row) for row in versions.iter_rows()))
    # A run id is one dimension of a multi-partition key, whose separator is |.
    # Canvas run ids carry a course's free-text course code.
    valid = versions.filter(
        ~pl.col("run_readable_id").map_elements(
            contains_invalid_partition_strings, return_dtype=pl.Boolean
        )
        & ~pl.col("run_readable_id").str.contains("|", literal=True)
    )
    new_runs = sorted(set(valid["run_readable_id"]) - registered)
    if digest == context.cursor and not new_runs:
        return SensorResult()

    if valid.height < versions.height:
        context.log.warning(
            "Skipping %d course runs whose id is not a valid partition key",
            versions.height - valid.height,
        )
    observations = [
        AssetObservation(
            asset_key=asset_key,
            partition=MultiPartitionKey(
                {"etl_source": row["etl_source"], "run": row["run_readable_id"]}
            ),
            tags={DATA_VERSION_TAG: row[version]},
        )
        for row in valid.iter_rows(named=True)
        if row["run_readable_id"] in registered
        for asset_key, version in (
            (CONTENT_FILE_TEXT_KEY, "text_version"),
            (CONTENT_FILE_PAYLOAD_KEY, "payload_version"),
        )
    ]
    context.log.info(
        "Observed %d course runs, registered %d new ones",
        len(observations) // 2,
        len(new_runs),
    )
    return SensorResult(
        asset_events=observations,
        dynamic_partitions_requests=(
            [CONTENT_FILE_RUNS.build_add_request(new_runs)] if new_runs else []
        ),
        # An empty cursor matches no digest, so the next tick observes the runs
        # registered on this one.
        cursor="" if new_runs else digest,
    )
