"""Smokechecks of the learn_v1 vectors against the points in Learn's collections.

The platform's point ids are Learn's, so a partition's chunks are read back from
Learn's ``content_files`` collection by id, and the run's points there are listed
to find the ones the platform lacks. Text and checksum mismatches are expected for
mitxonline and xpro OLX files, whose text the platform approximates, and for
Canvas PDFs, which Learn's legacy ETL reads with an OCR model
(docs/learn_embedding_config.md), so they only warn. Both sides embed a chunk
with Learn's text with text-embedding-3-large, Learn through OpenAI and the
platform through Azure OpenAI, and the two return slightly different vectors of
one text. A few vectors under ``MIN_COSINE_SIMILARITY`` are that noise and warn,
with the lowest points named. It is an error when a vector is under
``FLOOR_COSINE_SIMILARITY``, so is taken as not one of its text, or when a model's
vectors are under ``MIN_COSINE_SIMILARITY`` too often to be noise
(``SYSTEMATIC_MIN_CHUNKS`` and ``SYSTEMATIC_SHARE``), so the two sides embed
differently.

The checks have no automation condition, so they run with every materialization
of their asset: automation's, backfills' and the UI's.

The coverage asset counts every point of Learn's content-file collection and the
platform's by category, for the categories the per-run checks never see. It has
its own group, so materializing the embedding group does not start it.

All of them read Learn's cluster through the ``learn_qdrant`` resource, which dev
has no access to, so :func:`learn_parity_definitions` defines them only outside
dev.
"""

import os
from functools import partial

import polars as pl
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    AssetsDefinition,
    ConfigurableResource,
    MaterializeResult,
    MetadataValue,
    asset,
    asset_check,
)
from ml.assets.learn_embeddings import (
    CONTENT_FILE_CHUNKS_KEY,
    CONTENT_FILE_PARTITIONS,
    CONTENT_FILE_VECTORS_KEY,
    GROUP_NAME,
    LAYER,
    TOPIC_CHUNKS_KEY,
    TOPIC_VECTORS_KEY,
    partition_run,
)
from ml.lib.learn_embeddings import (
    CHUNK_SCHEMA,
    CONTENT_FILE_SOURCES,
    LEARN_MODEL_ID,
    VECTOR_SCHEMA,
    strategies,
)
from ml.lib.learn_parity import (
    COVERAGE_COUNT_SCHEMA,
    FLOOR_COSINE_SIMILARITY,
    MIN_COSINE_SIMILARITY,
    ParityReport,
    collection_coverage,
    compare_with_learn,
    content_file_run_filter,
    dense_vector_size,
    point_counts_by_category,
    retrieve_points,
    scroll_point_ids,
)
from ml.lib.warehouse import require_rows, require_table
from ml.resources.learn_vectors import LearnVectorsResource
from ol_orchestrate.lib.embeddings.learn import (
    LEARN_CONTENT_FILES_COLLECTION,
    LEARN_TOPICS_COLLECTION,
)
from ol_orchestrate.lib.embeddings.strategy import EmbeddingStrategy
from ol_orchestrate.resources.embeddings import QdrantResource
from ol_orchestrate.resources.secrets.vault import Vault

LEARN_V1_CONTENT_FILES_ID = "learn_v1_content_files"
LEARN_V1_TOPICS_ID = "learn_v1_topics"


def platform_chunks(
    chunks: pl.DataFrame, vectors: pl.DataFrame, strategy: EmbeddingStrategy
) -> pl.DataFrame:
    """Return a strategy's chunks with their vectors, null where there is none.

    :param chunks: chunk rows
    :param vectors: vector rows of the same chunks
    :param strategy: the strategy
    :returns: ``point_id``, ``chunk_text``, ``text_checksum``, ``vector`` and
        ``model_id`` rows
    :rtype: pl.DataFrame
    """
    return (
        chunks.filter(pl.col("chunker_id") == strategy.chunker.chunker_id)
        .select("chunk_key", "point_id", "chunk_text", "text_checksum")
        .join(
            vectors.filter(pl.col("strategy_id") == strategy.strategy_id).select(
                "chunk_key", "vector", "model_id"
            ),
            on="chunk_key",
            how="left",
        )
    )


def _report_metadata(report: ParityReport) -> dict[str, MetadataValue]:
    metadata: dict[str, MetadataValue] = {
        "platform_chunks": MetadataValue.int(report.platform_chunks),
        "platform_chunks_without_vector": MetadataValue.int(
            report.platform_chunks_without_vector
        ),
        "learn_points": MetadataValue.int(report.learn_points),
        "matched_ids": MetadataValue.int(report.matched_ids),
        "missing_in_learn": MetadataValue.int(report.missing_in_learn),
        "missing_on_platform": MetadataValue.int(report.missing_on_platform),
        "text_matches": MetadataValue.int(report.text_matches),
        "learn_points_without_vector": MetadataValue.int(
            report.learn_points_without_vector
        ),
        "compared_vectors": MetadataValue.int(report.compared_vectors),
        "below_min_cosine": MetadataValue.int(report.below_threshold),
        "min_cosine_threshold": MetadataValue.float(MIN_COSINE_SIMILARITY),
        "below_floor_cosine": MetadataValue.int(report.below_floor),
        "floor_cosine_threshold": MetadataValue.float(FLOOR_COSINE_SIMILARITY),
        "platform_vector_size": MetadataValue.int(report.platform_vector_size),
        "vector_length_mismatches": MetadataValue.int(report.vector_length_mismatches),
    }
    if report.learn_vector_size is not None:
        metadata["learn_vector_size"] = MetadataValue.int(report.learn_vector_size)
    if report.checksum_matches is not None:
        metadata["checksum_matches"] = MetadataValue.int(report.checksum_matches)
    # By the model that produced the platform's vector, so vectors imported from
    # Learn, which match Learn's by construction, do not hide the others.
    for model_id, stats in report.cosine_by_model.items():
        metadata[f"{model_id}/compared_vectors"] = MetadataValue.int(stats.compared)
        metadata[f"{model_id}/below_min_cosine"] = MetadataValue.int(
            stats.below_threshold
        )
        if stats.minimum is not None and stats.p50 is not None:
            metadata[f"{model_id}/cosine_min"] = MetadataValue.float(stats.minimum)
            metadata[f"{model_id}/cosine_p50"] = MetadataValue.float(stats.p50)
        if stats.lowest:
            metadata[f"{model_id}/lowest_cosine_points"] = MetadataValue.json(
                dict(stats.lowest)
            )
        if stats.non_finite:
            metadata[f"{model_id}/non_finite_cosine_points"] = MetadataValue.json(
                list(stats.non_finite)
            )
    return metadata


def _below_threshold(report: ParityReport) -> str:
    return (
        f"{report.below_threshold} chunks with Learn's text have a vector, not "
        f"from {report.reference_model_id}, under {MIN_COSINE_SIMILARITY} cosine "
        "similarity to Learn's"
    )


def _error_reasons(report: ParityReport) -> list[str]:
    reasons = []
    if report.size_differs:
        reasons.append(
            f"Learn's dense vectors are {report.learn_vector_size} long and the "
            f"platform's {report.platform_vector_size}"
        )
    if report.below_floor:
        reasons.append(
            f"{report.below_floor} chunks with Learn's text have a vector under "
            f"{FLOOR_COSINE_SIMILARITY} cosine similarity to Learn's, so not one of "
            "that text"
        )
    reasons.extend(
        f"{stats.below_threshold} of the {stats.compared} {model_id} vectors of "
        f"chunks with Learn's text are under {MIN_COSINE_SIMILARITY} cosine "
        "similarity to Learn's, too many to be the providers' noise"
        for model_id, stats in report.models_embedding_differently.items()
    )
    if report.vector_length_mismatches:
        reasons.append(
            f"{report.vector_length_mismatches} have a vector of another length "
            "than Learn's"
        )
    return reasons


def check_result(report: ParityReport) -> AssetCheckResult:
    """Fail with ERROR for vectors that differ beyond the providers' noise, WARN
    for that noise and other gaps.

    :param report: the comparison
    :rtype: AssetCheckResult
    """
    metadata = _report_metadata(report)
    if report.vectors_differ:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            description="; ".join(_error_reasons(report)),
            metadata=metadata,
        )
    if report.points_differ:
        sentences = []
        if report.below_threshold:
            sentences.append(
                f"{_below_threshold(report)}, none under {FLOOR_COSINE_SIMILARITY}, "
                "so taken as the providers' noise (the points are in "
                "<model>/lowest_cosine_points)."
            )
        if report.entries_differ:
            sentences.append("Some points, texts or checksums differ from Learn's.")
        description = " ".join(sentences)
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.WARN,
            description=description,
            metadata=metadata,
        )
    return AssetCheckResult(passed=True, metadata=metadata)


@asset_check(
    asset=CONTENT_FILE_VECTORS_KEY,
    name="matches_learn_qdrant",
    partitions_def=CONTENT_FILE_PARTITIONS,
    additional_deps=[CONTENT_FILE_CHUNKS_KEY],
    description=(
        "Compares one course run's learn_v1_content_files chunks and vectors with "
        "the points in Learn's content_files collection: ids, texts, checksums and "
        "the cosine similarity of the vectors of chunks whose text matches."
    ),
)
def content_file_vectors_match_learn(
    context: AssetCheckExecutionContext, learn_qdrant: QdrantResource
) -> AssetCheckResult:
    """Compare one course run's chunks with Learn's points for the run."""
    etl_source, run = partition_run(context.multi_partition_key)
    in_partition = {"etl_source": etl_source, "run_readable_id": run}
    strategy = strategies()[LEARN_V1_CONTENT_FILES_ID]
    platform = platform_chunks(
        require_rows(
            LAYER,
            CONTENT_FILE_CHUNKS_KEY.path[-1],
            CHUNK_SCHEMA.names(),
            **in_partition,
        ),
        require_rows(
            LAYER,
            CONTENT_FILE_VECTORS_KEY.path[-1],
            VECTOR_SCHEMA.names(),
            **in_partition,
        ),
        strategy,
    )
    client = learn_qdrant.get_client()
    collection = learn_qdrant.collection_name(LEARN_CONTENT_FILES_COLLECTION)
    vector_name = LEARN_CONTENT_FILES_COLLECTION.dense_vector_name
    fetch = partial(
        retrieve_points,
        client,
        collection,
        text_field="chunk_content",
        checksum_field="checksum",
        vector_name=vector_name,
    )
    source = CONTENT_FILE_SOURCES[etl_source]
    platform_code = source.platform_code
    if platform_code is None:
        # An xPRO run's code is its course's. A run with none, or no longer in
        # the runs model, gets "", the code Learn gives a resource with no
        # platform, so no xPRO point matches it.
        platform_code = (
            source.run_resources(require_table(LAYER, source.runs_relation))
            .filter(pl.col("run_id") == run)
            .collect()["platform_code"]
            .first()
        ) or ""
    learn_ids = scroll_point_ids(
        client, collection, content_file_run_filter(platform_code, run)
    )
    return check_result(
        compare_with_learn(
            platform,
            fetch,
            learn_ids,
            compare_checksums=True,
            reference_model_id=LEARN_MODEL_ID,
            platform_vector_size=strategy.model.vector_length,
            learn_vector_size=dense_vector_size(client, collection, vector_name),
        )
    )


@asset_check(
    asset=TOPIC_VECTORS_KEY,
    name="matches_learn_qdrant",
    additional_deps=[TOPIC_CHUNKS_KEY],
    description=(
        "Compares the learn_v1_topics chunks and vectors with the points in "
        "Learn's topics collection: ids, names and the cosine similarity of the "
        "vectors of topics whose name matches."
    ),
)
def topic_vectors_match_learn(learn_qdrant: QdrantResource) -> AssetCheckResult:
    """Compare every topic with Learn's topic points."""
    strategy = strategies()[LEARN_V1_TOPICS_ID]
    platform = platform_chunks(
        require_table(LAYER, TOPIC_CHUNKS_KEY.path[-1]).collect(),
        require_table(LAYER, TOPIC_VECTORS_KEY.path[-1]).collect(),
        strategy,
    )
    client = learn_qdrant.get_client()
    collection = learn_qdrant.collection_name(LEARN_TOPICS_COLLECTION)
    vector_name = LEARN_TOPICS_COLLECTION.dense_vector_name
    fetch = partial(
        retrieve_points,
        client,
        collection,
        text_field="name",
        checksum_field=None,
        vector_name=vector_name,
    )
    learn_ids = scroll_point_ids(client, collection, None)
    return check_result(
        compare_with_learn(
            platform,
            fetch,
            learn_ids,
            compare_checksums=False,
            reference_model_id=LEARN_MODEL_ID,
            platform_vector_size=strategy.model.vector_length,
            learn_vector_size=dense_vector_size(client, collection, vector_name),
        )
    )


CONTENT_FILE_COVERAGE_KEY = AssetKey(
    [GROUP_NAME, "learn_content_file_collection_coverage"]
)
COVERAGE_CHECK_NAME = "platform_collection_covers_learn"
# Not GROUP_NAME: a materialization of that group would scroll every point.
COVERAGE_GROUP_NAME = "learn_embedding_coverage"


def _label(value: str | None) -> str:
    # A point can have no platform or file type in its payload (null), and the
    # platform's payload gives a resource with no platform the code "". They are
    # different join keys, so they print differently.
    if value is None:
        return "(none)"
    return value or '""'


def _coverage_table(coverage: pl.DataFrame) -> str:
    lines = [
        "| platform.code | file_type | Learn's points | platform's points |",
        "|---|---|--:|--:|",
    ]
    lines.extend(
        f"| {_label(row['platform_code'])} | {_label(row['file_type'])} "
        f"| {row['learn_points']:,} | {row['platform_points']:,} |"
        for row in coverage.iter_rows(named=True)
    )
    return "\n".join(lines)


def coverage_check_result(coverage: pl.DataFrame) -> AssetCheckResult:
    """Warn for each category of Learn's points the platform's collection lacks.

    A category the platform builds can still have fewer points than Learn's, since
    the platform approximates the text of mitxonline and xpro OLX files, reads
    Canvas PDFs with Tika where Learn uses an OCR model, and chunks them
    differently, so only a category with no points at all is uncovered.

    :param coverage: ``collection_coverage`` rows
    :rtype: AssetCheckResult
    """
    uncovered = coverage.filter(
        (pl.col("learn_points") > 0) & (pl.col("platform_points") == 0)
    )
    metadata = {
        "uncovered_categories": MetadataValue.int(uncovered.height),
        "uncovered_learn_points": MetadataValue.int(
            int(uncovered["learn_points"].sum())
        ),
    }
    if uncovered.is_empty():
        return AssetCheckResult(
            check_name=COVERAGE_CHECK_NAME, passed=True, metadata=metadata
        )
    names = [
        f"{_label(row['platform_code'])}/{_label(row['file_type'])}"
        for row in uncovered.iter_rows(named=True)
    ]
    return AssetCheckResult(
        check_name=COVERAGE_CHECK_NAME,
        passed=False,
        severity=AssetCheckSeverity.WARN,
        description=(
            f"{uncovered.height} platform.code/file_type categories of Learn's "
            f"content_files, {int(uncovered['learn_points'].sum()):,} points, have "
            f"no points in the platform's collection: {', '.join(names)}."
        ),
        metadata=metadata,
    )


@asset(
    key=CONTENT_FILE_COVERAGE_KEY,
    group_name=COVERAGE_GROUP_NAME,
    check_specs=[
        AssetCheckSpec(
            COVERAGE_CHECK_NAME,
            asset=CONTENT_FILE_COVERAGE_KEY,
            description=(
                "Every platform.code and file_type with points in Learn's "
                "content_files collection has points in the platform's."
            ),
        )
    ],
    description=(
        "Point counts per platform.code and file_type in Learn's content_files "
        "collection and the platform's platform_content_files collection, so the "
        "categories the platform does not build are visible before Learn reads "
        "the platform's collection. Scrolls both collections, so it is "
        "materialized by hand."
    ),
)
def learn_content_file_collection_coverage(
    learn_qdrant: QdrantResource,
) -> MaterializeResult:
    """Count both content-file collections' points per category."""
    client = learn_qdrant.get_client()
    target = strategies()[LEARN_V1_CONTENT_FILES_ID].qdrant
    if target is None:
        msg = f"{LEARN_V1_CONTENT_FILES_ID} names no Qdrant collection"
        raise ValueError(msg)
    platform_collection = learn_qdrant.collection_name(target)
    # The projection has not written the collection yet, which is the coverage
    # of nothing rather than a failure.
    platform_exists = client.collection_exists(platform_collection)
    coverage = collection_coverage(
        point_counts_by_category(
            client, learn_qdrant.collection_name(LEARN_CONTENT_FILES_COLLECTION)
        ),
        point_counts_by_category(client, platform_collection)
        if platform_exists
        else pl.DataFrame(schema=COVERAGE_COUNT_SCHEMA),
    )
    return MaterializeResult(
        metadata={
            "platform_collection": MetadataValue.text(platform_collection),
            "platform_collection_exists": MetadataValue.bool(platform_exists),
            "learn_points": MetadataValue.int(int(coverage["learn_points"].sum())),
            "platform_points": MetadataValue.int(
                int(coverage["platform_points"].sum())
            ),
            "categories": MetadataValue.md(_coverage_table(coverage)),
        },
        check_results=[coverage_check_result(coverage)],
    )


def learn_parity_definitions(
    vault: Vault, dagster_env: str
) -> tuple[
    dict[str, ConfigurableResource],
    list[AssetsDefinition],
    list[AssetChecksDefinition],
]:
    """Return the resources that read Learn's cluster, the assets and the checks.

    The checks run with every build of the vector assets, so where they are
    defined their resource must resolve. Dev has no Learn cluster, so it gets no
    coverage asset, no checks and a ``learn_vectors`` with no client, and its
    builds embed every new text. A deployed env without
    ``LEARN_QDRANT_COLLECTION_BASE`` fails here, when the code location loads.

    :param vault: the Vault resource the Qdrant credentials are read with
    :param dagster_env: ``dev``, ``qa`` or ``production``
    :returns: the resources by key, the assets and the checks
    :rtype: tuple[dict[str, ConfigurableResource], list[AssetsDefinition],
        list[AssetChecksDefinition]]
    :raises KeyError: outside dev, when LEARN_QDRANT_COLLECTION_BASE is unset
    """
    if dagster_env == "dev":
        return {"learn_vectors": LearnVectorsResource()}, [], []
    learn_qdrant = QdrantResource(
        vault=vault,
        vault_path="pipelines/qdrant",
        # e.g. mitlearn-production
        base_collection_name=os.environ["LEARN_QDRANT_COLLECTION_BASE"],
    )
    return (
        {
            "learn_qdrant": learn_qdrant,
            "learn_vectors": LearnVectorsResource(qdrant=learn_qdrant),
        },
        [learn_content_file_collection_coverage],
        [
            content_file_vectors_match_learn,
            topic_vectors_match_learn,
        ],
    )
