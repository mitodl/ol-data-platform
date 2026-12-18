"""Project the platform's Learn embeddings into its own Qdrant collections.

Each strategy with a Qdrant target is written to ``{base}.{collection}`` on Learn's
cluster, e.g. ``mitlearn-production.platform_content_files``, never into Learn's
live collections (docs/learn_embedding_config.md, "The platform writes its own
content-file collection on Learn's cluster"). Point ids are Learn's, so the two
collections can be compared id by id.

Content files are projected per course run, the vector table's partitions, so a
run whose vectors changed is written alone. Each asset's output is the record of
the point ids it projected (``qdrant_projected_points__*``), which the next run
reads to delete the ids that are gone (:mod:`ml.lib.learn_projection`). The record
is written only after the upserts and deletes succeed, so a failed run deletes
the same ids on the next one.

The collections are not created here: the write key is scoped to them and may not
create collections. ``bin/qdrant-platform-collections.py`` creates them once per
cluster with Learn's live settings. Dev has no Learn cluster, so these assets are
defined only in qa and production (:func:`learn_projection_definitions`).
"""

import os
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

import polars as pl
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetsDefinition,
    Config,
    ConfigurableResource,
    Failure,
    MetadataValue,
    Output,
    asset,
)
from ml.assets.learn_embeddings import (
    _PARTITIONED_METADATA,
    _TABLE_METADATA,
    CONTENT_FILE_CHUNKS_KEY,
    CONTENT_FILE_PARTITIONS,
    CONTENT_FILE_PAYLOAD_KEY,
    CONTENT_FILE_VECTORS_KEY,
    COURSE_METADATA_CHUNKS_KEY,
    COURSE_METADATA_SOURCE_KEYS,
    COURSE_METADATA_VECTORS_KEY,
    LAYER,
    TOPIC_CHUNKS_KEY,
    TOPIC_VECTORS_KEY,
    course_metadata_source_documents,
    partition_run,
    waiting_runs,
    waiting_runs_are_current,
)
from ml.lib.learn_embeddings import (
    CHUNK_SCHEMA,
    CONTENT_FILE_SOURCES,
    COURSE_METADATA_DOC_KIND,
    SHARED_COLLECTION_DOC_KINDS,
    TOPIC_DOC_KIND,
    PayloadInputs,
    content_file_documents,
    course_metadata_payload,
    strategies,
    strategies_for_run,
)
from ml.lib.learn_projection import (
    PROJECTED_POINTS_SCHEMA,
    plan_points,
    plan_projection,
)
from ml.lib.warehouse import read_rows, read_table, require_rows, require_table
from ol_orchestrate.lib.automation_policies import upstream_or_code_changes
from ol_orchestrate.lib.embeddings.learn import (
    CONTENT_FILE_DOC_KIND,
    QDRANT_RETAINED_SOURCES,
    ContentFilePointMapper,
    course_metadata_key,
)
from ol_orchestrate.lib.embeddings.pipeline import ChunkRow
from ol_orchestrate.lib.embeddings.qdrant import (
    delete_points,
    require_qdrant_target,
    scroll_point_ids,
    upsert_points,
)
from ol_orchestrate.lib.embeddings.strategy import EmbeddingStrategy
from ol_orchestrate.resources.embeddings import QdrantResource
from ol_orchestrate.resources.secrets.vault import Vault
from pydantic import Field
from qdrant_client import models

GROUP_NAME = "learn_qdrant_projection"
CONTENT_FILE_PROJECTION_KEY = AssetKey([LAYER, "qdrant_projected_points__content_file"])
TOPIC_PROJECTION_KEY = AssetKey([LAYER, "qdrant_projected_points__topic"])
# The course-metadata projection's metadata entry of its documents per platform
DOCUMENTS_BY_PLATFORM = "documents_by_platform"
COURSE_METADATA_PROJECTION_KEY = AssetKey(
    [LAYER, "qdrant_projected_points__course_metadata"]
)
PROJECTED_CHECK_NAME = "projected_points_are_in_qdrant"
# Each moves when what its points carry changes (their payload fields), so every
# partition of that projection is projected again.
CONTENT_FILE_PROJECTION_VERSION = "3"
TOPIC_PROJECTION_VERSION = "1"
COURSE_METADATA_PROJECTION_VERSION = "1"
# Upserting 1,000 points of 3,072 floats is a request of about 12 MB.
WRITE_TIMEOUT_SECONDS = 60
# The KV v1 path, under secret-data, of the key that can write the platform's
# collections and no others (ol-infrastructure's mit_learn stack writes it).
PLATFORM_QDRANT_VAULT_PATH = "pipelines/qdrant_platform"
VECTOR_COLUMNS = ("chunk_key", "strategy_id", "input_checksum", "vector")
ABSENT_SAMPLE_SIZE = 20


class QdrantProjectionConfig(Config):
    strategy_ids: list[str] | None = Field(
        default=None,
        description=(
            "Strategies to project. Unset projects the serving strategies with a "
            "Qdrant target; name a candidate here to project it. Strategies not "
            "named keep their points and their record."
        ),
    )


class CourseMetadataProjectionConfig(QdrantProjectionConfig):
    retired_platforms: list[str] = Field(
        default=[],
        description=(
            "Platform codes whose course-metadata points are deleted although "
            "the last projection had documents for them. Any other platform "
            "with no documents now fails the run."
        ),
    )


def projected_strategies(
    doc_kind: str, strategy_ids: list[str] | None
) -> list[EmbeddingStrategy]:
    """Return the strategies a projection run writes.

    :param doc_kind: the kind of document projected
    :param strategy_ids: the run's choice; ``None`` takes the serving strategies
        with a Qdrant target
    :rtype: list[EmbeddingStrategy]
    :raises ValueError: when a named strategy has no Qdrant target, or two
        active strategies share a collection other than as one strategy per kind
        of SHARED_COLLECTION_DOC_KINDS: an upsert replaces a whole point, and each
        strategy deletes what it no longer has (the topic projection, unscoped,
        deletes every point it did not write)
    """
    kinds_by_collection: dict[str, list[str]] = {}
    for s in strategies().values():
        if s.role != "retired" and s.qdrant is not None:
            kinds_by_collection.setdefault(s.qdrant.collection, []).append(s.doc_kind)
    if shared := sorted(
        collection
        for collection, kinds in kinds_by_collection.items()
        if len(kinds) > 1
        and (
            len(set(kinds)) < len(kinds)
            or not set(kinds) <= SHARED_COLLECTION_DOC_KINDS
        )
    ):
        msg = f"active strategies share Qdrant collections: {shared}"
        raise ValueError(msg)
    chosen = strategies_for_run(doc_kind, strategy_ids)
    if strategy_ids is None:
        return [strategy for strategy in chosen if strategy.qdrant is not None]
    if untargeted := sorted(s.strategy_id for s in chosen if s.qdrant is None):
        msg = f"strategies with no Qdrant target: {untargeted}"
        raise ValueError(msg)
    return chosen


def project(  # noqa: PLR0913
    context: AssetExecutionContext,
    platform_qdrant: QdrantResource,
    chosen: list[EmbeddingStrategy],
    *,
    chunks: pl.DataFrame,
    vectors: pl.DataFrame,
    previous: pl.DataFrame,
    retain_when_empty: bool,
    payload: Callable[[ChunkRow], dict[str, Any]],
    scope: models.Filter | None,
) -> tuple[pl.DataFrame, dict[str, MetadataValue], AssetCheckResult]:
    """Write each chosen strategy's points and delete the ones it no longer has.

    :param context: the asset context, for logs
    :param platform_qdrant: the client of the platform's collections
    :param chosen: the strategies to project
    :param chunks: the chunk rows, of every chunker
    :param vectors: the vector rows, of every strategy
    :param previous: the record rows the last projection wrote
    :param retain_when_empty: keep a strategy's points when it has no chunks
    :param payload: the payload of a chunk
    :param scope: the points of the collection this projection owns, e.g. one
        course run's; ``None`` for the whole collection
    :returns: the record rows, the metadata, and whether the points in scope
        are exactly the projected ones
    :rtype: tuple[pl.DataFrame, dict[str, MetadataValue], AssetCheckResult]
    :raises Failure: when a strategy's collection does not exist, before
        anything is written
    """
    client = platform_qdrant.get_client()
    collections = {
        strategy.strategy_id: platform_qdrant.collection_name(
            require_qdrant_target(strategy)
        )
        for strategy in chosen
    }
    if missing_collections := sorted(
        name for name in collections.values() if not client.collection_exists(name)
    ):
        msg = (
            f"{missing_collections} do not exist; create them with "
            "bin/qdrant-platform-collections.py"
        )
        raise Failure(msg)
    projected_at = datetime.now(tz=UTC)
    records = [previous.filter(~pl.col("strategy_id").is_in(list(collections)))]
    metadata: dict[str, MetadataValue] = {}
    absent: list[str] = []
    unrecorded: list[str] = []
    for strategy in chosen:
        target = require_qdrant_target(strategy)
        strategy_id = strategy.strategy_id
        collection = collections[strategy_id]
        recorded = previous.filter(pl.col("strategy_id") == strategy_id)
        # The points in Qdrant count as projected too: a run that failed after
        # its upserts left points its record never listed.
        plan = plan_projection(
            strategy_id,
            chunks.filter(pl.col("chunker_id") == strategy.chunker.chunker_id),
            vectors,
            set(recorded["point_id"].to_list())
            | scroll_point_ids(client, collection, scope),
            retain_when_empty=retain_when_empty,
        )
        upserted = upsert_points(
            client, collection, plan_points(target, plan.upsert, payload)
        )
        delete_points(client, collection, plan.delete_ids)
        written_at = (
            pl.lit(projected_at)
            .cast(PROJECTED_POINTS_SCHEMA["projected_at"])
            .alias("projected_at")
        )
        kept = pl.DataFrame(
            {"point_id": plan.kept_ids}, schema={"point_id": pl.String()}
        )
        records.extend(
            [
                kept.join(
                    recorded.select("point_id", "projected_at"),
                    on="point_id",
                    how="left",
                ).select(
                    pl.lit(strategy_id).alias("strategy_id"),
                    "point_id",
                    pl.coalesce("projected_at", written_at).alias("projected_at"),
                ),
                plan.upsert.select(
                    pl.lit(strategy_id).alias("strategy_id"), "point_id", written_at
                ),
            ]
        )
        present = scroll_point_ids(client, collection, scope)
        missing = sorted(set(plan.projected_ids) - present)
        extra = sorted(present - set(plan.projected_ids))
        absent.extend(missing)
        unrecorded.extend(extra)
        if plan.duplicated_ids:
            context.log.warning(
                "%s: %d point ids are shared by more than one chunk; the first is "
                "written: %s",
                strategy_id,
                len(plan.duplicated_ids),
                plan.duplicated_ids[:ABSENT_SAMPLE_SIZE],
            )
        context.log.info(
            "%s: %d points upserted, %d deleted, %d kept into %s",
            strategy_id,
            upserted,
            len(plan.delete_ids),
            len(plan.kept_ids),
            collection,
        )
        metadata |= {
            f"{strategy_id}/collection": MetadataValue.text(collection),
            f"{strategy_id}/upserted": MetadataValue.int(upserted),
            f"{strategy_id}/deleted": MetadataValue.int(len(plan.delete_ids)),
            f"{strategy_id}/kept": MetadataValue.int(len(plan.kept_ids)),
            f"{strategy_id}/duplicated_point_ids": MetadataValue.int(
                len(plan.duplicated_ids)
            ),
            f"{strategy_id}/absent": MetadataValue.int(len(missing)),
            f"{strategy_id}/unrecorded": MetadataValue.int(len(extra)),
        }
    rows = pl.concat(
        [frame.select(PROJECTED_POINTS_SCHEMA.names()) for frame in records]
    ).cast(dict(PROJECTED_POINTS_SCHEMA))
    metadata["row_count"] = MetadataValue.int(rows.height)
    check = AssetCheckResult(
        check_name=PROJECTED_CHECK_NAME,
        passed=not absent and not unrecorded,
        severity=AssetCheckSeverity.ERROR,
        description=(
            f"{len(absent)} recorded points are not in their collection, and "
            f"{len(unrecorded)} points in scope are not recorded."
        ),
        metadata={
            "absent_points": MetadataValue.int(len(absent)),
            "absent_sample": MetadataValue.json(absent[:ABSENT_SAMPLE_SIZE]),
            "unrecorded_points": MetadataValue.int(len(unrecorded)),
            "unrecorded_sample": MetadataValue.json(unrecorded[:ABSENT_SAMPLE_SIZE]),
        },
    )
    return rows, metadata, check


def run_scope(
    run: str, platform_codes: list[str], possible_platform_codes: Sequence[str] = ()
) -> models.Filter:
    """Return the filter of a course run's points, on keys Learn indexes.

    A resource's course-metadata points carry its readable id as their run, so a
    run whose id is its resource's (a program's one run) would select them; their
    key leaves them out.

    :param run: the run's readable id
    :param platform_codes: the run's platform codes, from the runs model or else
        the source's own; none only for a run gone from the runs model of a
        source with more than one platform (xPRO), and then the run id alone
        selects
    :param possible_platform_codes: every platform code a run of the source can
        have, whose course-metadata keys a run without platform codes leaves out
    :rtype: models.Filter
    """
    conditions = [
        models.FieldCondition(key="run_readable_id", match=models.MatchValue(value=run))
    ]
    if platform_codes:
        conditions.append(
            models.FieldCondition(
                key="platform.code", match=models.MatchAny(any=platform_codes)
            )
        )
    metadata_keys = [
        course_metadata_key(platform_code, run)
        for platform_code in platform_codes or possible_platform_codes
    ]
    return models.Filter(
        must=conditions,
        must_not=[
            models.FieldCondition(key="key", match=models.MatchAny(any=metadata_keys))
        ]
        if metadata_keys
        else None,
    )


def _vectors(rows: pl.DataFrame | None) -> pl.DataFrame:
    if rows is None:
        return pl.DataFrame(
            schema={
                "chunk_key": pl.String(),
                "strategy_id": pl.String(),
                "input_checksum": pl.String(),
                "vector": pl.List(pl.Float32()),
            }
        )
    return rows.select(VECTOR_COLUMNS)


def _previous(rows: pl.DataFrame | None) -> pl.DataFrame:
    if rows is None:
        return pl.DataFrame(schema=PROJECTED_POINTS_SCHEMA)
    return rows.select(PROJECTED_POINTS_SCHEMA.names())


@asset(
    key=CONTENT_FILE_PROJECTION_KEY,
    partitions_def=CONTENT_FILE_PARTITIONS,
    # The payload version moves when only what the points carry changes (a file
    # or run renamed), so the run is projected again without being chunked.
    deps=[CONTENT_FILE_VECTORS_KEY, CONTENT_FILE_PAYLOAD_KEY],
    group_name=GROUP_NAME,
    io_manager_key="learn_embeddings_io_manager",
    metadata=_PARTITIONED_METADATA,
    code_version=CONTENT_FILE_PROJECTION_VERSION,
    automation_condition=upstream_or_code_changes(),
    check_specs=[
        AssetCheckSpec(PROJECTED_CHECK_NAME, asset=CONTENT_FILE_PROJECTION_KEY)
    ],
    description=(
        "The point ids each content-file strategy projected into its Qdrant "
        "collection for a course run, one row per strategy and point. The asset "
        "writes the points and deletes the ones a run no longer has."
    ),
)
def content_file_qdrant_projection(
    context: AssetExecutionContext,
    config: QdrantProjectionConfig,
    platform_qdrant: QdrantResource,
):
    """Project one course run's content-file chunks.

    A run with no chunks left loses its points, except for a source whose points
    Learn keeps when a run is unpublished (``QDRANT_RETAINED_SOURCES``).
    """
    etl_source, run = partition_run(context.partition_key)
    in_partition = {"etl_source": etl_source, "run_readable_id": run}
    chosen = projected_strategies(CONTENT_FILE_DOC_KIND, config.strategy_ids)
    source = CONTENT_FILE_SOURCES[etl_source]
    files = require_rows(
        LAYER,
        source.files_relation,
        (*source.file_columns, *source.payload_columns),
        **in_partition,
    )
    # A held-back run has no files until it is ready, and keeps its points as
    # it keeps its chunks.
    if files.is_empty() and (
        run in waiting_runs(etl_source).collect()["run_readable_id"]
        or not waiting_runs_are_current(etl_source)
    ):
        msg = (
            f"{etl_source} {run} has no files in {source.files_relation} and may "
            f"only be held back ({source.waiting_runs_relation}), so its points "
            "are kept as they are"
        )
        raise Failure(msg)
    runs = (
        source.run_resources(require_table(LAYER, source.runs_relation))
        .filter(pl.col("run_id") == run)
        .collect()
    )
    documents, _ = content_file_documents(
        etl_source,
        files,
        runs,
        payload=PayloadInputs(
            runs=require_table(LAYER, source.payload_runs_relation)
            .filter(**in_partition)
            .collect(),
            # e.g. https://learn.mit.edu, for the offeror's channel URL
            learn_base_url=os.environ["LEARN_APP_BASE_URL"],
        ),
    )
    by_key = {document.doc_key: document for document in documents}
    # Chunks of a file the files model no longer has are left out, so their
    # points are deleted; a file not chunked yet is projected once it is.
    chunks = require_rows(
        LAYER, CONTENT_FILE_CHUNKS_KEY.path[-1], CHUNK_SCHEMA.names(), **in_partition
    ).filter(pl.col("doc_key").is_in(list(by_key)))
    mapper = ContentFilePointMapper()
    # A point carries the checksum of the text its chunk came from, which is the
    # file's own checksum (the MD5 of its content) unless the file's text is not
    # the one chunked: its extraction failed, so its chunks are carried from its
    # last text and Learn keeps that ContentFile; or its text changed with a
    # payload field, so the payload version moved and the run is projected
    # before its vectors are rebuilt.
    chunked_checksums = dict(
        chunks.select("doc_key", "text_checksum").unique("doc_key").iter_rows()
    )

    def payload(chunk: ChunkRow) -> dict[str, Any]:
        return {
            **mapper.payload(by_key[chunk.doc_key], chunk),
            "checksum": chunked_checksums[chunk.doc_key],
        }

    rows, metadata, check = project(
        context,
        platform_qdrant,
        chosen,
        chunks=chunks,
        vectors=_vectors(
            read_rows(
                LAYER, CONTENT_FILE_VECTORS_KEY.path[-1], VECTOR_COLUMNS, **in_partition
            )
        ),
        previous=_previous(
            read_rows(
                LAYER,
                CONTENT_FILE_PROJECTION_KEY.path[-1],
                PROJECTED_POINTS_SCHEMA.names(),
                **in_partition,
            )
        ),
        retain_when_empty=etl_source in QDRANT_RETAINED_SOURCES,
        payload=payload,
        scope=run_scope(
            run,
            runs["platform_code"].drop_nulls().unique().to_list()
            or ([source.platform_code] if source.platform_code else []),
            source.platform_codes,
        ),
    )
    yield Output(
        rows.with_columns(
            pl.lit(etl_source).alias("etl_source"),
            pl.lit(run).alias("run_readable_id"),
        ),
        metadata=metadata,
    )
    yield check


@asset(
    key=TOPIC_PROJECTION_KEY,
    deps=[TOPIC_VECTORS_KEY],
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    code_version=TOPIC_PROJECTION_VERSION,
    automation_condition=upstream_or_code_changes(),
    check_specs=[AssetCheckSpec(PROJECTED_CHECK_NAME, asset=TOPIC_PROJECTION_KEY)],
    description=(
        "The point ids each topic strategy projected into its Qdrant collection, "
        "one row per strategy and point. The asset writes the points and deletes "
        "the topics that are gone."
    ),
)
def topic_qdrant_projection(
    context: AssetExecutionContext,
    config: QdrantProjectionConfig,
    platform_qdrant: QdrantResource,
):
    """Project every topic; Learn's payload is the topic's name."""
    chosen = projected_strategies(TOPIC_DOC_KIND, config.strategy_ids)
    vectors = read_table(LAYER, TOPIC_VECTORS_KEY.path[-1])
    previous = read_table(LAYER, TOPIC_PROJECTION_KEY.path[-1])
    rows, metadata, check = project(
        context,
        platform_qdrant,
        chosen,
        chunks=require_table(LAYER, TOPIC_CHUNKS_KEY.path[-1]).collect(),
        vectors=_vectors(vectors.collect() if vectors is not None else None),
        previous=_previous(previous.collect() if previous is not None else None),
        retain_when_empty=False,
        payload=lambda chunk: {"name": chunk.chunk_text},
        scope=None,
    )
    yield Output(rows, metadata=metadata)
    yield check


def course_metadata_scope(keys: list[str]) -> models.Filter:
    """Return the filter of the course-metadata points of the given documents.

    ``file_type`` has no payload index, so the points are found by their
    ``key``. A resource gone from the models is out of scope, and its points are
    deleted from the last projection's record.

    :param keys: the documents' keys
    :rtype: models.Filter
    """
    return models.Filter(
        must=[models.FieldCondition(key="key", match=models.MatchAny(any=keys))]
    )


@asset(
    key=COURSE_METADATA_PROJECTION_KEY,
    # The payload (offeror, URL) is read from the models as the chunks are, so
    # a change to either projects again.
    deps=[COURSE_METADATA_VECTORS_KEY, *COURSE_METADATA_SOURCE_KEYS],
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    code_version=COURSE_METADATA_PROJECTION_VERSION,
    automation_condition=upstream_or_code_changes(),
    check_specs=[
        AssetCheckSpec(PROJECTED_CHECK_NAME, asset=COURSE_METADATA_PROJECTION_KEY)
    ],
    description=(
        "The point ids each course-metadata strategy projected into its Qdrant "
        "collection, one row per strategy and point. The asset writes each "
        "resource's points and deletes those of resources that are gone."
    ),
)
def course_metadata_qdrant_projection(
    context: AssetExecutionContext,
    config: CourseMetadataProjectionConfig,
    platform_qdrant: QdrantResource,
):
    """Project every resource's course-metadata chunks with Learn's payload.

    The payload is rendered now; a document whose text changed since it was
    chunked carries its new checksum until the chunks are rebuilt.
    """
    chosen = projected_strategies(COURSE_METADATA_DOC_KIND, config.strategy_ids)
    documents = {
        document.doc_key: document
        for document in course_metadata_source_documents(datetime.now(tz=UTC))
    }
    # An empty model would delete every point the last projection recorded
    if not documents:
        msg = (
            "integrations__learn__resource_metadata has no resources, so the "
            "course-metadata points are kept as they are"
        )
        raise Failure(msg)
    by_platform = Counter(
        document.metadata["platform_code"] for document in documents.values()
    )
    # The models union every source, so one source's upstream emptying would
    # delete only that source's points; a platform the last run had and this
    # one lacks fails the run unless it is named as retired.
    last = context.instance.get_latest_materialization_event(context.asset_key)
    recorded = (
        last.asset_materialization.metadata.get(DOCUMENTS_BY_PLATFORM)
        if last is not None and last.asset_materialization is not None
        else None
    )
    missing = sorted(
        set(recorded.value if recorded is not None else {})
        - set(by_platform)
        - set(config.retired_platforms)
    )
    if missing:
        msg = (
            f"integrations__learn__resource_metadata has no resources for "
            f"{', '.join(missing)}, which the last projection had, so the "
            "course-metadata points are kept as they are. Name a platform in "
            "retired_platforms to delete its points."
        )
        raise Failure(msg)
    chunks = (
        require_table(LAYER, COURSE_METADATA_CHUNKS_KEY.path[-1])
        .filter(pl.col("doc_key").is_in(list(documents)))
        .collect()
    )
    vectors = read_table(LAYER, COURSE_METADATA_VECTORS_KEY.path[-1])
    previous = read_table(LAYER, COURSE_METADATA_PROJECTION_KEY.path[-1])
    rows, metadata, check = project(
        context,
        platform_qdrant,
        chosen,
        chunks=chunks,
        vectors=_vectors(vectors.collect() if vectors is not None else None),
        previous=_previous(previous.collect() if previous is not None else None),
        retain_when_empty=False,
        payload=lambda chunk: course_metadata_payload(documents[chunk.doc_key], chunk),
        scope=course_metadata_scope(sorted(documents)),
    )
    yield Output(
        rows,
        metadata={
            **metadata,
            DOCUMENTS_BY_PLATFORM: MetadataValue.json(
                dict(sorted(by_platform.items()))
            ),
        },
    )
    yield check


def learn_projection_definitions(
    vault: Vault, dagster_env: str
) -> tuple[dict[str, ConfigurableResource], list[AssetsDefinition]]:
    """Return the resource that writes the platform's collections, and the assets.

    Dev has no Learn cluster, so it gets neither.

    :param vault: the Vault resource the Qdrant credentials are read with
    :param dagster_env: ``dev``, ``qa`` or ``production``
    :rtype: tuple[dict[str, ConfigurableResource], list[AssetsDefinition]]
    :raises KeyError: outside dev, when LEARN_QDRANT_COLLECTION_BASE is unset
    """
    if dagster_env == "dev":
        return {}, []
    platform_qdrant = QdrantResource(
        vault=vault,
        vault_path=PLATFORM_QDRANT_VAULT_PATH,
        # e.g. mitlearn-production, Learn's own collections' prefix
        base_collection_name=os.environ["LEARN_QDRANT_COLLECTION_BASE"],
        timeout_seconds=WRITE_TIMEOUT_SECONDS,
    )
    return (
        {"platform_qdrant": platform_qdrant},
        [
            content_file_qdrant_projection,
            topic_qdrant_projection,
            course_metadata_qdrant_projection,
        ],
    )
