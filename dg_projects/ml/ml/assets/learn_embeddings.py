"""The platform's copy of MIT Learn's content-file and topic embeddings, in Iceberg.

Content files are partitioned by (etl_source, course run), so a run whose files
changed is chunked and embedded alone. learn_content_file_text stands for a run's
files and is observed, not materialized: learn_content_file_text_sensor registers
each run and reports a digest of its files' keys, source paths, checksums, types
and extensions, the run's resource and platform code, and
CONTENT_FILE_DOC_KEY_VERSION as the data version, and the chunk and vector assets
run for the partitions whose version moved. learn_content_file_payload is observed
beside it with a digest of the run's payload-only fields (file titles, URLs and
descriptions, the run's title and offeror), which only the Qdrant projection
depends on, so a renamed file or run is projected again without being chunked.
Topics are one small table, rebuilt when the topic model is.

The vector assets send a model only the texts with no stored vector in the
strategy model's vector space, so a re-run over unchanged chunks embeds nothing.
In Learn's vector space they take Learn's vector of a text it already embedded,
read from its point by id (ml.resources.learn_vectors), before embedding it.
Nothing here writes to Qdrant; projecting these tables into Learn's collections is
a separate step.
"""

import os
from collections.abc import Callable, Collection, Iterable
from datetime import UTC, datetime
from functools import cache, partial

import polars as pl
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Config,
    DataVersion,
    DynamicPartitionsDefinition,
    Failure,
    MetadataValue,
    MultiPartitionKey,
    MultiPartitionsDefinition,
    ObserveResult,
    Output,
    StaticPartitionsDefinition,
    asset,
    multi_observable_source_asset,
)
from ml.lib.learn_embeddings import (
    CHUNK_SCHEMA,
    CONTENT_FILE_SOURCES,
    COURSE_METADATA_CHILDREN_RELATION,
    COURSE_METADATA_DOC_KIND,
    COURSE_METADATA_RELATION,
    COURSE_METADATA_RUNS_RELATION,
    EMBEDDED_SCHEMA,
    FAILED_EXTRACTION,
    KNOWN_SCHEMA,
    LEARN_VECTOR_SPACE,
    RUN_PAYLOAD_IDENTITY,
    RUN_RESOURCE_IDENTITY,
    TOPIC_DOC_KIND,
    TOPICS_RELATION,
    VECTOR_SCHEMA,
    active_chunkers,
    carried_chunks,
    checksums_of,
    chunk_frame,
    chunkers_version,
    content_file_documents,
    course_metadata_documents,
    embed_strategy,
    known_vectors,
    learn_vectors,
    merge_vectors,
    no_vectors,
    point_ids_by_checksum,
    sibling_reads,
    sibling_runs,
    stored_chunks,
    strategies,
    strategies_for_run,
    strategies_version,
    topic_documents,
)
from ml.lib.warehouse import (
    read_rows,
    read_rows_by_key,
    read_table,
    require_rows,
    require_table,
    table_updated_at,
    warehouse_database,
)
from ml.resources.learn_vectors import LearnVectorsResource, PointFetch
from ol_orchestrate.lib.automation_policies import upstream_or_code_changes
from ol_orchestrate.lib.embeddings.documents import Document, md5_hex
from ol_orchestrate.lib.embeddings.learn import (
    CONTENT_FILE_DOC_KIND,
    LEARN_CONTENT_FILES_COLLECTION,
    LEARN_TOPICS_COLLECTION,
)
from ol_orchestrate.resources.embeddings import EmbeddingsResource
from pydantic import Field

GROUP_NAME = "learn_embeddings"
# Stored vectors of a vector space by input checksum, for the texts asked for,
# in KNOWN_SCHEMA.
StoredLookup = Callable[[str, Iterable[str]], pl.DataFrame]
# The vector-table columns known_vectors reads.
STORED_VECTOR_COLUMNS = (
    "chunk_key",
    "model_id",
    "vector_space",
    "input_checksum",
    "vector",
    "embedded_at",
)
LAYER = "integrations"
CONTENT_FILE_RUNS = DynamicPartitionsDefinition(name="learn_content_file_run")
# etl_source is static and the run dynamic, so the key space is their cross
# product. A combination with no files is never observed, which keeps it from
# being requested.
CONTENT_FILE_PARTITIONS = MultiPartitionsDefinition(
    {
        "etl_source": StaticPartitionsDefinition(sorted(CONTENT_FILE_SOURCES)),
        "run": CONTENT_FILE_RUNS,
    }
)
CONTENT_FILE_PARTITION_EXPR = {"etl_source": "etl_source", "run": "run_readable_id"}
# pyiceberg checks a partition overwrite against the files added and deleted
# meanwhile by their column bounds, not their partition, and cuts string bounds to
# 16 characters by default. Run ids share longer prefixes ("course-v1:MITxT+"), so
# two runs overwriting at once failed the commit. Full bounds on the run column
# let runs of different partitions overwrite concurrently, once every file written
# before this property has been rewritten.
CONTENT_FILE_TABLE_PROPERTIES = {
    "write.metadata.metrics.column.run_readable_id": "full"
}
# The version of a run with no files.
EMPTY_TEXT_VERSION = md5_hex("")
# The document key's scheme. It goes into the chunk asset's code version and into
# every run's text version, so a change to it re-chunks every partition: the code
# version moves for one tick only, and an upstream data version stays requested
# until a run takes it. The vector asset then finds every chunk's text stored
# under the old key and embeds nothing.
CONTENT_FILE_DOC_KEY_VERSION = "source_path"

CONTENT_FILE_TEXT_KEY = AssetKey([GROUP_NAME, "learn_content_file_text"])
CONTENT_FILE_PAYLOAD_KEY = AssetKey([GROUP_NAME, "learn_content_file_payload"])
CONTENT_FILE_CHUNKS_KEY = AssetKey([LAYER, "embedding_chunks__content_file"])
CONTENT_FILE_VECTORS_KEY = AssetKey([LAYER, "embedding_vectors__content_file"])
TOPIC_CHUNKS_KEY = AssetKey([LAYER, "embedding_chunks__topic"])
TOPIC_VECTORS_KEY = AssetKey([LAYER, "embedding_vectors__topic"])
COURSE_METADATA_CHUNKS_KEY = AssetKey([LAYER, "embedding_chunks__course_metadata"])
COURSE_METADATA_VECTORS_KEY = AssetKey([LAYER, "embedding_vectors__course_metadata"])
COURSE_METADATA_SOURCE_KEYS = [
    AssetKey([LAYER, relation])
    for relation in (
        COURSE_METADATA_RELATION,
        COURSE_METADATA_RUNS_RELATION,
        COURSE_METADATA_CHILDREN_RELATION,
    )
]
STRATEGIES_KEY = AssetKey([LAYER, "embedding_strategies"])
TOPICS_SOURCE_KEY = AssetKey(["staging", TOPICS_RELATION])
CONTENT_FILE_SOURCE_KEYS = sorted(
    {
        AssetKey([LAYER, relation])
        for source in CONTENT_FILE_SOURCES.values()
        for relation in source.relations
    },
    key=lambda key: key.to_user_string(),
)

_TABLE_METADATA = {"schema": warehouse_database(LAYER)}
_PARTITIONED_METADATA = {
    **_TABLE_METADATA,
    "partition_expr": CONTENT_FILE_PARTITION_EXPR,
    "schema_update_mode": "update",
    "table_properties": CONTENT_FILE_TABLE_PROPERTIES,
}


def partition_run(key: MultiPartitionKey) -> tuple[str, str]:
    """Return (etl_source, run_readable_id) for a content-file partition."""
    dimensions = key.keys_by_dimension
    return dimensions["etl_source"], dimensions["run"]


def unbuilt_models(etl_source: str) -> list[str]:
    """Return the source's integrations models that have no table.

    An environment can lack a source's raw data, e.g. QA has no Canvas archives,
    so none of its models is built there. It can also lack only some of it, e.g.
    a source whose runs model is built from the app database before its files
    model has had a build. Reading a source with any model missing fails.

    :param etl_source: the source
    :rtype: list[str]
    """
    return [
        relation
        for relation in CONTENT_FILE_SOURCES[etl_source].relations
        if read_table(LAYER, relation) is None
    ]


def waiting_runs(etl_source: str) -> pl.LazyFrame:
    """Return the runs of the source whose files its files model holds back.

    :param etl_source: the source
    :returns: ``run_readable_id`` rows
    :rtype: pl.LazyFrame
    """
    relation = CONTENT_FILE_SOURCES[etl_source].waiting_runs_relation
    if relation is None:
        return pl.LazyFrame(schema={"run_readable_id": pl.String})
    return (
        require_table(LAYER, relation)
        .filter(pl.col("etl_source") == etl_source)
        .select("run_readable_id")
    )


def waiting_runs_are_current(etl_source: str) -> bool:
    """Return whether the source's waiting-runs table is as new as its files table.

    The two are separate tables, each replaced whole, and dbt builds the waiting
    model after the files model. Between the two commits the files table can
    already leave out a run the waiting table doesn't list yet, so a run missing
    from the files table is only known to be gone once the waiting table is the
    newer of the two.

    :param etl_source: the source
    :rtype: bool
    """
    source = CONTENT_FILE_SOURCES[etl_source]
    if source.waiting_runs_relation is None:
        return True
    return table_updated_at(LAYER, source.waiting_runs_relation) >= table_updated_at(
        LAYER, source.files_relation
    )


def content_file_text_versions(
    etl_source: str,
    run_readable_id: str | None = None,
    *,
    registered: Collection[str] = (),
) -> pl.DataFrame:
    """Return a digest of each run's files, for the runs with a known resource.

    The digest covers what a chunk, its document key or its point id depends on:
    the run's resource and platform code, each file's key, source path and
    checksum (or that its extraction failed, which keeps its chunks), and the
    two fields that pick the markdown splitter. A registered
    run that is still in the runs model but has no files left, or no platform
    code, gets ``EMPTY_TEXT_VERSION``, so its partition is rebuilt with no rows
    rather than keeping the chunks of files that are gone or that Learn has no
    resource for. A run the files model holds back while it waits gets no
    version at all: it is not observed, and keeps its chunks as Learn keeps its
    content files. No run gets ``EMPTY_TEXT_VERSION`` while the waiting-runs
    table is older than the files table (``waiting_runs_are_current``).

    A run with no row in the source's payload model
    (``ContentFileSource.payload_runs_relation``) naming its current resource and
    platform gets no version either, so it is not observed until that model has
    its row: the projection cannot write its points without it, and the model can
    be rebuilt hours after the runs model.

    :param etl_source: the source
    :param run_readable_id: one run, or every run of the source when omitted
    :param registered: the runs that have a partition
    :returns: ``etl_source``, ``run_readable_id`` and ``text_version`` rows
    :rtype: pl.DataFrame
    """
    source = CONTENT_FILE_SOURCES[etl_source]
    files = require_table(LAYER, source.files_relation).filter(
        pl.col("etl_source") == etl_source
    )
    runs = (
        source.run_resources(require_table(LAYER, source.runs_relation))
        .rename({"run_id": "run_readable_id"})
        .join(
            require_table(LAYER, source.payload_runs_relation)
            .filter(pl.col("etl_source") == etl_source)
            .select(RUN_PAYLOAD_IDENTITY),
            left_on=RUN_RESOURCE_IDENTITY,
            right_on=RUN_PAYLOAD_IDENTITY,
            how="semi",
            # A run with no platform code has no documents, but it is still
            # observed, as it was before payload rows were required.
            nulls_equal=True,
        )
    )
    if run_readable_id is not None:
        files = files.filter(pl.col("run_readable_id") == run_readable_id)
        runs = runs.filter(pl.col("run_readable_id") == run_readable_id)
    resource_fields = ["readable_id", "platform_code"]
    file_fields = list(
        dict.fromkeys(
            [
                "key",
                source.source_path_column,
                "checksum",
                "file_type",
                "file_extension",
            ]
        )
    )
    # A failed file's chunks are carried while an empty or missing one's are not,
    # and both have a null checksum, so a failed file digests as FAILED_EXTRACTION.
    # Every other file's digest is unchanged.
    versions = (
        files.with_columns(
            pl.when(
                (pl.col("extraction_status") == FAILED_EXTRACTION)
                & pl.col("checksum").is_null()
            )
            .then(pl.lit(FAILED_EXTRACTION))
            .otherwise(pl.col("checksum"))
            .alias("checksum")
        )
        .select("run_readable_id", *file_fields)
        .join(
            runs.filter(pl.col("platform_code").is_not_null()),
            on="run_readable_id",
            how="inner",
        )
        .group_by("run_readable_id")
        .agg(
            pl.concat_str(
                [
                    pl.col(name).fill_null("")
                    for name in (*resource_fields, *file_fields)
                ],
                separator="|",
            )
            .sort()
            .str.join("\n")
            .alias("rows")
        )
        .collect()
        .select(
            "run_readable_id",
            pl.col("rows")
            .map_elements(
                lambda rows: md5_hex(f"{CONTENT_FILE_DOC_KEY_VERSION}\n{rows}"),
                return_dtype=pl.String,
            )
            .alias("text_version"),
        )
    )
    emptied = (
        runs.filter(pl.col("run_readable_id").is_in(list(registered)))
        .select("run_readable_id")
        .unique()
        .collect()
        .join(versions, on="run_readable_id", how="anti")
        .join(waiting_runs(etl_source).collect(), on="run_readable_id", how="anti")
        .with_columns(pl.lit(EMPTY_TEXT_VERSION).alias("text_version"))
    )
    if not waiting_runs_are_current(etl_source):
        emptied = emptied.clear()
    return (
        pl.concat([versions, emptied])
        .select(
            pl.lit(etl_source).alias("etl_source"), "run_readable_id", "text_version"
        )
        .sort("run_readable_id")
    )


def content_file_payload_versions(
    etl_source: str, run_readable_id: str | None = None
) -> pl.DataFrame:
    """Return a digest of each run's payload-only fields.

    It covers what a point's payload carries and the text version doesn't: each
    file's ``ContentFileSource.payload_columns`` but its checksum, and every
    column of the run's rows in ``ContentFileSource.payload_runs_relation``. Only
    the Qdrant projection depends on it, so a change re-projects a run without
    re-chunking it. The checksum and the file key are left out because the text
    version already covers them, so a text edit or a moved file moves only the
    text version and the projection waits for the rebuilt vectors. A text edit
    together with a payload field, or a file added or removed, moves both, and
    the projection runs first with the run's current chunks: the points keep the
    checksum of the text they were chunked from, and a removed file's points
    are deleted sooner. Which
    runs are observed is the text version's call; a run this has no row for gets
    ``EMPTY_TEXT_VERSION``.

    Not covered, so a change to them needs ``CONTENT_FILE_PROJECTION_VERSION``
    moved: LEARN_APP_BASE_URL and the code that builds the payload.

    :param etl_source: the source
    :param run_readable_id: one run, or every run of the source when omitted
    :returns: ``etl_source``, ``run_readable_id`` and ``payload_version`` rows
    :rtype: pl.DataFrame
    """
    source = CONTENT_FILE_SOURCES[etl_source]
    frames = [
        require_table(LAYER, source.files_relation).select(
            "etl_source",
            "run_readable_id",
            pl.struct(*(c for c in source.payload_columns if c != "checksum")).alias(
                "row"
            ),
        ),
        require_table(LAYER, source.payload_runs_relation).select(
            "etl_source",
            "run_readable_id",
            pl.struct(pl.all().exclude("etl_source", "run_readable_id")).alias("row"),
        ),
    ]
    rows = pl.concat(
        [
            frame.filter(pl.col("etl_source") == etl_source).select(
                "run_readable_id", pl.col("row").struct.json_encode()
            )
            for frame in frames
        ]
    )
    if run_readable_id is not None:
        rows = rows.filter(pl.col("run_readable_id") == run_readable_id)
    return (
        rows.group_by("run_readable_id")
        .agg(pl.col("row").sort().str.join("\n"))
        .collect()
        .select(
            pl.lit(etl_source).alias("etl_source"),
            "run_readable_id",
            pl.col("row")
            .map_elements(md5_hex, return_dtype=pl.String)
            .alias("payload_version"),
        )
        .sort("run_readable_id")
    )


def content_file_versions(
    etl_source: str,
    run_readable_id: str | None = None,
    *,
    registered: Collection[str] = (),
) -> pl.DataFrame:
    """Return each observed run's text and payload versions.

    :param etl_source: the source
    :param run_readable_id: one run, or every run of the source when omitted
    :param registered: the runs that have a partition
    :returns: ``etl_source``, ``run_readable_id``, ``text_version`` and
        ``payload_version`` rows, for the runs ``content_file_text_versions``
        returns
    :rtype: pl.DataFrame
    """
    return (
        content_file_text_versions(etl_source, run_readable_id, registered=registered)
        .join(
            content_file_payload_versions(etl_source, run_readable_id),
            on=["etl_source", "run_readable_id"],
            how="left",
        )
        .with_columns(pl.col("payload_version").fill_null(EMPTY_TEXT_VERSION))
    )


@multi_observable_source_asset(
    specs=[
        AssetSpec(
            CONTENT_FILE_TEXT_KEY,
            partitions_def=CONTENT_FILE_PARTITIONS,
            deps=CONTENT_FILE_SOURCE_KEYS,
            group_name=GROUP_NAME,
            description=(
                "The content files of one MIT Learn course run, versioned by a "
                "digest of their keys, source paths, checksums, types and "
                "extensions, the run's resource and platform code, and "
                "CONTENT_FILE_DOC_KEY_VERSION."
            ),
        ),
        AssetSpec(
            CONTENT_FILE_PAYLOAD_KEY,
            partitions_def=CONTENT_FILE_PARTITIONS,
            deps=CONTENT_FILE_SOURCE_KEYS,
            group_name=GROUP_NAME,
            description=(
                "The Qdrant payload fields of one MIT Learn course run's content "
                "files that its text version leaves out (file titles, URLs and "
                "descriptions, the run's title and offeror), versioned by their "
                "digest."
            ),
        ),
    ],
)
def learn_content_file_text(context: AssetExecutionContext):
    """Report one run's text and payload versions.

    Routine observation comes from learn_content_file_text_sensor. This is kept so
    the assets are observable (only observable upstreams take part in the data
    version comparison) and so a single run can be observed on demand.
    """
    etl_source, run = partition_run(context.partition_key)
    versions = content_file_versions(etl_source, run, registered=[run])
    if versions.is_empty():
        source = CONTENT_FILE_SOURCES[etl_source]
        msg = (
            f"{etl_source} {run} has no text version: it is not in "
            f"{source.runs_relation}, {source.payload_runs_relation} has no row "
            "with its current resource and platform, or its files are held back "
            "until they are ready"
        )
        raise Failure(msg)
    yield ObserveResult(
        asset_key=CONTENT_FILE_TEXT_KEY,
        data_version=DataVersion(versions["text_version"][0]),
    )
    yield ObserveResult(
        asset_key=CONTENT_FILE_PAYLOAD_KEY,
        data_version=DataVersion(versions["payload_version"][0]),
    )


@asset(
    key=CONTENT_FILE_CHUNKS_KEY,
    partitions_def=CONTENT_FILE_PARTITIONS,
    deps=[CONTENT_FILE_TEXT_KEY],
    group_name=GROUP_NAME,
    io_manager_key="learn_embeddings_io_manager",
    metadata=_PARTITIONED_METADATA,
    code_version=(
        f"{chunkers_version(CONTENT_FILE_DOC_KIND)}.{CONTENT_FILE_DOC_KEY_VERSION}"
    ),
    automation_condition=upstream_or_code_changes(),
    description=(
        "One row per chunk of a content file per chunker of the serving and "
        "candidate content-file strategies, keyed by the file's path in its "
        "source, with Learn's point id for the chunk."
    ),
)
def content_file_embedding_chunks(
    context: AssetExecutionContext,
) -> Output[pl.DataFrame]:
    """Chunk one course run's content files.

    The document key is the file's path in the source. Learn's point id needs the
    run's platform code and resource readable_id, which come from the runs model
    of the source. A file whose text extraction failed keeps the chunks it has in
    the partition (:func:`ml.lib.learn_embeddings.carried_chunks`); a file gone
    from the files model loses them.
    """
    etl_source, run = partition_run(context.partition_key)
    source = CONTENT_FILE_SOURCES[etl_source]
    files = require_rows(
        LAYER,
        source.files_relation,
        source.file_columns,
        etl_source=etl_source,
        run_readable_id=run,
    )
    # Rebuilding a held-back run (after a chunker change, say) would empty it.
    if files.is_empty() and (
        run in waiting_runs(etl_source).collect()["run_readable_id"]
        or not waiting_runs_are_current(etl_source)
    ):
        msg = (
            f"{etl_source} {run} has no files in {source.files_relation} and may "
            f"only be held back ({source.waiting_runs_relation}), so its chunks "
            "are kept as they are"
        )
        raise Failure(msg)
    runs = (
        source.run_resources(require_table(LAYER, source.runs_relation))
        .filter(pl.col("run_id") == run)
        .collect()
    )
    documents, unmatched = content_file_documents(etl_source, files, runs)
    if unmatched:
        context.log.warning(
            "%d content files of %s %s have no resource or platform code in %s "
            "and are not chunked",
            unmatched,
            etl_source,
            run,
            source.runs_relation,
        )
    chunkers = active_chunkers(CONTENT_FILE_DOC_KIND)
    failed, _ = content_file_documents(
        etl_source,
        files.filter(
            (pl.col("extraction_status") == FAILED_EXTRACTION)
            & pl.col("content").is_null()
        ),
        runs,
    )
    carried = carried_chunks(
        failed,
        read_rows_by_key(
            LAYER,
            CONTENT_FILE_CHUNKS_KEY.path[-1],
            CHUNK_SCHEMA.names(),
            "doc_key",
            sorted(document.doc_key for document in failed),
            etl_source=etl_source,
            run_readable_id=run,
        )
        if failed
        else None,
        [chunker.chunker_id for chunker in chunkers],
    )
    chunks = pl.concat(
        [chunk_frame(documents, chunkers, source.files_relation), carried]
    ).with_columns(
        pl.lit(etl_source).alias("etl_source"),
        pl.lit(run).alias("run_readable_id"),
    )
    return Output(
        chunks,
        metadata={
            "row_count": MetadataValue.int(chunks.height),
            "document_count": MetadataValue.int(len(documents)),
            "unmatched_file_count": MetadataValue.int(unmatched),
            "failed_file_count": MetadataValue.int(len(failed)),
            "failed_file_with_chunks_count": MetadataValue.int(
                carried["doc_key"].n_unique()
            ),
        },
    )


@asset(
    key=TOPIC_CHUNKS_KEY,
    deps=[TOPICS_SOURCE_KEY],
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    code_version=chunkers_version(TOPIC_DOC_KIND),
    automation_condition=upstream_or_code_changes(),
    description=(
        "One row per MIT Learn topic per chunker of the topic strategies, with the "
        "topic's point id (its topic_uuid)."
    ),
)
def topic_embedding_chunks() -> Output[pl.DataFrame]:
    """Chunk every topic name; Learn embeds each one whole."""
    topics = require_table("staging", TOPICS_RELATION).collect()
    chunks = chunk_frame(
        topic_documents(topics), active_chunkers(TOPIC_DOC_KIND), TOPICS_RELATION
    )
    return Output(chunks, metadata={"row_count": MetadataValue.int(chunks.height)})


def course_metadata_source_documents(now: datetime) -> list[Document]:
    """Render every resource's course-metadata document from the warehouse.

    :param now: the time to render at, which picks each resource's best run
    :rtype: list[Document]
    """
    return course_metadata_documents(
        require_table(LAYER, COURSE_METADATA_RELATION).collect(),
        require_table(LAYER, COURSE_METADATA_RUNS_RELATION).collect(),
        require_table(LAYER, COURSE_METADATA_CHILDREN_RELATION).collect(),
        # e.g. https://learn.mit.edu, for product pages and offeror channels
        os.environ["LEARN_APP_BASE_URL"],
        now,
    )


@asset(
    key=COURSE_METADATA_CHUNKS_KEY,
    deps=COURSE_METADATA_SOURCE_KEYS,
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    code_version=chunkers_version(COURSE_METADATA_DOC_KIND),
    automation_condition=upstream_or_code_changes(),
    description=(
        "One row per chunk of each catalog resource's course-metadata document "
        "(Learn's LearningResourceMetadataDisplaySerializer) per chunker of the "
        "course-metadata strategies, with Learn's point id for the chunk."
    ),
)
def course_metadata_embedding_chunks() -> Output[pl.DataFrame]:
    """Render and chunk every resource's document, as of now.

    A document names the best run current when it is rendered, as Learn's does,
    so the models' daily rebuild renders it again.
    """
    documents = course_metadata_source_documents(datetime.now(tz=UTC))
    chunks = chunk_frame(
        documents,
        active_chunkers(COURSE_METADATA_DOC_KIND),
        COURSE_METADATA_RELATION,
    )
    return Output(
        chunks,
        metadata={
            "row_count": MetadataValue.int(chunks.height),
            "document_count": MetadataValue.int(len(documents)),
        },
    )


class EmbeddingVectorsConfig(Config):
    strategy_ids: list[str] | None = Field(
        default=None,
        description=(
            "Strategies to embed. Unset embeds the serving strategies; name a "
            "candidate here to embed it. Strategies not named keep their stored "
            "vectors."
        ),
    )
    max_workers: int = Field(default=1, ge=1, description="Requests in flight")


def embed_vectors(  # noqa: PLR0913
    context: AssetExecutionContext,
    config: EmbeddingVectorsConfig,
    embeddings: EmbeddingsResource,
    *,
    doc_kind: str,
    chunks: pl.DataFrame,
    stored_lookup: StoredLookup,
    stored: pl.DataFrame | None,
    learn_fetch: PointFetch | None,
) -> tuple[pl.DataFrame, dict[str, MetadataValue], list[str]]:
    """Embed a partition's chunks under each strategy of the run.

    A text is taken, in order, from this run, from the vector table, or from
    Learn's point for the chunk when Learn embedded the same text in the same
    vector space, and is embedded only when none has it.

    :param context: the asset context, for logs and the run id
    :param config: the run's strategies and concurrency
    :param embeddings: the embedder resource
    :param doc_kind: the kind of document the asset embeds
    :param chunks: the partition's chunk rows
    :param stored_lookup: stored vectors of a vector space by input checksum:
        the whole table's for topics, the sibling runs' for a content-file run
    :param stored: the partition's stored vector rows
    :param learn_fetch: reads Learn's points by id, ``None`` where there is no
        Learn cluster
    :returns: the rows to write, their metadata, and one message per strategy
        with failed requests
    :rtype: tuple[pl.DataFrame, dict[str, MetadataValue], list[str]]
    """
    chosen = strategies_for_run(doc_kind, config.strategy_ids)
    embedded_at = datetime.now(tz=UTC)
    frames = []
    metadata: dict[str, MetadataValue] = {}
    failures = []
    # This run's vectors by vector space and input checksum, so a later strategy
    # in the same space reuses what an earlier one embedded.
    this_run: dict[str, pl.DataFrame] = {}

    def lookup(
        vector_space: str,
        checksums: Iterable[str],
        strategy_chunks: pl.DataFrame,
        vector_length: int,
        imported: list[pl.DataFrame],
    ) -> pl.DataFrame:
        wanted = set(checksums)
        found = [
            this_run.get(vector_space, no_vectors()).filter(
                pl.col("input_checksum").is_in(sorted(wanted))
            )
        ]
        missing = wanted - checksums_of(found[0])
        found.append(stored_lookup(vector_space, missing))
        missing -= checksums_of(found[-1])
        if learn_fetch is not None and missing and vector_space == LEARN_VECTOR_SPACE:
            imported.append(
                learn_vectors(
                    learn_fetch,
                    point_ids_by_checksum(strategy_chunks, missing),
                    vector_length,
                )
            )
            found.append(imported[-1])
        return pl.concat(found)

    for strategy in chosen:
        strategy_chunks = chunks.filter(
            pl.col("chunker_id") == strategy.chunker.chunker_id
        )
        pairs = stored_chunks(strategy_chunks)
        imported: list[pl.DataFrame] = []
        frame, outcome = embed_strategy(
            strategy,
            pairs,
            embeddings.embedder(strategy),
            partial(
                lookup,
                strategy_chunks=strategy_chunks,
                vector_length=strategy.model.vector_length,
                imported=imported,
            ),
            embedded_at=embedded_at,
            max_workers=config.max_workers,
            logger=context.log,
        )
        space = strategy.model.vector_space_id
        this_run[space] = pl.concat(
            [this_run.get(space, no_vectors()), frame.select(KNOWN_SCHEMA.names())]
        ).unique("input_checksum", keep="first", maintain_order=True)
        imported_texts = sum(found.height for found in imported)
        frames.append(frame)
        context.log.info(
            "%s: %d chunks, %d texts embedded, %d reused (%d of them from Learn), "
            "%d chunks failed",
            strategy.strategy_id,
            outcome.chunks,
            outcome.embedded_texts,
            outcome.reused_texts,
            imported_texts,
            outcome.failed_chunks,
        )
        prefix = strategy.strategy_id
        metadata |= {
            f"{prefix}/embedded_texts": MetadataValue.int(outcome.embedded_texts),
            f"{prefix}/reused_texts": MetadataValue.int(outcome.reused_texts),
            f"{prefix}/imported_texts": MetadataValue.int(imported_texts),
            f"{prefix}/failed_chunks": MetadataValue.int(outcome.failed_chunks),
            f"{prefix}/input_tokens": MetadataValue.int(outcome.input_tokens),
        }
        if outcome.failure is not None:
            failures.append(f"{strategy.strategy_id}: {outcome.failure}")
    rows = merge_vectors(
        pl.concat(frames) if frames else pl.DataFrame(schema=EMBEDDED_SCHEMA),
        stored,
        [strategy.strategy_id for strategy in chosen],
        context.run.run_id,
        chunks["chunk_key"],
    )
    metadata["row_count"] = MetadataValue.int(rows.height)
    return rows, metadata, failures


def _fail_on_request_failures(failures: list[str]) -> None:
    # After the output, so what succeeded is stored and the next run sends only
    # the chunks that failed.
    if failures:
        raise Failure(
            description=f"Some embedding requests failed. {' '.join(failures)}",
            metadata={"failed_strategies": len(failures)},
        )


@asset(
    key=CONTENT_FILE_VECTORS_KEY,
    partitions_def=CONTENT_FILE_PARTITIONS,
    deps=[CONTENT_FILE_CHUNKS_KEY],
    group_name=GROUP_NAME,
    io_manager_key="learn_embeddings_io_manager",
    metadata=_PARTITIONED_METADATA,
    # No code version: a new strategy is embedded when a run names it, never by
    # a deploy re-running every partition.
    automation_condition=upstream_or_code_changes(),
    description=(
        "One row per content-file chunk per strategy, keyed (chunk_key, "
        "strategy_id), with the vector, its vector space and the checksum of the "
        "text embedded."
    ),
)
def content_file_embedding_vectors(
    context: AssetExecutionContext,
    config: EmbeddingVectorsConfig,
    embeddings: EmbeddingsResource,
    learn_vectors: LearnVectorsResource,
):
    """Embed one course run's chunks, reusing the stored vectors of the run's
    resource's runs and Learn's vectors of the texts it embedded.
    """
    etl_source, run = partition_run(context.partition_key)
    in_partition = {"etl_source": etl_source, "run_readable_id": run}
    chunks = require_rows(
        LAYER,
        CONTENT_FILE_CHUNKS_KEY.path[-1],
        CHUNK_SCHEMA.names(),
        **in_partition,
    )
    source = CONTENT_FILE_SOURCES[etl_source]
    siblings = sibling_runs(
        source.run_resources(require_table(LAYER, source.runs_relation)).collect(),
        run,
    )
    # The stored vectors searched are those of the run's resource's runs. The
    # table is partitioned by run and a checksum prunes no files, so a search of
    # the whole table would read every run's vectors for each run. Here the
    # siblings' checksums are read first, a few columns of pruned partitions,
    # then the vectors of the wanted texts from as few siblings as hold them.
    # A text shared only with another course is taken from Learn or embedded
    # again.
    vectors_table = CONTENT_FILE_VECTORS_KEY.path[-1]
    others = [sibling for sibling in siblings if sibling != run]
    stored = read_rows(LAYER, vectors_table, VECTOR_SCHEMA.names(), **in_partition)

    @cache
    def sibling_index() -> pl.DataFrame | None:
        # Read once, and only when a text is missing from the run's own rows.
        if not others:
            return None
        return read_rows_by_key(
            LAYER,
            vectors_table,
            ["run_readable_id", "vector_space", "input_checksum"],
            "run_readable_id",
            others,
            etl_source=etl_source,
        )

    def stored_lookup(vector_space: str, checksums: Iterable[str]) -> pl.DataFrame:
        # The run's own rows are already read, and on a re-run hold nearly
        # every text, so the siblings are read only for the rest.
        wanted_all = set(checksums)
        found = [
            known_vectors(
                stored.lazy() if stored is not None else None, vector_space, wanted_all
            )
        ]
        missing = wanted_all - checksums_of(found[0])
        index = sibling_index() if missing else None
        if index is None:
            return found[0]
        for sibling, wanted in sibling_reads(index, vector_space, missing).items():
            rows = read_rows_by_key(
                LAYER,
                vectors_table,
                list(STORED_VECTOR_COLUMNS),
                "input_checksum",
                wanted,
                etl_source=etl_source,
                run_readable_id=sibling,
                vector_space=vector_space,
            )
            if rows is not None:
                found.append(known_vectors(rows.lazy(), vector_space, wanted))
        return pl.concat(found)

    rows, metadata, failures = embed_vectors(
        context,
        config,
        embeddings,
        doc_kind=CONTENT_FILE_DOC_KIND,
        chunks=chunks,
        stored_lookup=stored_lookup,
        stored=stored,
        learn_fetch=learn_vectors.fetch(
            LEARN_CONTENT_FILES_COLLECTION, text_field="chunk_content"
        ),
    )
    yield Output(
        rows.with_columns(
            pl.lit(etl_source).alias("etl_source"),
            pl.lit(run).alias("run_readable_id"),
        ),
        metadata=metadata,
    )
    _fail_on_request_failures(failures)


@asset(
    key=TOPIC_VECTORS_KEY,
    deps=[TOPIC_CHUNKS_KEY],
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    automation_condition=upstream_or_code_changes(),
    description=(
        "One row per topic chunk per strategy, keyed (chunk_key, strategy_id), "
        "with the vector, its vector space and the checksum of the text embedded."
    ),
)
def topic_embedding_vectors(
    context: AssetExecutionContext,
    config: EmbeddingVectorsConfig,
    embeddings: EmbeddingsResource,
    learn_vectors: LearnVectorsResource,
):
    """Embed the topic chunks, reusing every stored vector of the space and
    Learn's vectors of the names it embedded.
    """
    chunks = require_table(LAYER, TOPIC_CHUNKS_KEY.path[-1]).collect()
    vectors = read_table(LAYER, TOPIC_VECTORS_KEY.path[-1])
    # The table is one row per topic and strategy, so it is read once and the
    # stored-vector lookups search it in memory.
    stored = vectors.collect() if vectors is not None else None
    rows, metadata, failures = embed_vectors(
        context,
        config,
        embeddings,
        doc_kind=TOPIC_DOC_KIND,
        chunks=chunks,
        stored_lookup=partial(
            known_vectors, stored.lazy() if stored is not None else None
        ),
        stored=stored,
        learn_fetch=learn_vectors.fetch(LEARN_TOPICS_COLLECTION, text_field="name"),
    )
    yield Output(rows, metadata=metadata)
    _fail_on_request_failures(failures)


@asset(
    key=COURSE_METADATA_VECTORS_KEY,
    deps=[COURSE_METADATA_CHUNKS_KEY],
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    automation_condition=upstream_or_code_changes(),
    description=(
        "One row per course-metadata chunk per strategy, keyed (chunk_key, "
        "strategy_id), with the vector, its vector space and the checksum of the "
        "text embedded."
    ),
)
def course_metadata_embedding_vectors(
    context: AssetExecutionContext,
    config: EmbeddingVectorsConfig,
    embeddings: EmbeddingsResource,
    learn_vectors: LearnVectorsResource,
):
    """Embed the course-metadata chunks, reusing every stored vector of the space
    and Learn's vectors of the chunks it embedded with the same text.
    """
    chunks = require_table(LAYER, COURSE_METADATA_CHUNKS_KEY.path[-1]).collect()
    vectors = read_table(LAYER, COURSE_METADATA_VECTORS_KEY.path[-1])
    stored = vectors.collect() if vectors is not None else None
    rows, metadata, failures = embed_vectors(
        context,
        config,
        embeddings,
        doc_kind=COURSE_METADATA_DOC_KIND,
        chunks=chunks,
        stored_lookup=partial(
            known_vectors, stored.lazy() if stored is not None else None
        ),
        stored=stored,
        learn_fetch=learn_vectors.fetch(
            LEARN_CONTENT_FILES_COLLECTION, text_field="chunk_content"
        ),
    )
    yield Output(rows, metadata=metadata)
    _fail_on_request_failures(failures)


@asset(
    key=STRATEGIES_KEY,
    group_name=GROUP_NAME,
    metadata=_TABLE_METADATA,
    code_version=strategies_version(),
    automation_condition=upstream_or_code_changes(),
    description=(
        "A copy of ml/embedding_strategies.yaml, one row per strategy, for joins "
        "with the chunk and vector tables."
    ),
)
def embedding_strategies() -> Output[pl.DataFrame]:
    """Write the strategy file as a table."""
    rows = pl.DataFrame(
        [
            {
                "strategy_id": strategy.strategy_id,
                "doc_kind": strategy.doc_kind,
                "role": strategy.role,
                "chunker_id": strategy.chunker.chunker_id,
                "chunker": strategy.chunker.model_dump_json(),
                "model_id": strategy.model.model_id,
                "vector_space": strategy.model.vector_space_id,
                "model": strategy.model.model_dump_json(),
                "context_template": strategy.context_template,
                "qdrant": strategy.qdrant.model_dump_json()
                if strategy.qdrant is not None
                else None,
                "notes": strategy.notes,
            }
            for strategy in strategies().values()
        ],
        schema={
            "strategy_id": pl.String,
            "doc_kind": pl.String,
            "role": pl.String,
            "chunker_id": pl.String,
            "chunker": pl.String,
            "model_id": pl.String,
            "vector_space": pl.String,
            "model": pl.String,
            "context_template": pl.String,
            "qdrant": pl.String,
            "notes": pl.String,
        },
    )
    return Output(rows, metadata={"row_count": MetadataValue.int(rows.height)})
