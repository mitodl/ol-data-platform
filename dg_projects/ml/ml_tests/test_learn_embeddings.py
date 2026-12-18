"""Materialize the Learn embedding assets against an in-memory warehouse and a fake
embedder.

Tables live in a dict keyed by table name. The IO manager replaces a partition's
rows, as the Iceberg IO manager's overwrite of a partition does, so a second
materialization reads what the first wrote. The embedder counts its calls and
returns a vector made from the text, so a test can tell which texts were sent.
"""

import json
import math
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import polars as pl
import pyarrow as pa
import pytest
from dagster import (
    AssetCheckSeverity,
    AssetKey,
    AssetSelection,
    DagsterInstance,
    Definitions,
    IOManager,
    MultiPartitionKey,
    build_sensor_context,
    materialize,
)
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from ml.assets import learn_embeddings as assets
from ml.assets.learn_embedding_checks import (
    COVERAGE_CHECK_NAME,
    check_result,
    content_file_vectors_match_learn,
    learn_content_file_collection_coverage,
    learn_parity_definitions,
    topic_vectors_match_learn,
)
from ml.assets.learn_embeddings import (
    CONTENT_FILE_CHUNKS_KEY,
    CONTENT_FILE_PAYLOAD_KEY,
    CONTENT_FILE_TABLE_PROPERTIES,
    CONTENT_FILE_TEXT_KEY,
    CONTENT_FILE_VECTORS_KEY,
    COURSE_METADATA_CHUNKS_KEY,
    COURSE_METADATA_VECTORS_KEY,
    EMPTY_TEXT_VERSION,
    TOPIC_CHUNKS_KEY,
    TOPIC_VECTORS_KEY,
    content_file_embedding_chunks,
    content_file_embedding_vectors,
    content_file_text_versions,
    content_file_versions,
    course_metadata_embedding_chunks,
    course_metadata_embedding_vectors,
    embedding_strategies,
    learn_content_file_text,
    topic_embedding_chunks,
    topic_embedding_vectors,
)
from ml.lib import warehouse
from ml.lib.learn_embeddings import (
    CONTENT_FILE_SOURCES,
    COURSE_METADATA_CHILDREN_RELATION,
    COURSE_METADATA_RELATION,
    COURSE_METADATA_RUNS_RELATION,
    KNOWN_SCHEMA,
    LEARN_MODEL_ID,
    STRATEGIES_PATH,
    TOPICS_RELATION,
    embed_strategy,
    known_vectors,
    learn_vectors,
    sibling_reads,
    sibling_runs,
    strategies,
)
from ml.lib.learn_parity import (
    CosineStats,
    LearnPoint,
    compare_with_learn,
    point_counts_by_category,
)
from ml.resources.learn_vectors import LearnVectorsResource
from ml.sensors.learn_embeddings import (
    learn_content_file_text_sensor,
)
from ol_llm import LLMRejected, LLMUnavailable
from ol_orchestrate.lib.embeddings.documents import Document, md5_hex
from ol_orchestrate.lib.embeddings.learn import LEARN_V1_CONTENT_FILES
from ol_orchestrate.lib.embeddings.models import EmbeddingBatch, EmbeddingModelSpec
from ol_orchestrate.lib.embeddings.pipeline import chunk_documents, chunk_key
from ol_orchestrate.lib.embeddings.strategy import EmbeddingStrategy
from ol_orchestrate.resources.embeddings import EmbeddingsResource, QdrantResource
from ol_orchestrate.resources.secrets.vault import Vault
from pydantic_ai.embeddings.result import EmbedInputType
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError, ValidationException
from pyiceberg.expressions import And, BooleanExpression, EqualTo
from qdrant_client import QdrantClient, models

RUN = "course-v1:MITxT+18.01x+1T2026"
RESOURCE = "course-v1:MITxT+18.01x"
# Another run of RESOURCE.
SIBLING_RUN = "course-v1:MITxT+18.01x+3T2025"
PARTITION = MultiPartitionKey({"etl_source": "mitxonline", "run": RUN})
VECTOR_LENGTH = 3072
TOPIC_UUID = "8b9d6f0a-3c1e-4e7a-9a52-1f0d2c3b4a59"


# ---------------------------------------------------------------- fake warehouse
class Warehouse(IOManager):
    """Replace a partition's rows, or the whole table when unpartitioned."""

    def __init__(self, tables: dict[str, pl.DataFrame]) -> None:
        self.tables = tables

    def handle_output(self, context, obj: pl.DataFrame) -> None:
        table = context.asset_key.path[-1]
        previous = self.tables.get(table)
        if context.has_partition_key and previous is not None:
            dimensions = context.partition_key.keys_by_dimension
            previous = previous.filter(
                ~(
                    (pl.col("etl_source") == dimensions["etl_source"])
                    & (pl.col("run_readable_id") == dimensions["run"])
                )
            )
            obj = pl.concat([previous, obj], how="diagonal")
        self.tables[table] = obj

    def load_input(self, context) -> None:
        raise NotImplementedError


# When each fake table was last built, in ms; a table not named here reads 0.
BUILT_AT: dict[str, int] = {}
PAYLOAD_RELATIONS = {
    source.payload_runs_relation for source in CONTENT_FILE_SOURCES.values()
}
PAYLOAD_IDENTITY_SCHEMA = {
    "etl_source": pl.String,
    "run_readable_id": pl.String,
    "resource_readable_id": pl.String,
    "platform_code": pl.String,
}


def derived_payload_runs(
    store: dict[str, pl.DataFrame], table_name: str
) -> pl.DataFrame:
    """Return a payload model with a row for every run of the runs models loaded.

    A test that stores the payload model itself reads that instead.
    """
    return pl.concat(
        [
            pl.DataFrame(schema=PAYLOAD_IDENTITY_SCHEMA),
            *(
                source.run_resources(store[source.runs_relation].lazy())
                .select(
                    pl.lit(etl_source).alias("etl_source"),
                    pl.col("run_id").alias("run_readable_id"),
                    pl.col("readable_id").alias("resource_readable_id"),
                    "platform_code",
                )
                .collect()
                for etl_source, source in CONTENT_FILE_SOURCES.items()
                if source.payload_runs_relation == table_name
                and source.runs_relation in store
            ),
        ]
    )


@pytest.fixture
def tables(monkeypatch) -> dict[str, pl.DataFrame]:
    store: dict[str, pl.DataFrame] = {}
    BUILT_AT.clear()

    def load_table(_database_name: str, table_name: str) -> Any:
        if table_name not in store:
            raise NoSuchTableError(table_name)
        return SimpleNamespace(
            metadata=SimpleNamespace(last_updated_ms=BUILT_AT.get(table_name, 0))
        )

    def read(database_name: str, table_name: str) -> pl.LazyFrame:
        assert database_name.startswith("ol_warehouse_production_test_")
        if table_name not in store and table_name in PAYLOAD_RELATIONS:
            return derived_payload_runs(store, table_name).lazy()
        if table_name not in store:
            raise NoSuchTableError(table_name)
        return store[table_name].lazy()

    def read_matching(database_name, table_name, columns, equals) -> pl.DataFrame:
        rows = read(database_name, table_name).filter(
            *(pl.col(column) == value for column, value in equals.items())
        )
        return rows.select(columns).collect()

    def read_by_key(
        database_name, table_name, columns, key_column, keys, *, equals=None
    ) -> pl.DataFrame:
        rows = read(database_name, table_name).filter(
            pl.col(key_column).is_in(list(keys)),
            *(pl.col(column) == value for column, value in (equals or {}).items()),
        )
        return rows.select(columns).collect()

    monkeypatch.setattr(warehouse, "get_dbt_model_as_dataframe", read)
    monkeypatch.setattr(warehouse, "load_matching_rows", read_matching)
    monkeypatch.setattr(warehouse, "load_rows_by_key", read_by_key)
    monkeypatch.setattr(warehouse, "load_dbt_model_table", load_table)
    return store


# ------------------------------------------------------------------ fake embedder
class FakeEmbedder:
    """Return ``[len(text), 1, 0, ...]`` and record each call's texts.

    A text in ``failing`` makes its request raise LLMUnavailable, and one in
    ``rejected`` makes the provider reject it with a 400.
    """

    def __init__(
        self,
        spec: EmbeddingModelSpec,
        calls: list[list[str]],
        failing: set[str],
        rejected: set[str],
    ) -> None:
        self.spec = spec
        self.calls = calls
        self.failing = failing
        self.rejected = rejected

    def embed(
        self, texts: Sequence[str], *, input_type: EmbedInputType
    ) -> EmbeddingBatch:
        assert input_type == "document"
        self.calls.append(list(texts))
        if self.failing & set(texts):
            msg = "provider down"
            raise LLMUnavailable(msg, use_case="test", model=self.spec.model)
        if self.rejected & set(texts):
            msg = "invalid input"
            raise LLMRejected(
                msg, use_case="test", model=self.spec.model, status_code=400
            )
        return EmbeddingBatch(
            vectors=[
                [float(len(text)), 1.0] + [0.0] * (VECTOR_LENGTH - 2) for text in texts
            ],
            input_tokens=len(texts),
        )


CALLS: list[list[str]] = []
FAILING: set[str] = set()
REJECTED: set[str] = set()


class FakeEmbeddings(EmbeddingsResource):
    def setup_for_execution(self, context) -> None:
        pass

    def embedder(self, strategy: EmbeddingStrategy) -> FakeEmbedder:
        return FakeEmbedder(strategy.model, CALLS, FAILING, REJECTED)


@pytest.fixture(autouse=True)
def calls() -> list[list[str]]:
    CALLS.clear()
    FAILING.clear()
    REJECTED.clear()
    return CALLS


def fake_embeddings() -> FakeEmbeddings:
    return FakeEmbeddings(
        vault=Vault(vault_addr="https://vault.example.com", vault_auth_type="token"),
        environment="test",
    )


# ------------------------------------------------------------------------ fixtures
def source_path(key: str) -> str:
    """Return an Open edX export path for a test file, unlike its Learn key."""
    return f"course/html/{key.replace(':', '_')}.xml"


def content_files(**contents: str | None) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "etl_source": "mitxonline",
                "run_readable_id": RUN,
                "key": key,
                "source_path": source_path(key),
                "content": content,
                "checksum": md5_hex(content) if content else None,
                "file_type": None,
                "file_extension": ".html",
                "extraction_status": "extracted" if content else None,
                # The payload-only columns (ContentFileSource.payload_columns);
                # content_tags is only OCW's, and the other models ignore it.
                "edx_module_id": None,
                "title": key,
                "description": None,
                "url": None,
                "content_type": "file",
                "content_tags": "[]",
            }
            for key, content in contents.items()
        ],
        schema_overrides={
            "content": pl.String,
            "extraction_status": pl.String,
            "edx_module_id": pl.String,
            "description": pl.String,
            "url": pl.String,
        },
    )


def failed(files: pl.DataFrame, *keys: str) -> pl.DataFrame:
    """Mark files' text extraction failed, as the content-file models keep them."""
    is_failed = pl.col("key").is_in(keys)
    return files.with_columns(
        pl.when(is_failed).then(None).otherwise(pl.col(name)).alias(name)
        for name in ("content", "checksum")
    ).with_columns(
        pl.when(is_failed)
        .then(pl.lit("failed"))
        .otherwise(pl.col("extraction_status"))
        .alias("extraction_status")
    )


def runs() -> pl.DataFrame:
    return pl.DataFrame(
        [
            {"readable_id": RESOURCE, "run_id": RUN},
            {"readable_id": RESOURCE, "run_id": SIBLING_RUN},
            {"readable_id": "course-v1:MITxT+other", "run_id": "other-run"},
        ]
    )


def waiting_runs(*held: tuple[str, str]) -> pl.DataFrame:
    return pl.DataFrame(
        [{"etl_source": source, "run_readable_id": run} for source, run in held],
        schema={"etl_source": pl.String, "run_readable_id": pl.String},
    )


def load_sources(tables: dict[str, pl.DataFrame], **contents: str | None) -> None:
    tables["integrations__learn__content_files"] = content_files(**contents)
    tables["integrations__learn__mitxonline_runs"] = runs()
    tables["integrations__learn__content_file_waiting_runs"] = waiting_runs()


def instance() -> DagsterInstance:
    created = DagsterInstance.ephemeral()
    created.add_dynamic_partitions("learn_content_file_run", [RUN])
    return created


def build_content_files(tables, dagster_instance: DagsterInstance | None = None):
    return materialize(
        [content_file_embedding_chunks, content_file_embedding_vectors],
        partition_key=PARTITION,
        instance=dagster_instance or instance(),
        resources={
            "learn_embeddings_io_manager": Warehouse(tables),
            "embeddings": fake_embeddings(),
            "learn_vectors": LearnVectorsResource(),
        },
        raise_on_error=False,
    )


def text_events(result: Any) -> list[Any]:
    """Return a sensor result's text-version observations, one per run."""
    return [
        event
        for event in result.asset_events
        if event.asset_key == CONTENT_FILE_TEXT_KEY
    ]


def learn_point_id(*parts: str) -> str:
    """Learn's content-file point id, written out from vector_point_key."""
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, ".".join(parts)))


# ---------------------------------------------------------------------- strategies
def test_learn_v1_content_files_is_the_library_strategy():
    content_files = strategies()["learn_v1_content_files"]

    # Learn calls OpenAI; the platform calls Azure OpenAI's deployment of the
    # same model, in the same vector space.
    assert content_files.model.model == "azure:text-embedding-3-large"
    assert LEARN_V1_CONTENT_FILES.model.model == "openai:text-embedding-3-large"
    assert content_files.model.vector_space_id == "text-embedding-3-large@3072"
    assert (
        content_files.model.vector_space_id
        == LEARN_V1_CONTENT_FILES.model.vector_space_id
    )
    assert (
        content_files.model_copy(
            update={
                "model": content_files.model.model_copy(
                    update={"model": LEARN_V1_CONTENT_FILES.model.model}
                )
            }
        )
        == LEARN_V1_CONTENT_FILES
    )


def test_learn_v1_topics_is_learns_topic_configuration():
    topics = strategies()["learn_v1_topics"]

    assert topics.doc_kind == "topic"
    assert topics.role == "serving"
    assert topics.model.model_id == "azure:text-embedding-3-large@3072"
    assert topics.model.vector_space_id == "text-embedding-3-large@3072"
    assert topics.context_template is None
    assert topics.qdrant is not None
    assert (topics.qdrant.dense_vector_name, topics.qdrant.sparse_vector_name) == (
        "text-embedding-3-large",
        "bm25",
    )


def test_strategy_file_ships_with_the_package():
    assert STRATEGIES_PATH.is_file()


# -------------------------------------------------------------------- chunk keys
def test_content_file_chunks_carry_learns_point_ids(tables):
    """The document is keyed by the export path, the point id by Learn's key."""
    load_sources(tables, **{"block-v1:a": "Limits and derivatives.", "empty": None})

    result = build_content_files(tables)

    assert result.success
    chunks = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]
    assert chunks.height == 1
    row = chunks.row(0, named=True)
    doc_key = f"mitxonline/{RUN}/course/html/block-v1_a.xml"
    assert row["doc_key"] == doc_key
    assert row["point_id"] == learn_point_id(
        "mitxonline", RESOURCE, RUN, "block-v1:a", "0"
    )
    assert row["chunk_key"] == chunk_key(
        doc_key, LEARN_V1_CONTENT_FILES.chunker.chunker_id, 0
    )
    # Learn's chunk-0 payload checksum is the file's checksum, the MD5 of content.
    assert row["text_checksum"] == md5_hex("Limits and derivatives.")
    assert (row["etl_source"], row["run_readable_id"]) == ("mitxonline", RUN)


def test_long_files_keep_learns_chunk_numbers(tables):
    text = " ".join(f"word{number}" for number in range(2000))
    load_sources(tables, **{"block-v1:long": text})

    build_content_files(tables)

    chunks = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].sort("chunk_number")
    assert chunks.height > 1
    assert chunks["point_id"].to_list() == [
        learn_point_id("mitxonline", RESOURCE, RUN, "block-v1:long", str(number))
        for number in chunks["chunk_number"]
    ]


def test_files_without_a_resource_are_not_chunked(tables):
    load_sources(tables, **{"block-v1:a": "text"})
    tables["integrations__learn__mitxonline_runs"] = runs().filter(
        pl.col("run_id") != RUN
    )

    result = build_content_files(tables)

    assert result.success
    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].is_empty()
    assert CALLS == []


def build_chunks(tables, etl_source: str, run: str) -> Any:
    dagster_instance = DagsterInstance.ephemeral()
    dagster_instance.add_dynamic_partitions("learn_content_file_run", [run])
    return materialize(
        [content_file_embedding_chunks],
        partition_key=MultiPartitionKey({"etl_source": etl_source, "run": run}),
        instance=dagster_instance,
        resources={"learn_embeddings_io_manager": Warehouse(tables)},
    )


def test_ocw_chunks_take_the_course_as_resource(tables):
    run = "3a6b5c0f1e2d4c5b8a7f6e5d4c3b2a10"  # pragma: allowlist secret
    course = "18.01+fall_2006"
    key = "courses/18-01-single-variable-calculus-fall-2006/resources/notes/"
    # The OCW model has no source_path: its key is the S3 prefix of data.json.
    tables["integrations__learn__ocw_content_files"] = content_files(
        **{key: "Lecture notes."}
    ).with_columns(
        pl.lit("ocw").alias("etl_source"),
        pl.lit(run).alias("run_readable_id"),
        pl.lit(None, pl.String).alias("source_path"),
    )
    tables["integrations__learn__ocw_courses"] = pl.DataFrame(
        [{"readable_id": course, "run_id": run}]
    )
    result = build_chunks(tables, "ocw", run)

    assert result.success
    row = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].row(0, named=True)
    assert row["point_id"] == learn_point_id("ocw", course, run, key, "0")
    assert row["doc_key"] == f"ocw/{run}/{key}"
    assert row["source_relation"] == "integrations__learn__ocw_content_files"


def test_canvas_chunks_take_the_course_as_resource(tables):
    course = "14566-18.01"
    run = f"{course}+canvas"
    key = "block-v1:14566-18.01+canvas+type@syllabus+block@syllabus"
    # A file at the root of the archive, which the view gives a leading /.
    path = "/syllabus.pdf"
    tables["integrations__learn__canvas_content_files"] = content_files(
        **{key: "Lecture notes."}
    ).with_columns(
        pl.lit("canvas").alias("etl_source"),
        pl.lit(run).alias("run_readable_id"),
        pl.lit(path).alias("source_path"),
        pl.lit(".pdf").alias("file_extension"),
    )
    tables["integrations__learn__canvas_courses"] = pl.DataFrame(
        [{"readable_id": course, "run_id": run}]
    )
    result = build_chunks(tables, "canvas", run)

    assert result.success
    row = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].row(0, named=True)
    assert row["point_id"] == learn_point_id("canvas", course, run, key, "0")
    assert row["doc_key"] == f"canvas/{run}//syllabus.pdf"
    assert row["source_relation"] == "integrations__learn__canvas_content_files"


XPRO_RUN = "course-v1:xPRO+EMX1+R1"
XPRO_COURSE = "course-v1:xPRO+EMX1"
XPRO_PARTITION = MultiPartitionKey({"etl_source": "xpro", "run": XPRO_RUN})


def load_xpro(tables: dict[str, pl.DataFrame], platform_code: str | None) -> None:
    tables["integrations__learn__content_files"] = content_files(
        **{"block-v1:a": "Program management."}
    ).with_columns(
        pl.lit("xpro").alias("etl_source"), pl.lit(XPRO_RUN).alias("run_readable_id")
    )
    tables["integrations__learn__xpro_runs"] = pl.DataFrame(
        [
            {
                "readable_id": XPRO_COURSE,
                "run_id": XPRO_RUN,
                "platform_code": platform_code,
            }
        ],
        schema={
            "readable_id": pl.String,
            "run_id": pl.String,
            "platform_code": pl.String,
        },
    )
    tables["integrations__learn__content_file_waiting_runs"] = waiting_runs()


def build_xpro_chunks(tables) -> Any:
    return build_chunks(tables, "xpro", XPRO_RUN)


def test_xpro_chunks_take_the_runs_platform_code(tables):
    load_xpro(tables, "emeritus")

    assert build_xpro_chunks(tables).success

    row = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].row(0, named=True)
    assert row["point_id"] == learn_point_id(
        "emeritus", XPRO_COURSE, XPRO_RUN, "block-v1:a", "0"
    )


def test_an_xpro_run_without_a_platform_code_is_not_chunked(tables):
    load_xpro(tables, None)

    assert build_xpro_chunks(tables).success

    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].is_empty()
    # Not offered to the sensor, and emptied once registered.
    assert content_file_text_versions("xpro").is_empty()
    assert content_file_text_versions("xpro", registered=[XPRO_RUN])[
        "text_version"
    ].to_list() == [EMPTY_TEXT_VERSION]


def test_a_platform_change_moves_the_text_version(tables):
    load_xpro(tables, "xpro")
    before = content_file_text_versions("xpro")["text_version"].to_list()
    load_xpro(tables, "simplilearn")

    after = content_file_text_versions("xpro")["text_version"].to_list()

    assert len(before) == len(after) == 1
    assert before != after


def test_a_source_path_change_moves_the_text_version(tables):
    """A file that keeps its Learn key and text but moves in the export re-keys."""
    load_sources(tables, **{"block-v1:a": "Text."})
    before = content_file_text_versions("mitxonline")["text_version"].to_list()
    tables["integrations__learn__content_files"] = tables[
        "integrations__learn__content_files"
    ].with_columns(pl.lit("course/html/moved.xml").alias("source_path"))

    after = content_file_text_versions("mitxonline")["text_version"].to_list()

    assert len(before) == len(after) == 1
    assert before != after


def test_a_run_waits_for_its_payload_row(tables):
    """A run the payload model has no row for yet is neither observed nor emptied."""
    load_sources(tables, **{"block-v1:a": "Text."})
    tables["integrations__learn__content_file_runs"] = pl.DataFrame(
        schema=PAYLOAD_IDENTITY_SCHEMA
    )

    assert content_file_text_versions("mitxonline", registered=[RUN]).is_empty()

    tables["integrations__learn__content_file_runs"] = pl.DataFrame(
        [
            {
                "etl_source": "mitxonline",
                "run_readable_id": RUN,
                "resource_readable_id": RESOURCE,
                "platform_code": "mitxonline",
            }
        ]
    )
    (version,) = content_file_text_versions("mitxonline", registered=[RUN])[
        "text_version"
    ]
    assert version != EMPTY_TEXT_VERSION


def test_a_run_waits_for_a_payload_row_naming_its_current_platform(tables):
    """An xPRO run moved to another platform waits for the payload model to follow.

    Its payload row still names the old platform until the payload model is
    rebuilt, and a point built from it would pair the new code with the old name.
    """
    load_xpro(tables, "emeritus")
    payload_row = {
        "etl_source": "xpro",
        "run_readable_id": XPRO_RUN,
        "resource_readable_id": XPRO_COURSE,
        "platform_code": "xpro",
    }
    tables["integrations__learn__content_file_runs"] = pl.DataFrame([payload_row])

    assert content_file_text_versions("xpro", registered=[XPRO_RUN]).is_empty()

    tables["integrations__learn__content_file_runs"] = pl.DataFrame(
        [{**payload_row, "platform_code": "emeritus"}]
    )
    assert content_file_text_versions("xpro", registered=[XPRO_RUN]).height == 1


def rename_files(tables: dict[str, pl.DataFrame], title: str) -> None:
    files = tables["integrations__learn__content_files"]
    tables["integrations__learn__content_files"] = files.with_columns(
        pl.lit(title).alias("title")
    )


def test_a_file_title_change_moves_only_the_payload_version(tables):
    """A renamed file is projected again without being chunked again."""
    load_sources(tables, **{"block-v1:a": "Text."})
    before = content_file_versions("mitxonline", registered=[RUN])
    rename_files(tables, "Renamed")

    after = content_file_versions("mitxonline", registered=[RUN])

    assert before.height == after.height == 1
    assert after["text_version"].equals(before["text_version"])
    assert not after["payload_version"].equals(before["payload_version"])


def test_a_text_edit_moves_only_the_text_version(tables):
    """Its new checksum is the text version's, so the projection waits for the
    vectors instead of running on the same tick with the old text.
    """
    load_sources(tables, **{"block-v1:a": "Text."})
    before = content_file_versions("mitxonline", registered=[RUN])
    load_sources(tables, **{"block-v1:a": "Edited text."})

    after = content_file_versions("mitxonline", registered=[RUN])

    assert not after["text_version"].equals(before["text_version"])
    assert after["payload_version"].equals(before["payload_version"])


def test_a_run_title_change_moves_only_the_payload_version(tables):
    load_sources(tables, **{"block-v1:a": "Text."})
    payload_row = {
        "etl_source": "mitxonline",
        "run_readable_id": RUN,
        "resource_readable_id": RESOURCE,
        "platform_code": "mitxonline",
        "run_title": "Calculus 1A",
        "course_numbers": ["18.01"],
    }
    tables["integrations__learn__content_file_runs"] = pl.DataFrame([payload_row])
    before = content_file_versions("mitxonline", registered=[RUN])
    tables["integrations__learn__content_file_runs"] = pl.DataFrame(
        [{**payload_row, "run_title": "Calculus 1B"}]
    )

    after = content_file_versions("mitxonline", registered=[RUN])

    assert after["text_version"].equals(before["text_version"])
    assert not after["payload_version"].equals(before["payload_version"])


def test_topic_point_id_is_the_topic_uuid(tables):
    tables[TOPICS_RELATION] = pl.DataFrame(
        [
            {
                "learningresourcetopic_id": 1,
                "learningresourcetopic_name": "Calculus",
                "learningresourcetopic_parent_id": None,
                "learningresourcetopic_uuid": TOPIC_UUID.upper(),
            }
        ]
    )

    def build():
        return materialize(
            [topic_embedding_chunks, topic_embedding_vectors],
            resources={
                "io_manager": Warehouse(tables),
                "embeddings": fake_embeddings(),
                "learn_vectors": LearnVectorsResource(),
            },
        )

    assert build().success
    chunk = tables[TOPIC_CHUNKS_KEY.path[-1]].row(0, named=True)
    assert (chunk["point_id"], chunk["chunk_text"]) == (TOPIC_UUID, "Calculus")
    vectors = tables[TOPIC_VECTORS_KEY.path[-1]]
    assert vectors["strategy_id"].to_list() == ["learn_v1_topics"]
    assert CALLS == [["Calculus"]]

    CALLS.clear()
    assert build().success
    assert CALLS == []
    assert tables[TOPIC_VECTORS_KEY.path[-1]].equals(vectors)


def course_metadata_tables(tables) -> None:
    tables[COURSE_METADATA_RELATION] = pl.DataFrame(
        [
            {
                "platform_code": "mitxonline",
                "readable_id": "course-v1:MITxT+18.01x",
                "resource_type": "course",
                "title": "Calculus",
                "description": "<p>Limits and <b>derivatives</b>.</p>",
                "description_rule": "strip_tags",
                "full_description": None,
                "has_catalog_page": False,
                "page_about": None,
                "page_what_you_learn": None,
                "page_prerequisites": None,
                "page_faqs": None,
                "learn_path": "/courses/course-v1:MITxT+18.01x",
                "url": None,
                "professional": False,
                "certification": False,
                "certification_type": "none",
                "availability": "anytime",
                "delivery": ["online"],
                "location": "",
                "departments": ["Mathematics (School of Science)"],
                "topics": ["Mathematics", "Calculus"],
                "duration": None,
                "platform_name": "MITx Online",
                "offered_by_code": "mitx",
                "offered_by_name": "MITx",
                "offered_by_display_facet": True,
                "offered_by_channel_type": "unit",
                "offered_by_channel_name": "mitx",
                "offered_by_channel_is_published": True,
            }
        ]
    )
    tables[COURSE_METADATA_RUNS_RELATION] = pl.DataFrame(
        schema={
            "platform_code": pl.String,
            "readable_id": pl.String,
            "resource_type": pl.String,
            "run_id": pl.String,
        }
    )
    tables[COURSE_METADATA_CHILDREN_RELATION] = pl.DataFrame(
        schema={
            "platform_code": pl.String,
            "readable_id": pl.String,
            "child_readable_id": pl.String,
            "child_resource_type": pl.String,
            "relation_type": pl.String,
            "position": pl.Int64,
        }
    )


def test_course_metadata_chunks_have_learns_point_ids(tables, monkeypatch):
    monkeypatch.setenv("LEARN_APP_BASE_URL", "https://learn.mit.edu")
    course_metadata_tables(tables)

    def build():
        return materialize(
            [course_metadata_embedding_chunks, course_metadata_embedding_vectors],
            resources={
                "io_manager": Warehouse(tables),
                "embeddings": fake_embeddings(),
                "learn_vectors": LearnVectorsResource(),
            },
        )

    assert build().success
    chunk = tables[COURSE_METADATA_CHUNKS_KEY.path[-1]].row(0, named=True)
    assert chunk["doc_key"] == "mitxonline.course-v1:MITxT+18.01x.course_metadata"
    assert chunk["point_id"] == str(
        uuid.uuid5(
            uuid.NAMESPACE_DNS,
            "mitxonline.course-v1:MITxT+18.01x.course_information.0",
        )
    )
    assert chunk["chunk_text"].startswith("# Information about this course:\n\n")
    assert "Limits and derivatives." in chunk["chunk_text"]
    vectors = tables[COURSE_METADATA_VECTORS_KEY.path[-1]]
    assert vectors["strategy_id"].to_list() == ["learn_v1_course_metadata"]
    assert [[chunk["chunk_text"]]] == CALLS

    CALLS.clear()
    assert build().success
    assert CALLS == []


# ----------------------------------------------------------------------- vectors
def test_unchanged_inputs_embed_nothing(tables, calls):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    dagster_instance = instance()

    assert build_content_files(tables, dagster_instance).success
    first = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert calls == [["First file.", "Second."]]
    assert first["strategy_id"].unique().to_list() == ["learn_v1_content_files"]
    assert first["input_checksum"].sort().to_list() == sorted(
        [md5_hex("First file."), md5_hex("Second.")]
    )
    assert first.schema["vector"] == pl.List(pl.Float32)

    calls.clear()
    assert build_content_files(tables, dagster_instance).success

    assert calls == []
    second = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert second.sort("chunk_key").equals(first.sort("chunk_key"))


def test_a_changed_chunk_alone_is_embedded(tables, calls):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    dagster_instance = instance()
    build_content_files(tables, dagster_instance)
    first = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]

    calls.clear()
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Changed."})
    assert build_content_files(tables, dagster_instance).success

    assert calls == [["Changed."]]
    second = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert second.height == 2
    assert md5_hex("Second.") not in second["input_checksum"].to_list()
    unchanged = second.filter(pl.col("input_checksum") == md5_hex("First file."))
    assert (
        unchanged["run_id"].to_list()
        == first.filter(pl.col("input_checksum") == md5_hex("First file."))[
            "run_id"
        ].to_list()
    )


def stored_vector(
    text: str, model_id: str, vector_space: str, run: str = SIBLING_RUN
) -> pl.DataFrame:
    """Return a vector row of another run, as the vector table stores it."""
    return pl.DataFrame(
        {
            "chunk_key": ["elsewhere"],
            "strategy_id": ["learn_v1_content_files"],
            "model_id": [model_id],
            "vector_space": [vector_space],
            "input_checksum": [md5_hex(text)],
            "vector": [[9.0] * VECTOR_LENGTH],
            "embedded_at": [None],
            "run_id": ["earlier"],
            "etl_source": ["mitxonline"],
            "run_readable_id": [run],
        },
        schema_overrides={
            "vector": pl.List(pl.Float32),
            "embedded_at": pl.Datetime("us", "UTC"),
        },
    )


def test_a_text_stored_under_another_course_is_not_searched(tables, calls):
    load_sources(tables, **{"block-v1:a": "Shared syllabus."})
    strategy = strategies()["learn_v1_content_files"]
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = stored_vector(
        "Shared syllabus.",
        strategy.model.model_id,
        strategy.model.vector_space_id,
        run="other-run",
    )

    assert build_content_files(tables).success

    assert calls == [["Shared syllabus."]]


def test_a_rerun_reads_no_sibling_vectors(tables, calls, monkeypatch):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    calls.clear()
    keys_read: list[list[str]] = []
    read_by_key = warehouse.load_rows_by_key

    def spy(*args, **kwargs):
        keys_read.append(list(args[4]))
        return read_by_key(*args, **kwargs)

    monkeypatch.setattr(warehouse, "load_rows_by_key", spy)
    assert build_content_files(tables, dagster_instance).success

    assert calls == []
    # Every text is in the run's own rows, so no sibling is read, not even the
    # checksum index.
    assert keys_read == []


def test_sibling_runs_are_the_runs_of_the_resource():
    assert sibling_runs(runs(), RUN) == sorted([RUN, SIBLING_RUN])
    # A run the runs model no longer has searches only its own rows.
    assert sibling_runs(runs(), "gone") == ["gone"]


def test_sibling_reads_cover_the_texts_from_the_fewest_runs():
    space = "text-embedding-3-large@3072"
    index = pl.DataFrame(
        {
            "run_readable_id": ["r1", "r1", "r2", "r2", "r2", "r3", "r3"],
            "vector_space": [space] * 5 + ["other@1"] * 2,
            "input_checksum": ["a", "b", "a", "b", "c", "d", "e"],
        }
    )

    plan = sibling_reads(index, space, ["a", "b", "c", "d", "z"])

    # r2 holds a, b and c; d is stored only in another space; z nowhere.
    assert plan == {"r2": ["a", "b", "c"]}
    assert sibling_reads(index, space, []) == {}


def test_a_text_stored_under_a_sibling_run_is_reused(tables, calls):
    load_sources(tables, **{"block-v1:a": "Shared syllabus."})
    strategy = strategies()["learn_v1_content_files"]
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = stored_vector(
        "Shared syllabus.", strategy.model.model_id, strategy.model.vector_space_id
    )

    assert build_content_files(tables).success

    assert calls == []
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert vectors.height == 2
    assert vectors.filter(pl.col("run_readable_id") == RUN)["vector"][0][0] == 9.0


def test_another_models_vector_is_reused_only_in_a_declared_space(tables, calls):
    load_sources(tables, **{"block-v1:a": "Shared syllabus."})
    # Learn's own model, as a vector imported from its collection would carry.
    learn_model = LEARN_V1_CONTENT_FILES.model.model_id
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = stored_vector(
        "Shared syllabus.", learn_model, "text-embedding-3-large@3072"
    )

    assert build_content_files(tables).success
    assert calls == []
    row = tables[CONTENT_FILE_VECTORS_KEY.path[-1]].filter(
        pl.col("run_readable_id") == RUN
    )
    assert row["vector"][0][0] == 9.0
    # The row records the model that produced the vector, not the one it calls.
    assert strategies()["learn_v1_content_files"].model.model.startswith("azure:")
    assert row["model_id"][0] == "openai:text-embedding-3-large@3072"

    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = stored_vector(
        "Shared syllabus.", learn_model, learn_model
    )
    assert build_content_files(tables).success
    assert calls == [["Shared syllabus."]]


def test_a_rerun_keeps_its_rows_when_another_model_stored_the_text(tables, calls):
    load_sources(tables, **{"block-v1:a": "Shared syllabus."})
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    first = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    # An earlier row of the same text and space from Learn's model, which the
    # space-wide lookup prefers.
    learn_row = stored_vector(
        "Shared syllabus.",
        LEARN_V1_CONTENT_FILES.model.model_id,
        "text-embedding-3-large@3072",
    ).with_columns(pl.lit(datetime(2026, 1, 1, tzinfo=UTC)).alias("embedded_at"))
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = pl.concat([first, learn_row])
    calls.clear()

    for _ in range(2):
        assert build_content_files(tables, dagster_instance).success
        rows = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
        assert rows.filter(pl.col("run_readable_id") == RUN).equals(first)
    assert calls == []


def test_the_space_wide_lookup_takes_the_earliest_row():
    def row(model_id: str, value: float, day: int) -> pl.DataFrame:
        return stored_vector(
            "Text.", model_id, "text-embedding-3-large@3072"
        ).with_columns(
            pl.lit([value] * VECTOR_LENGTH, dtype=pl.List(pl.Float32)).alias("vector"),
            pl.lit(datetime(2026, 1, day, tzinfo=UTC)).alias("embedded_at"),
        )

    rows = pl.concat(
        [
            row("azure:text-embedding-3-large@3072", 2.0, 2),
            row("openai:text-embedding-3-large@3072", 1.0, 1),
        ]
    )

    for frame in (rows, rows.reverse()):
        (found,) = known_vectors(
            frame.lazy(), "text-embedding-3-large@3072", [md5_hex("Text.")]
        ).iter_rows(named=True)
        assert (found["model_id"], found["vector"][0]) == (
            "openai:text-embedding-3-large@3072",
            1.0,
        )


def test_failed_requests_store_the_rest_and_fail_the_run(tables, monkeypatch):
    load_sources(tables, **{"block-v1:a": "Fine.", "block-v1:b": "Unlucky."})
    FAILING.add("Unlucky.")
    strategy = strategies()["learn_v1_content_files"]
    # One request per text, so a failure costs only its own chunk.
    one_per_request = strategy.model.model_copy(update={"batch_size": 1})
    monkeypatch.setitem(
        strategies(),
        "learn_v1_content_files",
        strategy.model_copy(update={"model": one_per_request}),
    )

    result = build_content_files(tables)

    assert not result.success
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert vectors["input_checksum"].to_list() == [md5_hex("Fine.")]


def test_a_rejected_request_is_split_so_only_the_bad_text_fails(tables, calls):
    load_sources(tables, **{"block-v1:a": "Fine.", "block-v1:b": "Malformed."})
    REJECTED.add("Malformed.")

    result = build_content_files(tables)

    assert not result.success
    assert calls == [["Fine.", "Malformed."], ["Fine."], ["Malformed."]]
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert vectors["input_checksum"].to_list() == [md5_hex("Fine.")]


def test_an_unavailable_provider_is_not_split(tables, calls):
    load_sources(tables, **{"block-v1:a": "Fine.", "block-v1:b": "Unlucky."})
    FAILING.add("Unlucky.")

    result = build_content_files(tables)

    assert not result.success
    assert calls == [["Fine.", "Unlucky."]]
    assert tables[CONTENT_FILE_VECTORS_KEY.path[-1]].is_empty()


def test_a_later_strategy_of_the_same_model_reuses_this_runs_vectors(
    tables, calls, monkeypatch
):
    load_sources(tables, **{"block-v1:a": "Text."})
    strategy = strategies()["learn_v1_content_files"]
    monkeypatch.setitem(
        strategies(),
        "exp_same_model",
        strategy.model_copy(update={"strategy_id": "exp_same_model"}),
    )

    assert build_content_files(tables).success

    assert calls == [["Text."]]
    assert sorted(tables[CONTENT_FILE_VECTORS_KEY.path[-1]]["strategy_id"]) == [
        "exp_same_model",
        "learn_v1_content_files",
    ]


def test_candidate_vectors_survive_a_serving_run(tables):
    load_sources(tables, **{"block-v1:a": "Text."})
    dagster_instance = instance()
    build_content_files(tables, dagster_instance)
    candidate = tables[CONTENT_FILE_VECTORS_KEY.path[-1]].with_columns(
        pl.lit("exp_candidate").alias("strategy_id")
    )
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = pl.concat(
        [tables[CONTENT_FILE_VECTORS_KEY.path[-1]], candidate]
    )

    assert build_content_files(tables, dagster_instance).success

    assert sorted(tables[CONTENT_FILE_VECTORS_KEY.path[-1]]["strategy_id"]) == [
        "exp_candidate",
        "learn_v1_content_files",
    ]


def register_strategy(monkeypatch, strategy_id: str, role: str) -> None:
    """Add a copy of the serving content-file strategy under another id and role."""
    monkeypatch.setitem(
        strategies(),
        strategy_id,
        strategies()["learn_v1_content_files"].model_copy(
            update={"strategy_id": strategy_id, "role": role}
        ),
    )


def test_a_candidate_vector_of_a_removed_file_is_dropped(tables, monkeypatch):
    register_strategy(monkeypatch, "exp_candidate", "candidate")
    load_sources(tables, **{"block-v1:a": "Text.", "block-v1:b": "Gone soon."})
    dagster_instance = instance()
    build_content_files(tables, dagster_instance)
    candidate = tables[CONTENT_FILE_VECTORS_KEY.path[-1]].with_columns(
        pl.lit("exp_candidate").alias("strategy_id")
    )
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = pl.concat(
        [tables[CONTENT_FILE_VECTORS_KEY.path[-1]], candidate]
    )

    load_sources(tables, **{"block-v1:a": "Text."})
    assert build_content_files(tables, dagster_instance).success

    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert set(vectors["input_checksum"]) == {md5_hex("Text.")}
    assert sorted(vectors["strategy_id"]) == [
        "exp_candidate",
        "learn_v1_content_files",
    ]


def test_rekeying_from_learns_doc_key_embeds_nothing(tables, calls, monkeypatch):
    """Chunks stored under Learn's point key move to the source key for free.

    The partition as it was before the re-key: chunks keyed by
    ``{platform}.{resource}.{run}.{key}``, with a serving and a candidate vector
    each. Re-chunking gives every chunk a new key, the vector run finds each text
    stored, and no row is left under an old key.
    """
    register_strategy(monkeypatch, "exp_candidate", "candidate")
    texts = {"block-v1:a": "First file.", "block-v1:b": "Second."}
    load_sources(tables, **texts)
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    chunker_id = LEARN_V1_CONTENT_FILES.chunker.chunker_id
    old_keys = {
        chunk_key(f"mitxonline/{RUN}/{source_path(key)}", chunker_id, 0): chunk_key(
            f"mitxonline.{RESOURCE}.{RUN}.{key}", chunker_id, 0
        )
        for key in texts
    }
    new_vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    old_vectors = new_vectors.with_columns(pl.col("chunk_key").replace(old_keys))
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = pl.concat(
        [
            old_vectors,
            old_vectors.with_columns(pl.lit("exp_candidate").alias("strategy_id")),
        ]
    )
    tables[CONTENT_FILE_CHUNKS_KEY.path[-1]] = tables[
        CONTENT_FILE_CHUNKS_KEY.path[-1]
    ].with_columns(pl.col("chunk_key").replace(old_keys))
    calls.clear()

    assert build_content_files(tables, dagster_instance).success

    assert calls == []
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert set(vectors["chunk_key"]) == set(old_keys)
    assert vectors["strategy_id"].to_list() == ["learn_v1_content_files"] * 2
    assert (
        vectors.sort("input_checksum")["vector"].to_list()
        == new_vectors.sort("input_checksum")["vector"].to_list()
    )


def test_a_retired_strategy_keeps_its_vectors(tables, monkeypatch):
    register_strategy(monkeypatch, "exp_retired", "retired")
    load_sources(tables, **{"block-v1:a": "Text."})
    dagster_instance = instance()
    build_content_files(tables, dagster_instance)
    retired = tables[CONTENT_FILE_VECTORS_KEY.path[-1]].with_columns(
        pl.lit("exp_retired").alias("strategy_id"),
        pl.lit("chunk-under-an-old-key").alias("chunk_key"),
    )
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = pl.concat(
        [tables[CONTENT_FILE_VECTORS_KEY.path[-1]], retired]
    )

    assert build_content_files(tables, dagster_instance).success

    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert vectors.filter(pl.col("strategy_id") == "exp_retired").equals(retired)


def test_the_key_scheme_moves_every_text_version(tables, monkeypatch):
    """OCW's source path is its key, so only the scheme moves its version."""
    load_sources(tables, **{"block-v1:a": "Text."})
    before = content_file_text_versions("mitxonline")["text_version"].to_list()
    monkeypatch.setattr(assets, "CONTENT_FILE_DOC_KEY_VERSION", "next")

    after = content_file_text_versions("mitxonline")["text_version"].to_list()

    assert len(before) == len(after) == 1
    assert before != after


# ------------------------------------------------------------------------ sensor
def load_empty_xpro_and_ocw(tables: dict[str, pl.DataFrame]) -> None:
    tables["integrations__learn__xpro_runs"] = pl.DataFrame(
        schema={
            "readable_id": pl.String,
            "run_id": pl.String,
            "platform_code": pl.String,
        }
    )
    tables["integrations__learn__ocw_content_files"] = content_files(none="").clear()
    tables["integrations__learn__ocw_courses"] = pl.DataFrame(
        schema={"readable_id": pl.String, "run_id": pl.String}
    )
    # OLL's files are in the MITx Online and xPRO tables; its runs are its own.
    tables["integrations__learn__oll_courses"] = pl.DataFrame(
        schema={"readable_id": pl.String, "run_id": pl.String}
    )


def test_sensor_registers_runs_then_observes_them(tables):
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    dagster_instance = DagsterInstance.ephemeral()

    first: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )
    assert first.dynamic_partitions_requests[0].partition_keys == [RUN]
    assert first.asset_events == []

    dagster_instance.add_dynamic_partitions("learn_content_file_run", [RUN])
    second: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance, cursor=first.cursor)
    )
    text, payload = second.asset_events
    assert text.asset_key == CONTENT_FILE_TEXT_KEY
    assert payload.asset_key == CONTENT_FILE_PAYLOAD_KEY
    assert text.partition == payload.partition == PARTITION


def test_the_sensor_reports_a_payload_only_change(tables):
    """A renamed file moves the payload version the projection follows, not the
    text version the chunks follow.
    """
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    dagster_instance = instance()
    first: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )
    unchanged: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance, cursor=first.cursor)
    )
    rename_files(tables, "Renamed")

    second: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance, cursor=first.cursor)
    )

    def versions(result: Any) -> dict[AssetKey, str]:
        return {
            event.asset_key: event.tags[DATA_VERSION_TAG]
            for event in result.asset_events
        }

    assert unchanged.asset_events == []
    assert second.cursor != first.cursor
    assert (
        versions(second)[CONTENT_FILE_TEXT_KEY]
        == (versions(first)[CONTENT_FILE_TEXT_KEY])
    )
    assert (
        versions(second)[CONTENT_FILE_PAYLOAD_KEY]
        != (versions(first)[CONTENT_FILE_PAYLOAD_KEY])
    )


def test_sensor_skips_a_source_whose_models_are_not_built(tables):
    """QA has no Canvas archives, so its Canvas models never exist there."""
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    assert "integrations__learn__canvas_courses" not in tables
    context = build_sensor_context(instance=DagsterInstance.ephemeral())

    result: Any = learn_content_file_text_sensor(context)

    assert result.dynamic_partitions_requests[0].partition_keys == [RUN]


def test_sensor_skips_a_source_with_only_some_models_built(tables):
    """A source's runs model is built before its files model's first build."""
    load_empty_xpro_and_ocw(tables)
    load_source(tables, "ocw", content_files(**{"block-v1:a": "Text."}))
    tables["integrations__learn__mitxonline_runs"] = pl.DataFrame(
        [{"readable_id": RESOURCE, "run_id": RUN}]
    )
    assert "integrations__learn__content_files" not in tables
    ocw_run = SOURCE_RUNS["ocw"][0]
    dagster_instance = DagsterInstance.ephemeral()
    dagster_instance.add_dynamic_partitions("learn_content_file_run", [RUN, ocw_run])

    result: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )

    # Only OCW is observed: the registered MITx Online run gets no observation,
    # so its last version stands and it isn't emptied.
    (observation,) = text_events(result)
    assert observation.partition == MultiPartitionKey(
        {"etl_source": "ocw", "run": ocw_run}
    )


def test_sensor_skips_a_run_id_with_the_partition_separator(tables):
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    tables["integrations__learn__canvas_content_files"] = content_files(
        **{"block-v1:b": "Text."}
    ).with_columns(
        pl.lit("canvas").alias("etl_source"),
        pl.lit("1-6.S191 | IAP+canvas").alias("run_readable_id"),
    )
    tables["integrations__learn__canvas_courses"] = pl.DataFrame(
        [{"readable_id": "1-6.S191 | IAP", "run_id": "1-6.S191 | IAP+canvas"}]
    )

    result: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=DagsterInstance.ephemeral())
    )

    assert result.dynamic_partitions_requests[0].partition_keys == [RUN]


def load_mitxonline_runs(tables: dict[str, pl.DataFrame], count: int) -> list[str]:
    """Load one file for each of ``count`` mitxonline runs; return them by hash."""
    runs_by_hash = sorted(
        (f"course-v1:MITxT+{number}x+1T2026" for number in range(count)), key=md5_hex
    )
    tables["integrations__learn__content_files"] = pl.concat(
        [
            content_files(**{"block-v1:a": "Text."}).with_columns(
                pl.lit(run).alias("run_readable_id")
            )
            for run in runs_by_hash
        ]
    )
    tables["integrations__learn__mitxonline_runs"] = pl.DataFrame(
        [{"readable_id": f"resource-{run}", "run_id": run} for run in runs_by_hash]
    )
    tables["integrations__learn__content_file_waiting_runs"] = waiting_runs()
    load_empty_xpro_and_ocw(tables)
    return runs_by_hash


def test_the_sensor_registers_every_run(tables):
    runs_by_hash = load_mitxonline_runs(tables, 8)
    dagster_instance = DagsterInstance.ephemeral()

    first: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )

    assert first.dynamic_partitions_requests[0].partition_keys == sorted(runs_by_hash)
    dagster_instance.add_dynamic_partitions("learn_content_file_run", runs_by_hash)
    second: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance, cursor=first.cursor)
    )
    assert {
        event.partition.keys_by_dimension["run"] for event in second.asset_events
    } == set(runs_by_hash)


def test_a_run_that_loses_its_last_file_is_emptied(tables):
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    assert not tables[CONTENT_FILE_VECTORS_KEY.path[-1]].is_empty()

    load_sources(tables, **{"block-v1:a": "Text."})
    tables["integrations__learn__content_files"] = content_files(none="").clear()
    result: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )

    # other-run is in the runs model too, but was never registered.
    (observation,) = text_events(result)
    assert observation.partition == PARTITION
    assert observation.tags[DATA_VERSION_TAG] == EMPTY_TEXT_VERSION
    assert content_file_text_versions("mitxonline", RUN, registered=[RUN])[
        "text_version"
    ].to_list() == [EMPTY_TEXT_VERSION]

    assert build_content_files(tables, dagster_instance).success
    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].is_empty()
    assert tables[CONTENT_FILE_VECTORS_KEY.path[-1]].is_empty()


def test_a_held_back_run_keeps_its_chunks(tables):
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    chunks = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert not vectors.is_empty()

    # The files model leaves the run out while its new export's text is extracted.
    tables["integrations__learn__content_files"] = content_files(none="").clear()
    tables["integrations__learn__content_file_waiting_runs"] = waiting_runs(
        ("mitxonline", RUN)
    )
    result: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )

    assert result.asset_events == []
    assert content_file_text_versions("mitxonline", RUN, registered=[RUN]).is_empty()
    # A rebuild asked for anyway (a chunker change) fails and writes nothing.
    assert not build_content_files(tables, dagster_instance).success
    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].equals(chunks)
    assert tables[CONTENT_FILE_VECTORS_KEY.path[-1]].equals(vectors)


def test_a_run_is_not_emptied_before_the_waiting_runs_are_rebuilt(tables):
    """Dbt replaces the files table first; until then a missing run may be waiting"""
    load_sources(tables, **{"block-v1:a": "Text."})
    load_empty_xpro_and_ocw(tables)
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    chunks = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]

    tables["integrations__learn__content_files"] = content_files(none="").clear()
    BUILT_AT["integrations__learn__content_file_waiting_runs"] = 1
    BUILT_AT["integrations__learn__content_files"] = 2
    result: Any = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )

    assert result.asset_events == []
    assert not build_content_files(tables, dagster_instance).success
    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].equals(chunks)

    # Once the waiting runs are rebuilt without it, the run is gone.
    BUILT_AT["integrations__learn__content_file_waiting_runs"] = 3
    result = learn_content_file_text_sensor(
        build_sensor_context(instance=dagster_instance)
    )
    (observation,) = text_events(result)
    assert observation.tags[DATA_VERSION_TAG] == EMPTY_TEXT_VERSION


# A run of each source, its resource and, for xPRO, its platform code.
SOURCE_RUNS = {
    "canvas": ("14566-18.01+canvas", "14566-18.01", None),
    "mitxonline": (RUN, RESOURCE, None),
    "ocw": (
        "3a6b5c0f1e2d4c5b8a7f6e5d4c3b2a10",  # pragma: allowlist secret
        "18.01+fall_2006",
        None,
    ),
    "oll": ("MITx+0.501x+2T2019", "MITx+0.501x", None),
    "xpro": (XPRO_RUN, XPRO_COURSE, "emeritus"),
}


def load_source(
    tables: dict[str, pl.DataFrame], etl_source: str, files: pl.DataFrame
) -> None:
    run, resource, platform_code = SOURCE_RUNS[etl_source]
    source = CONTENT_FILE_SOURCES[etl_source]
    files = files.with_columns(
        pl.lit(etl_source).alias("etl_source"), pl.lit(run).alias("run_readable_id")
    )
    if source.source_path_column == "key":
        files = files.with_columns(pl.lit(None, pl.String).alias("source_path"))
    tables[source.files_relation] = files
    tables[source.runs_relation] = pl.DataFrame(
        [{"readable_id": resource, "run_id": run, "platform_code": platform_code}],
        schema={
            "readable_id": pl.String,
            "run_id": pl.String,
            "platform_code": pl.String,
        },
    )
    if source.waiting_runs_relation is not None:
        tables[source.waiting_runs_relation] = waiting_runs()


def build_source_chunks(tables, etl_source: str) -> Any:
    return build_chunks(tables, etl_source, SOURCE_RUNS[etl_source][0])


@pytest.mark.parametrize("etl_source", sorted(CONTENT_FILE_SOURCES))
def test_a_failed_file_keeps_its_chunks_and_an_absent_one_loses_them(
    tables, etl_source
):
    """Learn keeps a failed file's ContentFile and points (its failed_keys)."""
    long_text = " ".join(f"word{number}" for number in range(2000))
    load_source(
        tables,
        etl_source,
        content_files(**{"block-v1:a": long_text, "block-v1:b": "Gone soon."}),
    )
    assert build_source_chunks(tables, etl_source).success
    before = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]
    kept_before = before.filter(pl.col("doc_key").str.contains("block-v1"))
    a_chunks = before.filter(pl.col("chunk_text").str.contains("word0 "))[
        "doc_key"
    ].unique()
    assert len(a_chunks) == 1
    a_before = before.filter(pl.col("doc_key") == a_chunks[0])
    assert a_before.height > 1
    assert kept_before.height > a_before.height

    load_source(
        tables,
        etl_source,
        failed(
            content_files(**{"block-v1:a": "unused", "block-v1:c": "New file."}),
            "block-v1:a",
        ),
    )
    result = build_source_chunks(tables, etl_source)

    assert result.success
    after = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]
    # The failed file's chunks are those it had, with the same point ids.
    assert (
        after.filter(pl.col("doc_key") == a_chunks[0])
        .sort("chunk_number")
        .equals(a_before.sort("chunk_number"))
    )
    # The absent file's chunks are gone, and the new file is chunked.
    assert set(after["chunk_text"]) == {*a_before["chunk_text"], "New file."}
    (materialization,) = result.asset_materializations_for_node(
        "integrations__embedding_chunks__content_file"
    )
    assert materialization.metadata["failed_file_count"].value == 1
    assert materialization.metadata["failed_file_with_chunks_count"].value == 1


def test_a_failed_file_that_extracts_again_takes_its_new_text(tables):
    load_source(tables, "mitxonline", content_files(**{"block-v1:a": "Old text."}))
    assert build_source_chunks(tables, "mitxonline").success
    failed_files = failed(content_files(**{"block-v1:a": ""}), "block-v1:a")
    load_source(tables, "mitxonline", failed_files)
    assert build_source_chunks(tables, "mitxonline").success
    failed_version = content_file_text_versions("mitxonline", RUN)

    load_source(tables, "mitxonline", content_files(**{"block-v1:a": "New text."}))
    assert build_source_chunks(tables, "mitxonline").success

    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]["chunk_text"].to_list() == [
        "New text."
    ]
    # Each change of extraction outcome moves the run's text version, so the
    # sensor asks for both rebuilds.
    assert not content_file_text_versions("mitxonline", RUN).equals(failed_version)


def test_a_failed_file_that_comes_back_empty_loses_its_chunks(tables):
    """OCW keeps an empty extraction with a null checksum, as it keeps a failed one."""
    load_source(tables, "ocw", content_files(**{"block-v1:a": "Old text."}))
    assert build_source_chunks(tables, "ocw").success
    load_source(
        tables, "ocw", failed(content_files(**{"block-v1:a": ""}), "block-v1:a")
    )
    assert build_source_chunks(tables, "ocw").success
    run = SOURCE_RUNS["ocw"][0]
    failed_version = content_file_text_versions("ocw", run)

    empty = failed(content_files(**{"block-v1:a": ""}), "block-v1:a").with_columns(
        pl.lit("empty").alias("extraction_status")
    )
    load_source(tables, "ocw", empty)

    assert not content_file_text_versions("ocw", run).equals(failed_version)
    assert build_source_chunks(tables, "ocw").success
    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].is_empty()


def test_a_failed_file_with_no_chunks_gets_none(tables):
    load_source(tables, "mitxonline", failed(content_files(a="text"), "a"))

    assert build_source_chunks(tables, "mitxonline").success

    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].is_empty()


def test_a_failed_files_vectors_are_reused(tables, calls):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    dagster_instance = instance()
    assert build_content_files(tables, dagster_instance).success
    first = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]

    calls.clear()
    tables["integrations__learn__content_files"] = failed(
        content_files(**{"block-v1:a": "First file.", "block-v1:b": "Second."}),
        "block-v1:a",
    )
    assert build_content_files(tables, dagster_instance).success

    assert calls == []
    assert (
        tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
        .sort("chunk_key")
        .select("chunk_key", "input_checksum", "run_id")
        .equals(first.sort("chunk_key").select("chunk_key", "input_checksum", "run_id"))
    )


def test_a_failed_files_point_ids_follow_its_current_resource(tables):
    load_source(tables, "xpro", content_files(**{"block-v1:a": "Text."}))
    assert build_source_chunks(tables, "xpro").success

    load_source(
        tables, "xpro", failed(content_files(**{"block-v1:a": ""}), "block-v1:a")
    )
    tables["integrations__learn__xpro_runs"] = tables[
        "integrations__learn__xpro_runs"
    ].with_columns(pl.lit("mitxpro").alias("platform_code"))
    assert build_source_chunks(tables, "xpro").success

    (point,) = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]["point_id"]
    assert point == learn_point_id("mitxpro", XPRO_COURSE, XPRO_RUN, "block-v1:a", "0")


# ------------------------------------------------------------------- smokecheck
LEARN_BASE = "mitlearn-test"
AZURE_MODEL = "azure:text-embedding-3-large@3072"
DENSE = "text-embedding-3-large"
LEARN_CLIENTS: list[QdrantClient] = []


class FakeQdrant(QdrantResource):
    def get_client(self) -> QdrantClient:
        return LEARN_CLIENTS[0]


@pytest.fixture
def learn_qdrant() -> QdrantClient:
    client = QdrantClient(":memory:")
    for collection in ("content_files", "topics"):
        client.create_collection(
            f"{LEARN_BASE}.{collection}",
            vectors_config={
                DENSE: models.VectorParams(
                    size=VECTOR_LENGTH, distance=models.Distance.COSINE
                )
            },
        )
    LEARN_CLIENTS[:] = [client]
    return client


def fake_qdrant() -> FakeQdrant:
    return FakeQdrant(
        vault=Vault(vault_addr="https://vault.example.com", vault_auth_type="token"),
        vault_path="pipelines/qdrant",
        base_collection_name=LEARN_BASE,
    )


def fake_vector(text: str, *, skew: float = 0.0) -> list[float]:
    """Return FakeEmbedder's vector for a text, turned away from it by ``skew``."""
    return [float(len(text)), 1.0, skew] + [0.0] * (VECTOR_LENGTH - 3)


def learn_chunk(
    key: str, text: str, *, skew: float = 0.0, **payload: Any
) -> models.PointStruct:
    return models.PointStruct(
        id=learn_point_id("mitxonline", RESOURCE, RUN, key, "0"),
        vector={DENSE: fake_vector(text, skew=skew)},
        payload={
            "chunk_content": text,
            "chunk_number": 0,
            "checksum": md5_hex(text),
            "run_readable_id": RUN,
            "resource_readable_id": RESOURCE,
            "platform": {"code": "mitxonline"},
            "key": key,
            "file_type": None,
        }
        | payload,
    )


def check_content_files(
    tables,
    selection: AssetSelection | None = None,
    partition: MultiPartitionKey = PARTITION,
    *,
    take_learns_vectors: bool = False,
) -> Any:
    dagster_instance = DagsterInstance.ephemeral()
    dagster_instance.add_dynamic_partitions(
        "learn_content_file_run", [partition.keys_by_dimension["run"]]
    )
    result = materialize(
        [
            content_file_embedding_chunks,
            content_file_embedding_vectors,
            content_file_vectors_match_learn,
        ],
        partition_key=partition,
        instance=dagster_instance,
        resources={
            "learn_embeddings_io_manager": Warehouse(tables),
            "embeddings": fake_embeddings(),
            # Off by default, so the checks compare the platform's own vectors.
            "learn_vectors": LearnVectorsResource(
                qdrant=fake_qdrant() if take_learns_vectors else None
            ),
            "learn_qdrant": fake_qdrant(),
        },
        selection=selection,
    )
    (evaluation,) = result.get_asset_check_evaluations()
    return evaluation


def test_vectors_that_match_learns_pass(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file."),
            learn_chunk("block-v1:b", "Second."),
            # Learn's metadata chunk for the course is not the platform's to build.
            models.PointStruct(
                id=str(uuid.uuid4()),
                vector={DENSE: fake_vector("metadata")},
                payload={
                    "run_readable_id": RUN,
                    "platform": {"code": "mitxonline"},
                    "file_type": "course_metadata",
                },
            ),
        ],
    )

    evaluation = check_content_files(tables)

    assert evaluation.passed
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert metadata["platform_chunks"] == 2
    assert metadata["learn_points"] == 2
    assert metadata["matched_ids"] == 2
    assert metadata["text_matches"] == 2
    assert metadata["checksum_matches"] == 2
    assert metadata["compared_vectors"] == 2
    assert metadata[f"{AZURE_MODEL}/cosine_min"] == pytest.approx(1.0)


def xpro_learn_chunk(key: str, text: str) -> models.PointStruct:
    return models.PointStruct(
        id=learn_point_id("emeritus", XPRO_COURSE, XPRO_RUN, key, "0"),
        vector={DENSE: fake_vector(text)},
        payload={
            "chunk_content": text,
            "chunk_number": 0,
            "checksum": md5_hex(text),
            "run_readable_id": XPRO_RUN,
            "resource_readable_id": XPRO_COURSE,
            "platform": {"code": "emeritus"},
            "key": key,
            "file_type": None,
        },
    )


def test_an_xpro_run_is_compared_under_its_platform_code(tables, learn_qdrant):
    load_xpro(tables, "emeritus")
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            xpro_learn_chunk("block-v1:a", "Program management."),
            # Found only by listing the run's points under its platform code.
            xpro_learn_chunk("block-v1:gone", "A file the platform does not have."),
        ],
    )

    evaluation = check_content_files(tables, partition=XPRO_PARTITION)

    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert metadata["matched_ids"] == 1
    assert metadata["compared_vectors"] == 1
    assert metadata["missing_on_platform"] == 1


def test_a_vector_unlike_learns_for_the_same_text_is_an_error(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file."),
            learn_chunk("block-v1:b", "Second.", skew=5.0),
        ],
    )

    evaluation = check_content_files(tables)

    # Similarity 0.82, under the floor: not a vector of this text.
    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.ERROR
    assert "so not one of that text" in evaluation.description
    assert evaluation.metadata["below_min_cosine"].value == 1
    assert evaluation.metadata["below_floor_cosine"].value == 1


def test_a_vector_a_little_unlike_learns_warns_and_is_named(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    noisy = learn_chunk("block-v1:b", "Second.", skew=1.5)
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [learn_chunk("block-v1:a", "First file."), noisy],
    )

    evaluation = check_content_files(tables)

    # Similarity 0.978: the providers' noise, as on CTL.SC0x's Thai transcripts.
    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.WARN
    # Every text and checksum matches, so only the noise is described.
    assert "checksums differ" not in evaluation.description
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert (metadata["below_min_cosine"], metadata["below_floor_cosine"]) == (1, 0)
    assert metadata[f"{AZURE_MODEL}/lowest_cosine_points"] == {
        str(noisy.id): pytest.approx(math.sqrt(50 / 52.25))
    }


def test_one_noisy_vector_of_a_one_chunk_run_only_warns(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [learn_chunk("block-v1:b", "Second.", skew=1.5)],
    )

    evaluation = check_content_files(tables)

    # All of the run's vectors are under 0.99, but one is too few to be systematic.
    assert evaluation.severity == AssetCheckSeverity.WARN


def test_many_vectors_a_little_unlike_learns_is_an_error(tables, learn_qdrant):
    texts = {f"block-v1:{name}": f"File {name}." for name in "abcdef"}
    load_sources(tables, **texts)
    # skew = len / 5 gives each about 0.98, over the floor and under 0.99.
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [learn_chunk(key, text, skew=len(text) / 5) for key, text in texts.items()],
    )

    evaluation = check_content_files(tables)

    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.ERROR
    assert f"6 of the 6 {AZURE_MODEL} vectors" in evaluation.description
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert (metadata["below_min_cosine"], metadata["below_floor_cosine"]) == (6, 0)
    lowest = list(metadata[f"{AZURE_MODEL}/lowest_cosine_points"].values())
    assert len(lowest) == 6
    assert lowest == sorted(lowest)


def test_a_chunk_without_a_vector_warns(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file."),
            learn_chunk("block-v1:b", "Second."),
        ],
    )
    REJECTED.add("Second.")
    # The check is skipped when the vector step fails, so it sees a missing
    # vector when it is run without the vectors afterwards.
    assert not build_content_files(tables).success

    evaluation = check_content_files(
        tables,
        AssetSelection.assets(CONTENT_FILE_CHUNKS_KEY)
        | AssetSelection.checks(content_file_vectors_match_learn),
    )

    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.WARN
    assert evaluation.metadata["platform_chunks_without_vector"].value == 1


def test_vectors_imported_from_learn_are_reported_apart(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    # Learn's own vector of "Second.", imported before Learn re-embedded it.
    tables[CONTENT_FILE_VECTORS_KEY.path[-1]] = stored_vector(
        "Second.",
        LEARN_V1_CONTENT_FILES.model.model_id,
        "text-embedding-3-large@3072",
    ).with_columns(
        pl.lit(fake_vector("Second.", skew=5.0), dtype=pl.List(pl.Float32)).alias(
            "vector"
        )
    )
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file."),
            learn_chunk("block-v1:b", "Second."),
        ],
    )

    evaluation = check_content_files(tables)

    assert evaluation.passed
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    learn_model = LEARN_V1_CONTENT_FILES.model.model_id
    assert metadata[f"{learn_model}/below_min_cosine"] == 1
    assert metadata[f"{AZURE_MODEL}/cosine_min"] == pytest.approx(1.0)
    assert metadata["below_min_cosine"] == 0


def test_differing_points_and_texts_only_warn(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "Platform text.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            # Tika's text for the block, not the platform's, with its own vector.
            learn_chunk("block-v1:a", "Tika's text.", skew=5.0),
            learn_chunk("block-v1:gone", "A file the platform does not have."),
            # Another platform's run of the same id is not this run's.
            learn_chunk(
                "block-v1:elsewhere", "xPRO's file.", platform={"code": "xpro"}
            ).model_copy(update={"id": str(uuid.uuid4())}),
        ],
    )

    evaluation = check_content_files(tables)

    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.WARN
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert (
        metadata["matched_ids"],
        metadata["missing_in_learn"],
        metadata["missing_on_platform"],
        metadata["text_matches"],
        metadata["checksum_matches"],
        metadata["compared_vectors"],
    ) == (1, 1, 1, 0, 0, 0)


def test_a_checksum_unlike_learns_warns(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file."),
            # The same chunk and vector, from a version of the file Learn read
            # before or after the platform's.
            learn_chunk("block-v1:b", "Second.", checksum=md5_hex("Second, edited.")),
        ],
    )

    evaluation = check_content_files(tables)

    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.WARN
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert (
        metadata["text_matches"],
        metadata["checksum_matches"],
        metadata["below_min_cosine"],
    ) == (2, 1, 0)


def test_learn_points_are_read_a_batch_at_a_time():
    platform = pl.DataFrame(
        {
            "point_id": ["a", "b", "c"],
            "chunk_text": ["A.", "B.", "C."],
            "text_checksum": [md5_hex("A."), md5_hex("B."), md5_hex("C.")],
            "vector": [[1.0, 0.0], [0.0, 1.0], None],
            "model_id": [AZURE_MODEL, AZURE_MODEL, None],
        }
    )
    requests: list[list[str]] = []

    def fetch(ids):
        requests.append(list(ids))
        return {
            point_id: LearnPoint(
                text=f"{point_id.upper()}.", checksum=None, vector=[1.0, 0.0]
            )
            for point_id in ids
        }

    report = compare_with_learn(
        platform,
        fetch,
        ["a", "b", "c"],
        compare_checksums=False,
        reference_model_id=LEARN_V1_CONTENT_FILES.model.model_id,
        platform_vector_size=2,
        batch_size=2,
    )

    assert requests == [["a", "b"], ["c"]]
    stats = report.cosine_by_model[AZURE_MODEL]
    assert (stats.compared, stats.minimum, stats.below_threshold) == (2, 0.0, 1)
    assert (report.platform_chunks_without_vector, report.vectors_differ) == (1, True)


def test_a_similarity_that_is_not_a_number_is_under_the_floor():
    stats = CosineStats.of({"a": 1.0, "b": 0.98, "c": math.nan})

    assert (stats.compared, stats.below_threshold, stats.below_floor) == (3, 2, 1)
    # The summaries stay finite: the NaN is named apart, not ranked as -inf.
    assert (stats.minimum, stats.p50) == (0.98, pytest.approx(0.99))
    assert stats.lowest == (("b", 0.98),)
    assert stats.non_finite == ("c",)


def test_a_non_finite_similarity_is_an_error_with_json_metadata():
    report = compare_with_learn(
        pl.DataFrame(
            {
                "point_id": ["a"],
                "chunk_text": ["A."],
                "text_checksum": [md5_hex("A.")],
                "vector": [[math.nan, 1.0]],
                "model_id": [AZURE_MODEL],
            }
        ),
        lambda ids: {
            point_id: LearnPoint(text="A.", checksum=None, vector=[1.0, 0.0])
            for point_id in ids
        },
        ["a"],
        compare_checksums=False,
        reference_model_id=LEARN_V1_CONTENT_FILES.model.model_id,
        platform_vector_size=2,
    )

    result = check_result(report)

    assert result.severity == AssetCheckSeverity.ERROR
    metadata = {key: value.value for key, value in result.metadata.items()}
    assert metadata[f"{AZURE_MODEL}/non_finite_cosine_points"] == ["a"]
    assert f"{AZURE_MODEL}/lowest_cosine_points" not in metadata
    assert f"{AZURE_MODEL}/cosine_min" not in metadata
    json.dumps(metadata, allow_nan=False)


def test_a_learn_collection_of_another_size_is_an_error(tables, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file."})
    collection = f"{LEARN_BASE}.content_files"
    learn_size = 8
    learn_qdrant.delete_collection(collection)
    learn_qdrant.create_collection(
        collection,
        vectors_config={
            DENSE: models.VectorParams(size=learn_size, distance=models.Distance.COSINE)
        },
    )
    point = learn_chunk("block-v1:a", "First file.")
    learn_qdrant.upsert(
        collection, [point.model_copy(update={"vector": {DENSE: [1.0] * learn_size}})]
    )

    evaluation = check_content_files(tables)

    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.ERROR
    assert f"{learn_size} long" in evaluation.description
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert (
        metadata["learn_vector_size"],
        metadata["platform_vector_size"],
        metadata["text_matches"],
        metadata["vector_length_mismatches"],
        metadata["compared_vectors"],
    ) == (learn_size, VECTOR_LENGTH, 1, 1, 0)


def test_topics_are_compared_by_topic_uuid(tables, learn_qdrant):
    other_topic = "0f6c1a52-55f4-4b1e-9d2e-6a5b4c3d2e1f"
    tables[TOPICS_RELATION] = pl.DataFrame(
        [
            {
                "learningresourcetopic_id": number,
                "learningresourcetopic_name": name,
                "learningresourcetopic_parent_id": None,
                "learningresourcetopic_uuid": topic_uuid,
            }
            for number, (name, topic_uuid) in enumerate(
                [("Calculus", TOPIC_UUID), ("Algebra", other_topic)]
            )
        ]
    )
    learn_qdrant.upsert(
        f"{LEARN_BASE}.topics",
        [
            models.PointStruct(
                id=TOPIC_UUID,
                vector={DENSE: fake_vector("Calculus")},
                payload={"name": "Calculus"},
            ),
            # A topic whose name embedded to zeros is written with no vectors.
            models.PointStruct(id=other_topic, vector={}, payload={"name": "Algebra"}),
        ],
    )

    result = materialize(
        [topic_embedding_chunks, topic_embedding_vectors, topic_vectors_match_learn],
        resources={
            "io_manager": Warehouse(tables),
            "embeddings": fake_embeddings(),
            "learn_vectors": LearnVectorsResource(),
            "learn_qdrant": fake_qdrant(),
        },
    )

    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.passed
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert (
        metadata["matched_ids"],
        metadata["text_matches"],
        metadata["learn_points_without_vector"],
        metadata["compared_vectors"],
    ) == (2, 2, 1, 1)
    assert "checksum_matches" not in metadata


# ------------------------------------------------------------- collection coverage
PLATFORM_CONTENT_FILES = f"{LEARN_BASE}.platform_content_files"


def category_points(
    client: QdrantClient,
    collection: str,
    categories: Sequence[tuple[str | None, str | None]],
) -> None:
    client.upsert(
        collection,
        points=[
            models.PointStruct(
                id=str(uuid.uuid4()),
                vector={DENSE: fake_vector("text")},
                payload={
                    "platform": None if code is None else {"code": code},
                    "file_type": file_type,
                },
            )
            for code, file_type in categories
        ],
    )


LEARN_CATEGORIES = [
    ("mitxonline", None),
    ("mitxonline", None),
    ("mitxonline", "course_metadata"),
    ("ocw", "marketing_page"),
    ("oll", None),
    (None, "course_metadata"),
]


def coverage_evaluation(result: Any) -> Any:
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.check_name == COVERAGE_CHECK_NAME
    return evaluation


def test_point_counts_by_category_reads_every_page(learn_qdrant):
    category_points(learn_qdrant, f"{LEARN_BASE}.content_files", LEARN_CATEGORIES)

    counts = point_counts_by_category(
        learn_qdrant, f"{LEARN_BASE}.content_files", batch_size=2
    )

    assert sorted(counts.iter_rows(), key=str) == sorted(
        [
            ("mitxonline", None, 2),
            ("mitxonline", "course_metadata", 1),
            ("ocw", "marketing_page", 1),
            ("oll", None, 1),
            (None, "course_metadata", 1),
        ],
        key=str,
    )


def test_coverage_without_a_platform_collection_leaves_everything_uncovered(
    learn_qdrant,
):
    category_points(learn_qdrant, f"{LEARN_BASE}.content_files", LEARN_CATEGORIES)

    result = materialize(
        [learn_content_file_collection_coverage],
        resources={"learn_qdrant": fake_qdrant()},
    )

    assert result.success
    (materialization,) = result.asset_materializations_for_node(
        "learn_embeddings__learn_content_file_collection_coverage"
    )
    metadata = {key: value.value for key, value in materialization.metadata.items()}
    assert metadata["platform_collection"] == PLATFORM_CONTENT_FILES
    assert metadata["platform_collection_exists"] is False
    assert (metadata["learn_points"], metadata["platform_points"]) == (6, 0)
    assert "| mitxonline | (none) | 2 | 0 |" in metadata["categories"]
    evaluation = coverage_evaluation(result)
    assert not evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.WARN
    assert evaluation.metadata["uncovered_categories"].value == 5


def test_coverage_names_only_the_categories_with_no_platform_points(learn_qdrant):
    category_points(learn_qdrant, f"{LEARN_BASE}.content_files", LEARN_CATEGORIES)
    learn_qdrant.create_collection(
        PLATFORM_CONTENT_FILES,
        vectors_config={
            DENSE: models.VectorParams(
                size=VECTOR_LENGTH, distance=models.Distance.COSINE
            )
        },
    )
    # Fewer points than Learn's in a category still covers it: the platform
    # chunks OLX text it approximates.
    category_points(
        learn_qdrant,
        PLATFORM_CONTENT_FILES,
        [
            ("mitxonline", None),
            ("ocw", "marketing_page"),
            ("ocw", "marketing_page"),
            # The platform's code for no platform is "", Learn's point has none,
            # so this does not cover Learn's (none)/course_metadata.
            ("", "course_metadata"),
        ],
    )

    result = materialize(
        [learn_content_file_collection_coverage],
        resources={"learn_qdrant": fake_qdrant()},
    )

    (materialization,) = result.asset_materializations_for_node(
        "learn_embeddings__learn_content_file_collection_coverage"
    )
    assert '| "" | course_metadata | 0 | 1 |' in str(
        materialization.metadata["categories"].value
    )
    evaluation = coverage_evaluation(result)
    assert not evaluation.passed
    assert evaluation.metadata["uncovered_categories"].value == 3
    assert evaluation.metadata["uncovered_learn_points"].value == 3
    assert evaluation.description == (
        "3 platform.code/file_type categories of Learn's content_files, 3 points, "
        "have no points in the platform's collection: mitxonline/course_metadata, "
        "oll/(none), (none)/course_metadata."
    )


def test_coverage_passes_when_every_category_has_platform_points(learn_qdrant):
    category_points(learn_qdrant, f"{LEARN_BASE}.content_files", LEARN_CATEGORIES)
    learn_qdrant.create_collection(
        PLATFORM_CONTENT_FILES,
        vectors_config={
            DENSE: models.VectorParams(
                size=VECTOR_LENGTH, distance=models.Distance.COSINE
            )
        },
    )
    category_points(learn_qdrant, PLATFORM_CONTENT_FILES, LEARN_CATEGORIES)

    result = materialize(
        [learn_content_file_collection_coverage],
        resources={"learn_qdrant": fake_qdrant()},
    )

    assert coverage_evaluation(result).passed


# ------------------------------------------------------------ vectors from Learn
class UnreachableQdrant(QdrantResource):
    def get_client(self) -> QdrantClient:
        msg = "Learn's cluster is unreachable"
        raise ConnectionError(msg)


def build_taking_learns_vectors(
    tables, dagster_instance=None, qdrant: QdrantResource | None = None
) -> Any:
    return materialize(
        [content_file_embedding_chunks, content_file_embedding_vectors],
        partition_key=PARTITION,
        instance=dagster_instance or instance(),
        resources={
            "learn_embeddings_io_manager": Warehouse(tables),
            "embeddings": fake_embeddings(),
            "learn_vectors": LearnVectorsResource(qdrant=qdrant or fake_qdrant()),
        },
        raise_on_error=False,
    )


def unreachable_qdrant() -> UnreachableQdrant:
    return UnreachableQdrant(
        vault=Vault(vault_addr="https://vault.example.com", vault_auth_type="token"),
        vault_path="pipelines/qdrant",
        base_collection_name=LEARN_BASE,
    )


def vectors_metadata(result: Any, key: AssetKey) -> dict[str, Any]:
    (materialization,) = result.asset_materializations_for_node(
        key.to_python_identifier()
    )
    return {name: value.value for name, value in materialization.metadata.items()}


def test_a_text_learn_embedded_is_taken_from_learn(tables, calls, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file.", skew=0.5),
            # Learn loaded b before it changed, so its point has other text.
            learn_chunk("block-v1:b", "Second, as it was.", skew=0.5),
        ],
    )

    result = build_taking_learns_vectors(tables)

    assert calls == [["Second."]]
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    taken = vectors.filter(pl.col("input_checksum") == md5_hex("First file."))
    assert taken["model_id"].to_list() == [LEARN_MODEL_ID]
    # Learn's vector as its cosine collection stores it, normalized.
    learns = fake_vector("First file.", skew=0.5)
    norm = math.sqrt(sum(value * value for value in learns))
    assert taken["vector"][0].to_list() == pytest.approx(
        [value / norm for value in learns], abs=1e-6
    )
    embedded = vectors.filter(pl.col("input_checksum") == md5_hex("Second."))
    assert embedded["model_id"].to_list() == [AZURE_MODEL]
    metadata = vectors_metadata(result, CONTENT_FILE_VECTORS_KEY)
    assert metadata["learn_v1_content_files/imported_texts"] == 1
    assert metadata["learn_v1_content_files/reused_texts"] == 1
    assert metadata["learn_v1_content_files/embedded_texts"] == 1


def test_a_stored_vector_is_not_read_from_learn_again(tables, calls, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files", [learn_chunk("block-v1:a", "First file.")]
    )
    dagster_instance = instance()
    assert build_taking_learns_vectors(tables, dagster_instance).success
    first = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]

    # Making a client for Learn's cluster would now fail the run.
    result = build_taking_learns_vectors(
        tables, dagster_instance, qdrant=unreachable_qdrant()
    )

    assert result.success
    assert calls == []
    assert tables[CONTENT_FILE_VECTORS_KEY.path[-1]].equals(first)
    metadata = vectors_metadata(result, CONTENT_FILE_VECTORS_KEY)
    assert metadata["learn_v1_content_files/imported_texts"] == 0


def test_an_unreachable_learn_fails_the_run_before_embedding(tables, calls):
    load_sources(tables, **{"block-v1:a": "First file."})

    result = build_taking_learns_vectors(tables, qdrant=unreachable_qdrant())

    assert not result.success
    (failure,) = result.get_step_failure_events()
    assert failure.step_key == CONTENT_FILE_VECTORS_KEY.to_python_identifier()
    cause = failure.step_failure_data.error.cause
    assert cause is not None
    assert cause.cls_name == "ConnectionError"
    assert "Learn's cluster is unreachable" in cause.message
    # Nothing is embedded in Learn's place: that would pay for its texts.
    assert calls == []
    assert CONTENT_FILE_VECTORS_KEY.path[-1] not in tables


def test_a_learn_point_without_a_vector_is_embedded(tables, calls, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file."})
    point = learn_chunk("block-v1:a", "First file.")
    # Learn writes a point whose text embedded to zeros with no vectors.
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [models.PointStruct(id=point.id, vector={}, payload=point.payload)],
    )

    assert build_taking_learns_vectors(tables).success

    assert calls == [["First file."]]
    vectors = tables[CONTENT_FILE_VECTORS_KEY.path[-1]]
    assert vectors["model_id"].to_list() == [AZURE_MODEL]


def test_a_topic_learn_embedded_is_taken_from_learn(tables, calls, learn_qdrant):
    tables[TOPICS_RELATION] = pl.DataFrame(
        [
            {
                "learningresourcetopic_id": 1,
                "learningresourcetopic_name": "Calculus",
                "learningresourcetopic_parent_id": None,
                "learningresourcetopic_uuid": TOPIC_UUID,
            }
        ]
    )
    learn_qdrant.upsert(
        f"{LEARN_BASE}.topics",
        [
            models.PointStruct(
                id=TOPIC_UUID,
                vector={DENSE: fake_vector("Calculus", skew=0.5)},
                payload={"name": "Calculus"},
            )
        ],
    )

    result = materialize(
        [topic_embedding_chunks, topic_embedding_vectors],
        resources={
            "io_manager": Warehouse(tables),
            "embeddings": fake_embeddings(),
            "learn_vectors": LearnVectorsResource(qdrant=fake_qdrant()),
        },
    )

    assert result.success
    assert calls == []
    vectors = tables[TOPIC_VECTORS_KEY.path[-1]]
    assert vectors["model_id"].to_list() == [LEARN_MODEL_ID]
    metadata = vectors_metadata(result, TOPIC_VECTORS_KEY)
    assert metadata["learn_v1_topics/imported_texts"] == 1


def test_the_check_passes_on_vectors_taken_from_learn(tables, calls, learn_qdrant):
    load_sources(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second."})
    learn_qdrant.upsert(
        f"{LEARN_BASE}.content_files",
        [
            learn_chunk("block-v1:a", "First file.", skew=0.5),
            learn_chunk("block-v1:b", "Second.", skew=0.5),
        ],
    )

    evaluation = check_content_files(tables, take_learns_vectors=True)

    assert calls == []
    assert evaluation.passed
    metadata = {key: value.value for key, value in evaluation.metadata.items()}
    assert metadata["compared_vectors"] == 2
    assert metadata[f"{LEARN_MODEL_ID}/compared_vectors"] == 2
    assert metadata[f"{LEARN_MODEL_ID}/cosine_min"] == pytest.approx(1.0)


@pytest.mark.parametrize("vector", [None, [1.0, 2.0]])
def test_a_known_vector_of_the_wrong_length_is_an_error(vector):
    strategy = strategies()["learn_v1_content_files"]
    (pair,) = chunk_documents(
        [Document(doc_key="d", doc_kind=strategy.doc_kind, text="Text.")],
        strategy.chunker,
    )
    known = pl.DataFrame(
        {
            "input_checksum": [md5_hex("Text.")],
            "vector": [vector],
            "model_id": [strategy.model.model_id],
        },
        schema=KNOWN_SCHEMA,
    )
    calls: list[list[str]] = []

    with pytest.raises(ValueError, match="known vectors must be 3072 long"):
        embed_strategy(
            strategy,
            [pair],
            FakeEmbedder(strategy.model, calls, set(), set()),
            lambda _space, _checksums: known,
            embedded_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
    assert calls == []


def test_learn_vectors_reads_only_until_a_checksum_is_found():
    matching = LearnPoint(text="Shared.", checksum=None, vector=[1.0, 0.0])
    reads: list[list[str]] = []

    def fetch(ids):
        reads.append(list(ids))
        points = {
            "p1": matching,
            "p2": matching,
            "p3": LearnPoint(text="Shared.", checksum=None, vector=[1.0]),
        }
        return {point_id: points[point_id] for point_id in ids if point_id in points}

    found = learn_vectors(
        fetch,
        {md5_hex("Shared."): ["p1", "p2"], md5_hex("Other."): ["p1", "p3"]},
        vector_length=2,
        batch_size=1,
    )

    # p1's text is not "Other.", and p3's vector is the wrong length.
    assert found.to_dicts() == [
        {
            "input_checksum": md5_hex("Shared."),
            "vector": [1.0, 0.0],
            "model_id": LEARN_MODEL_ID,
        }
    ]
    assert reads == [["p1"], ["p3"], ["p1"]]


# ------------------------------------------------------------------- definitions
@pytest.mark.parametrize("dagster_env", ["dev", "qa"])
def test_learn_embedding_definitions_load(dagster_env, monkeypatch):
    monkeypatch.setenv("LEARN_QDRANT_COLLECTION_BASE", "mitlearn-qa")
    vault = Vault(vault_addr="https://vault.example.com", vault_auth_type="token")
    resources, parity_assets, checks = learn_parity_definitions(vault, dagster_env)

    # Dev has no Learn cluster, so its vector builds run without the checks and
    # take no vectors from Learn, and it has no collection coverage.
    assert len(checks) == (0 if dagster_env == "dev" else 2)
    assert parity_assets == (
        [] if dagster_env == "dev" else [learn_content_file_collection_coverage]
    )
    assert set(resources) == (
        {"learn_vectors"} if dagster_env == "dev" else {"learn_qdrant", "learn_vectors"}
    )
    learn_vectors = resources["learn_vectors"]
    assert isinstance(learn_vectors, LearnVectorsResource)
    assert (learn_vectors.qdrant is None) == (dagster_env == "dev")
    definitions = Definitions(
        assets=[
            learn_content_file_text,
            content_file_embedding_chunks,
            content_file_embedding_vectors,
            topic_embedding_chunks,
            topic_embedding_vectors,
            embedding_strategies,
            *parity_assets,
        ],
        asset_checks=checks,
        sensors=[learn_content_file_text_sensor],
        resources={
            "io_manager": Warehouse({}),
            "learn_embeddings_io_manager": Warehouse({}),
            "embeddings": fake_embeddings(),
            **resources,
        },
    )
    definitions.resolve_all_job_defs()
    assert len(definitions.resolve_asset_graph().asset_check_keys) == len(checks) + len(
        parity_assets
    )


def test_a_deployed_env_without_learns_collection_base_fails_to_load(monkeypatch):
    monkeypatch.delenv("LEARN_QDRANT_COLLECTION_BASE", raising=False)
    vault = Vault(vault_addr="https://vault.example.com", vault_auth_type="token")

    with pytest.raises(KeyError, match="LEARN_QDRANT_COLLECTION_BASE"):
        learn_parity_definitions(vault, "production")


def test_strategy_table_has_a_row_per_strategy(tables):
    result = materialize(
        [embedding_strategies], resources={"io_manager": Warehouse(tables)}
    )

    assert result.success
    assert sorted(tables["embedding_strategies"]["strategy_id"]) == [
        "learn_v1_content_files",
        "learn_v1_course_metadata",
        "learn_v1_topics",
    ]


@pytest.mark.parametrize(
    "rewritten",
    [False, True],
    ids=["old files keep cut bounds", "each partition rewritten once"],
)
def test_runs_overwrite_concurrently_once_their_files_have_full_bounds(
    iceberg_catalog: SqlCatalog, *, rewritten: bool
):
    """Production's tables predate the property, and pyiceberg checks the files a
    concurrent overwrite deletes by their bounds too, so concurrent runs conflict
    until every partition holding older files has been rewritten once.
    """
    first, second = "course-v1:MITxT+CTL.SC0x+1T2027", "course-v1:MITxT+18.01x+3T2025"

    def rows(run: str) -> pa.Table:
        return pl.DataFrame(
            {"etl_source": ["mitxonline"], "run_readable_id": [run], "text": [run]}
        ).to_arrow()

    def partition(run: str) -> BooleanExpression:
        return And(EqualTo("etl_source", "mitxonline"), EqualTo("run_readable_id", run))

    def load():
        return iceberg_catalog.load_table("some_db.vectors")

    table = iceberg_catalog.create_table("some_db.vectors", schema=rows(first).schema)
    with table.update_spec() as spec:
        spec.add_identity("etl_source")
        spec.add_identity("run_readable_id")
    load().append(rows(first))
    load().append(rows(second))
    with load().transaction() as update:
        update.set_properties(CONTENT_FILE_TABLE_PROPERTIES)
    if rewritten:
        for run in (first, second):
            load().overwrite(rows(run), overwrite_filter=partition(run))

    writing = load().transaction()
    writing.overwrite(rows(first), overwrite_filter=partition(first))
    load().overwrite(rows(second), overwrite_filter=partition(second))

    if rewritten:
        writing.commit_transaction()
        assert sorted(load().scan().to_polars()["run_readable_id"]) == [second, first]
    else:
        with pytest.raises(ValidationException):
            writing.commit_transaction()
