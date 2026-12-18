"""Project the Learn embedding tables into an in-memory Qdrant.

The warehouse, the embedder and the course run are the ones of
test_learn_embeddings. Local Qdrant has no BM25 model, so the platform client here
writes a fixed sparse vector where the projection sends Qdrant the chunk text.
"""

import uuid
from datetime import UTC, datetime
from typing import Any

import polars as pl
import pytest
from dagster import (
    AssetCheckSeverity,
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    AssetSelection,
    DagsterInstance,
    Definitions,
    evaluate_automation_conditions,
    materialize,
)
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from ml.assets import learn_qdrant_projection as projection
from ml.assets.learn_embeddings import (
    CONTENT_FILE_CHUNKS_KEY,
    CONTENT_FILE_PAYLOAD_KEY,
    CONTENT_FILE_TEXT_KEY,
    CONTENT_FILE_VECTORS_KEY,
    content_file_embedding_chunks,
    content_file_embedding_vectors,
    course_metadata_embedding_chunks,
    course_metadata_embedding_vectors,
    learn_content_file_text,
    topic_embedding_chunks,
    topic_embedding_vectors,
)
from ml.assets.learn_qdrant_projection import (
    CONTENT_FILE_PROJECTION_KEY,
    COURSE_METADATA_PROJECTION_KEY,
    TOPIC_PROJECTION_KEY,
    content_file_qdrant_projection,
    course_metadata_qdrant_projection,
    learn_projection_definitions,
    projected_strategies,
    run_scope,
    topic_qdrant_projection,
)
from ml.lib.learn_embeddings import (
    CONTENT_FILE_SOURCES,
    COURSE_METADATA_RELATION,
    TOPICS_RELATION,
    PayloadInputs,
    content_file_documents,
    content_file_payload,
    strategies,
)
from ml.lib.learn_projection import plan_projection
from ml.resources.learn_vectors import LearnVectorsResource
from ml_tests import test_learn_embeddings as embedding_tests
from ml_tests.test_learn_embeddings import (
    BUILT_AT,
    PARTITION,
    RESOURCE,
    RUN,
    TOPIC_UUID,
    VECTOR_LENGTH,
    Warehouse,
    build_content_files,
    content_files,
    failed,
    fake_embeddings,
    instance,
    learn_point_id,
    load_sources,
)
from ol_orchestrate.lib.embeddings.documents import md5_hex
from ol_orchestrate.resources.embeddings import QdrantResource
from ol_orchestrate.resources.secrets.vault import Vault
from qdrant_client import QdrantClient, models

BASE = "mitlearn-test"
CONTENT_FILES = f"{BASE}.platform_content_files"
TOPICS = f"{BASE}.platform_topics"
DENSE = "text-embedding-3-large"
SPARSE = "bm25"
CLIENTS: list[QdrantClient] = []
tables = embedding_tests.tables


class LocalQdrant(QdrantClient):
    """Write a fixed sparse vector where a point asks Qdrant to encode text."""

    def upsert(self, collection_name: str, points: Any, **kwargs: Any) -> Any:
        encoded = [
            point.model_copy(
                update={
                    "vector": {
                        name: models.SparseVector(indices=[0], values=[1.0])
                        if isinstance(value, models.Document)
                        else value
                        for name, value in point.vector.items()
                    }
                }
            )
            for point in points
        ]
        return super().upsert(collection_name, points=encoded, **kwargs)


class FakePlatformQdrant(QdrantResource):
    def get_client(self) -> QdrantClient:
        return CLIENTS[0]


@pytest.fixture
def platform() -> QdrantClient:
    client = LocalQdrant(":memory:")
    for collection in (CONTENT_FILES, TOPICS):
        client.create_collection(
            collection,
            vectors_config={
                DENSE: models.VectorParams(
                    size=VECTOR_LENGTH, distance=models.Distance.COSINE
                )
            },
            sparse_vectors_config={SPARSE: models.SparseVectorParams()},
        )
    CLIENTS[:] = [client]
    return client


def platform_qdrant() -> FakePlatformQdrant:
    return FakePlatformQdrant(
        vault=Vault(vault_addr="https://vault.example.com", vault_auth_type="token"),
        vault_path="pipelines/qdrant_platform",
        base_collection_name=BASE,
    )


LEARN_BASE_URL = "https://learn.example.com"


@pytest.fixture(autouse=True)
def learn_base_url(monkeypatch) -> None:
    monkeypatch.setenv("LEARN_APP_BASE_URL", LEARN_BASE_URL)


def content_file_runs() -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "etl_source": "mitxonline",
                "run_readable_id": RUN,
                "resource_readable_id": RESOURCE,
                "run_title": "Calculus 1A",
                "course_numbers": ["18.01x", "18.01.1x"],
                "platform_code": "mitxonline",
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


def add_payload_columns(tables: dict[str, pl.DataFrame]) -> None:
    files = tables["integrations__learn__content_files"]
    tables["integrations__learn__content_files"] = files.with_columns(
        pl.col("key").alias("edx_module_id"),
        pl.concat_str(pl.lit("Title of "), pl.col("key")).alias("title"),
        pl.lit(None, dtype=pl.String).alias("description"),
        pl.concat_str(pl.lit("https://example.com/"), pl.col("key")).alias("url"),
        pl.lit("page").alias("content_type"),
    )
    tables["integrations__learn__content_file_runs"] = content_file_runs()


def load(tables: dict[str, pl.DataFrame], **contents: str | None) -> None:
    load_sources(tables, **contents)
    add_payload_columns(tables)


def project_content_files(tables, dagster_instance=None, **config: Any):
    return materialize(
        [content_file_qdrant_projection],
        partition_key=PARTITION,
        instance=dagster_instance or instance(),
        resources={
            "learn_embeddings_io_manager": Warehouse(tables),
            "platform_qdrant": platform_qdrant(),
        },
        run_config={
            "ops": {
                "integrations__qdrant_projected_points__content_file": {
                    "config": config
                }
            }
        }
        if config
        else None,
        raise_on_error=False,
    )


def all_points(client: QdrantClient, collection: str) -> dict[str, models.Record]:
    records, _ = client.scroll(collection, limit=1000, with_vectors=True)
    return {str(record.id): record for record in records}


def recorded(tables: dict[str, pl.DataFrame]) -> set[str]:
    return set(tables[CONTENT_FILE_PROJECTION_KEY.path[-1]]["point_id"].to_list())


def test_the_content_file_projection_follows_the_payload_version():
    """A payload-only change re-projects a run; the chunks don't depend on it."""
    projection_deps = content_file_qdrant_projection.asset_deps[
        CONTENT_FILE_PROJECTION_KEY
    ]
    chunk_deps = content_file_embedding_chunks.asset_deps[CONTENT_FILE_CHUNKS_KEY]

    assert CONTENT_FILE_PAYLOAD_KEY in projection_deps
    assert CONTENT_FILE_PAYLOAD_KEY not in chunk_deps


def test_a_payload_only_change_requests_the_projection_and_not_the_chunks():
    """The automation conditions as deployed: a moved payload version asks for the
    projection of that run alone, and an unchanged re-observation asks for nothing.
    """
    dagster_instance = instance()
    defs = Definitions(
        assets=[
            learn_content_file_text,
            content_file_embedding_chunks,
            content_file_embedding_vectors,
            content_file_qdrant_projection,
        ],
        resources={
            "learn_embeddings_io_manager": Warehouse({}),
            "embeddings": fake_embeddings(),
            "learn_vectors": LearnVectorsResource(),
            "platform_qdrant": platform_qdrant(),
        },
    )
    targets = (CONTENT_FILE_CHUNKS_KEY, CONTENT_FILE_PROJECTION_KEY)

    def observe(text_version: str, payload_version: str) -> None:
        for key, version in (
            (CONTENT_FILE_TEXT_KEY, text_version),
            (CONTENT_FILE_PAYLOAD_KEY, payload_version),
        ):
            dagster_instance.report_runless_asset_event(
                AssetObservation(
                    key, partition=PARTITION, tags={DATA_VERSION_TAG: version}
                )
            )

    def tick(cursor: Any) -> tuple[dict[AssetKey, set[str]], Any]:
        result = evaluate_automation_conditions(
            defs=defs,
            instance=dagster_instance,
            asset_selection=AssetSelection.assets(*targets),
            cursor=cursor,
        )
        requested = {key: set(result.get_requested_partitions(key)) for key in targets}
        return requested, result.cursor

    observe("text-1", "payload-1")
    for key in (*targets, CONTENT_FILE_VECTORS_KEY):
        dagster_instance.report_runless_asset_event(
            AssetMaterialization(key, partition=PARTITION)
        )
    # The first ticks request what has never run under these code versions.
    _, cursor = tick(None)
    _, cursor = tick(cursor)

    observe("text-1", "payload-1")
    unchanged, cursor = tick(cursor)
    observe("text-1", "payload-2")
    renamed, _ = tick(cursor)

    assert unchanged == {key: set() for key in targets}
    assert renamed == {
        CONTENT_FILE_CHUNKS_KEY: set(),
        CONTENT_FILE_PROJECTION_KEY: {PARTITION},
    }


def test_a_run_is_projected_with_learns_point_ids_and_payload(tables, platform):
    load(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second file."})
    assert build_content_files(tables).success

    result = project_content_files(tables)

    assert result.success
    chunks = tables[CONTENT_FILE_CHUNKS_KEY.path[-1]]
    points = all_points(platform, CONTENT_FILES)
    point_a = learn_point_id("mitxonline", RESOURCE, RUN, "block-v1:a", "0")
    assert set(points) == set(chunks["point_id"].to_list()) == recorded(tables)
    assert point_a in points
    assert points[point_a].payload == {
        "key": "block-v1:a",
        "file_type": None,
        "file_extension": ".html",
        "resource_readable_id": RESOURCE,
        "run_readable_id": RUN,
        "edx_module_id": "block-v1:a",
        "title": "Title of block-v1:a",
        "description": None,
        "url": "https://example.com/block-v1:a",
        "content_type": "page",
        "checksum": md5_hex("First file."),
        "platform": {"code": "mitxonline", "name": "MITx Online"},
        "offered_by": {
            "code": "mitx",
            "name": "MITx",
            "channel_url": f"{LEARN_BASE_URL}/c/unit/mitx",
            "display_facet": True,
        },
        "course_number": ["18.01x", "18.01.1x"],
        "run_title": "Calculus 1A",
        "content_feature_type": [],
        "summary": "",
        "flashcards": [],
        "resource_point_id": str(
            uuid.uuid5(uuid.NAMESPACE_DNS, f"mitxonline.{RESOURCE}")
        ),
        "chunk_number": 0,
        "chunk_content": "First file.",
    }
    assert points[point_a].vector[DENSE][:2] != [0.0, 0.0]
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.passed
    record = tables[CONTENT_FILE_PROJECTION_KEY.path[-1]]
    assert set(record["strategy_id"].to_list()) == {"learn_v1_content_files"}
    assert set(record["run_readable_id"].to_list()) == {RUN}


def test_a_removed_file_loses_its_points(tables, platform):
    dagster_instance = instance()
    load(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second file."})
    assert build_content_files(tables, dagster_instance).success
    assert project_content_files(tables, dagster_instance).success
    point_b = learn_point_id("mitxonline", RESOURCE, RUN, "block-v1:b", "0")
    assert point_b in all_points(platform, CONTENT_FILES)

    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables, dagster_instance).success
    result = project_content_files(tables, dagster_instance)

    assert result.success
    points = all_points(platform, CONTENT_FILES)
    assert point_b not in points
    assert set(points) == recorded(tables)
    metadata = result.asset_materializations_for_node(
        "integrations__qdrant_projected_points__content_file"
    )[0].metadata
    assert metadata["learn_v1_content_files/deleted"].value == 1


def test_a_failed_file_keeps_its_points_and_checksum(tables, platform):
    """Learn keeps a failed file's ContentFile, so its points keep the checksum."""
    dagster_instance = instance()
    load(tables, **{"block-v1:a": "First file.", "block-v1:b": "Second file."})
    assert build_content_files(tables, dagster_instance).success
    assert project_content_files(tables, dagster_instance).success
    point_a = learn_point_id("mitxonline", RESOURCE, RUN, "block-v1:a", "0")
    before = all_points(platform, CONTENT_FILES)[point_a].payload

    tables["integrations__learn__content_files"] = failed(
        tables["integrations__learn__content_files"], "block-v1:a"
    )
    assert build_content_files(tables, dagster_instance).success
    result = project_content_files(tables, dagster_instance)

    assert result.success
    points = all_points(platform, CONTENT_FILES)
    assert points[point_a].payload == before
    assert before["checksum"] == md5_hex("First file.")
    assert set(points) == recorded(tables)


def test_a_file_projected_before_it_is_rechunked_keeps_its_chunks_checksum(
    tables, platform
):
    """A title and text edited together move the payload version, so the run is
    projected before its vectors are rebuilt: the new title goes out, beside the
    old text and the checksum of that text.
    """
    dagster_instance = instance()
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables, dagster_instance).success
    assert project_content_files(tables, dagster_instance).success

    load(tables, **{"block-v1:a": "Edited file."})
    files = tables["integrations__learn__content_files"]
    tables["integrations__learn__content_files"] = files.with_columns(
        pl.lit("Renamed").alias("title")
    )
    result = project_content_files(tables, dagster_instance)

    assert result.success
    point_a = learn_point_id("mitxonline", RESOURCE, RUN, "block-v1:a", "0")
    payload = all_points(platform, CONTENT_FILES)[point_a].payload
    assert payload["title"] == "Renamed"
    assert payload["chunk_content"] == "First file."
    assert payload["checksum"] == md5_hex("First file.")


def test_a_point_a_failed_run_left_unrecorded_is_deleted(tables, platform):
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables).success
    orphan = learn_point_id("mitxonline", RESOURCE, RUN, "block-v1:gone", "0")
    platform.upsert(
        CONTENT_FILES,
        points=[
            models.PointStruct(
                id=orphan,
                vector={DENSE: [1.0] * VECTOR_LENGTH},
                payload={"run_readable_id": RUN, "platform": {"code": "mitxonline"}},
            )
        ],
    )

    result = project_content_files(tables)

    assert result.success
    assert orphan not in all_points(platform, CONTENT_FILES)
    assert set(all_points(platform, CONTENT_FILES)) == recorded(tables)
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.passed


def test_a_retained_run_with_no_files_keeps_its_points(tables, platform):
    dagster_instance = instance()
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables, dagster_instance).success
    assert project_content_files(tables, dagster_instance).success
    before = set(all_points(platform, CONTENT_FILES))

    tables["integrations__learn__content_files"] = content_files(none="").clear()
    add_payload_columns(tables)
    # The waiting runs were rebuilt after the files, so the run is gone, not held.
    BUILT_AT["integrations__learn__content_files"] = 2
    BUILT_AT["integrations__learn__content_file_waiting_runs"] = 3
    assert build_content_files(tables, dagster_instance).success
    assert tables[CONTENT_FILE_CHUNKS_KEY.path[-1]].is_empty()
    assert project_content_files(tables, dagster_instance).success

    assert set(all_points(platform, CONTENT_FILES)) == before == recorded(tables)


def test_a_missing_collection_fails_and_keeps_the_record(tables, platform):
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables).success
    platform.delete_collection(CONTENT_FILES)

    result = project_content_files(tables)

    assert not result.success
    assert CONTENT_FILE_PROJECTION_KEY.path[-1] not in tables


def test_topics_are_projected_with_their_name(tables, platform):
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
    resources = {
        "io_manager": Warehouse(tables),
        "embeddings": fake_embeddings(),
        "learn_vectors": LearnVectorsResource(),
        "platform_qdrant": platform_qdrant(),
    }
    assert materialize(
        [topic_embedding_chunks, topic_embedding_vectors], resources=resources
    ).success

    result = materialize([topic_qdrant_projection], resources=resources)

    assert result.success
    points = all_points(platform, TOPICS)
    assert {point_id: point.payload for point_id, point in points.items()} == {
        TOPIC_UUID: {"name": "Calculus"}
    }
    assert tables[TOPIC_PROJECTION_KEY.path[-1]]["point_id"].to_list() == [TOPIC_UUID]
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.passed
    assert evaluation.severity == AssetCheckSeverity.ERROR


def test_course_metadata_is_projected_with_learns_payload(tables, platform):
    embedding_tests.course_metadata_tables(tables)
    resources = {
        "io_manager": Warehouse(tables),
        "embeddings": fake_embeddings(),
        "learn_vectors": LearnVectorsResource(),
        "platform_qdrant": platform_qdrant(),
    }
    assert materialize(
        [course_metadata_embedding_chunks, course_metadata_embedding_vectors],
        resources=resources,
    ).success

    result = materialize([course_metadata_qdrant_projection], resources=resources)

    assert result.success
    (point,) = all_points(platform, CONTENT_FILES).values()
    payload = dict(point.payload)
    assert payload.pop("chunk_content").startswith("# Information about this course")
    assert len(payload.pop("checksum")) == len(md5_hex(""))
    assert payload == {
        "resource_point_id": str(
            uuid.uuid5(uuid.NAMESPACE_DNS, "mitxonline.course-v1:MITxT+18.01x")
        ),
        "chunk_number": 0,
        "resource_readable_id": "course-v1:MITxT+18.01x",
        "run_readable_id": "course-v1:MITxT+18.01x",
        "file_extension": ".txt",
        "file_type": "course_metadata",
        "key": "mitxonline.course-v1:MITxT+18.01x.course_metadata",
        "offered_by": {
            "code": "mitx",
            "name": "MITx",
            "channel_url": f"{LEARN_BASE_URL}/c/unit/mitx",
            "display_facet": True,
        },
        "platform": {"code": "mitxonline", "name": "MITx Online"},
        "url": f"{LEARN_BASE_URL}/courses/course-v1:MITxT+18.01x",
    }
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.passed

    # An empty model keeps the points rather than deleting them all
    full = tables[COURSE_METADATA_RELATION]
    tables[COURSE_METADATA_RELATION] = full.clear()
    assert not materialize(
        [course_metadata_qdrant_projection], resources=resources, raise_on_error=False
    ).success
    assert len(all_points(platform, CONTENT_FILES)) == 1

    # A platform the last projection had fails the run when it has no documents
    tables[COURSE_METADATA_RELATION] = full
    instance = DagsterInstance.ephemeral()
    assert materialize(
        [course_metadata_qdrant_projection], resources=resources, instance=instance
    ).success
    tables[COURSE_METADATA_RELATION] = full.with_columns(
        pl.lit("ocw").alias("platform_code")
    )
    assert not materialize(
        [course_metadata_qdrant_projection],
        resources=resources,
        instance=instance,
        raise_on_error=False,
    ).success
    assert len(all_points(platform, CONTENT_FILES)) == 1
    retired = {
        "ops": {
            projection.COURSE_METADATA_PROJECTION_KEY.to_python_identifier(): {
                "config": {"retired_platforms": ["mitxonline"]}
            }
        }
    }
    assert materialize(
        [course_metadata_qdrant_projection],
        resources=resources,
        instance=instance,
        run_config=retired,
    ).success
    # The chunks are mitxonline's, so the retired platform's point is all that changes
    assert all_points(platform, CONTENT_FILES) == {}
    tables[COURSE_METADATA_RELATION] = full

    # A resource gone from the models loses its points
    tables[COURSE_METADATA_RELATION] = pl.concat(
        [full, full.with_columns(pl.lit("course-v1:MITxT+18.02x").alias("readable_id"))]
    )
    assert materialize([course_metadata_qdrant_projection], resources=resources).success
    tables[COURSE_METADATA_RELATION] = full.with_columns(
        pl.lit("course-v1:MITxT+18.02x").alias("readable_id")
    )
    assert materialize([course_metadata_qdrant_projection], resources=resources).success
    assert all_points(platform, CONTENT_FILES) == {}


# ---------------------------------------------------------------------- planning
def chunk(point_id: str, text: str, number: int = 0) -> dict[str, Any]:
    return {
        "chunk_key": f"key-{point_id}",
        "doc_key": f"doc-{point_id}",
        "doc_kind": "content_file",
        "chunker_id": "chunker",
        "chunk_number": number,
        "chunk_text": text,
        "chunk_checksum": md5_hex(text),
        "point_id": point_id,
    }


def vector(point_id: str, text: str, strategy_id: str = "s") -> dict[str, Any]:
    return {
        "chunk_key": f"key-{point_id}",
        "strategy_id": strategy_id,
        "input_checksum": md5_hex(text),
        "vector": [1.0, 0.0],
    }


def test_a_chunk_without_a_current_vector_keeps_its_point():
    chunks = pl.DataFrame([chunk("p1", "new text"), chunk("p2", "same")])
    vectors = pl.DataFrame(
        [vector("p1", "old text"), vector("p2", "same")],
        schema_overrides={"vector": pl.List(pl.Float32())},
    )

    plan = plan_projection(
        "s", chunks, vectors, {"p1", "p2", "gone"}, retain_when_empty=False
    )

    assert plan.upsert["point_id"].to_list() == ["p2"]
    assert plan.kept_ids == ["p1"]
    assert plan.delete_ids == ["gone"]
    assert plan.projected_ids == ["p1", "p2"]


def test_another_strategys_vector_is_not_projected():
    chunks = pl.DataFrame([chunk("p1", "text")])
    vectors = pl.DataFrame(
        [vector("p1", "text", strategy_id="other")],
        schema_overrides={"vector": pl.List(pl.Float32())},
    )

    plan = plan_projection("s", chunks, vectors, set(), retain_when_empty=False)

    assert plan.upsert.is_empty()
    assert plan.projected_ids == []


def test_a_run_with_no_chunks_loses_its_points_unless_retained():
    chunks = pl.DataFrame([chunk("p1", "text")]).clear()
    vectors = pl.DataFrame(
        [vector("p1", "text")], schema_overrides={"vector": pl.List(pl.Float32())}
    ).clear()

    dropped = plan_projection("s", chunks, vectors, {"p1"}, retain_when_empty=False)
    retained = plan_projection("s", chunks, vectors, {"p1"}, retain_when_empty=True)

    assert (dropped.delete_ids, dropped.projected_ids) == (["p1"], [])
    assert (retained.delete_ids, retained.projected_ids) == ([], ["p1"])


def test_a_point_id_two_chunks_share_is_written_once():
    chunks = pl.DataFrame([chunk("p1", "b", number=1), chunk("p1", "a", number=0)])
    vectors = pl.DataFrame(
        [vector("p1", "a")], schema_overrides={"vector": pl.List(pl.Float32())}
    )

    plan = plan_projection("s", chunks, vectors, set(), retain_when_empty=False)

    assert plan.duplicated_ids == ["p1"]
    assert plan.upsert["chunk_text"].to_list() == ["a"]


# -------------------------------------------------------------------- strategies
def test_the_serving_strategies_are_projected_to_their_own_collections():
    chosen = projected_strategies("content_file", None)

    assert [s.strategy_id for s in chosen] == ["learn_v1_content_files"]


def test_strategies_sharing_a_collection_are_refused(monkeypatch):
    learn_v1 = strategies()["learn_v1_content_files"]
    twin = learn_v1.model_copy(update={"strategy_id": "twin", "role": "candidate"})
    monkeypatch.setattr(
        projection, "strategies", lambda: {"learn_v1": learn_v1, "twin": twin}
    )

    with pytest.raises(ValueError, match="share Qdrant collections"):
        projected_strategies("content_file", None)


def test_a_topic_strategy_in_the_content_file_collection_is_refused(monkeypatch):
    # The topic projection is unscoped, so it would delete the content-file points.
    known = strategies()
    topic = known["learn_v1_topics"]
    assert topic.qdrant is not None
    intruder = topic.model_copy(
        update={
            "strategy_id": "intruder",
            "role": "candidate",
            "qdrant": topic.qdrant.model_copy(
                update={"collection": "platform_content_files"}
            ),
        }
    )
    monkeypatch.setattr(projection, "strategies", lambda: {**known, "x": intruder})

    for doc_kind in ("content_file", "topic"):
        with pytest.raises(ValueError, match="platform_content_files"):
            projected_strategies(doc_kind, None)


def test_course_metadata_shares_the_content_file_collection():
    # Learn keeps both in its content files collection; the scopes keep apart
    for doc_kind in ("content_file", "course_metadata"):
        chosen = projected_strategies(doc_kind, None)
        assert [s.qdrant.collection for s in chosen if s.qdrant] == [
            "platform_content_files"
        ]


def test_a_run_scope_leaves_out_its_resources_course_metadata():
    # A MITx Online program's one run has the program's readable id
    scope = run_scope("program-v1:MITx+DEDP", ["mitxonline"])

    assert scope.must_not == [
        models.FieldCondition(
            key="key",
            match=models.MatchAny(
                any=["mitxonline.program-v1:MITx+DEDP.course_metadata"]
            ),
        )
    ]


def test_a_run_without_platform_codes_leaves_out_every_possible_metadata_key():
    # An xPRO program's one run, gone from the runs model, has the program's id
    scope = run_scope("program-v1:xPRO+DV", [], ("xpro", "emeritus"))

    assert scope.must == [
        models.FieldCondition(
            key="run_readable_id", match=models.MatchValue(value="program-v1:xPRO+DV")
        )
    ]
    assert scope.must_not == [
        models.FieldCondition(
            key="key",
            match=models.MatchAny(
                any=[
                    "xpro.program-v1:xPRO+DV.course_metadata",
                    "emeritus.program-v1:xPRO+DV.course_metadata",
                ]
            ),
        )
    ]


def test_a_retired_strategy_keeps_no_claim_on_its_collection(monkeypatch):
    known = strategies()
    retired = known["learn_v1_content_files"].model_copy(
        update={"strategy_id": "old", "role": "retired"}
    )
    monkeypatch.setattr(projection, "strategies", lambda: {**known, "old": retired})

    assert projected_strategies("content_file", None)


def test_dev_has_no_projection(monkeypatch):
    vault = Vault(vault_addr="https://vault.example.com", vault_auth_type="token")
    monkeypatch.setenv("LEARN_QDRANT_COLLECTION_BASE", "mitlearn-qa")

    assert learn_projection_definitions(vault, "dev") == ({}, [])
    resources, assets = learn_projection_definitions(vault, "qa")
    assert resources["platform_qdrant"].vault_path == "pipelines/qdrant_platform"
    assert resources["platform_qdrant"].base_collection_name == "mitlearn-qa"
    assert {asset.key for asset in assets} == {
        CONTENT_FILE_PROJECTION_KEY,
        TOPIC_PROJECTION_KEY,
        COURSE_METADATA_PROJECTION_KEY,
    }


@pytest.mark.usefixtures("platform")
def test_projected_at_is_a_utc_timestamp(tables):
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables).success
    started = datetime.now(tz=UTC)

    assert project_content_files(tables).success

    projected_at = tables[CONTENT_FILE_PROJECTION_KEY.path[-1]]["projected_at"]
    assert projected_at.dtype == pl.Datetime("us", "UTC")
    assert projected_at.min() >= started


def payload_row(**overrides: Any) -> dict[str, Any]:
    return {
        "edx_module_id": None,
        "title": "Lecture 1",
        "description": None,
        "url": "https://example.com/1",
        "content_type": "file",
        "checksum": "abc",
        "platform_code": "ocw",
        **content_file_runs().row(0, named=True),
        "content_tags": None,
        **overrides,
    }


def test_a_resource_with_no_offeror_gets_learns_empty_offeror():
    payload = content_file_payload(
        payload_row(offered_by_code=None, course_numbers=None), LEARN_BASE_URL
    )

    assert payload["offered_by"] == {"code": "", "name": "", "display_facet": False}
    assert payload["course_number"] == []


def test_an_unpublished_channel_has_no_url():
    payload = content_file_payload(
        payload_row(offered_by_channel_is_published=False), LEARN_BASE_URL
    )

    assert payload["offered_by"]["channel_url"] is None


def test_a_cleaned_sources_file_description_is_cleaned_as_learns_loader_does():
    # Learn's warehouse loader stores clean_data(description) for an OCW file:
    # character references decoded, tags off the allowlist dropped.
    published = '<p>A student&rsquo;s <a href="/x">talk</a></p>'
    file_row = payload_row(description=published)
    page_row = payload_row(description=published, content_type="page")

    def description(row: dict[str, Any], *, clean: bool) -> str | None:
        return content_file_payload(row, LEARN_BASE_URL, clean_description=clean)[
            "description"
        ]

    assert (
        description(file_row, clean=True)
        == "<p>A student\N{RIGHT SINGLE QUOTATION MARK}s talk</p>"
    )
    assert description(payload_row(), clean=True) == ""
    assert description(page_row, clean=True) == published
    assert description(file_row, clean=False) == published


def test_only_ocw_cleans_descriptions():
    assert {
        source
        for source, spec in CONTENT_FILE_SOURCES.items()
        if spec.cleans_description
    } == {"ocw"}


def test_an_ocw_documents_payload_carries_the_cleaned_description():
    published = "<p>A student&rsquo;s talk</p>"
    files = pl.DataFrame(
        [
            {
                **payload_row(description=published),
                "run_readable_id": RUN,
                "key": "lecture-1",
                "content": "text",
                "file_type": "application/pdf",
                "file_extension": ".pdf",
                "extraction_status": "extracted",
            }
        ]
    )
    runs = pl.DataFrame(
        [{"run_id": RUN, "readable_id": RESOURCE, "platform_code": "ocw"}]
    )
    payload_runs = content_file_runs().with_columns(platform_code=pl.lit("ocw"))

    documents, unmatched = content_file_documents(
        "ocw",
        files.select(
            *CONTENT_FILE_SOURCES["ocw"].file_columns,
            *CONTENT_FILE_SOURCES["ocw"].payload_columns,
        ),
        runs,
        payload=PayloadInputs(runs=payload_runs, learn_base_url=LEARN_BASE_URL),
    )

    assert unmatched == 0
    assert [document.metadata["description"] for document in documents] == [
        "<p>A student\N{RIGHT SINGLE QUOTATION MARK}s talk</p>"
    ]


def test_content_tags_are_sorted_unique_names():
    tagged = payload_row(content_tags='["Lecture Notes", "Exams", "Lecture Notes"]')

    assert content_file_payload(tagged, LEARN_BASE_URL, "content_tags")[
        "content_feature_type"
    ] == ["Exams", "Lecture Notes"]
    assert (
        content_file_payload(payload_row(), LEARN_BASE_URL, "content_tags")[
            "content_feature_type"
        ]
        == []
    )


def test_a_run_missing_from_the_runs_payload_model_fails(tables, platform):
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables).success
    tables["integrations__learn__content_file_runs"] = content_file_runs().clear()

    result = project_content_files(tables)

    assert not result.success
    assert platform.count(CONTENT_FILES).count == 0


@pytest.mark.parametrize(
    "stale",
    [
        {"resource_readable_id": "course-v1:MITxT+other"},
        {"platform_code": "xpro", "platform_name": "MIT xPRO"},
    ],
)
def test_a_payload_row_for_another_resource_or_platform_fails(tables, platform, stale):
    """A payload row not yet rebuilt for the run's resource or platform is not used."""
    load(tables, **{"block-v1:a": "First file."})
    assert build_content_files(tables).success
    tables["integrations__learn__content_file_runs"] = content_file_runs().with_columns(
        **{column: pl.lit(value) for column, value in stale.items()}
    )

    result = project_content_files(tables)

    assert not result.success
    assert platform.count(CONTENT_FILES).count == 0
