"""Writing, deleting and finding points, and copying a collection's settings."""

import uuid
from types import SimpleNamespace
from typing import Any

import pytest
from ol_orchestrate.lib.embeddings.qdrant import (
    create_collection_like,
    create_missing_payload_indexes,
    delete_points,
    point_vector,
    scroll_point_ids,
    upsert_points,
)
from ol_orchestrate.lib.embeddings.strategy import QdrantTarget
from qdrant_client import QdrantClient, models

DENSE = "dense"


def ids(count: int) -> list[str]:
    return [str(uuid.uuid5(uuid.NAMESPACE_DNS, str(n))) for n in range(count)]


@pytest.fixture
def client() -> QdrantClient:
    created = QdrantClient(":memory:")
    created.create_collection(
        "c",
        vectors_config={
            DENSE: models.VectorParams(size=2, distance=models.Distance.COSINE)
        },
    )
    return created


def points(point_ids: list[str]) -> list[models.PointStruct]:
    return [
        models.PointStruct(id=point_id, vector={DENSE: [1.0, 0.0]}, payload={})
        for point_id in point_ids
    ]


def test_upserts_and_deletes_go_in_batches(client):
    point_ids = ids(5)

    assert upsert_points(client, "c", iter(points(point_ids)), batch_size=2) == 5
    delete_points(client, "c", point_ids[:3], batch_size=2)

    assert client.count("c").count == 2
    assert scroll_point_ids(client, "c", batch_size=1) == set(point_ids[3:])


def test_point_vector_sends_the_sparse_text_for_qdrant_to_encode():
    target = QdrantTarget(
        collection="c",
        dense_vector_name=DENSE,
        sparse_model="qdrant/bm25",
        sparse_vector_name="bm25",
    )

    vector = point_vector(target, [0.5, 0.5], "chunk text")

    assert vector[DENSE] == [0.5, 0.5]
    assert vector["bm25"] == models.Document(text="chunk text", model="qdrant/bm25")
    assert point_vector(
        target.model_copy(update={"sparse_model": None, "sparse_vector_name": None}),
        [1.0],
        "t",
    ) == {DENSE: [1.0]}


class StubClient:
    """Answer get_collection with a template and record what is created.

    ``existing`` maps each collection other than the template to its indexed keys.
    """

    def __init__(
        self, template: SimpleNamespace, existing: dict[str, set[str]]
    ) -> None:
        self.template = template
        self.existing = existing
        self.created: dict[str, Any] = {}
        self.indexes: list[tuple[str, Any]] = []

    def collection_exists(self, name: str) -> bool:
        return name in self.existing

    def get_collection(self, name: str) -> SimpleNamespace:
        if name == "base.content_files":
            return self.template
        return SimpleNamespace(payload_schema=dict.fromkeys(self.existing[name]))

    def create_collection(self, name: str, **kwargs: Any) -> None:
        self.created = {"name": name, **kwargs}
        self.existing[name] = set()

    def create_payload_index(self, name, field_name, *, field_schema, wait) -> None:
        assert wait
        self.existing[name].add(field_name)
        self.indexes.append((field_name, field_schema))


def template() -> SimpleNamespace:
    vectors = {
        "text-embedding-3-large": models.VectorParams(
            size=3072, distance=models.Distance.COSINE
        )
    }
    sparse = {"bm25": models.SparseVectorParams(modifier=models.Modifier.IDF)}
    quantization = models.BinaryQuantization(
        binary=models.BinaryQuantizationConfig(always_ram=True)
    )
    return SimpleNamespace(
        config=SimpleNamespace(
            params=SimpleNamespace(
                vectors=vectors,
                sparse_vectors=sparse,
                shard_number=6,
                replication_factor=2,
                write_consistency_factor=2,
                on_disk_payload=True,
            ),
            hnsw_config=models.HnswConfig(
                m=16, ef_construct=100, full_scan_threshold=10000, on_disk=False
            ),
            optimizer_config=models.OptimizersConfig(
                deleted_threshold=0.2,
                vacuum_min_vector_number=1000,
                default_segment_number=2,
                flush_interval_sec=5,
            ),
            quantization_config=quantization,
            strict_mode_config=models.StrictModeConfigOutput(
                enabled=True,
                unindexed_filtering_retrieve=False,
                unindexed_filtering_update=False,
            ),
        ),
        payload_schema={
            "run_readable_id": models.PayloadIndexInfo(
                data_type=models.PayloadSchemaType.KEYWORD, points=1
            ),
            "platform.code": models.PayloadIndexInfo(
                data_type=models.PayloadSchemaType.KEYWORD, points=1
            ),
        },
    )


def test_a_collection_is_created_with_the_templates_settings_and_indexes():
    stub = StubClient(template(), existing={})

    create_collection_like(
        stub,
        "base.content_files",
        "base.platform_content_files",
        replication_factor=1,
    )

    created = stub.created
    assert created["name"] == "base.platform_content_files"
    assert created["replication_factor"] == 1
    assert created["shard_number"] == 6
    assert created["write_consistency_factor"] == 1
    assert created["on_disk_payload"] is True
    assert created["vectors_config"]["text-embedding-3-large"].size == 3072
    assert created["sparse_vectors_config"]["bm25"].modifier == models.Modifier.IDF
    assert created["quantization_config"].binary.always_ram is True
    hnsw = created["hnsw_config"]
    assert (hnsw.m, hnsw.ef_construct, hnsw.full_scan_threshold, hnsw.on_disk) == (
        16,
        100,
        10000,
        False,
    )
    assert created["optimizers_config"].default_segment_number == 2
    assert created["strict_mode_config"] == models.StrictModeConfig(
        enabled=True,
        unindexed_filtering_retrieve=False,
        unindexed_filtering_update=False,
    )
    assert stub.indexes == [
        ("platform.code", models.PayloadSchemaType.KEYWORD),
        ("run_readable_id", models.PayloadSchemaType.KEYWORD),
    ]


def test_an_existing_collection_is_not_recreated():
    stub = StubClient(template(), existing={"base.platform_content_files": set()})

    with pytest.raises(ValueError, match="already exists"):
        create_collection_like(
            stub,
            "base.content_files",
            "base.platform_content_files",
            replication_factor=1,
        )

    assert stub.created == {}


def test_an_interrupted_setup_gets_its_missing_indexes():
    stub = StubClient(
        template(), existing={"base.platform_content_files": {"run_readable_id"}}
    )

    added = create_missing_payload_indexes(
        stub, "base.content_files", "base.platform_content_files"
    )

    assert added == ["platform.code"]
    assert stub.indexes == [("platform.code", models.PayloadSchemaType.KEYWORD)]
    assert not create_missing_payload_indexes(
        stub, "base.content_files", "base.platform_content_files"
    )
