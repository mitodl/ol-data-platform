"""Project a strategy's vector rows into a Qdrant collection.

Qdrant holds a copy of what the platform stores, so a collection can be dropped
and refilled from the rows. The point id and payload are the consumer's
contract, not the platform's, so a ``PointMapper`` supplies them.
"""

from collections.abc import Iterable, Mapping, Sequence
from itertools import batched
from typing import Any, Protocol

from pydantic import BaseModel
from qdrant_client import QdrantClient, models
from qdrant_client.conversions.common_types import PointId

from ol_orchestrate.lib.embeddings.documents import Document
from ol_orchestrate.lib.embeddings.pipeline import ChunkRow, VectorRow
from ol_orchestrate.lib.embeddings.strategy import EmbeddingStrategy, QdrantTarget

# MIT Learn's QDRANT_POINT_UPLOAD_BATCH_SIZE default (main/settings.py), which its
# content-file embedding uploads points in.
POINT_BATCH_SIZE = 1000


class PointMapper(Protocol):
    """The point id and payload a consumer's collection expects for a chunk."""

    def point_id(self, document: Document, row: ChunkRow) -> str:
        """Return the id of the chunk's point."""
        ...

    def payload(self, document: Document, row: ChunkRow) -> dict[str, Any]:
        """Return the chunk's payload."""
        ...


def point_vector(
    target: QdrantTarget, dense: Sequence[float], text: str
) -> dict[str, Any]:
    """Return a point's named vectors: the dense one, and the sparse one if any.

    The sparse vector is sent as a ``models.Document`` of the text for Qdrant to
    encode, so the client that uploads the point must have cloud inference on.

    :param target: the strategy's Qdrant target
    :param dense: the dense vector
    :param text: the text the sparse vector is computed from
    :rtype: dict[str, Any]
    """
    vector: dict[str, Any] = {target.dense_vector_name: list(dense)}
    if target.sparse_model is not None and target.sparse_vector_name is not None:
        vector[target.sparse_vector_name] = models.Document(
            text=text, model=target.sparse_model
        )
    return vector


def require_qdrant_target(strategy: EmbeddingStrategy) -> QdrantTarget:
    """Return a strategy's Qdrant target.

    :param strategy: the strategy
    :rtype: QdrantTarget
    :raises ValueError: when the strategy has no Qdrant target
    """
    if strategy.qdrant is None:
        msg = f"{strategy.strategy_id} has no Qdrant target"
        raise ValueError(msg)
    return strategy.qdrant


def build_points(
    strategy: EmbeddingStrategy,
    chunks: Sequence[tuple[Document, ChunkRow]],
    vectors: Mapping[str, VectorRow],
    mapper: PointMapper,
) -> list[models.PointStruct]:
    """Build the points of a strategy's chunks.

    The sparse vector, when the strategy's target has one, is sent as a
    ``models.Document`` of the chunk text for Qdrant to encode, so the client
    that uploads the points must have cloud inference on.

    :param strategy: the strategy; it must have a Qdrant target
    :param chunks: the chunks, with their documents
    :param vectors: the strategy's vector rows by ``chunk_key``
    :param mapper: the point ids and payloads
    :returns: one point per chunk, in order
    :rtype: list[models.PointStruct]
    :raises ValueError: when the strategy has no Qdrant target, or a vector row
        is from another strategy
    :raises KeyError: when a chunk has no vector row
    """
    target = require_qdrant_target(strategy)
    points = []
    for document, row in chunks:
        vector_row = vectors[row.chunk_key]
        if vector_row.strategy_id != strategy.strategy_id:
            msg = f"vector for {row.chunk_key} is from {vector_row.strategy_id}"
            raise ValueError(msg)
        points.append(
            models.PointStruct(
                id=mapper.point_id(document, row),
                payload=mapper.payload(document, row),
                vector=point_vector(target, vector_row.vector, row.chunk_text),
            )
        )
    return points


def upsert_points(
    client: QdrantClient,
    collection_name: str,
    points: Iterable[models.PointStruct],
    batch_size: int = POINT_BATCH_SIZE,
) -> int:
    """Upsert points in batches, waiting for each batch to be applied.

    :param client: the client
    :param collection_name: the collection
    :param points: the points, read one batch at a time
    :param batch_size: points per request
    :returns: how many points were upserted
    :rtype: int
    """
    count = 0
    for batch in batched(points, batch_size):
        client.upsert(collection_name, points=list(batch), wait=True)
        count += len(batch)
    return count


def delete_points(
    client: QdrantClient,
    collection_name: str,
    point_ids: Sequence[str],
    batch_size: int = POINT_BATCH_SIZE,
) -> None:
    """Delete points by id in batches, waiting for each batch to be applied.

    By id, not by filter, so a collection whose strict mode refuses filters on
    unindexed keys takes it.

    :param client: the client
    :param collection_name: the collection
    :param point_ids: the ids
    :param batch_size: ids per request
    """
    for batch in batched(point_ids, batch_size):
        client.delete(
            collection_name,
            points_selector=models.PointIdsList(points=list(batch)),
            wait=True,
        )


def scroll_point_ids(
    client: QdrantClient,
    collection_name: str,
    scroll_filter: models.Filter | None = None,
    batch_size: int = POINT_BATCH_SIZE,
) -> set[str]:
    """Return the ids of every point in the collection that matches the filter.

    :param client: the client
    :param collection_name: the collection
    :param scroll_filter: the points to list; ``None`` lists them all. Under
        strict mode every key it filters on must have a payload index.
    :param batch_size: points per request
    :rtype: set[str]
    """
    found: set[str] = set()
    offset: PointId | None = None
    while True:
        records, offset = client.scroll(
            collection_name,
            scroll_filter=scroll_filter,
            limit=batch_size,
            offset=offset,
            with_payload=False,
            with_vectors=False,
        )
        found.update(str(record.id) for record in records)
        if offset is None:
            return found


def _as_diff[T: BaseModel](config: BaseModel | None, diff: type[T]) -> T | None:
    """Copy a collection's config output into the input model that sets it."""
    if config is None:
        return None
    values = config.model_dump(exclude_none=True)
    return diff.model_validate(
        {name: value for name, value in values.items() if name in diff.model_fields}
    )


def create_collection_like(
    client: QdrantClient,
    template_name: str,
    collection_name: str,
    *,
    replication_factor: int,
) -> None:
    """Create a collection with another one's settings and payload indexes.

    The vectors, sparse vectors, shards, on-disk payload, HNSW, optimizer,
    quantization and strict mode settings are the template's as the cluster
    reports them, which can differ from the code that first created it. Only the
    replication factor is given. Strict mode refuses a filter on a key with no
    index, so every index of the template is created too.

    :param client: a client whose key may create collections
    :param template_name: the collection to copy
    :param collection_name: the collection to create
    :param replication_factor: replicas of each shard
    :raises ValueError: when ``collection_name`` already exists
    """
    if client.collection_exists(collection_name):
        msg = f"{collection_name} already exists"
        raise ValueError(msg)
    template = client.get_collection(template_name)
    params = template.config.params
    client.create_collection(
        collection_name,
        vectors_config=params.vectors,
        sparse_vectors_config=params.sparse_vectors,
        shard_number=params.shard_number,
        replication_factor=replication_factor,
        # A write cannot wait on more replicas than the collection has.
        write_consistency_factor=min(
            params.write_consistency_factor or 1, replication_factor
        ),
        on_disk_payload=params.on_disk_payload,
        hnsw_config=_as_diff(template.config.hnsw_config, models.HnswConfigDiff),
        optimizers_config=_as_diff(
            template.config.optimizer_config, models.OptimizersConfigDiff
        ),
        quantization_config=template.config.quantization_config,
        strict_mode_config=_as_diff(
            template.config.strict_mode_config, models.StrictModeConfig
        ),
    )
    create_missing_payload_indexes(client, template_name, collection_name)


def create_missing_payload_indexes(
    client: QdrantClient, template_name: str, collection_name: str
) -> list[str]:
    """Create each payload index the template has and the collection lacks.

    A collection's indexes are created after the collection, so a setup that
    stopped in between leaves one that strict mode refuses to filter on.

    :param client: a client whose key may create payload indexes
    :param template_name: the collection whose indexes are copied
    :param collection_name: the collection to index
    :returns: the keys indexed, sorted
    :rtype: list[str]
    """
    template = client.get_collection(template_name).payload_schema
    indexed = client.get_collection(collection_name).payload_schema
    missing = sorted(template.keys() - indexed.keys())
    for field_name in missing:
        index = template[field_name]
        client.create_payload_index(
            collection_name,
            field_name,
            field_schema=index.params or index.data_type,
            wait=True,
        )
    return missing
