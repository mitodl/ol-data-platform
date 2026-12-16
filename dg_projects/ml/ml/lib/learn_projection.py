"""Which points a projection of the embedding tables into Qdrant writes and deletes.

A projection upserts a point for each chunk with a current vector, and deletes
the points it projected last time whose ids the chunks no longer have. It records
the ids it projected in its own table, so the delete is read from that record and
not from the chunk rows: a change to Learn's point key keeps a chunk's
``doc_key`` and moves its ``point_id``, and a moved source path drops a
``doc_key`` whose ``point_id`` can still be wanted
(``docs/design/embedding_substrate_and_search_engine.md``, section 2).

A vector is current when the text it was embedded from is the chunk's: its
``input_checksum`` is the chunk's ``chunk_checksum`` (strategies with a context
template are refused, as for the vector assets). A chunk without one, because its
embedding failed or the vector asset has not run since the chunk changed, keeps
the point projected for it before, if any, rather than lose it or get a vector of
other text.
"""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import polars as pl
from ol_orchestrate.lib.embeddings.pipeline import ChunkRow
from ol_orchestrate.lib.embeddings.qdrant import point_vector
from ol_orchestrate.lib.embeddings.strategy import QdrantTarget
from qdrant_client import models

# Rows turned into Python objects at a time when points are built. A 3,072-float
# vector is about 100 KB as a Python list, so a whole run's would not fit.
POINT_BUILD_BATCH_SIZE = 1000

PROJECTED_POINTS_SCHEMA = pl.Schema(
    {
        "strategy_id": pl.String(),
        "point_id": pl.String(),
        "projected_at": pl.Datetime("us", "UTC"),
    }
)
# The chunk columns a point is built from: a ChunkRow's, and the point id.
POINT_CHUNK_COLUMNS = (*ChunkRow.model_fields, "point_id")


@dataclass(frozen=True)
class ProjectionPlan:
    """What one strategy's projection of a set of chunks writes.

    :param upsert: ``POINT_CHUNK_COLUMNS`` and ``vector`` of the chunks to write,
        one per point id
    :param delete_ids: ids projected last time that no chunk has now
    :param kept_ids: ids projected last time that stay as they are: chunks
        without a current vector, or every id of a retained run with no chunks
    :param duplicated_ids: point ids more than one chunk has; the first chunk by
        ``doc_key`` and ``chunk_number`` is written
    """

    upsert: pl.DataFrame
    delete_ids: list[str]
    kept_ids: list[str]
    duplicated_ids: list[str]

    @property
    def projected_ids(self) -> list[str]:
        """The ids the collection holds for these chunks once the plan is applied.

        :rtype: list[str]
        """
        return sorted({*self.upsert["point_id"].to_list(), *self.kept_ids})


def plan_projection(
    strategy_id: str,
    chunks: pl.DataFrame,
    vectors: pl.DataFrame,
    previous_ids: set[str],
    *,
    retain_when_empty: bool,
) -> ProjectionPlan:
    """Plan a strategy's upserts and deletes for a set of chunks.

    :param strategy_id: the strategy
    :param chunks: the chunk rows of the strategy's chunker
    :param vectors: vector rows, of any strategy
    :param previous_ids: the ids the strategy projected for these chunks last time
    :param retain_when_empty: keep every previous id when there are no chunks,
        as Learn keeps the points of an unpublished run of a retained source
    :rtype: ProjectionPlan
    """
    if chunks.is_empty() and retain_when_empty:
        return ProjectionPlan(
            upsert=pl.DataFrame(
                schema={
                    **chunks.select(POINT_CHUNK_COLUMNS).schema,
                    "vector": pl.List(pl.Float32()),
                }
            ),
            delete_ids=[],
            kept_ids=sorted(previous_ids),
            duplicated_ids=[],
        )
    ordered = chunks.select(POINT_CHUNK_COLUMNS).sort("doc_key", "chunk_number")
    duplicated = sorted(
        ordered.filter(pl.col("point_id").is_duplicated())["point_id"].unique()
    )
    ordered = ordered.unique("point_id", keep="first", maintain_order=True)
    current = (
        ordered.join(
            vectors.filter(pl.col("strategy_id") == strategy_id).select(
                "chunk_key", "input_checksum", "vector"
            ),
            on="chunk_key",
            how="inner",
        )
        .filter(pl.col("input_checksum") == pl.col("chunk_checksum"))
        .select(*POINT_CHUNK_COLUMNS, "vector")
    )
    wanted = set(ordered["point_id"].to_list())
    written = set(current["point_id"].to_list())
    return ProjectionPlan(
        upsert=current,
        delete_ids=sorted(previous_ids - wanted),
        kept_ids=sorted(previous_ids & (wanted - written)),
        duplicated_ids=duplicated,
    )


def plan_points(
    target: QdrantTarget,
    upsert: pl.DataFrame,
    payload: Callable[[ChunkRow], dict[str, Any]],
) -> Iterator[models.PointStruct]:
    """Build the points of a plan's upserts, a batch of rows at a time.

    The point id is the chunk row's ``point_id``, which the chunk asset computed
    with the consumer's key, so it is the id the record and the deletes use.

    :param target: the strategy's Qdrant target
    :param upsert: :attr:`ProjectionPlan.upsert`
    :param payload: the payload of a chunk
    :rtype: Iterator[models.PointStruct]
    """
    for frame in upsert.iter_slices(POINT_BUILD_BATCH_SIZE):
        for row in frame.iter_rows(named=True):
            chunk = ChunkRow.model_validate(
                {name: row[name] for name in ChunkRow.model_fields}
            )
            yield models.PointStruct(
                id=row["point_id"],
                payload=payload(chunk),
                vector=point_vector(target, row["vector"], chunk.chunk_text),
            )
