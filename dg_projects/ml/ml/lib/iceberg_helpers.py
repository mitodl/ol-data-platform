"""Small shared helpers for the feedback assets' Iceberg tables."""

import logging
import warnings
from dataclasses import dataclass, field

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, BooleanExpression, EqualTo, In, Or
from pyiceberg.table.upsert_util import create_match_filter

# A scope may lose this many keys in one run, or this fraction of what is stored for
# it, whichever is larger. More than that looks like a partial upstream build, whose
# missing rows would cost hours of redaction or LLM calls to put back.
PRUNE_MIN_ROWS = 1_000
PRUNE_MAX_FRACTION = 0.05
PRUNE_DELETE_BATCH_SIZE = 10_000
_ALL_KEYS = "*"


@dataclass(frozen=True)
class PruneResult:
    """What delete_absent_keys removed, and what it held back per scope."""

    deleted: int
    held_back: dict[str, int] = field(default_factory=dict)


def log_pruned(log: logging.Logger, table: str, pruned: PruneResult) -> None:
    """Log what delete_absent_keys deleted from a table, and warn on what it kept."""
    log.info("Deleted %d keys no longer upstream from %s", pruned.deleted, table)
    if pruned.held_back:
        log.warning(
            "Kept the rows no longer upstream in %s for %s (keys per scope): more "
            "than %d, or %.0f%% of a scope's rows, missing at once looks like a "
            "partial upstream build. Once upstream is complete, rerun with "
            "prune_unbounded: true to delete them.",
            table,
            pruned.held_back,
            PRUNE_MIN_ROWS,
            PRUNE_MAX_FRACTION * 100,
        )


def delete_absent_keys(  # noqa: PLR0913
    catalog: Catalog,
    table_identifier: str,
    stored_keys: pl.DataFrame,
    upstream_keys: pl.DataFrame,
    key_cols: list[str],
    scope_col: str | None = None,
    *,
    stale_keys: pl.DataFrame | None = None,
    unbounded: bool = False,
) -> PruneResult:
    """Delete the stored rows whose key is no longer upstream.

    A learner's retirement removes their rows from the dbt models these tables are
    built from, and the incremental filters only ever add or redo rows, so without
    this their text stays here.

    A scope with no rows upstream is left alone (a failed load of one source must
    not empty it), and each scope's deletions are bounded on their own. A scope over
    the bound keeps all its rows and is reported in held_back. Without scope_col the
    whole table is one scope, so an empty upstream deletes nothing.

    :param catalog: the Iceberg catalog.
    :param table_identifier: "database.table".
    :param stored_keys: the table's key columns and scope_col, any number of rows
        per key.
    :param upstream_keys: the keys the table should hold at most, with scope_col.
    :param key_cols: the columns that identify a row upstream, the most selective
        last.
    :param scope_col: a column to bound deletions by, e.g. source_slug.
    :param stale_keys: keys still upstream whose stored rows are out of date, with
        key_cols. They are deleted and bounded like absent keys, but still count
        toward their scope having rows upstream.
    :param unbounded: delete every absent key of a scope with rows upstream, for a
        rerun after a held-back scope's upstream was checked complete.
    :returns: the number of keys deleted and the scopes held back.
    :rtype: PruneResult
    """

    def with_scope(keys: pl.DataFrame) -> pl.DataFrame:
        scope = pl.lit(_ALL_KEYS) if scope_col is None else pl.col(scope_col)
        return keys.select(*key_cols, scope.cast(pl.String).alias("_scope")).unique()

    stored = with_scope(stored_keys)
    upstream = with_scope(upstream_keys)
    absent = stored.join(upstream.select(key_cols), on=key_cols, how="anti")
    if stale_keys is not None:
        stale = stored.join(stale_keys.select(key_cols), on=key_cols, how="semi")
        absent = pl.concat([absent, stale]).unique()
    absent = absent.filter(
        pl.col("_scope").is_in(upstream["_scope"].unique().to_list())
    )

    stored_counts = dict(stored.group_by("_scope").len().iter_rows())
    held_back = (
        {}
        if unbounded
        else {
            scope: absent_count
            for scope, absent_count in absent.group_by("_scope").len().iter_rows()
            if absent_count
            > max(PRUNE_MIN_ROWS, PRUNE_MAX_FRACTION * stored_counts[scope])
        }
    )
    to_delete = absent.filter(~pl.col("_scope").is_in(list(held_back))).select(key_cols)
    if to_delete.height:
        table = catalog.load_table(table_identifier)
        for start in range(0, to_delete.height, PRUNE_DELETE_BATCH_SIZE):
            batch = to_delete.slice(start, PRUNE_DELETE_BATCH_SIZE)
            table.delete(key_filter(batch, key_cols))
    return PruneResult(deleted=to_delete.height, held_back=held_back)


def key_filter(keys: pl.DataFrame, key_cols: list[str]) -> BooleanExpression:
    """Match the rows of keys, as one IN list per value of the leading key columns.

    Not pyiceberg's create_match_filter: it ORs one (slug AND ref) pair per row, and
    at 5,000 rows its scan ran for over 19 minutes. One IN list per group takes ~10s.

    :param keys: the key values to match, one row per key.
    :param key_cols: the key columns, the most selective last.
    :returns: the filter expression.
    :rtype: BooleanExpression
    """
    *group_cols, last_col = key_cols
    if not group_cols:
        return In(last_col, keys[last_col].to_list())
    parts: list[BooleanExpression] = []
    for row in keys.group_by(group_cols).agg(pl.col(last_col)).iter_rows():
        *group_values, values = row
        condition: BooleanExpression = In(last_col, values)
        for column, value in zip(group_cols, group_values, strict=True):
            condition = And(EqualTo(column, value), condition)
        parts.append(condition)
    return parts[0] if len(parts) == 1 else Or(*parts)


def table_exists(catalog: Catalog, table_identifier: str) -> bool:
    """Whether table_identifier (e.g. '<database>.<table>') exists in the catalog."""
    try:
        catalog.load_table(table_identifier)
    except NoSuchTableError:
        return False
    return True


def upsert_chunk(
    catalog: Catalog,
    table_identifier: str,
    chunk_df: pl.DataFrame,
    join_cols: list[str],
) -> pl.DataFrame:
    """Write one checkpoint chunk to a table, replacing the rows with its keys.

    A crash after this call keeps everything written so far, so the next run's
    incremental filter sees it as done, with no separate recovery step.

    The table is created if it does not exist yet: a brand-new deployment (or a
    dropped dev table) has none, and a chunk, not the io_manager's write of the
    asset's return, is the first write of a run. A column chunk_df has and the
    table lacks is added, null on existing rows.

    The rows are replaced with a delete of the chunk's keys and an append, in one
    transaction, rather than Table.upsert. Adding a column commits a new schema
    but no snapshot, and pyiceberg 0.12's upsert reads the stored rows it matches
    at the main branch's snapshot (DataScan.use_ref), whose projection is that
    snapshot's older schema. get_rows_to_update then casts the chunk to those
    rows' schema and raises, so every chunk holding a stored key would fail until
    an all-new chunk happened to write a snapshot. The delete rewrites files
    projected to the current schema, so it works across a column addition.

    :param catalog: the Iceberg catalog.
    :param table_identifier: "database.table".
    :param chunk_df: the rows, at most one per key.
    :param join_cols: the columns that identify a row.
    :returns: chunk_df in the table's column order, as written. The io_manager's
        upsert of an asset's return casts by position, so a returned frame must
        be in this order.
    :rtype: pl.DataFrame
    :raises ValueError: if two rows share a key. Table.upsert refused those before
        writing anything; a delete and append would store both.
    """
    if chunk_df.height == 0:
        return chunk_df
    if chunk_df.select(join_cols).is_duplicated().any():
        msg = f"Chunk for {table_identifier} has duplicate rows for key {join_cols}"
        raise ValueError(msg)
    table = catalog.create_table_if_not_exists(
        table_identifier, schema=chunk_df.to_arrow().schema
    )
    with table.update_schema() as update:
        update.union_by_name(chunk_df.to_arrow().schema)
    # union_by_name appends new columns at the table's end regardless of chunk_df's
    # order, and the write casts by position. table.schema().fields gives the
    # top-level field names only; column_names also lists nested ones.
    ordered_df = chunk_df.select([field.name for field in table.schema().fields])
    rows = ordered_df.to_arrow()
    with table.transaction() as transaction, warnings.catch_warnings():
        # A chunk of new keys deletes nothing, which pyiceberg warns about.
        warnings.filterwarnings(
            "ignore", message="Delete operation did not match any records"
        )
        transaction.delete(create_match_filter(rows, join_cols))
        transaction.append(rows)
    return ordered_df
