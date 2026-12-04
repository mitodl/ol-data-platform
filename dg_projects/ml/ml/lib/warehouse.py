"""Reads of the warehouse tables the ml assets consume and write."""

import os
from collections.abc import Mapping, Sequence
from functools import reduce
from typing import Any

import polars as pl
from dagster import Failure
from ml.lib.iceberg_helpers import PruneResult, delete_absent_keys, table_exists
from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.failures import permanent_failure
from ol_orchestrate.lib.glue_helper import (
    FIXTURE_DIR_VARIABLE,
    LOCAL_LAKE_VARIABLE,
    get_dbt_model_as_dataframe,
    load_dbt_model_table,
)
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In
from pyiceberg.io.pyarrow import ArrowScan
from pyiceberg.table import Table


def warehouse_database(layer: str) -> str:
    """Return the Glue database the ml assets read and write for a layer.

    In dev, this is the production catalog under a personal schema suffix.

    :param layer: e.g. intermediate or dimensional
    :returns: the Glue database name
    :rtype: str
    """
    if DAGSTER_ENV == "dev":
        # docker-compose passes the variable through empty when it is unset,
        # which would name the shared ol_warehouse_production__<layer> database.
        suffix = os.environ.get("DBT_SCHEMA_SUFFIX")
        if not suffix:
            msg = "DBT_SCHEMA_SUFFIX is not set; set it to your dev schema suffix"
            raise ValueError(msg)
        return f"ol_warehouse_production_{suffix}_{layer}"
    return f"ol_warehouse_{DAGSTER_ENV}_{layer}"


def _dev_redirects() -> list[str]:
    return [
        variable
        for variable in (FIXTURE_DIR_VARIABLE, LOCAL_LAKE_VARIABLE)
        if DAGSTER_ENV == "dev" and os.environ.get(variable)
    ]


def _refuse_dev_redirects() -> None:
    # These redirect the read to fixtures or the local lake, while the assets that
    # use this always write to Glue. Each reads its own earlier output to know what
    # is stored, so a redirected read finds nothing and pays for the whole corpus
    # again.
    redirects = _dev_redirects()
    if redirects:
        msg = (
            f"Unset {' and '.join(redirects)}: these assets write to Glue and must "
            "read what they stored from there."
        )
        raise permanent_failure(msg)


def read_table(layer: str, table: str) -> pl.LazyFrame | None:
    """Scan a warehouse table, or return None when it does not exist yet.

    :param layer: the warehouse layer, e.g. intermediate
    :param table: the table name
    :returns: the table, lazily
    :rtype: pl.LazyFrame | None
    :raises PermanentFailure: when a dev read redirect is set
    """
    _refuse_dev_redirects()
    try:
        return get_dbt_model_as_dataframe(
            database_name=warehouse_database(layer), table_name=table
        )
    except NoSuchTableError:
        return None


def table_updated_at(layer: str, table: str) -> int:
    """Return when a warehouse table's Iceberg metadata was last written.

    dbt-trino builds a table model under a temporary name and renames it into
    place, so for a model this is when it was last built, or later if
    maintenance has rewritten it since.

    :param layer: the warehouse layer
    :param table: the table name
    :returns: milliseconds since the epoch
    :rtype: int
    """
    _refuse_dev_redirects()
    table_metadata = load_dbt_model_table(warehouse_database(layer), table).metadata
    return table_metadata.last_updated_ms


def require_table(layer: str, table: str) -> pl.LazyFrame:
    """Scan an upstream table this asset cannot run without.

    :raises Failure: when the table has not been built yet
    """
    rows = read_table(layer, table)
    if rows is None:
        msg = f"{warehouse_database(layer)}.{table} has not been built yet"
        raise Failure(msg)
    return rows


def load_matching_rows(
    database_name: str,
    table_name: str,
    columns: Sequence[str],
    equals: Mapping[str, str],
) -> pl.DataFrame:
    """Read the rows of an Iceberg table whose columns equal the given values.

    :param database_name: the Glue database
    :param table_name: the table
    :param columns: the columns to read
    :param equals: column values every returned row has, at least one
    :returns: the rows, with ``columns`` in the order given
    :rtype: pl.DataFrame
    :raises ValueError: when ``equals`` is empty
    """
    if not equals:
        msg = f"reading {database_name}.{table_name} needs at least one column value"
        raise ValueError(msg)
    scan = load_dbt_model_table(database_name, table_name).scan(
        row_filter=reduce(
            And, (EqualTo(column, value) for column, value in equals.items())
        ),
        selected_fields=tuple(columns),
    )
    # The scan returns the selected columns in the table's order.
    return pl.DataFrame(scan.to_arrow_batch_reader().read_all()).select(columns)


def load_rows_by_key(  # noqa: PLR0913
    database_name: str,
    table_name: str,
    columns: Sequence[str],
    key_column: str,
    keys: Sequence[str],
    *,
    equals: Mapping[str, str | int] | None = None,
) -> pl.DataFrame:
    """Read the rows of an Iceberg table whose key is one of the given keys.

    pyiceberg reads every data file of a scan at the same time and filters each
    file only after reading it. When the keys are spread across every file, as
    feedback_conversation_pk is, that holds most of the table in memory: reading
    the rated conversations' vectors of feedback_embeddings that way ran the
    sentiment assets out of memory. This reads the files one at a time, so memory
    holds one file and the rows kept so far.

    In dev with a fixture or local lake redirect set, it filters that table instead.

    :param database_name: the Glue database
    :param table_name: the table
    :param columns: the columns to read
    :param key_column: the column to match
    :param keys: the keys to keep
    :param equals: column values every returned row also has
    :returns: the matching rows, with ``columns`` in the order given
    :rtype: pl.DataFrame
    """
    if _dev_redirects():
        return (
            get_dbt_model_as_dataframe(
                database_name=database_name, table_name=table_name
            )
            .filter(
                pl.col(key_column).is_in(list(keys)),
                *(pl.col(column) == value for column, value in (equals or {}).items()),
            )
            .select(columns)
            .collect()
        )
    table = load_dbt_model_table(database_name, table_name)
    return scan_rows_by_key(table, columns, key_column, keys, equals=equals)


def stored_checkpoint_rows(  # noqa: PLR0913
    catalog: Catalog,
    table_identifier: str,
    columns: Sequence[str],
    pks: Sequence[str],
    *,
    present: str,
    equals: Mapping[str, str | int] | None = None,
) -> dict[str, dict[str, Any]]:
    """Return each pk's stored checkpoint row that has ``present`` set, by pk.

    For a checkpoint asset that rewrites a stored row in place, e.g. to record a
    failure beside an earlier summary or vector. Reads a file at a time
    (scan_rows_by_key). A table from before a column was added lacks it, and
    the caller's row keeps it null.

    :param catalog: the catalog holding the table
    :param table_identifier: "database.table"
    :param columns: the checkpoint's columns, in its order
    :param pks: the feedback_conversation_pk values to read
    :param present: a column the returned rows must have non-null
    :param equals: column values every returned row also has
    :returns: the rows, by feedback_conversation_pk; empty when the table does
        not exist yet
    :rtype: dict[str, dict[str, Any]]
    """
    if not pks or not table_exists(catalog, table_identifier):
        return {}
    table = catalog.load_table(table_identifier)
    stored_columns = {field.name for field in table.schema().fields}
    rows = scan_rows_by_key(
        table,
        [column for column in columns if column in stored_columns],
        "feedback_conversation_pk",
        pks,
        equals=equals,
    ).filter(pl.col(present).is_not_null())
    return {row["feedback_conversation_pk"]: row for row in rows.to_dicts()}


def scan_rows_by_key(
    table: Table,
    columns: Sequence[str],
    key_column: str,
    keys: Sequence[str],
    *,
    equals: Mapping[str, str | int] | None = None,
) -> pl.DataFrame:
    """Read an Iceberg table's rows whose key is one of the given keys, a file at a
    time, as load_rows_by_key does for a dbt model.

    :param table: the table
    :param columns: the columns to read
    :param key_column: the column to match
    :param keys: the keys to keep
    :param equals: column values every returned row also has
    :returns: the matching rows, with ``columns`` in the order given
    :rtype: pl.DataFrame
    """
    row_filter = reduce(
        And,
        (EqualTo(column, value) for column, value in (equals or {}).items()),
        In(key_column, set(keys)),
    )
    scan = table.scan(row_filter=row_filter, selected_fields=tuple(columns))
    reader = ArrowScan(table.metadata, table.io, scan.projection(), row_filter)
    frames = [
        pl.DataFrame(reader.to_table([task])).select(columns)
        for task in scan.plan_files()
    ]
    if not frames:
        return pl.DataFrame(reader.to_table([])).select(columns)
    return pl.concat(frames)


def read_rows(
    layer: str, table: str, columns: Sequence[str], **equals: str
) -> pl.DataFrame | None:
    """Read a table's rows whose columns equal the given values, if it exists.

    Every equality goes into the Iceberg scan, which keeps only the matching
    rows and prunes the files of other partitions. polars does not do that for a
    filter on :func:`read_table`'s scan: of ``etl_source == "mitxonline" &
    run_readable_id == <run>`` it handed pyiceberg only the ``etl_source`` term,
    so the scan returned all 2.6M mitxonline rows of
    integrations__learn__content_files with their text, and reading one course
    run (2,279 rows) took 18.7 GB.

    :param layer: the warehouse layer
    :param table: the table name
    :param columns: the columns to read
    :param equals: column values every returned row has, at least one
    :returns: the rows, or None when the table does not exist yet
    :rtype: pl.DataFrame | None
    :raises PermanentFailure: when a dev read redirect is set
    """
    _refuse_dev_redirects()
    try:
        return load_matching_rows(warehouse_database(layer), table, columns, equals)
    except NoSuchTableError:
        return None


def read_rows_by_key(
    layer: str,
    table: str,
    columns: Sequence[str],
    key_column: str,
    keys: Sequence[str],
    **equals: str,
) -> pl.DataFrame | None:
    """Read a table's rows whose key is one of the given keys, if it exists.

    The key and the equalities go into the Iceberg scan, as for :func:`read_rows`,
    so a key that is a partition column prunes the other partitions' files.

    :param layer: the warehouse layer
    :param table: the table name
    :param columns: the columns to read
    :param key_column: the column to match
    :param keys: the keys to keep
    :param equals: column values every returned row also has
    :returns: the rows, or None when the table does not exist yet
    :rtype: pl.DataFrame | None
    :raises PermanentFailure: when a dev read redirect is set
    """
    _refuse_dev_redirects()
    try:
        return load_rows_by_key(
            warehouse_database(layer), table, columns, key_column, keys, equals=equals
        )
    except NoSuchTableError:
        return None


def require_rows(
    layer: str, table: str, columns: Sequence[str], **equals: str
) -> pl.DataFrame:
    """Read the rows of an upstream table this asset cannot run without.

    :param layer: the warehouse layer
    :param table: the table name
    :param columns: the columns to read
    :param equals: column values every returned row has, at least one
    :rtype: pl.DataFrame
    :raises Failure: when the table has not been built yet
    """
    rows = read_rows(layer, table, columns, **equals)
    if rows is None:
        msg = f"{warehouse_database(layer)}.{table} has not been built yet"
        raise Failure(msg)
    return rows


CONVERSATION_KEY = "feedback_conversation_pk"
TURN_PKS = "turn_pks"


def with_turn_pks(frame: pl.DataFrame) -> pl.DataFrame:
    """Add a null turn_pks to a stored frame from before the column existed.

    :param frame: rows read from feedback_summaries or feedback_embeddings.
    :returns: frame with turn_pks.
    :rtype: pl.DataFrame
    """
    if TURN_PKS in frame.columns:
        return frame
    return frame.with_columns(pl.lit(None, dtype=pl.String).alias(TURN_PKS))


def conversations_that_lost_turns(
    stored: pl.DataFrame, upstream: pl.DataFrame
) -> pl.DataFrame:
    """Return the conversations still upstream whose stored row has a turn they lost.

    A row with turn_pks is checked turn by turn, so a retired learner's removed
    reply is caught even when a new reply keeps turn_count the same. A row stored
    before turn_pks existed has it null and is checked by turn_count alone, which
    misses that case until the row is rebuilt.

    :param stored: feedback_conversation_pk, turn_count and turn_pks, any number
        of rows per conversation.
    :param upstream: int__feedback__conversation's feedback_conversation_pk,
        turn_count and turn_pks.
    :returns: one feedback_conversation_pk column, one row per conversation.
    :rtype: pl.DataFrame
    """
    on_upstream = stored.join(
        upstream.select(
            CONVERSATION_KEY,
            pl.col("turn_count").alias("_upstream_turn_count"),
            pl.col(TURN_PKS).alias("_upstream_turn_pks"),
        ),
        on=CONVERSATION_KEY,
    )
    by_count = on_upstream.filter(
        pl.col(TURN_PKS).is_null()
        & (pl.col("_upstream_turn_count") < pl.col("turn_count"))
    )
    tracked = on_upstream.filter(pl.col(TURN_PKS).is_not_null())

    def turns(column: str) -> pl.DataFrame:
        return (
            tracked.select(
                CONVERSATION_KEY, pl.col(column).str.split(",").alias("_turn")
            )
            .explode("_turn")
            .unique()
        )

    by_turns = turns(TURN_PKS).join(
        turns("_upstream_turn_pks"), on=[CONVERSATION_KEY, "_turn"], how="anti"
    )
    return pl.concat(
        [by_count.select(CONVERSATION_KEY), by_turns.select(CONVERSATION_KEY)]
    ).unique()


def delete_conversations_gone_upstream(
    catalog: Catalog, table: str, *, unbounded: bool = False
) -> PruneResult:
    """Delete a conversation-keyed table's rows for conversations a learner left.

    int__feedback__conversation drops a retired learner's conversations, and drops
    their turns from conversations others replied to. The assets keyed on it only
    add or redo rows, and skip a conversation their filters no longer select (e.g.
    one now under its source's minimum length), so without this the summary or
    vector built from that learner's text stays. A conversation that lost a turn
    the row was built from (conversations_that_lost_turns) is deleted too; one
    still in scope is rebuilt this run.

    :param catalog: the Iceberg catalog.
    :param table: an intermediate table with feedback_conversation_pk, source_slug,
        turn_count and, once written since turn_pks existed, turn_pks.
    :param unbounded: delete past delete_absent_keys' per-source bound.
    :returns: what was deleted and held back; nothing when either table is missing,
        or in dev with a fixture or local lake redirect, which Glue is not checked
        against.
    :rtype: PruneResult
    """
    if _dev_redirects():
        return PruneResult(deleted=0)
    stored = read_table("intermediate", table)
    upstream = read_table("intermediate", "int__feedback__conversation")
    if stored is None or upstream is None:
        return PruneResult(deleted=0)
    columns = [CONVERSATION_KEY, "source_slug", "turn_count"]
    stored_columns = stored.collect_schema().names()
    stored_df = with_turn_pks(
        stored.select(
            *columns, *([TURN_PKS] if TURN_PKS in stored_columns else [])
        ).collect()
    )
    upstream_df = upstream.select(*columns, TURN_PKS).collect()
    return delete_absent_keys(
        catalog,
        f"{warehouse_database('intermediate')}.{table}",
        stored_df,
        upstream_df,
        [CONVERSATION_KEY],
        scope_col="source_slug",
        stale_keys=conversations_that_lost_turns(stored_df, upstream_df),
        unbounded=unbounded,
    )
