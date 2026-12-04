"""Tests for ml.lib.iceberg_helpers, against a real SQLite-backed Iceberg catalog."""

import polars as pl
import pytest
from ml.lib import iceberg_helpers
from ml.lib.iceberg_helpers import PruneResult, delete_absent_keys, upsert_chunk
from pyiceberg.catalog.sql import SqlCatalog

TABLE = "some_db.checkpoints"
OLD_SCHEMA = {"pk": pl.String, "model": pl.String, "value": pl.String}
SCHEMA = {**OLD_SCHEMA, "key": pl.String}


def _chunk(*rows: tuple[str, str, str]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {"pk": pk, "model": "m", "value": value, "key": key}
            for pk, value, key in rows
        ],
        schema=SCHEMA,
    )


def _stored(catalog: SqlCatalog) -> list[dict[str, object]]:
    return catalog.load_table(TABLE).scan().to_polars().sort("pk").to_dicts()


def _table_without_key(catalog: SqlCatalog) -> None:
    """Create a table from before the key column existed, holding pks a and b."""
    existing = pl.DataFrame(
        [{"pk": pk, "model": "m", "value": "old"} for pk in ("a", "b")],
        schema=OLD_SCHEMA,
    )
    catalog.create_table(TABLE, schema=existing.to_arrow().schema).append(
        existing.to_arrow()
    )


def test_upsert_chunk_creates_the_table_on_the_first_write(
    iceberg_catalog: SqlCatalog,
) -> None:
    upsert_chunk(iceberg_catalog, TABLE, _chunk(("a", "new", "k")), ["pk"])

    assert _stored(iceberg_catalog) == [
        {"pk": "a", "model": "m", "value": "new", "key": "k"}
    ]


def test_upsert_chunk_skips_an_empty_chunk_without_creating_the_table(
    iceberg_catalog: SqlCatalog,
) -> None:
    upsert_chunk(iceberg_catalog, TABLE, _chunk(), ["pk"])

    assert not iceberg_catalog.table_exists(TABLE)


def test_upsert_chunk_replaces_stored_rows_after_adding_a_column(
    iceberg_catalog: SqlCatalog,
) -> None:
    """Adding a column commits a schema with no snapshot. Table.upsert then read
    the stored rows at the old snapshot's schema and failed on every chunk that
    held a stored key.
    """
    _table_without_key(iceberg_catalog)

    upsert_chunk(iceberg_catalog, TABLE, _chunk(("a", "new", "k-a")), ["pk"])
    upsert_chunk(
        iceberg_catalog, TABLE, _chunk(("b", "new", "k-b"), ("c", "new", "k-c")), ["pk"]
    )

    assert _stored(iceberg_catalog) == [
        {"pk": "a", "model": "m", "value": "new", "key": "k-a"},
        {"pk": "b", "model": "m", "value": "new", "key": "k-b"},
        {"pk": "c", "model": "m", "value": "new", "key": "k-c"},
    ]


def test_upsert_chunk_returns_the_chunk_in_the_tables_column_order(
    iceberg_catalog: SqlCatalog,
) -> None:
    _table_without_key(iceberg_catalog)
    chunk = _chunk(("a", "new", "k")).select("key", "value", "model", "pk")

    written = upsert_chunk(iceberg_catalog, TABLE, chunk, ["pk"])

    assert written.columns == ["pk", "model", "value", "key"]
    assert iceberg_catalog.load_table(TABLE).schema().column_names == written.columns


def test_upsert_chunk_replaces_only_rows_matching_every_join_column(
    iceberg_catalog: SqlCatalog,
) -> None:
    upsert_chunk(iceberg_catalog, TABLE, _chunk(("a", "one", "k1")), ["pk", "model"])
    other_model = _chunk(("a", "two", "k2")).with_columns(pl.lit("n").alias("model"))

    upsert_chunk(iceberg_catalog, TABLE, other_model, ["pk", "model"])
    upsert_chunk(iceberg_catalog, TABLE, _chunk(("a", "three", "k3")), ["pk", "model"])

    stored = sorted(_stored(iceberg_catalog), key=lambda row: str(row["model"]))
    assert [(row["model"], row["value"]) for row in stored] == [
        ("m", "three"),
        ("n", "two"),
    ]


def test_upsert_chunk_refuses_duplicate_keys_before_writing(
    iceberg_catalog: SqlCatalog,
) -> None:
    _table_without_key(iceberg_catalog)
    with pytest.raises(ValueError, match="duplicate rows"):
        upsert_chunk(
            iceberg_catalog, TABLE, _chunk(("a", "one", "k"), ("a", "two", "k")), ["pk"]
        )
    assert [row["value"] for row in _stored(iceberg_catalog)] == ["old", "old"]


PRUNE_TABLE = "some_db.redacted"
PRUNE_KEYS = ["source_slug", "source_record_ref"]


def _prune_table(catalog: SqlCatalog, rows: list[tuple[str, str]]) -> pl.DataFrame:
    stored = pl.DataFrame(rows, schema=PRUNE_KEYS, orient="row").with_columns(
        pl.lit("redacted").alias("text_redacted")
    )
    catalog.create_table(PRUNE_TABLE, schema=stored.to_arrow().schema).append(
        stored.to_arrow()
    )
    return stored


def _keys(*rows: tuple[str, str]) -> pl.DataFrame:
    return pl.DataFrame(
        list(rows), schema=dict.fromkeys(PRUNE_KEYS, pl.String), orient="row"
    )


def _stored_keys(catalog: SqlCatalog) -> list[tuple[str, str]]:
    stored = catalog.load_table(PRUNE_TABLE).scan().to_polars()
    return sorted(stored.select(PRUNE_KEYS).iter_rows())


def test_delete_absent_keys_deletes_keys_gone_from_a_live_scope_only(
    iceberg_catalog: SqlCatalog,
) -> None:
    """Forum lost one post; zendesk has no rows upstream at all (a failed load),
    so its stored rows stay.
    """
    stored = _prune_table(
        iceberg_catalog, [("forum", "1"), ("forum", "2"), ("zendesk", "9")]
    )

    result = delete_absent_keys(
        iceberg_catalog,
        PRUNE_TABLE,
        stored,
        _keys(("forum", "1"), ("forum", "3")),
        PRUNE_KEYS,
        scope_col="source_slug",
    )

    assert result == PruneResult(deleted=1)
    assert _stored_keys(iceberg_catalog) == [("forum", "1"), ("zendesk", "9")]


def test_delete_absent_keys_holds_back_a_scope_over_the_bound(
    iceberg_catalog: SqlCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Forum loses 2 of 4 keys against a bound of 1 and keeps them all; zendesk
    loses 1 of 2, within the bound, and prunes it.
    """
    monkeypatch.setattr(iceberg_helpers, "PRUNE_MIN_ROWS", 1)
    monkeypatch.setattr(iceberg_helpers, "PRUNE_MAX_FRACTION", 0.25)
    stored = _prune_table(
        iceberg_catalog,
        [("forum", str(ref)) for ref in range(4)]
        + [("zendesk", "1"), ("zendesk", "2")],
    )

    result = delete_absent_keys(
        iceberg_catalog,
        PRUNE_TABLE,
        stored,
        _keys(("forum", "0"), ("forum", "1"), ("zendesk", "1")),
        PRUNE_KEYS,
        scope_col="source_slug",
    )

    assert result == PruneResult(deleted=1, held_back={"forum": 2})
    assert _stored_keys(iceberg_catalog) == [
        *[("forum", str(ref)) for ref in range(4)],
        ("zendesk", "1"),
    ]


def test_delete_absent_keys_without_a_scope_keeps_a_table_with_no_upstream(
    iceberg_catalog: SqlCatalog,
) -> None:
    """With the default bound, an empty upstream deletes nothing from a small table;
    one missing key of two then does.
    """
    stored = _prune_table(iceberg_catalog, [("forum", "1"), ("forum", "2")])

    empty = delete_absent_keys(
        iceberg_catalog, PRUNE_TABLE, stored, _keys(), ["source_record_ref"]
    )
    pruned = delete_absent_keys(
        iceberg_catalog,
        PRUNE_TABLE,
        stored,
        _keys(("forum", "1")),
        ["source_record_ref"],
    )

    assert empty == PruneResult(deleted=0)
    assert pruned == PruneResult(deleted=1)
    assert _stored_keys(iceberg_catalog) == [("forum", "1")]


def test_delete_absent_keys_unbounded_deletes_a_held_back_scope(
    iceberg_catalog: SqlCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(iceberg_helpers, "PRUNE_MIN_ROWS", 1)
    monkeypatch.setattr(iceberg_helpers, "PRUNE_MAX_FRACTION", 0)
    stored = _prune_table(
        iceberg_catalog, [("forum", "1"), ("forum", "2"), ("forum", "3")]
    )
    upstream = _keys(("forum", "1"))

    held = delete_absent_keys(
        iceberg_catalog, PRUNE_TABLE, stored, upstream, PRUNE_KEYS, "source_slug"
    )
    pruned = delete_absent_keys(
        iceberg_catalog,
        PRUNE_TABLE,
        stored,
        upstream,
        PRUNE_KEYS,
        "source_slug",
        unbounded=True,
    )

    assert held == PruneResult(deleted=0, held_back={"forum": 2})
    assert pruned == PruneResult(deleted=2)
    assert _stored_keys(iceberg_catalog) == [("forum", "1")]


def test_delete_absent_keys_deletes_more_than_one_batch_by_a_scope_outside_the_key(
    iceberg_catalog: SqlCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The scope column need not be a key column: summaries are keyed on the
    conversation alone and bounded per source.
    """
    monkeypatch.setattr(iceberg_helpers, "PRUNE_DELETE_BATCH_SIZE", 2)
    stored = _prune_table(iceberg_catalog, [("forum", str(ref)) for ref in range(6)])

    result = delete_absent_keys(
        iceberg_catalog,
        PRUNE_TABLE,
        stored,
        _keys(("forum", "0")),
        ["source_record_ref"],
        scope_col="source_slug",
    )

    assert result == PruneResult(deleted=5)
    assert _stored_keys(iceberg_catalog) == [("forum", "0")]
