import polars as pl
import pyarrow as pa
import pytest
from dagster import Failure
from ml.lib import warehouse
from ol_orchestrate.lib.glue_helper import FIXTURE_DIR_VARIABLE
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.exceptions import NoSuchTableError

ROWS = pa.table(
    {
        "etl_source": ["mitxonline", "mitxonline", "xpro"],
        "run_readable_id": ["run-a", "run-b", "run-a"],
        "content": ["A of mitxonline.", "B of mitxonline.", "A of xpro."],
        "key": ["a", "b", "c"],
    }
)


@pytest.fixture
def catalog(tmp_path, monkeypatch) -> InMemoryCatalog:
    catalog = InMemoryCatalog("test", warehouse=f"file://{tmp_path}")
    catalog.create_namespace("ol_warehouse_production_test_integrations")
    catalog.create_table(
        "ol_warehouse_production_test_integrations.content_files", ROWS.schema
    ).append(ROWS)

    def load(database_name: str, table_name: str):
        return catalog.load_table(f"{database_name}.{table_name}")

    monkeypatch.setattr(warehouse, "load_dbt_model_table", load)
    return catalog


@pytest.mark.usefixtures("catalog")
def test_require_rows_reads_only_the_matching_rows_and_columns():
    rows = warehouse.require_rows(
        "integrations",
        "content_files",
        ["key", "content"],
        etl_source="mitxonline",
        run_readable_id="run-a",
    )

    assert rows.columns == ["key", "content"]
    assert rows.to_dicts() == [{"key": "a", "content": "A of mitxonline."}]


@pytest.mark.usefixtures("catalog")
def test_require_rows_without_a_column_value_refuses_to_read_the_table():
    with pytest.raises(ValueError, match="at least one column value"):
        warehouse.require_rows("integrations", "content_files", ["key"])


def test_a_missing_table_reads_as_none_and_fails_a_required_read(monkeypatch):
    def missing(_database_name: str, table_name: str):
        raise NoSuchTableError(table_name)

    monkeypatch.setattr(warehouse, "load_dbt_model_table", missing)

    assert (
        warehouse.read_rows("integrations", "content_files", ["key"], key="a") is None
    )
    with pytest.raises(Failure, match="has not been built yet"):
        warehouse.require_rows("integrations", "content_files", ["key"], key="a")


def test_load_rows_by_key_reads_the_matching_rows_one_file_at_a_time(
    catalog, monkeypatch
):
    catalog.load_table(
        "ol_warehouse_production_test_integrations.content_files"
    ).append(
        pa.table(
            {
                "etl_source": ["mitxonline", "xpro"],
                "run_readable_id": ["run-c", "run-c"],
                "content": ["D of mitxonline.", "E of xpro."],
                "key": ["d", "e"],
            }
        )
    )
    files_per_read = []
    to_table = warehouse.ArrowScan.to_table

    def recording_to_table(self, tasks):
        tasks = list(tasks)
        files_per_read.append(len(tasks))
        return to_table(self, tasks)

    monkeypatch.setattr(warehouse.ArrowScan, "to_table", recording_to_table)

    rows = warehouse.load_rows_by_key(
        "ol_warehouse_production_test_integrations",
        "content_files",
        ["content", "key"],
        "key",
        ["a", "c", "d", "e", "missing"],
        equals={"etl_source": "mitxonline"},
    )

    assert rows.columns == ["content", "key"]
    assert rows.sort("key").to_dicts() == [
        {"content": "A of mitxonline.", "key": "a"},
        {"content": "D of mitxonline.", "key": "d"},
    ]
    assert files_per_read == [1, 1]


@pytest.mark.usefixtures("catalog")
def test_load_rows_by_key_with_no_match_returns_the_columns_and_no_rows():
    rows = warehouse.load_rows_by_key(
        "ol_warehouse_production_test_integrations",
        "content_files",
        ["key", "content"],
        "key",
        ["missing"],
    )

    assert rows.columns == ["key", "content"]
    assert rows.is_empty()


def _conversation_catalog(tmp_path, monkeypatch, tables) -> InMemoryCatalog:
    """Build intermediate tables from {name: [(pk, source_slug, turn_count)]}.

    A row may add its turn_pks as a fourth item. A stored table whose rows don't
    has no turn_pks column, as before the column existed; upstream rows that don't
    get turn_count turns named "<pk>1", "<pk>2", ...
    """
    catalog = InMemoryCatalog("test", warehouse=f"file://{tmp_path}")
    catalog.create_namespace("ol_warehouse_production_test_intermediate")
    for name, conversations in tables.items():
        pks, slugs, turn_counts = (
            [row[index] for row in conversations] for index in range(3)
        )
        columns = {
            "feedback_conversation_pk": pks,
            "source_slug": slugs,
            "turn_count": pa.array(turn_counts, pa.int64()),
            "summary": ["s"] * len(pks),
        }
        if name == "int__feedback__conversation" or any(
            len(row) == 4 for row in conversations
        ):
            columns["turn_pks"] = [
                row[3]
                if len(row) == 4
                else ",".join(f"{row[0]}{turn}" for turn in range(1, row[2] + 1))
                for row in conversations
            ]
        rows = pa.table(columns)
        catalog.create_table(
            f"ol_warehouse_production_test_intermediate.{name}", rows.schema
        ).append(rows)

    def scan(database_name: str, table_name: str) -> pl.LazyFrame:
        identifier = f"{database_name}.{table_name}"
        return catalog.load_table(identifier).scan().to_polars().lazy()

    monkeypatch.setattr(warehouse, "get_dbt_model_as_dataframe", scan)
    return catalog


def _stored_pks(catalog: InMemoryCatalog) -> list[str]:
    table = catalog.load_table(
        "ol_warehouse_production_test_intermediate.feedback_summaries"
    )
    return sorted(table.scan().to_arrow()["feedback_conversation_pk"].to_pylist())


def test_delete_conversations_gone_upstream_deletes_missing_and_shrunk_conversations(
    tmp_path, monkeypatch
):
    """Conversation a is unchanged and d gained a reply; b is gone and c lost its
    opener, so the summaries of both carry text no longer upstream.
    """
    catalog = _conversation_catalog(
        tmp_path,
        monkeypatch,
        {
            "feedback_summaries": [
                ("a", "forum", 2),
                ("b", "forum", 1),
                ("c", "forum", 3),
                ("d", "forum", 1),
            ],
            "int__feedback__conversation": [
                ("a", "forum", 2),
                ("c", "forum", 2),
                ("d", "forum", 2),
            ],
        },
    )

    result = warehouse.delete_conversations_gone_upstream(catalog, "feedback_summaries")

    assert result.deleted == 2
    assert _stored_pks(catalog) == ["a", "d"]


def test_delete_conversations_gone_upstream_keeps_a_source_with_no_upstream(
    tmp_path, monkeypatch
):
    catalog = _conversation_catalog(
        tmp_path,
        monkeypatch,
        {
            "feedback_summaries": [("a", "forum", 1), ("z", "zendesk", 1)],
            "int__feedback__conversation": [("a", "forum", 1)],
        },
    )

    result = warehouse.delete_conversations_gone_upstream(catalog, "feedback_summaries")

    assert result.deleted == 0
    assert _stored_pks(catalog) == ["a", "z"]


def test_delete_conversations_gone_upstream_without_upstream_deletes_nothing(
    tmp_path, monkeypatch
):
    catalog = _conversation_catalog(
        tmp_path, monkeypatch, {"feedback_summaries": [("a", "forum", 1)]}
    )

    result = warehouse.delete_conversations_gone_upstream(catalog, "feedback_summaries")

    assert result.deleted == 0
    assert _stored_pks(catalog) == ["a"]


def test_delete_conversations_gone_upstream_deletes_a_source_whose_rest_all_shrank(
    tmp_path, monkeypatch
):
    """Every forum conversation still upstream lost a turn, so the source is live
    and both summaries are stale.
    """
    catalog = _conversation_catalog(
        tmp_path,
        monkeypatch,
        {
            "feedback_summaries": [("a", "forum", 3), ("b", "forum", 2)],
            "int__feedback__conversation": [("a", "forum", 2), ("b", "forum", 1)],
        },
    )

    result = warehouse.delete_conversations_gone_upstream(catalog, "feedback_summaries")

    assert result.deleted == 2
    assert _stored_pks(catalog) == []


def test_delete_conversations_gone_upstream_skips_a_dev_redirect(tmp_path, monkeypatch):
    catalog = _conversation_catalog(
        tmp_path,
        monkeypatch,
        {
            "feedback_summaries": [("a", "forum", 1), ("b", "forum", 1)],
            "int__feedback__conversation": [("a", "forum", 1)],
        },
    )
    monkeypatch.setenv(FIXTURE_DIR_VARIABLE, str(tmp_path))

    result = warehouse.delete_conversations_gone_upstream(catalog, "feedback_summaries")

    assert result.deleted == 0
    assert _stored_pks(catalog) == ["a", "b"]


def test_delete_conversations_gone_upstream_checks_turns_not_only_their_count(
    tmp_path, monkeypatch
):
    """B's second turn was replaced by a new reply, so its count is unchanged; c only
    gained a reply. d was stored before turn_pks and keeps the turn_count rule.
    """
    catalog = _conversation_catalog(
        tmp_path,
        monkeypatch,
        {
            "feedback_summaries": [
                ("a", "forum", 2, "a1,a2"),
                ("b", "forum", 2, "b1,b2"),
                ("c", "forum", 2, "c1,c2"),
                ("d", "forum", 2, None),
            ],
            "int__feedback__conversation": [
                ("a", "forum", 2, "a1,a2"),
                ("b", "forum", 2, "b1,b3"),
                ("c", "forum", 3, "c1,c2,c3"),
                ("d", "forum", 2, "d1,d3"),
            ],
        },
    )

    result = warehouse.delete_conversations_gone_upstream(catalog, "feedback_summaries")

    assert result.deleted == 1
    assert _stored_pks(catalog) == ["a", "c", "d"]
