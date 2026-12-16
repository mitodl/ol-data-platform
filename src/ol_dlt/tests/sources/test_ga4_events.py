"""Unit + materialization tests for the GA4 BigQuery export source."""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dlt
import pyarrow as pa
import pytest

from ol_dlt import config
from ol_dlt.bigquery import nested_as_json_text
from ol_dlt.sources import ga4_events

TODAY = datetime.now(UTC).date()

EVENT_PARAMS_TYPE = pa.list_(
    pa.struct(
        [
            ("key", pa.string()),
            (
                "value",
                pa.struct([("string_value", pa.string()), ("int_value", pa.int64())]),
            ),
        ]
    )
)


def _events_batch(event_date: str) -> pa.RecordBatch:
    return pa.RecordBatch.from_pydict(
        {
            "event_date": [event_date, event_date],
            "event_timestamp": [1, 2],
            "event_name": ["page_view", "session_start"],
            "user_pseudo_id": ["a.1", "b.2"],
            "event_params": pa.array(
                [
                    [{"key": "page_location", "value": {"string_value": "/x"}}],
                    [],
                ],
                type=EVENT_PARAMS_TYPE,
            ),
            "geo": pa.array(
                [{"country": "US"}, None], type=pa.struct([("country", pa.string())])
            ),
        }
    )


@dataclass
class FakeTable:
    table_id: str
    modified: datetime


class FakeClient:
    def __init__(self, modified: dict[str, datetime]) -> None:
        self.modified = modified

    def list_tables(self, _dataset: str) -> list[FakeTable]:
        return [FakeTable(table_id, when) for table_id, when in self.modified.items()]

    def get_table(self, ref: str) -> FakeTable:
        table_id = ref.rsplit(".", 1)[-1]
        return FakeTable(table_id, self.modified[table_id])


def _table_id(day: date) -> str:
    return f"events_{day:%Y%m%d}"


def test_settled_tables_skip_recent_intraday_and_other_tables() -> None:
    settled_day = TODAY - timedelta(days=ga4_events.SETTLE_DAYS)
    recent_day = TODAY - timedelta(days=ga4_events.SETTLE_DAYS - 1)
    settled = ga4_events.settled_tables(
        [
            _table_id(settled_day),
            _table_id(recent_day),
            f"events_intraday_{recent_day:%Y%m%d}",
            "pseudonymous_users_20261101",
        ],
        today=TODAY,
    )
    assert settled == [(settled_day, _table_id(settled_day))]


def test_tables_to_load_reloads_only_revised_tables_in_the_window() -> None:
    old_day = TODAY - timedelta(days=ga4_events.REVISION_WINDOW_DAYS + 1)
    recent_day = TODAY - timedelta(days=ga4_events.SETTLE_DAYS)
    new_day = recent_day - timedelta(days=1)
    loaded_at = datetime(2026, 11, 1, tzinfo=UTC)
    settled = sorted((day, _table_id(day)) for day in (old_day, recent_day, new_day))
    pending = ga4_events.tables_to_load(
        settled,
        loaded={
            _table_id(old_day): loaded_at.isoformat(),
            _table_id(recent_day): loaded_at.isoformat(),
        },
        modified={_table_id(recent_day): loaded_at + timedelta(hours=1)},
        today=TODAY,
    )
    assert pending == [_table_id(new_day), _table_id(recent_day)]


def test_nested_columns_become_json_text() -> None:
    batch = nested_as_json_text(_events_batch("20261101"))
    assert batch.schema.field("event_params").type == pa.string()
    assert batch.schema.field("geo").type == pa.string()
    assert batch.schema.field("event_timestamp").type == pa.int64()
    params = batch.column("event_params").to_pylist()
    assert json.loads(params[0]) == [
        {"key": "page_location", "value": {"string_value": "/x", "int_value": None}}
    ]
    assert params[1] == "[]"
    assert batch.column("geo").to_pylist()[1] is None


@pytest.fixture
def fake_export(monkeypatch: pytest.MonkeyPatch) -> FakeClient:
    first = TODAY - timedelta(days=ga4_events.SETTLE_DAYS + 1)
    second = first + timedelta(days=1)
    when = datetime(2026, 11, 1, tzinfo=UTC)
    client = FakeClient({_table_id(first): when, _table_id(second): when})

    def read_table(_dataset: str, table_id: str) -> Iterator[pa.RecordBatch]:
        yield _events_batch(table_id.removeprefix("events_"))

    monkeypatch.setattr(ga4_events, "bigquery_client", lambda: client)
    monkeypatch.setattr(ga4_events, "read_table", read_table)
    return client


@pytest.mark.integration
def test_loads_a_table_per_load_and_reloads_a_revised_one(
    test_profile: Path,  # noqa: ARG001
    fake_export: FakeClient,
) -> None:
    pipeline = config.pipeline_for("ga4", pipeline_name="ga4_events_test")

    def run() -> pa.Table:
        pipeline.run(ga4_events.build_source(), loader_file_format="parquet")
        return pipeline.dataset()[ga4_events.RESOURCE_NAME].arrow()

    assert run().num_rows == 2  # noqa: PLR2004
    table = run()
    assert table.num_rows == 4  # noqa: PLR2004
    assert table.schema.field("event_params").type == pa.string()
    assert "export_modified_at" in table.column_names
    # Both days loaded and unchanged: nothing more to read.
    assert run().num_rows == 4  # noqa: PLR2004

    first = min(fake_export.modified)
    fake_export.modified[first] += timedelta(hours=1)
    reloaded = run()
    assert reloaded.num_rows == 6  # noqa: PLR2004
    assert (
        reloaded.column("export_modified_at")
        .to_pylist()
        .count(fake_export.modified[first])
        == 2
    )  # noqa: PLR2004


@pytest.mark.integration
def test_rows_land_in_iceberg(
    sqlite_iceberg_lake: Path,
    tmp_path: Path,
    fake_export: FakeClient,  # noqa: ARG001
) -> None:
    pipeline = dlt.pipeline(
        pipeline_name="ga4_events_iceberg_test",
        destination=dlt.destinations.filesystem(
            bucket_url=sqlite_iceberg_lake.as_uri()
        ),
        dataset_name="raw",
        pipelines_dir=str(tmp_path / "pipelines"),
    )
    source = config.with_nullable_load_id(
        ga4_events.ga4_events_source(table_format="iceberg", tables_per_load=2)
    )
    assert not pipeline.run(source, loader_file_format="parquet").has_failed_jobs

    table = pipeline.dataset()[ga4_events.RESOURCE_NAME].arrow()
    assert table.num_rows == 4  # noqa: PLR2004
    assert pa.types.is_string(table.schema.field("event_params").type)
    assert pa.types.is_timestamp(table.schema.field("export_modified_at").type)
