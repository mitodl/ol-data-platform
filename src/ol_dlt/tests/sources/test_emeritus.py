"""Unit + materialization tests for the Emeritus source, against a fake client."""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from ol_dlt import config, vault
from ol_dlt.sources import emeritus

SERVICE_ACCOUNT = {"project_id": "partner-project"}

# BigQuery's Arrow types for the columns whose type staging relies on.
SCHEMA = pa.schema(
    {
        "email": pa.string(),
        "batch_id": pa.string(),
        "deferred": pa.bool_(),
        "batch_start_date": pa.date32(),
        "opportunity_last_modified_date": pa.timestamp("us", tz="UTC"),
    }
)


def _enrollment(number: int) -> dict[str, Any]:
    return {
        "email": f"learner{number}@example.com",
        "batch_id": "B-1",
        "deferred": False,
        "batch_start_date": date(2026, 11, 2),
        "opportunity_last_modified_date": datetime(2026, 11, 1, tzinfo=UTC),
    }


class FakeRows:
    """The part of BigQuery's RowIterator the source reads."""

    def __init__(self, rows: list[dict[str, Any]]):
        self.rows = rows

    def to_arrow(self, *, create_bqstorage_client: bool) -> pa.Table:
        assert create_bqstorage_client is False
        return pa.Table.from_pylist(self.rows, schema=SCHEMA)


class FakeBigQuery:
    """A client that serves ``rows`` and records what it was built and asked."""

    def __init__(self, rows: list[dict[str, Any]]):
        self.rows = rows
        self.credentials: list[dict[str, Any]] = []
        self.queries: list[str] = []

    def from_service_account_info(self, info: dict[str, Any]) -> "FakeBigQuery":
        self.credentials.append(info)
        return self

    def query_and_wait(self, query: str) -> FakeRows:
        self.queries.append(query)
        return FakeRows(self.rows)


@pytest.fixture
def partner(monkeypatch: pytest.MonkeyPatch) -> FakeBigQuery:
    fake = FakeBigQuery([_enrollment(number) for number in range(10)])
    monkeypatch.setattr(emeritus.bigquery, "Client", fake)
    monkeypatch.setenv(
        "EMERITUS_GOOGLE_SERVICE_ACCOUNT_JSON", json.dumps(SERVICE_ACCOUNT)
    )
    return fake


def _load() -> pa.Table:
    pipeline = config.pipeline_for("emeritus", pipeline_name="emeritus_test")
    pipeline.run(emeritus.build_source(), loader_file_format="parquet")
    return pipeline.dataset()[emeritus.RAW_ENROLLMENTS_TABLE].arrow()


@pytest.mark.integration
def test_each_load_appends_a_full_copy(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,
) -> None:
    assert _load().num_rows == 10  # noqa: PLR2004
    # A row the partner stops sending stays in raw from the earlier load.
    partner.rows = partner.rows[1:]
    table = _load()

    assert table.num_rows == 19  # noqa: PLR2004
    assert len(set(table.column("_dlt_load_id").to_pylist())) == 2  # noqa: PLR2004
    assert table.column("email").to_pylist().count("learner0@example.com") == 1
    assert partner.queries == ["select * from `mit_xpro_api.api_enrollments`"] * 2
    assert partner.credentials == [SERVICE_ACCOUNT] * 2


@pytest.mark.integration
def test_columns_keep_bigquerys_types(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,  # noqa: ARG001
) -> None:
    schema = _load().schema
    assert pa.types.is_boolean(schema.field("deferred").type)
    assert pa.types.is_date(schema.field("batch_start_date").type)
    modified = schema.field("opportunity_last_modified_date").type
    assert pa.types.is_timestamp(modified)
    assert modified.tz is not None


@pytest.mark.integration
@pytest.mark.parametrize(
    ("remaining", "error"), [(0, "returned no rows"), (7, "below 80%")]
)
def test_a_shrunken_table_is_refused(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,
    remaining: int,
    error: str,
) -> None:
    _load()
    partner.rows = partner.rows[:remaining]
    with pytest.raises(PipelineStepFailed, match=error):
        _load()


@pytest.mark.integration
def test_an_empty_first_load_is_refused(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,
) -> None:
    partner.rows = []
    with pytest.raises(PipelineStepFailed, match="returned no rows"):
        _load()


def test_deployed_profiles_read_the_key_from_vault(
    monkeypatch: pytest.MonkeyPatch, partner: FakeBigQuery
) -> None:
    reads: list[tuple[str, str]] = []

    def read_kv_secret(mount: str, path: str, *, kv_version: int) -> dict[str, str]:
        assert kv_version == 1
        reads.append((mount, path))
        return {"google_service_account_json": json.dumps({"project_id": "vault"})}

    monkeypatch.setattr(vault, "read_kv_secret", read_kv_secret)
    monkeypatch.setenv("DLT_PROFILE", "production")
    emeritus._client(None)  # noqa: SLF001

    assert reads == [("secret-data", "pipelines/emeritus")]
    assert partner.credentials == [{"project_id": "vault"}]
