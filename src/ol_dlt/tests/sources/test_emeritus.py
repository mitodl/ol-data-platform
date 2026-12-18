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
KEY_BODY = "KEY-BODY"

# BigQuery's Arrow types for the columns whose type staging relies on.
SCHEMA = pa.schema(
    {
        "email": pa.string(),
        "first_name": pa.string(),
        "last_name": pa.string(),
        "batch_id": pa.string(),
        "deferred": pa.bool_(),
        "batch_start_date": pa.date32(),
        "opportunity_last_modified_date": pa.timestamp("us", tz="UTC"),
    }
)


def _enrollment(number: int) -> dict[str, Any]:
    return {
        "email": f"learner{number}@example.com",
        "first_name": f"First{number}",
        "last_name": f"Last{number}",
        "batch_id": "B-1",
        "deferred": False,
        "batch_start_date": date(2026, 11, 2),
        "opportunity_last_modified_date": datetime(2026, 11, 1, tzinfo=UTC),
    }


class FakeRows:
    """The part of BigQuery's RowIterator the source reads."""

    def __init__(self, rows: list[dict[str, Any]], schema: pa.Schema):
        self.rows = rows
        self.schema = schema
        self.total_rows = len(rows)

    def to_arrow(self, *, create_bqstorage_client: bool) -> pa.Table:
        assert create_bqstorage_client is False
        return pa.Table.from_pylist(self.rows, schema=self.schema)


class FakeBigQuery:
    """A client that serves ``rows`` and records what it was built and asked."""

    def __init__(self, rows: list[dict[str, Any]]):
        self.rows = rows
        self.schema = SCHEMA
        self.credentials: list[dict[str, Any]] = []
        self.queries: list[str] = []

    def from_service_account_info(self, info: dict[str, Any]) -> "FakeBigQuery":
        self.credentials.append(info)
        return self

    def query_and_wait(self, query: str) -> FakeRows:
        self.queries.append(query)
        return FakeRows(self.rows, self.schema)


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
def test_a_much_smaller_table_still_loads(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,
) -> None:
    _load()
    partner.rows = partner.rows[:2]
    assert _load().num_rows == 12  # noqa: PLR2004


@pytest.mark.integration
def test_an_empty_table_is_refused(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,
) -> None:
    partner.rows = []
    with pytest.raises(PipelineStepFailed, match="returned no rows"):
        _load()


@pytest.mark.integration
def test_column_names_are_matched_without_case(
    test_profile: Path,  # noqa: ARG001
    partner: FakeBigQuery,
) -> None:
    partner.schema = pa.schema(
        [field.with_name(field.name.title()) for field in SCHEMA]
    )
    partner.rows = [
        {name.title(): value for name, value in row.items()} for row in partner.rows
    ]
    assert set(SCHEMA.names) <= set(_load().column_names)


@pytest.mark.parametrize("column", sorted(emeritus.ENROLLMENT_KEY_COLUMNS))
def test_a_table_without_a_key_column_is_refused(
    partner: FakeBigQuery, column: str
) -> None:
    partner.schema = SCHEMA.remove(SCHEMA.get_field_index(column))
    with pytest.raises(ValueError, match=rf"no longer has the column\(s\) {column}$"):
        emeritus.read_enrollments(partner)


@pytest.mark.parametrize(
    "key",
    [
        f'{{"private_key": "{KEY_BODY}',
        json.dumps({"type": "service_account", "private_key": KEY_BODY}),
        json.dumps(
            {
                "client_email": "reader@partner-project.example",
                "token_uri": "https://oauth2.example/token",
                "private_key": KEY_BODY,
            }
        ),
        json.dumps([KEY_BODY]),
    ],
    ids=["not-json", "missing-fields", "bad-pem", "not-an-object"],
)
def test_an_unusable_key_is_not_in_the_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, key: str
) -> None:
    monkeypatch.setenv("EMERITUS_GOOGLE_SERVICE_ACCOUNT_JSON", key)
    with pytest.raises(ValueError, match="not one google-auth can load") as raised:
        emeritus._client()  # noqa: SLF001

    assert raised.value.__context__ is None
    # The first frame is this test's, which holds the key itself.
    frames = [entry.frame.f_locals for entry in raised.traceback[1:]]
    assert frames
    assert KEY_BODY not in repr(frames)
    assert KEY_BODY not in caplog.text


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
    emeritus._client()  # noqa: SLF001

    assert reads == [("secret-data", "pipelines/emeritus")]
    assert partner.credentials == [{"project_id": "vault"}]
