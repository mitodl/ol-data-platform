"""Unit + materialization tests for the reusable database source."""

import sqlite3
from pathlib import Path
from typing import Any, NoReturn

import dlt
import pyarrow as pa
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources.sql_database import remove_nullability_adapter
from dlt.sources.sql_database.arrow_helpers import row_tuples_to_arrow
from dlt.sources.sql_database.schema_types import sqla_col_to_column_schema
from sqlalchemy import BigInteger, Boolean, Column, MetaData, Table, create_engine
from sqlalchemy.dialects import mysql, postgresql
from sqlalchemy.dialects.mysql import pymysql as mysql_pymysql
from sqlalchemy.dialects.postgresql import psycopg2 as postgresql_psycopg2
from sqlalchemy.engine import URL
from sqlalchemy.types import TypeEngine

from ol_dlt import config, database
from ol_dlt.database import DatabaseSourceSpec, DatabaseTable
from ol_dlt.sources.edxapp import EDXAPP_SPECS

_SPEC = DatabaseSourceSpec(
    name="example",
    raw_table_prefix="raw__example__app__postgres__",
    database="example",
    vault_mount="postgres-example",
    tables=(
        DatabaseTable(name="widget", primary_key="id"),
        DatabaseTable(name="gadget", primary_key="id", excluded_columns=("secret",)),
    ),
)


def _iceberg_pipeline(lake: Path, tmp_path: Path, name: str) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.filesystem(bucket_url=lake.as_uri()),
        dataset_name="raw",
        pipelines_dir=str(tmp_path / "pipelines"),
    )


def test_mysql_tinyint1_reflects_as_boolean() -> None:
    """Django's BooleanField is tinyint(1) on MariaDB; Airbyte lands it as boolean."""
    adapted = database.mysql_boolean_adapter(mysql.TINYINT(display_width=1))
    assert isinstance(adapted, Boolean)
    column = sqla_col_to_column_schema(Column("is_active", adapted), "full")
    assert column is not None
    assert column["data_type"] == "bool"
    assert row_tuples_to_arrow(
        [(1,), (0,), (None,)], columns={"is_active": column}, tz="UTC"
    ).column("is_active").to_pylist() == [True, False, None]


@pytest.mark.parametrize(
    "sql_type", [mysql.TINYINT(display_width=4), mysql.TINYINT(), mysql.INTEGER()]
)
def test_other_mysql_integers_keep_their_type(sql_type: TypeEngine[Any]) -> None:
    assert database.mysql_boolean_adapter(sql_type) is sql_type


@pytest.mark.parametrize("sql_type", [mysql.DOUBLE(), mysql.REAL()])
def test_mysql_doubles_are_read_as_floats(sql_type: TypeEngine[Any]) -> None:
    """Django's FloatField, which the QA xPro and MITx Online edxapp loads failed on.

    Read as reflected, a double comes back as a Decimal rounded to 10 places
    and dlt types the column decimal(38, 9) from it. Airbyte lands a double.
    """
    values = [2 / 3, 1e300, None]
    dialect = mysql_pymysql.dialect()
    reflected = sql_type.result_processor(dialect, None)
    assert reflected is not None
    assert reflected(2 / 3) != 2 / 3

    table = Table(
        "studentmodule", MetaData(), Column("grade", sql_type, nullable=False)
    )
    grade = database.mysql_table_adapter(table).c.grade
    processor = grade.type.result_processor(dialect, None)
    read = [processor(value) if processor else value for value in values]
    assert read == values
    column = sqla_col_to_column_schema(
        grade, "full", type_adapter_callback=database.mysql_boolean_adapter
    )
    assert column is not None
    assert column["data_type"] == "double"
    # Declared NOT NULL, as remove_nullability_adapter must still undo.
    assert column.get("nullable") is not False
    assert (
        row_tuples_to_arrow(
            [(value,) for value in read], columns={"grade": column}, tz="UTC"
        )
        .column("grade")
        .to_pylist()
        == values
    )


@pytest.mark.parametrize(
    ("drivername", "table_adapter", "type_adapter"),
    [
        (
            database.MYSQL_DRIVER,
            database.mysql_table_adapter,
            database.mysql_boolean_adapter,
        ),
        (database.POSTGRES_DRIVER, remove_nullability_adapter, None),
    ],
)
def test_only_mysql_sources_get_the_mysql_adapters(
    drivername: str,
    table_adapter: object,
    type_adapter: object,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_sql_table(**kwargs: Any) -> NoReturn:
        captured.update(kwargs)
        raise _CapturedError

    monkeypatch.setattr(database, "sql_table", fake_sql_table)
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__",
        database="example",
        vault_mount="example",
        tables=(DatabaseTable(name="widget", primary_key="id"),),
        drivername=drivername,
    )
    with pytest.raises(_CapturedError):
        database.build_table_resource(spec, spec.tables[0], profile="dev")
    assert captured["table_adapter_callback"] is table_adapter
    assert captured["type_adapter_callback"] is type_adapter


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        (DatabaseTable(name="widget", primary_key="id"), database.DEFAULT_CHUNK_SIZE),
        (DatabaseTable(name="wide", primary_key="id", chunk_size=1_000), 1_000),
    ],
)
def test_table_chunk_size_reaches_sql_table(
    table: DatabaseTable, expected: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured: dict[str, Any] = {}

    def fake_sql_table(**kwargs: Any) -> NoReturn:
        captured.update(kwargs)
        raise _CapturedError

    monkeypatch.setattr(database, "sql_table", fake_sql_table)
    with pytest.raises(_CapturedError):
        database.build_table_resource(_SPEC, table, profile="dev")
    assert captured["chunk_size"] == expected


class _CapturedError(Exception):
    pass


def test_cursor_column_requires_primary_key() -> None:
    with pytest.raises(ValueError, match="primary_key is required"):
        DatabaseTable(name="thing", cursor_column="updated_at")


def test_cursor_column_selects_the_write_disposition() -> None:
    """A cursor column must flip the table from replace to merge.

    Replace and merge are the two halves of the same switch: a table without a
    cursor is re-read whole (and so propagates deletes), while a cursor makes
    the load incremental and therefore merge-on-primary-key.
    """
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        tables=(
            DatabaseTable(name="widget", primary_key="id"),
            DatabaseTable(name="event", primary_key="id", cursor_column="updated_at"),
        ),
    )
    source = database.build_database_source(spec, profile="dev")
    dispositions = {
        name: resource.compute_table_schema()["write_disposition"]
        for name, resource in source.resources.items()
    }
    assert dispositions == {
        "raw__example__app__postgres__widget": "replace",
        "raw__example__app__postgres__event": "merge",
    }


def test_local_profile_url_uses_local_dev_defaults() -> None:
    url = database._connection_url(_SPEC, "dev")  # noqa: SLF001
    assert url.host == database.LOCAL_DEV_HOST
    assert url.username == database.LOCAL_DEV_USERNAME
    assert url.password == database.LOCAL_DEV_PASSWORD
    assert url.database == "example"
    assert url.query["sslmode"] == "disable"


def test_local_profile_url_honors_env_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("EXAMPLE_DB_HOST", "db.internal")
    monkeypatch.setenv("EXAMPLE_DB_PORT", "6543")
    monkeypatch.setenv("EXAMPLE_DB_USERNAME", "reader")
    url = database._connection_url(_SPEC, "dev")  # noqa: SLF001
    assert (url.host, url.port, url.username) == ("db.internal", 6543, "reader")
    assert "sslmode" not in url.query


@pytest.mark.parametrize("host", ["db.internal", "10.0.0.5"])
def test_local_sources_only_refuses_a_host_off_this_machine(
    monkeypatch: pytest.MonkeyPatch, host: str
) -> None:
    monkeypatch.setenv(database.LOCAL_SOURCES_ONLY_VARIABLE, "1")
    monkeypatch.setenv("EXAMPLE_DB_HOST", host)
    with pytest.raises(ValueError, match="EXAMPLE_DB_HOST is .* not this machine"):
        database._connection_url(_SPEC, "dev")  # noqa: SLF001


def test_local_sources_only_refuses_a_host_from_secrets_toml(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The host is checked where it is resolved, so the provider does not matter."""
    monkeypatch.setenv(database.LOCAL_SOURCES_ONLY_VARIABLE, "1")
    monkeypatch.delenv("EXAMPLE_DB_HOST", raising=False)
    monkeypatch.setattr(
        database.config,
        "resolve_secret",
        lambda _, name: "db.internal" if name == "EXAMPLE_DB_HOST" else None,
    )
    with pytest.raises(ValueError, match="not this machine"):
        database._connection_url(_SPEC, "dev")  # noqa: SLF001


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "::1"])
def test_local_sources_only_keeps_a_loopback_override(
    monkeypatch: pytest.MonkeyPatch, host: str
) -> None:
    monkeypatch.setenv(database.LOCAL_SOURCES_ONLY_VARIABLE, "1")
    monkeypatch.setenv("EXAMPLE_DB_HOST", host)
    monkeypatch.setenv("EXAMPLE_DB_PORT", "15432")
    url = database._connection_url(_SPEC, "dev")  # noqa: SLF001
    assert (url.host, url.port) == (host, 15432)


def test_deployed_profile_url_omits_credentials_and_requires_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("EXAMPLE_DB_HOST", "example.rds.amazonaws.com")
    url = database._connection_url(_SPEC, "production")  # noqa: SLF001
    # Credentials are injected per connection from Vault, never in the URL.
    assert url.username is None
    assert url.password is None
    assert url.query["sslmode"] == "require"


def test_credentials_redact_the_password_when_stringified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stringified credential must not carry the password.

    The local and any future non-Vault profile put ``<PREFIX>_DB_PASSWORD`` in
    the connection URL. Handing dlt a bare string would make the password the
    value of every incidental ``str()`` of it -- a log line, an f-string, a
    repr inside a traceback. Only the native representation should expose it.
    """
    monkeypatch.setenv("EXAMPLE_DB_PASSWORD", "s3cret-not-in-logs")  # noqa: S105
    credentials = database._credentials_for(_SPEC, "dev")  # noqa: SLF001
    assert "s3cret-not-in-logs" not in str(credentials)
    assert "***" in str(credentials)
    assert "s3cret-not-in-logs" in credentials.to_native_representation()


def test_deployed_profile_carries_no_password_in_its_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deployed profiles must not put a password in the URL at all.

    Vault issues them per connection instead; a password here would be a
    long-lived credential in a place that expects none.
    """
    monkeypatch.setenv("EXAMPLE_DB_HOST", "example.rds.amazonaws.com")
    monkeypatch.setenv("EXAMPLE_DB_PASSWORD", "s3cret-not-in-logs")  # noqa: S105
    credentials = database._credentials_for(_SPEC, "production")  # noqa: SLF001
    assert "s3cret-not-in-logs" not in credentials.to_native_representation()


def test_deployed_profile_requires_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("EXAMPLE_DB_HOST", raising=False)
    with pytest.raises(ValueError, match="EXAMPLE_DB_HOST is not set"):
        database._connection_url(_SPEC, "production")  # noqa: SLF001


def test_deployed_profile_never_reads_vault_at_definition_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Building the source must not open a Vault lease.

    Dagster instantiates every source when the code location is imported; a
    lease taken there would be long expired by the time a scheduled run fires.
    """
    monkeypatch.setenv("EXAMPLE_DB_HOST", "example.rds.amazonaws.com")

    def _fail(*_args: object, **_kwargs: object) -> NoReturn:
        msg = "Vault was read while the source was being defined"
        raise AssertionError(msg)

    monkeypatch.setattr(database.vault, "read_database_credentials", _fail)
    source = database.build_database_source(_SPEC, profile="production")
    assert set(source.resources) == {
        "raw__example__app__postgres__widget",
        "raw__example__app__postgres__gadget",
    }


def test_vault_credentials_are_injected_at_connection_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        database.vault,
        "read_database_credentials",
        lambda mount, role: (f"v-{mount}", f"p-{role}"),
    )
    engine = create_engine("postgresql+psycopg2://example.rds.amazonaws.com/example")
    database._vault_credential_injector(_SPEC, "production")(engine)  # noqa: SLF001

    connect_params: dict[str, str] = {}
    engine.dialect.dispatch.do_connect(engine.dialect, None, [], connect_params)
    assert connect_params == {
        "user": "v-postgres-example",
        "password": "p-readonly",  # pragma: allowlist secret
    }


def test_table_format_follows_the_explicit_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit profile must drive the table format, not ``DLT_PROFILE``.

    Everything else in ``build_table_resource`` keys off the resolved profile,
    so letting the table-format hint fall back to the ambient env var would
    write plain parquet hints onto a run that is otherwise configured for a
    deployed (Iceberg) destination, and vice versa.
    """
    monkeypatch.setenv("DLT_PROFILE", "test")
    monkeypatch.setenv("EXAMPLE_DB_HOST", "example.rds.amazonaws.com")
    monkeypatch.setattr(
        database.vault, "read_database_credentials", lambda *_a: ("u", "p")
    )
    deployed = database.build_database_source(_SPEC, profile="production")
    local = database.build_database_source(_SPEC, profile="ci")
    assert (
        deployed.resources["raw__example__app__postgres__widget"]
        .compute_table_schema()
        .get("table_format")
        == "iceberg"
    )
    assert (
        local.resources["raw__example__app__postgres__widget"]
        .compute_table_schema()
        .get("table_format")
        == "native"
    )


def test_build_database_source_selects_a_subset() -> None:
    source = database.build_database_source(_SPEC, tables=["widget"], profile="dev")
    assert set(source.resources) == {"raw__example__app__postgres__widget"}


def test_build_database_source_rejects_an_empty_selection() -> None:
    with pytest.raises(ValueError, match="no tables selected"):
        database.build_database_source(_SPEC, tables=["nope"], profile="dev")


@pytest.mark.integration
def test_materializes_a_database_to_the_test_profile(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end: reflect, extract and write a real relational source.

    SQLite stands in for Postgres so the test stays hermetic; everything under
    test (deferred reflection, resource renaming, column exclusion, the raw
    table layout) is driver-independent.
    """
    db_path = tmp_path / "example.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE widget (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute(
            "CREATE TABLE gadget (id INTEGER PRIMARY KEY, name TEXT, secret TEXT)"
        )
        connection.executemany(
            "INSERT INTO widget VALUES (?, ?)", [(1, "first"), (2, "second")]
        )
        connection.execute("INSERT INTO gadget VALUES (1, 'gizmo', 'hunter2')")

    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        db_schema=None,  # SQLite has no named schema
        tables=_SPEC.tables,
    )
    pipeline = config.pipeline_for("example")
    info = pipeline.run(database.build_database_source(spec, profile="test"))
    assert not info.has_failed_jobs

    tables = pipeline.default_schema.tables
    assert "raw__example__app__postgres__widget" in tables
    gadget_columns = tables["raw__example__app__postgres__gadget"]["columns"]
    assert "name" in gadget_columns
    # excluded_columns must keep credential material out of the warehouse.
    assert "secret" not in gadget_columns


def _upper_names(batch: pa.Table) -> pa.Table:
    index = batch.schema.get_field_index("name")
    upper = pa.array([value.upper() for value in batch.column(index).to_pylist()])
    return batch.set_column(index, batch.schema.field(index), upper)


@pytest.mark.integration
def test_a_table_transform_rewrites_rows_before_they_land(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _widget_database(tmp_path, monkeypatch)
    spec = _sqlite_spec(
        DatabaseTable(name="widget", primary_key="id", transform=_upper_names)
    )
    pipeline = config.pipeline_for("example")
    assert not pipeline.run(
        database.build_database_source(spec, profile="test")
    ).has_failed_jobs

    rows = (
        pipeline.dataset()["raw__example__app__postgres__widget"]
        .arrow()
        .sort_by("id")
        .to_pylist()
    )
    assert [row["name"] for row in rows] == ["FIRST", "SECOND"]


@pytest.mark.parametrize(
    ("dialect", "json_type", "cast_column"),
    [
        (
            postgresql_psycopg2.dialect(),
            postgresql.JSONB,
            "CAST(t.data AS TEXT) AS data",
        ),
        (mysql_pymysql.dialect(), mysql.JSON, "CAST(t.data AS CHAR) AS data"),
    ],
)
def test_json_columns_are_selected_as_text_under_their_own_name(
    dialect: Any,  # noqa: ANN401
    json_type: type[TypeEngine[Any]],
    cast_column: str,
) -> None:
    table = Table("t", MetaData(), Column("id", BigInteger), Column("data", json_type))
    query = table.select().where(table.c.id > 5).order_by(table.c.id).limit(10)

    compiled = str(
        database.json_as_text_query_adapter(query, table).compile(dialect=dialect)
    )

    assert compiled.startswith(f"SELECT t.id, {cast_column} \nFROM t")
    assert "WHERE t.id >" in compiled
    assert "ORDER BY t.id" in compiled
    assert "LIMIT" in compiled


@pytest.mark.integration
def test_a_json_column_lands_as_the_source_text(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each row keeps its own keys, not every key any row in the chunk has."""
    db_path = tmp_path / "json.db"
    stored = ['{"amount": 0}', '{"req_amount": "10.00", "decision": "ACCEPT"}']
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE payment (id INTEGER PRIMARY KEY, data JSON)")
        connection.executemany(
            "INSERT INTO payment VALUES (?, ?)", list(enumerate(stored, start=1))
        )
    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    spec = _sqlite_spec(DatabaseTable(name="payment", primary_key="id"))
    pipeline = config.pipeline_for("example")
    assert not pipeline.run(
        database.build_database_source(spec, profile="test")
    ).has_failed_jobs

    table = "raw__example__app__postgres__payment"
    rows = pipeline.dataset()[table].arrow().sort_by("id").to_pylist()
    assert [row["data"] for row in rows] == stored
    assert pipeline.default_schema.tables[table]["columns"]["data"]["data_type"] == (
        "json"
    )


def _widget_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "widget.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE widget (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
        )
        connection.executemany(
            "INSERT INTO widget VALUES (?, ?)", [(1, "first"), (2, "second")]
        )
    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )


def _sqlite_spec(*tables: DatabaseTable) -> DatabaseSourceSpec:
    return DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        db_schema=None,  # SQLite has no named schema
        tables=tables,
    )


@pytest.mark.integration
def test_a_required_table_the_source_lacks_fails_the_load(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _widget_database(tmp_path, monkeypatch)
    spec = _sqlite_spec(DatabaseTable(name="absent", primary_key="id"))
    pipeline = config.pipeline_for("example")
    with pytest.raises(PipelineStepFailed, match="absent"):
        pipeline.run(database.build_database_source(spec, profile="test"))


@pytest.mark.integration
def test_cursor_column_reads_only_rows_above_the_stored_cursor(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cursor column must narrow the second read to rows that moved.

    Only superset_app's ``logs`` declares a ``cursor_column``, so this is the
    incremental branch's end-to-end check. Asserting the
    behaviour end-to-end (rather than inspecting dlt's incremental wrapper,
    which is unbound until extraction) is what actually proves the cursor
    reaches the generated SQL and that dlt persists the high-water mark across
    runs.

    Deliberately asserts on rows *extracted*, not on the destination contents:
    the filesystem destination only honours ``write_disposition="merge"`` when
    the table format is ``iceberg`` (deployed profiles), and falls back to
    append on the native parquet used by ``test``/``ci``. Counting extracted
    rows tests our cursor wiring rather than the destination's merge support.
    """
    db_path = tmp_path / "incremental.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE event (id INTEGER PRIMARY KEY, name TEXT, updated_at INTEGER)"
        )
        connection.executemany(
            "INSERT INTO event VALUES (?, ?, ?)",
            [(1, "first", 100), (2, "second", 200)],
        )

    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        db_schema=None,  # SQLite has no named schema
        tables=(
            DatabaseTable(name="event", primary_key="id", cursor_column="updated_at"),
        ),
    )
    table = "raw__example__app__postgres__event"
    pipeline = config.pipeline_for("example")
    assert not pipeline.run(
        database.build_database_source(spec, profile="test")
    ).has_failed_jobs
    assert pipeline.last_trace.last_normalize_info.row_counts[table] == 2

    # Move row 2 above the stored cursor (200) and add row 3 above that. Row 1
    # stays at 100 and must not be re-read.
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "UPDATE event SET name = 'changed', updated_at = 300 WHERE id = 2"
        )  # noqa: E501
        connection.execute("INSERT INTO event VALUES (3, 'third', 400)")
    assert not pipeline.run(
        database.build_database_source(spec, profile="test")
    ).has_failed_jobs
    assert pipeline.last_trace.last_normalize_info.row_counts[table] == 2


@pytest.mark.integration
def test_a_capped_insert_only_table_drains_in_cursor_order_across_runs(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A capped run must stop at the cursor it saves, so no run skips rows.

    The cursor runs opposite to SQLite's rowid order, so a read without ORDER BY
    would load the highest cursor values first and the next run would start
    above every row left unread.
    """
    db_path = tmp_path / "capped.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE event (id INTEGER PRIMARY KEY, seq INTEGER)")
        connection.executemany(
            "INSERT INTO event VALUES (?, ?)", [(i, 26 - i) for i in range(1, 26)]
        )
    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    spec = _sqlite_spec(
        DatabaseTable(
            name="event",
            primary_key="id",
            cursor_column="seq",
            insert_only=True,
            max_rows_per_run=10,
            chunk_size=5,
        )
    )
    table = "raw__example__app__postgres__event"
    pipeline = config.pipeline_for("example")
    for _ in range(4):
        assert not pipeline.run(
            database.build_database_source(spec, profile="test")
        ).has_failed_jobs
        assert pipeline.last_trace.last_normalize_info.row_counts.get(table, 0) <= 10

    seqs = pipeline.dataset()[table].arrow().column("seq").to_pylist()
    assert sorted(seqs) == list(range(1, 26))


@pytest.mark.integration
def test_a_query_adapter_narrows_what_a_table_reads(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _widget_database(tmp_path, monkeypatch)
    spec = _sqlite_spec(
        DatabaseTable(
            name="widget",
            primary_key="id",
            query_adapter=lambda query, table: query.where(table.c.name != "second"),
        )
    )
    pipeline = config.pipeline_for("example")
    assert not pipeline.run(
        database.build_database_source(spec, profile="test")
    ).has_failed_jobs
    names = (
        pipeline.dataset()["raw__example__app__postgres__widget"]
        .arrow()
        .column("name")
        .to_pylist()
    )
    assert names == ["first"]


def test_insert_only_and_max_rows_per_run_need_a_cursor() -> None:
    with pytest.raises(ValueError, match="cursor_column"):
        DatabaseTable(name="widget", primary_key="id", insert_only=True)
    with pytest.raises(ValueError, match="cursor_column"):
        DatabaseTable(name="widget", primary_key="id", max_rows_per_run=10)


def test_write_disposition_follows_the_cursor_and_insert_only() -> None:
    assert DatabaseTable(name="w", primary_key="id").write_disposition == "replace"
    assert (
        DatabaseTable(name="w", primary_key="id", cursor_column="id").write_disposition
        == "merge"
    )
    assert (
        DatabaseTable(
            name="w", primary_key="id", cursor_column="id", insert_only=True
        ).write_disposition
        == "append"
    )


@pytest.mark.integration
def test_a_not_null_column_added_upstream_lands_on_a_populated_iceberg_table(
    sqlite_iceberg_lake: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Django migration that adds a NOT NULL column must not stop the load.

    pyiceberg refuses to add a REQUIRED column to a table that holds rows, so
    reflecting the source's NOT NULL faithfully fails every load of that table
    from the migration onwards. The MITx Online QA load failed this way on
    ``courses_courserun.b2b_only``.
    """
    db_path = tmp_path / "example.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE widget (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
        )
        connection.execute("INSERT INTO widget VALUES (1, 'first')")

    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    monkeypatch.setattr(config, "active_table_format", lambda *_a, **_k: "iceberg")
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        db_schema=None,  # SQLite has no named schema
        tables=(DatabaseTable(name="widget", primary_key="id"),),
    )
    pipeline = _iceberg_pipeline(
        sqlite_iceberg_lake, tmp_path, "database_iceberg_evolution_test"
    )
    table = "raw__example__app__postgres__widget"

    # The tables already in the lake were created from faithful reflection, so
    # their NOT NULL source columns are REQUIRED. Build the first load that way.
    with monkeypatch.context() as faithful:
        faithful.setattr(database, "remove_nullability_adapter", lambda table: table)
        pipeline.run(database.build_database_source(spec, profile="test"))
    columns = pipeline.default_schema.get_table_columns(table)
    assert columns["name"]["nullable"] is False
    assert "b2b_only" not in columns

    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "ALTER TABLE widget ADD COLUMN b2b_only BOOLEAN NOT NULL DEFAULT 0"
        )
        connection.execute("INSERT INTO widget VALUES (2, 'second', 1)")

    info = pipeline.run(database.build_database_source(spec, profile="test"))
    assert not info.has_failed_jobs

    rows = pipeline.dataset()[table].arrow().sort_by("id").to_pylist()
    assert [(row["id"], row["b2b_only"]) for row in rows] == [(1, False), (2, True)]


@pytest.mark.integration
def test_an_empty_source_table_still_lands_as_an_iceberg_table(
    sqlite_iceberg_lake: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A source table with no rows must still exist in the lake.

    dlt creates no destination table for a resource that yields no data, so the
    run succeeds while a declared table is missing and its staging model fails
    on a missing source.

    The second half covers the transitions either side of that: a populated
    replace table emptied upstream ends up empty, and the table created empty
    takes rows on a later load.
    """
    db_path = tmp_path / "example.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE widget (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute("CREATE TABLE gadget (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO widget VALUES (1, 'first')")

    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    monkeypatch.setattr(config, "active_table_format", lambda *_a, **_k: "iceberg")
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        db_schema=None,  # SQLite has no named schema
        tables=(
            DatabaseTable(name="widget", primary_key="id"),
            DatabaseTable(name="gadget", primary_key="id"),
        ),
    )
    pipeline = _iceberg_pipeline(sqlite_iceberg_lake, tmp_path, "database_empty_test")
    widget = "raw__example__app__postgres__widget"
    gadget = "raw__example__app__postgres__gadget"

    info = pipeline.run(database.build_database_source(spec, profile="test"))
    assert not info.has_failed_jobs
    empty = pipeline.dataset()[gadget].arrow()
    assert empty.num_rows == 0
    assert {"id", "name"} <= set(empty.column_names)
    assert pipeline.dataset()[widget].arrow().num_rows == 1

    with sqlite3.connect(db_path) as connection:
        connection.execute("DELETE FROM widget")
        connection.execute("INSERT INTO gadget VALUES (1, 'gizmo')")
    info = pipeline.run(database.build_database_source(spec, profile="test"))
    assert not info.has_failed_jobs
    assert pipeline.dataset()[widget].arrow().num_rows == 0
    assert pipeline.dataset()[gadget].arrow().to_pylist()[0]["name"] == "gizmo"


@pytest.mark.integration
def test_a_zero_row_read_of_a_cursor_table_merges_as_a_no_op(
    sqlite_iceberg_lake: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A merge table must take a zero-row read without losing or failing.

    A cursor read returns no rows when the source table is empty, before or
    after it held rows. (An idle cursor does not: dlt re-reads the boundary
    row and drops it later.) The first case has to create the table, and the
    second has to leave the merged rows alone, since a merge never deletes.
    """
    db_path = tmp_path / "incremental.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE event (id INTEGER PRIMARY KEY, name TEXT, updated_at INTEGER)"
        )

    monkeypatch.setattr(
        database,
        "_connection_url",
        lambda *_a, **_k: URL.create("sqlite", database=str(db_path)),
    )
    monkeypatch.setattr(config, "active_table_format", lambda *_a, **_k: "iceberg")
    spec = DatabaseSourceSpec(
        name="example",
        raw_table_prefix="raw__example__app__postgres__",
        database="example",
        vault_mount="postgres-example",
        db_schema=None,  # SQLite has no named schema
        tables=(
            DatabaseTable(name="event", primary_key="id", cursor_column="updated_at"),
        ),
    )
    pipeline = _iceberg_pipeline(sqlite_iceberg_lake, tmp_path, "database_idle_test")
    table = "raw__example__app__postgres__event"

    def _load() -> list[tuple[int, str]]:
        info = pipeline.run(database.build_database_source(spec, profile="test"))
        assert not info.has_failed_jobs
        rows = pipeline.dataset()[table].arrow().to_pylist()
        return [(row["id"], row["name"]) for row in rows]

    assert _load() == []

    with sqlite3.connect(db_path) as connection:
        connection.execute("INSERT INTO event VALUES (1, 'first', 100)")
    assert _load() == [(1, "first")]

    with sqlite3.connect(db_path) as connection:
        connection.execute("DELETE FROM event")
    assert _load() == [(1, "first")]


@pytest.mark.parametrize(
    ("table", "schema"),
    [
        ("coursewarehistoryextended_studentmodulehistoryextended", "edxapp_csmh"),
        # The connection's own database.
        ("auth_user", None),
    ],
)
def test_the_loader_reads_the_table_s_own_schema(
    table: str, schema: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """edxapp's csmh table lives in edxapp_csmh, beside the spec's edxapp."""
    spec = EDXAPP_SPECS["mitx"]
    selected: dict[str, object] = {}

    def _sql_table(**kwargs: object) -> object:
        selected.update(kwargs)
        return dlt.resource([], name=str(kwargs["table"]))

    monkeypatch.setattr(database, "sql_table", _sql_table)
    database.build_table_resource(
        spec, next(t for t in spec.tables if t.name == table), profile="dev"
    )
    assert (selected["schema"], selected["table"]) == (schema, table)
