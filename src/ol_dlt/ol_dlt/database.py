"""Reusable relational-database source for ol_dlt pipelines.

One declarative spec per source database produces a ``@dlt.source`` whose
resources are named with the warehouse's raw-table convention
(``raw__<system>__app__postgres__<table>``), so a new database source is a
data-only change: declare the tables, wrap it in the ``data_loading`` code
location, done.

Environment alignment
    The database a pipeline reads is chosen by the active ``DLT_PROFILE``
    (which ``data_loading`` derives from ``DAGSTER_ENVIRONMENT``): the QA
    Dagster deployment reads the QA database, production reads production, and
    ``dev``/``ci``/``test`` read the local-dev CloudNativePG cluster that
    ``ol-infrastructure/local-dev`` stands up — so a developer never needs
    access to a deployed environment to exercise a pipeline.

Credentials
    Deployed profiles fetch short-lived credentials from the Vault database
    secrets engine (``<mount>/creds/readonly``) at *connection* time, via a
    SQLAlchemy ``do_connect`` hook. Resolving them there rather than when the
    source is constructed matters: Dagster instantiates every source at code-
    location import, and a lease taken then would be stale (or revoked) by the
    time a scheduled run actually executes.

Reflection is deferred (``defer_table_reflect=True``) for the same reason — no
database connection is opened until a resource is extracted.
"""

import ipaddress
import os
from collections.abc import Callable, Generator, Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

import dlt
import pyarrow as pa
from dlt.sources.credentials import ConnectionStringCredentials
from dlt.sources.sql_database import (
    TableLoader,
    remove_nullability_adapter,
    sql_table,
)
from dlt.sources.sql_database.arrow_helpers import row_tuples_to_arrow
from sqlalchemy import JSON, Boolean, Numeric, Select, Table, Text, cast, event
from sqlalchemy.dialects import mysql
from sqlalchemy.engine import URL, Engine
from sqlalchemy.types import TypeEngine

from ol_dlt import config, vault

# Rows per batch pulled from the source. The pyarrow backend materializes a
# batch in memory, so this bounds peak memory per table.
DEFAULT_CHUNK_SIZE = 50_000

# Matches the shared CloudNativePG cluster in ol-infrastructure/local-dev
# (local-dev/infra/modules/database.py). Reach it with:
#   kubectl port-forward -n local-infra svc/local-pg-rw 5432:5432
LOCAL_DEV_HOST = "localhost"
LOCAL_DEV_USERNAME = "app"
LOCAL_DEV_PASSWORD = "localdev"  # noqa: S105  # pragma: allowlist secret
# Set by `ol-dbt ingest local`, which promises to load the local lake from the
# local-dev cluster. With it, a `<NAME>_DB_HOST` override has to be a loopback
# address, whichever provider it came from (environment or .dlt/secrets.toml).
LOCAL_SOURCES_ONLY_VARIABLE = "OL_DLT_LOCAL_SOURCES_ONLY"

POSTGRES_DRIVER = "postgresql+psycopg2"
MYSQL_DRIVER = "mysql+pymysql"

# TLS on deployed profiles, in each driver's own query spelling. The Postgres
# parameter groups enforce it anyway (`rds.force_ssl`). PyMySQL given an ssl
# option without a CA encrypts without verifying the server certificate, which
# is what legacy_openedx's MySQLClient does against the same edxapp databases.
_DEPLOYED_TLS_QUERY: dict[str, dict[str, str]] = {
    POSTGRES_DRIVER: {"sslmode": "require"},
    MYSQL_DRIVER: {"ssl_check_hostname": "false"},
}


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@dataclass(frozen=True)
class DatabaseTable:
    """One source table to ingest.

    Args:
        name: Table name in the source schema.
        primary_key: Column(s) uniquely identifying a row. Required when
            ``cursor_column`` is set, since incremental loads merge on it.
        cursor_column: Monotonic column driving incremental loads. When unset
            the table is fully re-read and replaced each run — the right
            default for small tables with no reliable modification timestamp,
            and the only disposition that propagates source deletions.

            Two things to check before setting one. The column must be updated
            on *every* mutation path, not just at insert: a write-once column
            yields a load that captures new rows and silently never reflects an
            edit. And ``merge`` only dedupes on the Iceberg profiles — the
            filesystem destination falls back to append on the native parquet
            used by ``ci``/``test``, so an incremental run there accumulates
            duplicate rows even though the ``dev`` and deployed runs do not.
        excluded_columns: Columns never to select. Use this for secrets and
            credential material, which must not reach the warehouse at all.
        db_schema: Schema to read this table from when it is not the spec's,
            e.g. Open edX's ``edxapp_csmh`` database beside ``edxapp`` on the
            same MySQL server. ``None`` takes the spec's.
        chunk_size: Rows per batch for a table whose rows are too wide for
            ``DEFAULT_CHUNK_SIZE``. A batch is held in memory whole, so the run
            pod's limit bounds rows times average row width.
        transform: Rewrites each batch before it is written, for a column that
            has to land with part of its value removed, e.g. free text inside a
            JSON document. It must keep the batch's columns and their types.
        insert_only: The source inserts rows and never updates them, so an
            incremental load appends instead of merging. An Iceberg merge
            upserts 1,000 rows per commit, which a large first load cannot
            afford. Needs ``cursor_column``.
        max_rows_per_run: Stop a run after about this many rows (the last batch
            is not trimmed), reading in cursor order so the next run resumes
            where this one stopped. A load holds all of its rows in memory, so
            this bounds a large first load; it takes several runs. Needs
            ``cursor_column``.
        query_adapter: Narrows the SELECT for this table, as dlt's
            ``query_adapter_callback``: called with the query and the reflected
            table, it returns the query to run, e.g. with a WHERE clause added.
    """

    name: str
    primary_key: str | Sequence[str] | None = None
    cursor_column: str | None = None
    excluded_columns: Sequence[str] = ()
    db_schema: str | None = None
    chunk_size: int = DEFAULT_CHUNK_SIZE
    transform: Callable[[pa.Table], pa.Table] | None = None
    insert_only: bool = False
    max_rows_per_run: int | None = None
    query_adapter: Callable[[Any, Any], Any] | None = None

    def __post_init__(self) -> None:
        """Reject incremental options on a table with no cursor or key."""
        if self.cursor_column and not self.primary_key:
            msg = (
                f"{self.name}: primary_key is required when cursor_column is set "
                "(incremental loads merge on the primary key)"
            )
            raise ValueError(msg)
        if (self.insert_only or self.max_rows_per_run) and not self.cursor_column:
            msg = (
                f"{self.name}: insert_only and max_rows_per_run need a "
                "cursor_column (both apply to incremental loads)"
            )
            raise ValueError(msg)

    @property
    def write_disposition(self) -> str:
        """``append`` or ``merge`` for an incremental table, else ``replace``."""
        if not self.cursor_column:
            return "replace"
        return "append" if self.insert_only else "merge"


@dataclass(frozen=True)
class DatabaseSourceSpec:
    """Declarative description of one source database.

    Args:
        name: Short source name. Drives the dlt pipeline name, the per-source
            destination prefix, and the ``<NAME>_DB_*`` environment variables.
        raw_table_prefix: Prefix applied to each table name to form the raw
            warehouse table (and Dagster asset) name.
        database: Database name to connect to.
        vault_mount: Vault database secrets-engine mount serving this database,
            e.g. ``postgres-keycloak``. Used by deployed profiles only. A mount
            whose name differs per environment spells it with ``{profile}``,
            e.g. ``postgres-ocw-studio-applications-{profile}``.
        tables: The tables to ingest.
        db_schema: Schema the tables live in, or ``None`` for engines that have
            no named schema.
        vault_role: Vault role to request. Ingestion is read-only, always.
        port: Database port.
        drivername: SQLAlchemy driver.
    """

    name: str
    raw_table_prefix: str
    database: str
    vault_mount: str
    tables: Sequence[DatabaseTable] = field(default_factory=tuple)
    db_schema: str | None = "public"
    vault_role: str = "readonly"
    port: int = 5432
    drivername: str = POSTGRES_DRIVER

    @property
    def env_prefix(self) -> str:
        """Environment-variable prefix for per-deployment overrides."""
        return f"{self.name.upper()}_DB"

    def raw_table_name(self, table: DatabaseTable) -> str:
        """Return the raw warehouse table name for ``table``."""
        return f"{self.raw_table_prefix}{table.name}"

    def schema_for(self, table_name: str) -> str | None:
        """Return the schema ``table_name`` is read from: its own, else the spec's."""
        for table in self.tables:
            if table.name == table_name and table.db_schema:
                return table.db_schema
        return self.db_schema

    def vault_mount_for(self, profile: str) -> str:
        """Return the Vault mount serving this database under ``profile``."""
        return self.vault_mount.format(profile=profile)


def _uses_vault(profile: str) -> bool:
    """Return True when the profile reads a deployed (Vault-backed) database."""
    return profile in config.DEPLOYED_PROFILES


def _connection_url(spec: DatabaseSourceSpec, profile: str) -> URL:
    """Build the connection URL for ``spec`` under ``profile``.

    Deployed profiles omit the username/password — those are injected per
    connection from Vault — and require TLS (see ``_DEPLOYED_TLS_QUERY``).
    """
    host = config.resolve_secret(None, f"{spec.env_prefix}_HOST")
    port = config.resolve_secret(None, f"{spec.env_prefix}_PORT")
    if _uses_vault(profile):
        if not host:
            msg = (
                f"{spec.env_prefix}_HOST is not set. The {profile} deployment must "
                f"pass the {spec.name} database host through from its Pulumi stack "
                "reference."
            )
            raise ValueError(msg)
        return URL.create(
            spec.drivername,
            host=host,
            port=int(port) if port else spec.port,
            database=spec.database,
            query=_DEPLOYED_TLS_QUERY[spec.drivername],
        )
    if host and os.getenv(LOCAL_SOURCES_ONLY_VARIABLE) and not _is_loopback(host):
        msg = (
            f"{spec.env_prefix}_HOST is {host!r}, which is not this machine, and "
            f"{LOCAL_SOURCES_ONLY_VARIABLE} is set. Remove the override from the "
            "environment or .dlt/secrets.toml to read the local-dev database."
        )
        raise ValueError(msg)
    return URL.create(
        spec.drivername,
        username=config.resolve_secret(None, f"{spec.env_prefix}_USERNAME")
        or LOCAL_DEV_USERNAME,
        password=config.resolve_secret(None, f"{spec.env_prefix}_PASSWORD")
        or LOCAL_DEV_PASSWORD,
        host=host or LOCAL_DEV_HOST,
        port=int(port) if port else spec.port,
        database=spec.database,
        # Closing a TLS session through `kubectl port-forward` can reset the pod
        # side of the stream, and kubectl answers a reset by dropping the whole
        # forward ("lost connection to pod"), which fails every other table
        # mid-extract. A host override is some other database, left to libpq.
        query={"sslmode": "disable"}
        if spec.drivername == POSTGRES_DRIVER and not host
        else {},
    )


def _credentials_for(
    spec: DatabaseSourceSpec, profile: str
) -> ConnectionStringCredentials:
    """Return the connection credentials for ``spec`` under ``profile``.

    Wrapped in ``ConnectionStringCredentials`` rather than passed to dlt as a
    bare string: stringifying these anywhere -- a log line, an f-string, a repr
    in a traceback -- yields ``...://user:***@host/db``, where a plain str would
    yield the password. Only ``to_native_representation`` returns it, which is
    what dlt hands to ``create_engine``.

    Deployed profiles carry no password here at all; those are injected per
    connection by ``_vault_credential_injector``. This matters for the local
    and any future non-Vault profile, where ``<PREFIX>_DB_PASSWORD`` is a real
    value rather than the public local-dev default.
    """
    return ConnectionStringCredentials(
        _connection_url(spec, profile).render_as_string(hide_password=False)
    )


def _vault_credential_injector(spec: DatabaseSourceSpec, profile: str) -> Any:  # noqa: ANN401
    """Return an engine adapter that supplies Vault credentials per connection.

    SQLAlchemy's ``do_connect`` event fires when a pooled connection is
    actually opened, so each connection gets credentials that are live *then*
    rather than whenever the pipeline was defined.
    """

    def adapt(engine: Engine) -> Engine:
        @event.listens_for(engine, "do_connect")
        def _inject(
            _dialect: Any,  # noqa: ANN401
            _conn_rec: Any,  # noqa: ANN401
            _cargs: Any,  # noqa: ANN401
            cparams: dict[str, Any],
        ) -> None:
            username, password = vault.read_database_credentials(
                spec.vault_mount_for(profile), spec.vault_role
            )
            cparams["user"] = username
            cparams["password"] = password

        return engine

    return adapt


class EmptyTableLoader(TableLoader):
    """Table loader that yields a zero-row Arrow table when a read returns no rows.

    dlt's loader yields nothing for an empty result, and dlt creates no
    destination table for a resource that produced no data item. The raw table
    for an empty source table then never exists, while the run still succeeds
    and Dagster records the asset as materialized, and the dbt staging model
    that reads it fails on a missing source.

    A zero-row Arrow table counts as a data item, so the table is created with
    its reflected columns. A column whose source type dlt cannot map has no
    type until a row supplies one, so it is absent from a table created empty
    and is added by the first load that reads a row.
    """

    def _convert_result(
        self,
        result: Any,  # noqa: ANN401
        backend_kwargs: dict[str, Any],
    ) -> Iterator[Any]:
        column_names = list(result.keys())
        yielded = False
        for item in super()._convert_result(result, backend_kwargs):
            yielded = True
            yield item
        if not yielded:
            yield row_tuples_to_arrow(
                [],
                columns={
                    name: self.columns.get(name, {"name": name})
                    for name in column_names
                },
                tz=backend_kwargs.get("tz", "UTC"),
            )


def mysql_boolean_adapter(sql_type: TypeEngine[Any]) -> TypeEngine[Any]:
    """Reflect MySQL ``tinyint(1)``, Django's ``BooleanField``, as boolean.

    SQLAlchemy reflects it as ``TINYINT`` and dlt maps that to ``bigint``,
    while the Airbyte MySQL source lands the same columns as ``boolean``
    (e.g. production raw__mitx__openedx__mysql__student_courseenrollment
    .is_active). Downstream models union them with boolean columns from other
    sources, which fails on a ``bigint``. MariaDB keeps the display width the
    match depends on.

    :param sql_type: The reflected column type.

    :returns: ``Boolean`` for ``tinyint(1)``, the reflected type otherwise.
    :rtype: TypeEngine
    """
    if isinstance(sql_type, mysql.TINYINT) and sql_type.display_width == 1:
        return Boolean()
    return sql_type


def mysql_table_adapter(table: Table) -> Table:
    """Read MySQL ``double`` and ``real`` as floats, then drop nullability.

    Django's ``FloatField`` is a MySQL ``double``, which SQLAlchemy's MySQL
    dialect reflects with ``asdecimal=True``: the select it runs returns each
    value as a ``Decimal`` rounded to 10 fractional digits. dlt maps only
    ``Numeric`` types, which ``Float`` no longer subclasses in SQLAlchemy 2.1,
    so the column takes its type from those values, ``decimal(38, 9)``, and
    the load fails on the first value with more digits (e.g.
    courseware_studentmodule.grade). The column type has to change on the
    reflected table, which dlt both selects from and maps; a type adapter only
    reaches the mapping, and the values would still be rounded. Airbyte lands
    these columns as ``double``.

    :param table: The reflected table.

    :returns: The table, its float columns retyped, every column nullable.
    :rtype: Table
    """
    for column in table.columns:
        if isinstance(column.type, (mysql.DOUBLE, mysql.REAL)):
            column.type = Numeric(asdecimal=False)
    return remove_nullability_adapter(table)


def json_as_text_query_adapter(query: Select[Any], table: Table) -> Select[Any]:
    """Select JSON columns as their stored text.

    The drivers hand a JSON value to dlt parsed (psycopg2 decodes ``jsonb``,
    SQLAlchemy's MySQL and SQLite JSON types ``json.loads`` theirs), and
    dlt 1.32's pyarrow backend reads a chunk of dicts as one Arrow struct. Every
    row then carries every key any row of the chunk has, with null for its own
    missing ones, e.g. a zero-payment MITx Online ``ecommerce_transaction``
    gained ``"req_amount": null``. Trino's ``json_query(... omit quotes)``
    reads that as the string ``'null'`` where a missing key gave SQL NULL, so
    the staging models' casts and coalesces change meaning. The text is what
    Airbyte landed, and the column keeps dlt's ``json`` type, which the
    reflected table supplies.

    :param query: dlt's select over ``table``.
    :param table: The reflected table.

    :returns: The select, with each JSON column cast to text under its own name.
    :rtype: Select
    """
    return query.with_only_columns(
        *(
            cast(column, Text).label(column.name)
            if isinstance(column.type, JSON)
            else column
            for column in query.selected_columns
        )
    )


def _query_adapter_for(
    table: DatabaseTable,
) -> Callable[[Select[Any], Table], Select[Any]]:
    """Return the table's own query adapter, if any, followed by the JSON cast."""

    def adapt(query: Select[Any], reflected: Table) -> Select[Any]:
        if table.query_adapter:
            query = table.query_adapter(query, reflected)
        return json_as_text_query_adapter(query, reflected)

    return adapt


def build_table_resource(
    spec: DatabaseSourceSpec,
    table: DatabaseTable,
    *,
    profile: str | None = None,
) -> Any:  # noqa: ANN401
    """Return the dlt resource for one table of ``spec``."""
    resolved_profile = profile or config.active_profile()
    raw_name = spec.raw_table_name(table)
    incremental = (
        dlt.sources.incremental(
            table.cursor_column,
            # A capped run must read in cursor order, or it would stop with
            # rows below the cursor it saves still unread.
            row_order="asc" if table.max_rows_per_run else None,
        )
        if table.cursor_column
        else None
    )
    resource = sql_table(
        credentials=_credentials_for(spec, resolved_profile),
        table=table.name,
        schema=spec.schema_for(table.name),
        incremental=incremental,
        chunk_size=table.chunk_size,
        # pyarrow reflects source types faithfully instead of re-inferring them
        # from sampled rows, which keeps the Iceberg schema stable run to run.
        backend="pyarrow",
        table_loader_class=EmptyTableLoader,
        reflection_level="full",
        # No connection until extraction — see the module docstring.
        defer_table_reflect=True,
        # Reflect every column as nullable. A NOT NULL column added upstream
        # would otherwise evolve the Iceberg table with a REQUIRED column, which
        # pyiceberg refuses on a table that holds rows (see
        # config.DLT_LOAD_ID_COLUMN), failing every later load of that table.
        table_adapter_callback=(
            mysql_table_adapter
            if spec.drivername == MYSQL_DRIVER
            else remove_nullability_adapter
        ),
        type_adapter_callback=(
            mysql_boolean_adapter if spec.drivername == MYSQL_DRIVER else None
        ),
        excluded_columns=list(table.excluded_columns) or None,
        query_adapter_callback=_query_adapter_for(table),
        write_disposition=table.write_disposition,
        primary_key=table.primary_key,
        engine_adapter_callback=(
            _vault_credential_injector(spec, resolved_profile)
            if _uses_vault(resolved_profile)
            else None
        ),
    )
    if table.max_rows_per_run:
        resource.add_limit(max_items=table.max_rows_per_run, count_rows=True)
    if table.transform:
        resource.add_map(table.transform)
    return resource.with_name(raw_name).apply_hints(
        table_name=raw_name,
        table_format=config.active_table_format(resolved_profile),
        # Nullable, overriding dlt's required default -- see
        # config.DLT_LOAD_ID_COLUMN for why a required column cannot be added to
        # an Iceberg table that already holds rows.
        columns=config.DLT_LOAD_ID_COLUMN,
    )


def build_database_source(
    spec: DatabaseSourceSpec,
    *,
    tables: Sequence[str] | None = None,
    profile: str | None = None,
) -> Any:  # noqa: ANN401
    """Return the ``@dlt.source`` for ``spec``.

    Args:
        spec: The database source description.
        tables: Optional subset of ``spec.tables`` names to include, for
            targeted local runs.
        profile: Override the active profile (mainly for tests).
    """
    if tables is None:
        selected = list(spec.tables)
    else:
        wanted = set(tables)
        selected = [table for table in spec.tables if table.name in wanted]
    if not selected:
        msg = f"{spec.name}: no tables selected from {tables!r}"
        raise ValueError(msg)

    @dlt.source(name=f"{spec.name}_ingest")
    def _source() -> Generator[Any]:
        for table in selected:
            yield build_table_resource(spec, table, profile=profile)

    return _source()


def pipeline_for(spec: DatabaseSourceSpec) -> dlt.Pipeline:
    """Return the dlt pipeline for ``spec``'s destination."""
    return config.pipeline_for(spec.name)
