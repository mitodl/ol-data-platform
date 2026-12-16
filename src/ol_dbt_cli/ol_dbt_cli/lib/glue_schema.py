"""Read landed table schemas out of AWS Glue.

Split from ``lib.cursor_audit`` so the classification stays pure and
offline-testable: this is the only part that needs credentials, and it is the
only part that cannot be unit-tested without them.

The Glue catalog is used rather than the source database on purpose. What a
loader can key on is constrained by what actually LANDED, not by what the
application's ORM declares -- a column that exists upstream but was never
selected into the connection is not a cursor, and reading Glue needs no source
replica credential.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

DEFAULT_GLUE_DATABASE = "ol_warehouse_production_raw"


@dataclass(frozen=True)
class CatalogEntry:
    """A table's Glue entry: where its Iceberg table lives and its current metadata file."""

    location: str
    metadata_location: str


def columns_by_table(
    database: str = DEFAULT_GLUE_DATABASE,
    *,
    prefixes: Iterable[str] | None = None,
    region: str = "us-east-1",
) -> dict[str, list[str]]:
    """Map raw table name -> its landed column names. See :func:`column_types_by_table`."""
    return {
        table: list(columns)
        for table, columns in column_types_by_table(database, prefixes=prefixes, region=region).items()
    }


def column_types_by_table(
    database: str = DEFAULT_GLUE_DATABASE,
    *,
    prefixes: Iterable[str] | None = None,
    region: str = "us-east-1",
) -> dict[str, dict[str, str]]:
    """Map raw table name -> its landed columns, in order, with their Glue types.

    ``prefixes`` narrows the scan with a Glue expression per prefix, which is
    much cheaper than listing a 2,000-table database when only a few units are
    of interest. Omitted, the whole database is read.

    boto3 is imported here rather than at module scope so that importing this
    module -- which ``ol-dbt`` does at startup to register the command -- does
    not pull boto3 in for every other subcommand.
    """
    import boto3  # noqa: PLC0415

    client = boto3.client("glue", region_name=region)
    paginator = client.get_paginator("get_tables")
    expressions = [f"{p}.*" for p in prefixes] if prefixes else [None]

    out: dict[str, dict[str, str]] = {}
    for expression in expressions:
        kwargs = {"DatabaseName": database}
        if expression:
            kwargs["Expression"] = expression
        for page in paginator.paginate(**kwargs):
            for table in page["TableList"]:
                storage = table.get("StorageDescriptor") or {}
                out[table["Name"]] = {column["Name"]: column.get("Type", "") for column in storage.get("Columns", [])}
    return out


def catalog_entries(database: str, tables: Iterable[str], *, region: str = "us-east-1") -> dict[str, CatalogEntry]:
    """Return the Glue entries of the named tables that exist in a database.

    :param database: The Glue database.
    :param tables: The table names to look up.
    :param region: The AWS region.
    :returns: Each existing table's location and Iceberg metadata location, by name.
        A name with no entry is left out.
    :rtype: dict[str, CatalogEntry]
    """
    import boto3  # noqa: PLC0415

    client = boto3.client("glue", region_name=region)
    out: dict[str, CatalogEntry] = {}
    for name in tables:
        try:
            table = client.get_table(DatabaseName=database, Name=name)["Table"]
        except client.exceptions.EntityNotFoundException:
            continue
        out[name] = CatalogEntry(
            location=table["StorageDescriptor"]["Location"],
            metadata_location=table["Parameters"]["metadata_location"],
        )
    return out


def delete_catalog_entries(database: str, tables: Iterable[str], *, region: str = "us-east-1") -> None:
    """Remove tables' Glue entries. Their Iceberg metadata and data files stay in S3.

    :param database: The Glue database.
    :param tables: The table names to remove.
    :param region: The AWS region.
    """
    import boto3  # noqa: PLC0415

    client = boto3.client("glue", region_name=region)
    for name in tables:
        client.delete_table(DatabaseName=database, Name=name)
