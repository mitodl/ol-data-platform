"""Profile-based configuration for ol_dlt pipelines.

This module is the single source of truth for how a pipeline's destination,
dataset, and table format are chosen. It replaces the copy-pasted
``if DAGSTER_ENVIRONMENT in ("qa", "production")`` blocks that used to live in
every source's ``loads.py``.

The active "profile" is a plain (pure-dlt) environment variable, ``DLT_PROFILE``
(default ``dev``). There is no ``dlt.yml`` / dlt+ project manifest — we run
open-source dlt, so the profile is just this env var. The ``data_loading``
Dagster code location maps ``DAGSTER_ENVIRONMENT`` -> ``DLT_PROFILE`` before
importing pipeline factories.

Profiles:
  - dev: the local lake of ol-infrastructure/local-dev (RustFS behind the
    Gravitino Iceberg REST catalog), iceberg, dataset ol_warehouse_local_raw,
    which is the schema the ``starrocks_local`` dbt profile reads sources from
  - ci: local filesystem, parquet, dataset ol_warehouse_ci_raw
  - test: ephemeral tmp filesystem, parquet, dataset ol_warehouse_test_raw
  - qa / production: s3://ol-data-lake-raw-<profile>/<source> with the Glue
    catalog, iceberg, dataset ol_warehouse_<profile>_raw
"""

import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import dlt
from dlt.destinations import filesystem

from ol_dlt import vault

DEFAULT_PROFILE = "dev"

# Profiles that run against a deployed environment: Glue catalog, the raw data
# lake bucket, and credentials from Vault.
DEPLOYED_PROFILES = frozenset({"qa", "production"})

# The profile that writes to the local lake. It keeps the name `dev` and gets no
# `local` beside it, as the StarRocks `dev` env does.
LOCAL_LAKE_PROFILE = "dev"

# Profiles that write Iceberg tables through a catalog.
ICEBERG_PROFILES = DEPLOYED_PROFILES | {LOCAL_LAKE_PROFILE}

# The local lake, as ol-infrastructure's local-dev/infra/modules/lakehouse.py
# and objectstore.py define it. The catalog itself (REST endpoint, object store
# endpoint and keys) is the entry of this name in .dlt/.pyiceberg.yaml.
LOCAL_LAKE_CATALOG = "ol-data-lake-local"
LOCAL_LAKE_BUCKET_ROOT = "s3://ol-data-lake-local/raw"
LOCAL_LAKE_DATASET = "ol_warehouse_local_raw"

# dlt's table_format hint accepts only iceberg/delta/hive/native (NOT "parquet",
# and NOT None per the type stub). "native" means the destination's native format
# — plain parquet files for filesystem — which is what local/test/ci want.
TableFormat = Literal["iceberg", "delta", "hive", "native"]

# Object-store layout shared by every filesystem destination (matches the
# per-source [destination.*] blocks that used to live in .dlt/config.toml).
_LAYOUT = "{table_name}/{load_id}.{file_id}.{ext}"

# `_dlt_load_id` declared NULLABLE, overriding dlt's own definition.
#
# dlt defines the column as `nullable: False` (schema/utils.py dlt_load_id_column)
# and falls back to that definition only when a resource has not declared the
# column itself (extract/extractors.py). The nullability flows straight through
# to the Arrow field (libs/pyarrow.py add_dlt_load_id_column), and dlt evolves an
# Iceberg table with `update.union_by_name(arrow_schema)` -- so a non-nullable
# Arrow field asks pyiceberg to add a REQUIRED column.
#
# pyiceberg refuses that on any table that already holds rows:
#
#     ValueError: Incompatible change: cannot add required column: _dlt_load_id
#
# because format-version 1 and 2 carry no initial-value to backfill existing rows
# with (table/update/schema.py). Every raw table we already load is v2 with rows,
# so leaving dlt's default in place breaks the first load of every existing
# source the moment `add_dlt_load_id` is on. Verified both ways against pyiceberg
# 0.11.1: a nullable Arrow field unions in as optional and leaves existing rows
# null; a non-nullable one is refused.
#
# Nullable is also the honest declaration. Rows written before a unit turned the
# flag on genuinely have no load id, which is why the dbt dedup macro orders
# `NULLS LAST` -- a stamped row wins over an unstamped one.
DLT_LOAD_ID_COLUMN: dict[str, dict[str, Any]] = {
    "_dlt_load_id": {"data_type": "text", "nullable": True, "precision": 64},
}


def with_nullable_load_id(source: Any) -> Any:  # noqa: ANN401
    """Declare `_dlt_load_id` nullable on every resource of ``source``.

    Applied by each source's ``build_source()`` rather than at each resource: a
    source that misses this does not fail at import, it fails on its next load
    against an existing table, which is the failure mode this exists to remove.
    ``tests/test_load_id_column.py`` asserts every source applies it.
    """
    for resource in source.resources.values():
        resource.apply_hints(columns=DLT_LOAD_ID_COLUMN)
    return source


# Schema contract for JSON API sources (mit_climate, mitpe, mit_edx_programs).
# New tables/columns evolve freely — upstream APIs add fields routinely and
# dropping them would be worse than a wider raw table. A TYPE FLIP on an
# existing column is frozen (fails the load loudly) rather than silently
# widening/retyping the column, since dbt casts specific columns downstream and
# a silent retype there corrupts the raw table instead of erroring visibly.
JSON_API_SCHEMA_CONTRACT: dict[str, str] = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}


def active_profile() -> str:
    """Return the active dlt profile from ``DLT_PROFILE`` (default ``dev``)."""
    return os.getenv("DLT_PROFILE", DEFAULT_PROFILE)


def active_table_format(profile: str | None = None) -> TableFormat:
    """Return the table format for the (active) profile.

    ``"iceberg"`` for dev/qa/production, ``"native"`` (plain filesystem parquet)
    for ci/test. Use this in ``@dlt.resource(..., table_format=...)`` so a source
    body never branches on the environment itself.

    Takes an optional explicit ``profile`` for the same reason ``dataset_name``
    and ``bucket_root`` do: a caller that has already resolved a profile (a test,
    or a targeted run) must not have the table format silently resolved from a
    different one via ``DLT_PROFILE``.
    """
    return "iceberg" if (profile or active_profile()) in ICEBERG_PROFILES else "native"


def dataset_name(profile: str | None = None) -> str:
    """Return the dataset (catalog namespace) name for the (active) profile."""
    resolved = profile or active_profile()
    if resolved == LOCAL_LAKE_PROFILE:
        return LOCAL_LAKE_DATASET
    return f"ol_warehouse_{resolved}_raw"


def bucket_root(profile: str | None = None) -> str:
    """Return the destination bucket root (no trailing slash) for the profile.

    qa/production resolve to the raw data lake bucket for that environment.
    dev resolves to a prefix of the local lake's bucket: its catalog and
    credentials belong to that one object store, so nothing overrides it.
    ci/test resolve to a filesystem path, which the ``OL_DLT_BUCKET_URL`` env
    var overrides (the test harness sets it to a per-test tmp dir).
    """
    resolved = profile or active_profile()
    if resolved in DEPLOYED_PROFILES:
        return f"s3://ol-data-lake-raw-{resolved}"
    if resolved == LOCAL_LAKE_PROFILE:
        return LOCAL_LAKE_BUCKET_ROOT
    override = os.getenv("OL_DLT_BUCKET_URL")
    if override:
        return override.rstrip("/")
    if resolved == "test":
        return Path(tempfile.gettempdir(), "ol_dlt_test").as_uri()
    return "file:///tmp/.dlt/data"


def destination_for(source_name: str, profile: str | None = None) -> Any:  # noqa: ANN401
    """Build the filesystem destination for ``source_name`` under the profile.

    Each source gets an isolated ``<bucket_root>/<source_name>`` prefix, matching
    the per-source destination isolation that used to be enumerated in
    ``.dlt/config.toml``.

    The local lake's destination carries its object store credentials, and
    those are also what selects its catalog: see ``ol_dlt.local_lake``.
    """
    options: dict[str, Any] = {}
    if (profile or active_profile()) == LOCAL_LAKE_PROFILE:
        # Imported here because local_lake reads this module's constants.
        from ol_dlt.local_lake import object_store_credentials  # noqa: PLC0415

        options["credentials"] = object_store_credentials()
    return filesystem(
        bucket_url=f"{bucket_root(profile)}/{source_name}",
        layout=_LAYOUT,
        **options,
    )


def pipeline_for(
    source_name: str,
    *,
    pipeline_name: str | None = None,
    profile: str | None = None,
) -> dlt.Pipeline:
    """Return a ``dlt.pipeline`` bound to the active profile's destination.

    This is the factory that every source's module-level pipeline instance is
    built from, replacing the per-``loads.py`` destination/dataset branching.

    Args:
        source_name: Logical source name; also the per-source bucket prefix.
        pipeline_name: dlt pipeline name (defaults to ``source_name``).
        profile: Override the active profile (mainly for tests).
    """
    return dlt.pipeline(
        pipeline_name=pipeline_name or source_name,
        destination=destination_for(source_name, profile),
        dataset_name=dataset_name(profile),
        progress="log",
    )


def start_from_env(env_var: str) -> datetime | None:
    """Return the ISO 8601 time in ``env_var``, or None when it is unset.

    A source's configurable first-load start point. The time must carry a UTC
    offset, because a naive one would be read in the container's local zone.

    :param env_var: The environment variable to read.
    :returns: The time, or None when the variable is unset or empty.
    :rtype: datetime | None
    """
    raw = os.getenv(env_var)
    if not raw:
        return None
    start = datetime.fromisoformat(raw)
    if start.tzinfo is None:
        msg = f"{env_var} needs a UTC offset, got {raw!r}"
        raise ValueError(msg)
    return start


def resolve_secret(explicit: str | None, env_var: str) -> str | None:
    """Resolve a credential lazily: explicit value, else ``env_var``.

    Looks ``env_var`` up via ``dlt.secrets`` (not ``os.getenv``) so the value is
    resolved through dlt's standard config providers (env, secrets.toml, vault)
    and marked as secret, which redacts it from dlt's run traces and logs.

    Call this inside a resource body (not at import) so a module imports cleanly
    when secrets are absent in local development.
    """
    return explicit if explicit is not None else dlt.secrets.get(env_var)


def require_secrets(**named_values: str | None) -> dict[str, str]:
    """Return ``named_values`` if all are truthy, else raise a clear error.

    Centralizes the "resolve credentials lazily, fail loudly if missing" pattern
    that each authenticated source used to inline.
    """
    missing = [name for name, value in named_values.items() if not value]
    if missing:
        msg = f"Missing required credentials: {', '.join(missing)}"
        raise ValueError(msg)
    return {name: value for name, value in named_values.items() if value is not None}


def deployed_or_local_secret(  # noqa: PLR0913
    explicit: str | None,
    env_var: str,
    *,
    vault_mount: str,
    vault_path: str,
    vault_key: str,
    kv_version: int = 1,
) -> str:
    """Resolve a credential from Vault when deployed, else ``explicit`` or ``env_var``.

    Deployed profiles ignore ``explicit`` and the environment, so a stray env
    var can't stand in for the managed secret. Raises naming ``env_var`` when
    the value is absent or empty either way.
    """
    if active_profile() in DEPLOYED_PROFILES:
        value: str | None = vault.read_kv_secret(
            vault_mount, vault_path, kv_version=kv_version
        )[vault_key]
    else:
        value = resolve_secret(explicit, env_var)
    return require_secrets(**{env_var: value})[env_var]


# Minimum fraction of the last successful load's row count a "replace" fetch
# must reach before it's trusted to overwrite the table.
REPLACE_ROW_COUNT_FLOOR = 0.8


def guard_against_replace_truncation(
    resource_name: str, row_count: int, floor_ratio: float = REPLACE_ROW_COUNT_FLOOR
) -> None:
    """Raise if ``row_count`` looks like a truncated fetch, else record it.

    For a fetch-all source on ``write_disposition="replace"``, a transient
    partial failure (e.g. a paginated API returning an empty page early) still
    looks like a successful fetch and would silently truncate the table to
    whatever was collected so far. Call this with the FULL row count *before*
    yielding any rows: it compares against the last successful load's count
    and raises rather than letting the load proceed if the count dropped by
    more than ``floor_ratio``. Recording the new baseline only happens by
    returning normally, and dlt only persists state alongside a load that
    completes successfully — so a raised guard leaves the previously loaded
    table untouched.

    Uses ``dlt.current.source_state()`` under a dedicated key rather than
    ``dlt.current.resource_state()``: dlt resets resource-scoped state for
    every ``write_disposition="replace"`` resource before each extraction (by
    design — replace is meant to be stateless), which would silently discard
    the row-count baseline on every run. Source state isn't subject to that
    reset, so the baseline survives across runs.
    """
    floor_state = dlt.current.source_state().setdefault("_replace_row_count_floor", {})
    last_count = floor_state.get(resource_name)
    if last_count and row_count < last_count * floor_ratio:
        msg = (
            f"{resource_name}: fetched {row_count} rows, below "
            f"{floor_ratio:.0%} of the last successful load's {last_count} "
            "rows -- refusing to replace the table with a likely-truncated "
            "result."
        )
        raise ValueError(msg)
    floor_state[resource_name] = row_count
