"""Load and validate the ingestion inventory.

The inventory declares what we load: one file per `(deployment, layer)` unit under
``ingestion/inventory/units/``, keyed exactly as RFC 12711 §3 fixes it. See
``docs/specs/INGESTION_INVENTORY_SPEC.md`` §3 for the entry shape and the rules
enforced here.

This module deliberately imports neither dbt nor duckdb. Phase 2 of the Airbyte→dlt
migration builds dlt sources in a separately packaged Dagster code location, which
must be able to read the inventory without acquiring a dbt toolchain — keeping the
imports narrow now is what makes that a move rather than a rewrite.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

from ol_dbt_cli.lib import git_utils
from ol_dbt_cli.lib.validation import Severity, ValidationReport
from ol_dbt_cli.lib.yaml_load import load_yaml

CHECK = "inventory"
REMOVAL_CHECK = "inventory_removal"
RECONCILE_CHECK = "inventory_reconcile"

DEFAULT_INVENTORY_DIR = Path("ingestion/inventory")
UNITS_SUBDIR = "units"
SCHEMA_PATH = Path("schema") / "unit.schema.json"
RETIRED_SCHEMA_PATH = Path("schema") / "retired.schema.json"
VOCABULARY_FILENAME = "vocabulary.yml"
RETIRED_FILENAME = "retired.yml"

DAGSTER_SELECTOR_SUFFIX = "s3 data lake"
INCREMENTAL_PREFIX = "incremental"
XMIN_REPLICATION = "xmin"
MIRROR_STRATEGY = "mirror"
INGEST_STRATEGY = "ingest"
LOCAL_INGEST_STRATEGY = INGEST_STRATEGY
AIRBYTE_LOADER = "airbyte"
DLT_LOADER = "dlt"
# `dlt.staging`: build the unit's staging after each load (lakehouse
# dlt_staging_automation_sensor) instead of once a day.
DLT_STAGING_AFTER_LOAD = "after_load"
HOURS_PER_DAY = 24
DAGSTER_LOADER = "dagster"

# The raw-metadata column a staging model can order by to pick the newest copy
# of a record key. Resolved per raw table, because one dbt source mixes tables
# from units with different loaders and edxorg alone nests three of them.
#
# Airbyte's current destination writes `_airbyte_extracted_at`, and every
# Airbyte table in the inventory now takes that default. The declaration seam
# stays because the departures are not loader-shaped: edxorg/mysql is an
# Airbyte unit ordering by `_file_modified_at`, and a dbt source mixes tables
# from units with different loaders (INGESTION_INVENTORY_SPEC.md §1.2).
AIRBYTE_METADATA_COLUMN = "_airbyte_extracted_at"

# dlt stamps each row with the load package id once
# `normalize.parquet_normalizer.add_dlt_load_id` is on, which ol_dlt enables for
# every pipeline in src/ol_dlt/.dlt/config.toml. That config lands ahead of this
# map and its first load has to be confirmed to stamp the column, because
# resolving to a column no load has written is the failure this whole seam
# exists to end. It is
# `str(increasing_precise_time())` and dlt guarantees it increases over time for
# a given schema/destination/dataset, so "highest load id wins" is a valid
# latest-version ordering — the same shape as Airbyte's extracted-at column.
#
# `_dlt_id` is deliberately NOT the answer: on the pyarrow backend every ol_dlt
# source uses, it is a random per-row value. dlt's deterministic key_hash and
# row_hash variants exist only in the relational (dict) normalizer, and the
# arrow path carries an explicit TODO saying so.
#
# A dlt unit whose tables predate the flag has no such column yet, and declares
# `raw_metadata_column: null` until its first load stamps one. That is the
# inventory recording reality rather than this map guessing at it.
#
# dagster units get None and stay there: those tables come from bespoke asset
# pipelines under dg_projects/, not from a loader that stamps anything.
DLT_METADATA_COLUMN = "_dlt_load_id"

LOADER_METADATA_COLUMNS: dict[str, str | None] = {
    AIRBYTE_LOADER: AIRBYTE_METADATA_COLUMN,
    DLT_LOADER: DLT_METADATA_COLUMN,
    DAGSTER_LOADER: None,
}

# The lake a dbt build reads raw tables from. `loader` records what loads
# production. A unit migrating to dlt runs its `dlt:` source in the other lakes
# first, so in a lake whose strategy is `ingest` its tables carry dlt's column
# and not the production loader's (RFC 12711 step 8: QA staging failed ordering
# a dlt-loaded table by `_airbyte_extracted_at`).
PRODUCTION_LAKE = "production"
DLT_FIRST_LAKES = ("qa", "local")
# Which Airbyte deployment a connection belongs to when it does not say.
# Units written before connections carried `environment` describe the
# production workspace, the only one the generator could reach.
DEFAULT_ENVIRONMENT = "production"


@dataclass
class Unit:
    """One parsed unit file, kept as plain data plus where it came from."""

    path: Path
    data: dict[str, Any]

    @property
    def key(self) -> str:
        return f"{self.data.get('deployment', '?')}/{self.data.get('layer', '?')}"

    # Both accessors tolerate the wrong type rather than assuming the schema has
    # already passed: they are read while reporting on units that failed it, and
    # a hand-edited `tables: 3` should produce a schema error, not a TypeError.

    @property
    def tables(self) -> list[dict[str, Any]]:
        tables = self.data.get("tables")
        return tables if isinstance(tables, list) else []

    @property
    def connections(self) -> list[dict[str, Any]]:
        airbyte = self.data.get("airbyte")
        connections = airbyte.get("connections") if isinstance(airbyte, dict) else None
        return connections if isinstance(connections, list) else []


@dataclass
class Vocabulary:
    deployments: set[str] = field(default_factory=set)
    layers: set[str] = field(default_factory=set)


def load_vocabulary(inventory_dir: Path) -> Vocabulary:
    path = inventory_dir / VOCABULARY_FILENAME
    if not path.exists():
        msg = f"No vocabulary at {path}"
        raise FileNotFoundError(msg)
    raw = load_yaml(path.read_text()) or {}
    return Vocabulary(
        deployments=set(raw.get("deployments") or []),
        layers=set(raw.get("layers") or []),
    )


def load_units(inventory_dir: Path) -> list[Unit]:
    """Read every unit file, sorted by path so findings are reported stably."""
    units_dir = inventory_dir / UNITS_SUBDIR
    if not units_dir.exists():
        return []
    units = []
    for path in sorted(units_dir.glob("*.yml")):
        parsed = load_yaml(path.read_text())
        units.append(Unit(path=path, data=parsed if isinstance(parsed, dict) else {}))
    return units


def _load_schema(inventory_dir: Path) -> Draft202012Validator:
    return Draft202012Validator(json.loads((inventory_dir / SCHEMA_PATH).read_text()))


def _check_shape(unit: Unit, validator: Draft202012Validator, report: ValidationReport) -> bool:
    """Validate against the JSON Schema. Returns False if the unit is unusable."""
    # Paths mix property names and array indices, so stringify before sorting:
    # comparing an int to a str raises rather than ordering.
    errors = sorted(
        validator.iter_errors(unit.data),
        key=lambda e: [str(part) for part in e.absolute_path],
    )
    for error in errors:
        location = "/".join(str(part) for part in error.absolute_path) or "(root)"
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"{unit.path.name}: {location} {error.message}",
        )
    return not errors


def _check_vocabulary(unit: Unit, vocabulary: Vocabulary, report: ValidationReport) -> None:
    deployment = unit.data.get("deployment")
    layer = unit.data.get("layer")
    if deployment not in vocabulary.deployments:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"deployment {deployment!r} is not in vocabulary.yml",
            "Add it there if the deployment is real; the vocabulary is the "
            "controlled list precisely so a typo cannot invent one.",
        )
    if layer not in vocabulary.layers:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"layer {layer!r} is not in vocabulary.yml",
        )


def _check_strategies(unit: Unit, report: ValidationReport) -> None:
    """RFC 12711 §3's three rules."""
    strategies = unit.data.get("strategies") or {}

    # `local: mirror` is rejected by the JSON Schema enum; this catches the
    # second rule, which the schema cannot express. dlt is the only supported
    # local ingest target, so the rule keys on the unit naming a dlt source and
    # not on `loader`: `loader` records what loads production, and a source is
    # built and run locally before production is cut over to it (spec §10.1).
    # Reading the rule as "bans Airbyte" would let a `dagster` unit declare a
    # local path that nothing supports.
    if strategies.get("local") == LOCAL_INGEST_STRATEGY and DLT_LOADER not in unit.data:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            "strategies.local is `ingest` but the unit names no dlt source",
            "dlt is the only supported local ingest target: Airbyte cannot run in k3d, "
            "and no other loader has a local path (RFC 12711 §3). Add a `dlt:` block "
            "naming the unit's source under ol_dlt.sources.",
        )

    # RFC 12711 Option 3: a scoped unit is ingested from the QA deployment, a
    # singleton has no QA deployment and is mirrored from production or omitted.
    qa = strategies.get("qa")
    scope = unit.data.get("scope")
    if (scope, qa) in {("scoped", MIRROR_STRATEGY), ("singleton", "ingest")}:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"strategies.qa is `{qa}` but the unit is {scope}",
            "A scoped unit has a QA deployment to ingest from, and mirroring production rows into "
            "QA breaks joins on environment-scoped identity. A singleton has no QA deployment.",
        )

    mirrors = MIRROR_STRATEGY in strategies.values()
    declared = "mirror_max_age_days" in unit.data
    if mirrors and not declared:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            "a strategy is `mirror` but mirror_max_age_days is not set",
            "No default: a stale mirror has to fail against a number somebody chose.",
        )
    if declared and not mirrors:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            "mirror_max_age_days is set but no strategy is `mirror`",
        )


def _check_loader_block(unit: Unit, report: ValidationReport) -> None:
    loader = unit.data.get("loader")
    # An Airbyte-loaded unit may also carry `dlt:`. That is the state between
    # the unit's dlt source being built and production being cut over to it,
    # and it is what lets the unit declare `local: ingest` in the meantime.
    allowed = {AIRBYTE_LOADER: {AIRBYTE_LOADER}, DLT_LOADER: {DLT_LOADER, AIRBYTE_LOADER}}
    for name, loaders in allowed.items():
        present = name in unit.data
        if present and loader not in loaders:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"`{name}:` is present but loader is {loader!r}",
            )
        if loader == name and not present:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"loader is {loader!r} but there is no `{name}:` block",
            )


def _check_staging_cadence(unit: Unit, report: ValidationReport) -> None:
    """Require after-load staging of a dlt-built unit Airbyte syncs more often than daily.

    Once a unit is ``loader: dlt``, nothing builds its staging but
    ``non_airbyte_staging_daily`` (once a day) unless ``dlt.staging:
    after_load`` hands it to lakehouse's dlt_staging_automation_sensor. The
    cutover change removes the ``airbyte:`` block that records the sync
    interval, so the setting has to be in place while the interval is still
    here to check it against.
    """
    dlt = unit.data.get("dlt")
    if not isinstance(dlt, dict) or dlt.get("staging") == DLT_STAGING_AFTER_LOAD:
        return
    # A paused connection counts: its interval is the cadence the unit returns
    # to, and step 1 of the cutover recipe pauses every connection before the
    # change that removes the block.
    faster = sorted(
        connection["name"]
        for connection in unit.connections
        if connection.get("environment", DEFAULT_ENVIRONMENT) == "production"
        and isinstance(connection.get("sync_interval_hours"), int)
        and connection["sync_interval_hours"] < HOURS_PER_DAY
    )
    if faster:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"production syncs more often than daily ({', '.join(faster)}) but `dlt.staging` is not "
            f"`{DLT_STAGING_AFTER_LOAD}`, so its staging would drop to daily at the dlt cutover",
        )


def local_ingest_sources(units: list[Unit]) -> dict[str, str]:
    """Return the dlt source module of each unit a local run can ingest.

    :param units: The inventory units.
    :returns: ``deployment/layer`` to ``ol_dlt.sources.<name>``, for the units
        whose ``strategies.local`` is ``ingest``.
    :rtype: dict[str, str]
    """
    return {
        unit.key: str(unit.data[DLT_LOADER]["source_module"])
        for unit in units
        if unit.data["strategies"]["local"] == LOCAL_INGEST_STRATEGY
    }


def _check_tables(unit: Unit, report: ValidationReport) -> None:
    prefix = unit.data.get("table_prefix", "")
    airbyte = unit.data.get("airbyte")
    rides_xmin = isinstance(airbyte, dict) and airbyte.get("replication_method") == XMIN_REPLICATION
    for table in unit.tables:
        raw_table = table.get("raw_table", "")
        if prefix and not raw_table.startswith(prefix):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} does not start with the unit's table_prefix {prefix!r}",
            )
        sync_mode = table.get("sync_mode", "")
        if sync_mode.startswith(INCREMENTAL_PREFIX) and not table.get("cursor_field") and not rides_xmin:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} is {sync_mode} but declares no cursor_field",
                "An incremental stream with no cursor rides the source-defined one, "
                "and nothing on this unit says what that is.",
            )

    if rides_xmin and (riders := [t for t in unit.tables if _is_cursorless_incremental(t)]):
        # Reported once per unit, not once per table. `replication_method: xmin`
        # already says these ride the source-defined cursor (§3.4), so a
        # per-table error would be the same fact 514 times over — and writing a
        # cursor_field to silence it would invent config Airbyte does not hold,
        # which is exactly what breaks step 5's empty-preview import.
        report.add(
            CHECK,
            Severity.WARNING,
            unit.key,
            f"{len(riders)} incremental stream(s) ride xmin, which dlt cannot reproduce",
            "Each needs a replacement cursor column, or a decision to re-read the "
            "table whole, before dlt can take over this unit. That choice belongs "
            "on the dlt source (`DatabaseTable.cursor_column`), not in a "
            "`cursor_field` here, which the drift check compares against Airbyte. "
            "Independently, source-postgres 3.8+ refuses xmin outright on any "
            "database that has ever wrapped around. See "
            "INGESTION_INVENTORY_SPEC.md §3.4.",
        )


_SET_OPERATOR = re.compile(r"\b(union|intersect|except|minus)\b", re.IGNORECASE)

MIRROR_WHERE_VIOLATION = "contains `;` or a set operator"
"""Shared between `inventory validate` and the renderer so both report the same reason."""


def mirror_where_is_a_statement(where: str | None) -> bool:
    """Report whether `mirror.where` is more than the predicate it is spliced in as.

    Lives here rather than in `lib.qa_mirror` so `render_mirror` can call it
    too: the mirror asset loads the inventory directly and never runs
    `validate_inventory`, so a check that existed only on the CLI path would
    let a `UNION` reach the CTAS and append production columns the allowlist
    leaves out.
    """
    if not where:
        return False
    return ";" in where or bool(_SET_OPERATOR.search(where))


def _check_mirror(unit: Unit, report: ValidationReport) -> None:
    """Rules on the per-table `mirror:` block the QA mirror asset executes (QA_DATA_TOPOLOGY_SPEC.md §8)."""
    mirrored_in_qa = (unit.data.get("strategies") or {}).get("qa") == MIRROR_STRATEGY
    for table in unit.tables:
        mirror = table.get("mirror")
        if mirror is None:
            continue
        raw_table = table.get("raw_table", "")
        if not mirrored_in_qa:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} declares `mirror:` but the unit's strategies.qa is not `mirror`",
                "Nothing would execute it, and a scoped unit must never have production rows copied into QA.",
            )
        # The dedup macro resolves this column from the inventory rather than
        # naming it in the model, so no SQL analysis sees the read. A mirror that
        # drops it breaks every staging model deduplicating the table.
        metadata_column = raw_metadata_column(unit, table)
        metadata_columns = [metadata_column] if isinstance(metadata_column, str) else metadata_column or []
        for column in metadata_columns:
            if column not in mirror["columns"]:
                report.add(
                    CHECK,
                    Severity.ERROR,
                    unit.key,
                    f"{raw_table}'s mirror drops its raw metadata column {column!r}",
                    "deduplicate_raw_table orders by it. Add it as `copy`, or correct the table's "
                    "raw_metadata_column if the table does not carry it.",
                )
        if mirror_where_is_a_statement(mirror.get("where", "")):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table}'s mirror.where {MIRROR_WHERE_VIOLATION}",
                "It is one predicate spliced into a CREATE TABLE AS SELECT. A UNION there could "
                "read production columns the allowlist leaves out.",
            )


def _is_cursorless_incremental(table: dict[str, Any]) -> bool:
    return str(table.get("sync_mode", "")).startswith(INCREMENTAL_PREFIX) and not table.get("cursor_field")


def _check_connections(unit: Unit, report: ValidationReport) -> None:
    if unit.data.get("loader") != AIRBYTE_LOADER:
        return
    dagster_visible = unit.data.get("dagster_visible", True)
    # Joined on the stream NAME, not on `table_prefix + name`: `raw_table` is
    # declared per table and need not be the concatenation, so rebuilding it
    # here would invent disagreements that are not the author's error.
    declared = {str(table.get("name", "")) for table in unit.tables}

    # Counted per environment, not per unit. Each environment runs its own
    # Airbyte against its own lake, so the same stream appearing in a production
    # and a QA connection is the normal case for a unit that is ingested in
    # both — the collision this guards against is two connections in the SAME
    # environment writing one raw table.
    carried_by_environment: dict[str, dict[str, int]] = defaultdict(dict)
    for connection in unit.connections:
        name = connection.get("name", "")
        environment = str(connection.get("environment", DEFAULT_ENVIRONMENT))
        if dagster_visible and not name.lower().endswith(DAGSTER_SELECTOR_SUFFIX):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"connection {name!r} does not end with {DAGSTER_SELECTOR_SUFFIX!r}",
                "Dagster's connection_selector_fn drops it, so its tables would "
                "never materialize. Set dagster_visible: false if that is intended.",
            )
        counts = carried_by_environment[environment]
        for stream in connection.get("streams") or []:
            counts[str(stream)] = counts.get(str(stream), 0) + 1

    # The declared/carried reconciliation below is a union across environments:
    # `tables` states the unit's contract, and an environment whose connection
    # is disabled or predates a schema change legitimately carries fewer
    # streams. Only a stream no environment carries is an error.
    carried = {stream for counts in carried_by_environment.values() for stream in counts}

    for stream in sorted(declared - carried):
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"table {stream!r} is declared but no connection carries that stream",
        )
    for stream in sorted(carried - declared):
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"a connection carries stream {stream!r} but the unit declares no such table",
        )
    for environment, counts in sorted(carried_by_environment.items()):
        for stream, count in sorted(counts.items()):
            if count > 1:
                report.add(
                    CHECK,
                    Severity.ERROR,
                    unit.key,
                    f"stream {stream!r} is carried {count} times by {environment} connections in this unit",
                    "Whether that is two connections or one connection listing the "
                    "stream twice, both writes land in the same raw table.",
                )

    # The renderer joins a connection's stream name to its table entry to find
    # the stream's `namespace` (§6.2), so the name has to identify one table.
    # Two same-named streams in different source namespaces cannot be expressed
    # here — and they could not be loaded either: `raw_table` is prefix + name,
    # so Airbyte would write both into one destination table.
    names = Counter(str(table.get("name", "")) for table in unit.tables)
    for name, count in sorted(names.items()):
        if count > 1:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"stream name {name!r} is declared by {count} tables in this unit",
                "Stream name must identify one table, since that is how a "
                "connection's `streams` entry resolves to its namespace.",
            )


def _check_cross_unit(units: list[Unit], report: ValidationReport) -> None:
    """Check the invariants that give every raw table exactly one owner (§3.3 rule 8)."""
    # Nested prefixes are allowed. The rule that used to forbid them was a proxy
    # for "a raw table maps to two units", which `seen_tables` below enforces
    # directly — and §1.1 fixed that raw tables are declared, never parsed, so a
    # prefix documents a unit rather than routing to it. The proxy was strictly
    # stronger than the invariant and made real deployments unexpressible:
    # edxorg's raw namespace nests three loaders, with dlt's
    # `raw__edxorg__s3__tables__` sitting inside Airbyte's `raw__edxorg__s3__`.
    seen_keys: dict[str, Path] = {}
    seen_tables: dict[str, str] = {}
    for unit in units:
        if unit.key in seen_keys:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"(deployment, layer) is already defined by {seen_keys[unit.key].name}",
            )
        # setdefault, not assignment: with three units sharing a key, the third
        # should point at the original, not at the second duplicate.
        seen_keys.setdefault(unit.key, unit.path)
        for table in unit.tables:
            raw_table = table.get("raw_table", "")
            if raw_table in seen_tables:
                report.add(
                    CHECK,
                    Severity.ERROR,
                    unit.key,
                    f"{raw_table} is also declared by {seen_tables[raw_table]}",
                )
            seen_tables.setdefault(raw_table, unit.key)


def _check_history(unit: Unit, report: ValidationReport) -> None:
    """Check the raw history settings the snapshot generator reads (§11)."""
    undeclared = [
        table for table in unit.tables if history_in_scope(table) and "absence" not in (table.get("history") or {})
    ]
    if undeclared and history_absence(unit) is None:
        report.add(
            CHECK,
            Severity.ERROR,
            unit.key,
            f"{len(undeclared)} table(s) are in history scope but neither they nor the unit "
            "state a history.absence (the unit states no history.absence)",
            "Only a database unit defaults to `deleted`. Say whether a record that stops "
            "appearing in this source was deleted (`deleted`) or only aged out of what the "
            "source returns (`aged_out`), on the unit or on each table.",
        )

    names = {str(table.get("name")) for table in unit.tables}
    history = unit.data.get("history")
    markers = history.get("markers", []) if isinstance(history, dict) else []
    for marker in markers:
        if unknown := sorted(set(marker.get("tables", [])) - names):
            report.add(
                CHECK, Severity.ERROR, unit.key, f"history marker at {marker.get('at')} names unknown tables {unknown}"
            )
    if keyset_lakes(unit):
        try:
            has_keysets = bool(keyset_tables([unit]))
        except RenderError as error:
            report.add(CHECK, Severity.ERROR, unit.key, str(error))
            has_keysets = True
        if not has_keysets:
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                "history.keyset_lakes is set but the unit has no keyset tables",
                "Only a database unit's incremental_deduped_history tables in history scope get a keyset.",
            )

    for table in unit.tables:
        raw_table = table.get("raw_table", "")
        settings = table.get("history")
        if history_candidate(table) and not table.get("primary_key"):
            report.add(
                CHECK,
                Severity.INFO,
                unit.key,
                f"{raw_table} is left out of raw history because it declares no primary_key",
            )
        keys = table.get("primary_key") or []
        if history_in_scope(table) and any(len(path) != 1 for path in keys):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} is in history scope but its primary key {keys!r} has a nested path",
                "A snapshot keys on columns. Take it out with `history.in_scope: false` and a reason.",
            )
        if not isinstance(settings, dict):
            continue
        configured = sorted(set(settings) - {"in_scope", "reason"})
        if configured and not history_in_scope(table):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} sets history {configured} but is not in history scope",
                "Nothing reads these settings for a table without a snapshot.",
            )
            continue
        if "max_delete_fraction" in settings and settings.get("absence", history_absence(unit)) == "aged_out":
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} sets history.max_delete_fraction but its absence is aged_out",
                "An aged_out snapshot records no deletes, so no guard reads the limit.",
            )
        key_columns = {path[0].lower() for path in keys if path}
        excluded = {column.lower() for column in settings.get("exclude_columns", [])}
        ignored = {column.lower() for column in settings.get("ignore_columns", [])}
        arrays = {column.lower() for column in settings.get("varchar_array_columns", [])}
        if clash := sorted((excluded | ignored) & key_columns):
            report.add(CHECK, Severity.ERROR, unit.key, f"{raw_table} excludes or ignores its key column(s) {clash}")
        if overlap := sorted(excluded & ignored):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} both excludes and ignores {overlap}",
                "An excluded column is not stored, so there is nothing to ignore.",
            )
        if unusable := sorted(arrays & (excluded | key_columns)):
            report.add(
                CHECK,
                Severity.ERROR,
                unit.key,
                f"{raw_table} names {unusable} in varchar_array_columns, but they are excluded or key columns",
                "An excluded column is not stored, and a snapshot cannot key on an array.",
            )


def validate_inventory(inventory_dir: Path, report: ValidationReport) -> list[Unit]:
    """Run every rule over the inventory, adding findings to `report`."""
    vocabulary = load_vocabulary(inventory_dir)
    validator = _load_schema(inventory_dir)
    units = load_units(inventory_dir)

    well_formed = []
    for unit in units:
        if not _check_shape(unit, validator, report):
            # Later rules index into fields the schema just proved absent.
            continue
        _check_vocabulary(unit, vocabulary, report)
        _check_strategies(unit, report)
        _check_loader_block(unit, report)
        _check_staging_cadence(unit, report)
        _check_tables(unit, report)
        _check_mirror(unit, report)
        _check_connections(unit, report)
        _check_history(unit, report)
        well_formed.append(unit)

    # Only well-formed units: two units missing `deployment` both key as `?/?`,
    # and reporting that as a duplicate key blames the wrong thing.
    _check_cross_unit(well_formed, report)
    _check_retired(inventory_dir, well_formed, report)
    return units


# ---------------------------------------------------------------------------
# §7.2 — the graveyard, and the removal/rename check
# ---------------------------------------------------------------------------


def lake_loader(unit: Unit, lake: str) -> str | None:
    """Return the loader that lands the unit's raw tables in ``lake``.

    `loader` describes production. Outside it, a unit that names a `dlt:` source
    and whose strategy for the lake is `ingest` is loaded by that source.
    """
    if lake != PRODUCTION_LAKE and DLT_LOADER in unit.data:
        strategies = unit.data.get("strategies") or {}
        if strategies.get(lake) == INGEST_STRATEGY:
            return DLT_LOADER
    loader = unit.data.get("loader")
    return loader if isinstance(loader, str) else None


def raw_metadata_column(unit: Unit, table: dict[str, Any], lake: str = PRODUCTION_LAKE) -> str | list[str] | None:
    """Resolve the raw-metadata ordering column(s) for one declared table.

    Returns the column name, a list of names in precedence order, or None meaning
    "this table has no metadata column, so do not deduplicate it". Precedence: the
    table's own declaration, then the unit's, then the default of the loader that
    lands the table in ``lake``. A declaration holds in every lake.

    Resolution is per TABLE rather than per source because a dbt source mixes
    tables from units with different loaders — dbt's own `source.loader` is not
    usable for this (INGESTION_INVENTORY_SPEC.md §1.2: `_edxorg_sources.yml`
    says `loader: airbyte` over 18 dlt-produced tables).
    """
    for holder in (table, unit.data):
        if "raw_metadata_column" in holder:
            declared = holder["raw_metadata_column"]
            # `raw_metadata_column: null` is a real answer ("no column"), which
            # is why this tests for the KEY rather than for truthiness.
            return declared if isinstance(declared, (str, list)) else None
    loader = lake_loader(unit, lake)
    return LOADER_METADATA_COLUMNS.get(loader) if loader is not None else None


def raw_metadata_columns(units: list[Unit], lake: str = PRODUCTION_LAKE) -> dict[str, str | list[str] | None]:
    """Map every declared raw table to its metadata column(s) (or None) in ``lake``.

    Keyed on `raw_table`, which §3.3 rule 8 guarantees names exactly one unit,
    so the mapping is unambiguous even where prefixes nest.
    """
    resolved: dict[str, str | list[str] | None] = {}
    for unit in units:
        for table in unit.tables:
            raw_table = table.get("raw_table")
            if isinstance(raw_table, str) and raw_table:
                resolved[raw_table] = raw_metadata_column(unit, table, lake)
    return resolved


def lake_metadata_overrides(units: list[Unit]) -> dict[str, dict[str, str | list[str] | None]]:
    """Per lake, the tables whose metadata column differs from production's."""
    production = raw_metadata_columns(units)
    overrides: dict[str, dict[str, str | list[str] | None]] = {}
    for lake in DLT_FIRST_LAKES:
        differing = {
            raw_table: column
            for raw_table, column in raw_metadata_columns(units, lake).items()
            if column != production[raw_table]
        }
        if differing:
            overrides[lake] = differing
    return overrides


GENERATED_MACRO_NAME = "_raw_metadata_columns"


def render_dbt_metadata_columns(units: list[Unit]) -> str:
    """Render the inventory's metadata-column map as a dbt macro.

    dbt's Jinja cannot read a YAML file, so the inventory has to be projected
    into something the macros can call. A generated macro (rather than a var or
    a seed) is what makes every dbt invocation agree — local, CI and Dagster
    alike — with no runtime plumbing to forget.
    """
    lines = [
        "{#-",
        "    GENERATED FILE - DO NOT EDIT.",
        "",
        "    Regenerate with `ol-dbt inventory metadata-columns --write`; CI fails if",
        "    this file and ingestion/inventory/ disagree.",
        "",
        "    Maps each declared raw table to the column a staging model orders by to",
        "    pick the newest copy of a record key, or a list of columns in precedence",
        "    order. `none` means the table carries no metadata column, so it must not",
        "    be deduplicated.",
        "",
        "    raw_metadata_column_map() is the production lake. A unit whose `dlt:`",
        "    source loads another lake ahead of its production cutover has different",
        "    columns there, listed per lake in raw_metadata_column_lake_overrides().",
        "-#}",
        "{% macro raw_metadata_column_map() %}",
        "    {% do return({",
    ]
    lines += _rendered_entries(raw_metadata_columns(units), indent=8)
    lines += [
        "    }) %}",
        "{% endmacro %}",
        "",
        "{% macro raw_metadata_column_lake_overrides() %}",
        "    {% do return({",
    ]
    for lake, overrides in sorted(lake_metadata_overrides(units).items()):
        lines.append(f"        '{lake}': {{")
        lines += _rendered_entries(overrides, indent=12)
        lines.append("        },")
    lines += ["    }) %}", "{% endmacro %}", ""]
    return "\n".join(lines)


def _rendered_entries(mapping: dict[str, str | list[str] | None], indent: int) -> list[str]:
    lines = []
    for raw_table in sorted(mapping):
        column = mapping[raw_table]
        if column is None:
            rendered = "none"
        elif isinstance(column, str):
            rendered = f"'{column}'"
        else:
            rendered = "[" + ", ".join(f"'{name}'" for name in column) + "]"
        lines.append(f"{' ' * indent}'{raw_table}': {rendered},")
    return lines


def unit_key(data: dict[str, Any]) -> str:
    """Spell the `deployment/layer` key exactly as `Unit.key` spells it."""
    return f"{data.get('deployment', '?')}/{data.get('layer', '?')}"


def load_retired(inventory_dir: Path) -> list[dict[str, Any]]:
    """Read `retired.yml`. A missing file is an empty graveyard, not an error.

    The file is optional so that a fresh checkout of the inventory — or a test
    fixture that only cares about units — does not have to carry one.
    """
    path = inventory_dir / RETIRED_FILENAME
    if not path.exists():
        return []
    raw = load_yaml(path.read_text())
    if not isinstance(raw, dict):
        return []
    entries = raw.get("retired")
    return [entry for entry in entries if isinstance(entry, dict)] if isinstance(entries, list) else []


def retired_pairs(entries: list[dict[str, Any]]) -> set[tuple[str, str]]:
    """`(unit_key, raw_table)` for every table any graveyard entry accounts for."""
    pairs: set[tuple[str, str]] = set()
    for entry in entries:
        key = unit_key(entry)
        for raw_table in entry.get("raw_tables") or []:
            pairs.add((key, str(raw_table)))
    return pairs


def frozen_tables(entries: list[dict[str, Any]], *, modeled_only: bool = False) -> frozenset[str]:
    """Raw tables the graveyard keeps in the raw layer (`frozen: true`, §7.2).

    :param modeled_only: Leave out entries marked `modeled: false`, whose tables
        dbt never read.
    """
    return frozenset(
        str(raw_table)
        for entry in entries
        if entry.get("frozen", False) and (entry.get("modeled", True) or not modeled_only)
        for raw_table in entry["raw_tables"]
    )


def declared_pairs(units: list[Unit]) -> set[tuple[str, str]]:
    """`(unit_key, raw_table)` for every table the inventory currently declares."""
    return {(unit.key, str(table.get("raw_table", ""))) for unit in units for table in unit.tables}


def _check_retired(inventory_dir: Path, units: list[Unit], report: ValidationReport) -> None:
    """Validate `retired.yml`'s shape, and that it does not contradict the units."""
    path = inventory_dir / RETIRED_FILENAME
    if not path.exists():
        return
    schema_path = inventory_dir / RETIRED_SCHEMA_PATH
    raw = load_yaml(path.read_text())
    validator = Draft202012Validator(json.loads(schema_path.read_text()))
    for error in sorted(
        validator.iter_errors(raw),
        key=lambda e: [str(part) for part in e.absolute_path],
    ):
        location = "/".join(str(part) for part in error.absolute_path) or "(root)"
        report.add(CHECK, Severity.ERROR, RETIRED_FILENAME, f"{location} {error.message}")

    live = declared_pairs(units)
    for key, raw_table in sorted(retired_pairs(load_retired(inventory_dir)) & live):
        report.add(
            CHECK,
            Severity.ERROR,
            key,
            f"{raw_table} is retired but the unit still declares it",
            "The graveyard and the units contradict each other. Either the table "
            "is still loaded — drop the retired.yml entry — or it is not, and the "
            "unit entry is what should go.",
        )


@dataclass
class Snapshot:
    """The whole inventory as of one git ref: the units plus the graveyard.

    They travel together because the §7.2 check reads both on both sides of the
    diff — a table may disappear from `units/` in the same commit that adds its
    `retired.yml` entry, and a deleted graveyard entry is itself a finding.
    """

    units: list[Unit] = field(default_factory=list)
    retired: list[dict[str, Any]] = field(default_factory=list)


def load_snapshot(inventory_dir: Path) -> Snapshot:
    return Snapshot(units=load_units(inventory_dir), retired=load_retired(inventory_dir))


def load_snapshot_at_ref(inventory_dir: Path, ref: str, repo_root: Path | None = None) -> Snapshot:
    """Read the inventory as it stood at git *ref*, without touching the worktree.

    Units the branch deleted only exist in the tree, so the file list comes from
    `git ls-tree` rather than from disk. A unit that is unparseable at the base
    ref is skipped rather than raising: the check's job is to report what this
    change removed, and it should not be blocked by a mess somebody else merged.
    """
    units: list[Unit] = []
    for path in sorted(git_utils.list_files_at_ref(inventory_dir / UNITS_SUBDIR, ref, repo_root)):
        if path.suffix != ".yml":
            continue
        content = git_utils.get_file_at_ref(path, ref, repo_root)
        if content is None:
            continue
        try:
            parsed = load_yaml(content)
        except yaml.YAMLError:
            continue
        units.append(Unit(path=path, data=parsed if isinstance(parsed, dict) else {}))

    retired: list[dict[str, Any]] = []
    content = git_utils.get_file_at_ref(inventory_dir / RETIRED_FILENAME, ref, repo_root)
    if content:
        try:
            raw = load_yaml(content)
        except yaml.YAMLError:
            raw = None
        if isinstance(raw, dict) and isinstance(raw.get("retired"), list):
            retired = [entry for entry in raw["retired"] if isinstance(entry, dict)]
    return Snapshot(units=units, retired=retired)


def check_removals(
    previous: Snapshot,
    current: Snapshot,
    report: ValidationReport,
) -> None:
    """Fail on any `(unit, raw_table)` that disappeared without being acknowledged.

    The failure this catches is silent: a dropped entry means the loader simply
    stops loading, with no error anywhere and a dbt model that quietly goes
    stale. A rename is the subtle half — it looks like a delete plus an add, so
    an add-only check waves it through while every downstream model is orphaned.

    Acknowledgement is either a `retired.yml` entry (dated and reasoned) or
    `renamed_from:` on another table in the same unit. Findings here are ERRORs
    and are deliberately not baselineable: unlike a warehouse-shaped finding,
    this one is always fixable by editing text in the same pull request.
    """
    before = declared_pairs(previous.units)
    after = declared_pairs(current.units)

    renames: dict[tuple[str, str], str] = {}
    for unit in current.units:
        for table in unit.tables:
            old = table.get("renamed_from")
            if old:
                renames[unit.key, str(old)] = str(table.get("raw_table", ""))

    graveyard = retired_pairs(current.retired)

    for key, raw_table in sorted(before - after):
        if (key, raw_table) in graveyard:
            continue
        if (key, raw_table) in renames:
            report.add(
                REMOVAL_CHECK,
                Severity.INFO,
                key,
                f"{raw_table} was renamed to {renames[key, raw_table]}",
            )
            continue
        report.add(
            REMOVAL_CHECK,
            Severity.ERROR,
            key,
            f"{raw_table} disappeared from the inventory without acknowledgement",
            "Add it to ingestion/inventory/retired.yml with a date and a reason, "
            "or set `renamed_from: " + raw_table + "` on the entry that replaced it.",
        )

    # A `renamed_from` pointing at a table that did not disappear is either a
    # typo or a leftover from an earlier PR. Left alone it is inert, but it also
    # silently pre-authorises a future removal of the name it holds.
    for (key, old), new in sorted(renames.items()):
        if (key, old) not in before - after:
            report.add(
                REMOVAL_CHECK,
                Severity.WARNING,
                key,
                f"{new} claims `renamed_from: {old}`, but {old} did not disappear in this change",
            )

    # Deleting a graveyard entry is how the record of what we used to load gets
    # lost, so the ratchet runs on retired.yml too.
    for key, raw_table in sorted(retired_pairs(previous.retired) - graveyard):
        report.add(
            REMOVAL_CHECK,
            Severity.ERROR,
            key,
            f"the retired.yml entry for {raw_table} was deleted",
            "Graveyard entries are never removed — the record of what we used to load is the point of the file.",
        )


# ---------------------------------------------------------------------------
# §5 — what the inventory generates
# ---------------------------------------------------------------------------

RENDER_SCHEMA_VERSION = 1


def dagster_group_name(connection_name: str) -> str:
    """Reproduce `OLAirbyteTranslator.get_asset_spec`'s group-name derivation exactly.

    `dg_projects/lakehouse/lakehouse/definitions.py` collapses dashes and
    whitespace to underscores, drops everything else — including Airbyte's
    U+2192 arrow — strips, and lowercases. This has to match character for
    character: the derived name is the key of the sync-interval map, and a miss
    there falls back to 24 hours in silence (§1.3).
    """
    return re.sub(r"[^A-Za-z0-9_]", "", re.sub(r"[-\s]+", "_", connection_name)).strip("_").lower()


class RenderError(Exception):
    """The inventory cannot be rendered, and rendering it anyway would be a lie."""


def _tables_by_stream(unit: Unit) -> dict[str, dict[str, Any]]:
    """Index a unit's tables by stream name.

    `validate` guarantees this is a bijection with the streams the unit's
    connections carry — that is what the connection rules exist for — but
    `render` deliberately does not validate first, so it cannot assume it.
    """
    return {str(table.get("name", "")): table for table in unit.tables}


def _resolve_stream(unit: Unit, by_stream: dict[str, dict[str, Any]], stream: str) -> dict[str, Any]:
    """Find the table a connection's stream refers to, or refuse to render.

    Skipping the stream would be worse than failing. This render is applied to
    production Airbyte: a dropped stream is a connection Pulumi reconfigures to
    stop carrying a table, which is precisely the silent-omission failure the
    inventory exists to end — and it would be silent in a committed JSON file
    that a human reviewed. Better to name the missing declaration and stop.
    """
    table = by_stream.get(stream)
    if table is None:
        msg = (
            f"{unit.path.name}: connection stream {stream!r} in unit {unit.key} matches no "
            f"table in that unit, so there is nothing to render it from. "
            f"Run `ol-dbt inventory validate` — it reports this and everything else wrong with the file."
        )
        raise RenderError(msg)
    return table


def _render_stream(table: dict[str, Any]) -> dict[str, Any]:
    stream: dict[str, Any] = {
        "name": table.get("name"),
        "sync_mode": table.get("sync_mode"),
    }
    if table.get("namespace"):
        stream["namespace"] = table["namespace"]
    if table.get("cursor_field"):
        stream["cursor_field"] = list(table["cursor_field"])
    if table.get("primary_key"):
        # The inventory stores this exactly as `configurations.streams[].primaryKey`
        # does — a list of paths, each path a list of segments — so it round-trips
        # without ambiguity, which is what makes the rendered config comparable
        # with the imported one (§6.4).
        stream["primary_key"] = [list(path) for path in table["primary_key"]]
    if table.get("excluded_columns"):
        # Emitted as the exclusion, not as `selected_fields`. Airbyte wants the
        # complement, and computing it needs the source's discovered schema —
        # which the inventory deliberately does not hold (§2). The consumer
        # complements it against the catalog it already reads.
        stream["excluded_columns"] = list(table["excluded_columns"])
    return stream


def render_airbyte(units: list[Unit]) -> dict[str, Any]:
    """Render the narrow, stable JSON that crosses the boundary into ol-infrastructure.

    Only the Airbyte-relevant fields, and only `loader: airbyte` units: as each
    source migrates to dlt its unit flips `loader`, the renderer stops emitting
    it, and Pulumi removes the connection (§6.5). `schema_version` is what lets
    the YAML keep growing dlt-shaped fields without breaking the consumer (§4).
    """
    rendered = []
    for unit in sorted(units, key=lambda u: u.key):
        if unit.data.get("loader") != AIRBYTE_LOADER:
            continue
        airbyte = unit.data.get("airbyte") or {}
        by_stream = _tables_by_stream(unit)
        entry: dict[str, Any] = {
            "deployment": unit.data.get("deployment"),
            "layer": unit.data.get("layer"),
            "table_prefix": unit.data.get("table_prefix"),
            "source_kind": airbyte.get("source_kind"),
            "connections": [
                {
                    # Carried across the boundary so the consumer can select one
                    # environment's connections. Without it a unit ingested in
                    # both would hand Pulumi -- or a drift check comparing
                    # against one workspace -- the union of two Airbyte
                    # deployments as though it were one.
                    "environment": connection.get("environment", DEFAULT_ENVIRONMENT),
                    "name": connection.get("name"),
                    "status": connection.get("status"),
                    "sync_interval_hours": connection.get("sync_interval_hours"),
                    "dagster_group_name": dagster_group_name(str(connection.get("name", ""))),
                    "streams": [
                        _render_stream(_resolve_stream(unit, by_stream, str(stream)))
                        for stream in connection.get("streams") or []
                    ],
                }
                for connection in unit.connections
            ],
        }
        if airbyte.get("replication_method"):
            entry["replication_method"] = airbyte["replication_method"]
        rendered.append(entry)
    return {
        "schema_version": RENDER_SCHEMA_VERSION,
        "generated_by": "ol-dbt inventory render airbyte",
        "source": "mitodl/ol-data-platform ingestion/inventory",
        "units": rendered,
    }


def render_dagster_intervals(units: list[Unit]) -> dict[str, int]:
    """`group_name -> sync interval in hours`, replacing the hand-maintained literal.

    Keyed on the derived Dagster group name rather than the connection name,
    because that is what `definitions.py` looks the interval up by. Units marked
    `dagster_visible: false` are excluded: Dagster's `connection_selector_fn`
    never sees their connections, so an entry for one is dead weight that reads
    like coverage.

    Paused connections are kept. Dagster leaves a paused connection out of the
    asset graph, and omitting its interval would silently hand it the 24-hour
    default the moment somebody re-enables it.
    """
    intervals: dict[str, int] = {}
    sources: dict[str, str] = {}
    for unit in sorted(units, key=lambda u: u.key):
        if not unit.data.get("dagster_visible", True):
            continue
        for connection in unit.connections:
            name = str(connection.get("name", ""))
            if not name.lower().endswith(DAGSTER_SELECTOR_SUFFIX):
                continue
            hours = connection.get("sync_interval_hours")
            if not isinstance(hours, int):
                continue
            group = dagster_group_name(name)
            if group in intervals and intervals[group] != hours:
                msg = (
                    f"connections {sources[group]!r} and {name!r} both derive the Dagster "
                    f"group {group!r} but disagree on sync_interval_hours "
                    f"({intervals[group]} vs {hours}) — rendering one would silently drop "
                    f"the other's cadence."
                )
                raise RenderError(msg)
            intervals[group] = hours
            sources[group] = name
    return dict(sorted(intervals.items()))


# Layers that are a relational database a keys-only read can reach.
DATABASE_LAYERS = frozenset({"app_postgres", "mysql", "openedx_notes"})
INCREMENTAL_DEDUPED_HISTORY = "incremental_deduped_history"

# The learner-activity tables, left out of raw history (8430c2, 2026-10-09) and
# so out of the keyset sweep (826b18 decision 7): 164M keys a sweep, and staging
# already dedups studentmodule on its natural key.
LEARNER_ACTIVITY_TABLES = frozenset(
    {
        "raw__mitx__openedx__mysql__courseware_studentmodule",
        "raw__mitxonline__openedx__mysql__courseware_studentmodule",
        "raw__xpro__openedx__mysql__courseware_studentmodule",
        "raw__mitx__openedx__mysql__completion_blockcompletion",
        "raw__mitxonline__openedx__mysql__completion_blockcompletion",
        "raw__xpro__openedx__mysql__completion_blockcompletion",
        "raw__mitxonline__openedx__mysql__grades_persistentsubsectiongrade",
    }
)

KEYSET_TABLES_PATH = Path("src/ol_dlt/ol_dlt/keyset/tables.json")
# ol_dlt.keyset.KEYSET_SUFFIX; ol_dlt is not a dependency of this package.
KEYSET_SUFFIX = "__keyset"

# The sync modes whose raw table holds the current state of every key, so a
# snapshot of it is that table's history (8430c2 item 13). Append modes already
# keep every version in raw.
HISTORY_SYNC_MODES = frozenset(
    {"full_refresh_overwrite", "full_refresh_overwrite_deduped", INCREMENTAL_DEDUPED_HISTORY}
)


def history_candidate(table: dict[str, Any]) -> bool:
    """Return True for a table the history scope rule covers, key or not.

    Every modeled table in a replaced or key-deduped sync mode, except the
    learner-activity tables and a table that opts out with `history.in_scope`.
    """
    history = table.get("history")
    opted_out = isinstance(history, dict) and history.get("in_scope") is False
    return (
        bool(table.get("modeled"))
        and table.get("sync_mode") in HISTORY_SYNC_MODES
        and table.get("raw_table") not in LEARNER_ACTIVITY_TABLES
        and not opted_out
    )


def history_in_scope(table: dict[str, Any]) -> bool:
    """Return True for a table that gets a raw history snapshot.

    A candidate without a declared primary key stays out until one is declared:
    a snapshot needs the key to tell a changed record from a new one.
    """
    return history_candidate(table) and bool(table.get("primary_key"))


def history_absence(unit: Unit) -> str | None:
    """Return the unit's absence setting, defaulting a database unit to `deleted`."""
    history = unit.data.get("history")
    declared = history.get("absence") if isinstance(history, dict) else None
    if isinstance(declared, str):
        return declared
    return "deleted" if unit.data.get("layer") in DATABASE_LAYERS else None


def keyset_lakes(unit: Unit) -> list[str]:
    """Return the lakes whose raw schema carries the unit's keyset tables."""
    history = unit.data.get("history")
    return list(history.get("keyset_lakes", [])) if isinstance(history, dict) else []


# A keyset older than this many load intervals is stale: the snapshot's delete
# filter logs it, the keyset asset's freshness policy fails, and the snapshot
# then runs on raw changes. The filter still applies it (raw_delete_filter says
# why), so deletes after its read wait for a fresh one.
STALE_KEYSET_INTERVALS = 2


def keyset_max_age_hours(unit: Unit) -> int:
    """Return how old the unit's keyset may get, in hours, before it is stale.

    Two of the unit's longest production load interval, over its active
    connections.

    :raises RenderError: when the unit has no active production connection with a
        sync_interval_hours to judge it by.
    """
    hours = [
        connection["sync_interval_hours"]
        for connection in unit.connections
        if connection.get("environment", DEFAULT_ENVIRONMENT) == "production"
        and connection.get("status") == "active"
        and isinstance(connection.get("sync_interval_hours"), int)
    ]
    if not hours:
        msg = (
            f"{unit.key} has keyset tables but no active production connection with a "
            "sync_interval_hours, so there is no load interval to judge a stale keyset by"
        )
        raise RenderError(msg)
    return STALE_KEYSET_INTERVALS * max(hours)


def _cut_over_to_dlt_replace(unit: Unit) -> bool:
    """Return True when production loads the unit by dlt replace, which carries deletes."""
    dlt = unit.data.get("dlt")
    return unit.data.get("loader") == DLT_LOADER and isinstance(dlt, dict) and dlt.get("write_disposition") == "replace"


def keyset_tables(units: list[Unit]) -> dict[str, list[dict[str, str]]]:
    """Map each unit key to the `{table, key}` rows whose deletes only a keyset shows.

    A table in history scope synced `incremental_deduped_history` from a
    database never loses a row in raw when the source deletes it (826b18,
    bucket 1). A unit production loads by dlt replace already carries deletes
    and drops out; its keysets retire in the cutover change.

    A composite key stops the render: the keyset module reads one key column,
    and leaving such a table out would be a table with no delete capture that
    nothing reports.
    """
    selected: dict[str, list[dict[str, str]]] = {}
    for unit in sorted(units, key=lambda u: u.key):
        if unit.data.get("layer") not in DATABASE_LAYERS or _cut_over_to_dlt_replace(unit):
            continue
        rows = []
        for table in unit.tables:
            if table.get("sync_mode") != INCREMENTAL_DEDUPED_HISTORY or not history_in_scope(table):
                continue
            primary_key = table.get("primary_key") or []
            if len(primary_key) != 1 or len(primary_key[0]) != 1:
                msg = (
                    f"{unit.key} table {table.get('name')!r} needs a keyset but its primary key "
                    f"{primary_key!r} is not one column, which the keyset module cannot read"
                )
                raise RenderError(msg)
            rows.append({"table": str(table["name"]), "key": str(primary_key[0][0])})
        if rows:
            selected[unit.key] = sorted(rows, key=lambda row: row["table"])
    return selected


def keyset_raw_tables(units: list[Unit]) -> set[str]:
    """Return the raw names of every keyset table, `<raw_table>__keyset`.

    A keyset is loaded beside the unit's tables rather than declared in it, so
    reconcile counts these as accounted for on both the dbt and warehouse side.
    """
    prefixes = {unit.key: str(unit.data.get("table_prefix", "")) for unit in units}
    return {
        f"{prefixes[unit_key]}{row['table']}{KEYSET_SUFFIX}"
        for unit_key, rows in keyset_tables(units).items()
        for row in rows
    }


def render_keyset_tables(units: list[Unit]) -> str:
    """Render `keyset_tables` as the JSON ol_dlt.keyset reads at run time.

    The data_loading image carries ol_dlt but not the inventory, so the
    selection is projected into a file inside the package, the same way the
    metadata-column map is projected into a dbt macro. ``max_age_hours`` is
    each unit's keyset_max_age_hours, the keyset assets' freshness window.
    """
    tables = keyset_tables(units)
    units_by_key = {unit.key: unit for unit in units}
    document = {
        "generated_by": "ol-dbt inventory keysets --write",
        "units": tables,
        "max_age_hours": {key: keyset_max_age_hours(units_by_key[key]) for key in tables},
    }
    return json.dumps(document, indent=2) + "\n"


# ---------------------------------------------------------------------------
# Reconciliation (§5): the inventory against independent observations
# ---------------------------------------------------------------------------
#
# The warehouse and the dbt sources are observations, not authorities. Warehouse
# introspection used to *be* the source of truth for `ol-dbt generate sources`,
# and that is the defect this inventory exists to correct — so reconcile reports
# disagreement and never edits either side. Its worth is precisely that it is an
# independent observation: a check that agrees by construction checks nothing.


@dataclass
class Reconciliation:
    """One comparison of declared tables against observed ones, in three buckets."""

    both: set[str] = field(default_factory=set)
    declared_not_observed: set[str] = field(default_factory=set)
    observed_not_declared: set[str] = field(default_factory=set)


def reconcile_tables(declared: set[str], observed: set[str]) -> Reconciliation:
    return Reconciliation(
        both=declared & observed,
        declared_not_observed=declared - observed,
        observed_not_declared=observed - declared,
    )


def tables_by_raw_name(units: list[Unit]) -> dict[str, str]:
    """Map every declared raw table to the unit declaring it.

    A dict rather than a multimap because rule 8 forbids two units declaring the
    same raw table. Reconcile deliberately does not validate first, so a broken
    inventory can violate that — the last unit read then wins here, and
    `validate` is what names the collision.
    """
    return {str(table.get("raw_table", "")): unit.key for unit in units for table in unit.tables}


def modeled_tables(units: list[Unit]) -> set[str]:
    """Raw tables the inventory claims dbt declares as sources (§1.4)."""
    return {str(table.get("raw_table", "")) for unit in units for table in unit.tables if table.get("modeled")}


def units_for_table(units: list[Unit], raw_table: str) -> list[str]:
    """Return every unit whose `table_prefix` covers an undeclared raw table.

    Longest prefix first, but *all* of them: since rule 4 now permits nesting,
    more than one unit can cover a table and none of them owns it. Naming only
    the longest would assert an owner the inventory does not establish —
    `raw__edxorg__s3__course_` and `raw__edxorg__` both cover a stray
    `raw__edxorg__s3__course_*`, and they are different pipelines. Ownership
    comes from a declared `raw_table`, which by definition an undeclared table
    does not have.
    """
    matches = [
        unit for unit in units if (prefix := unit.data.get("table_prefix")) and raw_table.startswith(str(prefix))
    ]
    matches.sort(key=lambda unit: len(str(unit.data["table_prefix"])), reverse=True)
    return [unit.key for unit in matches]


def reconcile_warehouse(
    units: list[Unit],
    warehouse_tables: set[str],
    report: ValidationReport,
    *,
    frozen: frozenset[str] = frozenset(),
    retired: frozenset[str] = frozenset(),
) -> Reconciliation:
    """Report the inventory against the tables the warehouse actually holds.

    Both directions are warnings rather than errors. A declared table the
    warehouse lacks is usually broken ingestion, but is also what a just-added
    entry looks like before its first sync; an undeclared table in the warehouse
    is usually drift, but is also what a table loaded for years and never
    declared looks like. Neither is fixable by editing the pull request in front
    of you, which is the line §7.2 draws for what may be an ERROR.

    *frozen* tables (`frozen_tables`) belong in the warehouse although no unit
    declares them, so they are left out of the buckets. One that has gone
    missing is reported instead: nothing can reload it. Any other *retired*
    table the warehouse still holds is named as retired, not as unclaimed.
    """
    owners = tables_by_raw_name(units)
    keysets = keyset_raw_tables(units)
    # Glue stores table names lowercased, while some inventory names (salesforce)
    # are mixed case, so each warehouse name is read back in the inventory's spelling.
    spelling = {name.lower(): name for name in set(owners) | frozen | retired | keysets}
    warehouse_tables = {spelling.get(name.lower(), name) for name in warehouse_tables}
    result = reconcile_tables(set(owners), warehouse_tables - frozen - keysets)

    for raw_table in sorted(frozen - warehouse_tables):
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            RETIRED_FILENAME,
            f"{raw_table} is frozen but the warehouse does not hold it",
            "Its source is decommissioned, so no loader can bring it back, and any "
            "dbt model reading it as history will fail or build empty. If its "
            "files are still in S3, re-register the table from its last metadata.json.",
        )

    for raw_table in sorted(result.declared_not_observed):
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            owners[raw_table],
            f"{raw_table} is declared but the warehouse does not hold it",
            "Either the loader is failing for this table or it has never run. "
            "If we deliberately stopped loading it, retire it in retired.yml so "
            "the graveyard records when — dropping the entry instead is exactly "
            "the silent disappearance §7.2 exists to prevent.",
        )

    for raw_table in sorted(result.observed_not_declared):
        if raw_table in retired:
            report.add(
                RECONCILE_CHECK,
                Severity.WARNING,
                RETIRED_FILENAME,
                f"{raw_table} is retired but the warehouse still holds it",
                "Nothing loads it, and the entry does not say to keep it. Drop the "
                "table, or set `frozen: true` on its entry if its history stays "
                "(with `modeled: false` if dbt never read it).",
            )
            continue
        candidates = units_for_table(units, raw_table)
        if not candidates:
            model, detail = (
                "(unclaimed)",
                "No unit's table_prefix covers it, so it needs a new unit — or it is "
                "a leftover from an ingestion we have already stopped.",
            )
        elif len(candidates) == 1:
            model, detail = (
                candidates[0],
                f"It falls under {candidates[0]}'s table_prefix, so its entry belongs in that unit.",
            )
        else:
            model, detail = (
                "(ambiguous)",
                f"Prefixes from {len(candidates)} units cover it — {', '.join(candidates)} — "
                "so which one should declare it cannot be read off the name. Nesting is "
                "allowed, so the longest match is not the owner.",
            )
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            model,
            f"{raw_table} is in the warehouse but no unit declares it",
            detail,
        )

    return result


def reconcile_dbt(
    units: list[Unit],
    dbt_tables: set[str],
    inventory_dir: Path,
    report: ValidationReport,
) -> Reconciliation:
    """Report the inventory against the raw tables dbt declares as sources.

    dbt is a strict subset of what we load — 372 of ~2,090 tables (§1.4) — so a
    loaded table carrying no dbt source is normal and is not reported. The two
    directions that do mean something:

    * a dbt source table no unit loads: dbt reads something the inventory says
      does not arrive, so either the inventory is incomplete or the model is
      stale. This is step 3's acceptance criterion, and the one ERROR here.
    * a `modeled: true` table dbt does not declare: that flag is what step 7
      generates the sources YAML from, so a wrong one silently drops a table
      from the generation.

    A frozen graveyard table is meant to be a dbt source, so it is left out of
    the buckets; what is reported is a frozen table dbt no longer reads. An
    entry marked `modeled: false` says the opposite, so dbt declaring one of
    its tables is what is reported there.
    """
    entries = load_retired(inventory_dir)
    retired = {raw_table for _, raw_table in retired_pairs(entries)}
    frozen = frozen_tables(entries)
    frozen_modeled = frozen_tables(entries, modeled_only=True)
    owners = tables_by_raw_name(units)
    keysets = keyset_raw_tables(units)
    result = reconcile_tables(set(owners), dbt_tables - frozen - keysets)

    for raw_table in sorted((frozen - frozen_modeled) & dbt_tables):
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            RETIRED_FILENAME,
            f"{raw_table} is frozen with modeled: false but dbt declares a source for it",
            "The entry says dbt never read this table. Drop `modeled: false` if a model reads it now.",
        )

    for raw_table in sorted(frozen_modeled - dbt_tables):
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            RETIRED_FILENAME,
            f"{raw_table} is frozen but dbt declares no source for it",
            "`frozen: true` says dbt still models this table's history, which is "
            "the reason to keep it. Drop the flag if the models went on purpose.",
        )

    for raw_table in sorted(result.observed_not_declared):
        if raw_table in retired:
            report.add(
                RECONCILE_CHECK,
                Severity.WARNING,
                "(dbt sources)",
                f"{raw_table} is a dbt source but the inventory retired it",
                "We stopped loading this table, so the model reading it is going "
                "stale on whatever it last held. That is the failure retired.yml "
                "makes findable — the fix belongs in the model, not the graveyard.",
            )
        else:
            report.add(
                RECONCILE_CHECK,
                Severity.ERROR,
                "(dbt sources)",
                f"{raw_table} is a dbt source but no unit declares it",
                "Every dbt-declared raw table has to map to exactly one unit. Add "
                "it to the unit whose table_prefix covers it — do not delete the "
                "dbt source to make this pass.",
            )

    modeled = modeled_tables(units)
    for raw_table in sorted(modeled - dbt_tables):
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            owners[raw_table],
            f"{raw_table} is marked modeled but dbt declares no source for it",
            "`modeled:` is what step 7 generates the sources YAML from, so the "
            "flag is either stale or the dbt source has gone missing.",
        )

    # The mirror image, and the more damaging direction. A table dbt declares
    # but the unit flags `modeled: false` lands in `result.both` and in neither
    # subtraction above, so it would go unreported — while step 7, generating
    # sources from `modeled:` alone, would silently drop a source dbt is
    # actually reading.
    for raw_table in sorted((dbt_tables & set(owners)) - modeled):
        report.add(
            RECONCILE_CHECK,
            Severity.WARNING,
            owners[raw_table],
            f"{raw_table} is marked modeled: false but dbt declares a source for it",
            "Step 7 generates the sources YAML from `modeled:`, so leaving this "
            "flag false would delete a source dbt is reading. Set it true, or "
            "remove the dbt source if it is the one that is wrong.",
        )

    return result


# ---------------------------------------------------------------------------
# Drift (§4, step 8): the inventory against the live Airbyte workspace
# ---------------------------------------------------------------------------
#
# The failure this project exists to end is a static file that quietly stops
# describing reality, and the divergence nothing else can catch is somebody
# editing a connection in the Airbyte UI. Steps 5-6 were struck (§6.0), so
# Airbyte's configuration is hand-managed and this check is the only thing that
# notices. It compares against `render_airbyte`, which is already the inventory
# expressed in Airbyte's own shape.

DRIFT_CHECK = "inventory_drift"

MANUAL_SCHEDULE = "manual"
STOPPED_CONNECTION_STATUSES = frozenset({"inactive", "deprecated"})

# How Airbyte spells a Postgres replication method, mapped to the inventory's
# vocabulary. Mirrors `bin/airbyte-inventory.py`, which cannot be imported from
# here — it is a script, not a package.
REPLICATION_METHODS = {"xmin": "xmin", "standard": "cursor", "cursor": "cursor", "cdc": "cdc"}


def _live_replication_method(configuration: dict[str, Any] | None) -> str:
    """Read a source's replication method out of its configuration, whatever shape it takes."""
    if not isinstance(configuration, dict):
        return "n/a"
    method = configuration.get("replication_method")
    if isinstance(method, dict):
        raw = str(method.get("method") or method.get("replication_slot") or "unknown")
    elif isinstance(method, str):
        raw = method
    else:
        return "n/a"
    return REPLICATION_METHODS.get(raw.lower(), "n/a")


def _live_connections(snapshot: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {str(c.get("name", "")): c for c in snapshot.get("connections") or []}


def _declared_connections(rendered: dict[str, Any]) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    """Map connection name to (connection, its unit), as the render emits them."""
    return {
        str(connection.get("name", "")): (connection, unit)
        for unit in rendered.get("units") or []
        for connection in unit.get("connections") or []
    }


def _live_streams(connection: dict[str, Any]) -> dict[str, dict[str, Any]] | None:
    """Index a connection's live streams, or None if the snapshot never captured them.

    An explicitly empty list means every stream really was deselected, which is
    drift worth shouting about. A *missing* `configurations.streams` means the
    dump failed to read them: the dumper re-fetches a connection whose list
    response omitted its streams, but leaves the key absent when that GET also
    fails. Collapsing the two into `[]` would turn one transient API failure
    into "every declared stream has been dropped" across the whole workspace.
    """
    configurations = connection.get("configurations")
    if not isinstance(configurations, dict) or "streams" not in configurations:
        return None
    return {str(s.get("name", "")): s for s in configurations.get("streams") or []}


def _normalise_live_stream(stream: dict[str, Any]) -> dict[str, Any]:
    """Put a live stream in the render's vocabulary, dropping empty values.

    The render omits a field it has nothing to say about; Airbyte returns `[]`.
    Comparing those raw would report drift on every stream that simply has no
    cursor, which is most of them.
    """
    normalised: dict[str, Any] = {"sync_mode": stream.get("syncMode")}
    if stream.get("namespace"):
        normalised["namespace"] = stream["namespace"]
    if stream.get("cursorField"):
        normalised["cursor_field"] = list(stream["cursorField"])
    if stream.get("primaryKey"):
        normalised["primary_key"] = [list(path) for path in stream["primaryKey"]]
    return normalised


def _normalise_declared_stream(stream: dict[str, Any]) -> dict[str, Any]:
    """Take the same view of a rendered stream, minus what Airbyte cannot be asked for.

    `excluded_columns` is dropped rather than compared: Airbyte holds the
    complement (`selectedFields`), and computing it needs the source's
    discovered schema, which the inventory deliberately does not hold (§2).
    Comparing an exclusion against a selection would report drift on every
    stream that has one.
    """
    return {key: value for key, value in stream.items() if key not in {"name", "excluded_columns"}}


def check_drift(
    snapshot: dict[str, Any],
    units: list[Unit],
    report: ValidationReport,
    *,
    retired: set[tuple[str, str]],
) -> None:
    """Report every way the live workspace differs from what the inventory declares.

    Severity follows what the finding says about the inventory. A declaration
    the workspace does not honour means the inventory is *wrong* — a model may
    be reading a table nothing loads — and is an ERROR. Something live the
    inventory does not cover is a WARNING: it is usually config created in the
    UI, or a retired connection someone resumed, and it costs nothing until
    somebody depends on it. A retired connection that stays disabled is the
    expected end state and is not reported.

    The exception is a stream whose table `retired.yml` records: the inventory
    says it stopped loading, so a live connection still syncing it, declared
    or not, is the inventory being wrong (§7.2), and Airbyte keeps writing a
    table we stopped tracking. That is an ERROR.

    :param retired: `(unit_key, raw_table)` pairs from
        `retired_pairs(load_retired(...))`.
    """
    rendered = render_airbyte(units)
    live = _live_connections(snapshot)
    declared = _declared_connections(rendered)
    # The render carries stream names, not the raw tables they land in — that
    # stays on the unit (§2). Keyed per connection, never globally: a stream
    # name is only unique within its unit, and `users` alone belongs to three
    # Mongo forums and to Zendesk.
    raw_tables = {
        str(connection.get("name", "")): {
            str(table.get("name", "")): str(table.get("raw_table", "")) for table in unit.tables
        }
        for unit in units
        for connection in unit.connections
    }
    live_sources = {str(s.get("sourceId", "")): s for s in snapshot.get("sources") or []}
    retired_tables = {raw_table for _, raw_table in retired}

    for name in sorted(set(declared) - set(live)):
        _, unit = declared[name]
        report.add(
            DRIFT_CHECK,
            Severity.ERROR,
            f"{unit['deployment']}/{unit['layer']}",
            f"connection {name!r} is declared but no longer exists in Airbyte",
            "Either it was deleted in the UI and the tables it loaded have "
            "stopped arriving, or it was renamed — and a rename also breaks "
            "Dagster's selector and its interval map, which key on this exact "
            "string (§1.3).",
        )

    for name in sorted(set(live) - set(declared)):
        # A retired connection is disabled, not deleted (§10.1), so one that
        # loads nothing is the expected end state. Resuming it makes it active
        # and brings the warning back.
        status = live[name].get("status")
        if status in STOPPED_CONNECTION_STATUSES:
            continue
        # No unit declares it, so there is no unit key to match retired.yml on;
        # the raw table alone says whether it is rewriting something we retired
        # (a resumed retired connection, or one left active after its unit
        # moved to dlt).
        live_prefix = live[name].get("prefix") or ""
        live_streams = _live_streams(live[name])
        if live_streams is None and retired_tables:
            report.add(
                DRIFT_CHECK,
                Severity.ERROR,
                "(undeclared)",
                f"the snapshot holds no stream configuration for connection {name!r}",
                "The dump could not read them, so whether it writes a retired "
                "table went unchecked. Re-dump before trusting the report.",
            )
            continue
        rewritten = sorted({f"{live_prefix}{stream}" for stream in live_streams or {}} & retired_tables)
        if rewritten:
            report.add(
                DRIFT_CHECK,
                Severity.ERROR,
                "(undeclared)",
                f"connection {name!r} is {status!r} in Airbyte, no unit declares it, "
                f"and it syncs {len(rewritten)} retired table(s): {', '.join(rewritten)}",
                "retired.yml records that these tables stopped loading, so "
                "Airbyte is writing them against the inventory. "
                "Disable the connection, or declare it and un-retire the tables.",
            )
            continue
        report.add(
            DRIFT_CHECK,
            Severity.WARNING,
            "(undeclared)",
            f"connection {name!r} is {status!r} in Airbyte but no unit declares it",
            "Either it was created in the UI, or it is retired config that "
            "was resumed. Retiring a connection means disabling it in Airbyte "
            "as well as recording its tables in retired.yml.",
        )

    for name in sorted(set(live) & set(declared)):
        connection, unit = declared[name]
        key = unit_key(unit)
        _compare_connection(
            name,
            live[name],
            connection,
            unit,
            raw_tables.get(name, {}),
            frozenset(raw_table for retired_key, raw_table in retired if retired_key == key),
            live_sources,
            report,
        )


def _compare_source(  # noqa: PLR0913
    name: str,
    live: dict[str, Any],
    unit: dict[str, Any],
    live_sources: dict[str, dict[str, Any]],
    report: ValidationReport,
    key: str,
) -> None:
    """Compare the source behind a connection, which the streams do not describe.

    `replication_method` is recorded deliberately and is not decorative (§3.4):
    it is what `tk-determine-per-source-incremental-cursor-viabilit-51f299`
    reads to decide which connections need a replacement cursor, or a full
    re-read, before dlt can take over. A source flipped from xmin to a cursor
    column changes nothing about the streams, so comparing streams alone would
    report no drift while
    that answer silently went wrong.
    """
    source = live_sources.get(str(live.get("sourceId", "")))
    if source is None:
        return

    # The inventory spells a connector `source-postgres`; the API says
    # `postgres`.
    live_kind = f"source-{source.get('sourceType')}" if source.get("sourceType") else None
    if live_kind and live_kind != unit.get("source_kind"):
        report.add(
            DRIFT_CHECK,
            Severity.ERROR,
            key,
            f"connection {name!r} now uses connector {live_kind!r}, unit declares {unit.get('source_kind')!r}",
            "A different connector reads the source differently, so the unit's "
            "sync modes and cursors describe a pipeline that no longer exists.",
        )

    live_method = _live_replication_method(source.get("configuration"))
    declared_method = unit.get("replication_method")
    if declared_method and live_method != declared_method:
        report.add(
            DRIFT_CHECK,
            Severity.ERROR,
            key,
            f"connection {name!r} replicates by {live_method!r}, unit declares {declared_method!r}",
            "§3.4 records this so `rg replication_method: xmin` answers which "
            "connections need a replacement cursor or a full re-read before dlt "
            "can take them. A "
            "stale value makes that answer wrong without changing any stream.",
        )


def _compare_connection(  # noqa: PLR0913
    name: str,
    live: dict[str, Any],
    declared: dict[str, Any],
    unit: dict[str, Any],
    raw_tables: dict[str, str],
    retired_tables: frozenset[str],
    live_sources: dict[str, dict[str, Any]],
    report: ValidationReport,
) -> None:
    key = unit_key(unit)
    _compare_source(name, live, unit, live_sources, report, key)

    if (live_status := live.get("status")) != declared.get("status"):
        report.add(
            DRIFT_CHECK,
            Severity.ERROR,
            key,
            f"connection {name!r} is {live_status!r} in Airbyte but declared {declared.get('status')!r}",
            "A connection paused in the UI stops loading silently; one resumed "
            "without the inventory saying so is loading tables nothing declares.",
        )

    schedule_type = (live.get("schedule") or {}).get("scheduleType")
    if schedule_type and schedule_type != MANUAL_SCHEDULE:
        # A paused connection cannot double-schedule anything, so this is a
        # warning until somebody resumes it — at which point it runs on both
        # Airbyte's timer and Dagster's.
        running = live_status == "active"
        report.add(
            DRIFT_CHECK,
            Severity.ERROR if running else Severity.WARNING,
            key,
            f"connection {name!r} carries its own Airbyte schedule ({schedule_type!r})",
            "Dagster is meant to be the sole trigger, so this is double-scheduled "
            "and `sync_interval_hours` describes only half of what runs (§6.4)."
            if running
            else "It is paused, so nothing runs twice today — but resuming it "
            "would double-schedule it against Dagster (§6.4).",
        )

    live_streams = _live_streams(live)
    declared_streams = {str(s.get("name", "")): s for s in declared.get("streams") or []}

    if live_streams is None:
        report.add(
            DRIFT_CHECK,
            Severity.ERROR,
            key,
            f"the snapshot holds no stream configuration for connection {name!r}",
            "The dump could not read them, so this says nothing about drift. "
            "Re-dump before trusting the report — an absent configuration is "
            "not an empty one, and treating it as empty would claim every "
            "declared stream had been dropped.",
        )
        return

    for stream in sorted(set(declared_streams) - set(live_streams)):
        report.add(
            DRIFT_CHECK,
            Severity.ERROR,
            key,
            f"connection {name!r} no longer carries declared stream {stream!r}",
            "The unit still declares a table for it, so anything modelling that "
            "table is going stale. Retire it, or re-select the stream.",
        )

    # Where a raw table actually lands, rather than whether the unit's
    # documentation prefix still looks plausible. Comparing `table_prefix`
    # against Airbyte's `prefix` cannot work in either direction: the mongodb
    # units legitimately declare `…__mongodb__` while Airbyte writes
    # `…__mongodb__forum_`, and 12 connections carry no prefix at all because
    # their stream names are already whole raw table names. `prefix + stream`
    # is what Airbyte lands, and it reproduces all 949 declared raw tables
    # exactly — so clearing a prefix, which the earlier check skipped as
    # falsey, now shows up as every table in that connection moving.
    live_prefix = live.get("prefix") or ""

    for stream in sorted(set(live_streams) - set(declared_streams)):
        landed = f"{live_prefix}{stream}"
        # A disabled connection writes nothing, whatever it still has selected.
        if landed in retired_tables and live_status not in STOPPED_CONNECTION_STATUSES:
            report.add(
                DRIFT_CHECK,
                Severity.ERROR,
                key,
                f"connection {name!r} still syncs retired table {landed!r}",
                "retired.yml records that this table stopped loading, but the "
                "stream is still selected, so Airbyte keeps writing it. "
                "Deselect the stream, or un-retire the table.",
            )
            continue
        report.add(
            DRIFT_CHECK,
            Severity.WARNING,
            key,
            f"connection {name!r} carries stream {stream!r}, which the unit does not declare",
            "It is being loaded and nothing records that it is.",
        )

    for stream in sorted(set(live_streams) & set(declared_streams)):
        landed = f"{live_prefix}{stream}"
        expected = raw_tables.get(stream)
        if expected and landed != expected:
            report.add(
                DRIFT_CHECK,
                Severity.ERROR,
                key,
                f"{name!r} stream {stream!r} now lands in {landed!r}, not the declared {expected!r}",
                "The connection's prefix changed, so the table the unit "
                "declares stops being written and anything modelling it goes "
                "stale against whatever it last held.",
            )

        want = _normalise_declared_stream(declared_streams[stream])
        got = _normalise_live_stream(live_streams[stream])
        for attribute in sorted(set(want) | set(got)):
            if want.get(attribute) != got.get(attribute):
                report.add(
                    DRIFT_CHECK,
                    Severity.ERROR,
                    key,
                    f"{name!r} stream {stream!r}: {attribute} is {got.get(attribute)!r} in Airbyte, "
                    f"declared {want.get(attribute)!r}",
                )
