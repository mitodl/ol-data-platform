"""OpenMetadata data contracts kept as code in the repository's ``contracts/`` directory.

Each file names one OpenMetadata entity and carries the native OpenMetadata
``CreateDataContract`` body for it:

    entity:
      type: table
      dbt_model: dim_user          # or dbt_source: <source>.<table>, or fqn: <OM FQN>
    contract:
      name: dim_user
      schema: [{name: user_pk, dataType: VARCHAR}, ...]
      semantics: [...]
      sla: {...}

The body is the native shape rather than ODCS because OpenMetadata's ODCS
importer (2.0.2) has no field for ``semantics``, and a ``mode=replace`` import
clears them. OpenMetadata references the entity and any owners by id, which
only exist in the live catalog, so ``ol-dbt contracts sync`` resolves them. A
dbt binding resolves through the model's or source's relation in the manifest,
which keeps the file free of environment-specific names.

OpenMetadata never blocks a build: it only records a failed validation. For dbt
bindings the check here closes that gap before anything deploys. A contracted
column the model no longer declares or selects, or declares with a type
OpenMetadata would treat as incompatible, is an ERROR. No OpenMetadata
credentials are needed because the contract is in the repo. An ``fqn`` binding
has no local schema to check against; OpenMetadata validates it after ingestion.
"""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from ol_dbt_cli.lib.validation import Severity, ValidationReport

if TYPE_CHECKING:
    from ol_dbt_cli.lib.manifest import ManifestModel, ManifestRegistry
    from ol_dbt_cli.lib.sql_parser import ParsedModel

DATA_CONTRACT_CHECK = "data_contract"
DEFAULT_CONTRACTS_DIR = Path("contracts")

_BINDING_KEYS = ("dbt_model", "dbt_source", "fqn")

# OpenMetadata's collection path for each entity type a contract may name. The
# four with schema validation in 2.0.2, plus containers for semantics-only
# contracts on files Dagster produces; extend as contracts need more.
ENTITY_COLLECTIONS = {
    "table": "tables",
    "topic": "topics",
    "apiEndpoint": "apiEndpoints",
    "dashboardDataModel": "dashboard/datamodels",
    "container": "containers",
}

# OpenMetadata's DataContractRepository.areTypesCompatible treats types within
# one family as interchangeable, so a VARCHAR -> STRING change is not a
# violation there and must not be one here either.
_TYPE_FAMILIES: tuple[frozenset[str], ...] = (
    frozenset({"STRING", "VARCHAR", "CHAR", "TEXT", "MEDIUMTEXT", "NTEXT", "CLOB"}),
    frozenset({"INT", "BIGINT", "SMALLINT", "TINYINT", "BYTEINT", "LONG"}),
    frozenset({"DECIMAL", "NUMERIC", "NUMBER", "DOUBLE", "FLOAT", "MONEY"}),
    frozenset({"BOOLEAN"}),
    frozenset({"DATE", "DATETIME", "TIMESTAMP", "TIMESTAMPZ", "TIME"}),
    frozenset({"BINARY", "VARBINARY", "BLOB", "BYTEA", "BYTES", "LONGBLOB", "MEDIUMBLOB"}),
    frozenset({"ARRAY", "MAP", "STRUCT", "JSON"}),
)

# Warehouse spellings (Trino, DuckDB, StarRocks) that are not already an
# OpenMetadata ColumnDataType name.
_WAREHOUSE_TYPE_ALIASES = {
    "INTEGER": "INT",
    "REAL": "FLOAT",
    "ROW": "STRUCT",
    "LARGEINT": "BIGINT",
    "HUGEINT": "BIGINT",
}

# Entity types whose contract `schema` OpenMetadata 2.0.2 checks for column
# types as well as names. Topics and API endpoints are checked by name only, so
# a retyped field would pass; containers reject a schema outright.
SCHEMA_TYPED_ENTITIES = frozenset({"table", "dashboardDataModel"})

_TYPE_HEAD = re.compile(r"^\s*([A-Za-z]+)")

# The units OpenMetadata's contractSLA schema (2.0.2) allows for
# refreshFrequency and maxLatency. timedelta has no month or year, so those
# take their longest length: a bound that fires before a calendar-monthly
# refresh is due would be a false alarm every short month.
_REFRESH_UNITS = {
    "hour": timedelta(hours=1),
    "day": timedelta(days=1),
    "week": timedelta(weeks=1),
    "month": timedelta(days=31),
    "year": timedelta(days=366),
}
_LATENCY_UNITS = {
    "minute": timedelta(minutes=1),
    "hour": timedelta(hours=1),
    "day": timedelta(days=1),
}
# Each duration field's amount key, units and least amount. The schema only
# types the amount as an integer: a zero refresh interval would make every
# check fail, but a zero latency is no grace past the refresh.
_SLA_DURATION_FIELDS: dict[str, tuple[str, dict[str, timedelta], int]] = {
    "refreshFrequency": ("interval", _REFRESH_UNITS, 1),
    "maxLatency": ("value", _LATENCY_UNITS, 0),
}


@dataclass(frozen=True)
class EntityBinding:
    """Which OpenMetadata entity a contract applies to, and how to find it."""

    entity_type: str
    kind: str
    """One of ``dbt_model``, ``dbt_source`` or ``fqn``."""
    target: str


@dataclass(frozen=True)
class ContractColumn:
    name: str
    data_type: str


@dataclass(frozen=True)
class DataContract:
    path: Path
    entity: EntityBinding
    body: dict[str, Any]

    @property
    def columns(self) -> list[ContractColumn]:
        return [ContractColumn(name=c["name"].lower(), data_type=c["dataType"]) for c in self.body.get("schema", [])]


def parse_binding(path: Path, raw: Any, *, label: str = "`entity`") -> EntityBinding:
    """Parse a ``{type, dbt_model | dbt_source | fqn}`` mapping into an :class:`EntityBinding`.

    :param label: how error messages name the mapping, for callers whose
        binding is not a contract's ``entity`` (e.g. a metric's ``implemented_by`` entry).
    :raises ValueError: when the mapping names no single target or an unsupported entity type.
    """
    if not isinstance(raw, dict) or "type" not in raw:
        msg = f"{path}: {label} needs a `type` and one of {', '.join(_BINDING_KEYS)}"
        raise ValueError(msg)
    keys = [k for k in _BINDING_KEYS if k in raw]
    if len(keys) != 1:
        msg = f"{path}: {label} needs exactly one of {', '.join(_BINDING_KEYS)}, got {keys or 'none'}"
        raise ValueError(msg)
    kind = keys[0]
    if not isinstance(raw[kind], str) or not raw[kind]:
        msg = f"{path}: {label} needs a name for its {kind}, got {raw[kind]!r}"
        raise ValueError(msg)
    if raw["type"] not in ENTITY_COLLECTIONS:
        msg = f"{path}: entity type {raw['type']!r} is not one of {', '.join(ENTITY_COLLECTIONS)}"
        raise ValueError(msg)
    if kind != "fqn" and raw["type"] != "table":
        msg = f"{path}: a {kind} binding is always a table, got entity type {raw['type']!r}"
        raise ValueError(msg)
    if kind == "dbt_source" and raw[kind].count(".") != 1:
        msg = f"{path}: dbt_source must be <source_name>.<table_name>, got {raw[kind]!r}"
        raise ValueError(msg)
    return EntityBinding(entity_type=raw["type"], kind=kind, target=raw[kind])


def load_contracts(contracts_dir: Path) -> list[DataContract]:
    """Load every ``*.yaml`` / ``*.yml`` contract in *contracts_dir*, sorted by path.

    :param contracts_dir: directory holding one contract file per entity.
    :returns: the parsed contracts; empty when the directory does not exist.
    :rtype: list[DataContract]
    :raises ValueError: when a file's ``entity`` binding is malformed, its
        ``contract`` lacks a ``name``, or it sets ``contract.entity`` (sync owns it).
    """
    if not contracts_dir.is_dir():
        return []
    contracts = []
    for path in sorted(p for p in contracts_dir.iterdir() if p.suffix in {".yaml", ".yml"}):
        raw = yaml.safe_load(path.read_text())
        if not isinstance(raw, dict) or not isinstance(raw.get("contract"), dict):
            msg = f"{path}: a contract file needs top-level `entity` and `contract` mappings"
            raise ValueError(msg)
        binding = parse_binding(path, raw.get("entity"))
        body = raw["contract"]
        if "name" not in body:
            msg = f"{path}: `contract` needs a `name`"
            raise ValueError(msg)
        if "entity" in body:
            msg = f"{path}: `contract.entity` is resolved by `ol-dbt contracts sync`; remove it"
            raise ValueError(msg)
        if body.get("schema") and binding.entity_type not in SCHEMA_TYPED_ENTITIES:
            msg = (
                f"{path}: a {binding.entity_type} contract can't carry a `schema`: OpenMetadata only checks "
                f"column types for {', '.join(sorted(SCHEMA_TYPED_ENTITIES))}. Use semantics rules instead."
            )
            raise ValueError(msg)
        contract = DataContract(path=path, entity=binding, body=body)
        # Parsed here so a malformed SLA fails `ol-dbt validate` in CI rather
        # than the lakehouse code location that builds freshness checks from it.
        freshness_bound(contract)
        contracts.append(contract)
    return contracts


def _sla_duration(path: Path, sla: dict[str, Any], field: str) -> timedelta:
    amount_key, units, minimum = _SLA_DURATION_FIELDS[field]
    raw = sla[field]
    amount = raw.get(amount_key) if isinstance(raw, dict) else None
    if (
        not isinstance(amount, int)
        or isinstance(amount, bool)
        or amount < minimum
        or not isinstance(raw, dict)
        or raw.get("unit") not in units
    ):
        msg = (
            f"{path}: `sla.{field}` needs an integer `{amount_key}` of at least {minimum} and a `unit` "
            f"of {', '.join(units)}, got {raw!r}"
        )
        raise ValueError(msg)
    return amount * units[raw["unit"]]


def freshness_bound(contract: DataContract) -> timedelta | None:
    """How long after its last update the contracted asset counts as stale, from its ``sla``.

    The asset is due once per ``refreshFrequency`` and may land up to
    ``maxLatency`` after that, so the bound is their sum. OpenMetadata stores
    the SLA but never evaluates it; the lakehouse code location turns this
    bound into the asset's Dagster freshness check, which only a ``dbt_model``
    binding gets.

    :returns: ``None`` for a ``dbt_source`` or ``fqn`` binding, or when the
        contract sets no ``sla.refreshFrequency``.
    :rtype: timedelta | None
    :raises ValueError: when ``sla`` is not a mapping, ``refreshFrequency``
        or ``maxLatency`` does not match OpenMetadata's contractSLA shape, or a
        ``dbt_model`` contract sets ``maxLatency`` without ``refreshFrequency``.
    """
    sla = contract.body.get("sla")
    if sla is None:
        return None
    if not isinstance(sla, dict):
        msg = f"{contract.path}: `sla` must be a mapping, got {sla!r}"
        raise ValueError(msg)
    refresh = _sla_duration(contract.path, sla, "refreshFrequency") if "refreshFrequency" in sla else None
    latency = _sla_duration(contract.path, sla, "maxLatency") if "maxLatency" in sla else timedelta()
    # OpenMetadata accepts either field alone, and only a dbt_model SLA becomes
    # a Dagster check, so only there is a latency without a refresh an error.
    if contract.entity.kind != "dbt_model":
        return None
    if refresh is None:
        if "maxLatency" in sla:
            msg = f"{contract.path}: `sla.maxLatency` is grace on `sla.refreshFrequency`, which is missing"
            raise ValueError(msg)
        return None
    return refresh + latency


def manifest_node(binding: EntityBinding, manifest: ManifestRegistry) -> ManifestModel | None:
    """Return the manifest node a dbt binding names, or ``None`` if it is missing or not a dbt binding."""
    if binding.kind == "dbt_model":
        return manifest.get_model(binding.target)
    if binding.kind == "dbt_source":
        return manifest.get_source(binding.target)
    return None


def om_fqn(binding: EntityBinding, manifest: ManifestRegistry, service: str) -> str:
    """OpenMetadata's FQN for the entity *binding* names.

    A dbt binding becomes ``service.database.schema.table`` from the manifest,
    so the manifest must come from the target OpenMetadata catalogs (production).
    The relation is lowercased because the lake's Glue catalog stores names
    lowercase and Trino folds identifiers, so OpenMetadata catalogs a model
    named ``Enrollment_Activity_Counts_Dataset`` as
    ``enrollment_activity_counts_dataset``, and its name lookup is case-sensitive.

    :raises ValueError: when a dbt binding names a node the manifest lacks.
    """
    if binding.kind == "fqn":
        return binding.target
    node = manifest_node(binding, manifest)
    if node is None:
        msg = f"{binding.kind} {binding.target!r} is not in the manifest"
        raise ValueError(msg)
    return relation_fqn(service, node.database, node.schema, node.identifier or node.name)


def relation_fqn(service: str, database: str | None, schema: str, name: str) -> str:
    """Return OpenMetadata's FQN for a relation, lowercased as :func:`om_fqn` explains.

    :raises ValueError: when the relation has no database, as on a StarRocks
        lake manifest read without ``--database``.
    """
    if not database:
        msg = f"{schema}.{name} names no database (a StarRocks manifest); pass --database, e.g. ol_data_lake_production"
        raise ValueError(msg)
    return ".".join((service, *(part.lower() for part in (database, schema, name))))


def create_request(contract: DataContract, entity_id: str, owners: list[dict[str, str]] | None) -> dict[str, Any]:
    """Build the ``CreateDataContract`` body for PUT /v1/dataContracts.

    :param entity_id: the resolved OpenMetadata id of the contracted entity.
    :param owners: resolved owner references (``{"id", "type"}``), replacing
        the name-only ``owners`` in the file; ``None`` when the file has none.
    """
    body = copy.deepcopy(contract.body)
    body["entity"] = {"id": entity_id, "type": contract.entity.entity_type}
    if owners is not None:
        body["owners"] = owners
    return body


def om_data_type(warehouse_type: str) -> str | None:
    """Map a dbt ``data_type`` (e.g. ``varchar``, ``array(bigint)``) to an OpenMetadata type name."""
    match = _TYPE_HEAD.match(warehouse_type)
    if match is None:
        return None
    head = match.group(1).upper()
    return _WAREHOUSE_TYPE_ALIASES.get(head, head)


def types_compatible(contract_type: str, om_type: str) -> bool:
    contract_type = contract_type.upper()
    return contract_type == om_type or any(contract_type in f and om_type in f for f in _TYPE_FAMILIES)


def resolved_sql_columns(parsed: ParsedModel | None) -> set[str] | None:
    """Return the lowercased columns a model's SQL selects, or ``None`` when they did not resolve.

    ``None`` covers a model with no SQL, a parse error, or a ``SELECT *`` that
    could not be expanded, so a caller skips the SQL half of its check instead
    of reporting every column as missing.
    """
    if parsed is None or parsed.parse_error or parsed.has_star or not parsed.output_columns:
        return None
    return {c.lower() for c in parsed.output_columns}


def check_data_contracts(
    contracts: list[DataContract],
    manifest: ManifestRegistry,
    sql_models_by_name: dict[str, ParsedModel],
    report: ValidationReport,
) -> None:
    """Fail when a dbt model or source drops or retypes a column its contract lists.

    A contracted column must be declared in the model or source YAML with a
    ``data_type``, since the manifest carries no other type for it. For a model
    it must also be selected by the SQL, when the SQL resolved to a column list.
    """
    for contract in contracts:
        binding = contract.entity
        if binding.kind == "fqn":
            continue
        node = manifest_node(binding, manifest)
        if node is None:
            report.add(
                DATA_CONTRACT_CHECK,
                Severity.ERROR,
                binding.target,
                f"Contract {contract.path.name} names a {binding.kind} that does not exist",
                "Rename the contract's binding, or delete the contract with the model and retire it in OpenMetadata.",
            )
            continue
        sql_columns = (
            resolved_sql_columns(sql_models_by_name.get(binding.target)) if binding.kind == "dbt_model" else None
        )
        for column in contract.columns:
            _check_column(contract, column, node, sql_columns, report)


def _check_column(
    contract: DataContract,
    column: ContractColumn,
    node: ManifestModel,
    sql_columns: set[str] | None,
    report: ValidationReport,
) -> None:
    label = contract.entity.target
    declared = node.columns.get(column.name)
    if declared is None:
        report.add(
            DATA_CONTRACT_CHECK,
            Severity.ERROR,
            label,
            f"Contracted column '{column.name}' is not declared in the YAML",
            f"{contract.path.name} promises this column to consumers. Restore it, or change the "
            "contract in the same PR so the removal is reviewed as a contract change.",
        )
        return
    if sql_columns is not None and column.name not in sql_columns:
        report.add(
            DATA_CONTRACT_CHECK,
            Severity.ERROR,
            label,
            f"Contracted column '{column.name}' is not selected by the model SQL",
            f"{contract.path.name} promises this column to consumers.",
        )
        return
    if not declared.data_type:
        report.add(
            DATA_CONTRACT_CHECK,
            Severity.ERROR,
            label,
            f"Contracted column '{column.name}' has no data_type in the YAML",
            f"Declare `data_type` for it so a retype is visible to this check (contract: {column.data_type}).",
        )
        return
    om_type = om_data_type(declared.data_type)
    if om_type is None or not types_compatible(column.data_type, om_type):
        report.add(
            DATA_CONTRACT_CHECK,
            Severity.ERROR,
            label,
            f"Contracted column '{column.name}' is {declared.data_type}, contract says {column.data_type}",
            f"Revert the type, or change {contract.path.name} in the same PR.",
        )
