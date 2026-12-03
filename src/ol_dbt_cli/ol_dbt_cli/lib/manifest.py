"""dbt manifest.json parser.

Parses ``target/manifest.json`` produced by ``dbt parse`` or ``dbt compile``
to extract accurate model metadata including columns and lineage — without
needing to re-parse Jinja-laden SQL.
"""

from __future__ import annotations

import json
import re
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class ManifestColumn:
    """Column metadata from the dbt manifest."""

    name: str
    description: str = ""
    data_type: str = ""


@dataclass
class ManifestModel:
    """A single dbt node as extracted from manifest.json."""

    unique_id: str
    name: str
    resource_type: str  # "model", "seed", "source", "snapshot", etc.
    original_file_path: str
    schema: str
    database: str | None
    """None on a dbt-starrocks relation in an external catalog."""
    materialized: str = ""
    """``config.materialized`` — "table"/"view"/"incremental"/"ephemeral"/""."""
    columns: dict[str, ManifestColumn] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)
    """unique_ids of parent nodes."""
    depends_on_macros: list[str] = field(default_factory=list)
    """unique_ids of macros this node references (``depends_on.macros``)."""
    identifier: str = ""
    """For a source, the physical table name it reads, which can differ from ``name``."""
    meta: dict[str, Any] = field(default_factory=dict)
    """``config.meta``: dbt merges project-level and YAML ``meta`` into it."""
    tags: list[str] = field(default_factory=list)
    """``tags``: dbt merges project-level, YAML and SQL ``tags`` into it."""
    alias: str = ""
    """For a model, the relation name dbt builds (``alias``), which defaults to ``name``."""
    custom_schema: str = ""
    """``config.schema``, the ``+schema`` before the target's ``generate_schema_name`` resolves it into ``schema``."""
    patch_path: str = ""
    """The properties YAML that documents the node, relative to the project root; "" when none does."""

    @property
    def column_names(self) -> set[str]:
        return set(self.columns)

    @property
    def is_model(self) -> bool:
        return self.resource_type == "model"


@dataclass
class ManifestMacro:
    """A macro node as extracted from the manifest ``macros`` section."""

    unique_id: str
    name: str
    package_name: str
    original_file_path: str
    depends_on_macros: list[str] = field(default_factory=list)
    """unique_ids of other macros this macro references."""


@dataclass(frozen=True)
class ForeignKeyRef:
    """A declared FK edge, recovered from a ``relationships`` schema test.

    dbt records each ``relationships`` test as its own node naming both sides
    and both columns, which makes it a far better source for "this column holds
    that model's key" than inferring it from the SQL — the test is the
    convention the dimensional models are already written to, and it survives
    aliasing (``dim_user.user_pk`` stored as ``tfact_order.user_fk``) that no
    name-matching heuristic follows.
    """

    child_unique_id: str
    child_column: str
    parent_name: str
    parent_column: str


@dataclass
class ManifestRegistry:
    """Registry built from a dbt manifest.json."""

    nodes: dict[str, ManifestModel] = field(default_factory=dict)
    """unique_id -> ManifestModel for all nodes (models, seeds, sources…)."""
    by_name: dict[str, ManifestModel] = field(default_factory=dict)
    """model name -> ManifestModel (models only, last-write-wins on collision)."""
    sources: dict[str, ManifestModel] = field(default_factory=dict)
    """source identifier -> ManifestModel for source nodes.
    Key is ``source_name.table_name`` (e.g. ``ol_warehouse.users``)."""
    children: dict[str, list[str]] = field(default_factory=dict)
    """unique_id -> list of child unique_ids (reverse of depends_on)."""
    macros: dict[str, ManifestMacro] = field(default_factory=dict)
    """macro unique_id -> ManifestMacro for every macro in the project graph."""
    unit_tests: dict[str, ManifestModel] = field(default_factory=dict)
    """unique_id -> ManifestModel for unit tests, which dbt keeps apart from ``nodes``.

    Each one ``depends_on`` the model it tests."""
    foreign_keys: dict[str, list[ForeignKeyRef]] = field(default_factory=dict)
    """child unique_id -> the FK edges its ``relationships`` tests declare."""
    disabled: dict[str, ManifestModel] = field(default_factory=dict)
    """model name -> ManifestModel for models the manifest's target disabled.

    A production (Trino) manifest lists the StarRocks-only models here, with
    their ``starrocks`` tag, and not under ``nodes``."""

    def get_model(self, name: str) -> ManifestModel | None:
        return self.by_name.get(name)

    def get_node(self, unique_id: str) -> ManifestModel | None:
        return self.nodes.get(unique_id)

    def get_source(self, source_key: str) -> ManifestModel | None:
        """Return the source node for *source_key* (``source_name.table_name``)."""
        return self.sources.get(source_key)

    def get_children(self, unique_id: str) -> list[ManifestModel]:
        """Return all direct children of *unique_id*."""
        child_ids = self.children.get(unique_id, [])
        return [self.nodes[cid] for cid in child_ids if cid in self.nodes]

    def get_model_children(self, unique_id: str) -> list[ManifestModel]:
        """Return the direct children of *unique_id* that are models.

        Downstream column-impact tracing only flows through models. Schema
        ``test.*`` nodes are children of the model they test, but they neither
        carry column metadata nor propagate lineage — including them makes every
        tested model appear to gain an unknown-impact "downstream model", turning
        additive-only changes into spurious WARNINGs.
        """
        return [child for child in self.get_children(unique_id) if child.is_model]

    def get_all_descendants(self, unique_id: str) -> list[ManifestModel]:
        """BFS walk returning all descendant nodes of *unique_id*."""
        seen: set[str] = set()
        queue: deque[str] = deque([unique_id])
        result: list[ManifestModel] = []
        while queue:
            current = queue.popleft()
            for child in self.get_children(current):
                if child.unique_id not in seen:
                    seen.add(child.unique_id)
                    result.append(child)
                    queue.append(child.unique_id)
        return result

    def column_consumers(self, unique_id: str, column_name: str) -> list[tuple[ManifestModel, str]]:
        """Return ``(child_model, col_name)`` pairs where a child declares *column_name*.

        This is a heuristic: a child "consumes" a column if its own column set
        contains a column of the same name (implying it was selected or aliased
        from the parent).
        """
        matches: list[tuple[ManifestModel, str]] = []
        for child in self.get_all_descendants(unique_id):
            if column_name in child.column_names:
                matches.append((child, column_name))
        return matches

    def foreign_keys_between(self, child_unique_id: str, parent_name: str) -> list[ForeignKeyRef]:
        """FK edges *child_unique_id* declares onto the model named *parent_name*."""
        return [fk for fk in self.foreign_keys.get(child_unique_id, ()) if fk.parent_name == parent_name]

    def models_for_changed_macros(self, changed_macro_files: set[str]) -> set[str]:
        """Return the names of models whose output can change when the given macros change.

        *changed_macro_files* is a set of macro file paths in the manifest's
        ``original_file_path`` form (relative to the dbt project root, e.g.
        ``macros/extract_course_id.sql``). A single ``.sql`` file may define
        several macros.

        Node ``depends_on.macros`` records only the macros a node references
        *directly*, not those reached transitively through other macros. So a
        change to a low-level helper macro (called only by other macros) would
        be invisible via a direct lookup. We therefore expand the changed
        macros to their transitive callers over the macro→macro dependency
        graph first, then flag every model whose direct macro dependencies
        intersect that closure.
        """
        affected_macro_ids = self.affected_macros(changed_macro_files)
        return {
            node.name
            for node in self.nodes.values()
            if node.is_model and affected_macro_ids.intersection(node.depends_on_macros)
        }

    def affected_macros(self, changed_macro_files: set[str]) -> set[str]:
        """Return the unique_ids of the macros defined in *changed_macro_files* and every macro that calls one.

        :rtype: set[str]
        """
        changed_macro_ids = {
            uid for uid, macro in self.macros.items() if macro.original_file_path in changed_macro_files
        }
        if not changed_macro_ids:
            return set()

        # Reverse edges: macro unique_id -> macros that reference it.
        callers: dict[str, set[str]] = {}
        for uid, macro in self.macros.items():
            for dep in macro.depends_on_macros:
                callers.setdefault(dep, set()).add(uid)

        # Transitive closure: changed macros plus every macro that (transitively) calls them.
        affected_macro_ids: set[str] = set(changed_macro_ids)
        stack = list(changed_macro_ids)
        while stack:
            current = stack.pop()
            for caller in callers.get(current, ()):
                if caller not in affected_macro_ids:
                    affected_macro_ids.add(caller)
                    stack.append(caller)
        return affected_macro_ids


def _parse_node(node_data: dict[str, Any]) -> ManifestModel:
    """Convert a raw manifest node dict into a :class:`ManifestModel`."""
    columns: dict[str, ManifestColumn] = {}
    for col_name, col_data in node_data.get("columns", {}).items():
        columns[col_name.lower()] = ManifestColumn(
            name=col_name.lower(),
            description=col_data.get("description", ""),
            data_type=col_data.get("data_type", ""),
        )

    depends_on = node_data.get("depends_on", {})

    return ManifestModel(
        unique_id=node_data["unique_id"],
        name=node_data.get("name", ""),
        resource_type=node_data.get("resource_type", "model"),
        original_file_path=node_data.get("original_file_path", ""),
        schema=node_data.get("schema", ""),
        database=node_data.get("database", ""),
        materialized=(node_data.get("config") or {}).get("materialized", ""),
        columns=columns,
        depends_on=depends_on.get("nodes", []),
        depends_on_macros=depends_on.get("macros", []),
        identifier=node_data.get("identifier") or "",
        meta=(node_data.get("config") or {}).get("meta") or {},
        tags=node_data.get("tags") or [],
        alias=node_data.get("alias") or "",
        custom_schema=(node_data.get("config") or {}).get("schema") or "",
        # dbt writes it as `<package>://<path>`.
        patch_path=(node_data.get("patch_path") or "").partition("://")[2],
    )


# `to: ref('dim_discount')` / `to: ref('open_learning', 'dim_discount')` — the
# last quoted segment is the model name in either spelling.
_REF_MODEL_NAME = re.compile(r"ref\s*\(\s*(?:[^)]*,)?\s*['\"]([^'\"]+)['\"]")


def _parse_relationship_test(node_data: dict[str, Any]) -> ForeignKeyRef | None:
    """Convert a ``relationships`` test node into a :class:`ForeignKeyRef`.

    Returns None for any other test, and for a ``relationships`` test pointed
    at a ``source()`` rather than a ``ref()`` — a source is a relation dbt does
    not build, so it mints no key that could be regenerated.
    """
    metadata = node_data.get("test_metadata") or {}
    if metadata.get("name") != "relationships":
        return None
    kwargs = metadata.get("kwargs") or {}
    child_column = kwargs.get("column_name") or node_data.get("column_name")
    parent_column = kwargs.get("field")
    child_unique_id = node_data.get("attached_node")
    match = _REF_MODEL_NAME.search(kwargs.get("to") or "")
    if not (child_column and parent_column and child_unique_id and match):
        return None
    return ForeignKeyRef(
        child_unique_id=child_unique_id,
        child_column=str(child_column).lower(),
        parent_name=match.group(1),
        parent_column=str(parent_column).lower(),
    )


def _parse_macro(macro_data: dict[str, Any]) -> ManifestMacro:
    """Convert a raw manifest macro dict into a :class:`ManifestMacro`."""
    return ManifestMacro(
        unique_id=macro_data["unique_id"],
        name=macro_data.get("name", ""),
        package_name=macro_data.get("package_name", ""),
        original_file_path=macro_data.get("original_file_path", ""),
        depends_on_macros=macro_data.get("depends_on", {}).get("macros", []),
    )


def load_manifest(manifest_path: Path) -> ManifestRegistry:
    """Load and parse a dbt ``manifest.json`` file into a :class:`ManifestRegistry`."""
    return registry_from_manifest(json.loads(manifest_path.read_text()))


def registry_from_manifest(raw: dict[str, Any]) -> ManifestRegistry:
    """Build a :class:`ManifestRegistry` from an already-decoded manifest.

    Split out from :func:`load_manifest` so a caller that needs the raw
    manifest as well (``raw_code``, say, which the registry deliberately does
    not carry — it would roughly double the resident size of a 20MB manifest)
    can decode the JSON once instead of twice.
    """
    registry = ManifestRegistry()

    all_nodes: dict[str, Any] = {}
    # dbt keeps models, seeds, snapshots, and schema tests all under "nodes"
    # (discriminated by resource_type); only sources live in a separate top-level
    # key. There are no top-level "seeds"/"snapshots" keys to read.
    all_nodes.update(raw.get("nodes", {}))
    all_nodes.update(raw.get("sources", {}))

    for uid, node_data in all_nodes.items():
        model = _parse_node(node_data)
        registry.nodes[uid] = model
        if model.is_model or model.resource_type in {"seed", "snapshot"}:
            # Seeds and snapshots are ref()-able just like models and carry column
            # metadata when a schema.yml is present, so index them for upstream
            # resolution.
            registry.by_name[model.name] = model
        elif model.resource_type == "source":
            # Index by "source_name.table_name" matching the sql_parser placeholder format
            source_name = node_data.get("source_name", "")
            table_name = node_data.get("name", "")
            if source_name and table_name:
                registry.sources[f"{source_name}.{table_name}"] = model

    registry.unit_tests = {uid: _parse_node(node_data) for uid, node_data in raw.get("unit_tests", {}).items()}

    for node_data in raw.get("nodes", {}).values():
        fk = _parse_relationship_test(node_data)
        if fk is not None:
            registry.foreign_keys.setdefault(fk.child_unique_id, []).append(fk)

    for versions in raw.get("disabled", {}).values():
        for node_data in versions:
            if node_data.get("resource_type") == "model":
                registry.disabled[node_data["name"]] = _parse_node(node_data)

    for uid, macro_data in raw.get("macros", {}).items():
        registry.macros[uid] = _parse_macro(macro_data)

    # Build child map (reverse of depends_on)
    for uid, model in registry.nodes.items():
        for parent_uid in model.depends_on:
            registry.children.setdefault(parent_uid, [])
            if uid not in registry.children[parent_uid]:
                registry.children[parent_uid].append(uid)

    return registry


def find_manifest(dbt_dir: Path) -> Path | None:
    """Find the dbt manifest.json in common locations relative to *dbt_dir*."""
    candidates = [
        dbt_dir / "target" / "manifest.json",
        dbt_dir / "manifest.json",
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return None
