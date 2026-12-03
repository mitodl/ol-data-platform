"""Manifest entries, in dbt's manifest.json shape, for tests that build a registry."""

from __future__ import annotations

from typing import Any


def manifest_node(
    unique_id: str,
    name: str,
    resource_type: str,
    *,
    depends_on: list[str] | None = None,
    columns: dict[str, Any] | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return a ``nodes``/``sources`` entry; *extra* overrides or adds any field."""
    node = {
        "unique_id": unique_id,
        "name": name,
        "resource_type": resource_type,
        "original_file_path": f"models/{name}.sql",
        "schema": "s",
        "database": "d",
        "columns": columns or {},
        "depends_on": {"nodes": depends_on or [], "macros": []},
    }
    if extra:
        node.update(extra)
    return node


def macro_node(name: str, file: str, macros: list[str]) -> tuple[str, dict[str, Any]]:
    """Return a ``macros`` entry and its unique_id, for a macro in the open_learning project."""
    uid = f"macro.open_learning.{name}"
    return uid, {
        "unique_id": uid,
        "name": name,
        "package_name": "open_learning",
        "original_file_path": file,
        "depends_on": {"macros": macros},
    }
