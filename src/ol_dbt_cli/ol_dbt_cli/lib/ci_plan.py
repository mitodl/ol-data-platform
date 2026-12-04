"""What a pull request's CI build makes on the CI lake.

The ``ci`` target cannot defer: dbt-starrocks records a lake relation without
its catalog, so a deferred parent would resolve in ``ol_data_lake_ci`` under
another environment's schema names. A CI build therefore makes every parent of
what it builds, from the fixture tables ``ol-dbt fixtures load --env ci`` writes
to the CI raw schema. That makes the selection dbt's ``@``: the changed nodes,
everything downstream of them, and every parent of those.

A node whose lineage reads a source with no fixture cannot build there, and
nor can anything downstream of it. Those are left out and reported, not failed
on: fixtures cover a few dozen raw tables, so most changes reach one that has
none, and the rest of the selection still says whether the change builds.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from ol_dbt_cli.lib.manifest import ManifestRegistry

CI_BUILT_RESOURCE_TYPES = frozenset({"model", "snapshot", "seed"})
"""What a CI build makes a table for. A seed's rows come from its file, so it never lacks a fixture."""


@dataclass(frozen=True)
class CiPlan:
    """The nodes a CI build makes, and the ones it leaves out for want of fixtures."""

    changed: tuple[str, ...]
    """Names of the buildable nodes the change touches."""
    build: tuple[str, ...]
    """Names to pass to ``--select``: the ``@`` selection less what cannot build."""
    missing: dict[str, tuple[str, ...]] = field(default_factory=dict)
    """Each changed node that cannot build, to the sources in its lineage with no fixture."""
    skipped: tuple[str, ...] = ()
    """Names of the other nodes in the ``@`` selection that cannot build."""


PROJECT_FILES = frozenset({"dbt_project.yml", "packages.yml", "package-lock.yml", "dependencies.yml", "profiles.yml"})
"""Files whose change can alter any node, so a change to one builds everything."""

MACRO_DIRS = ("macros/", "tests/generic/")
"""Where the project's macros live (its ``macro-paths``, and generic tests)."""


def changed_nodes(manifest: ManifestRegistry, changed_files: Iterable[str]) -> set[str]:
    """Return the unique_ids of the buildable nodes a change touches.

    A node is touched when its own file changed, the properties YAML that
    documents it did (tests and config live there), or a macro it calls,
    directly or through other macros. A touched source stands for the nodes
    that read it, and a touched test or unit test for the nodes it tests.

    Everything is touched when a project file (:data:`PROJECT_FILES`) changed,
    or a macro file whose macros no node calls, or a macro file the manifest
    no longer has (deleted or moved): dbt calls some macros itself
    (``generate_schema_name``, materializations) without recording the
    dependency, and a macro nothing calls changes nothing, so it costs only a
    longer build.

    :param changed_files: changed paths relative to the dbt project root, in the
        manifest's ``original_file_path`` form
    :returns: unique_ids of models, snapshots and seeds
    :rtype: set[str]
    """
    files = set(changed_files)
    every_built = {uid for uid, node in manifest.nodes.items() if node.resource_type in CI_BUILT_RESOURCE_TYPES}
    if files & PROJECT_FILES:
        return every_built
    known_macro_files = {macro.original_file_path for macro in manifest.macros.values()}
    if any(path.startswith(MACRO_DIRS) and path.endswith(".sql") and path not in known_macro_files for path in files):
        return every_built
    called = {macro for node in manifest.nodes.values() for macro in node.depends_on_macros}
    macro_files = known_macro_files & files
    if any(called.isdisjoint(manifest.affected_macros({path})) for path in macro_files):
        return every_built
    macros = manifest.affected_macros(macro_files)

    found: set[str] = set()
    for uid, node in [*manifest.nodes.items(), *manifest.unit_tests.items()]:
        touched = (
            node.original_file_path in files
            or (node.patch_path and node.patch_path in files)
            or not macros.isdisjoint(node.depends_on_macros)
        )
        if not touched:
            continue
        if node.resource_type in CI_BUILT_RESOURCE_TYPES:
            found.add(uid)
        elif node.resource_type == "source":
            found |= set(manifest.children.get(uid, [])) & every_built
        elif node.resource_type in {"test", "unit_test"}:
            found |= set(node.depends_on) & every_built
    return found


def _source_label(schema: str, table: str, raw_schema: str) -> str:
    return table if schema == raw_schema else f"{schema}.{table}"


def plan_ci_build(manifest: ManifestRegistry, changed: set[str], raw_schema: str, fixture_tables: set[str]) -> CiPlan:
    """Return what a CI build of *changed* makes.

    :param changed: unique_ids from :func:`changed_nodes`
    :param raw_schema: the schema the ``ci`` target's sources resolve to
    :param fixture_tables: the raw tables ``ol-dbt fixtures load`` creates there
    :rtype: CiPlan
    """

    def built(uid: str) -> bool:
        node = manifest.nodes.get(uid)
        return node is not None and node.resource_type in CI_BUILT_RESOURCE_TYPES

    unfixtured: dict[str, set[str]] = {}

    def lacking(uid: str) -> set[str]:
        """Return the sources in *uid*'s lineage with no fixture."""
        if uid not in unfixtured:
            node = manifest.nodes[uid]
            found: set[str] = set()
            if node.resource_type == "source":
                table = node.identifier or node.name
                if node.schema != raw_schema or table not in fixture_tables:
                    found.add(_source_label(node.schema, table, raw_schema))
            else:
                for parent in node.depends_on:
                    if parent in manifest.nodes:
                        found |= lacking(parent)
            unfixtured[uid] = found
        return unfixtured[uid]

    def closure(start: set[str], *, downstream: bool) -> set[str]:
        seen = set(start)
        stack = list(start)
        while stack:
            current = stack.pop()
            following = manifest.children.get(current, []) if downstream else manifest.nodes[current].depends_on
            for other in following:
                if other not in seen and built(other):
                    seen.add(other)
                    stack.append(other)
        return seen

    selection = closure(closure(changed, downstream=True), downstream=False)

    def name(uid: str) -> str:
        return manifest.nodes[uid].name

    return CiPlan(
        changed=tuple(sorted(name(uid) for uid in changed)),
        build=tuple(sorted(name(uid) for uid in selection if not lacking(uid))),
        missing={name(uid): tuple(sorted(lacking(uid))) for uid in sorted(changed, key=name) if lacking(uid)},
        skipped=tuple(sorted(name(uid) for uid in selection - changed if lacking(uid))),
    )
