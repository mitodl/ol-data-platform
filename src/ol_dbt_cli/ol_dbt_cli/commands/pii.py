"""`ol-dbt pii` — resolve PII tags from source declarations and lineage, and write them to OpenMetadata.

See ``ol_dbt_cli.lib.pii_lineage`` for how a column's tag is decided and
``ol_dbt_cli.lib.pii_sync`` for what sync writes.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

from cyclopts import App, Parameter
from rich.console import Console
from rich.markup import escape

from ol_dbt_cli.commands._openmetadata_output import DatabaseOption, apply_patch, console, say
from ol_dbt_cli.lib.git_utils import get_repo_root
from ol_dbt_cli.lib.openmetadata import OpenMetadataClient, OpenMetadataError, default_database, quote_fqn
from ol_dbt_cli.lib.pii_lineage import Resolution, read_parents, resolve, upstream
from ol_dbt_cli.lib.pii_sync import (
    SYNCED_RESOURCE_TYPES,
    TABLE_FIELDS,
    clearing_ops,
    patch_ops,
    relation_tags,
    restore_ops,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

err_console = Console(stderr=True)

pii_app = App(
    name="pii",
    help="Resolve PII tags from source declarations through column lineage, and write them to OpenMetadata.",
)

ManifestOption = Annotated[
    str | None,
    Parameter(
        name=["--manifest"],
        help="dbt manifest with compiled SQL (production's). Defaults to <dbt-dir>/target/manifest.json.",
    ),
]
CatalogOption = Annotated[
    str | None,
    Parameter(name=["--catalog"], help="The manifest's catalog.json. Defaults to <dbt-dir>/target/catalog.json."),
]
DbtDirOption = Annotated[str, Parameter(name=["--dbt-dir"], help="dbt project directory.")]
UpstreamManifestOption = Annotated[
    str | None,
    Parameter(
        name=["--upstream-manifest"],
        help=(
            "Manifest of the build that makes the tables this one reads through sources, e.g. the Trino build's "
            "for the StarRocks b2b views, which read the dimensional tables back. Those sources take its tags."
        ),
    ),
]
UpstreamCatalogOption = Annotated[
    str | None,
    Parameter(name=["--upstream-catalog"], help="The upstream manifest's catalog.json. Required with it."),
]
WithoutCatalogOption = Annotated[
    bool,
    Parameter(
        name=["--without-catalog"],
        help=(
            "Read no catalog.json for the manifest, for a build that uploads none (the StarRocks build). "
            "`select *` then expands only to the columns the manifest or the upstream catalog lists."
        ),
    ),
]
CompiledOnlyOption = Annotated[
    bool,
    Parameter(
        name=["--compiled-only"],
        help=(
            "Leave out the models the manifest has no compiled SQL for, for a build that compiles only its "
            "selection (the StarRocks build compiles only the b2b views): the others are another build's, so "
            "they are neither synced nor reported unread, unless a compiled model reads one."
        ),
    ),
]
EMPTY_CATALOG: dict[str, Any] = {"nodes": {}, "sources": {}}
BUILT_RESOURCE_TYPES = SYNCED_RESOURCE_TYPES - {"source"}
SQL_RESOURCE_TYPES = {"model", "snapshot"}


def _uncompiled(manifest: dict[str, Any], resolution: Resolution) -> set[str]:
    """Return the models and snapshots with no compiled SQL that no compiled node reads, at any depth.

    A node reads its parents directly, and a model through a source that names
    its relation (see :attr:`Resolution.aliases`). Only a model with a tagged
    parent records a failure, so one two hops above a compiled view is the
    only report that the view's tags are missing.
    """
    nodes = manifest["nodes"]
    read: set[str] = set()
    pending = [
        parent
        for uid, node in nodes.items()
        if node.get("compiled_code")
        for parent in read_parents(uid, node, resolution.aliases)
    ]
    while pending:
        uid = pending.pop()
        if uid not in read:
            read.add(uid)
            if uid in nodes:
                pending.extend(read_parents(uid, nodes[uid], resolution.aliases))
    return {
        uid
        for uid, node in nodes.items()
        if node["resource_type"] in SQL_RESOURCE_TYPES and not node.get("compiled_code") and uid not in read
    }


def _load(  # noqa: PLR0913
    dbt_dir: str,
    manifest_path: str | None,
    catalog_path: str | None,
    upstream_manifest_path: str | None = None,
    upstream_catalog_path: str | None = None,
    *,
    without_catalog: bool = False,
    compiled_only: bool = False,
) -> tuple[dict[str, Any], Resolution]:
    if (upstream_manifest_path is None) != (upstream_catalog_path is None):
        err_console.print("[red]Error:[/] pass --upstream-manifest and --upstream-catalog together.")
        sys.exit(1)
    if without_catalog and catalog_path:
        err_console.print("[red]Error:[/] pass --catalog or --without-catalog, not both.")
        sys.exit(1)
    target = get_repo_root() / dbt_dir / "target"
    manifest = json.loads(Path(manifest_path or target / "manifest.json").read_text())
    catalog = (
        EMPTY_CATALOG if without_catalog else json.loads(Path(catalog_path or target / "catalog.json").read_text())
    )
    try:
        built_elsewhere = None
        if upstream_manifest_path and upstream_catalog_path:
            upstream_manifest = json.loads(Path(upstream_manifest_path).read_text())
            upstream_catalog = json.loads(Path(upstream_catalog_path).read_text())
            upstream_resolution = resolve(upstream_manifest, upstream_catalog)
            for unique_id, reason in sorted(upstream_resolution.failures.items()):
                say("yellow", "unread", f"{unique_id} (upstream)", f"its SQL could not be read: {reason}")
            _say_conflicts(upstream_resolution, " (upstream)")
            built_elsewhere = upstream(upstream_manifest, upstream_catalog, upstream_resolution)
        resolution = resolve(manifest, catalog, built_elsewhere)
    except ValueError as exc:
        err_console.print(f"[red]Error:[/] {escape(str(exc))}")
        sys.exit(1)
    nodes = {**manifest["sources"], **manifest["nodes"]}
    if compiled_only:
        uncompiled = _uncompiled(manifest, resolution)
        nodes = {uid: node for uid, node in nodes.items() if uid not in uncompiled}
        resolution.failures = {uid: r for uid, r in resolution.failures.items() if uid not in uncompiled}
    for unique_id, reason in sorted(resolution.failures.items()):
        say("yellow", "unread", unique_id, f"its SQL could not be read, so nothing propagates through it: {reason}")
    _say_conflicts(resolution)
    return nodes, resolution


def _say_conflicts(resolution: Resolution, suffix: str = "") -> None:
    for conflict in resolution.conflicts:
        say(
            "yellow",
            "conflict",
            f"{conflict.unique_id}.{conflict.column}{suffix}",
            f"keeps {conflict.kept.tag} from {conflict.kept.via}; overrides {conflict.overridden.tag} "
            f"({conflict.overridden.origin}) from {conflict.overridden.via}",
        )


@pii_app.command
def report(
    *,
    model: Annotated[
        list[str] | None,
        Parameter(name=["--model", "-m"], help="Only print these models or sources (by name). Repeatable."),
    ] = None,
    manifest_path: ManifestOption = None,
    catalog_path: CatalogOption = None,
    upstream_manifest_path: UpstreamManifestOption = None,
    upstream_catalog_path: UpstreamCatalogOption = None,
    without_catalog: WithoutCatalogOption = False,
    compiled_only: CompiledOnlyOption = False,
    dbt_dir: DbtDirOption = "src/ol_dbt",
) -> None:
    """Print each tagged column with its tag and where the tag came from.

    Conflicts (a declaration or glossary term that differs from what lineage
    gives) and models whose SQL could not be read are printed first. Exits
    non-zero only when a column declares more than one PII tag.
    """
    nodes, resolution = _load(
        dbt_dir,
        manifest_path,
        catalog_path,
        upstream_manifest_path,
        upstream_catalog_path,
        without_catalog=without_catalog,
        compiled_only=compiled_only,
    )
    for unique_id in sorted(resolution.tags):
        if unique_id not in nodes or (model and nodes[unique_id]["name"] not in model):
            continue
        console.print(f"[bold]{escape(unique_id)}[/]")
        for column, tag in sorted(resolution.tags[unique_id].items()):
            console.print(f"  {escape(column)}: {tag.tag} ({tag.origin}, {escape(tag.via)})")


def _set_after_clear(
    client: OpenMetadataClient,
    fqn: str,
    table: dict[str, Any],
    clearing: list[dict[str, Any]],
    ops: list[dict[str, Any]],
) -> None:
    """Send *ops* once *clearing* has landed, and if that fails, put back what *clearing* removed and then re-raise.

    The clear leaves a column with no PII label until the set lands, so a set
    that fails (an error status or a dropped connection, which may still have
    applied it) re-reads the table and restores the labels on each cleared
    column that did not get its new one.
    """
    path = f"/v1/tables/{table['id']}"
    try:
        apply_patch(client, fqn, path, ops, dry_run=False)
    except (OpenMetadataError, OSError):
        try:
            live = client.request("GET", path, query={"fields": TABLE_FIELDS})
            if restore := restore_ops(table, live, clearing, ops):
                apply_patch(client, f"{fqn} (restore)", path, restore, dry_run=False)
        except (OpenMetadataError, OSError) as restore_exc:
            say("bold red", "failed", f"{fqn} (restore)", f"cleared columns have no PII label: {restore_exc}")
        raise


def _kinds_naming_no_database(nodes: Iterable[dict[str, Any]]) -> list[str]:
    """Return "models" and/or "sources" for each kind the manifest has but names no database on.

    A manifest can name a database on its sources and none on its models (a
    StarRocks build's sources name their catalog, its models none), so the two
    are checked apart.
    """
    kinds: dict[str, list[bool]] = {"models": [], "sources": []}
    for node in nodes:
        if node["resource_type"] in BUILT_RESOURCE_TYPES:
            kinds["models"].append(bool(node.get("database")))
        elif node["resource_type"] == "source":
            kinds["sources"].append(bool(node.get("database")))
    return [kind for kind, named in kinds.items() if named and not any(named)]


@pii_app.command
def sync(  # noqa: PLR0913
    *,
    service: Annotated[
        str,
        Parameter(
            name=["--service"],
            help='OpenMetadata database service that dbt relations live under, e.g. "Starburst Galaxy".',
        ),
    ],
    database: DatabaseOption = None,
    manifest_path: ManifestOption = None,
    catalog_path: CatalogOption = None,
    without_catalog: WithoutCatalogOption = False,
    compiled_only: CompiledOnlyOption = False,
    upstream_manifest_path: UpstreamManifestOption = None,
    upstream_catalog_path: UpstreamCatalogOption = None,
    dbt_dir: DbtDirOption = "src/ol_dbt",
    dry_run: Annotated[
        bool,
        Parameter(name=["--dry-run"], help="Read OpenMetadata and report what would change; write nothing."),
    ] = False,
) -> None:
    """Write every resolved PII tag to its column in OpenMetadata, and drop tags the sync set that no longer resolve.

    Reads OM_SERVER_URL and OM_BOT_JWT_TOKEN. Visits every model, snapshot,
    seed and source in the manifest, once per table: nodes that name the same
    relation (a dimensional model its own source reads back) are patched
    together. A column whose tag stopped resolving loses the label the sync
    gave it, except downstream of a model whose SQL could not be read, where
    tags are only added. A relation OpenMetadata has not catalogued yet is
    skipped and tagged by a later sync. Exits non-zero when any table failed
    to patch or any model's SQL could not be read, in this build or in the
    upstream one where a synced table reads it; the rest still syncs.

    To tag the StarRocks b2b views, sync the StarRocks build's manifest with
    ``--service StarRocks --database default_catalog --without-catalog
    --compiled-only`` and the Trino build's manifest and catalog as
    ``--upstream-*``: the views read the dimensional tables that build makes.
    """
    nodes, resolution = _load(
        dbt_dir,
        manifest_path,
        catalog_path,
        upstream_manifest_path,
        upstream_catalog_path,
        without_catalog=without_catalog,
        compiled_only=compiled_only,
    )
    default_database(nodes.values(), database)
    if unplaced := _kinds_naming_no_database(nodes.values()):
        # dbt-starrocks leaves `database` null on what it builds, so those relations would all be skipped.
        err_console.print(
            f"[red]Error:[/] no {' or '.join(unplaced)} in the manifest names a database. Pass --database with the "
            "one OpenMetadata files them under: default_catalog for a StarRocks build into its internal catalog, "
            "ol_data_lake_production for one into the lake."
        )
        sys.exit(1)
    client = OpenMetadataClient.from_env()
    failures = 0
    uncatalogued = 0
    for fqn, (wanted, complete) in sorted(relation_tags(nodes, resolution, service).items()):
        try:
            table = client.get_or_none(f"/v1/tables/name/{quote_fqn(fqn)}", query={"fields": TABLE_FIELDS})
            if table is None:
                uncatalogued += 1
                continue
            ops = patch_ops(table, wanted, remove_unresolved=complete)
            if clearing := clearing_ops(table, ops):
                apply_patch(client, f"{fqn} (clear)", f"/v1/tables/{table['id']}", clearing, dry_run=dry_run)
                if not dry_run:
                    _set_after_clear(client, fqn, table, clearing, ops)
                    continue
            if ops or wanted:
                apply_patch(client, fqn, f"/v1/tables/{table['id']}", ops, dry_run=dry_run, unchanged="tags match")
        except (OpenMetadataError, OSError) as exc:
            say("bold red", "failed", fqn, str(exc))
            failures += 1
    say("green", "done", service, f"{uncatalogued} relations are not in OpenMetadata yet")
    # A model the upstream build could not read leaves what reads it here incomplete with no failure of this build's.
    if failures or resolution.failures or resolution.incomplete & nodes.keys():
        sys.exit(1)
