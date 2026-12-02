"""`ol-dbt pii` — resolve PII tags from source declarations and lineage, and write them to OpenMetadata.

See ``ol_dbt_cli.lib.pii_lineage`` for how a column's tag is decided and
``ol_dbt_cli.lib.pii_sync`` for what sync writes.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Annotated, Any

from cyclopts import App, Parameter
from rich.console import Console
from rich.markup import escape

from ol_dbt_cli.commands._openmetadata_output import DatabaseOption, apply_patch, console, say
from ol_dbt_cli.lib.git_utils import get_repo_root
from ol_dbt_cli.lib.openmetadata import OpenMetadataClient, OpenMetadataError, default_database, quote_fqn
from ol_dbt_cli.lib.pii_lineage import Resolution, resolve
from ol_dbt_cli.lib.pii_sync import TABLE_FIELDS, clearing_ops, patch_ops, restore_ops, table_fqn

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


def _load(dbt_dir: str, manifest_path: str | None, catalog_path: str | None) -> tuple[dict[str, Any], Resolution]:
    target = get_repo_root() / dbt_dir / "target"
    manifest = json.loads(Path(manifest_path or target / "manifest.json").read_text())
    catalog = json.loads(Path(catalog_path or target / "catalog.json").read_text())
    try:
        resolution = resolve(manifest, catalog)
    except ValueError as exc:
        err_console.print(f"[red]Error:[/] {escape(str(exc))}")
        sys.exit(1)
    for unique_id, reason in sorted(resolution.failures.items()):
        say("yellow", "unread", unique_id, f"its SQL could not be read, so nothing propagates through it: {reason}")
    for conflict in resolution.conflicts:
        say(
            "yellow",
            "conflict",
            f"{conflict.unique_id}.{conflict.column}",
            f"keeps {conflict.kept.tag} from {conflict.kept.via}; lineage gives {conflict.propagated.tag} "
            f"from {conflict.propagated.via}",
        )
    return {**manifest["sources"], **manifest["nodes"]}, resolution


@pii_app.command
def report(
    *,
    model: Annotated[
        list[str] | None,
        Parameter(name=["--model", "-m"], help="Only print these models or sources (by name). Repeatable."),
    ] = None,
    manifest_path: ManifestOption = None,
    catalog_path: CatalogOption = None,
    dbt_dir: DbtDirOption = "src/ol_dbt",
) -> None:
    """Print each tagged column with its tag and where the tag came from.

    Conflicts (a declaration or glossary term that differs from what lineage
    gives) and models whose SQL could not be read are printed first. Exits
    non-zero only when a column declares more than one PII tag.
    """
    nodes, resolution = _load(dbt_dir, manifest_path, catalog_path)
    for unique_id in sorted(resolution.tags):
        if model and nodes[unique_id]["name"] not in model:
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
    dbt_dir: DbtDirOption = "src/ol_dbt",
    dry_run: Annotated[
        bool,
        Parameter(name=["--dry-run"], help="Read OpenMetadata and report what would change; write nothing."),
    ] = False,
) -> None:
    """Write every resolved PII tag to its column in OpenMetadata, and drop tags the sync set that no longer resolve.

    Reads OM_SERVER_URL and OM_BOT_JWT_TOKEN. Visits every model, snapshot,
    seed and source in the manifest, so a column whose tag stopped resolving
    loses the label the sync gave it, except downstream of a model whose SQL
    could not be read, where tags are only added. A relation OpenMetadata has
    not catalogued yet is skipped and tagged by a later sync. Exits non-zero
    when any table failed to patch or any model's SQL could not be read; the
    rest still syncs.
    """
    nodes, resolution = _load(dbt_dir, manifest_path, catalog_path)
    default_database(nodes.values(), database)
    if not any(node.get("database") for node in nodes.values()):
        # A StarRocks manifest leaves `database` null, so no relation would resolve.
        err_console.print(
            "[red]Error:[/] no node in the manifest names a database; pass --database (e.g. ol_data_lake_production)."
        )
        sys.exit(1)
    synced = {
        unique_id: node
        for unique_id, node in nodes.items()
        if node["resource_type"] in {"model", "snapshot", "seed", "source"} and node.get("database")
    }
    # A source can name a table this project builds (b2b_analytics reads the
    # dimensional tables as a source). The model's tags are the table's; the
    # source declares none, and syncing it would strip them again.
    built = {table_fqn(node, service) for node in synced.values() if node["resource_type"] != "source"}
    client = OpenMetadataClient.from_env()
    failures = 0
    uncatalogued = 0
    for unique_id, node in sorted(synced.items()):
        fqn = table_fqn(node, service)
        if node["resource_type"] == "source" and fqn in built:
            continue
        try:
            table = client.get_or_none(f"/v1/tables/name/{quote_fqn(fqn)}", query={"fields": TABLE_FIELDS})
            if table is None:
                uncatalogued += 1
                continue
            wanted = resolution.tags.get(unique_id, {})
            ops = patch_ops(table, wanted, remove_unresolved=unique_id not in resolution.incomplete)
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
    if failures or resolution.failures:
        sys.exit(1)
