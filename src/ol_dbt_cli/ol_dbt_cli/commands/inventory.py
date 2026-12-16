"""`ol-dbt inventory` — checks over the ingestion inventory.

The inventory is the human source of truth for what we load: one file per
`(deployment, layer)` unit under ``ingestion/inventory/units/``. See
``docs/specs/INGESTION_INVENTORY_SPEC.md``.

Lives under the dbt CLI because dbt source generation is its first consumer and
because `ol-dbt validate` already has the severity/report plumbing these checks
want. The rules themselves are in ``ol_dbt_cli.lib.inventory``, which imports
neither dbt nor duckdb so it can move to a standalone package when phase 2's dlt
sources need it.
"""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal, cast

import yaml
from cyclopts import App, Parameter
from rich.console import Console
from rich.markup import escape

from ol_dbt_cli.lib.airbyte_archive import (
    active_connections,
    archive_tables,
    diff_tables,
    plan_unregister,
    raw_lake,
    unregister_tables,
)
from ol_dbt_cli.lib.cursor_audit import Verdict, audit, select_units
from ol_dbt_cli.lib.dbt_executable import dbt_executable
from ol_dbt_cli.lib.git_utils import get_repo_root, resolve_merge_base
from ol_dbt_cli.lib.glue_schema import (
    DEFAULT_GLUE_DATABASE,
    catalog_entries,
    columns_by_table,
    delete_catalog_entries,
)
from ol_dbt_cli.lib.inventory import (
    DEFAULT_INVENTORY_DIR,
    KEYSET_TABLES_PATH,
    RETIRED_FILENAME,
    RenderError,
    Unit,
    check_drift,
    check_removals,
    frozen_tables,
    keyset_raw_tables,
    load_retired,
    load_snapshot,
    load_snapshot_at_ref,
    load_units,
    reconcile_dbt,
    reconcile_warehouse,
    render_airbyte,
    render_dagster_intervals,
    render_dbt_metadata_columns,
    render_keyset_tables,
    retired_pairs,
    validate_inventory,
)
from ol_dbt_cli.lib.qa_observation import (
    OBSERVATION_FILENAME,
    QA_GLUE_DATABASE,
    observe_glue,
    observed_tables,
    render_observation,
    uncounted_tables,
)
from ol_dbt_cli.lib.raw_history import render_history, stale_history_files, write_history_files
from ol_dbt_cli.lib.validation import Severity, ValidationIssue, ValidationReport
from ol_dbt_cli.lib.yaml_registry import SchemaFileError, collect_source_table_definitions, collect_source_tables

console = Console()
err_console = Console(stderr=True)

inventory_app = App(
    name="inventory",
    help="Validate and report on the ingestion inventory.",
)

SEVERITY_STYLE = {
    Severity.ERROR: "bold red",
    Severity.WARNING: "yellow",
    Severity.INFO: "dim",
}


@inventory_app.command
def validate(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(
            name=["--inventory-dir", "-i"],
            help="Directory holding vocabulary.yml, schema/ and units/.",
        ),
    ] = DEFAULT_INVENTORY_DIR,
    output_format: Annotated[
        str,
        Parameter(
            name=["--format", "-f"],
            help="Output format: text (default) or json.",
        ),
    ] = "text",
) -> None:
    """Check every unit against the schema, the vocabulary and the §3.3 rules.

    Exits non-zero if anything is an ERROR, so CI can gate on it.
    """
    report = ValidationReport()
    try:
        units = validate_inventory(inventory_dir, report)
    except FileNotFoundError as error:
        # The message carries a filesystem path, which may contain brackets.
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)

    if output_format == "json":
        _emit_json(report.issues)
    else:
        _emit_text(report.issues)
        tables = sum(len(unit.tables) for unit in units)
        console.print(
            f"\n[bold]Summary:[/] {len(units)} unit(s), {tables} table(s), "
            f"{len(report.errors)} error(s), {len(report.warnings)} warning(s)."
        )

    if report.errors:
        sys.exit(1)


@inventory_app.command(name="check-removals")
def check_removals_command(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(
            name=["--inventory-dir", "-i"],
            help="Directory holding vocabulary.yml, schema/, units/ and retired.yml.",
        ),
    ] = DEFAULT_INVENTORY_DIR,
    base_ref: Annotated[
        str,
        Parameter(
            name=["--base-ref", "-b"],
            help="Branch to compare against; the diff runs from its merge base with HEAD.",
        ),
    ] = "origin/main",
    output_format: Annotated[
        str,
        Parameter(name=["--format", "-f"], help="Output format: text (default) or json."),
    ] = "text",
) -> None:
    """Fail on any table this change dropped from the inventory without saying so.

    A dropped entry means the loader simply stops loading — no error anywhere,
    and a dbt model that quietly goes stale (§7.2). Acknowledge a removal in
    `retired.yml` with a date and a reason, or, for a rename, with `renamed_from:`
    on the entry that replaced it.

    Exits non-zero if anything is an ERROR. These findings are not baselineable:
    they are always fixable by editing text in the same pull request.
    """
    report = ValidationReport()
    try:
        repo_root = get_repo_root(inventory_dir if inventory_dir.exists() else Path.cwd())
        merge_base = resolve_merge_base(base_ref, repo_root=repo_root)
    except RuntimeError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)

    previous = load_snapshot_at_ref(inventory_dir, merge_base, repo_root=repo_root)
    current = load_snapshot(inventory_dir)
    check_removals(previous, current, report)

    if output_format == "json":
        _emit_json(report.issues)
    else:
        _emit_text(report.issues)
        console.print(
            f"\n[bold]Summary:[/] compared {len(previous.units)} unit(s) at "
            f"{merge_base[:12]} against {len(current.units)} on disk — "
            f"{len(report.errors)} error(s), {len(report.warnings)} warning(s)."
        )

    if report.errors:
        sys.exit(1)


RENDER_TARGETS = ("airbyte", "dagster-intervals")


@inventory_app.command
def render(
    target: Annotated[
        str,
        Parameter(help=f"What to render: {', '.join(RENDER_TARGETS)}."),
    ],
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
    output: Annotated[
        Path | None,
        Parameter(name=["--output", "-o"], help="Write here instead of stdout."),
    ] = None,
) -> None:
    """Generate a downstream artifact from the inventory.

    `airbyte` emits the narrow JSON that is committed into ol-infrastructure
    beside the Pulumi stack that consumes it (§4) — it is not fetched, and no
    pipeline renders it. `dagster-intervals` emits the sync-cadence map that
    replaces the hand-maintained 32-entry literal in `definitions.py`, whose
    silent 24-hour default for a mistyped key is its own class of stale-source
    incident (§1.3).

    Deliberately does not validate first: a render of an inventory that fails
    some rule is a thing you sometimes want to look at, and CI runs `validate`
    on the same PR anyway. The one exception is an inventory whose render is
    undefined rather than merely wrong — a connection carrying a stream no table
    declares. That stops the render with a message rather than silently dropping
    the stream, because this JSON is applied to production Airbyte and a dropped
    stream is a connection reconfigured to stop carrying a table.
    """
    if target not in RENDER_TARGETS:
        err_console.print(f"[bold red]Unknown render target {escape(target)!r}. Expected one of: {RENDER_TARGETS}")
        sys.exit(1)

    units = load_units(inventory_dir)
    try:
        document: Any = render_airbyte(units) if target == "airbyte" else render_dagster_intervals(units)
    except RenderError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)
    text = json.dumps(document, indent=2, sort_keys=False, ensure_ascii=False) + "\n"

    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text)
        console.print(f"Wrote {escape(str(output))}")
    else:
        print(text, end="")  # noqa: T201


DBT_METADATA_MACRO_PATH = Path("src/ol_dbt/macros/_raw_metadata_columns.sql")


@inventory_app.command(name="metadata-columns")
def metadata_columns(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
    output: Annotated[
        Path,
        Parameter(name=["--output", "-o"], help="Macro file to render."),
    ] = DBT_METADATA_MACRO_PATH,
    write: Annotated[
        bool,
        Parameter(help="Write the file. Without it, check it is current and exit 1 if not."),
    ] = False,
) -> None:
    """Render the raw-metadata column map the dedup macro resolves through.

    Check mode is the point of the command, not an afterthought: the generated
    macro is committed, so the failure to guard against is an inventory edit
    that lands without regenerating it — after which dbt silently keeps
    deduplicating a cutover source on a column it no longer has. Run without
    `--write` in CI.
    """
    rendered = render_dbt_metadata_columns(load_units(inventory_dir))

    if write:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered)
        console.print(f"Wrote {escape(str(output))}")
        return

    current = output.read_text() if output.exists() else None
    if current == rendered:
        console.print(f"{escape(str(output))} is current.")
        return
    err_console.print(
        f"[bold red]{escape(str(output))} is stale. Regenerate with `ol-dbt inventory metadata-columns --write`."
    )
    sys.exit(1)


@inventory_app.command
def keysets(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
    output: Annotated[
        Path,
        Parameter(name=["--output", "-o"], help="JSON file to render."),
    ] = KEYSET_TABLES_PATH,
    write: Annotated[
        bool,
        Parameter(help="Write the file. Without it, check it is current and exit 1 if not."),
    ] = False,
) -> None:
    """Render the tables ol_dlt.keyset pulls keys-only reads of, by unit.

    The tables Airbyte syncs incrementally from a database never lose a row in
    raw when the source deletes it, so each gets a `<raw_table>__keyset` table
    of its current keys. Run without `--write` to check the committed file.
    """
    try:
        rendered = render_keyset_tables(load_units(inventory_dir))
    except RenderError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)

    if write:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered)
        console.print(f"Wrote {escape(str(output))}")
        return

    current = output.read_text() if output.exists() else None
    if current == rendered:
        console.print(f"{escape(str(output))} is current.")
        return
    err_console.print(f"[bold red]{escape(str(output))} is stale. Regenerate with `ol-dbt inventory keysets --write`.")
    sys.exit(1)


@inventory_app.command
def history(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
    write: Annotated[
        bool,
        Parameter(help="Write the files. Without it, check they are current and exit 1 if not."),
    ] = False,
) -> None:
    """Render the raw history snapshots, their docs and the keyset sources.

    Writes one snapshot file and one docs YAML per unit under
    src/ol_dbt/snapshots/raw_history/ for every table in history scope, the dbt
    sources of the keyset tables, and the delete-filter map the snapshot macro
    reads. Every file under raw_history/ is generated, so `--write` deletes one
    no unit produces any more. The docs list each snapshot's columns from its raw
    table's dbt source YAML, so a change there needs a regenerate too. Run without
    `--write` in CI, where a hand edit, or an inventory or source YAML change that
    was not regenerated, fails.
    """
    try:
        repo_root = get_repo_root(inventory_dir if inventory_dir.exists() else Path.cwd())
        rendered = render_history(
            load_units(inventory_dir),
            collect_source_table_definitions(repo_root / "src" / "ol_dbt" / "models", RAW_SOURCE_NAME),
        )
    except (RenderError, RuntimeError, SchemaFileError) as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)

    if write:
        changed = write_history_files(repo_root, rendered)
        console.print(f"Wrote {len(changed)} file(s); {len(rendered)} generated in all.")
        return

    stale = stale_history_files(repo_root, rendered)
    if not stale:
        console.print(f"{len(rendered)} generated history file(s) are current.")
        return
    for path in stale:
        err_console.print(f"[red]stale: {escape(str(path))}")
    err_console.print("[bold red]Regenerate with `ol-dbt inventory history --write`.")
    sys.exit(1)


@inventory_app.command
def archive(
    unit: Annotated[str, Parameter(help="The unit to archive, as deployment/layer, e.g. mitxonline/app_postgres.")],
    *,
    target: Annotated[
        str,
        Parameter(help="dbt target: `production` for a cutover, `dev_production` or `dev_qa` to rehearse."),
    ],
    schema_suffix: Annotated[
        str | None,
        Parameter(help="schema_suffix var for a dev target, which then writes <schema>_<suffix>_history."),
    ] = None,
    execute: Annotated[
        bool,
        Parameter(help="Copy the tables. Without it, list what would be copied and write nothing."),
    ] = False,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
) -> None:
    """Copy a unit's Airbyte raw tables into the history schema before its dlt cutover.

    Step 3 of a production cutover (INGESTION_INVENTORY_SPEC.md §10.4): run it
    after every production Airbyte connection of the unit is paused and before
    the change adding `production` to its dlt environments merges. Each table a
    production connection loads is copied to
    `<history schema>.airbyte_archive__<raw table>` and its row count checked
    against the source. A table already archived is only checked, so a failed
    run can be repeated.
    """
    loaded_unit = _archive_unit(unit, target, schema_suffix, inventory_dir)
    try:
        tables = archive_tables(loaded_unit)
    except RenderError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)
    # A canonical target writes the lake its environment's connections load, so
    # those connections must be paused. Only production gets a marker: the
    # unit's markers describe the production history.
    canonical = "dev" not in target
    production = canonical and "production" in target
    environment = "production" if production else "qa" if canonical and "qa" in target else None
    active = active_connections(loaded_unit, environment) if environment else []
    if execute and active:
        err_console.print(
            f"[bold red]{escape(unit)} still has active {environment} connections: {escape(', '.join(active))}. "
            "Pause them in Airbyte and set their `status: inactive` first, so no sync lands after the count check."
        )
        sys.exit(1)

    args = {"tables": [table.as_arg() for table in tables], "execute_archive": execute}
    _run_archive_operation("archive_airbyte_raw_tables", args, target, schema_suffix, inventory_dir)
    if execute and production:
        archived_at = datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%MZ")
        console.print(
            "Record the archive in the unit's history.markers:\n"
            f"  - at: {archived_at}\n"
            "    kind: airbyte_archive\n"
            f"    note: {len(tables)} Airbyte raw tables copied to airbyte_archive__* before the dlt cutover."
        )


@inventory_app.command(name="archive-diff")
def archive_diff(
    unit: Annotated[str, Parameter(help="The unit to compare, as deployment/layer, e.g. mitxonline/app_postgres.")],
    *,
    target: Annotated[
        str,
        Parameter(help="dbt target: `production` for a cutover, `dev_production` or `dev_qa` to rehearse."),
    ],
    schema_suffix: Annotated[
        str | None,
        Parameter(help="schema_suffix var for a dev target, which then reads <schema>_<suffix>_history."),
    ] = None,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
) -> None:
    """Compare a unit's archived Airbyte tables with the raw tables its first dlt load wrote.

    The check between the first production dlt load and the first dbt build on
    it (INGESTION_INVENTORY_SPEC.md, "The per-unit cutover recipe"). Reads
    only. For each table it reports row counts, keys found on one side only,
    columns found on one side only, and per column how many keys differ. Keys
    deleted at the source are expected in the archive only.
    """
    try:
        tables = diff_tables(_archive_unit(unit, target, schema_suffix, inventory_dir))
    except RenderError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)
    _run_archive_operation(
        "diff_airbyte_archive", {"tables": [table.as_arg() for table in tables]}, target, schema_suffix, inventory_dir
    )


@inventory_app.command(name="unregister-airbyte")
def unregister_airbyte(
    unit: Annotated[str, Parameter(help="The unit being cut over, as deployment/layer, e.g. xpro/app_postgres.")],
    *,
    environment: Annotated[Literal["production", "qa"], Parameter(help="The raw lake to change.")],
    backup: Annotated[
        Path,
        Parameter(help="JSON file the removed entries are added to before anything is removed. Keep it."),
    ],
    execute: Annotated[
        bool,
        Parameter(help="Remove the catalog entries. Without it, list what would be removed and change nothing."),
    ] = False,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
) -> None:
    """Remove a unit's Airbyte raw tables from the Glue catalog before its first dlt load.

    Step 4 of the per-unit cutover recipe (INGESTION_INVENTORY_SPEC.md "10.5
    The per-unit cutover recipe"), after the archive. dlt cannot load into a
    table Airbyte created, because Airbyte declared its `_airbyte_*` columns
    required. Only the catalog entry goes: the Iceberg metadata and data stay
    at `s3://ol-data-lake-raw-<environment>/<raw table>/`, and the backup file
    records each table's metadata location under its Glue database, from which pyiceberg's
    `GlueCatalog.register_table` puts it back. Only modeled tables go, since
    those are what a database dlt source loads. A table whose entry is not at Airbyte's location,
    e.g. one dlt already created, is left alone, so the command can be repeated.
    """
    loaded_unit = _load_unit(unit, inventory_dir)
    try:
        tables = unregister_tables(loaded_unit)
    except RenderError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)
    active = active_connections(loaded_unit, environment)
    if execute and active:
        err_console.print(
            f"[bold red]{escape(unit)} still has active {environment} connections: {escape(', '.join(active))}. "
            "Pause them and take the archive first."
        )
        sys.exit(1)

    database, bucket = raw_lake(environment)
    plan = plan_unregister(tables, catalog_entries(database, tables), bucket)
    for table, entry in plan.elsewhere.items():
        console.print(f"left alone, not at Airbyte's location: {escape(table)} ({escape(entry.location)})")
    if plan.absent:
        console.print(f"{len(plan.absent)} table(s) have no entry in {database}.")
    console.print(f"{len(plan.airbyte)} table(s) at Airbyte's location in {database}:")
    for table in plan.airbyte:
        console.print(f"  {escape(table)}")
    if not execute or not plan.airbyte:
        if plan.airbyte:
            console.print("Dry run. Pass --execute to remove these catalog entries.")
        return

    # Keyed by database, so one file can serve both environments, and written
    # whole to a temporary file first, so a failed write keeps the earlier entries.
    saved = json.loads(backup.read_text()) if backup.exists() else {}
    saved.setdefault(database, {}).update({table: asdict(entry) for table, entry in plan.airbyte.items()})
    staged = backup.with_name(f"{backup.name}.tmp")
    staged.write_text(json.dumps(saved, indent=2, sort_keys=True) + "\n")
    staged.replace(backup)
    console.print(f"Saved {len(plan.airbyte)} entries to {escape(str(backup))}.")
    delete_catalog_entries(database, plan.airbyte)
    console.print(f"Removed {len(plan.airbyte)} catalog entries; their files stay in s3://{bucket}/.")


def _archive_unit(unit: str, target: str, schema_suffix: str | None, inventory_dir: Path) -> Unit:
    """Return the named unit, exiting on an unknown unit or a target/suffix mismatch.

    A canonical target reads and writes the shared history schema, so it takes
    no suffix. A dev target needs one, or it would use the shared `dev` schema.
    """
    loaded = _load_unit(unit, inventory_dir)
    canonical = "dev" not in target
    if canonical and schema_suffix:
        err_console.print(f"[bold red]--schema-suffix is ignored by target {escape(target)}; use a dev_ target.")
        sys.exit(1)
    if not canonical and not schema_suffix:
        err_console.print(
            f"[bold red]{escape(target)} needs --schema-suffix, or it uses the shared `dev` history schema."
        )
        sys.exit(1)
    return loaded


def _load_unit(unit: str, inventory_dir: Path) -> Unit:
    """Return the named unit, exiting when the inventory has none."""
    units = {loaded.key: loaded for loaded in load_units(inventory_dir)}
    if unit not in units:
        err_console.print(f"[bold red]No unit {escape(unit)} under {escape(str(inventory_dir))}.")
        sys.exit(1)
    return units[unit]


def _run_archive_operation(
    macro: str, args: dict[str, Any], target: str, schema_suffix: str | None, inventory_dir: Path
) -> None:
    """Run one of the archive macros with `dbt run-operation`, exiting on its failure."""
    dbt_dir = get_repo_root(inventory_dir if inventory_dir.exists() else Path.cwd()) / "src" / "ol_dbt"
    command = [
        dbt_executable(),
        "run-operation",
        macro,
        "--args",
        json.dumps(args),
        "--target",
        target,
        "--project-dir",
        str(dbt_dir),
        "--profiles-dir",
        str(dbt_dir),
    ]
    if schema_suffix:
        command.extend(["--vars", json.dumps({"schema_suffix": schema_suffix})])
    result = subprocess.run(command, cwd=dbt_dir, check=False)  # noqa: S603
    if result.returncode:
        sys.exit(result.returncode)


RAW_SOURCE_NAME = "ol_warehouse_raw_data"


@inventory_app.command
def reconcile(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/ and retired.yml."),
    ] = DEFAULT_INVENTORY_DIR,
    dbt_dir_path: Annotated[
        str | None,
        Parameter(
            name=["--dbt-dir", "-d"],
            help="Path to the dbt project root. Defaults to src/ol_dbt relative to repo root.",
        ),
    ] = None,
    warehouse_tables_path: Annotated[
        Path | None,
        Parameter(
            name=["--warehouse-tables"],
            help="File of raw table names the warehouse holds — a JSON array or one name per line.",
        ),
    ] = None,
    duckdb_path: Annotated[
        Path | None,
        Parameter(
            name=["--duckdb-path"],
            help="Read the warehouse side from a local `ol-dbt local register` DuckDB instead.",
        ),
    ] = None,
    glue_database: Annotated[
        str | None,
        Parameter(name=["--glue-database"], help="Restrict the DuckDB registry read to one Glue database."),
    ] = None,
    output_format: Annotated[
        str,
        Parameter(name=["--format", "-f"], help="Output format: text (default) or json."),
    ] = "text",
) -> None:
    """Three-way diff: the inventory against the warehouse and against dbt sources.

    The inventory is the source of truth; these two are independent observations
    of it, and reconcile only ever reports their disagreement. Warehouse
    introspection used to *be* the truth for `ol-dbt generate sources`, which is
    the defect the inventory corrects — so nothing here writes to either side.

    The dbt half needs no credentials and always runs. The warehouse half needs
    an observation to compare against and is skipped without one, because a
    silent empty set would report every declared table as missing.
    """
    units = load_units(inventory_dir)
    report = ValidationReport()

    try:
        dbt_dir = Path(dbt_dir_path) if dbt_dir_path else get_repo_root() / "src" / "ol_dbt"
    except RuntimeError:
        dbt_dir = Path("src/ol_dbt").resolve()
    if not (dbt_dir / "dbt_project.yml").exists():
        err_console.print(f"[bold red]dbt project not found at {escape(str(dbt_dir))}. Use --dbt-dir.")
        sys.exit(1)

    try:
        dbt_tables = collect_source_tables(dbt_dir / "models", RAW_SOURCE_NAME)
    except SchemaFileError as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)
    dbt_result = reconcile_dbt(units, dbt_tables, inventory_dir, report)
    retired_entries = load_retired(inventory_dir)
    frozen = frozen_tables(retired_entries)
    retired = frozenset(raw_table for _, raw_table in retired_pairs(retired_entries))

    if warehouse_tables_path and duckdb_path:
        err_console.print("[bold red]Pass either --warehouse-tables or --duckdb-path, not both.")
        sys.exit(1)
    if glue_database and not duckdb_path:
        err_console.print("[bold red]--glue-database only applies to --duckdb-path.")
        sys.exit(1)

    warehouse_result = None
    if warehouse_tables_path or duckdb_path:
        try:
            warehouse = (
                _read_table_list(warehouse_tables_path)
                if warehouse_tables_path
                # The enclosing `if` means duckdb_path is set when the table list isn't.
                else _warehouse_tables_from_duckdb(cast(Path, duckdb_path), glue_database)
            )
        except (OSError, ValueError) as error:
            err_console.print(f"[bold red]{escape(str(error))}")
            sys.exit(1)
        # The same reason the half is skipped without a flag: an observation
        # holding no raw table at all is not evidence that every declared table
        # is missing. It is a registry pointed at a non-raw Glue database, or a
        # dump taken before the raw schema existed.
        if not warehouse:
            err_console.print(
                "[bold red]The warehouse observation holds no `raw__` table, so comparing it "
                "would report all "
                f"{len(units)} unit(s)' tables as missing. Check --glue-database, or that the "
                "table list is not empty."
            )
            sys.exit(1)
        warehouse_result = reconcile_warehouse(units, warehouse, report, frozen=frozen, retired=retired)

    if output_format == "json":
        _emit_json(report.issues)
    else:
        _emit_text(report.issues)
        console.print(
            f"\n[bold]dbt sources:[/] {len(dbt_result.both)} of {len(dbt_tables)} declared raw table(s) map to a unit, "
            f"{len(dbt_tables & frozen)} to frozen history in {RETIRED_FILENAME}, "
            f"{len(dbt_tables & keyset_raw_tables(units))} are keyset tables."
        )
        if warehouse_result is None:
            console.print(
                "[dim]Warehouse not compared — pass --warehouse-tables or --duckdb-path "
                "to get the other two buckets.[/]"
            )
        else:
            console.print(
                f"[bold]Warehouse:[/] {len(warehouse_result.both)} in both, "
                f"{len(warehouse_result.declared_not_observed)} declared but absent, "
                f"{len(warehouse_result.observed_not_declared)} present but undeclared, "
                f"{len(warehouse & frozen)} frozen."
            )
        console.print(f"[bold]Summary:[/] {len(report.errors)} error(s), {len(report.warnings)} warning(s).")

    if report.errors:
        sys.exit(1)


@inventory_app.command
def drift(
    *,
    snapshot: Annotated[
        Path,
        Parameter(
            name=["--snapshot", "-s"],
            help="A workspace dump from `bin/airbyte-inventory.py dump`.",
        ),
    ] = Path("airbyte-snapshot.json"),
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/."),
    ] = DEFAULT_INVENTORY_DIR,
    output_format: Annotated[
        str,
        Parameter(name=["--format", "-f"], help="Output format: text (default) or json."),
    ] = "text",
) -> None:
    """Report every way the live Airbyte workspace differs from the inventory.

    Steps 5 and 6 were struck (§6.0), so Airbyte's configuration is
    hand-managed and nothing applies the inventory to it. This is what keeps
    the file honest in between: on a schedule, dump the workspace and diff it,
    because the divergence nothing else can catch is somebody editing a
    connection in the UI (§4).

    Takes a dump rather than reading the API, so the credentialed step stays
    separate and a drift report can be re-derived offline from a saved
    snapshot. Exits non-zero when the inventory is wrong about something it
    declares, or when a live connection still syncs a table retired.yml records
    as retired; a live connection or stream the inventory merely does not cover
    is a warning.
    """
    units = load_units(inventory_dir)
    if not snapshot.exists():
        err_console.print(
            f"[bold red]No snapshot at {escape(str(snapshot))}. Produce one with:\n"
            "  uv run python bin/airbyte-inventory.py dump --username dagster"
        )
        sys.exit(1)

    report = ValidationReport()
    try:
        workspace = json.loads(snapshot.read_text())
        check_drift(workspace, units, report, retired=retired_pairs(load_retired(inventory_dir)))
    except (json.JSONDecodeError, yaml.YAMLError, RenderError) as error:
        err_console.print(f"[bold red]{escape(str(error))}")
        sys.exit(1)

    if output_format == "json":
        _emit_json(report.issues)
    else:
        _emit_text(report.issues)
        live = len(workspace.get("connections") or [])
        # Connections, not units: `render airbyte` skips the dlt and Dagster
        # units, so counting all 43 would put 43 against 43 and read as
        # agreement while three live connections went undeclared.
        rendered = sum(len(unit.get("connections") or []) for unit in render_airbyte(units).get("units") or [])
        console.print(
            f"\n[bold]Summary:[/] compared {live} live connection(s) against "
            f"{rendered} declared — {len(report.errors)} error(s), "
            f"{len(report.warnings)} warning(s)."
        )

    if report.errors:
        sys.exit(1)


def _read_table_list(path: Path) -> set[str]:
    """Read raw table names from a JSON array or a newline-delimited list."""
    text = path.read_text()
    stripped = text.lstrip()
    if stripped.startswith("["):
        return {str(name) for name in json.loads(text)}
    lines = (line.strip() for line in text.splitlines())
    return {line for line in lines if line and not line.startswith("#")}


def _warehouse_tables_from_duckdb(duckdb_path: Path, glue_database: str | None) -> set[str]:
    """Read the registered Glue tables from a local `ol-dbt local register` DuckDB.

    Imported here rather than at module scope so that `validate`, `check-removals`
    and `render` — the three that CI runs — stay free of duckdb.
    """
    import duckdb  # noqa: PLC0415

    if not duckdb_path.exists():
        msg = f"No DuckDB database at {duckdb_path}. Run `ol-dbt local register` first."
        raise OSError(msg)
    query = "SELECT glue_table FROM _glue_source_registry"
    params: tuple[str, ...] = ()
    if glue_database:
        query += " WHERE glue_database = ?"
        params = (glue_database,)
    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        tables = {str(row[0]) for row in conn.execute(query, params).fetchall()}
    # `ol-dbt local register --all-layers` puts staging, intermediate and mart
    # tables in the same registry. Comparing those against the inventory would
    # report every modelled table as undeclared warehouse drift, burying the
    # real finding. The schema constrains every inventory raw table to `raw__`,
    # so that prefix is the layer boundary. Filtered here rather than in SQL
    # because `_` is a LIKE wildcard and the escaping earns nothing.
    return {table for table in tables if table.startswith("raw__")}


def _emit_json(issues: list[ValidationIssue]) -> None:
    print(  # noqa: T201
        json.dumps(
            [
                {
                    "check": issue.check,
                    "severity": issue.severity.value,
                    "model": issue.model,
                    "message": issue.message,
                    "detail": issue.detail,
                }
                for issue in issues
            ],
            indent=2,
        )
    )


def _emit_text(issues: list[ValidationIssue]) -> None:
    for issue in issues:
        style = SEVERITY_STYLE[issue.severity]
        # Messages quote JSON Schema patterns like `^[a-z][a-z0-9_]*$`, which
        # rich would read as markup and swallow.
        console.print(f"[{style}]{issue.severity.value}[/] {escape(issue.model)}: {escape(issue.message)}")
        if issue.detail:
            console.print(f"    [dim]{escape(issue.detail)}[/]")


VERDICT_STYLE = {
    Verdict.CURSOR_MISSING: "bold red",
    Verdict.CURSOR_NESTED: "yellow",
    Verdict.NOT_LANDED: "yellow",
    Verdict.INSERT_ONLY: "yellow",
    Verdict.REPLACE: "dim",
    Verdict.SECONDARY_AVAILABLE: "cyan",
    Verdict.CURSOR_AVAILABLE: "green",
    Verdict.CURSOR_OK: "dim green",
}

if _unstyled := [verdict for verdict in Verdict if verdict not in VERDICT_STYLE]:
    # The text renderer indexes this map directly, so a verdict added to the
    # enum without a style here crashes the command the first time that verdict
    # occurs -- which, for a rare one, is long after the change that caused it.
    # Cheap to rule out at import instead. A .get() default would paper over the
    # omission rather than report it.
    _names = ", ".join(verdict.value for verdict in _unstyled)
    msg = f"VERDICT_STYLE is missing an entry for: {_names}"
    raise RuntimeError(msg)


@inventory_app.command
def cursors(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(
            name=["--inventory-dir", "-i"],
            help="Directory holding vocabulary.yml, schema/ and units/.",
        ),
    ] = DEFAULT_INVENTORY_DIR,
    glue_database: Annotated[
        str,
        Parameter(help="Glue database holding the landed raw tables."),
    ] = DEFAULT_GLUE_DATABASE,
    region: str = "us-east-1",
    unit: Annotated[
        list[str] | None,
        Parameter(
            help="Limit to these units, as deployment/layer. Repeatable.",
            show_default=False,
        ),
    ] = None,
    attention_only: Annotated[
        bool,
        Parameter(
            help=(
                "Show only findings a human needs to decide: a declared cursor "
                "whose column vanished, an insert-only timestamp, or a wide "
                "table with no time column. Hides join tables and settled rows."
            ),
        ),
    ] = False,
    output_format: Annotated[
        str,
        Parameter(name=["--format", "-f"], help="Output format: text or json."),
    ] = "text",
) -> None:
    """Report which column each table could drive an incremental load from.

    Reads the LANDED schema from Glue, so it answers what a loader can actually
    key on rather than what an ORM declares. Needs AWS credentials; every other
    `inventory` subcommand is offline.

    Run it when an app is added or an app's schema changes. Adding a unit is
    enough to bring a new source into scope -- nothing here is hard-coded per
    app. Exits non-zero if any declared cursor_field names a column that is no
    longer in the landed schema, which is the failure worth gating on: the load
    does not error, it just quietly stops advancing.

    A `cursor_available` finding is a shortlist entry, NOT an approval. Whether
    the column is stamped on every mutation path is not answerable from a
    schema -- see the module docstring in lib/cursor_audit.py.

    --glue-database must name the environment the units describe. Point a
    production-rendered inventory at a QA catalogue (or the reverse) and every
    table it has not loaded there reports `not_landed`, which reads like a
    finding and is really a mismatched argument.
    """
    units = load_units(inventory_dir)
    if unit:
        selected, missing = select_units(units, unit)
        if missing:
            err_console.print(f"[bold red]No unit matched: {', '.join(missing)}")
            sys.exit(1)
        units = selected

    prefixes = sorted({str(u.data["table_prefix"]) for u in units if u.data.get("table_prefix")})
    columns = columns_by_table(glue_database, prefixes=prefixes, region=region)
    result = audit(units, columns)

    findings = [f for f in result.findings if not attention_only or f.needs_attention]

    if output_format == "json":
        print(  # noqa: T201
            json.dumps(
                [
                    {
                        "unit": f.unit_key,
                        "raw_table": f.raw_table,
                        "stream": f.stream,
                        "verdict": f.verdict.value,
                        "declared_cursor": f.declared_cursor,
                        "candidate": f.candidate,
                        "source_columns": f.source_columns,
                        "time_like_columns": list(f.time_like_columns),
                    }
                    for f in findings
                ],
                indent=2,
            )
        )
    else:
        for finding in findings:
            style = VERDICT_STYLE[finding.verdict]
            candidate = f" -> {finding.candidate}" if finding.candidate else ""
            console.print(
                f"[{style}]{finding.verdict.value:<19}[/] "
                f"{escape(finding.unit_key)}  {escape(finding.stream)}"
                f"{escape(candidate)}"
            )
        console.print(
            "\n[bold]Summary:[/] "
            + ", ".join(f"{count} {verdict.value}" for verdict, count in result.counts.items() if count)
        )
        if result.broken:
            console.print(
                f"\n[bold red]{len(result.broken)} declared cursor_field(s) name a "
                f"column that is no longer in the landed schema.[/] An incremental "
                f"load on one of these does not fail - it stops advancing."
            )

    if result.broken:
        sys.exit(1)


@inventory_app.command
def observe(
    *,
    inventory_dir: Annotated[
        Path,
        Parameter(name=["--inventory-dir", "-i"], help="Directory holding units/; the observation is written here."),
    ] = DEFAULT_INVENTORY_DIR,
    glue_database: Annotated[
        str,
        Parameter(help="Glue database holding QA's landed raw tables."),
    ] = QA_GLUE_DATABASE,
    region: str = "us-east-1",
) -> None:
    """Record what QA raw holds for every table of a unit QA ingests or mirrors.

    Writes qa_observation.json, which `ol-dbt validate`'s qa_branch_contract
    check reads to find declared QA branches that are empty or whose mirror is
    stale. CI has no AWS credentials, so the observation is taken here and
    committed. Needs AWS credentials that can read Glue, the lake's Iceberg
    metadata, and the data and delete files of any table with position deletes,
    which is counted by a scan.

    A table whose rows can't be counted (e.g. it has equality deletes) is
    recorded with its error and listed at the end; the contract check reports it
    as uncounted wherever a declaring model reads it.

    Refresh it after QA ingestion or a mirror changes, then run
    `ol-dbt validate --update-qa-baseline` if the refresh changed which gaps exist.
    """
    units = load_units(inventory_dir)
    observation = observe_glue(observed_tables(units), database=glue_database, region=region)
    path = inventory_dir / OBSERVATION_FILENAME
    path.write_text(render_observation(observation))
    holding = sum(1 for state in observation.tables.values() if state.rows)
    console.print(
        f"[green]Observed {len(observation.tables)} table(s)[/] in {glue_database}, "
        f"{holding} holding rows. Wrote {path}."
    )
    if uncounted := uncounted_tables(observation):
        console.print(f"[yellow]Could not count the rows of {len(uncounted)} table(s):[/]")
        for line in uncounted:
            console.print(f"  {line}", markup=False)
