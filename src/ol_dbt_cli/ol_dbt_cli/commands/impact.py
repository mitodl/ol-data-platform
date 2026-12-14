"""Impact command — column-level lineage analysis for in-progress dbt changes.

Detects which columns changed vs a base ref and traces the forward lineage
to alert when those changes will break or require work in downstream models.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Annotated

from cyclopts import Parameter
from rich.console import Console
from rich.markup import escape

from ol_dbt_cli.lib.dbt_executable import dbt_executable
from ol_dbt_cli.lib.git_utils import (
    get_changed_macro_files,
    get_changed_sql_models,
    get_deleted_sql_models,
    get_file_at_ref,
    get_macro_sources_at_ref,
    get_repo_root,
    resolve_merge_base,
)
from ol_dbt_cli.lib.manifest import (
    ManifestRegistry,
    find_manifest,
    load_manifest,
)
from ol_dbt_cli.lib.sql_parser import (
    MacroSources,
    ParsedModel,
    find_compiled_dir,
    get_columns_read_from_ref,
    parse_model_file,
    parse_model_sql_at_content,
    read_macro_sources,
)
from ol_dbt_cli.lib.surrogate_keys import (
    SurrogateKeyChange,
    changed_surrogate_keys,
    detect_key_regen,
)
from ol_dbt_cli.lib.yaml_registry import SchemaFileError, YamlRegistry, build_yaml_registry

console = Console()
err_console = Console(stderr=True)


class AlertLevel(StrEnum):
    BREAKING = "BREAKING"
    KEY_REGEN = "KEY_REGEN"
    WARNING = "WARNING"
    INFO = "INFO"


@dataclass
class ColumnChange:
    column: str
    change_type: str  # "removed", "added", "renamed_from", "renamed_to"
    related: str = ""  # for renames: the other side


@dataclass
class DownstreamImpact:
    model_name: str
    unique_id: str = ""
    affected_columns: list[str] = field(default_factory=list)
    depth: int = 0  # how many hops from the changed model


@dataclass
class ImpactAlert:
    level: AlertLevel
    changed_model: str
    column_changes: list[ColumnChange]
    downstream: list[DownstreamImpact]
    message: str
    manifest_available: bool = False


# ---------------------------------------------------------------------------
# Column diff
# ---------------------------------------------------------------------------


def _diff_columns(
    base_cols: set[str],
    current_cols: set[str],
) -> list[ColumnChange]:
    """Compute the list of column changes between *base_cols* and *current_cols*."""
    removed = base_cols - current_cols
    added = current_cols - base_cols

    changes: list[ColumnChange] = []

    # Heuristic rename detection: if exactly one column was removed and one added,
    # and their names share a long common prefix, treat as a rename.
    if len(removed) == 1 and len(added) == 1:
        rem = next(iter(removed))
        add = next(iter(added))
        common = _common_prefix_ratio(rem, add)
        if common >= 0.5:
            changes.append(ColumnChange(column=rem, change_type="renamed_from", related=add))
            changes.append(ColumnChange(column=add, change_type="renamed_to", related=rem))
            return changes

    for col in sorted(removed):
        changes.append(ColumnChange(column=col, change_type="removed"))
    for col in sorted(added):
        changes.append(ColumnChange(column=col, change_type="added"))
    return changes


def _common_prefix_ratio(a: str, b: str) -> float:
    """Return ratio of common prefix length to max string length."""
    common = 0
    for ca, cb in zip(a, b, strict=False):
        if ca == cb:
            common += 1
        else:
            break
    return common / max(len(a), len(b), 1)


# ---------------------------------------------------------------------------
# Downstream impact tracing
# ---------------------------------------------------------------------------


def _get_downstream_manifest(
    unique_id: str,
    registry: ManifestRegistry,
    removed_cols: set[str],
    sql_models_by_name: dict[str, ParsedModel],
) -> list[DownstreamImpact]:
    """Walk forward lineage via manifest to find models consuming *removed_cols*.

    SQL analysis is the primary signal.  For each downstream child:

    1. If compiled/raw SQL is available, use :func:`get_columns_read_from_ref`
       (qualified + unqualified column reads) combined with output-column
       passthrough detection to determine what is consumed.  When SQL is
       conclusive, the result is authoritative — children confirmed not to
       consume the removed columns are not flagged.
    2. If no SQL is available, fall back to manifest column metadata.
       Children with no metadata at all are flagged as potentially affected
       (``affected_columns`` empty = "column metadata unavailable").
    """
    results: list[DownstreamImpact] = []
    seen: set[str] = set()
    queue: deque[tuple[str, int]] = deque([(unique_id, 0)])

    while queue:
        current_id, depth = queue.popleft()
        # Prefer the node's real name over rsplit on the unique_id: a versioned
        # model's unique_id ends in ".v2" (model.pkg.name.v2), so rsplit would
        # yield "v2" instead of the model name.
        current_node = registry.get_node(current_id)
        if current_node is not None:
            upstream_name = current_node.name
        else:
            upstream_name = current_id.rsplit(".", 1)[-1] if "." in current_id else current_id
        for child in registry.get_model_children(current_id):
            if child.unique_id in seen:
                continue
            seen.add(child.unique_id)

            child_parsed = sql_models_by_name.get(child.name)
            affected: set[str] = set()
            sql_conclusive = False

            if child_parsed is not None:
                # SQL-first: qualified + unqualified column reads from the upstream ref
                sql_cols = get_columns_read_from_ref(child_parsed, upstream_name)
                if sql_cols is not None:
                    sql_conclusive = True
                    affected = removed_cols & sql_cols

                # Output-column passthrough: if the downstream model's final SELECT
                # emits a removed column, it is flowing through from upstream.
                output_passthrough = removed_cols & child_parsed.output_columns
                if output_passthrough:
                    sql_conclusive = True
                    affected |= output_passthrough

            if not sql_conclusive:
                # SQL analysis was unavailable — fall back to manifest column metadata.
                affected = removed_cols & child.column_names
                if affected or not child.columns:
                    results.append(
                        DownstreamImpact(
                            model_name=child.name,
                            unique_id=child.unique_id,
                            affected_columns=sorted(affected),
                            depth=depth + 1,
                        )
                    )
            elif affected:
                # SQL confirmed the child consumes one or more removed columns.
                results.append(
                    DownstreamImpact(
                        model_name=child.name,
                        unique_id=child.unique_id,
                        affected_columns=sorted(affected),
                        depth=depth + 1,
                    )
                )
            # else: SQL analysis ran and confirmed no consumption — child is safe, skip it.

            queue.append((child.unique_id, depth + 1))
    return results


def _get_downstream_yaml(
    model_name: str,
    removed_cols: set[str],
    yaml_registry: YamlRegistry,
    sql_models_by_name: dict[str, ParsedModel],
) -> list[DownstreamImpact]:
    """Walk forward lineage via YAML + sql_parser refs to find consumers of *removed_cols*.

    SQL analysis is the primary signal (same strategy as
    :func:`_get_downstream_manifest`).  YAML column lists are used only as a
    last resort when no compiled/raw SQL is available.
    """
    # Build a ref graph: for each parsed model, which models does it reference?
    # Then invert to get children.
    ref_to_parents: dict[str, list[str]] = {}
    for child_name, parsed in sql_models_by_name.items():
        for ref_name in parsed.refs:
            ref_to_parents.setdefault(ref_name, [])
            if child_name not in ref_to_parents[ref_name]:
                ref_to_parents[ref_name].append(child_name)

    results: list[DownstreamImpact] = []
    seen: set[str] = set()
    queue: deque[tuple[str, int]] = deque([(model_name, 0)])

    while queue:
        current, depth = queue.popleft()
        for child_name in ref_to_parents.get(current, []):
            if child_name in seen:
                continue
            seen.add(child_name)

            child_parsed = sql_models_by_name.get(child_name)
            affected: set[str] = set()
            sql_conclusive = False

            if child_parsed is not None:
                # SQL-first: qualified + unqualified column reads from the upstream ref
                sql_cols = get_columns_read_from_ref(child_parsed, current)
                if sql_cols is not None:
                    sql_conclusive = True
                    affected = removed_cols & sql_cols

                # Output-column passthrough
                output_passthrough = removed_cols & child_parsed.output_columns
                if output_passthrough:
                    sql_conclusive = True
                    affected |= output_passthrough

            if not sql_conclusive:
                # SQL unavailable — fall back to YAML column metadata.
                yaml_m = yaml_registry.get_model(child_name)
                child_cols = yaml_m.column_names if yaml_m else set()
                affected = removed_cols & child_cols
                if affected or yaml_m is None:
                    results.append(
                        DownstreamImpact(
                            model_name=child_name,
                            affected_columns=sorted(affected),
                            depth=depth + 1,
                        )
                    )
            elif affected:
                results.append(
                    DownstreamImpact(
                        model_name=child_name,
                        affected_columns=sorted(affected),
                        depth=depth + 1,
                    )
                )
            # else: SQL confirmed no consumption — skip.

            queue.append((child_name, depth + 1))
    return results


# ---------------------------------------------------------------------------
# Per-model impact analysis
# ---------------------------------------------------------------------------


def _analyse_model(
    model_name: str,
    sql_file: Path,
    merge_base: str,
    yaml_registry: YamlRegistry,
    manifest: ManifestRegistry | None,
    sql_models_by_name: dict[str, ParsedModel],
    repo_root: Path,
    macro_sources: MacroSources | None = None,
    base_macro_sources: MacroSources | None = None,
) -> ImpactAlert | None:
    """Return an :class:`ImpactAlert` for *model_name* if there are column changes.

    *macro_sources* and *base_macro_sources* are the project macros of the working
    tree and of *merge_base*. A model whose body is only a macro call is expanded
    with the macros of its own side, so a column changed inside the macro shows.
    """
    # Current column set — parsed from the raw working-tree SQL so it is
    # symmetric with the base side below. Parsing the current side from compiled
    # SQL while the base comes from raw git content produces spurious added/
    # removed alerts for macro-generated columns (compiled sees real columns, raw
    # sees __macro__ placeholders). Raw-parse column extraction matches compiled
    # output for the overwhelming majority of models (the rare miss is a macro
    # call collapsing inside a coalesce), so raw-vs-raw is accurate enough for
    # change detection while staying symmetric — which is what avoids the false
    # positives.
    try:
        current_parsed = parse_model_sql_at_content(model_name, sql_file.read_text(), macro_sources)
    except Exception:  # noqa: BLE001
        return None

    current_cols = current_parsed.output_columns

    # Base column set, read at the merge-base commit (branch point) rather than
    # base_ref's current tip, so commits landed on base_ref after the branch
    # point don't leak into the "base" content (see resolve_merge_base).
    base_content = get_file_at_ref(sql_file, merge_base, repo_root=repo_root)
    if base_content is None:
        # New model — no base to compare against
        return ImpactAlert(
            level=AlertLevel.INFO,
            changed_model=model_name,
            column_changes=[ColumnChange(column=c, change_type="added") for c in sorted(current_cols)],
            downstream=[],
            message=f"New model '{model_name}' — no base to compare against.",
            manifest_available=manifest is not None,
        )

    base_parsed = parse_model_sql_at_content(model_name, base_content, base_macro_sources)
    base_cols = base_parsed.output_columns

    if base_cols == current_cols:
        return None  # No column changes

    changes = _diff_columns(base_cols, current_cols)
    removed_or_renamed_from = {c.column for c in changes if c.change_type in ("removed", "renamed_from")}

    # Trace downstream impact
    if manifest is not None:
        manifest_model = manifest.get_model(model_name)
        if manifest_model is not None:
            downstream = _get_downstream_manifest(
                manifest_model.unique_id, manifest, removed_or_renamed_from, sql_models_by_name
            )
            manifest_available = True
        else:
            downstream = _get_downstream_yaml(model_name, removed_or_renamed_from, yaml_registry, sql_models_by_name)
            manifest_available = False
    else:
        downstream = _get_downstream_yaml(model_name, removed_or_renamed_from, yaml_registry, sql_models_by_name)
        manifest_available = False

    breaking_downstream = [d for d in downstream if d.affected_columns]
    unknown_impact = [d for d in downstream if not d.affected_columns]

    if breaking_downstream:
        level = AlertLevel.BREAKING
        msg = f"Column change(s) in '{model_name}' will break {len(breaking_downstream)} downstream model(s)."
    elif unknown_impact or any(c.change_type in ("removed", "renamed_from") for c in changes):
        level = AlertLevel.WARNING
        msg = (
            f"Column change(s) in '{model_name}' — {len(unknown_impact)} downstream model(s) "
            "may be affected (column metadata unavailable for precise impact)."
        )
    else:
        level = AlertLevel.INFO
        msg = f"Column(s) added to '{model_name}' — no breaking downstream impact detected."

    return ImpactAlert(
        level=level,
        changed_model=model_name,
        column_changes=changes,
        downstream=downstream,
        message=msg,
        manifest_available=manifest_available,
    )


def _analyse_deleted_model(
    model_name: str,
    path_at_base: Path,
    merge_base: str,
    manifest: ManifestRegistry | None,
    sql_models_by_name: dict[str, ParsedModel],
    repo_root: Path,
    base_macro_sources: MacroSources | None = None,
) -> ImpactAlert:
    """Return an :class:`ImpactAlert` for *model_name*, deleted since *merge_base*.

    The relation no longer exists, so any surviving ``ref()`` to it is broken
    outright — not just for specific columns. Consumers are found via textual
    ``ref()`` scanning of every currently-parsed model (works even without a
    manifest, and even though a *fresh* manifest can never itself contain a
    dangling ref to a deleted model — dbt parse would already have failed on
    it) plus, if a stale manifest still has the deleted node registered, its
    recorded children.
    """
    base_content = get_file_at_ref(path_at_base, merge_base, repo_root=repo_root)
    base_cols: set[str] = set()
    if base_content is not None:
        base_cols = parse_model_sql_at_content(model_name, base_content, base_macro_sources).output_columns

    consumers = {name for name, parsed in sql_models_by_name.items() if model_name in parsed.refs}

    manifest_available = False
    if manifest is not None:
        manifest_model = manifest.get_model(model_name)
        if manifest_model is not None:
            manifest_available = True
            consumers |= {c.name for c in manifest.get_model_children(manifest_model.unique_id)}

    downstream = [
        DownstreamImpact(model_name=c, affected_columns=sorted(base_cols), depth=1) for c in sorted(consumers)
    ]

    if downstream:
        level = AlertLevel.BREAKING
        msg = f"Model '{model_name}' was deleted but is still ref()'d by {len(downstream)} downstream model(s)."
    else:
        level = AlertLevel.INFO
        msg = f"Model '{model_name}' was deleted — no remaining ref() to it detected."

    return ImpactAlert(
        level=level,
        changed_model=model_name,
        column_changes=[ColumnChange(column=c, change_type="removed") for c in sorted(base_cols)],
        downstream=downstream,
        message=msg,
        manifest_available=manifest_available,
    )


def _analyse_key_regen(
    changed_keys: dict[str, list[SurrogateKeyChange]],
    manifest: ManifestRegistry,
    sql_models_by_name: dict[str, ParsedModel],
) -> list[ImpactAlert]:
    """Alerts for surrogate-key hash-input changes that orphan downstream FKs.

    A full-refresh dimension re-derives every ``generate_surrogate_key`` value
    on its next build. Its incremental descendants stored the previous value as
    an FK and will not revisit those rows, so the join silently stops matching
    — no column changed, so neither the column diff above nor
    ``on_schema_change`` sees anything. Reported separately from BREAKING
    because the fix is not an edit to the downstream model: it is a
    ``--full-refresh`` of the listed tables on the first run after this merges.
    """
    alerts: list[ImpactAlert] = []
    reads: dict[tuple[str, str], set[str] | None] = {}

    def column_reads(child: str, parent: str) -> set[str] | None:
        if (child, parent) not in reads:
            parsed = sql_models_by_name.get(child)
            reads[(child, parent)] = None if parsed is None else get_columns_read_from_ref(parsed, parent)
        return reads[(child, parent)]

    for finding in detect_key_regen(changed_keys, manifest, column_reads):
        before = " + ".join(", ".join(call) for call in finding.base_inputs)
        after = " + ".join(", ".join(call) for call in finding.current_inputs)
        alerts.append(
            ImpactAlert(
                level=AlertLevel.KEY_REGEN,
                changed_model=finding.ancestor,
                column_changes=[
                    ColumnChange(
                        column=finding.changed_key_column,
                        change_type="key_inputs_changed",
                        related=f"{before} → {after}",
                    )
                ],
                downstream=[
                    DownstreamImpact(
                        model_name=model.model_name,
                        unique_id=model.unique_id,
                        affected_columns=[model.fk_column],
                        depth=model.depth,
                    )
                    for model in finding.affected_models
                ],
                message=(
                    f"'{finding.ancestor}.{finding.changed_key_column}' is hashed from a different "
                    "column list than at the base ref — every existing value changes on the next build. "
                    f"{len(finding.affected_model_names)} incremental model(s) store it as an FK and need "
                    "`dbt build --full-refresh --select "
                    f"{' '.join(finding.affected_model_names)}` on the first run after this merges."
                ),
                manifest_available=True,
            )
        )
    return alerts


def _analyse_macro_change(
    macro_rel_path: str,
    affected_models: set[str],
    manifest: ManifestRegistry | None,
) -> ImpactAlert:
    """Return an :class:`ImpactAlert` describing a changed macro's blast radius.

    A macro edit touches no model ``.sql`` file, so raw column-diffing sees no
    change. It can nonetheless alter the compiled output of every model that
    (transitively) references it. We surface the set of dependent models so the
    change is visible in CI rather than silently green; genuine column
    additions/removals still require ``--auto-compile`` to detect.
    """
    macro_name = Path(macro_rel_path).name
    downstream = [DownstreamImpact(model_name=name, depth=1) for name in sorted(affected_models)]
    if downstream:
        level = AlertLevel.WARNING
        msg = (
            f"Macro '{macro_name}' changed — {len(downstream)} model(s) compile with it and may "
            "produce different output. Re-run with --auto-compile for column-level detail."
        )
    else:
        level = AlertLevel.INFO
        msg = f"Macro '{macro_name}' changed — no dependent models found in the manifest."
    return ImpactAlert(
        level=level,
        changed_model=f"macro: {macro_name}",
        column_changes=[],
        downstream=downstream,
        message=msg,
        manifest_available=manifest is not None,
    )


# ---------------------------------------------------------------------------
# Output rendering
# ---------------------------------------------------------------------------

_LEVEL_COLOR = {
    AlertLevel.BREAKING: "bold red",
    AlertLevel.KEY_REGEN: "bold magenta",
    AlertLevel.WARNING: "yellow",
    AlertLevel.INFO: "green",
}
_LEVEL_ICON = {
    AlertLevel.BREAKING: "🔴",
    AlertLevel.KEY_REGEN: "🔑",
    AlertLevel.WARNING: "⚠️ ",
    AlertLevel.INFO: "ℹ️ ",
}


def _print_text_alerts(alerts: list[ImpactAlert]) -> None:
    if not alerts:
        console.print("[bold green]✅ No column-level impact detected in changed models.[/]")
        return

    for alert in alerts:
        color = _LEVEL_COLOR[alert.level]
        icon = _LEVEL_ICON[alert.level]
        console.print(f"\n{icon} [{color}]{alert.level.value}[/] [bold]{alert.changed_model}[/]")
        console.print(f"   {alert.message}")

        if alert.column_changes:
            console.print("   [bold]Column changes:[/]")
            for change in alert.column_changes:
                prefix = {
                    "removed": "❌",
                    "added": "➕",
                    "renamed_from": "🔄",
                    "renamed_to": "→ ",
                    "key_inputs_changed": "🔑",
                }.get(change.change_type, "•")
                if change.change_type == "key_inputs_changed":
                    suffix = f" hashed from: {change.related}"
                elif change.related and change.change_type == "renamed_from":
                    suffix = f" → {change.related}"
                else:
                    suffix = ""
                console.print(f"     {prefix} {change.column}{suffix}")

        if alert.downstream:
            console.print("   [bold]Downstream impact:[/]")
            for d in alert.downstream:
                depth_str = f"  {'  ' * d.depth}"
                if d.affected_columns:
                    console.print(
                        f"   {depth_str}↳ [bold]{d.model_name}[/] [red](uses: {', '.join(d.affected_columns)})[/]"
                    )
                else:
                    console.print(f"   {depth_str}↳ [bold]{d.model_name}[/] [dim](column metadata unavailable)[/]")

        if not alert.manifest_available:
            console.print("   [dim]Tip: run `dbt parse` and re-run for more precise impact analysis.[/]")


def _print_json_alerts(alerts: list[ImpactAlert]) -> None:
    data = [
        {
            "level": a.level.value,
            "changed_model": a.changed_model,
            "message": a.message,
            "manifest_available": a.manifest_available,
            "column_changes": [
                {"column": c.column, "change_type": c.change_type, "related": c.related} for c in a.column_changes
            ],
            "downstream": [
                {
                    "model": d.model_name,
                    "unique_id": d.unique_id,
                    "affected_columns": d.affected_columns,
                    "depth": d.depth,
                }
                for d in a.downstream
            ],
        }
        for a in alerts
    ]
    print(json.dumps(data, indent=2))


# ---------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------


def impact(
    dbt_dir_path: Annotated[
        str | None,
        Parameter(
            name=["--dbt-dir", "-d"],
            help="Path to dbt project root (contains dbt_project.yml). Defaults to src/ol_dbt relative to repo root.",
        ),
    ] = None,
    model: Annotated[
        str | None,
        Parameter(
            name=["--model", "-m"],
            help="Analyse a specific model instead of all changed models.",
        ),
    ] = None,
    base_ref: Annotated[
        str,
        Parameter(
            name=["--base-ref"],
            help="Git ref to compare against (default: origin/main).",
        ),
    ] = "origin/main",
    output_format: Annotated[
        str,
        Parameter(
            name=["--format", "-f"],
            help="Output format: text (default) or json.",
        ),
    ] = "text",
    compiled_dir_path: Annotated[
        str | None,
        Parameter(
            name=["--compiled-dir"],
            help=(
                "Path to the compiled models directory (e.g. target/compiled/open_learning/models). "
                "Uses Jinja-rendered SQL for accurate column extraction. "
                "Auto-detected from {dbt-dir}/target/compiled/ if present."
            ),
        ),
    ] = None,
    auto_compile: Annotated[
        bool,
        Parameter(
            name=["--auto-compile"],
            help=(
                "Run 'dbt compile' on changed models and their downstream dependents before "
                "analysis to ensure compiled SQL is up to date. Uses --target (default: dev_local, "
                "a local DuckDB instance) so no network or credentials are required."
            ),
        ),
    ] = False,
    compile_target: Annotated[
        str,
        Parameter(
            name=["--target", "-t"],
            help=(
                "dbt target to use when --auto-compile is set (default: dev_local). "
                "dev_local uses a local DuckDB instance and requires no network access. "
                "Other targets (dev_qa, production) require Trino credentials."
            ),
        ),
    ] = "dev_local",
) -> None:
    """Analyse column-level impact of in-progress dbt model changes.

    Compares each changed model's SQL column output vs the base ref and walks
    the forward dependency graph to identify downstream models that will be broken
    or require follow-up work.

    Alert levels:
      🔴 BREAKING  — a removed/renamed column is used by a downstream model
      🔑 KEY_REGEN — a full-refresh model re-hashes a surrogate key from different
                     inputs, orphaning the FK copies incremental descendants hold
      ⚠️  WARNING   — column changed but downstream impact cannot be fully determined
      ℹ️  INFO      — only additive changes (new columns), no downstream breakage

    Downstream models are traced for removed and renamed columns only. An added
    column cannot break a reader, so an INFO alert lists no downstream models
    even when other models (e.g. ones changed in the same PR) read the new column.

    Uses dbt manifest.json when available (run `dbt parse` first) for accurate
    lineage. Falls back to sqlglot-based ref() parsing otherwise.

    Examples:
        Analyse all changed models vs origin/main:
            ol-dbt impact

        Analyse a specific model:
            ol-dbt impact --model stg__mitlearn__app__postgres__users_user

        Compare against a different base:
            ol-dbt impact --base-ref origin/develop

        JSON output for CI integration:
            ol-dbt impact --format json

        Compile changed models and downstream before analysis (uses dev_local DuckDB):
            ol-dbt impact --auto-compile

        Compile using a specific target:
            ol-dbt impact --auto-compile --target dev_qa

    """
    # Resolve dbt project directory
    if dbt_dir_path:
        dbt_dir = Path(dbt_dir_path).resolve()
    else:
        try:
            repo_root = get_repo_root()
            dbt_dir = repo_root / "src" / "ol_dbt"
        except RuntimeError:
            dbt_dir = Path("src/ol_dbt").resolve()

    if not (dbt_dir / "dbt_project.yml").exists():
        err_console.print(f"[red]Error:[/] dbt project not found at {dbt_dir}")
        err_console.print("  Use --dbt-dir to specify the path.")
        sys.exit(1)

    try:
        repo_root = get_repo_root(dbt_dir)
    except RuntimeError as exc:
        err_console.print(f"[red]Error:[/] {exc}")
        sys.exit(1)

    try:
        merge_base = resolve_merge_base(base_ref, repo_root=repo_root)
    except RuntimeError as exc:
        err_console.print(f"[red]Error resolving merge-base vs {base_ref}:[/] {exc}")
        sys.exit(1)

    models_dir = dbt_dir / "models"
    macro_sources = read_macro_sources(dbt_dir)
    base_macro_sources = get_macro_sources_at_ref(dbt_dir, merge_base, repo_root=repo_root)

    # Resolve compiled SQL directory (Jinja-free, most accurate)
    compiled_dir: Path | None = None
    if compiled_dir_path:
        compiled_dir = Path(compiled_dir_path).resolve()
        if not compiled_dir.is_dir():
            err_console.print(f"[yellow]Warning:[/] --compiled-dir '{compiled_dir}' not found; using raw SQL parsing.")
            compiled_dir = None
    else:
        compiled_dir = find_compiled_dir(dbt_dir)

    if compiled_dir is not None and output_format == "text":
        console.print(f"[dim]Using compiled SQL: {compiled_dir}[/]")

    # Load manifest if available
    manifest: ManifestRegistry | None = None
    manifest_path = find_manifest(dbt_dir)
    if manifest_path:
        try:
            manifest = load_manifest(manifest_path)
            if output_format == "text":
                console.print(f"[dim]Using manifest: {manifest_path}[/]")
        except Exception as exc:  # noqa: BLE001
            if output_format == "text":
                console.print(f"[yellow]Warning:[/] Could not load manifest ({exc}); using raw SQL parsing.")

    # Build YAML registry and parse all SQL models
    try:
        yaml_registry = build_yaml_registry(models_dir)
    except SchemaFileError as exc:
        err_console.print(f"[red]Error:[/] {escape(str(exc))}")
        sys.exit(1)
    all_sql_files = sorted(models_dir.rglob("*.sql"))
    sql_file_map: dict[str, Path] = {f.stem: f for f in all_sql_files}

    sql_models_by_name: dict[str, ParsedModel] = {}
    parse_errors: dict[str, str] = {}
    for name, path in sql_file_map.items():
        try:
            parsed = parse_model_file(path, compiled_dir=compiled_dir, macro_sources=macro_sources)
            sql_models_by_name[name] = parsed
            # parse_model_file may succeed but record internal parse errors
            if parsed.parse_error:
                parse_errors[name] = parsed.parse_error
        except Exception as exc:  # noqa: BLE001
            parse_errors[name] = str(exc)

    try:
        deleted_models = get_deleted_sql_models(dbt_dir, base_ref=base_ref, repo_root=repo_root)
    except RuntimeError as exc:
        err_console.print(f"[red]Error resolving git diff:[/] {exc}")
        sys.exit(1)

    # Determine which models to analyse
    macro_alerts: list[ImpactAlert] = []
    if model:
        if model not in sql_file_map and model not in deleted_models:
            err_console.print(f"[red]Error:[/] --model value '{model}' did not match any model file.")
            sys.exit(1)
        target_names = [model]
    else:
        try:
            target_names = get_changed_sql_models(dbt_dir, base_ref=base_ref, repo_root=repo_root)
            macro_files = get_changed_macro_files(dbt_dir, base_ref=base_ref, repo_root=repo_root)
        except RuntimeError as exc:
            err_console.print(f"[red]Error resolving git diff:[/] {exc}")
            sys.exit(1)

        # A changed macro is invisible to SQL-file diffing but can change the
        # output of every model that references it. Map each changed macro file
        # to its dependent models via the manifest and surface it as an alert.
        macro_affected: set[str] = set()
        if macro_files and manifest is not None:
            for mf in macro_files:
                if not mf.is_relative_to(dbt_dir):
                    continue
                # as_posix() (not str()) so the path uses forward slashes on every
                # platform, matching the dbt manifest's original_file_path form.
                macro_rel_path = mf.relative_to(dbt_dir).as_posix()
                affected = manifest.models_for_changed_macros({macro_rel_path})
                macro_affected |= affected
                macro_alerts.append(_analyse_macro_change(macro_rel_path, affected, manifest))
        elif macro_files:
            err_console.print(
                f"[yellow]Warning:[/] {len(macro_files)} macro file(s) changed but no manifest is "
                "available to map them to affected models. Run with --auto-compile (or `dbt parse`) "
                "so macro-only changes are analysed."
            )

        # Run the standard column diff on the affected models too. A model whose
        # body is only a call to the changed macro is expanded with each side's
        # macros, so a column the edit added or removed surfaces as its own
        # (possibly BREAKING) alert. A model that merely uses the macro inside its
        # own SQL renders the call as a placeholder on both sides and stays quiet.
        if macro_affected:
            for name in sorted(macro_affected):
                if name not in target_names:
                    target_names.append(name)

        if not target_names and not macro_alerts:
            console.print(f"[dim]No SQL model changes detected vs {base_ref}.[/]")
            return

    # Warn about any models in the target set that failed to parse — these will be
    # analysed with limited accuracy (no output-column info) and may miss downstream impacts.
    for name in target_names:
        if name in parse_errors:
            err_console.print(
                f"[yellow]Warning:[/] Could not parse '{name}': {parse_errors[name][:200]}. "
                "Downstream impact may be incomplete."
            )

    if output_format == "text":
        console.print(f"\n[bold]Analysing {len(target_names)} model(s) for column-level impact[/]\n")

    # Auto-compile: run dbt compile on changed models + their downstream deps.
    # Uses dev_local (DuckDB) by default — no network or credentials required.
    if auto_compile and target_names:
        selector = " ".join(f"{n}+" for n in target_names)
        cmd = [dbt_executable(), "compile", "--target", compile_target, "--select", selector]
        if output_format == "text":
            console.print(f"[dim]Running: {' '.join(cmd)} ...[/]")
        try:
            subprocess.run(  # noqa: S603, S607
                cmd,
                cwd=str(dbt_dir),
                capture_output=True,
                text=True,
                check=True,
            )
            if output_format == "text":
                console.print("[dim]dbt compile succeeded.[/]")
            # Re-detect compiled dir after compile
            compiled_dir = find_compiled_dir(dbt_dir) if compiled_dir is None else compiled_dir
            # Reload parsed models with fresh compiled SQL
            for name, path in sql_file_map.items():
                try:
                    sql_models_by_name[name] = parse_model_file(
                        path, compiled_dir=compiled_dir, macro_sources=macro_sources
                    )
                except Exception:  # noqa: BLE001, S110
                    pass
        except subprocess.CalledProcessError as exc:
            err_console.print(f"[yellow]Warning:[/] dbt compile failed: {exc.stderr[-200:] if exc.stderr else exc}")
            err_console.print("  Analysis will continue with raw SQL.")
        except FileNotFoundError:
            err_console.print(f"[yellow]Warning:[/] {dbt_executable()} not found; skipping auto-compile.")
            err_console.print("  Run `uv sync` from the repo root to install dbt, or run dbt compile manually.")

    alerts: list[ImpactAlert] = []
    models_without_compiled: list[str] = []
    for name in target_names:
        sql_file = sql_file_map.get(name)
        if sql_file is None:
            path_at_base = deleted_models.get(name)
            if path_at_base is not None:
                alerts.append(
                    _analyse_deleted_model(
                        name, path_at_base, merge_base, manifest, sql_models_by_name, repo_root, base_macro_sources
                    )
                )
            continue
        alert = _analyse_model(
            name,
            sql_file,
            merge_base,
            yaml_registry,
            manifest,
            sql_models_by_name,
            repo_root,
            macro_sources,
            base_macro_sources,
        )
        if alert is not None:
            alerts.append(alert)
        # Track downstream models missing compiled SQL when manifest is present
        if compiled_dir is not None and alert is not None:
            for d in alert.downstream:
                d_parsed = sql_models_by_name.get(d.model_name)
                if d_parsed is not None and d_parsed.compiled_path is None:
                    models_without_compiled.append(d.model_name)

    alerts.extend(macro_alerts)

    # Surrogate-key drift is a separate pass, not a branch of _analyse_model:
    # re-hashing a key from a different column list changes no column, so the
    # column diff above returns None for exactly the change that causes it.
    changed_keys: dict[str, list[SurrogateKeyChange]] = {}
    for name in target_names:
        sql_file = sql_file_map.get(name)
        if sql_file is None:
            continue
        base_content = get_file_at_ref(sql_file, merge_base, repo_root=repo_root)
        if base_content is None:
            continue  # New model — nothing downstream holds a key it never minted.
        key_changes = changed_surrogate_keys(base_content, sql_file.read_text())
        if key_changes:
            changed_keys[name] = key_changes

    if changed_keys and manifest is not None:
        alerts.extend(_analyse_key_regen(changed_keys, manifest, sql_models_by_name))
    elif changed_keys:
        err_console.print(
            f"[yellow]Warning:[/] {len(changed_keys)} model(s) changed their surrogate-key hash "
            "inputs, but no manifest is available to find the incremental models storing those "
            "keys. Run `dbt parse` (or --auto-compile) so the re-key is analysed."
        )

    # Sort: BREAKING first, then WARNING, then INFO
    order = {
        AlertLevel.BREAKING: 0,
        AlertLevel.KEY_REGEN: 1,
        AlertLevel.WARNING: 2,
        AlertLevel.INFO: 3,
    }
    alerts.sort(key=lambda a: order[a.level])

    if output_format == "json":
        _print_json_alerts(alerts)
    else:
        _print_text_alerts(alerts)
        breaking = sum(1 for a in alerts if a.level == AlertLevel.BREAKING)
        key_regen = sum(1 for a in alerts if a.level == AlertLevel.KEY_REGEN)
        warnings = sum(1 for a in alerts if a.level == AlertLevel.WARNING)
        console.print(
            f"\n[bold]Summary:[/] {breaking} breaking, {key_regen} key regeneration(s), "
            f"{warnings} warning(s) across {len(alerts)} changed model(s)."
        )
        if models_without_compiled:
            unique_missing = sorted(set(models_without_compiled))
            changed_str = " ".join(f"{n}+" for n in target_names)
            console.print(
                f"\n[yellow]⚠️  {len(unique_missing)} downstream model(s) had no compiled SQL — "
                "analysis used raw SQL (less accurate).[/]"
            )
            console.print(f"   Run [bold]dbt compile --select {changed_str}[/] for complete analysis.")

    if any(a.level == AlertLevel.BREAKING for a in alerts):
        sys.exit(1)
