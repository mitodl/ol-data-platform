"""`ol-dbt ci` — build a pull request's changed dbt subgraph on the CI lake.

The credentialed half of dbt PR CI (the GitHub Actions half parses, and runs
unit tests on DuckDB). A Concourse job runs ``ol-dbt ci build`` on each pull
request. It materializes the change on StarRocks rather than compiling it,
because some engine errors only fire when a table is written ("Invalid schema
for v2: variant is not supported until v3", for one). What it selects, and
why parents are built from fixtures rather than deferred to QA, is in
``ol_dbt_cli.lib.ci_plan``.

Each build replaces the CI raw schema's tables with the committed fixtures, so
two builds must not run at once. Outside Concourse, log in to Vault with OIDC
as for ``ol-dbt starrocks`` and pass ``--port-forward``::

    ol-dbt ci plan                                  # what a build of this branch would make
    ol-dbt ci build --pr 1234 --port-forward        # load fixtures, build, drop the schemas
    ol-dbt ci teardown --pr 1234 --port-forward     # drop what a killed build left
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal

import hvac.exceptions
from cyclopts import App, Parameter
from rich.console import Console

from ol_dbt_cli.commands import fixtures, starrocks
from ol_dbt_cli.commands._vault_auth import revoke_aws_tokens
from ol_dbt_cli.commands.run import _find_dbt_dir
from ol_dbt_cli.lib.ci_plan import CiPlan, changed_nodes, plan_ci_build
from ol_dbt_cli.lib.dbt_executable import dbt_executable
from ol_dbt_cli.lib.git_utils import get_changed_files, get_repo_root
from ol_dbt_cli.lib.inventory import DEFAULT_INVENTORY_DIR, load_units
from ol_dbt_cli.lib.manifest import load_manifest
from ol_dbt_cli.lib.raw_fixtures import load_fixtures

if TYPE_CHECKING:
    from types import FrameType

console = Console()
err_console = Console(stderr=True)

ci_app = App(name="ci", help="Build a pull request's changed dbt subgraph on the CI StarRocks lake.")

CI_TARGET = "ci"
# Not lists of names: a plan's listing is read in a PR status, and a staging
# change can leave hundreds of nodes out.
MAX_LISTED = 10

BaseRef = Annotated[
    str,
    Parameter(help="Branch or commit the pull request merges into. The change is diffed from its merge-base."),
]
ProjectDir = Annotated[str | None, Parameter(help="Path to the dbt project root.", show_default=False)]
PortForward = Annotated[
    bool,
    Parameter(
        name="--port-forward",
        help="Reach the CI FE through kubectl port-forward (from a laptop; Concourse connects directly).",
    ),
]
VaultOidcRole = Annotated[
    str,
    Parameter(help="Vault OIDC auth role, as for ol-dbt starrocks. Unused when VAULT_AWS_AUTH_ROLE is set."),
]
Pr = Annotated[int, Parameter(help="Pull request number. The build writes ol_data_lake_ci.ol_warehouse_ci_pr_<n>_*.")]


def _schema_suffix(pr: int) -> str:
    return f"pr_{pr}"


ABORTED_EXIT_CODE = 128 + signal.SIGTERM
"""What a shell reports for a process SIGTERM ended."""


class _Aborted(SystemExit):
    """SIGTERM, which Concourse sends when it aborts a build or the build times out."""


def _raise_on_sigterm() -> None:
    """Make SIGTERM unwind the stack, so ``finally`` blocks still revoke the Vault token.

    Python's default SIGTERM action exits without running them.
    """

    def handler(_signum: int, _frame: FrameType | None) -> None:
        raise _Aborted(ABORTED_EXIT_CODE)

    signal.signal(signal.SIGTERM, handler)


def _parse(dbt_dir: Path) -> None:
    """Write target/manifest.json for the ci target.

    Parsing renders the profile, which reads the StarRocks login from the
    environment, so a placeholder stands in when none is set: parse connects
    to nothing.
    """
    env = dict(os.environ)
    for name in ("DBT_STARROCKS_USERNAME", "DBT_STARROCKS_PASSWORD"):
        env.setdefault(name, "parse")
    # Unset, the b2b sources fall back to the production lake.
    env["DBT_DATA_LAKE_ENV"] = starrocks._ENVS[CI_TARGET]["data_lake_env"]  # noqa: SLF001
    # stderr, so `plan --format json` writes nothing but the JSON to stdout.
    err_console.print("[dim]dbt parse --target ci[/]")
    result = subprocess.run(  # noqa: S603
        [dbt_executable(), "parse", "--quiet", "--target", CI_TARGET, "--profiles-dir", str(dbt_dir)],
        cwd=dbt_dir,
        env=env,
        stdout=sys.stderr,
        check=False,
    )
    if result.returncode != 0:
        err_console.print("[red]dbt parse failed.[/] Run `dbt deps` first if dbt_packages/ is missing.")
        sys.exit(result.returncode)


def _plan(base_ref: str, dbt_dir: Path) -> CiPlan:
    repo_root = get_repo_root(dbt_dir)
    _parse(dbt_dir)
    manifest = load_manifest(dbt_dir / "target" / "manifest.json")
    files = {
        path.relative_to(dbt_dir).as_posix()
        for path in get_changed_files(base_ref, repo_root)
        if path.is_relative_to(dbt_dir)
    }
    inventory_dir = repo_root / DEFAULT_INVENTORY_DIR
    fixture_tables = {
        table.raw_table
        for fixture in load_fixtures(inventory_dir, load_units(inventory_dir))
        for table in fixture.tables
    }
    return plan_ci_build(manifest, changed_nodes(manifest, files), fixtures.CI_RAW_SCHEMA, fixture_tables)


def _listed(names: list[str]) -> str:
    more = len(names) - MAX_LISTED
    return ", ".join(names[:MAX_LISTED]) + (f", and {more} more" if more > 0 else "")


def render_plan(plan: CiPlan) -> list[str]:
    """Return the plan as Markdown lines, for the console and a PR comment.

    :rtype: list[str]
    """
    if not plan.changed:
        return ["No dbt models, snapshots or seeds changed."]
    lines = [
        f"{len(plan.changed)} changed node(s); the build makes {len(plan.build)} "
        "(the changed nodes, everything downstream and every parent, less what has no fixture)."
    ]
    if plan.missing:
        lines.append("")
        lines.append(f"Not built, since a source in their lineage has no CI fixture ({len(plan.missing)} changed):")
        missing = list(plan.missing.items())
        lines += [f"- `{name}`: {_listed(list(tables))}" for name, tables in missing[:MAX_LISTED]]
        if len(missing) > MAX_LISTED:
            lines.append(f"- and {len(missing) - MAX_LISTED} more")
    if plan.skipped:
        lines.append("")
        lines.append(
            f"Also left out for the same reason: {len(plan.skipped)} other node(s), {_listed(list(plan.skipped))}."
        )
    return lines


@ci_app.command
def plan(
    *,
    base_ref: BaseRef = "origin/main",
    output: Annotated[Literal["text", "json"], Parameter(name="--format", help="Output format.")] = "text",
    project_dir: ProjectDir = None,
) -> None:
    """Print what a CI build of this branch would make, and what it leaves out.

    Parses the project for the ci target first (about a minute). Needs no
    credentials.
    """
    ci_plan = _plan(base_ref, _find_dbt_dir(project_dir))
    if output == "json":
        sys.stdout.write(
            json.dumps(
                {
                    "changed": ci_plan.changed,
                    "build": ci_plan.build,
                    "missing": ci_plan.missing,
                    "skipped": ci_plan.skipped,
                },
                indent=2,
            )
            + "\n"
        )
        return
    for line in render_plan(ci_plan):
        console.print(line, markup=False, highlight=False)


def _revoke_tokens() -> bool:
    """Revoke the AWS-auth Vault token, returning whether that worked.

    A failure is reported, not raised, so it cannot replace dbt's result.
    """
    try:
        revoke_aws_tokens()
    except (hvac.exceptions.VaultError, OSError) as error:  # requests' errors are OSErrors
        err_console.print(f"[red]Could not revoke the Vault token:[/] {error}")
        return False
    return True


def _teardown(pr: int, dbt_dir: Path, *, port_forward: bool, vault_oidc_role: str) -> bool:
    """Drop the pull request's schemas in the CI lake, returning whether all of them went."""
    lake = starrocks._LAKE_TARGETS[CI_TARGET]  # noqa: SLF001
    suffix = _schema_suffix(pr)
    layers = starrocks._layer_schemas(dbt_dir)  # noqa: SLF001
    starrocks._refuse_cleanup_prefix(lake, suffix, layers)  # noqa: SLF001
    connection = fixtures.connect_ci_lake(vault_oidc_role, port_forward=port_forward)
    try:
        cursor = connection.cursor()
        tables = starrocks.list_copy(cursor, lake, suffix, layers)
        return not tables or starrocks.drop_copy(cursor, lake, tables)
    finally:
        connection.close()


@ci_app.command
def build(  # noqa: PLR0913
    *,
    pr: Pr,
    base_ref: BaseRef = "origin/main",
    summary_file: Annotated[
        Path | None,
        Parameter(help="Also write the plan and the result here as Markdown, for a PR comment.", show_default=False),
    ] = None,
    keep: Annotated[bool, Parameter(help="Leave the schemas in place after the build.")] = False,
    port_forward: PortForward = False,
    vault_oidc_role: VaultOidcRole = "developer",
    project_dir: ProjectDir = None,
) -> None:
    """Build the change on the CI lake, then drop the schemas it wrote.

    Loads the CI raw fixtures, runs ``dbt build`` (models and their tests) on
    the plan's selection into ``ol_warehouse_ci_pr_<n>_<layer>``, and drops
    those schemas whether or not it passed. Exits with dbt's code, or 1 when
    the schemas could not all be dropped or the Vault token revoked. A change
    that builds nothing exits 0. On SIGTERM it revokes the Vault token, writes
    the summary and exits 143 without dropping the schemas; ``ol-dbt ci
    teardown`` drops them.
    """
    _raise_on_sigterm()
    dbt_dir = _find_dbt_dir(project_dir)
    ci_plan = _plan(base_ref, dbt_dir)
    lines = render_plan(ci_plan)
    for line in lines:
        console.print(line, markup=False, highlight=False)
    code = 0
    aborted = False
    torn_down = True
    try:
        if ci_plan.build:
            fixtures.load(
                inventory_dir=get_repo_root(dbt_dir) / DEFAULT_INVENTORY_DIR,
                env="ci",
                vault_oidc_role=vault_oidc_role,
                port_forward=port_forward,
            )
            try:
                starrocks.run(
                    "build",
                    env="ci",
                    target=CI_TARGET,
                    vault_oidc_role=vault_oidc_role,
                    port_forward=port_forward,
                    vars=f"{{schema_suffix: {_schema_suffix(pr)}}}",
                    select=" ".join(ci_plan.build),
                    save_state=False,
                    project_dir=str(dbt_dir),
                )
            except _Aborted:
                raise
            except SystemExit as exc:
                code = exc.code if isinstance(exc.code, int) else 1
            if not keep:
                torn_down = _teardown(pr, dbt_dir, port_forward=port_forward, vault_oidc_role=vault_oidc_role)
    except _Aborted:
        aborted = True
        code = ABORTED_EXIT_CODE
    finally:
        revoked = _revoke_tokens()
    if ci_plan.build:
        if aborted:
            result = "was aborted; run `ol-dbt ci teardown` to drop what it wrote"
        elif code == 0:
            result = "passed"
        else:
            result = f"failed (dbt exited {code}; see the build log)"
        lines = [f"dbt build on `ol_data_lake_ci.ol_warehouse_ci_{_schema_suffix(pr)}_*` {result}.", "", *lines]
    if not torn_down:
        lines += ["", "Some schemas were not dropped; run `ol-dbt ci teardown`."]
    if not revoked:
        lines += ["", "The Vault token was not revoked; its StarRocks users last until their lease expires."]
    if summary_file is not None:
        summary_file.write_text("\n".join(lines) + "\n")
    if code == 0 and not (torn_down and revoked):
        code = 1
    sys.exit(code)


@ci_app.command
def teardown(
    *,
    pr: Pr,
    port_forward: PortForward = False,
    vault_oidc_role: VaultOidcRole = "developer",
    project_dir: ProjectDir = None,
) -> None:
    """Drop a pull request's schemas in the CI lake, e.g. after a build was killed before its own teardown."""
    _raise_on_sigterm()
    try:
        dropped = _teardown(pr, _find_dbt_dir(project_dir), port_forward=port_forward, vault_oidc_role=vault_oidc_role)
    finally:
        revoked = _revoke_tokens()
    if not (dropped and revoked):
        sys.exit(1)
