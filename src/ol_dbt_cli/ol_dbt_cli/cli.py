"""Main CLI entry point for ol-dbt tooling."""

import sys

import cyclopts

from ol_dbt_cli.commands.articles import articles_app
from ol_dbt_cli.commands.ci import ci_app
from ol_dbt_cli.commands.contracts import contracts_app
from ol_dbt_cli.commands.diff import diff
from ol_dbt_cli.commands.exposures import exposures_app
from ol_dbt_cli.commands.fixtures import fixtures_app
from ol_dbt_cli.commands.generate import generate_app
from ol_dbt_cli.commands.glossary import glossary_app
from ol_dbt_cli.commands.impact import impact
from ol_dbt_cli.commands.ingest import ingest_app
from ol_dbt_cli.commands.inventory import inventory_app
from ol_dbt_cli.commands.local_dev import local_app
from ol_dbt_cli.commands.metrics import metrics_app
from ol_dbt_cli.commands.pii import pii_app
from ol_dbt_cli.commands.run import run_app
from ol_dbt_cli.commands.starrocks import starrocks_app
from ol_dbt_cli.commands.unit_test import unit_test
from ol_dbt_cli.commands.validate import validate

app = cyclopts.App(
    name="ol-dbt",
    help="""
    ol-dbt: dbt project tooling CLI

    Tools for the engineering team to develop, validate, and analyse dbt changes.

    Common workflows:

      1. Set up local DuckDB + Iceberg development environment:
         $ ol-dbt local setup

      2. Register Iceberg tables as DuckDB views:
         $ ol-dbt local register --all-layers

      3. Scaffold sources and staging models for a new data source:
         $ ol-dbt generate all --schema ol_warehouse_production_raw --prefix raw__myapp__

      4. Incrementally run only changed or errored models (fast iteration):
         $ ol-dbt run

      5. Full rebuild (re-initialises state for next incremental run):
         $ ol-dbt run --full-refresh

      6. Check what columns break downstream before opening a PR:
         $ ol-dbt impact

      7. Validate model SQL/YAML consistency:
         $ ol-dbt validate --model staging

      7b. Diff an old model against its migrated replacement (same-engine):
         $ ol-dbt diff --old dim_user_old --new dim_user --primary-key user_pk

      7c. Publish OpenMetadata data contracts from contracts/:
         $ ol-dbt contracts sync --service "Starburst Galaxy" --manifest prod-manifest.json

      7d. Run dbt unit tests without warehouse credentials:
         $ ol-dbt unit-test

      7e. Fill the local lake's raw schema from committed fixtures and factory packages
          (--scale 100 for 100x the generated rows), then build on it:
         $ ol-dbt fixtures load
         $ ol-dbt starrocks build --env dev --select +integrations__learn__ocw_courses
         $ ol-dbt fixtures generate --unit xpro/app_postgres --out /tmp/xpro  # the rows, no lake

      7f. Replace a fixture's rows with the ones in your local-dev app database:
         $ ol-dbt ingest local --unit mitxonline/app_postgres

      8. JSON output for CI pipelines:
         $ ol-dbt impact --format json
         $ ol-dbt validate --format json

    Use --help on any subcommand for detailed usage.
    """,
    version="0.1.0",
)

app.command(local_app)
app.command(generate_app)
app.command(run_app)
app.command(starrocks_app)
app.command(inventory_app)
app.command(fixtures_app)
app.command(ci_app)
app.command(ingest_app)
app.command(contracts_app)
app.command(metrics_app)
app.command(glossary_app)
app.command(articles_app)
app.command(pii_app)
app.command(exposures_app)
app.command(impact, name="impact")
app.command(validate, name="validate")
app.command(diff, name="diff")
app.command(unit_test, name="unit-test")


def main() -> None:
    """CLI entry point."""
    try:
        app()
    except KeyboardInterrupt:
        print("\n\nOperation cancelled by user.", file=sys.stderr)
        sys.exit(130)
    except Exception as e:
        print(f"\nError: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
