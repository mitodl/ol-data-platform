# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "altair>=5.4",
#   "marimo",
#   "numpy>=2.0",
#   "ol-notebook",
#   "pandas>=2.0",
#   "polars>=1.0",
#   "pyarrow>=17.0",
# ]
# ///

import marimo

__generated_with = "0.24.0"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo

    return (mo,)


@app.cell
def _():
    import altair as alt
    import numpy as np
    import pandas as pd
    import polars as pl

    return


@app.cell
def _(mo):
    mo.md(r"""
    # Warehouse notebook

    A minimal starting point: connects you to the StarRocks data warehouse and
    gives you an `engine` to query. Make a copy to work in (right-click the file
    in the file browser, then Duplicate) and replace everything below the
    connection cell there. This file is replaced with the current template each
    time your server starts; if you changed it, your version is moved to
    `notebooks/template-backups/`.

    See `demo.py` for a tour of what this environment can do, and `README.md`
    for the data model.

    ## Sandbox mode

    Each notebook gets its own isolated Python environment, built from the
    `/// script` header at the top of this file. To add a package, put it in
    that list and restart the kernel. Don't `pip install`: it won't persist.

    The second cell imports polars as `pl`, pandas as `pd`, numpy as `np` and
    altair as `alt`, so they are ready to use in any cell you add. pyarrow is
    declared but not imported: polars needs it internally, and
    `.to_pandas()` raises `ModuleNotFoundError` without it. Leave it in the
    list.

    `ol-notebook` is the platform's own package, built into this image. It
    logs you in to StarRocks.

    ## Configuration

    | Variable | Value |
    |---|---|
    | `STARROCKS_HOST` | StarRocks frontend for this environment |
    | `STARROCKS_PORT` | Unset; `ol-notebook` defaults to 9030 |
    | `STARROCKS_CATALOG` | This environment's data lake catalog, e.g. `ol_governed_lake_production` |

    There is no token to manage and no login step. Queries run as you, with
    the Keycloak token JupyterHub got when you signed in to it, and the hub
    renews that token while your hub login lasts.
    """)
    return


@app.cell
def _(mo):
    mo.md("""
    ## Connect
    """)
    return


@app.cell
def _():
    import os

    from ol_notebook import warehouse

    # A top-level engine is what fills "Explore variables and data sources"
    # with the warehouse catalogs. It opens a new connection for every query,
    # each logged in with your current token, so it can live all session.
    engine = warehouse.engine()

    # A StarRocks connection starts in default_catalog, not the lake, so every
    # table name in a SQL cell is catalog.schema.table. dbt names the schemas
    # after the environment the catalog name ends in: ol_governed_lake_qa
    # holds ol_warehouse_qa_dimensional.
    catalog = os.environ["STARROCKS_CATALOG"]
    schema_prefix = f"ol_warehouse_{catalog.rsplit('_', 1)[-1]}"
    dimensional = f"{catalog}.{schema_prefix}_dimensional"
    return dimensional, engine


@app.cell
def _(mo):
    mo.md(r"""
    ## Check who you are

    The next cell is the first query, so it is where a login problem shows
    up. It should show your username and the StarRocks roles that decide what
    you can read.

    If it raises `WarehouseAccessError`, the message says which of two things
    went wrong:

    - *Your JupyterHub login has expired.* Reload the JupyterHub page, sign in
      again, and re-run the cell.
    - *JupyterHub returned no Keycloak token for this server.* Your server
      started before JupyterHub could hand tokens to it. Stop it from the
      control panel at `/hub/home`, start it again, and re-run the cell.
    """)
    return


@app.cell
def _(engine, mo):
    whoami = mo.sql(
        """
        SELECT current_user() AS you, current_role() AS roles
        """,
        engine=engine,
    )
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## Your work starts here

    The cell below is a SQL cell: it runs against `engine` and returns a
    dataframe (polars, since polars is installed). `{dimensional}` fills in
    the catalog and schema of the star schema. Expand the `engine` entry in
    the data sources panel to find tables, or start from the layer guide in
    `README.md`.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    courses = mo.sql(
        f"""
        SELECT
            course_readable_id
            , course_title
            , primary_platform
        FROM {dimensional}.dim_course
        WHERE is_current AND course_is_live
        ORDER BY course_readable_id
        LIMIT 20
        """,
        engine=engine,
    )
    return


if __name__ == "__main__":
    app.run()
