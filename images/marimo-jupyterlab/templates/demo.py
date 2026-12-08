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

    return alt, pl


@app.cell
def _(mo):
    mo.md(r"""
    # A tour of the OL warehouse in marimo

    This notebook is meant to be read top to bottom once, then raided for
    patterns. It covers connecting, finding tables, the two ways to run a
    query, the star-schema joins the dimensional model is built for, reactive
    inputs, charts, and the traps specific to this warehouse.

    For a blank starting point, use a copy of `getting_started.py`. This file
    is replaced with the current version each time your server starts; if you
    changed it, your version is moved to `notebooks/template-backups/`.

    **No example here returns learner-level data.** Nothing selects individual
    learner rows and none of these queries touch `dim_user`. Course and
    course-run rows appear, but people never do. See *Working with personal
    data* at the bottom before you write anything that does.
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 1. Connect

    The same cell as in `getting_started.py`. There is no login step:
    `ol-notebook` asks JupyterHub for the Keycloak token it got when you
    signed in to the hub, on every connection, and the hub renews that token
    while your hub login lasts. Queries run under your own StarRocks roles.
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
    return catalog, dimensional, engine, schema_prefix, warehouse


@app.cell
def _(mo):
    mo.md(r"""
    The first query is where a login problem shows up. If it raises
    `WarehouseAccessError`, the message says which of two things went wrong:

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
    ## 2. Finding your way around

    Open **Explore variables and data sources** in the left sidebar, expand
    `engine`, then the catalog named in `STARROCKS_CATALOG`
    (`ol_governed_lake_production` in production). Schemas load when you expand
    them rather than up front, because marimo will not eagerly scan a remote
    warehouse, so an unexpanded tree is not an empty one.

    The warehouse is built by dbt in layers, and the schema name tells you
    which layer you are in. dbt appends the model's folder to the target
    schema, so `ol_warehouse_production` + `dimensional` becomes
    `ol_warehouse_production_dimensional` (`ol_warehouse_qa_dimensional` in
    QA):

    | Schema | What lives there | Use it? |
    |---|---|---|
    | `_raw` | Untransformed source loads, thousands of tables | No: no cleaning, no keys |
    | `_staging` | One model per source table, lightly cleaned | Rarely: no conformed keys |
    | `_intermediate` | Reusable joins and reshapes | No: implementation detail |
    | `_dimensional` | The star schema: `dim_*`, `tfact_*`, `afact_*`, `bridge_*` | **Yes, start here** |
    | `_mart` | Purpose-built wide tables per business area | Yes, if one fits your question |
    | `_reporting` | Shaped for specific dashboards | Only to reproduce a dashboard number |
    | `_external` | Extracts shaped for outside consumers | Only if you are that consumer |
    | `_integrations` | Payloads for other MIT applications | No |

    **Most of what you see in the panel is not on that list.** Alongside these
    there are dozens of schemas named `ol_warehouse_production_<username>_*`,
    developer sandboxes holding whatever someone was working on. They are not
    authoritative and not maintained. If a schema name has a person in it, it
    is not for you.

    Table name prefixes in the dimensional layer:

    - `dim_*`: a thing you group or filter by (course, platform, date)
    - `tfact_*`: a *transaction* fact, one row per event (an enrollment, a grade)
    - `afact_*`: an *aggregate* fact, pre-summarised
    - `bridge_*`: a many-to-many link (a course belongs to many programs)
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ### What is actually in there

    The query below is the panel's information in table form, which is handy
    when you want to search or filter it. Every StarRocks catalog has its own
    `information_schema`.

    It leaves out `_raw`. Listing a lake schema asks AWS Glue for every table
    in it, and the raw schema's thousands of tables take about a minute.
    """)
    return


@app.cell
def _(catalog, engine, mo, schema_prefix):
    layers = mo.sql(
        f"""
        SELECT
            table_schema
            , count(*) AS tables
        FROM {catalog}.information_schema.tables
        -- Only the canonical layers. Dropping this filter also lists every
        -- per-developer sandbox, which buries the ones you want.
        WHERE table_schema IN (
            '{schema_prefix}_staging'
            , '{schema_prefix}_intermediate'
            , '{schema_prefix}_dimensional'
            , '{schema_prefix}_mart'
            , '{schema_prefix}_reporting'
            , '{schema_prefix}_external'
            , '{schema_prefix}_integrations'
        )
        GROUP BY table_schema
        ORDER BY tables DESC
        """,
        engine=engine,
    )
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 3. Two ways to run a query

    Both log in to the same warehouse as you. They differ in what they hand
    back and how much of marimo you get.

    ### SQL cells: `mo.sql(..., engine=engine)`

    **Advantages**

    - The editor treats it as SQL, with syntax highlighting.
    - The result is a dataframe (polars here, because polars is installed;
      pandas if it were not), so charting and `mo.ui.table` work directly on it.
    - The cell joins marimo's reactive graph. Name the result, use that name in
      another cell, and the second cell re-runs by itself when the query does.
      The same goes for Python values in the query: `{dimensional}` makes the
      cell depend on the cell that defines `dimensional`.
    - It is the form a colleague can read without knowing Python.

    **Disadvantages**

    - One statement, one result. No `fetchmany` loop.
    - Building the query text conditionally means f-string interpolation, which
      gets awkward past a couple of variables and has no parameter binding, so
      never interpolate anything you did not construct yourself.
    - The whole result is materialised in memory. A missing `LIMIT` on a fact
      table will hurt.
    - Session statements (`SET`, `SET CATALOG`, `USE`) do nothing useful here.
      They apply to a connection, and the engine opens a new one for every
      statement.

    ### The DB-API cursor: `warehouse.connect()`

    **Advantages**

    - Ordinary Python. Loop it, build SQL from a list, wrap it in a function,
      call it from a helper module.
    - `fetchmany(n)` streams, so you can process more than fits in memory.
    - Session state lasts as long as the connection, so `SET CATALOG` once and
      the rest of the cell can use two-part `schema.table` names.

    **Disadvantages**

    - You get tuples and a `description`; turning that into a dataframe is on
      you.
    - No SQL editing support: it is a Python string.
    - You open and close the connection. Do both in the cell that uses it, so
      every cell logs in with your current token rather than one from hours
      ago, and the session state goes with it when the cell ends.

    **Rule of thumb:** reach for a SQL cell. It is not limited to `SELECT`:
    `SHOW` and `EXPLAIN` run there too, and a statement that returns rows
    comes back as a dataframe. Drop to the cursor when you need a loop, a
    stream, or session state.
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ### The same question both ways

    Live courses per platform, first as a SQL cell.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    courses_by_platform = mo.sql(
        f"""
        SELECT
            primary_platform
            , count(*) AS live_courses
        FROM {dimensional}.dim_course
        WHERE is_current AND course_is_live
        GROUP BY primary_platform
        ORDER BY live_courses DESC
        """,
        engine=engine,
    )
    return


@app.cell
def _(mo):
    mo.md("""
    Then through the cursor, ending up at the same dataframe. The cell also
    asks StarRocks for the ID of the query it ran, which is what to quote when
    you ask the platform team about a slow or failed query.
    """)
    return


@app.cell
def _(catalog, mo, pl, schema_prefix, warehouse):
    from contextlib import closing

    with closing(warehouse.connect()) as _conn, closing(_conn.cursor()) as _cur:
        _cur.execute(f"SET CATALOG {catalog}")
        _cur.execute(f"""
            SELECT
                primary_platform
                , count(*) AS live_courses
            FROM {schema_prefix}_dimensional.dim_course
            WHERE is_current AND course_is_live
            GROUP BY primary_platform
            ORDER BY live_courses DESC
        """)
        # description[0] is the column name; the rest of the tuple is type info.
        _columns = [d[0] for d in _cur.description]
        courses_via_cursor = pl.DataFrame(
            _cur.fetchall(), schema=_columns, orient="row"
        )
        # last_query_id() is per connection, so it has to run on this one.
        _cur.execute("SELECT last_query_id()")
        (_query_id,) = _cur.fetchone()

    mo.vstack([courses_via_cursor, mo.md(f"Query ID: `{_query_id}`")])
    return


@app.cell
def _(mo):
    mo.md(r"""
    ### Why is it slow?

    `EXPLAIN` shows the plan StarRocks chose without running the query: which
    tables it scans, the predicates it pushes down to them, and how it joins.
    It runs as a SQL cell like any other statement.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    certificate_plan = mo.sql(
        f"""
        EXPLAIN
        SELECT
            cert.platform
            , count(*) AS certificates
        FROM {dimensional}.tfact_certificate AS cert
        INNER JOIN {dimensional}.dim_date AS calendar
            ON cert.certificate_issued_date_key = calendar.date_key
        WHERE calendar.year >= 2020
        GROUP BY cert.platform
        """,
        engine=engine,
    )
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 4. The star schema, and the trap in it

    A fact table holds keys and measures; the dimensions hold the labels you
    group by. Every fact here carries `courserun_fk` pointing at
    `dim_course_run.courserun_pk`, and `dim_course_run.course_fk` points on at
    `dim_course.course_pk`, so one join chain gets you from any of
    `tfact_certificate`, `tfact_enrollment` or `tfact_grade` to a course title.

    **The trap.** `dim_course_run` and `dim_course` are slowly-changing
    dimensions (type 2): when a course run's attributes change, a new row is
    written and the old one is kept, with `effective_date`, `end_date` and
    `is_current` marking the versions. `courserun_pk` is *deliberately stable
    across versions*: the same key appears on the current row and on every
    historical row.

    So a join on the key alone matches every version of the run, and your
    counts multiply by however many times that run has been edited. Every join
    to an SCD2 dimension needs a version filter, on both dimensions. For
    current-state questions (almost everything you will ask) that filter is
    `AND <dim>.is_current`, and the dbt schema for `courserun_pk` says so
    outright: *"Always filter with is_current=true when looking up by this
    key."*

    For a point-in-time question (what the course was called *when* that
    certificate was issued) `is_current` is the wrong filter: it staples
    today's attributes onto a past fact. Match the interval instead, e.g.
    `AND cert.certificate_created_on >= run.effective_date AND
    (cert.certificate_created_on < run.end_date OR run.end_date IS NULL)`.
    Every example here is current-state.

    **Why this hides.** Most course runs have a single version, so a query
    that forgets the filter looks right on almost everything, while the few
    runs edited many times multiply by their number of versions. In the next
    cell, the gap between `courserun_rows` and `distinct_course_runs` is the
    number of extra rows a join without the filter picks up.

    **And the filter is not quite sufficient.** `current_rows` should equal
    `distinct_course_runs`. If it is larger, some run has more than one row
    flagged `is_current`, which breaks the one-current-row-per-key rule an
    SCD2 dimension is supposed to guarantee, and `is_current` alone no longer
    protects a join. That is why the aggregate below counts
    `count(DISTINCT cert.user_fk)` and `count(DISTINCT cert.certificate_key)`
    rather than `count(*)`: distinct on the fact's own key cannot be
    multiplied by a duplicated dimension row.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    scd_fanout = mo.sql(
        f"""
        SELECT
            count(*) AS courserun_rows
            , count(DISTINCT courserun_pk) AS distinct_course_runs
            , count(*) FILTER (WHERE is_current) AS current_rows
        FROM {dimensional}.dim_course_run
        """,
        engine=engine,
    )
    return


@app.cell
def _(mo):
    mo.md(r"""
    ### Certificates per course

    The join the dimensional model exists to make easy: a fact rolled up
    through two dimensions to readable labels, `tfact_certificate` →
    `dim_course_run` → `dim_course`. Both dimensions are SCD2, so both need
    `is_current`; miss either one and the counts inflate.

    Aggregate-only by construction: `count(DISTINCT user_fk)` counts learners
    without returning any, and the `HAVING` floor keeps courses with a handful
    of identifiable people out of the result.

    `tfact_certificate` is deliberately the fact here. It is a small fraction
    of the size of `tfact_enrollment` or `tfact_grade`, so this finishes
    quickly, which is worth knowing when you pick a fact to explore from.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    course_certificates = mo.sql(
        f"""
        SELECT
            course.course_readable_id
            , course.course_title
            , run.platform
            , count(DISTINCT run.courserun_pk) AS runs
            , count(DISTINCT cert.user_fk) AS learners_certified
            -- DISTINCT on the fact's own key, not count(*): if a dimension row
            -- is duplicated (see the note above), count(*) multiplies with it
            , count(DISTINCT cert.certificate_key) AS certificates
        FROM {dimensional}.tfact_certificate AS cert
        -- is_current on BOTH dimensions, or the SCD2 versions fan the counts out
        INNER JOIN {dimensional}.dim_course_run AS run
            ON cert.courserun_fk = run.courserun_pk
            AND run.is_current
        INNER JOIN {dimensional}.dim_course AS course
            ON run.course_fk = course.course_pk
            AND course.is_current
        WHERE NOT cert.certificate_is_revoked
        GROUP BY
            course.course_readable_id
            , course.course_title
            , run.platform
        HAVING count(DISTINCT cert.user_fk) >= 100
        ORDER BY learners_certified DESC
        LIMIT 100
        """,
        engine=engine,
    )
    return (course_certificates,)


@app.cell
def _(mo):
    mo.md(r"""
    ### Many-to-many, and a dimension that is not SCD2

    A course can belong to several programs (a MicroMasters and a shorter
    series built from some of the same courses, say), so the link lives in a
    `bridge_` table of two foreign keys plus the course's place in the
    program. Joining through it fans each course out to one row per program.
    That is what you want when counting by program, and what you must undo
    before summing a per-course measure: add up the `courses` column below and
    a course in three programs is counted three times. `count(DISTINCT
    course_pk)` inside each program is what keeps a single row per course.

    Note the asymmetry too: `dim_course` needs `AND is_current`;
    `dim_program` has no such column. Not every dimension is versioned, so
    check rather than copying the filter everywhere.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    courses_by_program = mo.sql(
        f"""
        SELECT
            program.program_title
            , program.program_type
            , count(DISTINCT course.course_pk) AS courses
            , count(DISTINCT CASE
                WHEN course.course_is_live THEN course.course_pk
              END) AS live_courses
        FROM {dimensional}.bridge_program_course AS link
        INNER JOIN {dimensional}.dim_program AS program
            ON link.program_fk = program.program_pk
        INNER JOIN {dimensional}.dim_course AS course
            ON link.course_fk = course.course_pk
            AND course.is_current
        GROUP BY
            program.program_pk
            , program.program_title
            , program.program_type
        ORDER BY courses DESC
        LIMIT 25
        """,
        engine=engine,
    )
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 5. Reactive inputs

    This is the part that has no Jupyter equivalent. A `mo.ui` element is a
    value other cells can read, and marimo re-runs exactly the cells that read
    it when it changes: no re-execute button, and no stale output, because
    there is no hidden execution order to get out of sync with.

    Pick a platform below and watch the query under it follow.

    One thing worth copying from the next cell: its options come from a query
    over the same tables the driven queries read, not from a convenient nearby
    column. `primary_platform` in `dim_course` would have been the obvious
    source and it is quietly wrong, because the three tables disagree about
    which platforms exist: some platforms have courses but no course runs,
    others have runs but no certificates. Offer one of those and the cells
    below return nothing, which reads as a broken notebook rather than an
    honest empty set.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    queryable_platforms = mo.sql(
        f"""
        SELECT DISTINCT run.platform
        FROM {dimensional}.dim_course_run AS run
        WHERE run.is_current
          AND run.courserun_start_on IS NOT NULL
          AND run.platform IN (
            SELECT DISTINCT cert.platform
            FROM {dimensional}.tfact_certificate AS cert
          )
        ORDER BY run.platform
        """,
        engine=engine,
    )
    return (queryable_platforms,)


@app.cell
def _(mo, queryable_platforms):
    _options = sorted(
        p for p in queryable_platforms["platform"].to_list() if p is not None
    )
    # A default value means the cells below are live on first load rather than
    # waiting on a click; the mo.stop guards further down still cover the
    # empty-options case.
    platform = mo.ui.dropdown(
        options=_options,
        value=_options[0] if _options else None,
        label="Platform",
        searchable=True,
    )
    platform
    return (platform,)


@app.cell
def _(dimensional, engine, mo, platform):
    # Interpolating a value from a dropdown whose options came from the
    # warehouse. There is no parameter binding in a SQL cell, so only ever
    # interpolate values you produced yourself, never raw text a user typed.
    platform_runs = mo.sql(
        f"""
        SELECT
            run.courserun_readable_id
            , run.courserun_title
            , run.semester
            , run.courserun_start_on
        FROM {dimensional}.dim_course_run AS run
        WHERE run.is_current
          AND run.platform = '{platform.value}'
          AND run.courserun_start_on IS NOT NULL
        ORDER BY run.courserun_start_on DESC
        LIMIT 50
        """,
        engine=engine,
    )
    return (platform_runs,)


@app.cell
def _(mo):
    mo.md(r"""
    `mo.stop` halts a cell early. Note where it can and cannot help: the SQL
    cell above is a single `mo.sql(...)` call, which is what makes marimo render
    it as SQL, so there is no room for a guard inside it. If the dropdown had no
    value it would interpolate `'None'` and quietly return zero rows, which is
    the real reason the dropdown above sets a default.

    So the guard goes downstream, on the cell that would otherwise format a
    `None` into text.
    """)
    return


@app.cell
def _(mo, platform, platform_runs):
    mo.stop(
        platform.value is None,
        mo.md("Pick a platform above to see its course runs."),
    )
    mo.md(f"**{len(platform_runs)}** current runs on `{platform.value}`.")
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 6. Charts

    `dim_date` is a calendar table: one row per date, with the parts already
    split out (`year`, `quarter`, `month`, `academic_term`). Facts carry a
    `*_date_key` into it, which is how you get a monthly series without
    date-truncation gymnastics, here `certificate_issued_date_key`.
    """)
    return


@app.cell
def _(dimensional, engine, mo):
    certificates_by_month = mo.sql(
        f"""
        SELECT
            calendar.year
            , calendar.month
            , cert.platform
            , count(*) AS certificates
        FROM {dimensional}.tfact_certificate AS cert
        INNER JOIN {dimensional}.dim_date AS calendar
            ON cert.certificate_issued_date_key = calendar.date_key
        WHERE calendar.year >= 2020
          AND NOT cert.certificate_is_revoked
        GROUP BY calendar.year, calendar.month, cert.platform
        ORDER BY calendar.year, calendar.month
        """,
        engine=engine,
    )
    return (certificates_by_month,)


@app.cell
def _(alt, certificates_by_month, mo, pl):
    _plot_data = certificates_by_month.with_columns(
        pl.date(pl.col("year"), pl.col("month"), 1).alias("month_start")
    )

    _chart = (
        alt.Chart(_plot_data)
        .mark_line(point=True)
        .encode(
            x=alt.X("month_start:T", title="Month"),
            y=alt.Y("certificates:Q", title="Certificates issued"),
            color=alt.Color("platform:N", title="Platform"),
            tooltip=["month_start:T", "platform:N", "certificates:Q"],
        )
        .properties(height=320)
    )

    # mo.ui.altair_chart makes the selection readable from Python: drag on the
    # chart and the next cell sees the selected rows.
    certificate_chart = mo.ui.altair_chart(_chart)
    certificate_chart
    return (certificate_chart,)


@app.cell
def _(certificate_chart, mo):
    mo.stop(
        certificate_chart.value is None or len(certificate_chart.value) == 0,
        mo.md("*Drag a selection on the chart to filter these rows.*"),
    )
    certificate_chart.value
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 7. polars, pandas, and which one you get

    SQL cells return **polars** here. marimo picks the dataframe library by
    what is installed, preferring polars, so removing polars from the
    `/// script` header would silently switch every result to pandas.

    polars is worth learning for warehouse work: expressions instead of
    indexing, and no index to reason about.
    """)
    return


@app.cell
def _(course_certificates, pl):
    # Everything below happens locally, on rows the warehouse already returned.
    top_by_platform = (
        course_certificates.filter(pl.col("learners_certified") > 0)
        .with_columns(
            # >1 means learners certified in more than one run of the course
            (pl.col("certificates") / pl.col("learners_certified")).alias(
                "certificates_per_learner"
            )
        )
        .sort("learners_certified", descending=True)
        .group_by("platform")
        .head(3)
        .select(
            "platform",
            "course_readable_id",
            "runs",
            "learners_certified",
            "certificates_per_learner",
        )
        .sort(["platform", "learners_certified"], descending=[False, True])
    )
    top_by_platform
    return


@app.cell
def _(course_certificates, mo):
    import textwrap

    # to_pandas() is the escape hatch for anything that wants a pandas object:
    # statsmodels, scikit-learn, an older internal helper.
    _as_pandas = course_certificates.to_pandas()

    # The indent matters. mo.md() runs inspect.cleandoc() on the string, which
    # strips the indent COMMON to every line, so interpolating unindented
    # multi-line text into an indented literal drops the common indent to zero,
    # nothing is stripped, and the whole cell renders as an indented code block
    # instead of prose. Match the literal's indent, then lstrip the first line
    # because the literal already supplies its leading spaces.
    _summary = textwrap.indent(
        _as_pandas["learners_certified"].describe().to_string(), "    "
    ).lstrip()

    mo.md(f"""
    Converted to pandas: `{type(_as_pandas).__name__}`,
    shape `{_as_pandas.shape}`.

    Describing `learners_certified` through pandas:

    ```
    {_summary}
    ```
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 8. Sortable, searchable tables

    `mo.ui.table` beats a bare dataframe for anything you want to hand to
    someone: it paginates, sorts, searches, and its selection is readable from
    Python.
    """)
    return


@app.cell
def _(course_certificates, mo):
    certificates_table = mo.ui.table(
        course_certificates,
        selection="multi",
        page_size=10,
        label="Courses by certificates: select rows to inspect",
    )
    certificates_table
    return (certificates_table,)


@app.cell
def _(certificates_table, mo):
    mo.stop(
        len(certificates_table.value) == 0,
        mo.md("*Select rows above to summarise them.*"),
    )
    mo.md(
        f"Selected **{len(certificates_table.value)}** courses, "
        f"**{certificates_table.value['learners_certified'].sum():,}** certified learners."
    )
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 9. Caching expensive queries

    Re-running a cell re-runs its query. `mo.cache` memoises on the arguments,
    so a query you are iterating around gets paid for once per distinct
    argument set. The cache lives in the kernel, so a restart clears it.

    Use it on a *function*, not on a cell: the point is to key on inputs.
    """)
    return


@app.cell
def _(dimensional, engine, mo, pl):
    @mo.cache
    def certificate_summary(platform_name: str):
        # No return annotation: `pl` is an untyped marimo cell parameter, so
        # `-> pl.DataFrame` is not a resolvable type to a static checker.
        """Certificates by year for one platform, as a polars DataFrame.

        Cached per platform, in the kernel, for the life of the session.
        """
        query = f"""
            SELECT
                calendar.year
                , count(*) AS certificates
                , count(DISTINCT cert.user_fk) AS learners
            FROM {dimensional}.tfact_certificate AS cert
            INNER JOIN {dimensional}.dim_date AS calendar
                ON cert.certificate_issued_date_key = calendar.date_key
            WHERE cert.platform = '{platform_name}'
              AND NOT cert.certificate_is_revoked
            GROUP BY calendar.year
            ORDER BY calendar.year DESC
        """  # platform_name comes from the same dropdown
        return pl.read_database(query, connection=engine)

    return (certificate_summary,)


@app.cell
def _(certificate_summary, mo, platform):
    mo.stop(platform.value is None, mo.md("Pick a platform above."))
    # Change the dropdown and come back: the second visit is served from cache.
    certificate_summary(platform.value)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 10. Working with personal data

    `dim_user` exists, and joining to it is sometimes the right thing. Nothing
    in this notebook does, on purpose: a getting-started file should not
    normalise `SELECT *` on a table full of names and email addresses.

    Before you write a query that touches it:

    - Aggregate if you can. `count(DISTINCT user_fk)` answers most questions
      about people without returning a person. The facts carry `user_fk`, so
      per-learner *counting* rarely needs the user dimension at all.
    - Select the columns you need, never `*`. Identifiers travel further than
      you expect once they are in a dataframe.
    - Set a floor on group sizes. A pass rate over four learners identifies
      them to anyone who knows the cohort.
    - Your home directory is a persistent volume. A CSV of learner rows written
      there is a copy that outlives the question you wrote it to answer.
    - Queries through `engine` and `warehouse.connect()` run as you: StarRocks
      logs you in with your own Keycloak identity, so your access is exactly
      what your roles grant, and its audit log records each query under your
      name. That is the reason this notebook reads data only that way.
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 11. Sharing what you made

    - **`mo.ui` inputs plus `marimo run --sandbox`** turn this file into an app
      with the code hidden. The notebook *is* the app, no port or rewrite
      involved.
    - **Export** to HTML (static, self-contained), or to `.ipynb` if a
      collaborator needs Jupyter.
    - **The file is a Python script.** It diffs and reviews like code, where
      notebook JSON is a merge conflict waiting to happen. To run it outside
      JupyterLab, use `marimo edit --sandbox demo.py`: sandbox mode builds the
      environment from the `/// script` header and adds marimo itself. Plain
      `python demo.py` ignores that header and fails on the first import,
      because this image installs no notebook-level packages.
    - After 4 hours idle your whole server is stopped. Your home directory persists;
      anything held only in memory does not.
    """)
    return


@app.cell
def _(mo):
    mo.md(r"""
    ## 12. When something goes wrong

    | Symptom | Cause |
    |---|---|
    | `WarehouseAccessError: Your JupyterHub login has expired` | The hub could not renew your token because your hub login ended. Reload the JupyterHub page, sign in again, and re-run the cell. |
    | `WarehouseAccessError: JupyterHub returned no Keycloak token for this server` | Your server started before JupyterHub could hand tokens to it. Stop it from `/hub/home`, start it again, and re-run the cell. |
    | `No database selected` or `Unknown database` | A table name without its catalog, e.g. `schema.table`. Use `{dimensional}.table`, or the full `catalog.schema.table`. |
    | `StarRocks planner use long time ... in logical phase` | StarRocks stopped planning at its time limit, which fetching a lake table's metadata can run past. Re-run the cell, or put `/*+ SET_VAR(new_planner_optimize_timeout = 10000) */` right after `SELECT` to give the planner 10 seconds. |
    | Counts look inflated | A join to an SCD2 dimension missing `AND is_current`; see section 4. |
    | Data sources panel is empty | Expand `engine`, then the lake catalog; schemas load lazily. |
    | Query never returns | No `LIMIT` on a fact table. Interrupt the kernel, add one, and `EXPLAIN` the query to see what it scans. |
    | `ModuleNotFoundError` after `pip install` | Sandbox mode. Add the package to the `/// script` header and restart the kernel. |
    """)
    return


if __name__ == "__main__":
    app.run()
