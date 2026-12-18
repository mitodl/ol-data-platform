{% macro stored_dlt_load_id(stored_column) %}
    {#-
        The newest dlt load id an incremental model has already stored in
        `stored_column`, or none when the model should read all of its raw table:
        not an incremental run, a table built before the column existed, or an
        empty table.

        A model whose batch rows can lose to stored ones should store the newest
        load id its build read on every row it writes, not each row's own: a load
        whose rows all lose would otherwise never move the watermark, and every
        later build would read it again.

        A model built as a plain table before it turned incremental lacks the
        column, so its first incremental run reads everything and delete+insert
        replaces every key, which is what a --full-refresh would build.
    -#}
    {%- if not stored_column_exists(stored_column) -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- do return(run_query('select max(' ~ stored_column ~ ') from ' ~ this).columns[0].values()[0]) -%}
{% endmacro %}


{% macro stored_column_exists(stored_column) %}
    {#-
        Whether an incremental run's stored table already has `stored_column`.
        The temp table is built from the model SQL before on_schema_change adds a
        new column, so a model that reads a column it just added from {{ this }}
        checks here first. Unit tests override this macro, because `this` is
        not a relation there.
    -#}
    {%- do return(
        is_incremental()
        and stored_column in (adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list)
    ) -%}
{% endmacro %}


{% macro dlt_load_id_window(stored_load_id, load_column='_dlt_load_id', raw_relation=none) %}
    {#-
        The raw rows an incremental build reads, as a predicate on the dlt load id:
        loads at or after `stored_load_id` less the 3-hour lookback in
        dlt_load_id_floor, and, when the `raw_load_id_before` var is set, loads
        before it. `true` when neither applies.

        The lookback re-reads the newest stored load on every build, which for
        an export loaded in many short loads is the whole export (studentmodule:
        104 loads, 405M raw rows and 81M keys, every day for a weekly export). Given `raw_relation`, a build whose
        raw table has committed nothing since the last build started reads only
        loads after `stored_load_id` instead, which is none of them (see
        raw_unchanged_since_last_build).

        On StarRocks, probe that bound and emit a literal false when it matches
        no rows. An empty Iceberg scan alone does not stop the stored-row merge
        from scanning and spilling the target. A literal false lets the planner
        remove that join. A raw commit after the probe waits for the next build.

        Both bounds are literals, so Iceberg can skip every raw file outside them.

        The vars are for a first build too large for one query, e.g. on StarRocks,
        where a full rebuild of a multi-billion-row raw table spills to S3 and runs
        past insert_timeout. Build the loads before a bound, then each later range
        until the last run drops the vars:

            --vars '{raw_load_id_before: "1793120000"}'
            --vars '{raw_load_id_from: "1793120000", raw_load_id_before: "1793121000"}'

        `raw_load_id_from` replaces the stored-load-id bound. A backfill loads a
        file every minute or so, so the 3-hour lookback would re-read hundreds of
        millions of rows on every chunk. It has no lookback, so chunk only over
        loads that have finished: one still committing below a chunk's start is
        never read.
    -#}
    {%- set conditions = [] -%}
    {%- set after = var('raw_load_id_from', none) -%}
    {%- set before = var('raw_load_id_before', none) -%}
    {%- for name, value in [('raw_load_id_from', after), ('raw_load_id_before', before)] -%}
        {%- if value is not none and not modules.re.fullmatch('[0-9]{10}(\\.[0-9]+)?', value | string) -%}
            {{ exceptions.raise_compiler_error(
                name ~ " must be a dlt load id (a unix timestamp such as 1790500000), got: " ~ value
            ) }}
        {%- endif -%}
    {%- endfor -%}
    {%- if execute and after is not none and stored_load_id is none -%}
        {#- With no stored load id (a first build, a --full-refresh, an empty table
            or one built before the column existed), a build from `after` leaves
            every earlier load out and skips the merge with stored rows, and later
            builds start after it, so nothing would read those loads again. -#}
        {{ exceptions.raise_compiler_error(
            "raw_load_id_from requires an existing table with a stored load id. "
            ~ "Build the first chunk with raw_load_id_before alone."
        ) }}
    {%- endif -%}
    {%- if after is not none and before is not none and (after | float) >= (before | float) -%}
        {{ exceptions.raise_compiler_error(
            "raw_load_id_from (" ~ after ~ ") must be below raw_load_id_before (" ~ before ~ ")."
        ) }}
    {%- endif -%}
    {%- if after is not none -%}
        {%- do conditions.append(load_column ~ " >= '" ~ after ~ "'") -%}
    {%- elif stored_load_id is not none and before is none
        and raw_relation is not none and raw_unchanged_since_last_build(raw_relation) -%}
        {%- set unread_loads = load_column ~ " > '" ~ stored_load_id ~ "'" -%}
        {#- A unit test's raw relation is a fixture CTE that run_query can't see. -#}
        {%- if target.type == 'starrocks' and execute and model.resource_type != 'unit_test' -%}
            {%- set unread_rows = run_query('select 1 from ' ~ raw_relation ~ ' where ' ~ unread_loads ~ ' limit 1') -%}
            {%- if unread_rows.rows | length == 0 -%}
                {%- set unread_loads = 'false' -%}
            {%- endif -%}
        {%- endif -%}
        {%- do conditions.append(unread_loads) -%}
    {%- elif stored_load_id is not none -%}
        {%- do conditions.append(load_column ~ " >= '" ~ dlt_load_id_floor(stored_load_id) ~ "'") -%}
    {%- endif -%}
    {%- if before is not none -%}
        {%- do conditions.append(load_column ~ " < '" ~ before ~ "'") -%}
    {%- endif -%}
    {{- conditions | join(' and ') if conditions else 'true' -}}
{% endmacro %}


{% macro raw_unchanged_since_last_build(raw_relation, clock_skew_seconds=600) %}
    {#-
        Whether an incremental build of an insert_then_delete model can skip the
        dlt load-id lookback: `raw_relation` has committed no data since the last
        build started, and that build finished.

        - The last build's start is the newest stored `build_version_column`
          (dbt's run_started_at). Every raw commit before it was visible to that
          build, which read every load from its own floor up (or, if it skipped
          the lookback itself, every load the build before it had not), so a
          load the lookback guards against (one committed after a newer load
          was read) has to be a commit after it. `clock_skew_seconds` widens
          that, for the committer's clock against the dbt host's.
        - Only raw commits that add rows count: Iceberg compaction commits
          `replace` snapshots, and a commit that only deletes or changes the
          schema adds no load to read.
        - A build that failed between its INSERT and DELETE leaves an `append`
          as the model's newest snapshot (compaction aside) and a key twice. Its
          rerun has to read the batch again so the DELETE removes the older
          rows, so the lookback stays. So it does when the model's snapshot
          history holds nothing but `replace` (expired), and when a build's
          DELETE matched no rows and committed nothing; those only cost a
          re-read.
        - A chunked rebuild (raw_load_id_from / raw_load_id_before) has to cover
          only loads that had finished when it started, as dlt_load_id_window
          says: the build after the last chunk skips the lookback when nothing
          has committed since that chunk started, so it would not pick up a
          load that committed late inside an earlier chunk's range.

        Reads the Iceberg `$snapshots` metadata table of both relations. False
        on an engine without one (DuckDB), on a first or --full-refresh build,
        and on a table without the build version column: those keep the lookback.
    -#}
    {%- do return(
        adapter.dispatch('raw_unchanged_since_last_build', 'open_learning')(raw_relation, clock_skew_seconds)
    ) -%}
{% endmacro %}


{% macro default__raw_unchanged_since_last_build(raw_relation, clock_skew_seconds) %}
    {%- do return(false) -%}
{% endmacro %}


{% macro trino__raw_unchanged_since_last_build(raw_relation, clock_skew_seconds) %}
    {%- do return(iceberg_raw_unchanged_since_last_build(raw_relation, clock_skew_seconds, 'to_unixtime')) -%}
{% endmacro %}


{% macro starrocks__raw_unchanged_since_last_build(raw_relation, clock_skew_seconds) %}
    {#- StarRocks renders committed_at in the session time zone, and
        unix_timestamp() reads it back in the same one. -#}
    {%- do return(iceberg_raw_unchanged_since_last_build(raw_relation, clock_skew_seconds, 'unix_timestamp')) -%}
{% endmacro %}


{% macro iceberg_raw_unchanged_since_last_build(raw_relation, clock_skew_seconds, epoch_function) %}
    {%- set version_column = config.get('build_version_column') -%}
    {%- if not execute or version_column is none or not stored_column_exists(version_column) -%}
        {%- do return(false) -%}
    {%- endif -%}
    {%- set last_build = run_query('select max(' ~ version_column ~ ') from ' ~ this).columns[0].values()[0] -%}
    {%- if last_build is none -%}
        {%- do return(false) -%}
    {%- endif -%}
    {%- set last_write = run_query(
        "select operation, element_at(summary, 'added-records') from " ~ iceberg_snapshots_relation(this)
        ~ " where operation <> 'replace' order by committed_at desc limit 1"
    ).rows -%}
    {%- if last_write | length == 0
        or (last_write[0][0] == 'append' and (last_write[0][1] or '0') | string != '0') -%}
        {%- do return(false) -%}
    {%- endif -%}
    {%- set last_build_start = modules.datetime.datetime.strptime(last_build, '%Y-%m-%dT%H:%M:%S.%fZ')
        .replace(tzinfo=modules.pytz.utc).timestamp() -%}
    {%- set raw_commits = run_query(
        'select count(*) from ' ~ iceberg_snapshots_relation(raw_relation)
        ~ " where operation <> 'replace' and coalesce(element_at(summary, 'added-records'), '0') <> '0'"
        ~ ' and ' ~ epoch_function ~ '(committed_at) > '
        ~ (last_build_start - clock_skew_seconds) | int
    ).columns[0].values()[0] -%}
    {{ log(
        this ~ ': last build ' ~ last_build ~ ', raw commits since: ' ~ raw_commits
        ~ (', skipping the load-id lookback' if raw_commits == 0 else ''),
        info=true
    ) }}
    {%- do return(raw_commits == 0) -%}
{% endmacro %}


{% macro iceberg_snapshots_relation(relation) %}
    {%- do return(relation.incorporate(path={'identifier': relation.identifier ~ '$snapshots'})) -%}
{% endmacro %}
