# dbt Cross-Database Dialect Compatibility

This document describes SQL dialect differences between the engines the dbt project
runs on, and how models stay portable across them.

## Overview

The ol-data-platform dbt project runs on three engines:
- Trino (Starburst Galaxy) builds the production warehouse today, and stays the
  production engine until the M3 cutover.
- StarRocks (self-hosted) already serves Superset, ol-analytics-api, MIT Learn's
  warehouse pull and the `b2b_analytics` materialized views, and will replace Trino
  as the only query engine. See [STARROCKS_MIGRATION.md](STARROCKS_MIGRATION.md) and
  [ol-infrastructure ADR 0012](https://github.com/mitodl/ol-infrastructure/blob/main/docs/adr/0012-trino-to-starrocks-cutover.md).
- DuckDB, for local development without cloud costs.

Until the cutover a model has to build on Trino, and should build on StarRocks and
DuckDB.

## The rule: dispatch engine-specific SQL through a macro

A model must not call a function whose name or behavior differs between engines.
Each such function has a macro under `src/ol_dbt/macros/` (most are in
`cross_db_functions.sql`) that calls `adapter.dispatch('<name>', 'open_learning')`
and carries a `starrocks__` and usually a `duckdb__` implementation. In most of them
the Trino body is `default__`. A few (e.g. `json_query_string`, `date_parse`,
`date_diff`) define `trino__` and have `default__` fall back to it.

Model and snapshot SQL in `models/` and `snapshots/` has no direct calls left to
`json_query`, `from_iso8601_timestamp`, `array_join`, `regexp_like`, `element_at` or
`cardinality`, and no `is distinct from` (StarRocks has no such syntax; use
`is_distinct_from(left, right)`, which renders `not (left <=> right)` there). Every use
goes through a macro. DuckDB, which PR CI compiles and unit tests on, accepts
`is [not] distinct from`, so the `distinct_from` check of `ol-dbt validate` (run in dbt
PR CI) fails on it instead.

`trim(both '"' from col)` does not parse on StarRocks; use `{{ trim_characters('col', "'\"'") }}`.

## Reserved words as column names

StarRocks reserves words Trino accepts as bare identifiers, e.g. `key` and `text`
(`1064 Unexpected input 'key'`, even after a table alias as in `t.text`). Quote them
with `{{ adapter.quote('key') }}`, which renders `"key"` on Trino and DuckDB and
`` `key` `` on StarRocks. For a table or CTE alias, pick a name that isn't reserved
(`files` and `row_number` are). A YAML column with one of these names and data tests
sets `quote: true`, since generic tests render the column name bare.

The `starrocks_reserved_words` check of `ol-dbt validate` (run in dbt PR CI) fails on a
reserved word after a qualifier (`t.key`), as an alias with or without `as`
(`as text`, `select a key from t`), as a column where an expression starts
(`select key`, `, text`, `by key`), or as a CTE or table name (`with files as`,
`join files`), and on such a YAML column without `quote: true`. Its list is every
keyword StarRocks' grammar leaves out of `nonReserved` (StarRocks 4.1.8,
`ol_dbt_cli/lib/reserved_words.py`). It reads source files, so it misses a column
passed to a macro or a YAML test argument as a one-word string, e.g.
`generate_surrogate_key(['key'])` or `field: key`. Double quotes are not a fix on
StarRocks: it reads `"key"` as a string literal, which works only as an alias
(`as "key"`).

## A literal union's first branch sets nullability

StarRocks types a `union all` column NOT NULL when its first branch selects a non-null
literal, so `create table ... as` fails with `NULL value in non-nullable column` on a
later branch's NULL. A cast keeps it NOT NULL and so does a `values` list; wrap the
first branch's literal in `nullif('x', '')`, as `dim_payment_method` does.

## Ascending sort keys say `nulls last`

An ascending ORDER BY puts NULLs last on Trino and DuckDB and first on StarRocks, so
`row_number() over (order by created_on)` picks a NULL `created_on` as row 1 on
StarRocks and `array_agg(x order by x)` starts with its NULLs. Descending keys put
NULLs last on all three. StarRocks' `SORT_NULLS_LAST` sql_mode is not used, because it
makes NULLs sort first on a descending key.

Every ascending key in a window's ORDER BY or an ordered aggregate (`array_agg`,
`group_concat`, the `order_by` argument of `array_agg_filter`) therefore ends in
`nulls last`, whether or not the column can be NULL:

```sql
row_number() over (partition by user_id order by created_on nulls last, id nulls last)
array_agg(tag order by tag nulls last)
{{ array_agg_filter('label', "kind = 'skill'", order_by='label nulls last') }}
```

A query's own ORDER BY (top-level or in a subquery) only orders output rows, unless a
LIMIT follows it, and then its ascending keys need `nulls last` too. `ol-dbt validate`
(the `null_ordering` check, run in dbt PR CI) fails on an ascending key with no NULLS
clause in any of these places.

## `bool_or` over all-NULL input

`bool_or` returns NULL over a group whose inputs are all NULL on Trino and DuckDB, and
false on StarRocks. Where a NULL result is read as anything other than false (compared
with `is_distinct_from`, coalesced, or written to a column), aggregate with `max`, which
is NULL over all-NULL input on all three and otherwise matches `bool_or` (true sorts
after false). `tfact_enrollment` compares its stored booleans this way. Inside a
`case when` or a `where`, NULL and false behave the same, so `bool_or` is safe there.

## StarRocks session variables for one model

A model that needs StarRocks settings for its own query (e.g. a lower `pipeline_dop`)
puts `{{ session_variables_hint({'pipeline_dop': 2}) }}` on its own line right after its
outermost `select` (on the same line as a column, `ol-dbt validate` reads the call as
that column's alias). On StarRocks that renders a `/*+ SET_VAR(...) */` hint, which also
applies to the CTAS or INSERT that the materialization wraps around the query; on Trino
and DuckDB it renders nothing. Prefer it to a `set` pre-hook, which applies to every
statement of the model (dbt closes the connection after each node).
`tfact_problem_events` uses it because its incremental's memory grows with the dop, and
at the default dop it exceeded a 6 GiB query limit while reading Iceberg pages.

## StarRocks statements run under a one hour timeout

The `starrocks_statement_timeout_seconds` var (3600) limits each statement of a model,
snapshot, seed or data test on a StarRocks target. Raise it with `--vars` for a run that
needs longer.

A model's CTAS, INSERT and DELETE are held to `insert_timeout`, 4 hours by default. The
project's pre-hook, `starrocks_statement_timeout`, sets it to the var, so a statement
that hangs fails after an hour. On 2026-12-30 `tfact_certificate`, which builds in under a minute,
hung for the whole 4 hours. A `--full-refresh` run keeps the 4 hours, because it rebuilds
whole tables.

A test is a SELECT and doesn't run hooks, so StarRocks holds it to `query_timeout`, 300 s
by default in 4.1. `starrocks__get_test_sql` (`macros/starrocks_test_sql.sql`) is dbt's
test wrapper with a `query_timeout` hint set to the same var on its outer `select`. The
tracking-log compound-uniqueness tests ran past 300 s in the first production parallel
build. Unit tests don't go through the wrapper.

## Values that have to match Trino's text

During the cutover an incremental model's stored rows come from Trino and its new rows
from StarRocks, so a surrogate key or a stored JSON string has to be the same text on
both, or delete+insert stops replacing rows and a `group by` splits one value in two.

- A timestamp with time zone in `dbt_utils.generate_surrogate_key` goes through
  `surrogate_key_timestamptz(timestamp, iso8601_string)`. Trino casts it to
  `2026-11-19 00:08:16.156297000 UTC` (or `-04:00`, the zone the source string gave), and
  StarRocks' datetime casts to `2026-11-19 00:08:16.156297`, so `tfact_problem_events`
  gave the same event a different `event_id` on each engine.
- A JSON object read from a top-level key goes through `json_query_object(column, key)`,
  not `json_query_string`. Trino returns the object compact, in the source's key order;
  StarRocks' `get_json_string` sorts the keys and adds spaces. On StarRocks the macro
  takes the source text and compacts it. When that text has a `\u` or `\/` escape (Trino
  decodes them), is nested more than two levels or is an array, it falls back to the
  parsed value, which can still differ from Trino in key order. Measured 2026-11-20
  against Trino-built rows, that was 0.055% of a week's tracking-log `answers`, and 0.08%
  of `answers` and 0.055% of `correct_map` for a week of MITx Online studentmodule rows.

## Overriding a package macro on one engine

A package macro that dispatches (e.g. `dbt_utils.test_equal_rowcount`) can be replaced
on one engine by defining `<engine>__<macro name>` under `src/ol_dbt/macros/`.
`dbt_project.yml` sets a dispatch search order only for `dbt_date`, and with no search
order dbt looks in this project before the package, so the override applies on that
engine and the others keep the package's version. `macros/equal_rowcount.sql` does this
for Trino, which cannot group by a select alias the way dbt_utils' version does. Copy
the package macro's signature, and check it again when `packages.yml` moves the package
to a new version.

## Examples

These were the first macros written, and each is applied across the models:

1. **`json_query_string(column, path)`** - Extract JSON string values
   - Trino: `json_query(col, 'lax $.path' omit quotes)`
   - DuckDB: `json_extract_string(col, '$.path')`, NULL for malformed JSON
   - StarRocks: `get_json_string(col, '$.path')`

2. **`from_iso8601_timestamp(timestamp_str)`** - Parse ISO8601 timestamps
   - Trino: `from_iso8601_timestamp(str)`, appending `Z` to zone-less strings so
     they parse as UTC
   - DuckDB: `cast(str as timestamp)`
   - StarRocks: strip any zone suffix and the `T`, `cast(str as datetime)`, then
     `convert_tz` from the string's `+HH:MM`/`+HHMM` offset to UTC. StarRocks has no
     zoned type, so the result is a datetime holding UTC.
   - The day an event happened goes through `iso8601_local_date(str)`, not
     `date(from_iso8601_timestamp(str))`: Trino's `date()` gives the day in the string's
     own offset, and on StarRocks the UTC datetime would move an evening `-04:00` event
     to the next day. StarRocks takes the first 10 characters.
   - `format_timestamp_as_iso8601` writes UTC with a `Z` on StarRocks, where Trino's
     `to_iso8601` keeps the source offset, so the staged text of a non-UTC input differs
     between the engines. The four tracking-log staging tables in production had no
     non-UTC offsets on 2026-11-30.
   - `cast_timestamp_to_iso8601` writes the same text on Trino and StarRocks:
     milliseconds, with no zone for a timestamp, a date or a space-separated string
     (whose offset is dropped), and with the string's own offset or `Z` for a
     `T`-separated string. `typeof()` picks the string or datetime branch when the
     query is planned. DuckDB writes microseconds and a `Z`, which is what the unit
     tests expect. The match holds for `YYYY-MM-DD` dates and offsets from `-12:00` to
     `+14:00` written `+HH:MM` or `+HHMM`, except in the last half millisecond of year
     9999, which Trino rounds up to year 10000. Other strings (an offset of `+05`, a
     comma fraction, `2024/01/15`) can give different text, or fail on one engine and
     not the other.

3. **`array_join(array, delimiter)`** - Join array elements
   - Trino: `array_join(arr, delim)` (native)
   - DuckDB: `array_to_string(arr, delim)`
   - StarRocks: `array_join(arr, delim)`

4. **`regexp_like(string, pattern)`** - Regex matching
   - Trino: `regexp_like(str, pattern)` (native)
   - DuckDB: `regexp_matches(str, pattern)`
   - StarRocks: `str regexp pattern`

5. **`element_at_array(array, index)`** - Array element access
   - Trino: `element_at(arr, idx)` with 1-based indexing
   - DuckDB: `(arr)[idx]` with 1-based indexing
   - StarRocks: `arr[idx]` with 1-based indexing

6. **`array_length(array)`** - Number of elements in an array
   - Trino: `cardinality(arr)` (native)
   - DuckDB: `len(arr)` (DuckDB's `cardinality()` only accepts maps)
   - StarRocks: `array_length(arr)` (`cardinality()` only exists from v3)

`regexp_replace_all` refuses a pattern with a lazy repeat (`.*?`) at compile time.
StarRocks' `regexp_replace` always takes the longest match, so it reads `.*?` as `.*`
and drops everything up to the last end, while Trino and DuckDB stop at the first. A
query on a single literal honors the lazy repeat, so test a pattern over a table's
rows. Cut a span of HTML with `html_spans_removed`, or `html_span_set_removed` for
several kinds at once. Elsewhere use a negated class that cannot match past the end.
`regexp_extract` and `regexp_extract_all` honor lazy repeats on all three engines.

Many more exist (JSON extraction and construction, date formatting and parsing,
regex replace and split, unnesting, `try_cast`, hashing). Search `macros/` before
writing a new one.

These replace the bare aggregate, array and string calls:

7. **`arbitrary(expr)`** - Any non-null value in the group
   - Trino: `arbitrary(x)` (native)
   - DuckDB: `any_value(x)` (DuckDB's `arbitrary()` is `first()` and can return NULL)
   - StarRocks: `any_value(x)` (no `arbitrary()`)

8. **`approx_percentile(expr, percentage)`** - Approximate percentile
   - Trino: `approx_percentile(x, p)`, a value of `x`'s type
   - DuckDB: the element after the first `floor(n * p)` of the sorted values, exact
   - StarRocks: `percentile_disc_lc(x, p)`, exact, a value of `x`'s type. Trino's is an estimate,
     so large groups can still differ

9. **`split_part_or_null(string, delimiter, index)`** - One field of a split string
   - Trino: `split_part(s, d, i)`, NULL past the last field
   - DuckDB, StarRocks: count the fields first. StarRocks' `split_part()` returns `''` past
     the last field and for a NULL string; DuckDB's returns `''` past the last field

10. **`array_sort(array)`** - Ascending sort with NULL elements last
    - Trino: `array_sort(arr)` (native)
    - StarRocks: sorts the non-null elements and appends the NULLs (its `array_sort()` puts
      NULLs first)

11. **`array_agg_filter(expr, condition, order_by, distinct)`** - `array_agg(...) filter (where ...)`
    - Trino, DuckDB: the `FILTER` clause (native)
    - StarRocks: aggregates `(condition, expr)` pairs and keeps the pairs whose condition is
      true. Its own `FILTER` rewrite (`array_agg_if`) puts a NULL in the array for every row
      that fails the condition, and fails to analyze with an `ORDER BY`

12. **`try_cast(expr, type)`**, **`date_diff(unit, date1, date2)`**, **`dbt.dateadd`** - existing
    macros, now used for every bare `try_cast`, `date_diff` and `date_add` in the models.
    StarRocks' `date_diff()` is `date1 - date2`, the reverse of Trino's.

13. **`char_length(string)`** - Number of characters in a string
    - Trino, DuckDB: `length(str)` (native, counts characters)
    - StarRocks: `char_length(str)`. Its `length()` counts UTF-8 bytes while `substr()` counts
      characters, so `substr(s, length(prefix) + 2)` cuts non-ASCII text in the wrong place

## Known gaps

- SQL in YAML is not dispatched. `loaded_at_field` and test `field:` expressions
  are plain SQL strings, and some still use Trino's `from_iso8601_timestamp` directly
  (e.g. `_stg_mitxonline__models.yml`, `_stg_mitxpro__models.yml`,
  `_edxorg__discovery__sources.yml`).
- JSON paths with quoted keys: paths such as `$.image_metadata."image-alt"` need
  the inner quotes escaped: `'$.image_metadata.\"image-alt\"'`, as in
  `int__ocw__resources.sql` and `int__ocw__live_courses.sql`.
- Some StarRocks gaps are not dialect. Views cannot be created in a Glue-type
  Iceberg catalog, dbt-starrocks has no `merge` or `delete+insert`, and dbt cannot
  create a schema in the catalog without a local override. ADR 0012 lists each with
  the task that tracks it.

## Recommended Local Development Workflow

### Option 1: Selective Local Development (Recommended)

Build only the models you're actively working on locally, fallback to Glue for everything else:

```bash
# Register all production Glue tables as views
ol-dbt local register

# Build only your target model and immediate dependencies
dbt run --target dev_local --select +your_model_name

# The smart ref() macro automatically uses Glue views for unavailable upstream models
```

**Benefits**:
- Fast iteration on your specific changes
- No need to build entire DAG locally
- Minimal memory usage
- Works around dialect incompatibilities

### Option 2: Layer-by-Layer Build

Build compatible layers incrementally:

```bash
# 1. Staging models (mostly 1:1 transformations, usually compatible)
dbt run --target dev_local --select staging.*

# 2. Intermediate models (may have dialect issues)
dbt run --target dev_local --select intermediate.* --exclude config.materialized:incremental

# 3. Marts (depends on intermediate success)
dbt run --target dev_local --select marts.*
```

**Known issues with this approach**:
- Memory errors on large models (even with 24GB limit)
- Models whose DuckDB macro implementation is missing or diverges will fail

### Option 3: Hybrid Approach (Best for Most Cases)

Use production for heavy/complex models, local for rapid iteration:

```bash
# Test your specific changes locally
dbt run --target dev_local --select your_model

# Validate against production data periodically (Trino)
dbt run --target dev_production --select your_model --vars '{schema_suffix: your_username}'
```

### Checking a model on StarRocks

The local-dev StarRocks cluster from ol-infrastructure builds the layered warehouse
into its own Iceberg catalog:

```bash
ol-dbt starrocks build --env dev --select +your_model_name
```

See [LOCAL_LAKE.md](LOCAL_LAKE.md) for setting up that cluster and loading its raw
tables.

## Memory Management

DuckDB memory is configurable via `DBT_DUCKDB_MEMORY_LIMIT` environment variable:

```bash
# Set based on your system RAM (recommend 75% of available)
export DBT_DUCKDB_MEMORY_LIMIT=24GB  # For 32GB system
export DBT_DUCKDB_MEMORY_LIMIT=48GB  # For 64GB system
```

**Known memory-intensive models**:
- `int__mitxonline__course_structure` - Large JSON parsing and unnesting
- Models with many aggregations or window functions
- Models processing tracking logs (millions of rows)

## Contributing

When adding new SQL transformations:

1. **Use macros** - Prefer `{{ json_query_string() }}` over raw `json_query()`, and
   add a dispatched macro for any engine-specific function that lacks one
2. **Check compatibility** - Build on DuckDB and StarRocks locally; the production
   build still runs on Trino
3. **Document** - Note if a model requires specific database features
4. **Scope engine-only models** - A model that only makes sense on StarRocks gets
   `+enabled: "{{ target.type == 'starrocks' }}"` and `+tags: ["starrocks"]`, as the
   `b2b_analytics` directory does in `dbt_project.yml`

## See Also

- [Trino to StarRocks migration for dbt authors](STARROCKS_MIGRATION.md)
- [Local Development Guide](LOCAL_DEVELOPMENT.md)
- [dbt Macros](../src/ol_dbt/macros/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [Trino Documentation](https://trino.io/docs/current/)
- [StarRocks Documentation](https://docs.starrocks.io/)
