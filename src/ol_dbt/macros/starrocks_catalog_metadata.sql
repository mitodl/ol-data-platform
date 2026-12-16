{#
    Overrides of dbt-starrocks' relation listing and catalog queries, for the lake
    targets, whose session catalog is a Glue-backed Iceberg catalog. The
    default_catalog targets keep upstream's relation listing; their get_catalog
    gets the same schema filter and hint, which return the same rows.

    Every information_schema read over an Iceberg catalog loads table metadata from
    Glue and S3, so these queries are slow on large schemas. On QA (2026-12-02):
    - list_relations_without_caching failed the relation cache on staging and
      intermediate with "1064 StarRocks planner use long time 3702 ms ... enlarge
      new_planner_optimize_timeout" (default 3000 ms). Its join to
      default_catalog.information_schema.materialized_views crosses catalogs, and an
      Iceberg catalog holds no materialized views, so the lake branch drops it.
    - get_catalog ran one query per schema; staging took 106 s and raw hit the
      300 s query_timeout, so catalog.json shipped without raw sources.
    The hints raise these limits for these statements only. The relation listing,
    which every dbt invocation runs at start, keeps the default query_timeout so a
    stuck listing still fails in minutes.
#}
{% macro starrocks_metadata_query_hint(query_timeout_seconds=none) -%}
  {%- set variables = {"new_planner_optimize_timeout": 60000} -%}
  {%- if query_timeout_seconds is not none -%}
    {%- do variables.update({"query_timeout": query_timeout_seconds}) -%}
  {%- endif -%}
  {{ session_variables_hint(variables) }}
{%- endmacro %}

{% macro starrocks__list_relations_without_caching(schema_relation) -%}
  {%- set catalog = starrocks__external_catalog(schema_relation.database) -%}
  {%- set session_is_lake = starrocks__external_catalog(target.catalog) is not none -%}
  {% call statement('list_relations_without_caching', fetch_result=True) %}
    {%- if catalog is not none %}
    select
      {{ starrocks_metadata_query_hint() }}
      '{{ catalog }}' as "database",
      tbl.table_name as name,
      tbl.table_schema as "schema",
      case when tbl.table_type = 'BASE TABLE' or tbl.table_type = 'TABLE' then 'table'
           when tbl.table_type = 'VIEW' then 'view'
           else 'unknown' end as table_type
    from `{{ catalog }}`.information_schema.tables tbl
    where tbl.table_schema = '{{ schema_relation.schema }}'
    {%- elif session_is_lake %}
    select
      {{ starrocks_metadata_query_hint() }}
      null as "database",
      tbl.table_name as name,
      tbl.table_schema as "schema",
      case when tbl.table_type = 'BASE TABLE' or tbl.table_type = 'TABLE' then 'table'
           when tbl.table_type = 'VIEW' then 'view'
           else 'unknown' end as table_type
    from information_schema.tables tbl
    where tbl.table_schema = '{{ schema_relation.schema }}'
    {%- else %}
    select
      null as "database",
      tbl.table_name as name,
      tbl.table_schema as "schema",
      case when tbl.table_type = 'BASE TABLE' or tbl.table_type = 'TABLE' then 'table'
           when tbl.table_type = 'VIEW' and mv.table_name is null then 'view'
           when tbl.table_type = 'VIEW' and mv.table_name is not null then 'materialized_view'
           when tbl.table_type = 'SYSTEM VIEW' then 'system_view'
           else 'unknown' end as table_type
    from information_schema.tables tbl
    left join default_catalog.information_schema.materialized_views mv
    on tbl.TABLE_SCHEMA = mv.TABLE_SCHEMA
    and tbl.TABLE_NAME = mv.TABLE_NAME
    where tbl.table_schema = '{{ schema_relation.schema }}'
    {%- endif %}
  {% endcall %}
  {{ return(load_result('list_relations_without_caching').table) }}
{%- endmacro %}

{#
    dbt calls get_catalog once per database its nodes name. The b2b_analytics
    `dimensional` sources name a lake catalog (ol_data_lake_production even on QA),
    so they form a group of their own, and on QA that catalog doesn't exist ("5078
    Unknown catalog"). The rows that group returns carry a null table_database, so they
    could never match those sources anyway; the session-catalog group already reads
    the same schema for the models. A group for a catalog other than the target's
    returns no rows instead of being queried.
#}
{% macro starrocks__get_catalog(information_schema, schemas) -%}
  {%- set other_catalog = starrocks__external_catalog(information_schema.database) is not none
      and information_schema.database != target.catalog -%}
  {%- set schema_filter -%}
    {%- if other_catalog -%}
      1 = 0
    {%- else -%}
      {%- for schema in schemas -%}
        table_schema = '{{ schema }}'{%- if not loop.last %} or {% endif -%}
      {%- endfor -%}
    {%- endif -%}
  {%- endset -%}
  {%- if other_catalog -%}
    {%- set information_schema = "information_schema" -%}
  {%- endif -%}
  {%- call statement('catalog', fetch_result=True) -%}
    with tables as (
      select
          null as "table_database",
          table_schema,
          table_name,
          case when table_type = 'BASE TABLE' or table_type = 'TABLE' then 'table'
               when table_type = 'VIEW' then 'view'
               else table_type
          end as table_type,
          null as table_owner
      from {{ information_schema }}.tables
      where {{ schema_filter }}
    ),
    columns as (
      select
          null as "table_database",
          table_schema as "table_schema",
          table_name as "table_name",
          null as "table_comment",
          column_name as "column_name",
          ordinal_position as "column_index",
          data_type as "column_type",
          null as "column_comment"
      from {{ information_schema }}.columns
      where {{ schema_filter }}
    )
    select
        {{ starrocks_metadata_query_hint(query_timeout_seconds=3600) }}
        columns.table_database,
        columns.table_schema,
        columns.table_name,
        tables.table_type,
        columns.table_comment,
        tables.table_owner,
        columns.column_name,
        columns.column_index,
        columns.column_type,
        columns.column_comment
    from tables
    join columns on tables.table_schema = columns.table_schema and tables.table_name = columns.table_name
    where tables.table_schema not in ('information_schema', '__statistics__')
    order by column_index
  {%- endcall -%}

  {{ return(load_result('catalog').table) }}
{%- endmacro %}
