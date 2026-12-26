{#
    dbt_expectations' test of the same name, for keys of long strings on tables of a
    billion rows. StarRocks groups on a 128-bit hash of the key and not on its columns.
    The group-by keeps every distinct key in memory, and on the tracking-log
    user_activity tables, whose keys hold event JSON, two or three of these tests running
    together filled the batch resource group's memory in most production parallel builds
    of December 2026.

    A failing row on StarRocks shows the hash and the count, not the key. Two different
    keys with one hash would fail the test, never pass it.

    xx_hash3_128 hashes its arguments joined end to end, so each value is preceded by its
    length (n for a null): ('ab', 'c'), ('a', 'bc') and ('abc', null) hash differently.
#}
{% test expect_compound_columns_to_be_unique(model, column_list, quote_columns=False, ignore_row_if="all_values_are_missing", row_condition=None) %}
    {%- if target.type != 'starrocks' -%}
        {{ dbt_expectations.test_expect_compound_columns_to_be_unique(
            model, column_list, quote_columns, ignore_row_if, row_condition
        ) }}
    {%- else -%}
        {%- set columns = [] -%}
        {%- for column in column_list -%}
            {%- do columns.append(adapter.quote(column) if quote_columns else column) -%}
        {%- endfor -%}
        select
            key_hash
            , count(*) as n_records
        from (
            select
                xx_hash3_128(
                    {%- for column in columns %}
                    {% if not loop.first %}, {% endif -%}
                    if({{ column }} is null, 'n', cast(length(cast({{ column }} as varchar)) as varchar))
                    , ':', ifnull(cast({{ column }} as varchar), '')
                    {%- endfor %}
                ) as key_hash
            from {{ model }}
            where
                {% if row_condition %}{{ row_condition }} and {% endif -%}
                {{ dbt_expectations.ignore_row_if_expression(ignore_row_if, columns) }}
        ) as hashed_keys
        group by key_hash
        having count(*) > 1
    {%- endif -%}
{% endtest %}
