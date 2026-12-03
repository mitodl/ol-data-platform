{#- The start time of the newest podcast load, over both raw tables, so the
    integrations__learn__podcast* views age a channel and its episodes out
    from the same instant even when one table was loaded alone. -#}
{% macro podcast_newest_load() -%}
    {#- greatest() is null on Trino and StarRocks if either side is. -#}
    {%- set channels_newest -%}
        (
            select max({{ dlt_load_id_timestamp('podcast_dlt_load_id') }})
            from {{ ref('stg__podcast__rss__channels') }}
        )
    {%- endset -%}
    {%- set episodes_newest -%}
        (
            select max({{ dlt_load_id_timestamp('episode_dlt_load_id') }})
            from {{ ref('stg__podcast__rss__episodes') }}
        )
    {%- endset -%}
    greatest(
        coalesce({{ channels_newest }}, {{ episodes_newest }})
        , coalesce({{ episodes_newest }}, {{ channels_newest }})
    )
{%- endmacro %}
