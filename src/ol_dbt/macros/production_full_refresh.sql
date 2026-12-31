{#-
    `full_refresh` config for an incremental model whose stored rows can't be rebuilt from
    its sources (earlier versions, records since deleted at the source).

    False on the targets that write the canonical production warehouse, so dbt ignores
    --full-refresh there, including the one lakehouse.lib.surrogate_key_drift runs after a
    key's hash inputs change. None elsewhere, which leaves the flag in charge.

    That repair is then an ordinary incremental build. It fixes a foreign key the model
    compares for changes (dim_product.program_fk, by opening a new version). It does not
    fix platform_fk in dim_product and dim_course_run, which isn't compared: after a change
    to dim_platform's key inputs, UPDATE it in place.
-#}
{% macro full_refresh_unless_production() %}
    {{ return(false if target.name in ['production', 'starrocks_production_lake'] else none) }}
{% endmacro %}
