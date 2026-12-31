{#-
    `full_refresh` config for an incremental model whose stored rows can't be rebuilt from
    its sources (earlier versions, records since deleted at the source).

    False on the targets that write the canonical production warehouse, so dbt ignores
    --full-refresh there, including the one lakehouse.lib.surrogate_key_drift runs after a
    key's hash inputs change. None elsewhere, which leaves the flag in charge.

    That repair is then an ordinary incremental build, which leaves the old key in expired
    versions, in records deleted at the source, and in any column the model doesn't compare
    (platform_fk). The relationships tests on those columns fail the repair, and every
    later run that builds the re-keyed dimension, until the stored keys are rewritten by
    hand. So plan that rewrite with a change to the key inputs of dim_program or
    dim_platform.
-#}
{% macro full_refresh_unless_production() %}
    {{ return(false if target.name in ['production', 'starrocks_production_lake'] else none) }}
{% endmacro %}
