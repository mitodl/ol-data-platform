{#- MITx Online keys xPRO content under the PRO org (courses.constants.XPRO_COURSEWARE_ID_PREFIX)
    and tells xPRO runs apart by that prefix. Only the xPRO org maps, not xPRO-SL. -#}
{% macro xpro_to_mitxonline_readable_id(readable_id) -%}
    replace({{ readable_id }}, 'v1:xPRO+', 'v1:PRO+')
{%- endmacro %}
