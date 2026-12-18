{#- MITx Online keys xPRO content under the PRO org. No + after xPRO, so orgs such as
    xPRO-SL map too. -#}
{% macro xpro_to_mitxonline_readable_id(readable_id) -%}
    replace({{ readable_id }}, 'v1:xPRO', 'v1:PRO')
{%- endmacro %}
