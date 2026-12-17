{#- MITx Online keys all xPRO content under the PRO org (courses.constants.XPRO_COURSEWARE_ID_PREFIX)
    and tells xPRO runs apart by that prefix. List the orgs, not xPRO-*: in xPRO-PCCYx+24-08-1
    the suffix is the course code. -#}
{% macro xpro_to_mitxonline_readable_id(readable_id) -%}
    regexp_replace({{ readable_id }}, 'v1:(xPRO|xPRO-SL|xPRO-ADGM|xPRO-WHU|MITxPRO)[+]', 'v1:PRO+')
{%- endmacro %}
