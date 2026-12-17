{#- MITx Online keys all xPRO content under the PRO org (courses.constants.XPRO_COURSEWARE_ID_PREFIX)
    and tells xPRO runs apart by that prefix, so xPRO and every xPRO-* org become PRO.
    xPRO-PCCYx is skipped: its suffix is the course code, not part of the org. -#}
{% macro xpro_to_mitxonline_readable_id(readable_id) -%}
    case
        when {{ readable_id }} like '%v1:xPRO-PCCYx+%' then {{ readable_id }}
        else regexp_replace({{ readable_id }}, 'v1:(xPRO(-[^+]+)?|MITxPRO)[+]', 'v1:PRO+')
    end
{%- endmacro %}
