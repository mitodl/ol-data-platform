{#
    xpro_platform_code: MIT Learn's platform code for an xPRO platform name, as
    XPRO_PLATFORM_TRANSFORM in Learn's learning_resources/etl/xpro.py maps it. Learn's
    loader skips a course or program whose platform it does not map, so null means the
    resource has no record in Learn.
#}
{% macro xpro_platform_code(platform_name) -%}
    case {{ platform_name }}
        when 'Emeritus' then 'emeritus'
        when 'Global Alumni' then 'globalalumni'
        when 'Simplilearn' then 'simplilearn'
        when 'Susskind' then 'susskind'
        when 'WHU' then 'whu'
        when 'xPRO' then 'xpro'
    end
{%- endmacro %}
