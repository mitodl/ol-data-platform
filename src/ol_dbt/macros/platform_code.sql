{#
    The platform code (the platforms seed's id, e.g. mitxonline) of a platform name as the
    combined models write it (var("mitxonline") and the like). Null for a name with no
    code, e.g. an xPRO partner platform other than Emeritus and Global Alumni.
#}
{% macro platform_code(platform) -%}
    case {{ platform }}
        {%- for code in ['mitxonline', 'edxorg', 'mitxpro', 'residential', 'emeritus', 'global_alumni', 'bootcamps'] %}
        when '{{ var(code) }}' then '{{ code }}'
        {%- endfor %}
    end
{%- endmacro %}
