{#
  The display name of a platform code as the fact tables store it (e.g. 'mitxonline'
  -> 'MITx Online'), so reporting models show the same names as the marts.

  :param platform_column: SQL expression holding the platform code.
  :returns: A SQL CASE expression; an unknown code passes through unchanged.
#}
{% macro platform_display_name(platform_column) %}
    case {{ platform_column }}
        when 'bootcamps' then '{{ var("bootcamps") }}'
        when 'edxorg' then '{{ var("edxorg") }}'
        when 'emeritus' then '{{ var("emeritus") }}'
        when 'global_alumni' then '{{ var("global_alumni") }}'
        when 'mitxonline' then '{{ var("mitxonline") }}'
        when 'mitxpro' then '{{ var("mitxpro") }}'
        when 'residential' then '{{ var("residential") }}'
        else {{ platform_column }}
    end
{% endmacro %}
