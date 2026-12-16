{#
  The learner-facing URL of a certificate, for the platforms that serve one by UUID.
  MITx Online certificates are served by MIT Learn. edX.org, Residential, Emeritus and
  Global Alumni have no such page, and Bootcamps has no program certificates.

  :param platform_column: SQL expression holding the platform code (e.g. 'mitxonline').
  :param uuid_column: SQL expression holding the certificate UUID.
  :param scope: 'course' or 'program'.
  :returns: A SQL CASE expression, null when there is no URL.
#}
{% macro certificate_url(platform_column, uuid_column, scope='course') %}
    {%- if scope not in ('course', 'program') -%}
        {{ exceptions.raise_compiler_error("certificate_url scope must be 'course' or 'program', got " ~ scope) }}
    {%- endif -%}
    case
        when {{ uuid_column }} is null then null
        when {{ platform_column }} = 'mitxonline'
            then concat('{{ var("mitlearn_url") }}', '/certificate/{{ scope }}/', {{ uuid_column }})
        when {{ platform_column }} = 'mitxpro'
            then concat('https://xpro.mit.edu/certificate/{{ "program/" if scope == "program" }}', {{ uuid_column }})
        {%- if scope == 'course' %}
        when {{ platform_column }} = 'bootcamps'
            then concat('https://bootcamps.mit.edu/certificate/', {{ uuid_column }})
        {%- endif %}
    end
{% endmacro %}
