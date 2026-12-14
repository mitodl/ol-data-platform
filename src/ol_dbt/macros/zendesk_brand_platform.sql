{#
    zendesk_brand_platform: the platform a Zendesk brand belongs to, from its subdomain,
    for the brands that serve one platform. Null for the rest (e.g. MITx Support,
    OCW Intranet). MIT Learn's brand is left to the caller: support also files
    MicroMasters program tickets under it, so tickets map Learn by group instead.
#}
{% macro zendesk_brand_platform(brand_subdomain) -%}
    case {{ brand_subdomain }}
        when 'mitxonline' then 'mitxonline'
        when 'xpro' then 'mitxpro'
        when 'mitocw' then 'ocw'
        when 'mitx-micromasters' then 'micromasters'
    end
{%- endmacro %}
