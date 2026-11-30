{#
  trino_session_property: a `set session` statement for a model's pre_hook on Trino,
  and nothing on other engines (dbt skips a hook that renders empty). The value is
  quoted, so it fits varchar properties only.

  It holds for the rest of the node's statements and no longer: dbt closes the
  connection after every node, and the next one opens with the profile's session.

  Usage:
    {{ config(pre_hook="{{ trino_session_property('join_distribution_type', 'BROADCAST') }}") }}
#}
{% macro trino_session_property(name, value) %}
    {%- if target.type == 'trino' -%}
        set session {{ name }} = '{{ value }}'
    {%- endif -%}
{% endmacro %}
