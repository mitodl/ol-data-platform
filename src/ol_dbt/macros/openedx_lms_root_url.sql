{#
  openedx_lms_root_url: the LMS root of an Open edX deployment, MIT Learn's
  CONTENT_BASE_URL_MITXONLINE, CONTENT_BASE_URL_XPRO or CONTENT_BASE_URL_OLL in
  production. Null for any other source.
#}
{% macro openedx_lms_root_url(source_system) %}
    case {{ source_system }}
        when 'mitxonline' then 'https://courses.mitxonline.mit.edu'
        when 'xpro' then 'https://courses.xpro.mit.edu'
        when 'oll' then 'https://openlearninglibrary.mit.edu'
    end
{% endmacro %}

{#
  learn_openedx_run_id: the run id MIT Learn gives an Open edX course run. Learn
  keeps the course-v1: id of an MITx Online or xPRO run, but its OLL sheet names
  a run without the prefix (MITx+0.501x+2T2019), and its OLL content files are
  keyed to that run.
#}
{% macro learn_openedx_run_id(source_system, courserun_readable_id) %}
    case
        when {{ source_system }} = 'oll'
            then replace({{ courserun_readable_id }}, 'course-v1:', '')
        else {{ courserun_readable_id }}
    end
{% endmacro %}
