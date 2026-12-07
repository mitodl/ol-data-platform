{#
    A select of every row of a courseware_intermediate table the ml code location
    writes, or a typed select of no rows while the table does not exist yet.

    The ml release assets create their tables on the first release they write, and
    a model that reads one fails with TABLE_NOT_FOUND until then, as a manual run
    that selects it did in production on 2026-12-03. No rows gives the same output
    as an existing empty table: with no publication,
    int__courseware__published_release is empty, and every Learn courseware view
    selects through it. Only the column types can differ, e.g. built_at is a
    timestamp here where the ml asset writes one with a time zone; the models are
    tables, so the next build after the first release takes the written types.
    int__courseware__latest_scope_inputs does the same by hand for
    courseware_scope_input, because it also back-fills a column older writes lack.

    Unit tests replace the source with fixture rows, so they always select from it.
#}
{% macro courseware_ml_source(table_name) -%}
    {%- set relation = source('courseware_intermediate', table_name) -%}
    {%- set columns = courseware_ml_source_columns() -%}
    {%- if table_name not in columns -%}
        {{ exceptions.raise_compiler_error(
            "courseware_ml_source has no columns for " ~ table_name
            ~ "; add the table to courseware_ml_source_columns"
        ) }}
    {%- endif -%}
    {%- if execute and model.resource_type != 'unit_test' and load_relation(relation) is none -%}
    select
        {%- for name, kind in columns[table_name].items() %}
        {{ ', ' if not loop.first }}{{ courseware_typed_null(kind) }} as {{ name }}
        {%- endfor %}
    where false
    {%- else -%}
    select * from {{ relation }}
    {%- endif -%}
{%- endmacro %}

{% macro courseware_typed_null(kind) -%}
    {%- if kind == 'string_array' -%}
        {{ null_varchar_array() }}
    {%- else -%}
        cast(null as {{ {
            'string': dbt.type_string(),
            'bigint': dbt.type_bigint(),
            'boolean': dbt.type_boolean(),
            'timestamp': dbt.type_timestamp(),
        }[kind] }})
    {%- endif -%}
{%- endmacro %}

{#
    The columns ml.assets.courseware_release writes to each table, as
    _courseware__sources.yml describes them. A column added to the ml asset's
    schemas or to the int__courseware__release_* candidate model it copies goes
    here too: a model that selects a column missing here fails to build
    wherever the table does not exist yet, and no unit test reaches this branch.
#}
{% macro courseware_ml_source_columns() %}
    {% do return({
        'courseware_release': {
            'release_id': 'string',
            'built_at': 'timestamp',
            'candidate_checksum': 'string',
            'output_schema_version': 'string',
            'resolution_run_id': 'string',
            'resolver_id': 'string',
            'resolution_prompt_version': 'string',
            'sense_assignment_version': 'string',
            'graph_run_id': 'string',
            'graph_version': 'string',
            'graph_resolution_run_id': 'string',
            'is_graph_current': 'boolean',
            'description_prompt_version': 'string',
            'undescribed_concept_count': 'bigint',
            'extraction_selection_checksum': 'string',
            'extraction_count': 'bigint',
            'source_policy_version': 'string',
            'concept_count': 'bigint',
            'resource_count': 'bigint',
            'resource_concept_count': 'bigint',
            'is_valid': 'boolean',
            'validation_errors_json': 'string',
        },
        'courseware_release_concept': {
            'release_id': 'string',
            'concept_id': 'string',
            'name': 'string',
            'concept_kind': 'string',
            'short_description': 'string',
            'description': 'string',
            'is_learner_facing': 'boolean',
            'review_status': 'string',
            'description_model_id': 'string',
            'description_prompt_version': 'string',
            'description_input_checksum': 'string',
            'is_awaiting_description': 'boolean',
            'teaching_course_count': 'bigint',
            'course_count': 'bigint',
        },
        'courseware_release_publication': {
            'release_id': 'string',
            'published_at': 'timestamp',
            'previous_release_id': 'string',
            'publication_kind': 'string',
        },
        'courseware_release_resource_concept': {
            'release_id': 'string',
            'etl_source': 'string',
            'readable_id': 'string',
            'extracted_courserun_readable_id': 'string',
            'concept_id': 'string',
            'concept_name': 'string',
            'relation': 'string',
            'requirement_source': 'string',
            'claim_count': 'bigint',
            'first_scope_position': 'bigint',
        },
        'courseware_release_resource_knowledge': {
            'release_id': 'string',
            'etl_source': 'string',
            'readable_id': 'string',
            'extracted_courserun_readable_id': 'string',
            'course_title': 'string',
            'concepts_taught': 'string_array',
            'concepts_reviewed': 'string_array',
            'concepts_used': 'string_array',
            'concepts_assessed': 'string_array',
            'prerequisites_declared': 'string_array',
            'prerequisites_inferred': 'string_array',
            'skills': 'string_array',
            'learning_outcomes': 'string_array',
            'audience': 'string_array',
            'context_document': 'string',
        },
    }) %}
{% endmacro %}
