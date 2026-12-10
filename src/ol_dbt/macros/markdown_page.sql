{#
    html_to_markdown_lines and markdown_tidy: rich text from a CMS or an OCW data.json as
    markdown that keeps its paragraphs, list items and headings, for a page built to be
    split on its headings. Apply html_to_markdown_lines in one CTE and markdown_tidy to
    its result in the next: as one expression the regexps nest deeper than sqlfluff
    parses (its limit of 600 parse levels).

    Headings in the source become level-3 headings, so they sit under the "##" sections
    a page model puts them in. Paragraphs, line breaks and block ends become newlines,
    list items "- " lines, and every other tag is dropped. Scripts, styles and comments
    go with their text. Links and emphasis are not kept: the text is for search, not
    display. markdown_tidy decodes the remaining entities (&amp; last, so &amp;lt;
    decodes once), collapses spaces and blank lines, and trims.
#}
{% macro html_to_markdown_lines(html) -%}
    {%- set dropped = "'(?is)<!--.*?-->|<(script|style)\\b[^>]*>.*?</(script|style)>'" -%}
    {%- set text = regexp_replace_all(html, dropped, "' '") -%}
    {%- set text = regexp_replace_all(text, "'(?i)<h[1-6]\\b[^>]*>'", "'\n\n### '") -%}
    {#- A paragraph opening an item stays on the bullet's line -#}
    {%- set text = regexp_replace_all(text, "'(?i)<li\\b[^>]*>\\s*(<p\\b[^>]*>\\s*)?'", "'\n- '") -%}
    {%- set text = regexp_replace_all(
        text, "'(?i)<br\\s*/?>|</(p|div|h[1-6]|ul|ol|table|tr|blockquote|section)>'", "'\n'"
    ) -%}
    {%- set text = regexp_replace_all(text, "'<[^>]*>'", "''") -%}
    {%- set text = regexp_replace_all(text, "'&(nbsp|emsp|ensp|thinsp|#160);'", "' '") -%}
    {%- set text = regexp_replace_all(text, "'&([lr]squo|#8216|#8217|#39|#039|#x27|apos);'", "''''") -%}
    {%- set text = regexp_replace_all(text, "'&([lr]dquo|#8220|#8221|#34|quot);'", "'\"'") -%}
    {{ regexp_replace_all(text, "'&([mn]dash|#8211|#8212);'", "'-'") }}
{%- endmacro %}


{% macro markdown_tidy(text) -%}
    {%- set text = "replace(replace(replace(replace(" ~ text
        ~ ", '&hellip;', '...'), '&lt;', '<'), '&gt;', '>'), '&amp;', '&')" -%}
    {#- Not \s or \v, which match the newlines being kept on some engines. No ^ or $:
        StarRocks applies only the first branch of '^ +| +$', and leaves some spaces
        before a newline that '(?m) +$' matches on Trino. -#}
    {%- set text = regexp_replace_all(text, "'[ \\t\\r\\f]+'", "' '") -%}
    {%- set text = regexp_replace_all(text, "'\\n +'", "'\n'") -%}
    {%- set text = regexp_replace_all(text, "' +\\n'", "'\n'") -%}
    {%- set text = regexp_replace_all(text, "'\\n{3,}'", "'\n\n'") -%}
    {{ strip_whitespace(text) }}
{%- endmacro %}


{#
    markdown_text_section: a "## title" markdown section holding `text_expr`, laid out as
    markdown_list_section lays out its sections, or '' when the text is null or blank,
    so a page can concat its sections without one null section making the whole page
    null. Pass text that is already markdown (html_to_markdown_lines, then markdown_tidy).
#}
{% macro markdown_text_section(title, text_expr) -%}
    case
        when trim(coalesce({{ text_expr }}, '')) != ''
            then concat(
                '
## {{ title }}
',
                {{ text_expr }},
                '
'
            )
        else ''
    end
{%- endmacro %}
