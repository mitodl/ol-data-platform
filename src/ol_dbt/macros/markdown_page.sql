{#
    html_spans_removed: `html` with each of `spans` replaced by a space. A span is
    [start, end, end_text]: it runs from a match of the regex `start` to the first match
    of the regex `end` after it. All are removed in one pass from left to right, so a
    comment's start inside a script starts nothing. An `end` that closes no span is put
    back as `end_text`.

    Use this and not "start.*?end": over a table's rows StarRocks' regexp_replace ignores
    lazy repeats, and takes everything up to the last `end`. Each kind of `end` is first
    turned into its own private-use character, which a negated class can stop at.
#}
{% macro html_spans_removed(html, spans) -%}
    {%- set marks = ["\ue000", "\ue001"] -%}
    {%- set ns = namespace(text=html, patterns=[]) -%}
    {%- for start, end, end_text in spans -%}
        {%- set mark = marks[loop.index0] -%}
        {%- set ns.text = regexp_replace_all(ns.text, "'(?i)" ~ end ~ "'", "'" ~ mark ~ "'") -%}
        {%- set ns.patterns = ns.patterns + [start ~ "[^" ~ mark ~ "]*" ~ mark] -%}
    {%- endfor -%}
    {%- set ns.text = regexp_replace_all(ns.text, "'(?i)" ~ ns.patterns | join("|") ~ "'", "' '") -%}
    {%- for start, end, end_text in spans -%}
        {%- set ns.text = "replace(" ~ ns.text ~ ", '" ~ marks[loop.index0] ~ "', '" ~ end_text ~ "')" -%}
    {%- endfor -%}
    {{ ns.text }}
{%- endmacro %}


{#
    html_span_set_removed: html_spans_removed for any number of kinds of span, so a
    span inside another goes with the outer one, whichever kind it is. `spans` is a list
    of [start, end] regexes, where no text matches the `end` of two kinds. An `end` that
    closes no span stays. U+E000 in the input becomes a space.

    One U+E000 goes before every end, and a span runs past the ends of other kinds to
    the first of its own. One mark per kind would nest one call per kind, deeper than
    sqlfluff parses for the 16 kinds of courseware_problem_question_text.
#}
{% macro html_span_set_removed(html, spans) -%}
    {%- set ends = spans | map(attribute=1) | list -%}
    {%- set text = regexp_replace_with_backreferences(
        "replace(" ~ html ~ ", '\ue000', ' ')", "'(?i)(" ~ ends | join("|") ~ ")'", "'\ue000$1'"
    ) -%}
    {%- set ns = namespace(cuts=[]) -%}
    {%- for start, end in spans -%}
        {%- set other_ends = ends | reject("equalto", end) | join("|") -%}
        {%- set ns.cuts = ns.cuts + [
            start ~ "[^\\x{e000}]*"
            ~ ("(\\x{e000}(" ~ other_ends ~ ")[^\\x{e000}]*)*" if other_ends else "")
            ~ "\\x{e000}" ~ end
        ] -%}
    {%- endfor -%}
    replace({{ regexp_replace_all(text, "'(?i)" ~ ns.cuts | join("|") ~ "'", "' '") }}, '{{ "\ue000" }}', '')
{%- endmacro %}


{#
    html_to_markdown_lines and markdown_tidy: rich text from a CMS or an OCW data.json as
    markdown that keeps its paragraphs, list items and headings, for a page built to be
    split on its headings. Apply html_to_markdown_lines in one CTE and markdown_tidy to
    its result in the next: as one expression the regexps nest deeper than sqlfluff
    parses (its limit of 600 parse levels).

    Headings in the source become level-3 headings, so they sit under the "##" sections
    a page model puts them in. Paragraphs, line breaks and block ends become newlines,
    list items "- " lines, and every other tag is dropped. Scripts, styles and comments
    go with their text, and headings and list items with no text are dropped. Links and
    emphasis are not kept: the text is for search, not display. markdown_tidy decodes the
    remaining entities (&amp; last, so &amp;lt; decodes once), collapses spaces and blank
    lines, and trims.
#}
{% macro html_to_markdown_lines(html) -%}
    {#- The entities, and the characters a scraped page has in their place. First, so
        an element holding only one counts as empty below. U+E000 and U+E001
        are the marks html_spans_removed uses. -#}
    {%- set text = regexp_replace_all(
        html
        , "'&(nbsp|emsp|ensp|thinsp|#160);|[\\x{a0}\\x{2002}\\x{2003}\\x{2009}\\x{202f}\\x{e000}\\x{e001}\\x{feff}]'"
        , "' '"
    ) -%}
    {%- set text = html_spans_removed(text, [
        ["<!--", "-->", "-->"],
        ["<(script|style)\\b[^>]*>", "</(script|style)\\s*>", "</script>"],
    ]) -%}
    {#- Through tags with no text, up to the element's own end. Repeats are capped: a
        long run of unclosed tags takes Trino quadratic time. -#}
    {%- set empty_item = "<li\\b[^>]*>\\s*(<([^/>]|/([^lL>]|l[^iI>]))[^>]*>\\s*){0,20}</li>" -%}
    {%- set empty_heading = "<h[1-6]\\b[^>]*>\\s*(<([^/>]|/([^hH>]|h[^1-6>]))[^>]*>\\s*){0,20}</h[1-6]>" -%}
    {%- set text = regexp_replace_all(
        text, "'(?i)" ~ empty_item ~ "|" ~ empty_heading ~ "'", "' '"
    ) -%}
    {#- Through any tags before the heading's text, so the text starts on the "###" line.
        No closing tag starting with h, which would run past the heading's own end. -#}
    {%- set text = regexp_replace_all(
        text, "'(?i)<h[1-6]\\b[^>]*>\\s*(<(h|/?[a-gi-z])[^>]*>\\s*){0,20}'", "'\n\n### '"
    ) -%}
    {#- A paragraph opening an item stays on the bullet's line -#}
    {%- set text = regexp_replace_all(text, "'(?i)<li\\b[^>]*>\\s*(<p\\b[^>]*>\\s*)?'", "'\n- '") -%}
    {%- set text = regexp_replace_all(
        text, "'(?i)<br\\s*/?>|</(p|div|h[1-6]|ul|ol|table|tr|blockquote|section)>'", "'\n'"
    ) -%}
    {%- set text = regexp_replace_all(text, "'<[^>]*>'", "''") -%}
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


{#
    page_sections_markdown_ctes: CTEs that turn a web page table's sections (a JSON array
    of {name, heading, html}, see ol_dlt.web_pages) into one markdown string per page, in
    page order, each section as markdown_text_section lays it out. The last CTE is
    `page_sections`, with `key_column` and sections_markdown. Follow it with a comma.

    pages: a CTE with key_column and coursepage_sections
    title: SQL for a section's "##" heading, null or '' for text that goes in
        without one
    keep: SQL condition for the sections to use
    html: SQL for the HTML to convert, for a section with parts to leave out
    All three read section_name, section_heading and section_html.
#}
{% macro page_sections_markdown_ctes(pages, key_column, title, keep, html='section_html') -%}
section_arrays as (
    select
        {{ key_column }}
        , {{ json_extract_json_array('coursepage_sections', "'$'") }} as sections
    from {{ pages }}
)

, section_values as (
    select
        section_arrays.{{ key_column }}
        , section_items.section_order  -- noqa: RF01
        , {{ json_extract_scalar('section_items.section', "'$.name'") }} as section_name  -- noqa: RF01
        , {{ json_extract_scalar('section_items.section', "'$.heading'") }} as section_heading  -- noqa: RF01
        , {{ json_extract_scalar('section_items.section', "'$.html'") }} as section_html  -- noqa: RF01
    from section_arrays
    cross join {{ unnest_with_ordinality('section_arrays.sections', 'section_items', 'section', 'section_order') }}  -- noqa: PRS
)

-- Rich text is converted in two steps, a CTE each (see html_to_markdown_lines).
, section_lines as (
    select
        {{ key_column }}
        , section_order
        , nullif({{ title }}, '') as section_title
        , {{ html_to_markdown_lines(html) }} as section_lines
    from section_values
    where {{ keep }}
)

, section_texts as (
    select
        {{ key_column }}
        , section_order
        , section_title
        , {{ markdown_tidy('section_lines') }} as section_text
    from section_lines
)

, page_sections as (
    select
        {{ key_column }}
        , {{ array_join(
            "array_agg("
            ~ "case when section_title is null then concat(section_text, '\n') else "
            ~ dbt.concat(["'\n## '", "section_title", "'\n'", "section_text", "'\n'"])
            ~ " end order by section_order nulls last)"
            , ''
        ) }} as sections_markdown
    from section_texts
    where section_text != ''
    group by {{ key_column }}
)
{%- endmacro %}
