{#
    courseware_problem_question_text: the learner-facing question of a capa problem's raw
    XML, as plain text, with everything that gives the answer away removed.

    Solutions, hints and feedback are elements, so they go with their content. Correct
    answers live in attributes (`correct="true"`, `answer="5790"`, `options=... correct=...`),
    so stripping every tag removes them along with the markup. Choice text stays, because
    the question is unreadable without it.

    This is the question side of the split https://github.com/mitodl/hq/discussions/13220
    asks for, until that lands upstream. Each answer element runs to its own closing
    tag (html_span_set_removed); a shared closing tag would stop at the first closing
    tag of any, and leave the rest of a solution that holds a hint. A hint inside a
    solution goes with the solution. Self-closing answer elements go first, or they
    would run on to the next closing tag of that name.
#}
{% macro courseware_problem_question_text(raw_xml) -%}
    {%- set answer_elements = [
        'solutionset', 'solution', 'hintgroup', 'hint', 'demandhint', 'choicehint',
        'correcthint', 'optionhint', 'stringequalhint', 'numericalhint', 'compoundhint',
        'targetedfeedbackset', 'feedback', 'answer', 'script', 'style',
    ] -%}
    {%- set paired = namespace(spans=[]) -%}
    {%- for element in answer_elements -%}
        {%- set paired.spans = paired.spans + [["<" ~ element ~ "\\b[^>]*>", "</" ~ element ~ "\\s*>"]] -%}
    {%- endfor -%}
    {%- set text = html_spans_removed("replace(" ~ raw_xml ~ ", '\ue000', ' ')", [["<!--", "-->", "-->"]]) -%}
    {%- set text = regexp_replace_all(text, "'(?i)<(" ~ answer_elements | join('|') ~ ")\\b[^>]*/>'", "' '") -%}
    {%- set text = html_span_set_removed(text, paired.spans) -%}
    {%- set text = regexp_replace_all(text, "'<[^>]*>'", "' '") -%}
    {%- set text = "replace(replace(replace(replace(" ~ text ~ ", '&lt;', '<'), '&gt;', '>'), '&quot;', '\"'), '&nbsp;', ' ')" -%}
    {%- set text = "replace(replace(" ~ text ~ ", '&#39;', ''''), '&amp;', '&')" -%}
    {{ strip_whitespace(regexp_replace_all(text, "'\\s+'", "' '")) }}
{%- endmacro %}
