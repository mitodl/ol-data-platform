"""MIT Learn's HTML cleaning, for values the platform writes where Learn would have
cleaned them itself.

Mirrors ``main.utils.clean_data`` and the ``ALLOWED_HTML_TAGS`` /
``ALLOWED_HTML_ATTRIBUTES`` allowlist in mit-learn's ``main/constants.py``. There
is no package shared between the repos, so a change to Learn's allowlist has to be
copied here, or the platform's values stop matching Learn's.
"""

import nh3

LEARN_ALLOWED_HTML_TAGS = frozenset(
    {
        "b",
        "blockquote",
        "br",
        "caption",
        "center",
        "cite",
        "code",
        "div",
        "em",
        "hr",
        "i",
        "li",
        "ol",
        "p",
        "pre",
        "q",
        "small",
        "span",
        "strike",
        "strong",
        "sub",
        "sup",
        "u",
        "ul",
    }
)
LEARN_ALLOWED_HTML_ATTRIBUTES: dict[str, set[str]] = {}
# ALLOWED_HTML_TAGS_WITH_LINKS and ALLOWED_HTML_ATTRIBUTES_WITH_LINKS, which Learn
# cleans podcast and webhook descriptions with
LEARN_ALLOWED_HTML_TAGS_WITH_LINKS = LEARN_ALLOWED_HTML_TAGS | {"a"}
LEARN_ALLOWED_HTML_ATTRIBUTES_WITH_LINKS: dict[str, set[str]] = {"a": {"href", "title"}}


def learn_clean_data(value: str | None, *, links: bool = False) -> str:
    """Clean HTML as Learn's ``clean_data`` does, including its ``""`` for no value.

    nh3 drops tags outside the allowlist and every attribute, and decodes
    character references such as ``&rsquo;``.

    :param value: HTML, or ``None``
    :param links: keep links, as Learn does with its ``*_WITH_LINKS`` allowlists
    :returns: the cleaned HTML, ``""`` when ``value`` is ``None`` or empty
    :rtype: str
    """
    if not value:
        return ""
    if links:
        return nh3.clean(
            value,
            tags=set(LEARN_ALLOWED_HTML_TAGS_WITH_LINKS),
            attributes=LEARN_ALLOWED_HTML_ATTRIBUTES_WITH_LINKS,
        )
    return nh3.clean(
        value,
        tags=set(LEARN_ALLOWED_HTML_TAGS),
        attributes=LEARN_ALLOWED_HTML_ATTRIBUTES,
    )
