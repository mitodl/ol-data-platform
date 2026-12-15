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


def learn_clean_data(value: str | None) -> str:
    """Clean HTML as Learn's ``clean_data`` does, including its ``""`` for no value.

    nh3 drops tags outside the allowlist and every attribute, and decodes
    character references such as ``&rsquo;``.

    :param value: HTML, or ``None``
    :returns: the cleaned HTML, ``""`` when ``value`` is ``None`` or empty
    :rtype: str
    """
    if not value:
        return ""
    return nh3.clean(
        value,
        tags=set(LEARN_ALLOWED_HTML_TAGS),
        attributes=LEARN_ALLOWED_HTML_ATTRIBUTES,
    )
