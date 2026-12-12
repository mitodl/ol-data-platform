"""HTML sanitization for MIT Learn webhook delivery payloads.

MIT Learn's loaders pass webhook payload keys straight through to
``LearningResource.objects.update_or_create(defaults=...)`` (see
``learning_resources/etl/loaders.py::upsert_course_or_program`` in mit-learn),
so nothing downstream strips HTML. Any sanitization the legacy Celery ETL
performed has to be performed here instead, or the migration to webhook
delivery silently starts persisting raw upstream HTML.
"""

from typing import overload

import nh3

# Mirrors ALLOWED_HTML_TAGS / ALLOWED_HTML_ATTRIBUTES in mit-learn's
# main/constants.py.
#
# Duplicated rather than imported: there is no shared package between
# ol-data-platform and mit-learn. If MIT Learn changes its allowlist this must
# change with it -- a drift here is a sanitization difference, not a formatting
# one.
ALLOWED_HTML_TAGS = {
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
ALLOWED_HTML_ATTRIBUTES: dict[str, set[str]] = {}


@overload
def clean_html(value: str) -> str: ...
@overload
def clean_html(value: None) -> None: ...
def clean_html(value: str | None) -> str | None:
    """Strip disallowed HTML, mirroring mit-learn's ``main.utils.clean_data``.

    Deliberately diverges from ``clean_data`` on falsy input: ``clean_data``
    returns ``""`` for both ``None`` and ``""``, collapsing the two. Both are
    delivered verbatim here so the payload carries the source's own
    null-versus-empty distinction rather than one this function invented.
    """
    if not value:
        return value
    return nh3.clean(value, tags=ALLOWED_HTML_TAGS, attributes=ALLOWED_HTML_ATTRIBUTES)
