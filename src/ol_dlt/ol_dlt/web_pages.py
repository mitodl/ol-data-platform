"""Cut a site's public web pages into named sections, for pages no API serves.

A site's source module says which elements of its pages are sections. Each section
is stored as the HTML the site served, less what carries no text, so whoever
reads the table decides which sections to use and how to render them. The HTML is
not sanitized.
"""

import json
import logging
from collections.abc import Callable, Iterable
from typing import Any, TypedDict
from urllib.parse import urlsplit

from bs4 import BeautifulSoup, Tag
from dlt.sources.helpers import requests

logger = logging.getLogger(__name__)

_HTTP_NOT_FOUND = 404
# Share of the pages requested that must come back with every expected section.
_COMPLETE_PAGES_FLOOR = 0.8
# Elements with no text of their own, and an editor's inlined images, which have
# made one Sloan section 640 KB.
_TEXTLESS = 'script, style, svg, noscript, iframe, canvas, button, img[src^="data:"]'

# The columns every table of page sections has, next to its own keys.
PAGE_COLUMNS: dict[str, dict[str, Any]] = {
    "url": {"data_type": "text", "nullable": False},
    "sections": {"data_type": "text", "nullable": False},
    "retrieved_at": {"data_type": "text", "nullable": False},
}


class Section(TypedDict):
    """One part of a page: what the site calls it, its heading, and its HTML."""

    name: str
    heading: str | None
    html: str


def build_section(name: str, heading: str | None, element: Tag) -> Section:
    """Return ``element``'s contents as a section, without its textless elements."""
    for textless in element.select(_TEXTLESS):
        textless.decompose()
    return Section(name=name, heading=heading, html=element.decode_contents().strip())


def _is_on(site: str, url: str) -> bool:
    return urlsplit(url)[:2] == urlsplit(site)[:2]


def fetch_page_sections(
    urls: Iterable[str],
    parse: Callable[[BeautifulSoup], list[Section]],
    *,
    site: str,
    expected: frozenset[str],
) -> dict[str, str]:
    """Return each page's sections as a JSON array in page order, keyed by URL.

    A URL on another site (a partner's, say) is not requested, so a catalog can't
    point this at an arbitrary host. A page that is gone, redirects to another site
    or has no known section is left out. All of these are logged. Any other failed
    request raises.

    Raises if too few of the pages requested have every ``expected`` section, which
    is how a site redesign shows up. That compares pages within one load, so it also
    holds on a table's first. Callers still pass the number of pages to
    ``config.guard_against_replace_truncation``, for a catalog cut short.

    :param urls: Absolute page URLs, fetched one at a time.
    :param parse: Returns a parsed page's sections.
    :param site: The site's base URL, whose scheme and host a page must have.
    :param expected: Names of the sections every page of the site has.
    """
    requested = complete = 0
    pages: dict[str, str] = {}
    for url in urls:
        if not _is_on(site, url):
            logger.warning("Page is not on %s, left out: %s", site, url)
            continue
        requested += 1
        try:
            resp = requests.get(url, timeout=60)
        except requests.HTTPError as error:
            # dlt's session raises for an error status itself
            if error.response.status_code != _HTTP_NOT_FOUND:
                raise
            logger.warning("Page not found, left out: %s", url)
            continue
        if not _is_on(site, resp.url):
            logger.warning("Page redirects to %s, left out: %s", resp.url, url)
            continue
        sections = parse(BeautifulSoup(resp.content, "html.parser"))
        if not sections:
            logger.warning("No known sections on the page, left out: %s", url)
            continue
        complete += expected <= {section["name"] for section in sections}
        pages[url] = json.dumps(sections, ensure_ascii=False)
    if not requested or complete < requested * _COMPLETE_PAGES_FLOOR:
        msg = (
            f"{site}: {complete} of {requested} pages have the sections "
            f"{sorted(expected)} -- refusing to replace the table, since the site's "
            "markup has probably changed."
        )
        raise ValueError(msg)
    return pages
