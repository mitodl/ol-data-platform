"""Tests for cutting a page into sections."""

import json

import pytest
from bs4 import BeautifulSoup
from requests import HTTPError, Request, Response, TooManyRedirects

from ol_dlt import web_pages

_SITE = "https://site"


def _parse(page: BeautifulSoup) -> list[web_pages.Section]:
    return [web_pages.build_section("main", None, main) for main in page.select("main")]


def test_build_section_drops_elements_without_text() -> None:
    page = BeautifulSoup(
        "<main><style>p {}</style><p>Kept &amp; escaped</p><script>x()</script>"
        '<img src="data:image/png;base64,AAAA"><img src="/a.png" alt="A chart">'
        "<button>Copy Link</button></main>",
        "html.parser",
    )

    (section,) = _parse(page)

    assert section["html"] == (
        '<p>Kept &amp; escaped</p><img alt="A chart" src="/a.png"/>'
    )


def _serve(monkeypatch: pytest.MonkeyPatch, pages: dict[str, tuple[int, str]]) -> None:
    """Answer as dlt's session does, which raises for an error status itself.

    The body of a 302 is the URL it redirects to.
    """

    def _get(url: str, *, allow_redirects: bool, **_kwargs: object) -> Response:
        assert not allow_redirects
        response = Response()
        response.status_code, body = pages[url]
        response._content = body.encode()  # noqa: SLF001
        if response.status_code == 302:  # noqa: PLR2004
            monkeypatch.setattr(response, "_next", Request("GET", body).prepare())
        response.raise_for_status()
        return response

    monkeypatch.setattr(web_pages.requests, "get", _get)


def _fetch(urls: list[str]) -> dict[str, str]:
    return web_pages.fetch_page_sections(
        urls, _parse, site=_SITE, expected=frozenset({"main"})
    )


def test_pages_gone_or_on_another_site_are_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    good = [f"{_SITE}/{number}" for number in range(4)]
    gone = f"{_SITE}/gone"
    _serve(
        monkeypatch,
        {**dict.fromkeys(good, (200, "<main>Días</main>")), gone: (404, "")},
    )

    # _serve has no answer for the others, so requesting one would be a KeyError
    pages = _fetch(
        [*good, gone, "https://partner/b", "http://site/c", "https://site@partner/d"]
    )

    assert list(pages) == good
    assert json.loads(pages[good[0]]) == [
        {"name": "main", "heading": None, "html": "Días"}
    ]


def test_a_page_that_redirects_to_another_site_is_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    good = [f"{_SITE}/{number}" for number in range(4)]
    moved, sold = f"{_SITE}/moved", f"{_SITE}/sold"
    # The partner's page has no answer, so requesting it would be a KeyError
    _serve(
        monkeypatch,
        {
            **dict.fromkeys(good, (200, "<main>Text</main>")),
            moved: (302, f"{_SITE}/1"),
            sold: (302, "https://partner/sold"),
        },
    )

    assert list(_fetch([*good, moved, sold])) == [*good, moved]


def test_a_redirect_loop_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, {f"{_SITE}/a": (302, f"{_SITE}/a")})

    with pytest.raises(TooManyRedirects, match="https://site/a"):
        _fetch([f"{_SITE}/a"])


@pytest.mark.parametrize(
    "lost",
    [(404, ""), (200, "<div>Redesigned</div>"), (200, "<main><p> </p></main>")],
    ids=["gone", "redesigned", "emptied"],
)
def test_too_few_complete_pages_raises(
    monkeypatch: pytest.MonkeyPatch, lost: tuple[int, str]
) -> None:
    _serve(monkeypatch, {f"{_SITE}/a": (200, "<main>Kept</main>"), f"{_SITE}/b": lost})

    with pytest.raises(ValueError, match="1 of 2 pages"):
        _fetch([f"{_SITE}/a", f"{_SITE}/b"])


def test_a_page_missing_an_expected_section_is_incomplete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A redesign of one part of the page leaves the other sections in place."""
    _serve(monkeypatch, {f"{_SITE}/a": (200, "<main>Kept</main>")})

    with pytest.raises(ValueError, match="0 of 1 pages"):
        web_pages.fetch_page_sections(
            [f"{_SITE}/a"], _parse, site=_SITE, expected=frozenset({"main", "tab"})
        )


def test_no_pages_to_fetch_raises() -> None:
    with pytest.raises(ValueError, match="0 of 0 pages"):
        _fetch([])


def test_a_failed_request_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, {f"{_SITE}/a": (503, "")})

    with pytest.raises(HTTPError, match="503"):
        _fetch([f"{_SITE}/a"])
