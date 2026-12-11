"""course_xml exports only a course the LMS knows and has published an outline for."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx2
import pytest
from openedx.assets.openedx import _exportable_version

COURSE_KEY = "course-v1:E2E+E2EMXILEOTYW1+e2e"


def context_for(course_status: int | None, outline: object) -> SimpleNamespace:
    client = MagicMock()
    client.check_course_status.return_value = course_status
    if isinstance(outline, Exception):
        client.get_course_outline.side_effect = outline
    else:
        client.get_course_outline.return_value = outline
    return SimpleNamespace(
        resources=SimpleNamespace(openedx=SimpleNamespace(client=client)),
        log=MagicMock(),
    )


def outline_error(status_code: int) -> httpx2.HTTPStatusError:
    return httpx2.HTTPStatusError(
        str(status_code),
        request=httpx2.Request("GET", "https://lms.example.com"),
        response=httpx2.Response(status_code),
    )


def test_a_published_course_returns_its_version() -> None:
    context = context_for(200, {"published_version": "abc123"})

    assert _exportable_version(context, COURSE_KEY) == "abc123"


def test_a_course_without_a_published_outline_has_nothing_to_export() -> None:
    context = context_for(200, outline_error(404))

    assert _exportable_version(context, COURSE_KEY) is None


def test_a_course_the_lms_does_not_know_has_nothing_to_export() -> None:
    context = context_for(404, {"published_version": "abc123"})

    assert _exportable_version(context, COURSE_KEY) is None
    context.resources.openedx.client.get_course_outline.assert_not_called()


def test_any_other_outline_error_still_raises() -> None:
    context = context_for(200, outline_error(500))

    with pytest.raises(httpx2.HTTPStatusError):
        _exportable_version(context, COURSE_KEY)


def test_any_other_course_status_still_raises() -> None:
    context = context_for(403, {"published_version": "abc123"})

    with pytest.raises(ValueError, match="Unexpected course status: 403"):
        _exportable_version(context, COURSE_KEY)
