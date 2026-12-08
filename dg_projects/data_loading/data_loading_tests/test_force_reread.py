"""The force-reread run tag names the Canvas courses a run reads again."""

from typing import Any

import pytest
from data_loading.defs.ingestion import assets

from data_loading_tests.probe import in_tagged_run


def _forced(tags: dict[str, str]) -> set[str] | None:
    return in_tagged_run(tags, assets.forced_canvas_courses)


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        ({}, None),
        ({assets.FORCE_REREAD_TAG: "123"}, {"123"}),
        ({assets.FORCE_REREAD_TAG: " 123, 456 ,"}, {"123", "456"}),
    ],
)
def test_forced_canvas_courses(tags: dict[str, str], expected: Any) -> None:
    assert _forced(tags) == expected


@pytest.mark.parametrize("value", ["", " , "])
def test_a_tag_naming_no_course_fails_the_run(value: str) -> None:
    with pytest.raises(ValueError, match="names no Canvas course ids"):
        _forced({assets.FORCE_REREAD_TAG: value})


def _ocw_forced(tags: dict[str, str]) -> set[str] | None:
    return in_tagged_run(
        tags, lambda context: assets.forced_ocw_courses(context, ["a-course"])
    )


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        ({}, None),
        ({**assets.OCW_CONTENT_RUN_TAGS}, None),
        (
            {assets.FORCE_REREAD_TAG: "True", **assets.OCW_CONTENT_RUN_TAGS},
            {"a-course"},
        ),
    ],
)
def test_forced_ocw_courses(tags: dict[str, str], expected: Any) -> None:
    assert _ocw_forced(tags) == expected


@pytest.mark.parametrize(
    ("tags", "error"),
    [
        (
            {assets.FORCE_REREAD_TAG: "a-course", **assets.OCW_CONTENT_RUN_TAGS},
            "is 'true'",
        ),
        ({assets.FORCE_REREAD_TAG: "true"}, "needs the run tags"),
    ],
)
def test_a_bad_ocw_force_fails_the_run(tags: dict[str, str], error: str) -> None:
    with pytest.raises(ValueError, match=error):
        _ocw_forced(tags)
