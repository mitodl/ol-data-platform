"""The force-reread run tag names the Canvas courses a run reads again."""

from typing import Any

import pytest
from dagster import AssetExecutionContext, asset, materialize
from data_loading.defs.ingestion import assets


def _forced(tags: dict[str, str]) -> set[str] | None:
    seen: list[set[str] | None] = []

    @asset
    def probe(context: AssetExecutionContext) -> None:
        seen.append(assets.forced_canvas_courses(context))

    assert materialize([probe], tags=tags).success
    return seen[0]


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
