"""Tests for shaping Sloan integration rows into MIT Learn's webhook payload."""

from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import polars as pl
import pytest
from dagster import build_asset_context
from delivery.assets import sloan
from delivery.assets.sloan import build_resources, sloan_webhook


def course_row(**overrides: Any) -> dict[str, Any]:
    """Build an integrations__learn__see_courses row."""
    return {
        "readable_id": "a05U1000005abcDEF",
        "title": "Leading Change",
        "last_modified": "2026-11-01T12:00:00.000Z",
        "description": "<p>About&nbsp;it</p>",
        "url": "https://executive.mit.edu/course/leading-change/a05U1000005abcDEF.html",
        "image_url": "https://executive.mit.edu/image.jpg",
        "image_alt": "Leading Change",
        "topics": ["Management"],
        "delivery": ["online", "in_person"],
        "pace": ["instructor_paced"],
        "format": ["asynchronous", "synchronous"],
        "continuing_ed_credits": "2.0",
        "certification": True,
        "certification_type": "professional",
        "professional": True,
        "published": True,
        "etl_source": "see",
        "platform": "see",
        "offered_by": "see",
        "resource_type": "course",
        **overrides,
    }


def run_row(**overrides: Any) -> dict[str, Any]:
    """Build an integrations__learn__see_runs row."""
    return {
        "readable_id": "a05U1000005abcDEF",
        "run_id": "Leading Change (Jun 2026)",
        "title": "Leading Change",
        "url": "https://executive.mit.edu/course/leading-change/a05U1000005abcDEF.html",
        "start_date": "2026-06-05T04:00:00.000Z",
        "end_date": "2026-06-09T04:00:00.000Z",
        "delivery": ["in_person"],
        "availability": "dated",
        "pace": ["instructor_paced"],
        "format": ["synchronous"],
        "location": "Cambridge, MA",
        "price": Decimal("5400.00"),
        "currency": "USD",
        "instructors": ["Lead Person", "Other Person"],
        "duration": "3 days",
        "min_weeks": 1,
        "max_weeks": 1,
        "time_commitment": "8 hours/day",
        "min_weekly_hours": 8,
        "max_weekly_hours": 8,
        "status": "Current",
        "published": True,
        **overrides,
    }


def test_course_carries_its_runs_and_learn_fields() -> None:
    """A course gets Learn's course fields and only its own runs, in run_id order."""
    [resource] = build_resources(
        [course_row()],
        [
            run_row(run_id="b"),
            run_row(run_id="a"),
            run_row(readable_id="other", run_id="x"),
        ],
    )

    assert resource["offered_by"] == {"code": "see"}
    assert resource["etl_source"] == "see"
    assert resource["platform"] == "see"
    assert resource["course"] == {"course_numbers": []}
    assert resource["image"] == {
        "url": "https://executive.mit.edu/image.jpg",
        "alt": "Leading Change",
        "description": "Leading Change",
    }
    assert resource["topics"] == [{"name": "Management"}]
    assert resource["description"] == "<p>About&nbsp;it</p>"
    assert [run["run_id"] for run in resource["runs"]] == ["a", "b"]
    run = resource["runs"][0]
    assert run["prices"] == [{"amount": "5400.00", "currency": "USD"}]
    assert run["instructors"] == [
        {"full_name": "Lead Person"},
        {"full_name": "Other Person"},
    ]
    assert run["status"] == "Current"
    assert run["time_commitment"] == "8 hours/day"


def test_missing_image_topics_price_and_instructors() -> None:
    """No image is None; no topics, price or instructors are empty lists."""
    [resource] = build_resources(
        [course_row(image_url=None, topics=None)],
        [run_row(price=None, instructors=None)],
    )
    assert resource["image"] is None
    assert resource["topics"] == []
    assert resource["runs"][0]["prices"] == []
    assert resource["runs"][0]["instructors"] == []


class _FakeLearnClient:
    def __init__(self) -> None:
        self.batches: list[dict[str, Any]] = []

    def notify_learning_resources(self, resources, **kwargs):
        self.batches.append({"resources": resources, **kwargs})
        return {"status": "success"}


def _deliver(
    monkeypatch: pytest.MonkeyPatch, tables: dict[str, list[dict[str, Any]]]
) -> _FakeLearnClient:
    monkeypatch.setattr(
        sloan,
        "_read_table",
        lambda _context, table: pl.DataFrame(tables[table], infer_schema_length=None),
    )
    # A directly invoked asset has no run to tag.
    monkeypatch.setattr(sloan, "skip_run_retries", lambda _context: None)
    client = _FakeLearnClient()
    sloan_webhook(
        context=build_asset_context(), learn_api=SimpleNamespace(client=client)
    )
    return client


def test_every_course_goes_in_one_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Learn unpublishes the courses a batch leaves out, so one batch has them all."""
    client = _deliver(
        monkeypatch,
        {
            sloan._COURSES_TABLE: [course_row(), course_row(readable_id="second")],
            sloan._RUNS_TABLE: [run_row(), run_row(readable_id="second")],
        },
    )

    [batch] = client.batches
    assert [r["readable_id"] for r in batch["resources"]] == [
        "a05U1000005abcDEF",
        "second",
    ]
    assert "sync" not in batch
    assert batch["allow_mass_unpublish"] is False


@pytest.mark.parametrize(
    ("courses", "runs", "empty_table"),
    [
        ([], [], sloan._COURSES_TABLE),
        ([course_row()], [], sloan._RUNS_TABLE),
    ],
)
def test_an_empty_table_is_not_delivered(
    monkeypatch: pytest.MonkeyPatch,
    courses: list[dict[str, Any]],
    runs: list[dict[str, Any]],
    empty_table: str,
) -> None:
    """An empty table is a broken build; sending it would unpublish courses."""
    with pytest.raises(RuntimeError, match=f"{empty_table} has no rows"):
        _deliver(monkeypatch, {sloan._COURSES_TABLE: courses, sloan._RUNS_TABLE: runs})
