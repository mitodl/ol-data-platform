"""Unit + materialization tests for the OLL source."""

from pathlib import Path
from urllib.parse import unquote

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from ol_dlt import config
from ol_dlt.sources import oll
from tests.conftest import FakeResponse

_CSV = (
    "readable_id,title,url\n"
    "course-v1:OLL+ABC,Intro to ABC,https://example.com/abc\n"
    "course-v1:OLL+XYZ,Advanced XYZ,https://example.com/xyz\n"
)


def _fake_get(url: str, **_kwargs: object) -> FakeResponse:
    """Serve the CSV, and a courses API that lists its two courses on two pages."""
    api = "https://openlearninglibrary.mit.edu/api/courses/v1/courses/"
    if not url.startswith(api):
        return FakeResponse(content=_CSV.encode("utf-8"))
    rest = url.removeprefix(api)
    if rest.startswith("?"):
        first = "page=2" not in rest
        return FakeResponse(
            json_data={
                "results": [
                    {"course_id": f"course-v1:OLL+{'ABC' if first else 'XYZ'}+1"}
                ],
                "pagination": {"next": f"{api}?page=2" if first else None},
            }
        )
    course_id = unquote(rest.removesuffix("/"))
    return FakeResponse(
        json_data={
            "course_id": course_id,
            "name": course_id[-5:],
            "overview": "<p>About</p>",
            "start": "2019-06-11T00:00:00Z",
            "effort": None,
        }
    )


def test_oll_parses_csv_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(oll.requests, "get", _fake_get)
    source = oll.oll_source()
    records = list(source.resources["raw__oll__google_sheets__courses"])
    assert [r["readable_id"] for r in records] == [
        "course-v1:OLL+ABC",
        "course-v1:OLL+XYZ",
    ]
    assert records[0]["title"] == "Intro to ABC"


@pytest.mark.integration
def test_oll_materialization(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(oll.requests, "get", _fake_get)
    pipeline = config.pipeline_for("oll")
    info = pipeline.run(oll.oll_source())
    assert not info.has_failed_jobs

    table = pipeline.dataset()["raw__oll__google_sheets__courses"].arrow()
    assert table.num_rows == 2  # noqa: PLR2004
    assert {"readable_id", "title", "url"} <= set(table.column_names)

    api_courses = pipeline.dataset()["raw__oll__api__courses"].arrow()
    assert api_courses.column("course_id").to_pylist() == [
        "course-v1:OLL+ABC+1",
        "course-v1:OLL+XYZ+1",
    ]
    assert set(oll.API_COURSE_COLUMNS) <= set(api_courses.column_names)
    assert api_courses.schema.field("start").type == "string"


@pytest.mark.integration
def test_truncated_csv_fetch_does_not_truncate_table(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A truncated/empty CSV fetch must not replace a good table with an empty one.

    write_disposition="replace" means a truncated fetch would normally
    overwrite the table with a short result.
    config.guard_against_replace_truncation refuses to commit a fetch whose
    row count dropped sharply from the last successful load, so the run fails
    loudly instead, and the table keeps its previous, correct row count.
    """
    monkeypatch.setattr(oll.requests, "get", _fake_get)
    pipeline = config.pipeline_for("oll")
    pipeline.run(oll.oll_source())
    assert pipeline.dataset()["raw__oll__google_sheets__courses"].arrow().num_rows == 2  # noqa: PLR2004

    monkeypatch.setattr(
        oll.requests,
        "get",
        lambda *_a, **_k: FakeResponse(content=b"readable_id,title,url\n"),
    )
    with pytest.raises(PipelineStepFailed, match="refusing to replace"):
        pipeline.run(oll.oll_source())
    assert pipeline.dataset()["raw__oll__google_sheets__courses"].arrow().num_rows == 2  # noqa: PLR2004


@pytest.mark.integration
def test_source_instance_reusable_across_runs(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A single source instance must re-extract on every run.

    The Dagster wrapper builds one source via build_source() at import time and
    reuses it across materializations (see defs/ingestion/assets.py). dlt builds
    resources from generator *functions*, so each pipeline.run() re-invokes them
    — guard against a regression where the instance is consumed after one run and
    later runs silently produce no rows.
    """
    monkeypatch.setattr(oll.requests, "get", _fake_get)
    source = oll.build_source()  # one instance, reused below
    pipeline = config.pipeline_for("oll")

    for _ in range(2):
        pipeline.run(source)
        counts = pipeline.last_trace.last_normalize_info.row_counts
        assert counts.get("raw__oll__google_sheets__courses") == 2  # noqa: PLR2004
