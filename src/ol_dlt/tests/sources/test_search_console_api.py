"""Unit + materialization tests for the Search Analytics API backfill source."""

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from ol_dlt import config
from ol_dlt.sources import search_console_api
from tests.conftest import FakeResponse

START = date(2025, 8, 1)


def test_days_to_load_resumes_after_the_cursor_and_stops_at_the_end() -> None:
    assert search_console_api.days_to_load(
        last_loaded=None, start=START, end=date(2025, 8, 3), limit=7
    ) == [date(2025, 8, 1), date(2025, 8, 2), date(2025, 8, 3)]
    assert search_console_api.days_to_load(
        last_loaded=date(2025, 8, 2), start=START, end=date(2025, 8, 10), limit=2
    ) == [date(2025, 8, 3), date(2025, 8, 4)]
    assert (
        search_console_api.days_to_load(
            last_loaded=date(2025, 8, 10), start=START, end=date(2025, 8, 10), limit=2
        )
        == []
    )


class FakeSession:
    """Serves ROW_LIMIT + 1 rows for every day, so each day takes two pages."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []

    def post(self, url: str, *, json: dict[str, Any], timeout: int) -> FakeResponse:  # noqa: ARG002
        self.requests.append({"url": url, **json})
        total = search_console_api.ROW_LIMIT + 1
        count = min(search_console_api.ROW_LIMIT, total - json["startRow"])
        rows = [
            {
                "keys": [
                    json["startDate"],
                    f"https://learn.mit.edu/{index}",
                    "q",
                    "usa",
                    "DESKTOP",
                ],
                "clicks": 1,
                "impressions": 3,
                "ctr": 0.33,
                "position": 4.5,
            }
            for index in range(json["startRow"], json["startRow"] + count)
        ]
        return FakeResponse(json_data={"rows": rows} if rows else {})


def test_query_day_pages_until_a_short_page() -> None:
    session = FakeSession()
    rows = list(search_console_api.query_day(session, "sc-domain:learn.mit.edu", START))
    assert len(rows) == search_console_api.ROW_LIMIT + 1
    assert [request["startRow"] for request in session.requests] == [
        0,
        search_console_api.ROW_LIMIT,
    ]
    assert session.requests[0]["url"].endswith(
        "/sites/sc-domain%3Alearn.mit.edu/searchAnalytics/query"
    )
    assert rows[0]["page"] == "https://learn.mit.edu/0"
    assert rows[0]["position"] == 4.5  # noqa: PLR2004


@pytest.mark.integration
def test_walks_the_range_a_load_at_a_time(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(search_console_api, "ROW_LIMIT", 2)
    monkeypatch.setattr(search_console_api, "authorized_session", FakeSession)
    pipeline = config.pipeline_for("search_console", pipeline_name="sc_api_test")

    def run() -> int:
        pipeline.run(
            search_console_api.search_console_api_source(
                start_date=START, end_date=date(2025, 8, 3), days_per_load=2
            ),
            loader_file_format="parquet",
        )
        return pipeline.dataset()[search_console_api.RESOURCE_NAME].arrow().num_rows

    # Three rows a day (two pages of two, the second short).
    assert run() == 6  # noqa: PLR2004
    assert run() == 9  # noqa: PLR2004
    assert run() == 9  # noqa: PLR2004
