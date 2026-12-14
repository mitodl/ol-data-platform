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
        last_loaded=None, start=START, end=date(2025, 8, 3)
    ) == [date(2025, 8, 1), date(2025, 8, 2), date(2025, 8, 3)]
    assert search_console_api.days_to_load(
        last_loaded=date(2025, 8, 2), start=START, end=date(2025, 8, 4)
    ) == [date(2025, 8, 3), date(2025, 8, 4)]
    assert (
        search_console_api.days_to_load(
            last_loaded=date(2025, 8, 10), start=START, end=date(2025, 8, 10)
        )
        == []
    )


class FakeSession:
    """Serves ROW_LIMIT + 1 rows a day, so each day takes two pages.

    Days in ``EMPTY_DAYS`` return no rows.
    """

    EMPTY_DAYS: frozenset[str] = frozenset()

    def __init__(self, *_scopes: object) -> None:
        self.requests: list[dict[str, Any]] = []

    def post(self, url: str, *, json: dict[str, Any], timeout: int) -> FakeResponse:  # noqa: ARG002
        self.requests.append({"url": url, **json})
        if json["startDate"] in self.EMPTY_DAYS:
            return FakeResponse(json_data={})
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


def test_first_export_date_is_the_earliest_logged_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        search_console_api,
        "read_export_log",
        lambda: [{"data_date": date(2026, 11, 3)}, {"data_date": date(2026, 11, 2)}],
    )
    assert search_console_api.first_export_date() == date(2026, 11, 2)


def test_backfill_refuses_to_start_before_the_export(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(search_console_api, "read_export_log", list)
    with pytest.raises(search_console_api.ExportNotStartedError):
        search_console_api.first_export_date()


@pytest.mark.integration
def test_range_ends_the_day_before_the_export(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(search_console_api, "ROW_LIMIT", 2)
    monkeypatch.setattr(search_console_api, "authorized_session", FakeSession)
    monkeypatch.setattr(
        search_console_api, "read_export_log", lambda: [{"data_date": date(2025, 8, 3)}]
    )
    pipeline = config.pipeline_for("search_console", pipeline_name="sc_api_end")
    pipeline.run(
        search_console_api.search_console_api_source(start_date=START),
        loader_file_format="parquet",
    )
    table = pipeline.dataset()[search_console_api.RESOURCE_NAME].arrow()
    assert set(table.column("date").to_pylist()) == {"2025-08-01", "2025-08-02"}


class EmptyStartSession(FakeSession):
    EMPTY_DAYS = frozenset({"2025-08-01", "2025-08-02"})


@pytest.mark.integration
def test_empty_days_do_not_end_the_drain(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A load reads nothing only once the range is exhausted.

    The Dagster drain stops at the first load that reads no rows, so a run of
    empty days at least ``days_per_load`` long must not form a load of its own.
    """
    monkeypatch.setattr(search_console_api, "ROW_LIMIT", 2)
    monkeypatch.setattr(search_console_api, "authorized_session", EmptyStartSession)
    pipeline = config.pipeline_for("search_console", pipeline_name="sc_api_empty")
    pipeline.run(
        search_console_api.search_console_api_source(
            start_date=START, end_date=date(2025, 8, 4), days_per_load=2
        ),
        loader_file_format="parquet",
    )
    table = pipeline.dataset()[search_console_api.RESOURCE_NAME].arrow()
    assert set(table.column("date").to_pylist()) == {"2025-08-03", "2025-08-04"}
