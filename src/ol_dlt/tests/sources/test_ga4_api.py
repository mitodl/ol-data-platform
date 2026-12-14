"""Unit + materialization tests for the GA4 Data API backfill source."""

import runpy
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from google.api_core.exceptions import NotFound

from ol_dlt import config
from ol_dlt.sources import ga4_api
from tests.conftest import FakeResponse

START = date(2021, 11, 15)


def test_months_are_clipped_to_the_range() -> None:
    assert ga4_api.months_to_load(
        last_loaded=None, start=START, end=date(2022, 1, 10)
    ) == [
        (date(2021, 11, 15), date(2021, 11, 30)),
        (date(2021, 12, 1), date(2021, 12, 31)),
        (date(2022, 1, 1), date(2022, 1, 10)),
    ]


def test_months_resume_after_the_cursor_and_stop_at_the_end() -> None:
    assert ga4_api.months_to_load(
        last_loaded=date(2021, 11, 1), start=START, end=date(2021, 12, 31)
    ) == [(date(2021, 12, 1), date(2021, 12, 31))]
    assert (
        ga4_api.months_to_load(
            last_loaded=date(2021, 12, 1), start=START, end=date(2021, 12, 31)
        )
        == []
    )


@pytest.mark.parametrize(
    ("today", "through"),
    [
        (date(2026, 12, 10), date(2026, 11, 30)),
        (date(2026, 12, 3), date(2026, 10, 31)),
        (date(2027, 1, 4), date(2026, 12, 31)),
    ],
)
def test_only_processed_months_are_read(today: date, through: date) -> None:
    assert ga4_api.processed_through(today) == through


def test_december_and_the_last_month_close_a_year() -> None:
    end = date(2022, 3, 10)
    assert ga4_api.year_period(
        (date(2021, 12, 1), date(2021, 12, 31)), start=START, end=end
    ) == (START, date(2021, 12, 31))
    assert ga4_api.year_period((date(2022, 3, 1), end), start=START, end=end) == (
        date(2022, 1, 1),
        end,
    )
    assert (
        ga4_api.year_period((date(2022, 2, 1), date(2022, 2, 28)), start=START, end=end)
        is None
    )


class FakeSession:
    """Serves a Data API report: two hosts a day, and two per longer period.

    ``ROW_LIMIT`` is patched small so reports take more than one page. Dates
    in ``EMPTY_MONTHS`` (``YYYY-MM``) return no rows.
    """

    EMPTY_MONTHS: frozenset[str] = frozenset()
    HOSTS = ("ocw.mit.edu", "mitocw.ups.edu.ec")
    METADATA: dict[str, Any] = {}  # noqa: RUF012

    def __init__(self, *_scopes: object) -> None:
        self.requests: list[dict[str, Any]] = []

    def get(self, url: str, *, timeout: int) -> FakeResponse:  # noqa: ARG002
        return FakeResponse(json_data={"createTime": "2021-11-15T20:04:11.123Z"})

    def post(self, url: str, *, json: dict[str, Any], timeout: int) -> FakeResponse:  # noqa: ARG002
        self.requests.append({"url": url, **json})
        (date_range,) = json["dateRanges"]
        first = date.fromisoformat(date_range["startDate"])
        last = date.fromisoformat(date_range["endDate"])
        if first.isoformat()[:7] in self.EMPTY_MONTHS:
            return FakeResponse(json_data={"rowCount": 0})
        dimensions = [d["name"] for d in json["dimensions"]]
        days = (
            [
                date.fromordinal(ordinal)
                for ordinal in range(first.toordinal(), last.toordinal() + 1)
            ]
            if "date" in dimensions
            else [None]
        )
        hosts = self.HOSTS if "hostName" in dimensions else (None,)
        report = [
            {
                # The REST encoding leaves an empty repeated field out.
                **(
                    {"dimensionValues": values}
                    if (
                        values := [
                            *([{"value": day.strftime("%Y%m%d")}] if day else []),
                            *([{"value": host}] if host else []),
                        ]
                    )
                    else {}
                ),
                "metricValues": [{"value": str(n)} for n in range(6)],
            }
            for day in days
            for host in hosts
        ]
        page = report[json["offset"] : json["offset"] + json["limit"]]
        return FakeResponse(
            json_data={
                "rows": page,
                "rowCount": len(report),
                "metadata": self.METADATA,
            }
        )


def test_run_report_pages_until_row_count(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ga4_api, "ROW_LIMIT", 3)
    session = FakeSession()
    rows = list(
        ga4_api.run_report(
            session,
            "261688657",
            period=(date(2021, 12, 1), date(2021, 12, 2)),
            dimensions=("date", "hostName"),
        )
    )
    assert len(rows) == 4  # noqa: PLR2004
    assert [request["offset"] for request in session.requests] == [0, 3]
    assert session.requests[0]["url"].endswith("/properties/261688657:runReport")
    assert rows[0] == {
        "date": "20211201",
        "hostName": "ocw.mit.edu",
        "activeUsers": "0",
        "newUsers": "1",
        "totalUsers": "2",
        "sessions": "3",
        "screenPageViews": "4",
        "eventCount": "5",
        "subject_to_thresholding": False,
        "data_loss_from_other_row": False,
        "samples_read_count": None,
        "sampling_space_size": None,
    }


class SampledSession(FakeSession):
    METADATA = {  # noqa: RUF012
        "subjectToThresholding": True,
        "samplingMetadatas": [
            {"samplesReadCount": "1000", "samplingSpaceSize": "50000"}
        ],
    }


def test_rows_say_when_their_report_is_inexact() -> None:
    (total,) = ga4_api.user_counts(
        SampledSession(),
        "1",
        grain="year",
        period=(date(2021, 1, 1), date(2021, 12, 31)),
        by_host=False,
    )
    assert total["subject_to_thresholding"] is True
    assert total["data_loss_from_other_row"] is False
    assert total["samples_read_count"] == 1000  # noqa: PLR2004
    assert total["sampling_space_size"] == 50000  # noqa: PLR2004


def test_python_dash_m_runs_one_load(monkeypatch: pytest.MonkeyPatch) -> None:
    runs: list[tuple[str, Any]] = []

    class Pipeline:
        def __init__(self, name: str) -> None:
            self.name = name

        def run(self, source: Any, **_kwargs: Any) -> None:  # noqa: ANN401
            runs.append((self.name, source))

    monkeypatch.setattr(ga4_api, "ga4_api_pipeline_for", Pipeline)
    monkeypatch.setattr(ga4_api, "build_source", lambda name: f"source:{name}")
    monkeypatch.setattr("sys.argv", ["ga4_api", "ocw"])
    runpy.run_module("ol_dlt.sources.ga4_api", run_name="__main__")
    assert runs == [("ocw", "source:ocw")]


@pytest.mark.parametrize("argv", [[], ["nope"], ["ocw", "learn"]])
def test_python_dash_m_refuses_anything_but_one_property(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    monkeypatch.setattr("sys.argv", ["ga4_api", *argv])
    with pytest.raises(SystemExit, match="usage"):
        runpy.run_module("ol_dlt.sources.ga4_api", run_name="__main__")


def test_user_counts_name_the_period_each_row_covers() -> None:
    session = FakeSession()
    december = (date(2021, 12, 1), date(2021, 12, 31))
    daily = list(
        ga4_api.user_counts(session, "1", grain="day", period=december, by_host=True)
    )
    monthly = list(
        ga4_api.user_counts(session, "1", grain="month", period=december, by_host=True)
    )
    assert len(daily) == 62  # noqa: PLR2004
    assert daily[0]["period_start"] == daily[0]["period_end"] == date(2021, 12, 1)
    assert [(row["period_start"], row["period_end"]) for row in monthly] == [
        december,
        december,
    ]
    assert monthly[0]["host_name"] == "ocw.mit.edu"
    assert monthly[0]["activeUsers"] == 0
    assert monthly[0]["eventCount"] == 5  # noqa: PLR2004


def test_property_totals_are_read_without_the_host_dimension() -> None:
    session = FakeSession()
    december = (date(2021, 12, 1), date(2021, 12, 31))
    (total,) = ga4_api.user_counts(
        session, "1", grain="month", period=december, by_host=False
    )
    assert session.requests[0]["dimensions"] == []
    assert total["host_name"] is None
    assert (total["period_start"], total["period_end"]) == december
    daily = list(
        ga4_api.user_counts(session, "1", grain="day", period=december, by_host=False)
    )
    assert session.requests[1]["dimensions"] == [{"name": "date"}]
    assert len(daily) == 31  # noqa: PLR2004
    assert {row["host_name"] for row in daily} == {None}


@dataclass
class FakeTable:
    table_id: str


class FakeClient:
    def __init__(self, table_ids: list[str] | None) -> None:
        self.table_ids = table_ids

    def list_tables(self, dataset: str) -> list[FakeTable]:
        if self.table_ids is None:
            raise NotFound(dataset)
        return [FakeTable(table_id) for table_id in self.table_ids]


def test_first_export_date_is_the_earliest_daily_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeClient(
        ["events_20261205", "events_intraday_20261209", "events_20261204"]
    )
    monkeypatch.setattr(ga4_api, "bigquery_client", lambda: client)
    assert ga4_api.first_export_date("261688657") == date(2026, 12, 4)


@pytest.mark.parametrize("table_ids", [None, [], ["events_intraday_20261209"]])
def test_backfill_refuses_to_start_before_the_export(
    monkeypatch: pytest.MonkeyPatch, table_ids: list[str] | None
) -> None:
    monkeypatch.setattr(ga4_api, "bigquery_client", lambda: FakeClient(table_ids))
    with pytest.raises(ga4_api.ExportNotStartedError):
        ga4_api.first_export_date("261688657")


def _rows(pipeline: Any, property_name: str = "ocw") -> list[dict[str, Any]]:  # noqa: ANN401
    return pipeline.dataset()[ga4_api.resource_name(property_name)].arrow().to_pylist()


@pytest.mark.integration
def test_walks_the_range_a_load_at_a_time(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ga4_api, "authorized_session", FakeSession)
    monkeypatch.setattr(
        ga4_api, "first_export_date", lambda _property_id: date(2022, 1, 11)
    )
    pipeline = config.pipeline_for("ga4", pipeline_name="ga4_api_test")

    def run() -> list[tuple[str, date, date]]:
        pipeline.run(
            ga4_api.ga4_api_source("learn", months_per_load=2),
            loader_file_format="parquet",
        )
        return sorted(
            {
                (row["grain"], row["period_start"], row["period_end"])
                for row in _rows(pipeline, "learn")
            }
        )

    # The range starts on the property's creation day and ends the day before
    # the export's first table. The first load reads November and December.
    first = run()
    assert ("month", START, date(2021, 11, 30)) in first
    assert ("year", START, date(2021, 12, 31)) in first
    assert max(period_end for _, _, period_end in first) == date(2021, 12, 31)
    # The second reads January, the range's last month, which closes 2022.
    second = run()
    assert ("year", date(2022, 1, 1), date(2022, 1, 10)) in second
    assert max(period_end for _, _, period_end in second) == date(2022, 1, 10)
    # The third has nothing left.
    assert run() == second
    columns = set(_rows(pipeline, "learn")[0])
    assert {
        "grain",
        "host_name",
        "active_users",
        "total_users",
        "retrieved_at",
    } <= columns


@pytest.mark.integration
def test_a_property_without_an_export_ends_on_its_fixed_day(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OCW has no export to end at, so a missing one must not stop it."""
    monkeypatch.setattr(ga4_api, "authorized_session", FakeSession)
    monkeypatch.setattr(ga4_api, "END_DATES", {"ocw": date(2022, 1, 10)})
    monkeypatch.setattr(ga4_api, "bigquery_client", lambda: FakeClient(None))
    pipeline = config.pipeline_for("ga4", pipeline_name="ga4_api_fixed_end")
    pipeline.run(ga4_api.ga4_api_source("ocw"), loader_file_format="parquet")
    rows = _rows(pipeline)
    assert max(row["period_end"] for row in rows) == date(2022, 1, 10)
    assert ("year", date(2022, 1, 1)) in {
        (row["grain"], row["period_start"]) for row in rows
    }


@pytest.mark.integration
def test_a_run_stopped_by_processing_reads_no_partial_year(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A year is read only at its last month, not at the last processed one."""
    monkeypatch.setattr(ga4_api, "authorized_session", FakeSession)
    monkeypatch.setattr(ga4_api, "END_DATES", {"ocw": date(2022, 3, 31)})
    pipeline = config.pipeline_for("ga4", pipeline_name="ga4_api_processing")

    def run(processed: date) -> set[tuple[str, date, date, str | None]]:
        monkeypatch.setattr(ga4_api, "processed_through", lambda _today: processed)
        pipeline.run(ga4_api.ga4_api_source("ocw"), loader_file_format="parquet")
        return {
            (row["grain"], row["period_start"], row["period_end"], row["host_name"])
            for row in _rows(pipeline)
        }

    # Processed through January: 2021 closes in December, 2022 is not read.
    first = run(date(2022, 1, 31))
    years = {(start, end) for grain, start, end, _ in first if grain == "year"}
    assert years == {(START, date(2021, 12, 31))}
    assert ("month", date(2022, 1, 1), date(2022, 1, 31), None) in first
    # Once March is processed, 2022 closes at the configured end.
    second = run(date(2022, 4, 30))
    years = {(start, end) for grain, start, end, _ in second if grain == "year"}
    assert years == {(START, date(2021, 12, 31)), (date(2022, 1, 1), date(2022, 3, 31))}
    hosts = {host for grain, _, end, host in second if grain == "year"}
    assert hosts == {None, *FakeSession.HOSTS}


class EmptyStartSession(FakeSession):
    EMPTY_MONTHS = frozenset({"2021-11", "2021-12"})


@pytest.mark.integration
def test_empty_months_do_not_end_the_drain(
    test_profile: Path,  # noqa: ARG001
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A load reads nothing only once the range is exhausted.

    The Dagster drain stops at the first load that reads no rows, so a run of
    empty months at least ``months_per_load`` long must not form a load of its
    own.
    """
    monkeypatch.setattr(ga4_api, "authorized_session", EmptyStartSession)
    pipeline = config.pipeline_for("ga4", pipeline_name="ga4_api_empty")
    pipeline.run(
        ga4_api.ga4_api_source(
            "ocw", start_date=START, end_date=date(2022, 2, 28), months_per_load=1
        ),
        loader_file_format="parquet",
    )
    periods = {(row["grain"], row["period_start"]) for row in _rows(pipeline)}
    assert ("month", date(2022, 1, 1)) in periods
    assert not any(start < date(2022, 1, 1) for _, start in periods)
    assert ("month", date(2022, 2, 1)) not in periods


def test_creation_time_is_read_as_a_utc_day() -> None:
    assert ga4_api.property_created(FakeSession(), "1") == START
