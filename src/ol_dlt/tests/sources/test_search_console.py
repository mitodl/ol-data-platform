"""Unit + materialization tests for the Search Console bulk export source."""

from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest

from ol_dlt import config
from ol_dlt.sources import search_console

URL_TABLE = "searchdata_url_impression"
DAY_ONE = date(2026, 11, 1)
DAY_TWO = date(2026, 11, 2)


def _log_row(namespace: str, day: date, epoch: int) -> dict[str, object]:
    return {"namespace": namespace, "data_date": day, "epoch_version": epoch}


def test_latest_epochs_keeps_the_highest_per_day_for_the_table() -> None:
    epochs = search_console.latest_epochs(
        [
            _log_row("SEARCHDATA_URL_IMPRESSION", DAY_ONE, 0),
            _log_row("SEARCHDATA_URL_IMPRESSION", DAY_ONE, 2),
            _log_row("SEARCHDATA_SITE_IMPRESSION", DAY_ONE, 5),
            _log_row("SEARCHDATA_URL_IMPRESSION", DAY_TWO, 0),
        ],
        URL_TABLE,
    )
    assert epochs == {DAY_ONE: 2, DAY_TWO: 0}


def test_unknown_namespaces_fail_loudly() -> None:
    with pytest.raises(search_console.UnknownExportNamespaceError):
        search_console.latest_epochs(
            [_log_row("SOMETHING_ELSE", DAY_ONE, 0)], URL_TABLE
        )


def test_days_to_load_takes_new_and_revised_days() -> None:
    assert search_console.days_to_load(
        {DAY_ONE: 1, DAY_TWO: 0}, loaded={DAY_ONE.isoformat(): 0}
    ) == [(DAY_ONE, 1), (DAY_TWO, 0)]
    assert (
        search_console.days_to_load({DAY_ONE: 1}, loaded={DAY_ONE.isoformat(): 1}) == []
    )


def test_unknown_table_rejected() -> None:
    with pytest.raises(ValueError, match="not a Search Console export table"):
        search_console.search_console_source(table="ExportLog")


@pytest.fixture
def export_log(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, object]]:
    log = [
        _log_row("SEARCHDATA_URL_IMPRESSION", DAY_ONE, 0),
        _log_row("SEARCHDATA_URL_IMPRESSION", DAY_TWO, 0),
    ]

    def read_table(
        _dataset: str, table: str, *, row_restriction: str | None = None
    ) -> Iterator[pa.RecordBatch]:
        if table == search_console.EXPORT_LOG_TABLE:
            yield pa.RecordBatch.from_pylist(log)
            return
        assert row_restriction is not None
        day = row_restriction.split("'")[1]
        yield pa.RecordBatch.from_pydict(
            {
                "data_date": [date.fromisoformat(day)],
                "site_url": ["sc-domain:learn.mit.edu"],
                "url": ["https://learn.mit.edu/"],
                "query": ["mit learn"],
                "impressions": [10],
                "clicks": [2],
                "sum_position": [14],
            }
        )

    monkeypatch.setattr(search_console, "read_table", read_table)
    return log


@pytest.mark.integration
def test_loads_each_day_once_and_again_when_revised(
    test_profile: Path,  # noqa: ARG001
    export_log: list[dict[str, object]],
) -> None:
    pipeline = config.pipeline_for("search_console", pipeline_name="sc_test")
    raw_table = search_console.resource_name(URL_TABLE)

    def run() -> pa.Table:
        pipeline.run(
            search_console.build_source(URL_TABLE), loader_file_format="parquet"
        )
        return pipeline.dataset()[raw_table].arrow()

    assert run().num_rows == 2  # noqa: PLR2004
    assert run().num_rows == 2  # noqa: PLR2004

    export_log.append(_log_row("SEARCHDATA_URL_IMPRESSION", DAY_ONE, 1))
    table = run()
    assert table.num_rows == 3  # noqa: PLR2004
    assert sorted(table.column("epoch_version").to_pylist()) == [0, 0, 1]
