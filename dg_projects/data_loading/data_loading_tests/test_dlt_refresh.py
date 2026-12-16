"""The dlt-refresh run tag drops one loader's tables before it loads them."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import dlt
import duckdb
import pytest
from dagster import AssetExecutionContext, MaterializeResult, materialize
from dagster_dlt import DagsterDltResource
from data_loading.defs.ingestion import assets

from data_loading_tests.probe import in_tagged_run

_RUN_KWARGS: list[dict[str, Any]] = []


class _RecordingDlt(DagsterDltResource):
    """Records what the loader passes to dlt and loads nothing."""

    def run(
        self, context: AssetExecutionContext, **kwargs: Any
    ) -> Iterator[MaterializeResult]:
        _RUN_KWARGS.append({k: v for k, v in kwargs.items() if k != "dlt_source"})
        for key in context.selected_asset_keys:
            yield MaterializeResult(asset_key=key)


def _refresh(tags: dict[str, str], loader: str = "podcast_rss_ingest") -> Any:
    return in_tagged_run(tags, lambda context: assets.dlt_refresh(context, loader))


def test_no_tag_asks_for_no_refresh() -> None:
    assert _refresh({}) == {}


def test_the_tag_naming_the_loader_drops_its_resources() -> None:
    assert _refresh({assets.DLT_REFRESH_TAG: "podcast_rss_ingest"}) == {
        "refresh": "drop_resources"
    }


@pytest.mark.parametrize("value", ["", "drop_resources", "medium_ingest"])
def test_a_tag_naming_another_loader_fails_the_run(value: str) -> None:
    with pytest.raises(ValueError, match="names another loader"):
        _refresh({assets.DLT_REFRESH_TAG: value})


def test_the_podcast_loader_passes_the_refresh_to_dlt() -> None:
    _RUN_KWARGS.clear()
    result = materialize(
        [assets.podcast_rss_assets],
        resources={"dlt": _RecordingDlt()},
        tags={assets.DLT_REFRESH_TAG: "podcast_rss_ingest"},
    )

    assert result.success
    assert _RUN_KWARGS == [{"refresh": "drop_resources"}]


def test_another_loader_in_a_tagged_run_fails_without_loading() -> None:
    _RUN_KWARGS.clear()
    result = materialize(
        [assets.medium_assets],
        resources={"dlt": _RecordingDlt()},
        tags={assets.DLT_REFRESH_TAG: "podcast_rss_ingest"},
        raise_on_error=False,
    )

    assert not result.success
    assert _RUN_KWARGS == []


def test_a_mixed_tagged_run_drops_nothing_in_any_step() -> None:
    """The named loader's own step refuses too, whatever order the steps run in."""
    _RUN_KWARGS.clear()
    result = materialize(
        [assets.podcast_rss_assets, assets.medium_assets],
        resources={"dlt": _RecordingDlt()},
        tags={assets.DLT_REFRESH_TAG: "podcast_rss_ingest"},
        raise_on_error=False,
    )

    assert not result.success
    assert _RUN_KWARGS == []


_ROWS: list[dict[str, int]] = []


@dlt.source(name="tiny")
def _tiny_source() -> Any:
    @dlt.resource(
        name="raw__tiny__test__items", primary_key="id", write_disposition="merge"
    )
    def items() -> Iterator[dict[str, int]]:
        yield from _ROWS

    return items


def test_the_real_dlt_resource_drops_and_reloads_on_refresh(tmp_path: Path) -> None:
    """A merge keeps rows the source stopped sending; the tagged run doesn't."""
    database = tmp_path / "tiny.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="tiny",
        destination=dlt.destinations.duckdb(str(database)),
        dataset_name="raw",
        pipelines_dir=str(tmp_path / "pipelines"),
    )
    tiny_assets = assets.build_ingest_assets(
        name="tiny_ingest", source=_tiny_source(), pipeline=pipeline
    )

    def load(rows: list[dict[str, int]], tags: dict[str, str]) -> set[int]:
        _ROWS[:] = rows
        assert materialize(
            [tiny_assets], resources={"dlt": DagsterDltResource()}, tags=tags
        ).success
        with duckdb.connect(str(database)) as connection:
            return {
                row[0]
                for row in connection.execute(
                    "select id from raw.raw__tiny__test__items"
                ).fetchall()
            }

    assert load([{"id": 1}, {"id": 2}], {}) == {1, 2}
    assert load([{"id": 3}], {}) == {1, 2, 3}
    assert load([{"id": 4}], {assets.DLT_REFRESH_TAG: "tiny_ingest"}) == {4}
