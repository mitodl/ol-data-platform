"""The dlt-refresh run tag drops one loader's tables before it loads them."""

from collections.abc import Iterator
from typing import Any

import pytest
from dagster import AssetExecutionContext, MaterializeResult, asset, materialize
from dagster_dlt import DagsterDltResource
from data_loading.defs.ingestion import assets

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
    seen: list[dict[str, str]] = []

    @asset
    def probe(context: AssetExecutionContext) -> None:
        seen.append(assets.dlt_refresh(context, loader))

    assert materialize([probe], tags=tags).success
    return seen[0]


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
