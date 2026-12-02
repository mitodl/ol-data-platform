"""The dlt-refresh run tag drops a run's tables before it loads them."""

import pytest
from dagster import AssetExecutionContext, asset, materialize
from data_loading.defs.ingestion import assets


def _refresh(tags: dict[str, str]) -> dict[str, str]:
    seen: list[dict[str, str]] = []

    @asset
    def probe(context: AssetExecutionContext) -> None:
        seen.append(assets.dlt_refresh(context))

    assert materialize([probe], tags=tags).success
    return seen[0]


def test_no_tag_asks_for_no_refresh() -> None:
    assert _refresh({}) == {}


def test_drop_resources_is_passed_to_dlt() -> None:
    assert _refresh({assets.DLT_REFRESH_TAG: "drop_resources"}) == {
        "refresh": "drop_resources"
    }


@pytest.mark.parametrize("value", ["", "drop_sources", "drop_data", "true"])
def test_any_other_mode_fails_the_run(value: str) -> None:
    with pytest.raises(ValueError, match="is one of"):
        _refresh({assets.DLT_REFRESH_TAG: value})
