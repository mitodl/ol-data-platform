"""Tests for which OVS videos the push forwards to MIT Learn."""

from typing import Any

import pytest
from dagster import build_asset_context
from delivery.assets import ovs_videos


def video(key: str, **overrides: Any) -> dict[str, Any]:
    """Build one result of OVS's public videos API."""
    return {
        "key": key,
        "title": f"Video {key}",
        "is_public": True,
        "status": "Complete",
        "collection": {"key": "c1", "title": "A collection"},
        **overrides,
    }


def run_video_api(monkeypatch: pytest.MonkeyPatch, videos: list[dict[str, Any]]) -> Any:
    monkeypatch.setattr(ovs_videos, "fetch_all_drf_pages", lambda *_a, **_k: videos)
    (output,) = ovs_videos.video_api(build_asset_context())
    return output


def test_only_public_complete_videos_get_partitions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = run_video_api(
        monkeypatch,
        [
            video("a"),
            video("b", is_public=False),
            video("c", status="Transcoding"),
            video("d", status="Error"),
        ],
    )

    assert output.value["partition_keys"] == ["a"]
    assert list(output.value["videos_by_key"]) == ["a"]
    # The stale-cleanup sensor deletes from Learn whatever this list lacks.
    assert output.metadata["api_partition_keys"].value == ["a"]
    assert output.metadata["skipped_video_keys"].value == ["b", "c", "d"]


def test_skipped_videos_do_not_move_the_data_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alone = run_video_api(monkeypatch, [video("a")])
    with_skipped = run_video_api(monkeypatch, [video("a"), video("b", status="Error")])

    assert alone.data_version == with_skipped.data_version


def test_an_empty_api_response_still_aborts(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="zero videos"):
        run_video_api(monkeypatch, [])
