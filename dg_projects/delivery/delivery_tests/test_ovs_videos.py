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
        "status": "Complete",
        "collection": {"key": "c1", "title": "A collection"},
        **overrides,
    }


def run_video_api(monkeypatch: pytest.MonkeyPatch, videos: list[dict[str, Any]]) -> Any:
    monkeypatch.setattr(ovs_videos, "fetch_all_drf_pages", lambda *_a, **_k: videos)
    (output,) = ovs_videos.video_api(build_asset_context())
    return output


def test_videos_with_no_encode_yet_get_no_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = run_video_api(
        monkeypatch,
        [
            video("a"),
            video("b", status="Uploading"),
            video("c", status="Transcoding"),
            video("d", status="Transcode failed video error"),
        ],
    )

    assert output.value["partition_keys"] == ["a"]
    assert list(output.value["videos_by_key"]) == ["a"]
    # The stale-cleanup sensor deletes from Learn whatever this list lacks.
    assert output.metadata["api_partition_keys"].value == ["a"]
    assert output.metadata["skipped_video_keys"].value == ["b", "c", "d"]


@pytest.mark.parametrize(
    "status", ["Retranscode scheduled", "Retranscoding", "Retranscode failed error"]
)
def test_a_retranscoding_video_stays_in_learn(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    # It still serves its earlier encode; leaving it out would delete it.
    output = run_video_api(monkeypatch, [video("a", status=status)])

    assert output.metadata["api_partition_keys"].value == ["a"]


def test_skipped_videos_do_not_move_the_data_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alone = run_video_api(monkeypatch, [video("a")])
    with_skipped = run_video_api(
        monkeypatch, [video("a"), video("b", status="Uploading")]
    )

    assert alone.data_version == with_skipped.data_version


def test_an_empty_api_response_still_aborts(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="zero videos"):
        run_video_api(monkeypatch, [])
