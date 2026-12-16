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
        "sources": [
            {
                "src": f"https://cdn.example/transcoded/{key}/video__index.m3u8",
                "label": "HLS",
                "type": "application/x-mpegURL",
            }
        ],
        "collection": {"key": "c1", "title": "A collection"},
        **overrides,
    }


def run_video_api(monkeypatch: pytest.MonkeyPatch, videos: list[dict[str, Any]]) -> Any:
    monkeypatch.setattr(ovs_videos, "fetch_all_drf_pages", lambda *_a, **_k: videos)
    (output,) = ovs_videos.video_api(build_asset_context())
    return output


def test_videos_with_no_hls_source_get_no_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output = run_video_api(
        monkeypatch,
        [
            video("a"),
            video("b", status="Uploading", sources=[]),
            video("c", status="Transcode failed video error", sources=[]),
            video("d"),
            video("e"),
        ],
    )

    assert output.value["partition_keys"] == ["a", "d", "e"]
    assert list(output.value["videos_by_key"]) == ["a", "d", "e"]
    # The stale-cleanup sensor deletes from Learn whatever this list lacks.
    assert output.metadata["api_partition_keys"].value == ["a", "d", "e"]
    assert output.metadata["skipped_video_keys"].value == ["b", "c"]


@pytest.mark.parametrize(
    "status",
    [
        "Retranscode scheduled",
        "Retranscoding",
        "Retranscode failed error",
        # A replace or re-upload of the source restarts from these.
        "Created",
        "Uploading",
        "Upload failed",
        "Transcoding",
    ],
)
def test_a_video_that_still_has_its_stream_stays_in_learn(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    # Its earlier encode keeps playing; leaving it out would delete it.
    output = run_video_api(monkeypatch, [video("a", status=status)])

    assert output.metadata["api_partition_keys"].value == ["a"]


def test_skipped_videos_do_not_move_the_data_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alone = run_video_api(monkeypatch, [video("a")])
    with_skipped = run_video_api(
        monkeypatch, [video("a"), video("b", status="Uploading", sources=[])]
    )

    assert alone.data_version == with_skipped.data_version


def test_an_empty_api_response_still_aborts(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="zero videos"):
        run_video_api(monkeypatch, [])


def test_most_videos_losing_their_hls_source_aborts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An OVS regression that empties sources must not delete them from Learn.
    with pytest.raises(RuntimeError, match="no HLS source"):
        run_video_api(
            monkeypatch,
            [video("a"), video("b", sources=[]), video("c", sources=[])],
        )
