"""Tests for the Open Learning Library course archive assets and sensor."""

import io
import json
import tarfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import openedx.assets.oll as oll_module
import pytest
from dagster import AssetKey, DagsterInstance, build_sensor_context, materialize
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from ol_orchestrate.io_managers.filepath import LocalFileObjectIOManager
from openedx.assets.oll import (
    OLL_COURSE_ARCHIVE_KEY,
    OLL_COURSE_RUN_PARTITIONS,
    ArchiveDeployment,
    OllCourseArchives,
    latest_archive_objects,
    oll_course_xml,
    read_course_id,
    repack_as_studio_export,
)
from openedx.components.oll_archives import build_oll_definitions
from openedx.sensors.oll import oll_course_archive_sensor

BUCKET = "landing"
PREFIX = "open-learning-library/courses/"
COURSE_ID = "course-v1:MITx+24.02x+2T2020"
OLX = {
    "about/overview.html": "<p>About</p>",
    "chapter/ch1.xml": (
        '<chapter display_name="One"><sequential url_name="s1"/></chapter>'
    ),
    "course.xml": '<course url_name="2T2020" org="MITx" course="24.02x"/>',
    "course/2T2020.xml": (
        '<course display_name="Moral Problems"><chapter url_name="ch1"/></course>'
    ),
    "sequential/s1.xml": '<sequential display_name="Lesson"/>',
    "static/notes.pdf": "%PDF",
}


def tarball(files: dict[str, str], root: str = "24_02x_2T2020_OLL-master") -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        directory = tarfile.TarInfo(root)
        directory.type = tarfile.DIRTYPE
        tar.addfile(directory)
        for name, text in files.items():
            data = text.encode()
            info = tarfile.TarInfo(f"{root}/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


class FakeS3:
    """The list, get and download calls OllCourseArchives makes, over a dict."""

    def __init__(self, objects: dict[str, tuple[bytes, datetime]]) -> None:
        self.objects = objects

    def get_paginator(self, operation_name: str) -> "FakeS3":
        assert operation_name == "list_objects_v2"
        return self

    def paginate(self, *, Bucket: str, Prefix: str) -> Iterator[dict[str, Any]]:
        assert Bucket == BUCKET
        yield {
            "Contents": [
                {
                    "Key": key,
                    "ETag": f'"etag-{len(data)}-{modified.date()}"',
                    "LastModified": modified,
                }
                for key, (data, modified) in self.objects.items()
                if key.startswith(Prefix)
            ]
        }

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        assert Bucket == BUCKET
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def download_file(self, Bucket: str, Key: str, Filename: str) -> None:
        assert Bucket == BUCKET
        Path(Filename).write_bytes(self.objects[Key][0])


class FakeArchives(OllCourseArchives):
    """OllCourseArchives over a FakeS3 built from its ``objects`` JSON."""

    objects_json: str

    def client(self) -> FakeS3:
        return FakeS3(
            {
                key: (bytes.fromhex(data), datetime.fromisoformat(modified))
                for key, (data, modified) in json.loads(self.objects_json).items()
            }
        )


def fake_archives(objects: dict[str, tuple[bytes, datetime]]) -> FakeArchives:
    return FakeArchives(
        bucket=BUCKET,
        objects_json=json.dumps(
            {
                key: (data.hex(), modified.isoformat())
                for key, (data, modified) in objects.items()
            }
        ),
    )


MAY = datetime(2024, 5, 17, tzinfo=UTC)
JUNE = datetime(2024, 6, 1, tzinfo=UTC)


@pytest.fixture
def instance() -> Iterator[DagsterInstance]:
    with DagsterInstance.ephemeral() as ephemeral_instance:
        yield ephemeral_instance


def test_read_course_id_reads_the_root_course_xml() -> None:
    assert read_course_id(io.BytesIO(tarball(OLX))) == COURSE_ID


def test_read_course_id_fails_without_a_root_course_xml() -> None:
    files = {name: text for name, text in OLX.items() if name != "course.xml"}
    with pytest.raises(ValueError, match=r"no course\.xml"):
        read_course_id(io.BytesIO(tarball(files)))


def test_latest_archive_objects_keeps_the_newest_copy_of_each_name() -> None:
    objects = [
        {"Key": f"{PREFIX}20240517/0_501x_2T2019_OLL.tar.gz", "LastModified": MAY},
        {"Key": f"{PREFIX}20240601/0_501x_2T2019_OLL.tar.gz", "LastModified": JUNE},
        {"Key": f"{PREFIX}20240517/6_036_1T2019_OLL.tar.gz", "LastModified": MAY},
        {"Key": f"{PREFIX}20240517/README.md", "LastModified": JUNE},
    ]

    assert [obj["Key"] for obj in latest_archive_objects(objects)] == [
        f"{PREFIX}20240601/0_501x_2T2019_OLL.tar.gz",
        f"{PREFIX}20240517/6_036_1T2019_OLL.tar.gz",
    ]


def test_repack_roots_the_archive_where_a_studio_export_is(tmp_path: Path) -> None:
    source = tmp_path / "source.tar.gz"
    source.write_bytes(tarball(OLX))
    repacked = tmp_path / "repacked.tar.gz"

    repack_as_studio_export(source, repacked)

    with tarfile.open(repacked) as tar:
        names = tar.getnames()
        notes = tar.extractfile("course/static/notes.pdf")
        assert notes is not None
        assert notes.read() == b"%PDF"
    assert names[0] == "course"
    assert set(names[1:]) == {f"course/{name}" for name in OLX}


def test_repack_moves_a_path_held_in_a_pax_header(tmp_path: Path) -> None:
    """A name past 100 characters is written in a pax header, which wins over name."""
    long_name = "static/" + "Lecture 3 - a long transcript title " * 4 + ".srt.sjson"
    source = tmp_path / "source.tar.gz"
    source.write_bytes(tarball({**OLX, long_name: "{}"}))
    repacked = tmp_path / "repacked.tar.gz"

    repack_as_studio_export(source, repacked)

    with tarfile.open(repacked) as tar:
        roots = {name.split("/")[0] for name in tar.getnames()}
    assert roots == {"course"}


def test_repack_refuses_a_second_root(tmp_path: Path) -> None:
    with tarfile.open(tmp_path / "two.tar.gz", "w:gz") as tar:
        for root in ("one-master", "two-master"):
            data = b"<course/>"
            info = tarfile.TarInfo(f"{root}/course.xml")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))

    with pytest.raises(ValueError, match="outside the archive's root"):
        repack_as_studio_export(tmp_path / "two.tar.gz", tmp_path / "out.tar.gz")


def test_course_archives_name_each_run_from_its_course_xml() -> None:
    other = {
        **OLX,
        "course.xml": '<course url_name="T2020" org="MITx" course="0.503x"/>',
    }
    archives = fake_archives(
        {
            f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz": (tarball(OLX), MAY),
            f"{PREFIX}20240517/0503x_T2020_OLL.tar.gz": (tarball(other), MAY),
        }
    ).course_archives()

    assert [(archive.course_id, archive.key) for archive in archives] == [
        ("course-v1:MITx+0.503x+T2020", f"{PREFIX}20240517/0503x_T2020_OLL.tar.gz"),
        (COURSE_ID, f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz"),
    ]
    assert all('"' not in archive.etag for archive in archives)


def test_course_archives_refuse_two_archives_of_one_run() -> None:
    archives = fake_archives(
        {
            f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz": (tarball(OLX), MAY),
            f"{PREFIX}20240517/24_02x_copy_OLL.tar.gz": (tarball(OLX), MAY),
        }
    )

    with pytest.raises(ValueError, match="both hold"):
        archives.course_archives()


def test_sensor_registers_runs_and_reports_archive_versions(
    instance: DagsterInstance,
) -> None:
    archives = fake_archives(
        {f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz": (tarball(OLX), MAY)}
    )
    etag = archives.course_archives()[0].etag

    result = oll_course_archive_sensor(
        build_sensor_context(instance=instance), archives
    )

    assert [
        request.partition_keys for request in result.dynamic_partitions_requests
    ] == [[COURSE_ID]]
    (event,) = result.asset_events
    assert event.asset_key == OLL_COURSE_ARCHIVE_KEY
    assert event.partition == COURSE_ID
    assert event.tags["dagster/data_version"] == etag


def test_sensor_adds_no_partition_for_a_registered_run(
    instance: DagsterInstance,
) -> None:
    instance.add_dynamic_partitions(OLL_COURSE_RUN_PARTITIONS.name, [COURSE_ID])
    archives = fake_archives(
        {f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz": (tarball(OLX), MAY)}
    )

    result = oll_course_archive_sensor(
        build_sensor_context(instance=instance), archives
    )

    assert [
        request.partition_keys for request in result.dynamic_partitions_requests
    ] == [[]]
    assert len(result.asset_events) == 1


def test_archive_extracts_like_a_studio_export(
    instance: DagsterInstance, tmp_path: Path
) -> None:
    """oll_course_xml feeds the Open edX block extraction, under the oll prefix."""
    instance.add_dynamic_partitions(OLL_COURSE_RUN_PARTITIONS.name, [COURSE_ID])
    archives = fake_archives(
        {f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz": (tarball(OLX), MAY)}
    )
    definitions = build_oll_definitions(landing_bucket=BUCKET, shared_resources={})
    courserun_details = next(
        asset
        for asset in definitions.assets or []
        if AssetKey(["oll", "openedx", "processed_data", "course_xml_blocks"])
        in getattr(asset, "keys", ())
    )

    result = materialize(
        [oll_course_xml, courserun_details],
        partition_key=COURSE_ID,
        instance=instance,
        resources={
            "oll_archives": archives,
            "openedx": ArchiveDeployment(deployment="oll"),
            "s3file_io_manager": LocalFileObjectIOManager(bucket=str(tmp_path)),
        },
    )

    assert result.success
    blocks_file = next(tmp_path.rglob("course_xml_blocks/oll/*/*.json"))
    blocks = [json.loads(line) for line in blocks_file.read_text().splitlines()]
    assert {block["course_id"] for block in blocks} == {COURSE_ID}
    assert {block["source_system"] for block in blocks} == {"oll"}
    assert all(block["xml_path"].startswith("course/") for block in blocks)


def test_a_new_repack_version_is_a_new_course_xml_version(
    instance: DagsterInstance, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Downstream extraction reruns on a new version; an ETag alone won't give one."""
    instance.add_dynamic_partitions(OLL_COURSE_RUN_PARTITIONS.name, [COURSE_ID])
    archives = fake_archives(
        {f"{PREFIX}20240517/24_02x_2T2020_OLL.tar.gz": (tarball(OLX), MAY)}
    )
    versions = []
    for repack_version in ("1", "2"):
        monkeypatch.setattr(oll_module, "REPACK_VERSION", repack_version)
        result = materialize(
            [oll_course_xml],
            partition_key=COURSE_ID,
            instance=instance,
            resources={
                "oll_archives": archives,
                "s3file_io_manager": LocalFileObjectIOManager(bucket=str(tmp_path)),
            },
        )
        (event,) = result.get_asset_materialization_events()
        versions.append(event.materialization.tags[DATA_VERSION_TAG])

    assert versions[0] != versions[1]
    assert len(list(tmp_path.rglob("course_xml/*/*.xml.tar.gz"))) == 2
