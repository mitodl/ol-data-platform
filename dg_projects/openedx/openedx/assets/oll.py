"""Open Learning Library course archives, read into the Open edX extraction assets.

OLL has no Studio or LMS API to export from. Its courses are a fixed set of
GitHub tarballs that MIT Learn's OLL ETL reads from the landing zone
(``open-learning-library/courses/<snapshot>/<name>_OLL.tar.gz``), so the course
XML asset here takes a run's archive from S3 instead of exporting it. Every
asset after it is the Open edX deployment's own, under the ``oll`` prefix, so
OLL files get the same text, exclusion and unit rules as MITx Online and xPRO.
"""

import tarfile
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile
from typing import Any, BinaryIO, Protocol

import boto3
from dagster import (
    AssetExecutionContext,
    AssetKey,
    ConfigurableResource,
    DataVersion,
    DataVersionsByPartition,
    DynamicPartitionsDefinition,
    OpExecutionContext,
    Output,
    asset,
    observable_source_asset,
)
from ol_orchestrate.lib.automation_policies import upstream_or_code_changes

OLL_DEPLOYMENT = "oll"
OLL_COURSE_RUN_PARTITIONS = DynamicPartitionsDefinition(
    name=f"{OLL_DEPLOYMENT}_openedx_course_run"
)
OLL_COURSE_ARCHIVE_KEY = AssetKey([OLL_DEPLOYMENT, "openedx", "course_archive"])
OLL_COURSE_XML_KEY = AssetKey([OLL_DEPLOYMENT, "openedx", "raw_data", "course_xml"])
# Where MIT Learn's OLL ETL reads them (OLL_LEARNING_COURSE_BUCKET_PREFIX in
# ol-infrastructure's mit_learn stack), in the environment's landing zone.
OLL_ARCHIVE_PREFIX = "open-learning-library/courses/"
# The root directory of a Studio export, which every OLX path in the
# extraction assets and the content-file models starts with.
STUDIO_EXPORT_ROOT = "course"
ARCHIVE_SUFFIX = ".tar.gz"
REPACK_VERSION = "2"


class S3Client(Protocol):
    """The calls the archive reads make on a boto3 S3 client."""

    def get_paginator(self, operation_name: str) -> Any: ...

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...

    def download_file(self, Bucket: str, Key: str, Filename: str) -> None: ...


@dataclass(frozen=True)
class CourseArchive:
    """One course archive in the landing zone, with its run's course id."""

    key: str
    etag: str
    course_id: str


def archive_name(key: str) -> str:
    """Return an archive's file name without its suffix, as MIT Learn groups them.

    :param key: S3 key, e.g. ``.../20240517/0_501x_2T2019_OLL.tar.gz``
    :returns: e.g. ``0_501x_2T2019_OLL``
    :rtype: str
    """
    return PurePosixPath(key).name.split(ARCHIVE_SUFFIX)[0]


def latest_archive_objects(objects: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the newest object of each archive name, as MIT Learn's OLL ETL does.

    A newer snapshot directory holding the same file name replaces the older
    copy (get_most_recent_course_archives in mit-learn's edx_shared.py).

    :param objects: ``list_objects_v2`` entries under the archive prefix
    :rtype: list[dict[str, Any]]
    """
    latest: dict[str, dict[str, Any]] = {}
    for obj in objects:
        if not obj["Key"].endswith(ARCHIVE_SUFFIX):
            continue
        name = archive_name(obj["Key"])
        newest: datetime | None = latest.get(name, {}).get("LastModified")
        if newest is None or obj["LastModified"] >= newest:
            latest[name] = obj
    return [latest[name] for name in sorted(latest)]


def read_course_id(archive: BinaryIO) -> str:
    """Read a course run's id from the root course.xml of its OLX archive.

    Reads the archive as a stream and stops at course.xml. A GitHub tarball
    lists its tree in git's order, so in OLL's archives course.xml comes after
    the about/, assets/ and chapter/ XML, within the first ~40 KB of the tar
    stream.

    :param archive: the gzipped tarball, readable from its start
    :raises ValueError: when the archive has no root course.xml
    :returns: e.g. ``course-v1:MITx+0.501x+2T2019``
    :rtype: str
    """
    with tarfile.open(fileobj=archive, mode="r|gz") as tar:
        for member in tar:
            parts = PurePosixPath(member.name).parts
            if len(parts) == 2 and parts[1] == "course.xml" and member.isfile():  # noqa: PLR2004
                handle = tar.extractfile(member)
                if handle is None:
                    break
                course = ET.fromstring(handle.read())  # noqa: S314
                return (
                    f"course-v1:{course.attrib['org']}+{course.attrib['course']}"
                    f"+{course.attrib['url_name']}"
                )
    msg = "The archive has no course.xml under its root directory"
    raise ValueError(msg)


def repack_as_studio_export(source: Path, destination: Path) -> None:
    """Rewrite an OLL tarball's root directory to the one Studio exports use.

    OLL's archives are GitHub tarballs rooted at ``<repository>-master/``, where a
    Studio export is rooted at ``course/``. Every OLX path the extraction assets
    record, and every path rule in the content-file models, starts at the
    export's root directory, so the archive is given Studio's.

    :param source: the archive as it is in the landing zone
    :param destination: where to write the repacked archive
    :raises ValueError: when a member is outside the archive's single root
    """
    root: str | None = None
    with (
        tarfile.open(source, mode="r|gz") as tar_in,
        tarfile.open(destination, mode="w:gz") as tar_out,
    ):
        for member in tar_in:
            head, *rest = PurePosixPath(member.name).parts
            root = root or head
            if head != root:
                msg = f"{member.name} is outside the archive's root {root}/"
                raise ValueError(msg)
            member.name = str(PurePosixPath(STUDIO_EXPORT_ROOT, *rest))
            # A path past 100 characters is held in a pax header, which tarfile
            # writes in place of name, so the old root would survive in it.
            member.pax_headers = {
                key: value for key, value in member.pax_headers.items() if key != "path"
            }
            if member.issym() or member.islnk():
                msg = f"{member.name} is a link, which no course export holds"
                raise ValueError(msg)
            tar_out.addfile(member, tar_in.extractfile(member))


class OllCourseArchives(ConfigurableResource):
    """The OLL course archives in an environment's landing zone."""

    bucket: str
    prefix: str = OLL_ARCHIVE_PREFIX

    def client(self) -> S3Client:
        """Return an S3 client for the landing zone."""
        return boto3.client("s3")

    def course_archives(self, client: S3Client | None = None) -> list[CourseArchive]:
        """List the newest archive of each course run.

        Reads each archive's course.xml for its run's course id, in the
        course-v1: form the Open edX deployments' runs have. Less that prefix
        it is the run id Learn gives the run in its OLL sheet. File names don't
        settle it: ``0503x_T2020_OLL.tar.gz`` is course-v1:MITx+0.503x+T2020.

        :param client: S3 client; defaults to :meth:`client`
        :raises ValueError: when two archives hold the same course run
        :rtype: list[CourseArchive]
        """
        client = client or self.client()
        objects: Iterator[dict[str, Any]] = (
            obj
            for page in client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=self.prefix
            )
            for obj in page.get("Contents", [])
        )
        archives: dict[str, CourseArchive] = {}
        for obj in latest_archive_objects(objects):
            body = client.get_object(Bucket=self.bucket, Key=obj["Key"])["Body"]
            try:
                course_id = read_course_id(body)
            finally:
                body.close()
            if course_id in archives:
                msg = (
                    f"{obj['Key']} and {archives[course_id].key} both hold "
                    f"{course_id}, so neither can be taken as its export"
                )
                raise ValueError(msg)
            archives[course_id] = CourseArchive(
                key=obj["Key"], etag=obj["ETag"].strip('"'), course_id=course_id
            )
        return [archives[course_id] for course_id in sorted(archives)]


class ArchiveDeployment(ConfigurableResource):
    """Names the deployment for the Open edX extraction assets.

    They read only ``deployment`` from their ``openedx`` resource, which for a
    live deployment is its API client factory. OLL has no API.
    """

    deployment: str


@observable_source_asset(
    key=OLL_COURSE_ARCHIVE_KEY,
    partitions_def=OLL_COURSE_RUN_PARTITIONS,
    description=(
        "An Open Learning Library course run's OLX archive in the landing zone, "
        "versioned by its ETag."
    ),
    group_name="openedx",
    required_resource_keys={"oll_archives"},
)
def oll_course_archive(context: OpExecutionContext) -> DataVersionsByPartition:
    """Report the version of every course run's archive.

    Routine observation is oll_course_archive_sensor's; this is for a sweep on
    demand from the UI.
    """
    archives = context.resources.oll_archives.course_archives()
    return DataVersionsByPartition(
        {archive.course_id: DataVersion(archive.etag) for archive in archives}
    )


@asset(
    key=OLL_COURSE_XML_KEY,
    # An archive's ETag only changes with the archive, so a change to how it is
    # repacked has to come through here to reach the runs already copied.
    code_version=REPACK_VERSION,
    deps=[OLL_COURSE_ARCHIVE_KEY],
    partitions_def=OLL_COURSE_RUN_PARTITIONS,
    automation_condition=upstream_or_code_changes(),
    description=(
        "An Open Learning Library course run's OLX archive, repacked with the root "
        "directory of a Studio export."
    ),
    group_name="openedx",
    io_manager_key="s3file_io_manager",
    required_resource_keys={"oll_archives"},
)
def oll_course_xml(context: AssetExecutionContext):
    """Copy a course run's archive from the landing zone in Studio's layout."""
    course_id = context.partition_key
    oll_archives: OllCourseArchives = context.resources.oll_archives
    client = oll_archives.client()
    by_course = {
        archive.course_id: archive for archive in oll_archives.course_archives(client)
    }
    if course_id not in by_course:
        msg = (
            f"No archive under s3://{oll_archives.bucket}/{oll_archives.prefix} "
            f"holds {course_id}"
        )
        raise ValueError(msg)
    archive = by_course[course_id]
    source = Path(NamedTemporaryFile(delete=False, suffix=ARCHIVE_SUFFIX).name)
    repacked = Path(NamedTemporaryFile(delete=False, suffix=".xml.tar.gz").name)
    # The repack version is part of the data version, as well as the code
    # version: the extraction downstream reruns only when the data version moves,
    # and an archive's ETag doesn't change with how it is repacked.
    output_version = f"{archive.etag}-repack{REPACK_VERSION}"
    object_key = (
        f"{'/'.join(context.asset_key.path)}/{course_id}/{output_version}.xml.tar.gz"
    )
    try:
        context.log.info("Downloading %s", archive.key)
        client.download_file(oll_archives.bucket, archive.key, str(source))
        repack_as_studio_export(source, repacked)
        source.unlink()
        yield Output(
            (repacked, object_key),
            data_version=DataVersion(output_version),
            metadata={
                "course_id": course_id,
                "object_key": object_key,
                "archive_key": archive.key,
            },
        )
    finally:
        source.unlink(missing_ok=True)
        repacked.unlink(missing_ok=True)
